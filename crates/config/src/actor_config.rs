//! The strategy config's Actors, one type per Actor type. Each rejects keys it
//! does not take, so a misspelt key fails to load instead of leaving its
//! setting at the default.

use monte_core::{ActorId, InstrumentId, SignalId};
use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// One Actor of a strategy, picked by its `type`.
#[derive(Clone, Debug, PartialEq)]
pub enum ActorConfig {
    Quoter(QuoterConfig),
    Aggressor(AggressorConfig),
}

/// Reads `type`, then the rest as that type's config. Not serde's
/// `#[serde(tag = "type")]`: that buffers the object first, and with
/// serde_json's `arbitrary_precision` (on in every binary, through
/// apache-avro) a buffered number such as `1e-05` no longer reads as an f64.
impl<'de> Deserialize<'de> for ActorConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        const TYPES: &[&str] = &["Quoter", "Aggressor"];
        let mut value = Value::deserialize(deserializer)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| de::Error::custom("an Actor must be an object"))?;
        let actor_type = object
            .remove("type")
            .ok_or_else(|| de::Error::missing_field("type"))?;
        let config = match actor_type.as_str() {
            Some("Quoter") => QuoterConfig::deserialize(value).map(Self::Quoter),
            Some("Aggressor") => AggressorConfig::deserialize(value).map(Self::Aggressor),
            Some(other) => return Err(de::Error::unknown_variant(other, TYPES)),
            None => return Err(de::Error::custom("type must be a string")),
        };
        config.map_err(de::Error::custom)
    }
}

/// How a Quoter moves a resting order to a new price.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceChangeMode {
    CancelThenSubmit,
    #[default]
    CancelAndSubmit,
    #[serde(alias = "submit-then-cancel")]
    SubmitThenCancel,
    Modify,
}

/// The edge per side in basis points, before position skew: a number, or the
/// ID of a Signal that gives it.
#[derive(Clone, Debug, PartialEq)]
pub enum EdgeConfig {
    Fixed(f64),
    Signal(SignalId),
}

impl EdgeConfig {
    pub fn fixed(&self) -> Option<f64> {
        match self {
            Self::Fixed(bps) => Some(*bps),
            Self::Signal(_) => None,
        }
    }

    pub fn signal(&self) -> Option<&SignalId> {
        match self {
            Self::Fixed(_) => None,
            Self::Signal(signal) => Some(signal),
        }
    }
}

/// Not `#[serde(untagged)]`, which cannot read `1e-05`; see [`ActorConfig`].
impl<'de> Deserialize<'de> for EdgeConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match Value::deserialize(deserializer)? {
            Value::String(signal) => Ok(Self::Signal(signal.into())),
            Value::Number(number) => (number.as_f64().map(Self::Fixed))
                .ok_or_else(|| de::Error::custom("baseline_edge_bps is out of range")),
            _ => Err(de::Error::custom(
                "baseline_edge_bps must be a number or a signal id",
            )),
        }
    }
}

/// One set of position limits, local or global, in iterations of the
/// Actor's quantity. Validation decides which fields the Actor's type takes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct IterationConfig {
    /// Quoter only: where the entry skew is full and the widen starts.
    pub iterations_widen: Option<f64>,
    /// Where the entry side stops.
    pub iterations_max: Option<f64>,
    /// Quoter only: extra entry skew from `iterations_widen`.
    pub entry_widen: Option<f64>,
    /// Aggressor only: the limit on the position plus in-flight IOCs.
    pub iterations_max_with_inflights: Option<f64>,
}

impl IterationConfig {
    fn any_set(&self) -> bool {
        self.iterations_widen.is_some()
            || self.iterations_max.is_some()
            || self.entry_widen.is_some()
            || self.iterations_max_with_inflights.is_some()
    }
}

/// The fields every Actor type takes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ActorFields<'a> {
    pub id: &'a ActorId,
    pub valuation: &'a SignalId,
    /// Quoter only: prices the bid instead of `valuation`.
    pub bid_valuation: Option<&'a SignalId>,
    /// Quoter only: prices the ask instead of `valuation`.
    pub ask_valuation: Option<&'a SignalId>,
    pub instrument: &'a InstrumentId,
    pub quantity: f64,
    pub baseline_edge_bps: &'a EdgeConfig,
    pub prop_skew_entry: f64,
    pub prop_skew_exit: f64,
    pub iterations: IterationConfig,
    pub global_position_projector: Option<&'a str>,
    pub global_position_projector_output_index: Option<u64>,
    pub global_iterations: IterationConfig,
    pub prop_skew_global_entry: Option<f64>,
    pub prop_skew_global_exit: Option<f64>,
}

impl ActorFields<'_> {
    /// Whether any global position setting is given; they all need
    /// `global_position_projector`.
    pub fn any_global_field(&self) -> bool {
        self.global_iterations.any_set()
            || self.prop_skew_global_entry.is_some()
            || self.prop_skew_global_exit.is_some()
            || self.global_position_projector_output_index.is_some()
    }
}

/// Defines an Actor type's config: the fields every Actor takes, then the
/// type's own. serde cannot reject unknown keys through `#[serde(flatten)]`,
/// so the shared fields are written into each type here instead.
///
/// Every iteration field is shared, so that one given to the wrong type gets
/// the explicit message from validation rather than "unknown field".
macro_rules! actor_config {
    ($(#[$meta:meta])* $name:ident { $($own:tt)* }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Deserialize)]
        #[serde(deny_unknown_fields)]
        pub struct $name {
            pub id: ActorId,
            pub valuation: SignalId,
            /// Quoter only, but shared so that an Aggressor given one gets
            /// the explicit message from validation.
            #[serde(default)]
            pub bid_valuation: Option<SignalId>,
            #[serde(default)]
            pub ask_valuation: Option<SignalId>,
            pub instrument: InstrumentId,
            pub quantity: f64,
            pub baseline_edge_bps: EdgeConfig,
            pub prop_skew_entry: f64,
            pub prop_skew_exit: f64,
            #[serde(default)]
            pub iterations_widen: Option<f64>,
            /// Required; read as optional so validation names it when missing.
            #[serde(default)]
            pub iterations_max: Option<f64>,
            #[serde(default)]
            pub prop_skew_entry_widen: Option<f64>,
            #[serde(default)]
            pub iterations_max_with_inflights: Option<f64>,
            #[serde(default)]
            pub global_position_projector: Option<String>,
            #[serde(default)]
            pub global_position_projector_output_index: Option<u64>,
            #[serde(default)]
            pub global_iterations_widen: Option<f64>,
            #[serde(default)]
            pub global_iterations_max: Option<f64>,
            #[serde(default)]
            pub prop_skew_global_entry_widen: Option<f64>,
            #[serde(default)]
            pub global_iterations_max_with_inflights: Option<f64>,
            #[serde(default)]
            pub prop_skew_global_entry: Option<f64>,
            #[serde(default)]
            pub prop_skew_global_exit: Option<f64>,
            $($own)*
        }

        impl $name {
            pub fn fields(&self) -> ActorFields<'_> {
                ActorFields {
                    id: &self.id,
                    valuation: &self.valuation,
                    bid_valuation: self.bid_valuation.as_ref(),
                    ask_valuation: self.ask_valuation.as_ref(),
                    instrument: &self.instrument,
                    quantity: self.quantity,
                    baseline_edge_bps: &self.baseline_edge_bps,
                    prop_skew_entry: self.prop_skew_entry,
                    prop_skew_exit: self.prop_skew_exit,
                    iterations: IterationConfig {
                        iterations_widen: self.iterations_widen,
                        iterations_max: self.iterations_max,
                        entry_widen: self.prop_skew_entry_widen,
                        iterations_max_with_inflights: self.iterations_max_with_inflights,
                    },
                    global_position_projector: self.global_position_projector.as_deref(),
                    global_position_projector_output_index: self
                        .global_position_projector_output_index,
                    global_iterations: IterationConfig {
                        iterations_widen: self.global_iterations_widen,
                        iterations_max: self.global_iterations_max,
                        entry_widen: self.prop_skew_global_entry_widen,
                        iterations_max_with_inflights: self
                            .global_iterations_max_with_inflights,
                    },
                    prop_skew_global_entry: self.prop_skew_global_entry,
                    prop_skew_global_exit: self.prop_skew_global_exit,
                }
            }
        }
    };
}

actor_config! {
    /// Rests orders on both sides around its valuation.
    QuoterConfig {
        pub prop_maintain: f64,
        /// Defaults to 0.
        #[serde(default)]
        pub prop_improve: f64,
        #[serde(default)]
        pub price_change_mode: PriceChangeMode,
        #[serde(default)]
        pub post_only: bool,
        #[serde(default = "one_level")]
        pub num_levels: u64,
        /// Required when `num_levels` is more than 1.
        #[serde(default)]
        pub level_spacing: Option<f64>,
    }
}

actor_config! {
    /// Takes liquidity with IOCs when the edge is there.
    AggressorConfig {
        /// Trade only to reduce the global position. Needs
        /// `global_position_projector`.
        #[serde(default)]
        pub global_reduce_only: bool,
    }
}

fn one_level() -> u64 {
    1
}

impl ActorConfig {
    pub fn fields(&self) -> ActorFields<'_> {
        match self {
            Self::Quoter(config) => config.fields(),
            Self::Aggressor(config) => config.fields(),
        }
    }

    pub fn id(&self) -> &ActorId {
        self.fields().id
    }

    pub fn instrument(&self) -> &InstrumentId {
        self.fields().instrument
    }

    pub fn valuation(&self) -> &SignalId {
        self.fields().valuation
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Quoter(_) => "Quoter",
            Self::Aggressor(_) => "Aggressor",
        }
    }

    pub fn as_quoter(&self) -> Option<&QuoterConfig> {
        match self {
            Self::Quoter(config) => Some(config),
            Self::Aggressor(_) => None,
        }
    }
}

/// Reads `actors`, naming the Actor in any error: serde's own message for an
/// element of a list does not say which one.
pub(crate) fn deserialize_actors<'de, D>(deserializer: D) -> Result<Vec<ActorConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    Vec::<Value>::deserialize(deserializer)?
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            let path = match value.get("id").and_then(Value::as_str) {
                Some(id) => format!("actors[{index}] ({id})"),
                None => format!("actors[{index}]"),
            };
            from_value_at(&path, value)
        })
        .collect()
}

/// Deserializes `value`, prefixing any error with `path`.
pub(crate) fn from_value_at<T, E>(path: &str, value: Value) -> Result<T, E>
where
    T: DeserializeOwned,
    E: de::Error,
{
    T::deserialize(value).map_err(|error| E::custom(format!("{path}: {error}")))
}
