use monte_core::venue_capabilities::venue_capabilities;
use monte_core::{InstrumentId, SignalId, StrategyId};
use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

mod actor_config;
pub mod aftermath_perps;
mod atlas;
mod based;
mod component_config;
mod feed_overrides;
mod iteration_validation;
pub mod phoenix;
mod price_collar;
mod signal_rename;
mod signal_runner;
mod trading_hours;
mod validation;
mod venues;

pub use phoenix::{
    DEFAULT_PHOENIX_COMPUTE_UNIT_LIMIT, PhoenixCommitmentConfig, PhoenixVenueConfig,
};

pub use actor_config::{
    ActorConfig, ActorFields, AggressorConfig, EdgeConfig, IterationConfig, PriceChangeMode,
    QuoterConfig,
};
pub use aftermath_perps::{
    AftermathBuilderCodeConfig, AftermathCapabilityRole, AftermathFeedMode, AftermathIocOrderType,
    AftermathPerpsVenueConfig, DEFAULT_AFPERPS_MAX_GAS_BUDGET_MIST,
};
pub use atlas::AtlasVenueConfig;
pub use based::{
    BasedCategoryConfig, BasedNetworkConfig, BasedVenueConfig, DEFAULT_BASED_API_KEY_ENV,
    DEFAULT_BASED_API_SECRET_ENV,
};
pub use component_config::{
    FeedConfig, GlobalPositionProjectorConfig, LookaheadConfig, PnlMonitorParams, SamplerConfig,
    SignalConfig,
};
pub use feed_overrides::{FeedRuntimeOverride, FeedSeedingMode};
pub use signal_runner::{
    DEFAULT_SIGNAL_NATS_PREFIX, DEFAULT_STALE_FEED_AGE_SECONDS, MAX_STALE_FEED_AGE_SECONDS,
    SignalOutputConfig, SignalRunnerConfig, SignalRunnerFeedOverride, SignalSinkConfig,
    is_valid_channel_name, is_valid_concrete_subject, is_valid_subject_token,
};
pub use trading_hours::{TradingHours, TradingHoursError, TradingHoursStatus};
pub use venues::*;

use price_collar::validate_max_order_price_deviation_bps;
pub use validation::{ConfigError, ValidationError, ValidationRegistry};
use validation::{
    finish_validation, validate_actors, validate_feed_settings, validate_feeds,
    validate_global_position_projectors, validate_lookaheads, validate_max_feed_silence,
    validate_optional_non_negative_number, validate_output_format, validate_output_signals,
    validate_pnl_monitor_params, validate_post_trade, validate_price_signal, validate_samplers,
    validate_signals, validate_strategy_id, validate_strategy_venue_compatibility, validate_venues,
};

/// A live strategy's runtime config. It trades one venue per instrument its
/// actors trade: `"venue": {...}` for one, or `"venues": [...]` for several.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(try_from = "RawRuntimeConfig")]
pub struct RuntimeConfig {
    pub strategy_id: Option<StrategyId>,
    /// Each venue traded, at least one. Every actor's instrument is exactly
    /// one venue's.
    pub venues: Vec<VenueConfig>,
    pub strategy: StrategyConfig,
    pub post_trade: Option<PostTradeConfig>,
    /// Which blocks the live stream of an on-chain venue's feeds follows.
    /// Off-chain feeds are unaffected.
    pub onchain_blocks: OnchainBlocks,
    /// Live only: replaces the strategy's own
    /// `feed_settings.<instrument>.max_feed_silence_seconds`, which simulation
    /// also reads. Prefer that, or `feed_overrides` for a live-only change.
    pub max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
    /// Live only: per-instrument subject, seeding, book policy, and staleness overrides.
    pub feed_overrides: BTreeMap<InstrumentId, FeedRuntimeOverride>,
    /// Whether the file listed its venues (`venues`) rather than naming one
    /// (`venue`); validation errors name a venue the way the file did.
    listed_venues: bool,
}

/// `runtime.json` as written: one `venue` or a `venues` list.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRuntimeConfig {
    #[serde(default)]
    strategy_id: Option<StrategyId>,
    #[serde(default)]
    venue: Option<VenueConfig>,
    #[serde(default)]
    venues: Option<Vec<VenueConfig>>,
    #[serde(deserialize_with = "deserialize_strategy")]
    strategy: StrategyConfig,
    #[serde(default)]
    post_trade: Option<PostTradeConfig>,
    #[serde(default)]
    onchain_blocks: OnchainBlocks,
    #[serde(default)]
    max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
    #[serde(default)]
    feed_overrides: BTreeMap<InstrumentId, FeedRuntimeOverride>,
}

impl TryFrom<RawRuntimeConfig> for RuntimeConfig {
    type Error = String;

    fn try_from(raw: RawRuntimeConfig) -> Result<Self, Self::Error> {
        let (venues, listed_venues) = match (raw.venue, raw.venues) {
            (Some(venue), None) => (vec![venue], false),
            (None, Some(venues)) => (venues, true),
            (Some(_), Some(_)) => return Err("set venue or venues, not both".to_owned()),
            (None, None) => return Err("missing field `venue` (or `venues`)".to_owned()),
        };
        Ok(Self {
            strategy_id: raw.strategy_id,
            venues,
            strategy: raw.strategy,
            post_trade: raw.post_trade,
            onchain_blocks: raw.onchain_blocks,
            max_feed_silence_seconds: raw.max_feed_silence_seconds,
            feed_overrides: raw.feed_overrides,
            listed_venues,
        })
    }
}

/// Which blocks a live strategy's on-chain feeds follow, as
/// `"onchain_blocks"` in `runtime.json`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnchainBlocks {
    /// Finalized blocks, on the live stream's `default` channel: what replay
    /// and simulation see.
    #[default]
    Finalized,
    /// Proposed blocks, on the `proposed` channel: about 0.55 s sooner, but a
    /// proposal that is abandoned (about once every 2.4 days on mainnet) has
    /// already shown its trades, and its book is replaced by a re-seed.
    Proposed,
}

impl OnchainBlocks {
    /// The live stream channel an on-chain feed subscribes to.
    pub fn channel(self) -> &'static str {
        match self {
            Self::Finalized => "default",
            Self::Proposed => "proposed",
        }
    }
}

impl RuntimeConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        let mut errors = Vec::new();
        validate_strategy_id(self.strategy_id.as_ref(), &mut errors);
        if let Err(ConfigError::Validation(mut strategy_errors)) =
            self.strategy.validate_with_registry(registry)
        {
            errors.append(&mut strategy_errors);
        }
        validate_venues(&self.venues, self.listed_venues, &mut errors);
        validate_post_trade(self.post_trade.as_ref(), &mut errors);
        validate_max_feed_silence(
            &self.max_feed_silence_seconds,
            &self.strategy.feeds,
            &mut errors,
        );
        feed_overrides::validate_feed_overrides(
            &self.feed_overrides,
            &self.max_feed_silence_seconds,
            &self.strategy.feeds,
            &mut errors,
        );
        validate_strategy_venue_compatibility(
            &self.strategy,
            &self.venues,
            self.listed_venues,
            &mut errors,
        );
        finish_validation(errors)
    }

    /// The venue that trades `instrument`, if any.
    pub fn venue_for(&self, instrument: &InstrumentId) -> Option<&VenueConfig> {
        self.venues
            .iter()
            .find(|venue| venue.instrument() == Some(instrument))
    }

    /// The config path of venue `index`, as the file names it: `venue` or
    /// `venues[index]`.
    pub fn venue_path(&self, index: usize) -> String {
        validation::venue_path(self.listed_venues, index)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

/// The environment variable a venue's signing key is read from when its
/// config sets no `private_key_env`.
pub const DEFAULT_PRIVATE_KEY_ENV: &str = "STRATEGY_PRIVATE_KEY";

/// How a venue uses its signing key, which decides what else may sign with
/// the same key.
mod key_use;
pub use key_use::KeyUse;

// Keep the accepted type names and the configs they select in one list.
macro_rules! venue_configs {
    ($($(#[$attr:meta])* $name:ident($config:ty),)*) => {
        #[derive(Clone, Debug, PartialEq)]
        pub enum VenueConfig {
            $($(#[$attr])* $name($config),)*
        }

        #[derive(Clone, Copy)]
        enum VenueType {
            $($name,)*
        }

        impl VenueType {
            fn parse(name: &str) -> Result<Self, String> {
                match name {
                    $(stringify!($name) => Ok(Self::$name),)*
                    _ => Err(format!("unknown venue type {name}")),
                }
            }

            fn name(self) -> &'static str {
                match self {
                    $(Self::$name => stringify!($name),)*
                }
            }

            fn parse_config(self, body: Value) -> serde_json::Result<VenueConfig> {
                match self {
                    $(Self::$name => serde_json::from_value(body).map(VenueConfig::$name),)*
                }
            }
        }

        impl VenueConfig {
            pub fn venue_type(&self) -> &'static str {
                match self {
                    $(Self::$name(_) => VenueType::$name.name(),)*
                }
            }
        }
    };
}

venue_configs! {
    AftermathPerps(AftermathPerpsVenueConfig),
    /// An ATLAS perp, traded with an instruction key bound to the account.
    Atlas(AtlasVenueConfig),
    /// Kuru's second-generation spot protocol. Besides the market, it takes
    /// `order_entry` (`relay`, the default, or `direct`) and `account_id`, the
    /// AccountCore account to trade: required for `relay`; for `direct` it
    /// defaults to the signer's own root account.
    Kuru2(KuruVenueConfig),
    Crystal(CrystalVenueConfig),
    Arcus(ArcusVenueConfig),
    EdgeX(EdgeXVenueConfig),
    Extended(ExtendedVenueConfig),
    HelloTrade(HelloTradeVenueConfig),
    Hyperliquid(HyperliquidVenueConfig),
    Kraken(KrakenVenueConfig),
    Lighter(LighterVenueConfig),
    Okx(OkxVenueConfig),
    /// A Phoenix Eternal perp on Solana, traded with a Solana wallet.
    Phoenix(PhoenixVenueConfig),
    Coinbase(CoinbaseVenueConfig),
    Based(BasedVenueConfig),
    Binance(BinanceVenueConfig),
    Bitget(BitgetVenueConfig),
    Bybit(BybitVenueConfig),
    Ondo(OndoVenueConfig),
    Qfex(QfexVenueConfig),
    Kalshi(KalshiVenueConfig),
    Travix(TravixVenueConfig),
    Polymarket(PolymarketVenueConfig),
    Univ3(Univ3VenueConfig),
    Univ4(Univ4VenueConfig),
}

impl<'de> Deserialize<'de> for VenueConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let mut value = Value::deserialize(deserializer)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| de::Error::custom("venue must be an object"))?;
        let venue_type = object
            .remove("type")
            .ok_or_else(|| de::Error::custom("venue.type: missing string field"))?;
        let venue_type = venue_type
            .as_str()
            .ok_or_else(|| de::Error::custom("venue.type: must be a string"))?;
        let venue_type = VenueType::parse(venue_type).map_err(de::Error::custom)?;
        reject_fee_fields(venue_type, object).map_err(de::Error::custom)?;
        venue_type.parse_config(value).map_err(de::Error::custom)
    }
}

/// Fee settings a venue config may not hold. A live config sets fees only
/// on a venue whose fills do not report them (`fills_report_fees` in
/// `monte_core::venue_capabilities`); elsewhere a fee setting would change
/// nothing, and whoever set it would think it did. HelloTrade's fees were
/// once fractions of notional and are now bps, so an old name is refused
/// rather than read 10,000 times too small.
fn reject_fee_fields(venue_type: VenueType, venue: &Map<String, Value>) -> Result<(), String> {
    let set = [
        "maker_fee_bps",
        "taker_fee_bps",
        "maker_fee_rate",
        "taker_fee_rate",
    ]
    .into_iter()
    .find(|field| venue.contains_key(*field));
    let Some(field) = set else {
        return Ok(());
    };
    // A venue type is its venue ID in another case: `Kuru2` trades `KURU2`
    // (except `AftermathPerps`, whose venue ID is `AFPERPS`).
    let venue_id = match venue_type {
        VenueType::AftermathPerps => "AFPERPS".to_owned(),
        other => other.name().to_ascii_uppercase(),
    };
    if venue_capabilities(&venue_id).fills_report_fees {
        let venue_type = venue_type.name();
        return Err(format!(
            "venue.{field}: {venue_type} fills report their own fee, so it is not configurable"
        ));
    }
    match field.strip_suffix("_rate") {
        Some(side) => Err(format!(
            "venue.{field}: renamed {side}_bps, in bps (0.0002 is 2)"
        )),
        None => Ok(()),
    }
}

impl VenueConfig {
    pub fn instrument(&self) -> Option<&InstrumentId> {
        match self {
            Self::AftermathPerps(config) => config.instrument.as_ref(),
            Self::Atlas(config) => config.instrument.as_ref(),
            Self::Kuru2(config) => config.instrument.as_ref(),
            Self::Crystal(config) => config.instrument.as_ref(),
            Self::Arcus(config) => config.instrument.as_ref(),
            Self::EdgeX(config) => config.instrument.as_ref(),
            Self::Extended(config) => config.instrument.as_ref(),
            Self::HelloTrade(config) => config.instrument.as_ref(),
            Self::Hyperliquid(config) => config.instrument.as_ref(),
            Self::Kraken(config) => config.instrument.as_ref(),
            Self::Lighter(config) => config.instrument.as_ref(),
            Self::Okx(config) => config.instrument.as_ref(),
            Self::Phoenix(config) => config.instrument.as_ref(),
            Self::Coinbase(config) => config.instrument.as_ref(),
            Self::Based(config) => config.instrument.as_ref(),
            Self::Binance(config) => config.instrument.as_ref(),
            Self::Bitget(config) => config.instrument.as_ref(),
            Self::Bybit(config) => config.instrument.as_ref(),
            Self::Ondo(config) => config.instrument.as_ref(),
            Self::Qfex(config) => config.instrument.as_ref(),
            Self::Kalshi(config) => config.instrument.as_ref(),
            Self::Travix(config) => config.instrument.as_ref(),
            Self::Polymarket(config) => config.instrument.as_ref(),
            Self::Univ3(config) => config.instrument.as_ref(),
            Self::Univ4(config) => config.instrument.as_ref(),
        }
    }

    /// The price tick the strategy engine rounds quotes to.
    /// The spot venue's `target_base_quantity`; `None` on a perpetual or
    /// when unset.
    pub fn target_base_quantity(&self) -> Option<f64> {
        match self {
            Self::Kuru2(venue) => venue.target_base_quantity,
            Self::Crystal(venue) => venue.target_base_quantity,
            Self::Arcus(_) | Self::EdgeX(_) => None,
            Self::Extended(venue) => venue.target_base_quantity,
            Self::Kraken(venue) => venue.target_base_quantity,
            Self::Okx(venue) => venue.target_base_quantity,
            Self::Based(venue) => venue.target_base_quantity,
            Self::Binance(venue) => venue.target_base_quantity,
            Self::Bybit(venue) if venue.category == Some(BybitCategoryConfig::Spot) => {
                venue.target_base_quantity
            }
            Self::Hyperliquid(venue) if venue.is_outcome() => venue.target_base_quantity,
            Self::Coinbase(venue) => venue.target_base_quantity,
            Self::Polymarket(venue) => venue.target_base_quantity,
            Self::Kalshi(venue) => (!venue.is_perp())
                .then_some(venue.target_base_quantity)
                .flatten(),
            Self::Univ3(venue) => venue.target_base_quantity,
            Self::Univ4(venue) => venue.target_base_quantity,
            Self::AftermathPerps(_)
            | Self::Atlas(_)
            | Self::Bitget(_)
            | Self::Bybit(_)
            | Self::HelloTrade(_)
            | Self::Hyperliquid(_)
            | Self::Lighter(_)
            | Self::Ondo(_)
            | Self::Phoenix(_)
            | Self::Qfex(_)
            | Self::Travix(_) => None,
        }
    }

    /// The environment variable holding the key this venue signs with:
    /// `private_key_env`, or `STRATEGY_PRIVATE_KEY` when unset. Venues of one
    /// strategy share a key only where their nonces cannot collide (see
    /// [`KeyUse::can_share`]).
    pub fn private_key_env(&self) -> &str {
        self.configured_private_key_env()
            .unwrap_or(DEFAULT_PRIVATE_KEY_ENV)
    }

    /// Whether the venue signs with `private_key_env` (`STRATEGY_PRIVATE_KEY`):
    /// an OKX, Based, Binance, Bitget, Bybit, Kalshi, or QFEX venue (which sign with API keys
    /// and secrets) holds none.
    pub fn signs_with_key(&self) -> bool {
        !matches!(
            self,
            Self::Okx(_)
                | Self::Based(_)
                | Self::Binance(_)
                | Self::Bitget(_)
                | Self::Bybit(_)
                | Self::Kalshi(_)
                | Self::Ondo(_)
                | Self::Qfex(_)
        )
    }

    /// How the venue uses its signing key; see [`KeyUse`].
    pub fn key_use(&self) -> KeyUse {
        match self {
            Self::Kuru2(config) => match config.params.get("order_entry").and_then(Value::as_str) {
                Some("direct") => KeyUse::AccountNonce,
                _ => KeyUse::RelayIntents,
            },
            Self::Crystal(_) | Self::Univ3(_) | Self::Univ4(_) => KeyUse::AccountNonce,
            Self::Phoenix(_) => KeyUse::SolanaBlockhash,
            Self::AftermathPerps(_)
            | Self::Atlas(_)
            | Self::Arcus(_)
            | Self::EdgeX(_)
            | Self::Extended(_)
            | Self::HelloTrade(_)
            | Self::Hyperliquid(_)
            | Self::Kalshi(_)
            | Self::Kraken(_)
            | Self::Lighter(_)
            | Self::Okx(_)
            | Self::Based(_)
            | Self::Binance(_)
            | Self::Bitget(_)
            | Self::Bybit(_)
            | Self::Coinbase(_)
            | Self::Polymarket(_)
            | Self::Ondo(_)
            | Self::Qfex(_)
            | Self::Travix(_) => KeyUse::Unshared,
        }
    }

    /// `private_key_env` as configured, `None` when it is left to default.
    pub fn configured_private_key_env(&self) -> Option<&str> {
        match self {
            Self::AftermathPerps(config) => config.private_key_env.as_deref(),
            Self::Atlas(config) => config.private_key_env.as_deref(),
            Self::Kuru2(config) => config.private_key_env.as_deref(),
            Self::Crystal(config) => config.private_key_env.as_deref(),
            Self::Arcus(config) => config.private_key_env.as_deref(),
            Self::EdgeX(config) => config.private_key_env.as_deref(),
            Self::Extended(config) => config.private_key_env.as_deref(),
            Self::HelloTrade(config) => config.private_key_env.as_deref(),
            Self::Hyperliquid(config) => config.private_key_env.as_deref(),
            Self::Kraken(config) => config.private_key_env.as_deref(),
            Self::Lighter(config) => config
                .primary_key()
                .map(|k| k.private_key_env.as_str())
                .or(config.private_key_env.as_deref()),
            Self::Phoenix(config) => config.private_key_env.as_deref(),
            Self::Okx(_)
            | Self::Based(_)
            | Self::Binance(_)
            | Self::Bitget(_)
            | Self::Bybit(_)
            | Self::Ondo(_)
            | Self::Qfex(_)
            | Self::Kalshi(_) => None,
            Self::Coinbase(config) => config.private_key_env.as_deref(),
            Self::Travix(config) => config.private_key_env.as_deref(),
            Self::Polymarket(config) => config.private_key_env.as_deref(),
            Self::Univ3(config) => config.private_key_env.as_deref(),
            Self::Univ4(config) => config.private_key_env.as_deref(),
        }
    }

    pub fn tick_size(&self) -> Option<f64> {
        match self {
            Self::AftermathPerps(config) => config.tick_size,
            Self::Atlas(config) => config.tick_size,
            Self::Kuru2(config) => config.tick_size,
            Self::Crystal(config) => config.tick_size,
            Self::Arcus(config) => config.tick_size,
            Self::EdgeX(config) => config.tick_size,
            Self::Extended(config) => config.tick_size,
            Self::HelloTrade(config) => config.tick_size,
            Self::Hyperliquid(config) => config.tick_size,
            Self::Kraken(config) => config.tick_size,
            Self::Lighter(config) => config.tick_size,
            Self::Okx(config) => config.tick_size,
            Self::Phoenix(config) => config.tick_size,
            Self::Coinbase(config) => config.tick_size,
            Self::Based(config) => config.tick_size,
            Self::Binance(config) => config.tick_size,
            Self::Bitget(config) => config.tick_size,
            Self::Bybit(config) => config.tick_size,
            Self::Ondo(config) => config.tick_size,
            Self::Qfex(config) => config.tick_size,
            Self::Kalshi(config) => config.tick_size,
            Self::Travix(config) => config.tick_size,
            Self::Polymarket(config) => config.tick_size,
            Self::Univ3(config) => config.tick_size,
            Self::Univ4(config) => config.tick_size,
        }
    }

    pub fn as_kuru2(&self) -> Option<&KuruVenueConfig> {
        match self {
            Self::Kuru2(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_atlas(&self) -> Option<&AtlasVenueConfig> {
        match self {
            Self::Atlas(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_crystal(&self) -> Option<&CrystalVenueConfig> {
        match self {
            Self::Crystal(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_extended(&self) -> Option<&ExtendedVenueConfig> {
        match self {
            Self::Extended(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_polymarket(&self) -> Option<&PolymarketVenueConfig> {
        match self {
            Self::Polymarket(config) => Some(config),
            _ => None,
        }
    }
    pub fn as_hellotrade(&self) -> Option<&HelloTradeVenueConfig> {
        match self {
            Self::HelloTrade(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_lighter(&self) -> Option<&LighterVenueConfig> {
        match self {
            Self::Lighter(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_okx(&self) -> Option<&OkxVenueConfig> {
        match self {
            Self::Okx(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_coinbase(&self) -> Option<&CoinbaseVenueConfig> {
        match self {
            Self::Coinbase(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_hyperliquid(&self) -> Option<&HyperliquidVenueConfig> {
        match self {
            Self::Hyperliquid(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_kraken(&self) -> Option<&KrakenVenueConfig> {
        match self {
            Self::Kraken(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_based(&self) -> Option<&BasedVenueConfig> {
        if let Self::Based(config) = self {
            Some(config)
        } else {
            None
        }
    }

    pub fn as_binance(&self) -> Option<&BinanceVenueConfig> {
        match self {
            Self::Binance(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_bybit(&self) -> Option<&BybitVenueConfig> {
        match self {
            Self::Bybit(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_qfex(&self) -> Option<&QfexVenueConfig> {
        match self {
            Self::Qfex(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_kalshi(&self) -> Option<&KalshiVenueConfig> {
        match self {
            Self::Kalshi(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_travix(&self) -> Option<&TravixVenueConfig> {
        match self {
            Self::Travix(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_univ3(&self) -> Option<&Univ3VenueConfig> {
        match self {
            Self::Univ3(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_univ4(&self) -> Option<&Univ4VenueConfig> {
        match self {
            Self::Univ4(config) => Some(config),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct PostTradeConfig {
    #[serde(default)]
    pub async_queue_capacity: Option<usize>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyConfig {
    #[serde(default, deserialize_with = "actor_config::deserialize_actors")]
    pub actors: Vec<ActorConfig>,
    #[serde(default)]
    pub signals: Vec<SignalConfig>,
    #[serde(default)]
    pub feeds: Vec<FeedConfig>,
    #[serde(default)]
    pub global_position_projectors: Vec<GlobalPositionProjectorConfig>,
    /// Removed fields, read only so strategy files that still set them to 0
    /// keep loading until they are rewritten; any other value is rejected. A
    /// live run starts from the account, and a simulation from its spec.
    #[serde(default, rename = "starting_position")]
    removed_starting_position: Option<f64>,
    #[serde(default, rename = "starting_positions")]
    removed_starting_positions: BTreeMap<InstrumentId, f64>,
    #[serde(default)]
    pub max_short_position: Option<f64>,
    /// Optional per-instrument price collar in basis points. When set for an
    /// instrument, `SubmitLimit`, `SubmitIoc`, and `ModifyLimit` intents whose
    /// price deviates further than this from the order reference price
    /// are blocked (`ModifyLimit` becomes a `Cancel`).
    #[serde(default)]
    pub max_order_price_deviation_bps: BTreeMap<InstrumentId, f64>,
    /// A Signal for both order checks. Unspecified instruments use their book.
    #[serde(
        default,
        deserialize_with = "price_collar::deserialize_order_reference_price"
    )]
    pub order_reference_price: Option<PriceSignalConfig>,
    #[serde(default)]
    pub feed_settings: BTreeMap<InstrumentId, FeedSettings>,
    /// Written `pnl_valuation` before the glossary rename; strategy files on
    /// hosts may still say so, and both are read until they are rewritten.
    #[serde(default, alias = "pnl_valuation")]
    pub pnl_mark_signal: Option<PnlMarkSignalConfig>,
    #[serde(deserialize_with = "deserialize_pnl_monitor_params")]
    pub pnl_monitor_params: PnlMonitorParams,
    /// When the strategy may place orders. Outside them it only cancels;
    /// without them it may at any time.
    #[serde(default)]
    pub trading_hours: Option<TradingHours>,
}

/// The runtime config embeds the strategy file, so errors in it say so.
fn deserialize_strategy<'de, D>(deserializer: D) -> Result<StrategyConfig, D::Error>
where
    D: Deserializer<'de>,
{
    // A Value would collapse duplicate instrument keys before the order
    // reference validator could check that their Signal IDs agree.
    StrategyConfig::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("strategy: {error}")))
}

fn deserialize_pnl_monitor_params<'de, D>(deserializer: D) -> Result<PnlMonitorParams, D::Error>
where
    D: Deserializer<'de>,
{
    actor_config::from_value_at("pnl_monitor_params", Value::deserialize(deserializer)?)
}

/// Which historical archive layout an instrument's feed replays from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveSource {
    Native,
    External,
}

/// What a feed does with its market data, beyond subscribing to it. Keyed by
/// instrument so the feeds themselves stay generated.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedSettings {
    /// How far from the midpoint a level venue's feed keeps book levels, in
    /// basis points. `0` keeps every level. Order-by-order venues keep every
    /// level whatever this says.
    #[serde(default)]
    pub max_book_depth_bps: Option<f64>,
    /// Override how the feed transitions from unseeded to valid.
    #[serde(default)]
    pub seeding_mode: Option<FeedSeedingMode>,
    /// Override `SourceExchange::trades_lead_the_book` for this instrument.
    #[serde(default)]
    pub trades_lead_the_book: Option<bool>,
    /// Override `SourceExchange::caps_book_depth` for this instrument.
    #[serde(default)]
    pub caps_book_depth: Option<bool>,
    /// Historical archive source (`native` or `external`).
    #[serde(default)]
    pub archive_source: Option<ArchiveSource>,
    /// External archive channel subdirectory (implies `external` when source is omitted).
    #[serde(default)]
    pub archive_channel: Option<String>,
    /// Whether the strategy needs this feed's book. While a book it needs is
    /// unseeded (as an empty snapshot leaves it) or crossed, no Actor runs,
    /// and a newly crossed one cancels every order
    /// (docs/architecture/feed-validity.md). `false` is for a book the
    /// strategy can quote without: its own venue's, which is empty when it
    /// is the only maker, or a reference its signals fall back from. That
    /// book holds no Actor back and cancels nothing. An Actor quoting its
    /// instrument runs while it has no levels, against an empty book, once
    /// the feed has shown some book, even an empty snapshot; until then only
    /// that Actor waits. A stale or gapped feed still holds the strategy
    /// either way. Defaults to `true`.
    #[serde(default = "requires_book_by_default")]
    pub requires_book: bool,
    /// How many seconds the feed may go silent before the strategy cancels
    /// every order and waits for it, live and in simulation. Unset, 30 s
    /// off-chain and 90 s on-chain. See "Silent feeds" in
    /// docs/architecture/feed-validity.md.
    #[serde(default)]
    pub max_feed_silence_seconds: Option<f64>,
}

impl Default for FeedSettings {
    fn default() -> Self {
        Self {
            max_book_depth_bps: None,
            seeding_mode: None,
            trades_lead_the_book: None,
            caps_book_depth: None,
            archive_source: None,
            archive_channel: None,
            requires_book: requires_book_by_default(),
            max_feed_silence_seconds: None,
        }
    }
}

/// The silence limits `feed_settings` sets, in seconds.
pub fn max_feed_silence_from_settings(
    feed_settings: &BTreeMap<InstrumentId, FeedSettings>,
) -> BTreeMap<InstrumentId, f64> {
    feed_settings
        .iter()
        .filter_map(|(instrument, settings)| {
            Some((instrument.clone(), settings.max_feed_silence_seconds?))
        })
        .collect()
}

fn requires_book_by_default() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq)]
pub enum PriceSignalConfig {
    Single(SignalId),
    ByInstrument(BTreeMap<InstrumentId, SignalId>),
}

pub use PriceSignalConfig as PnlMarkSignalConfig;

impl PriceSignalConfig {
    pub fn single(signal_id: impl Into<SignalId>) -> Self {
        Self::Single(signal_id.into())
    }

    pub fn signal_ids(&self) -> Vec<(Option<&InstrumentId>, &SignalId)> {
        match self {
            Self::Single(signal_id) => vec![(None, signal_id)],
            Self::ByInstrument(signals) => signals
                .iter()
                .map(|(instrument, signal_id)| (Some(instrument), signal_id))
                .collect(),
        }
    }
}

impl<'de> Deserialize<'de> for PriceSignalConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawPriceSignalConfig {
            Single(SignalId),
            ByInstrument(BTreeMap<InstrumentId, SignalId>),
        }

        match RawPriceSignalConfig::deserialize(deserializer)? {
            RawPriceSignalConfig::Single(signal_id) => Ok(Self::Single(signal_id)),
            RawPriceSignalConfig::ByInstrument(signals) => Ok(Self::ByInstrument(signals)),
        }
    }
}

impl StrategyConfig {
    /// Whether the strategy needs `instrument`'s book: see
    /// [`FeedSettings::requires_book`].
    pub fn feed_requires_book(&self, instrument: &InstrumentId) -> bool {
        (self.feed_settings.get(instrument)).is_none_or(|settings| settings.requires_book)
    }

    /// Whether the file still names `starting_position` or
    /// `starting_positions`. Validation has already rejected any value but 0;
    /// the field only needs deleting.
    pub fn names_removed_starting_position(&self) -> bool {
        self.removed_starting_position.is_some() || !self.removed_starting_positions.is_empty()
    }

    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        let mut errors = Vec::new();
        let signal_graph = validate_signals(&self.signals, registry, &mut errors);
        let global_projectors =
            validate_global_position_projectors(&self.global_position_projectors, &mut errors);
        validate_actors(
            &self.actors,
            &signal_graph.signal_ids,
            &global_projectors,
            &mut errors,
        );
        validate_feeds(&self.feeds, &mut errors);
        validate_feed_settings(&self.feed_settings, &self.feeds, &mut errors);
        validate_removed_starting_positions(
            self.removed_starting_position,
            &self.removed_starting_positions,
            &mut errors,
        );
        validate_optional_non_negative_number(
            self.max_short_position,
            "max_short_position",
            &mut errors,
        );
        validate_max_order_price_deviation_bps(
            &self.max_order_price_deviation_bps,
            &self.actors,
            &self.feeds,
            &mut errors,
        );
        validate_price_signal(
            self.order_reference_price.as_ref(),
            self,
            "order_reference_price",
            &mut errors,
        );
        validate_price_signal(
            self.pnl_mark_signal.as_ref(),
            self,
            "pnl_mark_signal",
            &mut errors,
        );
        validate_pnl_monitor_params(&self.pnl_monitor_params, &mut errors);
        finish_validation(errors)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct StrategyRunConfig {
    pub strategy: StrategyConfig,
    #[serde(default)]
    pub init_ts: Option<Value>,
    pub start_ts: Value,
    pub end_ts: Value,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

impl StrategyRunConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        self.strategy.validate_with_registry(registry)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct SignalSamplingConfig {
    #[serde(default)]
    pub samplers: Vec<SamplerConfig>,
    #[serde(default)]
    pub signals: Vec<SignalConfig>,
    pub output_signals: Vec<SignalId>,
    #[serde(default)]
    pub lookaheads: Vec<LookaheadConfig>,
    #[serde(default)]
    pub feeds: Vec<FeedConfig>,
    #[serde(default)]
    pub feed_settings: BTreeMap<InstrumentId, FeedSettings>,
    #[serde(default)]
    pub init_ts: Option<Value>,
    #[serde(default)]
    pub start_ts: Option<Value>,
    #[serde(default)]
    pub end_ts: Option<Value>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub output_path: Option<String>,
    #[serde(default)]
    pub output_format: Option<String>,
}

impl SignalSamplingConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        let mut errors = Vec::new();
        let signal_graph = validate_signals(&self.signals, registry, &mut errors);
        validate_output_signals(&self.output_signals, &signal_graph.signal_ids, &mut errors);
        validate_lookaheads(&self.lookaheads, &signal_graph.signal_ids, &mut errors);
        validate_samplers(
            &self.samplers,
            registry,
            &signal_graph.signal_ids,
            &mut errors,
        );
        validate_feeds(&self.feeds, &mut errors);
        validate_feed_settings(&self.feed_settings, &self.feeds, &mut errors);
        validate_output_format(self.output_format.as_deref(), &mut errors);
        finish_validation(errors)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests;

/// A strategy config no longer sets where a run starts: live, the account
/// knows (a perpetual's position, a spot account's base balance against the
/// venue's `target_base_quantity`), and a simulation sets `starting_positions`
/// in its spec. Files that still say 0 load, so prod strategies keep
/// restarting until they are rewritten.
fn validate_removed_starting_positions(
    starting_position: Option<f64>,
    starting_positions: &BTreeMap<InstrumentId, f64>,
    errors: &mut Vec<ValidationError>,
) {
    const MOVED: &str = "was removed from the strategy config: a live run starts from the \
                         account, and a simulation sets starting_positions in its spec";
    if starting_position.is_some_and(|position| position != 0.0) {
        errors.push(ValidationError::new("starting_position", MOVED));
    }
    for (instrument, position) in starting_positions {
        if *position != 0.0 {
            errors.push(ValidationError::new(
                format!("starting_positions.{instrument}"),
                MOVED,
            ));
        }
    }
}
