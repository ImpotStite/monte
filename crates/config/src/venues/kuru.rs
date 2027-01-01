use crate::validation::{
    ValidationError, validate_positive_option, validate_positive_param,
    validate_required_string_option, validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;
use serde_json::{Map, Value};

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct KuruVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub market_address: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    /// See [`crate::CrystalVenueConfig::target_base_quantity`].
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`crate::KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

const KURU2_PARAMS: [&str; 7] = [
    "account_id",
    "gas",
    "max_fee_per_gas_gwei",
    "max_order_quantity",
    "max_order_quote_notional",
    "max_priority_fee_per_gas_gwei",
    "order_entry",
];

/// The gas limits a `direct` KURU2 venue may set in `venue.gas`.
const KURU2_GAS_FIELDS: [&str; 3] = ["ioc", "packed_base", "packed_per_op"];

/// `venue.gas` and the `venue.*_gwei` fee caps: what a `direct` venue's own
/// transactions pay. Under Relay, Kuru pays the gas, so they would do nothing
/// and are refused rather than ignored.
fn validate_kuru2_gas(venue: &KuruVenueConfig, direct: bool, errors: &mut Vec<ValidationError>) {
    if let Some(gas) = venue.params.get("gas") {
        match gas.as_object() {
            None => errors.push(ValidationError::new(
                "venue.gas",
                format!(
                    "must be an object with any of {}",
                    KURU2_GAS_FIELDS.join(", ")
                ),
            )),
            Some(gas) => {
                for (key, value) in gas {
                    let path = format!("venue.gas.{key}");
                    if !KURU2_GAS_FIELDS.contains(&key.as_str()) {
                        errors.push(ValidationError::new(
                            path,
                            format!(
                                "unknown gas field; expected one of {}",
                                KURU2_GAS_FIELDS.join(", ")
                            ),
                        ));
                    } else if value.as_u64().is_none_or(|gas| gas == 0) {
                        errors.push(ValidationError::new(
                            path,
                            "must be a positive whole number of gas",
                        ));
                    }
                }
            }
        }
    }
    let gwei = |key: &str| {
        venue.params.get(key).map(|value| {
            value
                .as_f64()
                .filter(|gwei| gwei.is_finite() && *gwei >= 0.0)
        })
    };
    let max_fee = gwei("max_fee_per_gas_gwei");
    let priority_fee = gwei("max_priority_fee_per_gas_gwei");
    if matches!(max_fee, Some(None) | Some(Some(0.0))) {
        errors.push(ValidationError::new(
            "venue.max_fee_per_gas_gwei",
            "must be a positive number of gwei",
        ));
    }
    if matches!(priority_fee, Some(None)) {
        errors.push(ValidationError::new(
            "venue.max_priority_fee_per_gas_gwei",
            "must be a number of gwei, 0 or more",
        ));
    }
    // Keep in sync with `monte_venues::evm::fees::DEFAULT_MAX_FEE_PER_GAS_WEI` (500 gwei).
    match (max_fee, priority_fee) {
        (Some(Some(max)), Some(Some(prio))) if prio > max => errors.push(ValidationError::new(
            "venue.max_priority_fee_per_gas_gwei",
            "is above venue.max_fee_per_gas_gwei",
        )),
        (None, Some(Some(prio))) if prio > 500.0 => errors.push(ValidationError::new(
            "venue.max_priority_fee_per_gas_gwei",
            "is above the default max fee ceiling (500 gwei); set venue.max_fee_per_gas_gwei explicitly",
        )),
        _ => {}
    }
    if !direct {
        for key in [
            "gas",
            "max_fee_per_gas_gwei",
            "max_priority_fee_per_gas_gwei",
        ] {
            if venue.params.contains_key(key) {
                errors.push(ValidationError::new(
                    format!("venue.{key}"),
                    "only applies with venue.order_entry direct: through Relay, Kuru pays the gas",
                ));
            }
        }
    }
}

/// KURU2 takes its own instruments, an AccountCore
/// `account_id` (a `uint40`), and `order_entry`; `symbol` is not needed.
/// `order_entry` is `relay` (the default: signed intents sent by Kuru Relay)
/// or `direct` (the signer's own transactions). Relay needs `account_id`,
/// since a Relay trading key owns no account.
pub(crate) fn validate_kuru2_venue(venue: &KuruVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "KURU2.", "Kuru2", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(
        venue.market_address.as_deref(),
        "venue.market_address",
        errors,
    );
    // A misspelt safety limit must fail loudly, not fall back to no limit.
    for key in venue.params.keys() {
        if !KURU2_PARAMS.contains(&key.as_str()) {
            errors.push(ValidationError::new(
                format!("venue.{key}"),
                format!(
                    "unknown Kuru2 field; expected one of {}",
                    KURU2_PARAMS.join(", ")
                ),
            ));
        }
    }
    if let Some(account_id) = venue.params.get("account_id")
        && !account_id
            .as_u64()
            .is_some_and(|id| id > 0 && id < (1 << 40))
    {
        errors.push(ValidationError::new(
            "venue.account_id",
            "must be a positive integer below 2^40",
        ));
    }
    match venue.params.get("order_entry").map(Value::as_str) {
        None | Some(Some("relay")) => {
            if !venue.params.contains_key("account_id") {
                errors.push(ValidationError::new(
                    "venue.account_id",
                    "is required when venue.order_entry is relay (the default); a Relay \
                     trading key owns no account, so name the owner's, or set \
                     venue.order_entry to direct",
                ));
            }
        }
        Some(Some("direct")) => {}
        _ => errors.push(ValidationError::new(
            "venue.order_entry",
            "must be \"relay\" or \"direct\"",
        )),
    }
    let direct = venue.params.get("order_entry").and_then(Value::as_str) == Some("direct");
    validate_kuru2_gas(venue, direct, errors);
    validate_kuru_order_params(venue, errors);
}

fn validate_kuru_order_params(venue: &KuruVenueConfig, errors: &mut Vec<ValidationError>) {
    if venue.params.contains_key("max_order_quantity") {
        validate_positive_param(&venue.params, "venue", "max_order_quantity", errors);
    }
    if venue.params.contains_key("max_order_quote_notional") {
        validate_positive_param(&venue.params, "venue", "max_order_quote_notional", errors);
    }
}
