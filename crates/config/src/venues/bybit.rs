use crate::validation::{
    ValidationError, validate_env_names, validate_nonzero_options, validate_order_caps,
    validate_positive_option, validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;

/// A Bybit spot or linear perpetual market, traded over Bybit V5 websockets
/// (Private WS + Trade WS) and REST with an HMAC API key and secret.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BybitVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must be a multiple of Bybit's `tickSize`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Product category: `spot` or `linear` (perpetual).
    #[serde(default)]
    pub category: Option<BybitCategoryConfig>,
    /// Bybit's symbol, e.g. `BTCUSDT`.
    #[serde(default)]
    pub symbol: Option<String>,
    /// Linear perpetual only (required for `linear`, refused for `spot`):
    /// cross-margin leverage, e.g. 5 for 5x. Startup sets it on the account.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Spot only (required to trade spot live, refused for `linear`): the base
    /// balance the account holds when flat.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<BybitNetworkConfig>,
    /// Environment variable holding the Bybit API key; defaults to `BYBIT_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the Bybit API secret; defaults to `BYBIT_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BybitCategoryConfig {
    Spot,
    Linear,
}

pub type BybitNetworkConfig = super::NetworkConfig;

/// The environment variables a Bybit venue reads its API key and secret from
/// when its config names none.
pub const DEFAULT_BYBIT_API_KEY_ENV: &str = "BYBIT_API_KEY";
pub const DEFAULT_BYBIT_API_SECRET_ENV: &str = "BYBIT_API_SECRET";

impl BybitVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_BYBIT_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_BYBIT_API_SECRET_ENV)
    }
}

pub(crate) fn validate_bybit_venue(venue: &BybitVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "BYBIT.", "Bybit", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    let symbol = venue.symbol.as_deref();
    match symbol {
        None | Some("") => errors.push(ValidationError::new(
            "venue.symbol",
            "missing non-empty string field",
        )),
        Some(sym)
            if !sym
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) =>
        {
            errors.push(ValidationError::new(
                "venue.symbol",
                "must be uppercase ASCII letters and digits, e.g. BTCUSDT",
            ));
        }
        Some(_) => {}
    }
    match venue.category {
        None => errors.push(ValidationError::new(
            "venue.category",
            "missing string field: spot or linear",
        )),
        Some(BybitCategoryConfig::Spot) => {
            if let (Some(inst), Some(sym)) = (venue.instrument.as_ref(), symbol)
                && !sym.is_empty()
            {
                let expected = format!("BYBIT.{sym}");
                if inst.as_str() != expected {
                    errors.push(ValidationError::new(
                        "venue.instrument",
                        format!("Bybit spot symbol {sym} must use instrument {expected}"),
                    ));
                }
            }
            if venue.leverage.is_some() {
                errors.push(ValidationError::new(
                    "venue.leverage",
                    "only used for linear perpetuals, not spot",
                ));
            }
        }
        Some(BybitCategoryConfig::Linear) => {
            if let (Some(inst), Some(sym)) = (venue.instrument.as_ref(), symbol)
                && !sym.is_empty()
            {
                let expected = format!("BYBIT.{sym}P");
                if inst.as_str() != expected {
                    errors.push(ValidationError::new(
                        "venue.instrument",
                        format!("Bybit linear symbol {sym} must use instrument {expected}"),
                    ));
                }
            }
            if let Some(leverage) =
                validate_positive_option(venue.leverage, "venue.leverage", errors)
                && leverage < 1.0
            {
                errors.push(ValidationError::new("venue.leverage", "must be at least 1"));
            }
            if venue.target_base_quantity.is_some() {
                errors.push(ValidationError::new(
                    "venue.target_base_quantity",
                    "only used for spot, not linear perpetuals",
                ));
            }
        }
    }
    validate_env_names(
        &[
            (venue.api_key_env.as_deref(), "venue.api_key_env"),
            (venue.api_secret_env.as_deref(), "venue.api_secret_env"),
        ],
        errors,
    );
    validate_nonzero_options(
        &[(venue.shutdown_grace_secs, "venue.shutdown_grace_secs")],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}
