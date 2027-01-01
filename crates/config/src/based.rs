//! Configuration and validation for Based (Atlas on LayerZero's Zero chain).

use crate::VenueConfig;
use crate::validation::{
    ValidationError, validate_distinct_api_key_envs, validate_env_names, validate_nonzero_options,
    validate_order_caps, validate_positive_option, validate_required_string_option,
    validate_venue_instrument, validate_whole_leverage,
};
use monte_core::InstrumentId;
use serde::Deserialize;

/// A Based (Atlas on LayerZero's Zero chain) perpetual or spot market, traded
/// over the Based REST API and listenKey User Data Stream (`docs.based.trade`).
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BasedVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to: a whole multiple of `PRICE_FILTER.tickSize`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// `perp` (USD-M perpetual on Atlas, primary) or `spot`. Optional: inferred
    /// from `instrument` when unset, and checked against `instrument` when set.
    #[serde(default)]
    pub category: Option<BasedCategoryConfig>,
    /// Based symbol as `exchangeInfo` spells it, e.g. `BTCUSDT`. Required.
    #[serde(default)]
    pub symbol: Option<String>,
    /// Perpetual only: initial leverage cap set via `POST /fapi/v1/leverage`,
    /// a whole number such as 5 for 5x. Required for `perp`, forbidden for `spot`.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Spot only: base balance the account holds when flat.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Defaults to mainnet (`https://api.based.trade`).
    #[serde(default)]
    pub network: Option<BasedNetworkConfig>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the Based API key; defaults to `BASED_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the Based API secret (HMAC-SHA256 secret or
    /// Ed25519 PKCS#8 PEM); defaults to `BASED_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BasedCategoryConfig {
    Spot,
    Perp,
}

pub type BasedNetworkConfig = crate::NetworkConfig;

pub const DEFAULT_BASED_API_KEY_ENV: &str = "BASED_API_KEY";
pub const DEFAULT_BASED_API_SECRET_ENV: &str = "BASED_API_SECRET";

impl BasedVenueConfig {
    /// Resolved category: explicit `category`, or inferred from `instrument`
    /// (`BASED.BTCUSDTP` -> `Perp`, `BASED.BTCUSDT` -> `Spot`).
    pub fn resolved_category(&self) -> Option<BasedCategoryConfig> {
        if let Some(category) = self.category {
            return Some(category);
        }
        let symbol = self.instrument.as_ref()?.as_str().strip_prefix("BASED.")?;
        Some(if monte_core::is_perp_symbol(symbol) {
            BasedCategoryConfig::Perp
        } else {
            BasedCategoryConfig::Spot
        })
    }

    pub fn is_perp(&self) -> bool {
        self.resolved_category() == Some(BasedCategoryConfig::Perp)
    }

    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_BASED_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_BASED_API_SECRET_ENV)
    }
}

pub(crate) fn validate_distinct_based_api_keys(
    venues: &[VenueConfig],
    listed_venues: bool,
    errors: &mut Vec<ValidationError>,
) {
    validate_distinct_api_key_envs(
        venues,
        listed_venues,
        "api_key_env",
        |venue| match venue {
            VenueConfig::Based(based) => Some(based.api_key_env()),
            _ => None,
        },
        |paths, name| {
            format!(
                "{paths} all use Based API key {name}; give each Based venue its own API key and account"
            )
        },
        errors,
    );
}

pub(crate) fn validate_based_venue(venue: &BasedVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "BASED.", "Based", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(venue.symbol.as_deref(), "venue.symbol", errors);
    if let Some(symbol) = venue.symbol.as_deref()
        && (symbol.is_empty()
            || !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()))
    {
        errors.push(ValidationError::new(
            "venue.symbol",
            "must be uppercase ASCII letters and digits, e.g. BTCUSDT",
        ));
    }

    let inferred = venue
        .instrument
        .as_ref()
        .and_then(|id| id.as_str().strip_prefix("BASED."))
        .map(|sym| {
            if monte_core::is_perp_symbol(sym) {
                BasedCategoryConfig::Perp
            } else {
                BasedCategoryConfig::Spot
            }
        });
    if let (Some(explicit), Some(inferred)) = (venue.category, inferred)
        && explicit != inferred
    {
        errors.push(ValidationError::new(
            "venue.category",
            "does not match venue.instrument (perp instruments end in P)",
        ));
    }

    match venue.resolved_category() {
        Some(BasedCategoryConfig::Perp) => {
            validate_whole_leverage(venue.leverage, errors);
            if venue.target_base_quantity.is_some() {
                errors.push(ValidationError::new(
                    "venue.target_base_quantity",
                    "only used for Based spot; perps read position from the account",
                ));
            }
        }
        Some(BasedCategoryConfig::Spot) => {
            if venue.leverage.is_some() {
                errors.push(ValidationError::new(
                    "venue.leverage",
                    "only used for Based perp, not spot",
                ));
            }
        }
        None => {}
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

pub(crate) fn spot_modify_error(venue: &str, instrument: &str) -> Option<&'static str> {
    (venue == "BASED"
        && instrument
            .strip_prefix("BASED.")
            .is_some_and(|symbol| !monte_core::is_perp_symbol(symbol)))
    .then_some(
        "BASED spot has no native modify; use cancel_then_submit, cancel_and_submit, or submit_then_cancel",
    )
}
