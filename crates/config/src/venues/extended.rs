use crate::validation::{ValidationError, validate_order_caps};
use monte_core::InstrumentId;
use serde::Deserialize;

/// Default environment variable holding an Extended venue's API key (`X-Api-Key`).
pub const DEFAULT_EXTENDED_API_KEY_ENV: &str = "EXTENDED_API_KEY";

/// An Extended Exchange order-book perpetual or spot market, traded over
/// Extended's REST + private WebSocket API with an API key (`api_key_env`)
/// and a Starknet private key (`private_key_env`). The account's `l2Key` and
/// `l2Vault` are fetched from `GET /api/v1/user/account/info` at startup and
/// checked against the key derived from `private_key_env`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtendedVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Native Extended market name, e.g. `"BTC-USD"` or `"BTCSPOT-USD"`.
    #[serde(default)]
    pub market_name: Option<String>,
    /// Price tick the strategy rounds to; startup checks it against Extended's
    /// `tradingConfig.minPriceChange`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<ExtendedNetworkConfig>,
    /// Optional target leverage for perpetual markets (applied via `PATCH /api/v1/user/leverage`).
    #[serde(default)]
    pub leverage: Option<u32>,
    /// Extended's limit on requests per minute, or this process's share of it:
    /// the limit is per IP address. Defaults to 1,000.
    #[serde(default)]
    pub max_requests_per_minute: Option<u32>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Neutral base inventory for spot markets; ignored on perpetuals.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Environment variable holding Extended's `X-Api-Key`; defaults to `EXTENDED_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding Extended's Stark private key; defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl ExtendedVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_EXTENDED_API_KEY_ENV)
    }
}

pub type ExtendedNetworkConfig = super::NetworkConfig;

pub(crate) fn validate_extended_venue(
    venue: &ExtendedVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    match venue.instrument.as_ref() {
        None => errors.push(ValidationError::new(
            "venue.instrument",
            "missing string field",
        )),
        Some(instrument) if !instrument.as_str().starts_with("EXTENDED.") => {
            errors.push(ValidationError::new(
                "venue.instrument",
                "Extended instruments start with EXTENDED.",
            ));
        }
        Some(_) => {}
    }
    match venue.tick_size {
        None => errors.push(ValidationError::new(
            "venue.tick_size",
            "missing numeric field",
        )),
        Some(v) if !v.is_finite() || v <= 0.0 => {
            errors.push(ValidationError::new("venue.tick_size", "must be positive"));
        }
        Some(_) => {}
    }
    if venue
        .market_name
        .as_deref()
        .is_none_or(|s| s.trim().is_empty())
    {
        errors.push(ValidationError::new(
            "venue.market_name",
            "missing string field",
        ));
    }
    if let Some(lev) = venue.leverage {
        if lev == 0 {
            errors.push(ValidationError::new("venue.leverage", "must be at least 1"));
        } else if let Some(instrument) = venue.instrument.as_ref()
            && let Some((_, symbol)) = instrument.as_str().split_once('.')
            && !monte_core::is_perp_symbol(symbol)
            && lev > 1
        {
            errors.push(ValidationError::new(
                "venue.leverage",
                "spot markets on Extended always trade at 1x leverage",
            ));
        }
    }
    if venue
        .max_requests_per_minute
        .is_some_and(|limit| limit < 100)
    {
        errors.push(ValidationError::new(
            "venue.max_requests_per_minute",
            "must be at least 100, to leave room for cancels and dead-man switch refreshes",
        ));
    }
    if let Some(0) = venue.shutdown_grace_secs {
        errors.push(ValidationError::new(
            "venue.shutdown_grace_secs",
            "must be positive",
        ));
    }
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}
