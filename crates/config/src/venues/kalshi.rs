use crate::ValidationError;
use crate::validation::{
    validate_nonzero_options, validate_order_caps, validate_positive_option,
    validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;

pub const DEFAULT_KALSHI_API_KEY_ENV: &str = "KALSHI_API_KEY_ID";
pub const DEFAULT_KALSHI_PRIVATE_KEY_ENV: &str = "KALSHI_PRIVATE_KEY_PEM";

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KalshiVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Product category: `"event"` (default, binary contracts under `trade-api/v2`)
    /// or `"perp"` (margin perpetual futures under `trade-api/v2/margin`).
    #[serde(default)]
    pub category: Option<String>,
    /// Native Kalshi market ticker, e.g. `HIGHNY-24JAN01-T60` or `KXBTCPERP`.
    #[serde(default)]
    pub ticker: Option<String>,
    /// Price tick the strategy rounds to: verified against Kalshi REST at startup.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Kalshi environment: `"prod"` (default) or `"demo"`.
    #[serde(default)]
    pub environment: Option<String>,
    /// Neutral contract holding when flat for event markets (required for live
    /// `event` trading; omitted for `perp`, which reads signed account position).
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Optional Kalshi subaccount number (`0` for primary, `1..=63` for subaccounts).
    #[serde(default)]
    pub subaccount: Option<u32>,
    /// Self-trade prevention mode: `"taker_at_cross"` (default) or `"maker"`.
    #[serde(default)]
    pub self_trade_prevention: Option<String>,
    /// Whether to set `cancel_order_on_pause: true` on submitted orders (default `true`).
    #[serde(default)]
    pub cancel_order_on_pause: Option<bool>,
    /// Optional REST base URL override (defaults to `https://external-api.kalshi.com/trade-api/v2`
    /// or demo equivalent).
    #[serde(default)]
    pub rest_url: Option<String>,
    /// Optional User WebSocket URL override (defaults to `wss://user-ws.kalshi.com/trade-api/ws/v2`
    /// for events or `wss://margin-user-ws.kalshi.com/trade-api/ws/v2/margin` for perps).
    #[serde(default)]
    pub websocket_url: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the Kalshi API key ID; defaults to `KALSHI_API_KEY_ID`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the Kalshi private key PEM (Ed25519 or RSA);
    /// defaults to `KALSHI_PRIVATE_KEY_PEM`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl KalshiVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_KALSHI_API_KEY_ENV)
    }

    pub fn private_key_env(&self) -> &str {
        self.private_key_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_KALSHI_PRIVATE_KEY_ENV)
    }

    pub fn category_str(&self) -> &str {
        self.category
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("event")
    }

    pub fn is_perp(&self) -> bool {
        matches!(
            self.category_str().to_ascii_lowercase().as_str(),
            "perp" | "perps" | "margin"
        )
    }

    pub fn environment_str(&self) -> &str {
        self.environment
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("prod")
    }

    pub fn cancel_order_on_pause_enabled(&self) -> bool {
        self.cancel_order_on_pause.unwrap_or(true)
    }
}

pub(crate) fn validate_kalshi_venue(venue: &KalshiVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "KALSHI.", "Kalshi", errors);
    if let Some(instrument) = venue.instrument.as_ref() {
        let is_perp_id = instrument.as_str().starts_with("KALSHI.PERP.");
        if venue.is_perp() && !is_perp_id {
            errors.push(ValidationError::new(
                "venue.instrument",
                "Kalshi perp category requires a KALSHI.PERP.<SYMBOL> instrument",
            ));
        } else if !venue.is_perp() && is_perp_id {
            errors.push(ValidationError::new(
                "venue.instrument",
                "KALSHI.PERP.<SYMBOL> instrument requires venue.category = \"perp\"",
            ));
        }
    }
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    match venue.ticker.as_deref().map(str::trim) {
        None | Some("") => errors.push(ValidationError::new(
            "venue.ticker",
            "missing non-empty Kalshi native ticker, e.g. HIGHNY-24JAN01-T60 or KXBTCPERP",
        )),
        Some(t) => {
            if t.len() > 128
                || !t
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            {
                errors.push(ValidationError::new(
                    "venue.ticker",
                    "must be at most 128 ASCII alphanumeric, '-', '_', or '.' characters",
                ));
            }
        }
    }
    if let Some(cat) = venue.category.as_deref().map(str::trim) {
        if !matches!(
            cat.to_ascii_lowercase().as_str(),
            "event" | "events" | "prediction" | "predictions" | "perp" | "perps" | "margin"
        ) {
            errors.push(ValidationError::new(
                "venue.category",
                "must be \"event\" or \"perp\"",
            ));
        }
    }
    if let Some(env) = venue.environment.as_deref().map(str::trim) {
        if !matches!(
            env.to_ascii_lowercase().as_str(),
            "prod" | "production" | "demo" | "sandbox"
        ) {
            errors.push(ValidationError::new(
                "venue.environment",
                "must be \"prod\" or \"demo\"",
            ));
        }
    }
    if let Some(stp) = venue.self_trade_prevention.as_deref().map(str::trim) {
        if !matches!(
            stp.to_ascii_lowercase().as_str(),
            "taker_at_cross" | "maker"
        ) {
            errors.push(ValidationError::new(
                "venue.self_trade_prevention",
                "must be \"taker_at_cross\" or \"maker\"",
            ));
        }
    }
    if let Some(sub) = venue.subaccount
        && sub > 63
    {
        errors.push(ValidationError::new(
            "venue.subaccount",
            "must be between 0 and 63",
        ));
    }
    if let Some(tbq) = venue.target_base_quantity {
        if venue.is_perp() {
            errors.push(ValidationError::new(
                "venue.target_base_quantity",
                "is not allowed for Kalshi perp markets (perps read signed account position)",
            ));
        } else if !tbq.is_finite() {
            errors.push(ValidationError::new(
                "venue.target_base_quantity",
                "must be a finite number",
            ));
        }
    }
    for (field, val) in [
        ("venue.rest_url", venue.rest_url.as_deref()),
        ("venue.websocket_url", venue.websocket_url.as_deref()),
    ] {
        if let Some(s) = val
            && s.trim().is_empty()
        {
            errors.push(ValidationError::new(
                field,
                "must not be blank when provided",
            ));
        }
    }
    crate::validation::validate_env_names(
        &[
            (venue.api_key_env.as_deref(), "venue.api_key_env"),
            (venue.private_key_env.as_deref(), "venue.private_key_env"),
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

pub(crate) fn validate_kalshi_multi_venue(
    venues: &[crate::VenueConfig],
    listed_venues: bool,
    errors: &mut Vec<ValidationError>,
) {
    crate::validation::validate_distinct_api_key_envs(
        venues,
        listed_venues,
        "api_key_env",
        |venue| match venue {
            crate::VenueConfig::Kalshi(kalshi) => Some(kalshi.api_key_env()),
            _ => None,
        },
        |paths, name| {
            format!(
                "{paths} all use Kalshi API key {name}; give each Kalshi venue its own API key and subaccount"
            )
        },
        errors,
    );
    crate::validation::validate_distinct_api_key_envs(
        venues,
        listed_venues,
        "private_key_env",
        |venue| match venue {
            crate::VenueConfig::Kalshi(kalshi) => Some(kalshi.private_key_env()),
            _ => None,
        },
        |paths, name| {
            format!(
                "{paths} all use Kalshi private key {name}; give each Kalshi venue its own API key and private key"
            )
        },
        errors,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VenueConfig;

    #[test]
    fn validates_kalshi_event_and_perp_configs() {
        let event_cfg: VenueConfig = serde_json::from_value(serde_json::json!({
            "type": "Kalshi",
            "instrument": "KALSHI.HIGHNY-24JAN01-T60",
            "category": "event",
            "ticker": "HIGHNY-24JAN01-T60",
            "tick_size": 0.01,
            "target_base_quantity": 0.0,
            "environment": "demo",
            "subaccount": 0
        }))
        .unwrap();
        let kalshi = event_cfg.as_kalshi().expect("expected Kalshi venue");
        assert!(!kalshi.is_perp());
        assert_eq!(kalshi.api_key_env(), DEFAULT_KALSHI_API_KEY_ENV);
        assert_eq!(kalshi.private_key_env(), DEFAULT_KALSHI_PRIVATE_KEY_ENV);
        let mut errs = Vec::new();
        validate_kalshi_venue(kalshi, &mut errs);
        assert!(errs.is_empty(), "unexpected errors: {errs:?}");

        let perp_cfg: VenueConfig = serde_json::from_value(serde_json::json!({
            "type": "Kalshi",
            "instrument": "KALSHI.PERP.BTCUSDP",
            "category": "perp",
            "ticker": "KXBTCPERP",
            "tick_size": 0.0001
        }))
        .unwrap();
        let perp = perp_cfg.as_kalshi().expect("expected Kalshi perp venue");
        assert!(perp.is_perp());
        let mut errs = Vec::new();
        validate_kalshi_venue(perp, &mut errs);
        assert!(errs.is_empty(), "unexpected errors: {errs:?}");
    }
}
