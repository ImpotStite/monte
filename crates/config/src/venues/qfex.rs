use crate::ValidationError;
use crate::validation::{
    validate_nonzero_options, validate_order_caps, validate_positive_option,
    validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;

pub const DEFAULT_QFEX_API_KEY_ENV: &str = "QFEX_API_KEY";
pub const DEFAULT_QFEX_API_SECRET_ENV: &str = "QFEX_API_SECRET";

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QfexVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Native QFEX contract symbol, e.g. `AAPL-USD` or `US100-USD`. Required.
    #[serde(default)]
    pub symbol: Option<String>,
    /// Price tick the strategy rounds to: verified against QFEX `/refdata` at startup.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Optional REST base URL override (defaults to `https://api.qfex.com`).
    #[serde(default)]
    pub rest_url: Option<String>,
    /// Optional Trade WebSocket URL override (defaults to `wss://trade.qfex.com`).
    #[serde(default)]
    pub websocket_url: Option<String>,
    /// Optional QFEX subaccount UUID. When omitted, uses the primary account.
    #[serde(default)]
    pub account_id: Option<String>,
    /// Optional QFEX builder code UUID attached on Trade WebSocket auth.
    #[serde(default)]
    pub builder_code: Option<String>,
    /// Whether to set `dark: true` on `add_order` (private resting / private-only IOC).
    /// Defaults to `false` (displayed orders).
    #[serde(default)]
    pub dark: Option<bool>,
    /// Whether to send `cancel_on_disconnect: true` on Trade WebSocket auth.
    /// Defaults to `true`.
    #[serde(default)]
    pub cancel_on_disconnect: Option<bool>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the QFEX public API key; defaults to `QFEX_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the QFEX secret API key; defaults to `QFEX_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
}

impl QfexVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_QFEX_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_QFEX_API_SECRET_ENV)
    }

    pub fn dark_enabled(&self) -> bool {
        self.dark.unwrap_or(false)
    }

    pub fn cancel_on_disconnect_enabled(&self) -> bool {
        self.cancel_on_disconnect.unwrap_or(true)
    }
}

pub(crate) fn validate_qfex_venue(venue: &QfexVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "QFEX.", "QFEX", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    match venue.symbol.as_deref().map(str::trim) {
        None | Some("") => errors.push(ValidationError::new(
            "venue.symbol",
            "missing non-empty QFEX native symbol, e.g. AAPL-USD",
        )),
        Some(_) => {}
    }
    for (field, val) in [
        ("venue.rest_url", venue.rest_url.as_deref()),
        ("venue.websocket_url", venue.websocket_url.as_deref()),
        ("venue.account_id", venue.account_id.as_deref()),
        ("venue.builder_code", venue.builder_code.as_deref()),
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

pub(crate) fn validate_qfex_multi_venue(
    venues: &[crate::VenueConfig],
    listed_venues: bool,
    errors: &mut Vec<ValidationError>,
) {
    crate::validation::validate_distinct_api_key_envs(
        venues,
        listed_venues,
        "api_key_env",
        |venue| match venue {
            crate::VenueConfig::Qfex(qfex) => Some(qfex.api_key_env()),
            _ => None,
        },
        |paths, name| {
            format!(
                "{paths} all use QFEX API key {name}; give each QFEX venue its own API key and account"
            )
        },
        errors,
    );
    let mut by_account: std::collections::BTreeMap<String, Vec<usize>> =
        std::collections::BTreeMap::new();
    for (index, venue) in venues.iter().enumerate() {
        if let crate::VenueConfig::Qfex(qfex) = venue
            && let Some(id) = qfex
                .account_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            by_account
                .entry(id.to_ascii_lowercase())
                .or_default()
                .push(index);
        }
    }
    for (id, indices) in by_account {
        if indices.len() > 1 {
            let paths = indices
                .iter()
                .map(|&index| {
                    if listed_venues {
                        format!("venues[{index}].account_id")
                    } else {
                        "venue.account_id".to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            errors.push(ValidationError::new(
                if listed_venues {
                    format!("venues[{}].account_id", indices[0])
                } else {
                    "venue.account_id".to_string()
                },
                format!("{paths} all target QFEX account_id {id}; give each QFEX venue its own subaccount"),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeyUse, VenueConfig};

    #[test]
    fn validates_qfex_venue_config_fields_and_rejects_invalid() {
        let valid = r#"{
            "type": "Qfex",
            "instrument": "QFEX.AAPLUSDP",
            "symbol": "AAPL-USD",
            "tick_size": 0.01,
            "dark": true,
            "cancel_on_disconnect": false,
            "account_id": "11111111-1111-1111-1111-111111111111"
        }"#;
        let cfg: VenueConfig = serde_json::from_str(valid).unwrap();
        let qfex = cfg.as_qfex().expect("expected Qfex venue");
        assert_eq!(cfg.key_use(), KeyUse::Unshared);
        assert!(qfex.dark_enabled());
        assert!(!qfex.cancel_on_disconnect_enabled());
        assert_eq!(qfex.api_key_env(), DEFAULT_QFEX_API_KEY_ENV);
        assert_eq!(qfex.api_secret_env(), DEFAULT_QFEX_API_SECRET_ENV);
        let mut errs = Vec::new();
        validate_qfex_venue(qfex, &mut errs);
        assert!(errs.is_empty(), "expected valid config, got {errs:?}");

        let invalid = r#"{
            "type": "Qfex",
            "instrument": "BINANCE.BTCUSDTP",
            "symbol": "  ",
            "tick_size": -0.01,
            "rest_url": "",
            "websocket_url": "  ",
            "account_id": "",
            "builder_code": " ",
            "api_key_env": "123BAD",
            "api_secret_env": "BAD NAME"
        }"#;
        let bad: VenueConfig = serde_json::from_str(invalid).unwrap();
        let mut errs = Vec::new();
        validate_qfex_venue(bad.as_qfex().unwrap(), &mut errs);
        let fields: Vec<&str> = errs.iter().map(|e| e.path.as_str()).collect();
        for expected in [
            "venue.instrument",
            "venue.symbol",
            "venue.tick_size",
            "venue.rest_url",
            "venue.websocket_url",
            "venue.account_id",
            "venue.builder_code",
            "venue.api_key_env",
            "venue.api_secret_env",
        ] {
            assert!(
                fields.contains(&expected),
                "expected error on {expected}, got: {fields:?}"
            );
        }
    }

    #[test]
    fn rejects_multi_venue_qfex_shared_api_key_or_account_id() {
        let shared_key = r#"{
            "strategy_id": "Test:qfex",
            "strategy": {
                "pnl_monitor_params": {"drawdown_reduce": 50, "drawdown_shutdown": 100},
                "signals": [],
                "actors": [],
                "feeds": []
            },
            "venues": [
                {"type": "Qfex", "instrument": "QFEX.AAPLUSDP", "symbol": "AAPL-USD", "tick_size": 0.01},
                {"type": "Qfex", "instrument": "QFEX.NVDAUSDP", "symbol": "NVDA-USD", "tick_size": 0.01}
            ]
        }"#;
        let cfg: crate::RuntimeConfig = serde_json::from_str(shared_key).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("all use QFEX API key"),
            "expected shared QFEX API key error, got {err}"
        );

        let shared_acct = r#"{
            "strategy_id": "Test:qfex",
            "strategy": {
                "pnl_monitor_params": {"drawdown_reduce": 50, "drawdown_shutdown": 100},
                "signals": [],
                "actors": [],
                "feeds": []
            },
            "venues": [
                {"type": "Qfex", "instrument": "QFEX.AAPLUSDP", "symbol": "AAPL-USD", "tick_size": 0.01, "api_key_env": "QFEX_K1", "account_id": "Acct-1"},
                {"type": "Qfex", "instrument": "QFEX.NVDAUSDP", "symbol": "NVDA-USD", "tick_size": 0.01, "api_key_env": "QFEX_K2", "account_id": "acct-1"}
            ]
        }"#;
        let cfg2: crate::RuntimeConfig = serde_json::from_str(shared_acct).unwrap();
        let err2 = cfg2.validate().unwrap_err().to_string();
        assert!(
            err2.contains("all target QFEX account_id"),
            "expected shared QFEX account_id error, got {err2}"
        );
    }
}
