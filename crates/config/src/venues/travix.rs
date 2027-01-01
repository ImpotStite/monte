use crate::ValidationError;
use crate::validation::{
    validate_nonzero_options, validate_order_caps, validate_positive_option,
    validate_venue_instrument,
};
use monte_core::InstrumentId;
use serde::Deserialize;

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TravixVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to: a whole number of the contract's `price_tick`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Native Travix contract symbol, e.g. `BTC-USDC` or `H100-USDC`. Required.
    #[serde(default)]
    pub pair_name: Option<String>,
    /// Deployment environment; defaults to mainnet (`https://beta.perp.travix.finance`).
    #[serde(default)]
    pub network: Option<TravixNetworkConfig>,
    /// Optional REST base URL override.
    #[serde(default)]
    pub rest_url: Option<String>,
    /// Optional WebSocket URL override.
    #[serde(default)]
    pub websocket_url: Option<String>,
    /// Optional leverage override (positive integer, within contract `max_leverage`).
    #[serde(default)]
    pub leverage: Option<u32>,
    /// Optional margin mode: `1` = isolated, `2` = cross (defaults to `2`).
    #[serde(default)]
    pub margin_type: Option<u8>,
    /// The most submits, and separately the most cancels, awaiting a reply at
    /// once (defaults to `16`). More wait in a queue.
    #[serde(default)]
    pub max_requests_in_flight: Option<usize>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the EVM wallet private key; defaults to
    /// `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TravixNetworkConfig {
    #[default]
    Mainnet,
    Staging,
}

pub(crate) fn validate_travix_venue(
    venue: &TravixVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    validate_venue_instrument(venue.instrument.as_ref(), "TRAVIX.", "Travix", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    match venue.pair_name.as_deref().map(str::trim) {
        None | Some("") => errors.push(ValidationError::new(
            "venue.pair_name",
            "missing non-empty Travix contract symbol, e.g. BTC-USDC",
        )),
        Some(_) => {}
    }
    if let Some(0) = venue.leverage {
        errors.push(ValidationError::new(
            "venue.leverage",
            "must be a positive integer",
        ));
    }
    if let Some(0) = venue.max_requests_in_flight {
        errors.push(ValidationError::new(
            "venue.max_requests_in_flight",
            "must be a positive integer",
        ));
    }
    if let Some(mt) = venue.margin_type
        && mt != 1
        && mt != 2
    {
        errors.push(ValidationError::new(
            "venue.margin_type",
            "must be 1 (isolated) or 2 (cross)",
        ));
    }
    if let Some(url) = venue.rest_url.as_deref()
        && url.trim().is_empty()
    {
        errors.push(ValidationError::new(
            "venue.rest_url",
            "must not be blank when provided",
        ));
    }
    if let Some(url) = venue.websocket_url.as_deref()
        && url.trim().is_empty()
    {
        errors.push(ValidationError::new(
            "venue.websocket_url",
            "must not be blank when provided",
        ));
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeyUse, VenueConfig};

    #[test]
    fn validates_travix_venue_config_fields_and_rejects_invalid() {
        let valid = r#"{
            "type": "Travix",
            "instrument": "TRAVIX.MONUSDCP",
            "pair_name": "MON-USDC",
            "tick_size": 0.00001,
            "network": "staging",
            "leverage": 5,
            "margin_type": 2,
            "max_requests_in_flight": 32
        }"#;
        let cfg: VenueConfig = serde_json::from_str(valid).unwrap();
        let travix = cfg.as_travix().expect("expected Travix venue");
        assert_eq!(cfg.key_use(), KeyUse::Unshared);
        assert_eq!(travix.max_requests_in_flight, Some(32));
        let mut errs = Vec::new();
        validate_travix_venue(travix, &mut errs);
        assert!(errs.is_empty(), "expected valid config, got {errs:?}");

        let invalid = r#"{
            "type": "Travix",
            "instrument": "BINANCE.MONUSDTP",
            "pair_name": "   ",
            "tick_size": 0.0,
            "leverage": 0,
            "margin_type": 3,
            "max_requests_in_flight": 0,
            "rest_url": "  ",
            "websocket_url": ""
        }"#;
        let bad: VenueConfig = serde_json::from_str(invalid).unwrap();
        let mut errs = Vec::new();
        validate_travix_venue(bad.as_travix().unwrap(), &mut errs);
        let fields: Vec<&str> = errs.iter().map(|e| e.path.as_str()).collect();
        for expected in [
            "venue.instrument",
            "venue.pair_name",
            "venue.tick_size",
            "venue.leverage",
            "venue.margin_type",
            "venue.max_requests_in_flight",
            "venue.rest_url",
            "venue.websocket_url",
        ] {
            assert!(
                fields.contains(&expected),
                "expected error on {expected}, got: {fields:?}"
            );
        }
    }

    #[test]
    fn travix_venue_cannot_share_signing_key() {
        let v1: VenueConfig = serde_json::from_str(
            r#"{
                "type": "Travix",
                "instrument": "TRAVIX.MONUSDCP",
                "pair_name": "MON-USDC",
                "tick_size": 0.00001
            }"#,
        )
        .unwrap();
        let v2: VenueConfig = serde_json::from_str(
            r#"{
                "type": "Travix",
                "instrument": "TRAVIX.BTCUSDCP",
                "pair_name": "BTC-USDC",
                "tick_size": 0.1
            }"#,
        )
        .unwrap();
        assert!(!KeyUse::can_share(&[v1.key_use(), v2.key_use()]));
        assert!(!KeyUse::can_share(&[v1.key_use(), KeyUse::AccountNonce]));
        assert!(KeyUse::can_share(&[v1.key_use()]));
    }
}
