//! Assembling the QFEX live venue from runtime config and the environment.

use crate::RuntimeBuildError;
use crate::order_rules::qfex_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{QfexVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::qfex::{self, QfexCredentials, QfexLiveConfig, connect_qfex_live_venue};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QfexEndpoints {
    pub rest_url: String,
    pub websocket_url: String,
}

pub fn qfex_endpoints(venue: &QfexVenueConfig) -> QfexEndpoints {
    QfexEndpoints {
        rest_url: venue
            .rest_url
            .clone()
            .unwrap_or_else(|| qfex::DEFAULT_REST_URL.to_owned()),
        websocket_url: venue
            .websocket_url
            .clone()
            .unwrap_or_else(|| qfex::DEFAULT_TRADE_WS_URL.to_owned()),
    }
}

pub fn qfex_venue_config(venue: &VenueConfig) -> Result<&QfexVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Qfex(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn qfex_shutdown_grace(venue: &QfexVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn qfex_credentials(venue: &QfexVenueConfig) -> Result<QfexCredentials, String> {
    let key_env = venue.api_key_env();
    let secret_env = venue.api_secret_env();
    let api_key =
        std::env::var(key_env).map_err(|_| format!("missing QFEX API key env var {key_env}"))?;
    let api_secret = std::env::var(secret_env)
        .map_err(|_| format!("missing QFEX API secret env var {secret_env}"))?;
    if api_key.trim().is_empty() {
        return Err(format!("QFEX API key env var {key_env} is empty"));
    }
    if api_secret.trim().is_empty() {
        return Err(format!("QFEX API secret env var {secret_env} is empty"));
    }
    Ok(QfexCredentials::new(
        api_key,
        api_secret,
        venue.account_id.clone(),
        venue.builder_code.clone(),
    ))
}

/// Stable owner label for telemetry and startup position reads: subaccount
/// UUID when configured, otherwise the API key's short fingerprint.
pub fn qfex_account_label(venue: &QfexVenueConfig) -> Result<String, String> {
    if let Some(account_id) = venue
        .account_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(account_id.to_owned());
    }
    let creds = qfex_credentials(venue)?;
    Ok(monte_venues::signing::api_key_fingerprint(&creds.api_key))
}

/// Connect to QFEX and start the order-entry worker thread.
pub fn build_qfex_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = qfex_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let symbol = venue
        .symbol
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(RuntimeBuildError::MissingField("venue.symbol"))?;
    let endpoints = qfex_endpoints(venue);
    let credentials = qfex_credentials(venue).map_err(venue_error)?;

    // Claim the API key fingerprint (and subaccount ID if distinct).
    let key_fp = monte_venues::signing::api_key_fingerprint(&credentials.api_key);
    crate::wallet_lock::claim_qfex_key(&key_fp)?;
    if let Some(account_id) = &credentials.account_id {
        crate::wallet_lock::claim_qfex_account(account_id)?;
    }

    let (live, info) = connect_qfex_live_venue(QfexLiveConfig {
        rest_url: endpoints.rest_url,
        ws_url: endpoints.websocket_url,
        venue_symbol: symbol.to_string(),
        instrument,
        expected_tick_size: Some(tick_size),
        credentials,
        dark: venue.dark_enabled(),
        cancel_on_disconnect: venue.cancel_on_disconnect_enabled(),
        strict_other_market_check: true,
    })
    .map_err(|error| venue_error(error.to_string()))?;

    let order_rules = qfex_order_rules(&info.definition).map_err(venue_error)?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("QFEX: {message}"))
}
