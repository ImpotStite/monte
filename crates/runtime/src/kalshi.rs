//! Assembling the Kalshi live venue (Event V2 or Perp/Margin) from runtime
//! config and the environment.

use crate::RuntimeBuildError;
use crate::order_rules::kalshi_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{KalshiVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::kalshi::rest::SelfTradePrevention;
use monte_venues::kalshi::{
    KalshiCategory, KalshiCredentials, KalshiEnvironment, KalshiLiveConfig,
    connect_kalshi_live_venue,
};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KalshiEndpoints {
    pub rest_url: String,
    pub user_ws_url: String,
}

pub fn kalshi_category(venue: &KalshiVenueConfig) -> Result<KalshiCategory, String> {
    KalshiCategory::parse(venue.category_str())
}

pub fn kalshi_environment(venue: &KalshiVenueConfig) -> Result<KalshiEnvironment, String> {
    match venue.environment_str().to_ascii_lowercase().as_str() {
        "prod" | "production" => Ok(KalshiEnvironment::Prod),
        "demo" | "sandbox" => Ok(KalshiEnvironment::Demo),
        other => Err(format!(
            "invalid Kalshi environment {other:?} (expected \"prod\" or \"demo\")"
        )),
    }
}

pub fn kalshi_endpoints(venue: &KalshiVenueConfig) -> Result<KalshiEndpoints, String> {
    let env = kalshi_environment(venue)?;
    let cat = kalshi_category(venue)?;
    Ok(KalshiEndpoints {
        rest_url: venue
            .rest_url
            .clone()
            .unwrap_or_else(|| env.default_rest_url().to_owned()),
        user_ws_url: venue
            .websocket_url
            .clone()
            .unwrap_or_else(|| env.default_user_ws_url(cat).to_owned()),
    })
}

pub fn kalshi_venue_config(venue: &VenueConfig) -> Result<&KalshiVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Kalshi(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn kalshi_shutdown_grace(venue: &KalshiVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn kalshi_credentials(venue: &KalshiVenueConfig) -> Result<KalshiCredentials, String> {
    let key_env = venue.api_key_env();
    let pem_env = venue.private_key_env();
    let api_key_id =
        std::env::var(key_env).map_err(|_| format!("missing Kalshi API key env var {key_env}"))?;
    let private_key_pem = std::env::var(pem_env)
        .map_err(|_| format!("missing Kalshi private key env var {pem_env}"))?;
    if api_key_id.trim().is_empty() {
        return Err(format!("Kalshi API key env var {key_env} is empty"));
    }
    if private_key_pem.trim().is_empty() {
        return Err(format!("Kalshi private key env var {pem_env} is empty"));
    }
    Ok(KalshiCredentials {
        api_key_id,
        private_key_pem,
    })
}

/// Stable owner label for telemetry and startup position reads.
pub fn kalshi_account_label(venue: &KalshiVenueConfig) -> Result<String, String> {
    let creds = kalshi_credentials(venue)?;
    let fp = monte_venues::signing::api_key_fingerprint(&creds.api_key_id);
    if let Some(sub) = venue.subaccount {
        Ok(format!("{fp}:sub{sub}"))
    } else {
        Ok(fp)
    }
}

/// Connect to Kalshi and start the order-entry worker thread.
pub fn build_kalshi_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = kalshi_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let ticker = venue
        .ticker
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(RuntimeBuildError::MissingField("venue.ticker"))?;
    let category = kalshi_category(venue).map_err(venue_error)?;
    let environment = kalshi_environment(venue).map_err(venue_error)?;
    let endpoints = kalshi_endpoints(venue).map_err(venue_error)?;
    let credentials = kalshi_credentials(venue).map_err(venue_error)?;
    let self_trade_prevention = match venue
        .self_trade_prevention
        .as_deref()
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        None | Some("") | Some("taker_at_cross") => SelfTradePrevention::TakerAtCross,
        Some("maker") => SelfTradePrevention::Maker,
        Some(other) => {
            return Err(venue_error(format!(
                "invalid self_trade_prevention {other:?}"
            )));
        }
    };

    // Claim API key fingerprint (and subaccount lock when configured).
    let key_fp = monte_venues::signing::api_key_fingerprint(&credentials.api_key_id);
    crate::wallet_lock::claim_kalshi_key(&key_fp)?;
    if let Some(sub) = venue.subaccount {
        crate::wallet_lock::claim_kalshi_subaccount(&format!("{key_fp}-sub{sub}"))?;
    }

    let (live, info) = connect_kalshi_live_venue(KalshiLiveConfig {
        instrument,
        category,
        ticker: ticker.to_owned(),
        tick_size,
        environment,
        credentials,
        subaccount: venue.subaccount,
        self_trade_prevention,
        cancel_order_on_pause: venue.cancel_order_on_pause_enabled(),
        rest_url_override: Some(endpoints.rest_url),
        user_ws_url_override: Some(endpoints.user_ws_url),
    })
    .map_err(venue_error)?;

    let order_rules = kalshi_order_rules(&info.market.definition).map_err(venue_error)?;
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
    RuntimeBuildError::Venue(format!("Kalshi: {message}"))
}
