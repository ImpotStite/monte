//! Assemble Kraken spot and futures venues from runtime config.
//! Spot positions use a target base balance. Perpetuals use the private
//! positions snapshot. Both require exclusive use of the configured API key.

use crate::RuntimeBuildError;
use crate::order_rules::kraken_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{KrakenVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::kraken::{
    DEFAULT_REST_URL, DEFAULT_WS_AUTH_URL, KrakenCredentials, KrakenLiveConfig,
    api_key_fingerprint, connect_kraken_live_venue,
};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn kraken_venue_config(venue: &VenueConfig) -> Result<&KrakenVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Kraken(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn kraken_shutdown_grace(venue: &KrakenVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// Read and validate Kraken's API key and base64 API secret from the
/// environment variables configured on `venue_config`.
pub fn kraken_credentials(venue_config: &VenueConfig) -> Result<KrakenCredentials, String> {
    let VenueConfig::Kraken(venue) = venue_config else {
        return Err(format!(
            "expected Kraken venue, got {}",
            venue_config.venue_type()
        ));
    };
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    let api_secret = strategy_key::from_env_named(venue_config.private_key_env())?;
    KrakenCredentials::new(&api_key, &api_secret)
}

/// Non-secret account identifier for wallet telemetry and locks: a short
/// SHA-256 fingerprint of the API key.
pub fn kraken_account(venue_config: &VenueConfig) -> Result<String, String> {
    let creds = kraken_credentials(venue_config)?;
    Ok(format!("kraken:{}", api_key_fingerprint(creds.api_key())))
}

/// Start the spot or futures worker after claiming the shared Kraken API key.
pub fn build_kraken_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = kraken_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let pair = venue
        .native_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.native_id"))?;
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let api_secret_b64 =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    // Validate credentials before claiming the lock or connecting.
    let credentials = KrakenCredentials::new(&api_key, &api_secret_b64).map_err(venue_error)?;
    let fingerprint = api_key_fingerprint(&api_key);
    crate::wallet_lock::claim_kraken_api_key(&fingerprint)?;

    let (live, definition) = if venue.is_perp() {
        let account = monte_venues::kraken::account_fingerprint(DEFAULT_REST_URL, &credentials)
            .map_err(venue_error)?;
        crate::wallet_lock::claim_kraken_futures_account(&account)?;
        monte_venues::kraken_futures::connect_live(instrument, pair, tick_size, credentials)
    } else {
        connect_kraken_live_venue(KrakenLiveConfig {
            instrument,
            pair,
            tick_size,
            rest_url: DEFAULT_REST_URL.to_owned(),
            websocket_url: DEFAULT_WS_AUTH_URL.to_owned(),
            api_key,
            api_secret_b64,
        })
    }
    .map_err(|error| venue_error(error.to_string()))?;
    let order_rules = kraken_order_rules(&definition);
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
    RuntimeBuildError::Venue(format!("Kraken: {message}"))
}
