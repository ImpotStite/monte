//! Assembling the Travix live venue from runtime config and the environment.
//!
//! Market definitions and order size rules come from Travix's public
//! `/api/v1/contract/pairs` REST API; the config names the instrument, its
//! native `pair_name` (e.g. `BTC-USDC`), its tick size, and optional
//! network/URL/leverage/margin overrides. The only secret is the EVM wallet
//! private key from `private_key_env` (default `STRATEGY_PRIVATE_KEY`), which
//! signs the EIP-191 wallet-login challenge.

use crate::RuntimeBuildError;
use crate::order_rules::travix_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{TravixNetworkConfig, TravixVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::strategy_key;
use monte_venues::travix::{
    self, TravixLiveConfig, connect_travix_live_venue, fetch_definition_blocking,
};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TravixEndpoints {
    pub rest_url: String,
    pub websocket_url: String,
}

pub fn travix_endpoints(venue: &TravixVenueConfig) -> TravixEndpoints {
    let (default_rest, default_ws) = match venue.network.unwrap_or_default() {
        TravixNetworkConfig::Mainnet => (travix::DEFAULT_REST_URL, travix::DEFAULT_WS_URL),
        TravixNetworkConfig::Staging => ("https://perp.travix.so", "wss://perp.travix.so/ws"),
    };
    TravixEndpoints {
        rest_url: venue
            .rest_url
            .clone()
            .unwrap_or_else(|| default_rest.to_owned()),
        websocket_url: venue
            .websocket_url
            .clone()
            .unwrap_or_else(|| default_ws.to_owned()),
    }
}

pub fn travix_venue_config(venue: &VenueConfig) -> Result<&TravixVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Travix(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn travix_shutdown_grace(venue: &TravixVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// Connect to Travix and start the order-entry worker thread.
pub fn build_travix_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = travix_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let pair_name = venue
        .pair_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(RuntimeBuildError::MissingField("venue.pair_name"))?;
    let endpoints = travix_endpoints(venue);
    let private_key_hex =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    let wallet_address =
        travix::wallet_address_from_private_key(&private_key_hex).map_err(venue_error)?;
    crate::wallet_lock::claim(&wallet_address)?;
    crate::wallet_lock::claim_travix_account(&wallet_address)?;

    let definition =
        fetch_definition_blocking(&endpoints.rest_url, pair_name).map_err(venue_error)?;
    let order_rules = travix_order_rules(&definition).map_err(venue_error)?;
    let live = connect_travix_live_venue(TravixLiveConfig {
        instrument,
        definition,
        tick_size,
        rest_url: endpoints.rest_url,
        websocket_url: endpoints.websocket_url,
        private_key_hex,
        leverage: venue.leverage,
        margin_type: venue.margin_type,
        max_requests_in_flight: venue.max_requests_in_flight,
    })
    .map_err(|error| venue_error(error.to_string()))?;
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
    RuntimeBuildError::Venue(format!("Travix: {message}"))
}
