//! Assembling the Extended live venue from runtime config and the environment.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{ExtendedNetworkConfig, ExtendedVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::extended::{ExtendedLiveConfig, ExtendedNetwork, connect_extended_live_venue};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn extended_network(venue: &ExtendedVenueConfig) -> ExtendedNetwork {
    match venue.network.unwrap_or_default() {
        ExtendedNetworkConfig::Mainnet => ExtendedNetwork::Mainnet,
        ExtendedNetworkConfig::Testnet => ExtendedNetwork::Testnet,
    }
}

pub fn extended_venue_config(
    venue: &VenueConfig,
) -> Result<&ExtendedVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Extended(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn extended_shutdown_grace(venue: &ExtendedVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// Non-secret account label derived from the Extended API key fingerprint.
pub fn extended_account_label(venue: &ExtendedVenueConfig) -> Result<String, String> {
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    Ok(format!(
        "extended-{}",
        strategy_key::api_key_fingerprint(&api_key)
    ))
}

pub fn build_extended_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = extended_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let market_name = venue
        .market_name
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.market_name"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let network = extended_network(venue);
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let stark_private_key =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;

    // Claim both the API key and Stark account key BEFORE startup cancels so two
    // strategies with different API keys on the same sub-account cannot collide.
    let key_fp = strategy_key::api_key_fingerprint(&api_key);
    crate::wallet_lock::claim_extended_key(&key_fp)?;
    let stark_signer = monte_venues::extended::signing::StarkSigner::from_hex(&stark_private_key)
        .map_err(venue_error)?;
    let pub_fp = strategy_key::api_key_fingerprint(&stark_signer.public_key_hex());
    crate::wallet_lock::claim_extended_account(&pub_fp)?;

    let (live, info) = connect_extended_live_venue(ExtendedLiveConfig {
        instrument,
        market_name,
        network,
        rest_url_override: None,
        ws_url_override: None,
        api_key,
        stark_private_key,
        tick_size,
        leverage: venue.leverage,
        max_requests_per_minute: venue.max_requests_per_minute,
    })
    .map_err(|err| venue_error(err.to_string()))?;

    crate::wallet_lock::claim_extended_vault(info.l2_vault)?;

    let order_rules = crate::order_rules::extended_order_rules(&info).map_err(venue_error)?;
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
    RuntimeBuildError::Venue(format!("Extended: {message}"))
}
