//! Assembling the Uniswap v3 live venue from runtime config and the environment.

use crate::RuntimeBuildError;
use crate::onchain::{self, OnchainSecrets};
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{Univ3VenueConfig, VenueConfig};
use monte_venues::univ3::oe::{
    Univ3LiveSettings, Univ3RpcConfig, connect_univ3, fetch_params, spawn_univ3_live_venue,
};
use std::time::Duration;

pub fn univ3_venue_config(venue: &VenueConfig) -> Result<&Univ3VenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Univ3(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn univ3_shutdown_grace(venue: &Univ3VenueConfig) -> Duration {
    onchain::shutdown_grace(venue.shutdown_grace_secs)
}

pub fn build_univ3_live_venue(
    venue_config: &VenueConfig,
) -> Result<WorkerLiveExecutionVenue, RuntimeBuildError> {
    let venue = univ3_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let pool_address = venue
        .pool_address
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.pool_address"))?;
    let executor_address = venue
        .executor_address
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.executor_address"))?;
    let chain_id = venue.resolved_chain_id();
    let range_tick_spacings = venue.range_tick_spacings.unwrap_or(1);
    let secrets =
        OnchainSecrets::claim_for_chain("UNIV3", chain_id, venue_config.private_key_env())?;
    crate::wallet_lock::claim_account(&format!(
        "clmm-executor-{chain_id}-{}",
        executor_address.to_ascii_lowercase()
    ))?;

    let params = fetch_params(
        &secrets.rpc_url,
        chain_id,
        venue.factory_address.as_deref(),
        &pool_address,
        &executor_address,
        instrument,
        range_tick_spacings,
    )
    .map_err(venue_error)?;
    let rpc_config = Univ3RpcConfig {
        rpc_url: secrets.rpc_url,
        private_key_hex: secrets.private_key_hex,
        executor_address,
        fees: secrets.fees,
        gas: onchain::clmm_gas(venue.gas),
        pending_timeout: onchain::pending_timeout(venue.pending_timeout_secs),
    };
    let execution = connect_univ3(rpc_config, params).map_err(venue_error)?;
    let live =
        spawn_univ3_live_venue(execution, Univ3LiveSettings::default()).map_err(venue_error)?;
    Ok(guard(
        live,
        venue.max_order_quantity,
        venue.max_order_quote_notional,
    ))
}

fn venue_error(error: monte_execution::ExecutionError) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("UNIV3: {error}"))
}
