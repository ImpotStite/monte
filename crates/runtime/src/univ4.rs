//! Assembling the Uniswap v4 live venue from runtime config and the environment.

use crate::RuntimeBuildError;
use crate::onchain::{self, OnchainSecrets};
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{Univ4VenueConfig, VenueConfig};
use monte_venues::evm::hex::parse_address;
use monte_venues::univ4::PoolKey;
use monte_venues::univ4::oe::{
    Univ4LiveSettings, Univ4RpcConfig, connect_univ4, default_pool_manager, fetch_params,
    spawn_univ4_live_venue,
};
use std::time::Duration;

pub fn univ4_venue_config(venue: &VenueConfig) -> Result<&Univ4VenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Univ4(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn univ4_shutdown_grace(venue: &Univ4VenueConfig) -> Duration {
    onchain::shutdown_grace(venue.shutdown_grace_secs)
}

pub fn build_univ4_live_venue(
    venue_config: &VenueConfig,
) -> Result<WorkerLiveExecutionVenue, RuntimeBuildError> {
    let venue = univ4_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let currency0_str = venue
        .currency0
        .as_deref()
        .ok_or(RuntimeBuildError::MissingField("venue.currency0"))?;
    let currency1_str = venue
        .currency1
        .as_deref()
        .ok_or(RuntimeBuildError::MissingField("venue.currency1"))?;
    let fee = venue
        .fee
        .ok_or(RuntimeBuildError::MissingField("venue.fee"))?;
    let tick_spacing = venue
        .tick_spacing
        .ok_or(RuntimeBuildError::MissingField("venue.tick_spacing"))?;
    let executor_address = venue
        .executor_address
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.executor_address"))?;
    let chain_id = venue.resolved_chain_id();
    let pool_manager_address = match &venue.pool_manager_address {
        Some(address) => address.clone(),
        None => default_pool_manager(chain_id)
            .map(str::to_owned)
            .map_err(|error| RuntimeBuildError::Venue(format!("UNIV4: {error}")))?,
    };
    let hooks_str = venue
        .hooks
        .as_deref()
        .unwrap_or("0x0000000000000000000000000000000000000000");

    let parse_addr = |field: &'static str, raw: &str| {
        parse_address(raw).map_err(|e| RuntimeBuildError::InvalidField {
            field,
            message: e.to_string(),
        })
    };
    let key = PoolKey {
        currency0: parse_addr("venue.currency0", currency0_str)?,
        currency1: parse_addr("venue.currency1", currency1_str)?,
        fee,
        tick_spacing,
        hooks: parse_addr("venue.hooks", hooks_str)?,
    };

    let range_tick_spacings = venue.range_tick_spacings.unwrap_or(1);
    let secrets =
        OnchainSecrets::claim_for_chain("UNIV4", chain_id, venue_config.private_key_env())?;
    crate::wallet_lock::claim_account(&format!(
        "clmm-executor-{chain_id}-{}",
        executor_address.to_ascii_lowercase()
    ))?;

    let params = fetch_params(
        &secrets.rpc_url,
        chain_id,
        &pool_manager_address,
        key,
        &executor_address,
        instrument,
        range_tick_spacings,
    )
    .map_err(venue_error)?;
    let rpc_config = Univ4RpcConfig {
        rpc_url: secrets.rpc_url,
        private_key_hex: secrets.private_key_hex,
        executor_address,
        fees: secrets.fees,
        gas: onchain::clmm_gas(venue.gas),
        pending_timeout: onchain::pending_timeout(venue.pending_timeout_secs),
    };
    let execution = connect_univ4(rpc_config, params).map_err(venue_error)?;
    let live =
        spawn_univ4_live_venue(execution, Univ4LiveSettings::default()).map_err(venue_error)?;
    Ok(guard(
        live,
        venue.max_order_quantity,
        venue.max_order_quote_notional,
    ))
}

fn venue_error(error: monte_execution::ExecutionError) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("UNIV4: {error}"))
}
