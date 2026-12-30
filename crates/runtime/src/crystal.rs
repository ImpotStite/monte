//! Assembling the Crystal live venue from runtime config and the environment.
//!
//! Market parameters come from chain; the config supplies only what the chain
//! cannot say. Secrets come from the environment (see [`crate::onchain`]).

use crate::RuntimeBuildError;
use crate::onchain::{self, OnchainSecrets};
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{CrystalNetworkConfig, CrystalVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::crystal::{
    CrystalExecutionVenue, CrystalLiveSettings, CrystalMarketParams, CrystalRpcConfig,
    DEFAULT_ROUTER, MONAD_CHAIN_ID, MONAD_TESTNET_CHAIN_ID, spawn_crystal_live_venue,
};
use std::time::Duration;

pub fn crystal_venue_config(venue: &VenueConfig) -> Result<&CrystalVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Crystal(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

/// The Monad chain the venue's router is deployed on.
fn crystal_chain_id(venue: &CrystalVenueConfig) -> u64 {
    match venue.network.unwrap_or_default() {
        CrystalNetworkConfig::Mainnet => MONAD_CHAIN_ID,
        CrystalNetworkConfig::Testnet => MONAD_TESTNET_CHAIN_ID,
    }
}

/// Router contract address: defaults to mainnet's `DEFAULT_ROUTER`, and refuses
/// testnet configs without an explicit override.
pub(crate) fn crystal_router_address(
    venue: &CrystalVenueConfig,
) -> Result<String, RuntimeBuildError> {
    if let Some(address) = venue.router_address.clone() {
        return Ok(address);
    }
    match venue.network.unwrap_or_default() {
        CrystalNetworkConfig::Mainnet => Ok(DEFAULT_ROUTER.to_owned()),
        CrystalNetworkConfig::Testnet => {
            Err(RuntimeBuildError::MissingField("venue.router_address"))
        }
    }
}

pub fn crystal_shutdown_grace(venue: &CrystalVenueConfig) -> Duration {
    onchain::shutdown_grace(venue.shutdown_grace_secs)
}

/// Connect to Crystal and start the venue. Refuses an account with pending
/// transactions, and cancels the cloid orders it already rests in the market
/// before the strategy sends any.
pub fn build_crystal_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = crystal_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let market_address = venue
        .market_address
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.market_address"))?;
    let deposited_balances = venue
        .deposited_balances
        .ok_or(RuntimeBuildError::MissingField("venue.deposited_balances"))?;
    let chain_id = crystal_chain_id(venue);
    let router_address = crystal_router_address(venue)?;
    let secrets = OnchainSecrets::claim("Crystal", venue_config.private_key_env())?;

    let params = CrystalMarketParams::fetch(
        &secrets.rpc_url,
        chain_id,
        &router_address,
        &market_address,
        instrument,
    )
    .map_err(venue_error)?;
    check_tick_size(&params, tick_size)?;
    let order_rules = crate::order_rules::crystal_order_rules(&params);
    let rpc_config = CrystalRpcConfig {
        rpc_url: secrets.rpc_url,
        private_key_hex: secrets.private_key_hex,
        router_address,
        chain_id,
        fees: secrets.fees,
        gas: onchain::crystal_gas(venue.gas),
        pending_timeout: onchain::pending_timeout(venue.pending_timeout_secs),
    };
    let execution = CrystalExecutionVenue::from_rpc(rpc_config, params, deposited_balances)
        .map_err(venue_error)?;
    let live =
        spawn_crystal_live_venue(execution, CrystalLiveSettings::default()).map_err(venue_error)?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

/// Every price the strategy can quote is a multiple of `tick_size`, so the
/// tick itself must convert exactly onto the chain's price grid. Crystal also
/// limits prices to five significant figures, which depends on the price level
/// and can only be enforced per order.
fn check_tick_size(params: &CrystalMarketParams, tick_size: f64) -> Result<(), RuntimeBuildError> {
    params
        .raw_price(tick_size)
        .map(|_| ())
        .map_err(|error| RuntimeBuildError::InvalidField {
            field: "venue.tick_size",
            message: format!(
                "{tick_size} is not on this market's price grid ({error}); \
                 choose a multiple of the chain tick"
            ),
        })
}

fn venue_error(error: monte_execution::ExecutionError) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Crystal: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::InstrumentId;

    fn mon_usdc() -> CrystalMarketParams {
        // Mainnet MON/USDC as getMarket reports it.
        CrystalMarketParams {
            instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
            market_address: monte_venues::crystal::MON_USDC_MARKET.to_owned(),
            base_decimals: 18,
            quote_decimals: 6,
            scale_factor: 1_000_000_000_000_000_000_000,
            tick_size: 1,
            max_price: 1_000_000_000_000_000,
            min_size: 5_000_000,
            market_type: 1,
        }
    }

    fn venue(body: serde_json::Value) -> CrystalVenueConfig {
        serde_json::from_value(body).unwrap()
    }

    #[test]
    fn network_selects_the_monad_chain() {
        assert_eq!(crystal_chain_id(&venue(serde_json::json!({}))), 143);
        assert_eq!(
            crystal_chain_id(&venue(serde_json::json!({"network": "mainnet"}))),
            143
        );
        assert_eq!(
            crystal_chain_id(&venue(serde_json::json!({"network": "testnet"}))),
            10143
        );
        assert_eq!(
            crystal_router_address(&venue(serde_json::json!({}))).unwrap(),
            DEFAULT_ROUTER
        );
        assert!(crystal_router_address(&venue(serde_json::json!({"network": "testnet"}))).is_err());
        assert_eq!(
            crystal_router_address(&venue(serde_json::json!({
                "network": "testnet",
                "router_address": "0x2222222222222222222222222222222222222222"
            })))
            .unwrap(),
            "0x2222222222222222222222222222222222222222"
        );
    }

    #[test]
    fn tick_size_must_land_on_the_chain_price_grid() {
        assert!(check_tick_size(&mon_usdc(), 0.000001).is_ok());
        let error = check_tick_size(&mon_usdc(), 0.0000000001).unwrap_err();
        assert!(error.to_string().contains("venue.tick_size"), "{error}");
    }
}
