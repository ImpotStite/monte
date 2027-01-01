//! Multi-chain Uniswap v3 live order entry via `MonteClmmExecutor`.

use crate::clmm::abi::ClmmTarget;
use crate::clmm::live::{
    ClmmLiveSettings, ClmmLiveVenue, ClmmRpcConfig, connect_clmm_venue, spawn_clmm_live_venue,
};
use crate::clmm::venue::{ClmmExecutionVenue, ClmmPoolParams};
use crate::evm::hex::parse_contract_address;
use crate::evm::rpc::JsonRpc;
use crate::evm::transport::{RPC_TIMEOUT, RpcTransport};
use crate::univ3::definition;
use futures_util::FutureExt;
use monte_core::InstrumentId;
use monte_execution::ExecutionError;

pub type Univ3RpcConfig = ClmmRpcConfig;
pub type Univ3LiveSettings = ClmmLiveSettings;
pub type Univ3LiveVenue = ClmmLiveVenue;

/// Read a Uniswap v3 pool's on-chain parameters via `definition::fetch_definition`
/// and build [`ClmmPoolParams`].
pub fn fetch_params(
    rpc_url: &str,
    chain_id: u64,
    factory_address: Option<&str>,
    pool_address: &str,
    executor_address: &str,
    instrument: InstrumentId,
    range_tick_spacings: u32,
) -> Result<ClmmPoolParams, ExecutionError> {
    let factory = match factory_address {
        Some(addr) => {
            parse_contract_address(addr).map_err(|e| ExecutionError::new(e.to_string()))?;
            addr
        }
        None => crate::univ3::factory(chain_id).map_err(ExecutionError::new)?,
    };
    let pool =
        parse_contract_address(pool_address).map_err(|e| ExecutionError::new(e.to_string()))?;
    let executor =
        parse_contract_address(executor_address).map_err(|e| ExecutionError::new(e.to_string()))?;
    let rpc = JsonRpc::new(rpc_url, Some(RPC_TIMEOUT))?;
    // Each view is a blocking call made before its future is built, so the
    // definition resolves on its first poll. Blocking `reqwest` inside a
    // tokio runtime panics, so none is used.
    let call = |to: String, data: Vec<u8>| {
        let res = rpc.eth_call(&to, &data).map_err(|e| e.to_string());
        async move { res }
    };
    let def = definition::fetch_definition(&call, chain_id, factory, pool_address)
        .now_or_never()
        .ok_or_else(|| ExecutionError::new("UNIV3 pool definition did not resolve"))?
        .map_err(ExecutionError::new)?;
    if def.instrument != instrument.as_str() {
        return Err(ExecutionError::new(format!(
            "UNIV3 pool {pool_address} resolves to {}, not configured {instrument}",
            def.instrument
        )));
    }
    let params = ClmmPoolParams {
        instrument,
        chain_id,
        target: ClmmTarget::V3 { pool },
        executor,
        base_decimals: def.base_decimals,
        quote_decimals: def.quote_decimals,
        fee_pips: def.fee,
        protocol_fee: 0,
        tick_spacing: def.tick_spacing,
        range_tick_spacings,
        inverted: def.inverted,
    };
    params.validate()?;
    Ok(params)
}

pub fn connect_univ3(
    config: Univ3RpcConfig,
    params: ClmmPoolParams,
) -> Result<ClmmExecutionVenue<RpcTransport>, ExecutionError> {
    connect_clmm_venue("UNIV3", config, params)
}

pub fn spawn_univ3_live_venue(
    venue: ClmmExecutionVenue<RpcTransport>,
    settings: Univ3LiveSettings,
) -> Result<Univ3LiveVenue, ExecutionError> {
    spawn_clmm_live_venue("UNIV3", "univ3-oe", venue, settings)
}
