//! Multi-chain Uniswap v4 live order entry via `MonteClmmExecutor`.

use crate::clmm::abi::ClmmTarget;
use crate::clmm::live::{
    ClmmLiveSettings, ClmmLiveVenue, ClmmRpcConfig, connect_clmm_venue, spawn_clmm_live_venue,
};
use crate::clmm::venue::{ClmmExecutionVenue, ClmmPoolParams};
use crate::evm::hex::parse_contract_address;
use crate::evm::rpc::JsonRpc;
use crate::evm::transport::{RPC_TIMEOUT, RpcTransport};
use crate::univ4::{PoolKey, definition};
use futures_util::FutureExt;
use monte_core::InstrumentId;
use monte_execution::ExecutionError;

pub type Univ4RpcConfig = ClmmRpcConfig;
pub type Univ4LiveSettings = ClmmLiveSettings;
pub type Univ4LiveVenue = ClmmLiveVenue;

/// Read a Uniswap v4 pool's on-chain parameters via `definition::fetch_definition`
/// and build [`ClmmPoolParams`].
pub fn fetch_params(
    rpc_url: &str,
    chain_id: u64,
    pool_manager_address: &str,
    key: PoolKey,
    executor_address: &str,
    instrument: InstrumentId,
    range_tick_spacings: u32,
) -> Result<ClmmPoolParams, ExecutionError> {
    let pool_manager = parse_contract_address(pool_manager_address)
        .map_err(|e| ExecutionError::new(e.to_string()))?;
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
    let (def, slot0) =
        definition::fetch_definition_with_slot0(&call, chain_id, pool_manager_address, &key)
            .now_or_never()
            .ok_or_else(|| ExecutionError::new("UNIV4 pool definition did not resolve"))?
            .map_err(ExecutionError::new)?;
    if def.instrument != instrument.as_str() {
        return Err(ExecutionError::new(format!(
            "UNIV4 pool {} resolves to {}, not configured {instrument}",
            key.id_hex(),
            def.instrument
        )));
    }
    let params = ClmmPoolParams {
        instrument,
        chain_id,
        target: ClmmTarget::V4 { pool_manager, key },
        executor,
        base_decimals: def.base_decimals,
        quote_decimals: def.quote_decimals,
        fee_pips: def.fee,
        protocol_fee: slot0.protocol_fee,
        tick_spacing: def.tick_spacing,
        range_tick_spacings,
        inverted: def.inverted,
    };
    params.validate()?;
    Ok(params)
}

pub fn default_pool_manager(chain_id: u64) -> Result<&'static str, String> {
    crate::univ4::pool_manager(chain_id)
}

pub fn connect_univ4(
    config: Univ4RpcConfig,
    params: ClmmPoolParams,
) -> Result<ClmmExecutionVenue<RpcTransport>, ExecutionError> {
    connect_clmm_venue("UNIV4", config, params)
}

pub fn spawn_univ4_live_venue(
    venue: ClmmExecutionVenue<RpcTransport>,
    settings: Univ4LiveSettings,
) -> Result<Univ4LiveVenue, ExecutionError> {
    spawn_clmm_live_venue("UNIV4", "univ4-oe", venue, settings)
}
