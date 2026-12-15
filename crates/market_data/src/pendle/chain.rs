//! Reading Pendle V2 market state from chain views:
//! `market.readState(router)` and `yt.pyIndexCurrent()`.

use super::math::PendlePoolState;
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::resolve::RpcViews;
use anyhow::{Result, anyhow, ensure};
use monte_venues::evm::abi::address_word;
use monte_venues::evm::hex::parse_contract_address;
use monte_venues::evm::market_definition::{view, word_u128};
use monte_venues::pendle::definition::word_i128;
use serde_json::Value as JsonValue;

/// Read a Pendle market's complete [`PendlePoolState`] at `block` in 2 concurrent
/// `eth_call`s (`market.readState(router)` and `yt.pyIndexCurrent()`).
pub(crate) async fn read_pool_state(
    rpc: &EvmRpcClient,
    market_address: &str,
    router_address: &str,
    yt_address: &str,
    block: &JsonValue,
) -> Result<PendlePoolState> {
    let router_bytes = parse_contract_address(router_address)
        .map_err(|err| anyhow!("PENDLE router address {router_address:?}: {err}"))?;
    let router_word = [address_word(&router_bytes)];
    let views = RpcViews::new(rpc.clone(), block.clone());
    let (state_res, index_res) = tokio::join!(
        view(&views, market_address, "readState(address)", &router_word),
        view(&views, yt_address, "pyIndexCurrent()", &[]),
    );
    let state_raw = state_res
        .map_err(|err| anyhow!("PENDLE market {market_address} readState at {block}: {err}"))?;
    ensure!(
        state_raw.len() >= 9 * 32,
        "PENDLE market {market_address} readState at {block} returned {} bytes, expected >= 288",
        state_raw.len()
    );
    let index_raw = index_res
        .map_err(|err| anyhow!("PENDLE YT {yt_address} pyIndexCurrent at {block}: {err}"))?;
    let py_index = word_u128(&index_raw, 0, "YT.pyIndexCurrent()").map_err(|err| anyhow!(err))?;
    ensure!(
        py_index > 0,
        "PENDLE YT {yt_address} pyIndexCurrent at {block} returned 0"
    );

    let total_pt = word_i128(&state_raw, 0, "readState.totalPt").map_err(|e| anyhow!(e))?;
    let total_sy = word_i128(&state_raw, 1, "readState.totalSy").map_err(|e| anyhow!(e))?;
    let total_lp = word_i128(&state_raw, 2, "readState.totalLp").map_err(|e| anyhow!(e))?;
    let scalar_root = word_i128(&state_raw, 4, "readState.scalarRoot").map_err(|e| anyhow!(e))?;
    let expiry_u128 = word_u128(&state_raw, 5, "readState.expiry").map_err(|e| anyhow!(e))?;
    let expiry = u64::try_from(expiry_u128)
        .map_err(|_| anyhow!("PENDLE readState.expiry overflows u64: {expiry_u128}"))?;
    let ln_fee_rate_root =
        word_u128(&state_raw, 6, "readState.lnFeeRateRoot").map_err(|e| anyhow!(e))?;
    let reserve_raw =
        word_u128(&state_raw, 7, "readState.reserveFeePercent").map_err(|e| anyhow!(e))?;
    let reserve_fee_percent = u8::try_from(reserve_raw)
        .ok()
        .filter(|v| *v <= 100)
        .ok_or_else(|| anyhow!("PENDLE readState.reserveFeePercent out of range: {reserve_raw}"))?;
    let last_ln_implied_rate =
        word_u128(&state_raw, 8, "readState.lastLnImpliedRate").map_err(|e| anyhow!(e))?;

    Ok(PendlePoolState {
        total_pt,
        total_sy,
        total_lp,
        scalar_root,
        expiry,
        ln_fee_rate_root,
        reserve_fee_percent,
        last_ln_implied_rate,
        py_index,
    })
}
