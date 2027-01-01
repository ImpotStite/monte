//! Reading a Slipstream pool's whole state from the chain via
//! [`crate::univ3::chain::read_pool_storage`] (with chain-specific storage
//! layout) plus instantaneous `fee()` and `unstakedFee()`.
use super::SlipstreamMarket;
use crate::clmm::pool::PoolState;
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::resolve::RpcViews;
use anyhow::{Result, anyhow, ensure};
use monte_venues::evm::market_definition::{view, word_u128};
use num_bigint::BigUint;
use serde_json::Value as JsonValue;

fn parse_fee(
    raw: Result<Vec<u8>, String>,
    pool: &str,
    block: &JsonValue,
    method: &str,
) -> Result<u32> {
    let bytes = raw.map_err(|err| anyhow!("SLIPSTREAM pool {pool} {method} at {block}: {err}"))?;
    let value = word_u128(&bytes, 0, method).map_err(|err| anyhow!(err))?;
    u32::try_from(value)
        .ok()
        .filter(|v| *v <= monte_venues::univ4::PIPS_DENOMINATOR)
        .ok_or_else(|| anyhow!("SLIPSTREAM pool {pool} {method}={value} out of range"))
}

pub(crate) async fn read_fees(
    rpc: &EvmRpcClient,
    pool: &str,
    block: &JsonValue,
) -> Result<(u32, u32)> {
    let views = RpcViews::new(rpc.clone(), block.clone());
    let (fee_raw, unstaked_raw) = tokio::join!(
        view(&views, pool, "fee()", &[]),
        view(&views, pool, "unstakedFee()", &[]),
    );
    let fee = parse_fee(fee_raw, pool, block, "fee()")?;
    let unstaked = parse_fee(unstaked_raw, pool, block, "unstakedFee()")?;
    Ok((fee, unstaked))
}

/// Cross-check storage-decoded `slot0` and `liquidity` against contract views
/// so a wrong storage slot layout (e.g. an unverified `factory_address`
/// override) fails loudly instead of silently decoding corrupt slots.
async fn verify_storage_against_views(
    rpc: &EvmRpcClient,
    pool: &str,
    chain_id: u64,
    block: &JsonValue,
    state: &PoolState,
) -> Result<()> {
    let views = RpcViews::new(rpc.clone(), block.clone());
    let (slot0_res, liq_res) = tokio::join!(
        view(&views, pool, "slot0()", &[]),
        view(&views, pool, "liquidity()", &[]),
    );
    let slot0_raw =
        slot0_res.map_err(|err| anyhow!("SLIPSTREAM pool {pool} slot0() at {block}: {err}"))?;
    ensure!(
        slot0_raw.len() >= 64,
        "SLIPSTREAM pool {pool} slot0() at {block} returned {} bytes, expected at least 64",
        slot0_raw.len()
    );
    ensure!(
        slot0_raw[..12].iter().all(|b| *b == 0),
        "SLIPSTREAM pool {pool} slot0().sqrtPriceX96 at {block} exceeds uint160"
    );
    let view_sqrt_price = BigUint::from_bytes_be(&slot0_raw[12..32]);
    let tick_word = &slot0_raw[32..64];
    let view_tick = i32::from_be_bytes(tick_word[28..32].try_into().expect("4 bytes"));
    let sign_fill = if view_tick < 0 { 0xff } else { 0x00 };
    ensure!(
        tick_word[..28].iter().all(|b| *b == sign_fill),
        "SLIPSTREAM pool {pool} slot0().tick at {block} overflows int32"
    );
    let liq_raw =
        liq_res.map_err(|err| anyhow!("SLIPSTREAM pool {pool} liquidity() at {block}: {err}"))?;
    let view_liquidity = word_u128(&liq_raw, 0, "liquidity()").map_err(|err| anyhow!(err))?;
    ensure!(
        state.sqrt_price_x96 == view_sqrt_price
            && state.tick == view_tick
            && state.liquidity == view_liquidity,
        "SLIPSTREAM pool {pool} on chain {chain_id} at {block}: storage layout mismatch \
         (storage sqrtPriceX96={}, tick={}, liquidity={}; view sqrtPriceX96={}, tick={}, liquidity={})",
        state.sqrt_price_x96,
        state.tick,
        state.liquidity,
        view_sqrt_price,
        view_tick,
        view_liquidity,
    );
    Ok(())
}

pub(crate) async fn read_pool(
    rpc: &EvmRpcClient,
    market: &SlipstreamMarket,
    block: &JsonValue,
    half_width: Option<i32>,
) -> Result<PoolState> {
    let pool = market.pool_address.as_str();
    let layout = monte_venues::slipstream::storage(market.chain_id).map_err(|err| anyhow!(err))?;
    let (state_res, fees_res) = tokio::join!(
        crate::univ3::chain::read_pool_storage(
            rpc,
            "SLIPSTREAM",
            pool,
            layout,
            market.tick_spacing,
            block,
            half_width,
        ),
        read_fees(rpc, pool, block),
    );
    let mut state = state_res?;
    if half_width.is_none() {
        verify_storage_against_views(rpc, pool, market.chain_id, block, &state).await?;
    }
    let (fee, unstaked) = fees_res?;
    state.dynamic_fee_pips = Some(fee);
    state.unstaked_fee_pips = Some(unstaked);
    Ok(state)
}
