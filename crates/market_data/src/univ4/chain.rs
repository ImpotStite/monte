//! Reading a pool from the chain: its whole state at a block, through the
//! pool manager's `extsload`.
//!
//! State reads are of the manager's storage, so they need a node that can
//! serve state at past blocks for anything but the head.
use super::Univ4Market;
use crate::clmm::abi::initialized_ticks;
use crate::clmm::pool::PoolState;
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, ensure};
use monte_venues::evm::abi::{Word, encode_call, uint_word};
use monte_venues::evm::hex::hex_data;
use monte_venues::univ4::{
    MAX_TICK, MIN_TICK, Slot0, liquidity_slot, state_slot, tick_bitmap_slot, tick_slot,
};
use num_bigint::BigUint;
use serde_json::Value as JsonValue;

/// Slots read per `extsload(bytes32[])` call.
const SLOTS_PER_CALL: usize = 1_000;

/// The words at `slots` in the manager's storage at `block`.
async fn extsload(
    rpc: &EvmRpcClient,
    manager: &str,
    slots: &[Word],
    block: &JsonValue,
) -> Result<Vec<Word>> {
    let mut words = Vec::with_capacity(slots.len());
    for chunk in slots.chunks(SLOTS_PER_CALL) {
        let mut args = vec![uint_word(32), uint_word(chunk.len() as u128)];
        args.extend_from_slice(chunk);
        let data = encode_call("extsload(bytes32[])", &args);
        let returned = rpc
            .eth_call(manager, &hex_data(&data), block.clone())
            .await
            .with_context(|| format!("extsload on {manager}"))?;
        ensure!(
            returned.len() == 64 + 32 * chunk.len(),
            "extsload on {manager} returned {} bytes for {} slots",
            returned.len(),
            chunk.len()
        );
        words.extend(
            returned[64..]
                .chunks(32)
                .map(|word| Word::try_from(word).expect("32 bytes")),
        );
    }
    Ok(words)
}

/// `market`'s state after `block`: every initialized tick when `half_width` is
/// `None` (for seeding and drift repair), or only ticks within
/// `slot0.tick ± half_width` when `Some` (for bounded verification).
pub(crate) async fn read_pool(
    rpc: &EvmRpcClient,
    market: &Univ4Market,
    block: &JsonValue,
    half_width: Option<i32>,
) -> Result<PoolState> {
    let manager = market.pool_manager.as_str();
    let pool = &market.pool;
    let head = extsload(
        rpc,
        manager,
        &[state_slot(pool), liquidity_slot(pool)],
        block,
    )
    .await?;
    let slot0 = Slot0::decode(&head[0]);
    ensure!(
        slot0.is_initialized(),
        "UNIV4 pool {} does not exist at block {block}",
        market.pool_id
    );
    ensure!(
        slot0.lp_fee == market.lp_fee,
        "UNIV4 pool {} charges {} pips at block {block}, not the {} its definition says",
        market.pool_id,
        slot0.lp_fee,
        market.lp_fee
    );
    let liquidity = u128::from_be_bytes(head[1][16..].try_into().expect("16 bytes"));

    let tick_range = match half_width {
        Some(width) => (
            slot0.tick.saturating_sub(width),
            slot0.tick.saturating_add(width),
        ),
        None => (MIN_TICK, MAX_TICK),
    };
    let net = initialized_ticks(
        market.tick_spacing,
        tick_range,
        |word| tick_bitmap_slot(pool, word),
        |tick| tick_slot(pool, tick),
        |slots| async move { extsload(rpc, manager, &slots, block).await },
    )
    .await?;
    Ok(PoolState {
        sqrt_price_x96: BigUint::from_bytes_be(&slot0.sqrt_price_x96),
        tick: slot0.tick,
        liquidity,
        protocol_fee: slot0.protocol_fee,
        dynamic_fee_pips: None,
        unstaked_fee_pips: None,
        net,
    })
}
