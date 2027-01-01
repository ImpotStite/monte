//! Reading a v3 pool's whole state from the chain, from its storage.
//!
//! A v3 pool has views for one tick or one bitmap word at a time, so reading
//! every tick would be hundreds of calls. Its storage gives the same words,
//! and `eth_getStorageAt` batches: a pool is a few JSON-RPC batches. They read
//! state at past blocks, so they need a node that serves it.
use super::Univ3Market;
use crate::clmm::abi::initialized_ticks;
use crate::clmm::pool::PoolState;
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, ensure};
use monte_venues::evm::abi::Word;
use monte_venues::evm::hex::{decode_hex_data, hex_data};
use monte_venues::univ3::{
    PoolStorageLayout, Slot0, UNIV3_STORAGE, slot, tick_bitmap_slot_at, tick_slot_at,
};
use monte_venues::univ4::{MAX_TICK, MIN_TICK};
use num_bigint::BigUint;
use serde_json::{Value as JsonValue, json};

/// Slots read per JSON-RPC batch. Monad's RPC refuses a batch of 1,000.
const SLOTS_PER_BATCH: usize = 100;

/// The words at `slots` in `pool`'s storage at `block`.
async fn storage(
    rpc: &EvmRpcClient,
    pool: &str,
    slots: &[Word],
    block: &JsonValue,
) -> Result<Vec<Word>> {
    let mut words = Vec::with_capacity(slots.len());
    for chunk in slots.chunks(SLOTS_PER_BATCH) {
        let params: Vec<JsonValue> = chunk
            .iter()
            .map(|slot| json!([pool, hex_data(slot), block]))
            .collect();
        let values: Vec<Option<String>> = rpc
            .rpc_batch("eth_getStorageAt", &params)
            .await
            .with_context(|| format!("reading {pool}'s storage"))?;
        for value in values {
            let value =
                value.with_context(|| format!("a storage read of {pool} went unanswered"))?;
            let bytes = decode_hex_data(&value).context("invalid storage word")?;
            ensure!(bytes.len() <= 32, "storage word {value} is too long");
            let mut word = [0u8; 32];
            word[32 - bytes.len()..].copy_from_slice(&bytes);
            words.push(word);
        }
    }
    Ok(words)
}

/// Read a v3-style pool's state from storage using `layout`.
pub(crate) async fn read_pool_storage(
    rpc: &EvmRpcClient,
    venue: &str,
    pool: &str,
    layout: PoolStorageLayout,
    tick_spacing: i32,
    block: &JsonValue,
    half_width: Option<i32>,
) -> Result<PoolState> {
    let head = storage(
        rpc,
        pool,
        &[slot(layout.slot0), slot(layout.liquidity)],
        block,
    )
    .await?;
    let slot0 = Slot0::decode(&head[0]);
    ensure!(
        slot0.is_initialized(),
        "{venue} pool {pool} has no price at block {block}"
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
        tick_spacing,
        tick_range,
        |word| tick_bitmap_slot_at(layout.tick_bitmap, word),
        |tick| tick_slot_at(layout.ticks, tick),
        |slots| async move { storage(rpc, pool, &slots, block).await },
    )
    .await?;
    Ok(PoolState {
        sqrt_price_x96: BigUint::from_bytes_be(&slot0.sqrt_price_x96),
        tick: slot0.tick,
        liquidity,
        protocol_fee: 0,
        dynamic_fee_pips: None,
        unstaked_fee_pips: None,
        net,
    })
}

/// `market`'s state after `block`: every initialized tick when `half_width` is
/// `None` (for seeding and drift repair), or only ticks within
/// `slot0.tick ± half_width` when `Some` (for bounded verification).
pub(crate) async fn read_pool(
    rpc: &EvmRpcClient,
    market: &Univ3Market,
    block: &JsonValue,
    half_width: Option<i32>,
) -> Result<PoolState> {
    read_pool_storage(
        rpc,
        "UNIV3",
        &market.pool_address,
        UNIV3_STORAGE,
        market.tick_spacing,
        block,
        half_width,
    )
    .await
}
