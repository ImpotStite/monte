//! Per-order Crystal book seed via an on-chain FIFO linked-list walk.
//!
//! The event feed is order-by-order, so replay must start from per-order state.
//! `getPriceLevelsFromMid`/`getPriceLevels` only expose aggregate level sizes, so
//! this walks each occupied price level's FIFO queue (`PriceLevel.fillNext`, then
//! each order's `fillAfter`) via `getOrder`/`getOrderByCloid` to recover the
//! individual resting orders and their ids.
//!
//! Order ids follow the on-chain pointer encoding, which matches the id field in
//! `OrdersUpdated`/`Fill` events: native orders use the raw id, cloid orders use
//! `(cloid << 41) | userId` (pointers `>= 1 << 41`). Keying seed orders by the
//! pointer value therefore lets later events find them.
//!
//! Validated live against Monad mainnet: the per-order sizes sum exactly to each
//! aggregate level from `getPriceLevels`, which this module asserts per level.
use super::CrystalConfig;
use super::CrystalMarket;
use super::event_book::Rules;
use super::event_seed;
use crate::evm_abi::word_u128 as word;
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, ensure};
use monte_core::Side;
use monte_engine::BookSnapshot;
use monte_feed::{BookOrder, FeedBookLevel};
use monte_venues::evm::abi::function_selector_hex as selector;
use serde_json::json;

/// Pointers at or above this value are cloid-encoded as `(cloid << 41) | userId`.
const CLOID_BASE: u128 = 1 << 41;
const MASK_41: u128 = CLOID_BASE - 1;
/// Cycle-guard cap on total FIFO nodes visited during initial seeding/backfill.
pub(super) const MAX_SEED_WALK_ORDERS: usize = 100_000;
/// Tighter cap on total FIFO nodes visited during window-boundary verification,
/// guarding against order-spam stalls on live feeds.
pub(super) const MAX_VERIFY_WALK_ORDERS: usize = 1_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SeedOrder {
    pub side: Side,
    pub price_raw: u128,
    pub order_id: u128,
    pub size_raw: u128,
}

/// Result of a bounded on-chain FIFO walk, carrying the scanned tick bounds so
/// verification can distinguish empty ticks inside the walked range from
/// deeper resting orders outside it.
#[derive(Clone, Debug)]
pub(super) struct WalkedBook {
    pub orders: Vec<SeedOrder>,
    pub rules: Rules,
    /// Lowest bid tick covered by the walk (`None` if chain has no bids).
    pub bid_min_tick: Option<u128>,
    /// Highest ask tick covered by the walk (`None` if chain has no asks).
    pub ask_max_tick: Option<u128>,
}

fn enc_address(address: &str) -> String {
    format!("{:0>64}", &address[2..])
}

fn enc_uint(value: u128) -> String {
    format!("{value:064x}")
}

async fn eth_call(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    hash: &str,
    data: String,
) -> Result<Vec<u8>> {
    // The FIFO walk bursts many sequential eth_calls; EvmRpcClient::rpc retries
    // 429s with backoff.
    rpc.eth_call(
        &config.router_address,
        &data,
        json!({"blockHash": hash, "requireCanonical": true}),
    )
    .await
}

/// FIFO head pointer for a price level (`PriceLevel.fillNext`).
async fn level_head(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
    price: u128,
) -> Result<u128> {
    let data = format!(
        "{}{}{}",
        selector("getPriceLevel(address,uint256)"),
        enc_address(&market.address),
        enc_uint(price)
    );
    let bytes = eth_call(rpc, config, hash, data).await?;
    ensure!(bytes.len() >= 128, "invalid Crystal getPriceLevel return");
    word(&bytes, 3)
}

/// Resting order `(size, fillAfter)` for a FIFO pointer, resolving native vs
/// cloid orders. The `Order` tuple is
/// `[isBuy, market, price, size, orderType, userId, fillBefore, fillAfter]`.
async fn order_size_and_next(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
    price: u128,
    pointer: u128,
) -> Result<(u128, u128)> {
    let data = if pointer > MASK_41 {
        format!(
            "{}{}{}",
            selector("getOrderByCloid(uint256,uint256)"),
            enc_uint(pointer & MASK_41),
            enc_uint(pointer >> 41)
        )
    } else {
        format!(
            "{}{}{}{}",
            selector("getOrder(address,uint256,uint256)"),
            enc_address(&market.address),
            enc_uint(price),
            enc_uint(pointer)
        )
    };
    let bytes = eth_call(rpc, config, hash, data).await?;
    ensure!(bytes.len() >= 256, "invalid Crystal getOrder return");
    Ok((word(&bytes, 3)?, word(&bytes, 7)?))
}

/// Walk resting orders within `market.distance` / `market.max_levels` at
/// `hash`, up to `max_orders` FIFO nodes total, asserting the per-order sizes
/// reproduce each aggregate level.
pub(super) async fn seed_orders(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
    max_orders: usize,
) -> Result<WalkedBook> {
    let rules = event_seed::market_rules(rpc, market, hash).await?;
    let (best_bid, best_ask) = event_seed::best_bid_ask(rpc, config, market, hash).await?;
    let bids = event_seed::levels(rpc, config, market, hash, &rules, false, best_bid).await?;
    let asks = event_seed::levels(rpc, config, market, hash, &rules, true, best_ask).await?;

    let span = u128::from(market.distance).saturating_sub(1);
    let bid_min_tick = if let Some(&min_price) = bids.keys().next() {
        let min_tick = rules.tick(min_price)?;
        if bids.len() as u64 == market.max_levels {
            Some(min_tick)
        } else {
            Some(rules.tick(best_bid)?.saturating_sub(span).min(min_tick))
        }
    } else {
        None
    };
    let ask_max_tick = if let Some(&max_price) = asks.keys().next_back() {
        let max_seen = rules.tick(max_price)?;
        if asks.len() as u64 == market.max_levels {
            Some(max_seen)
        } else {
            let max_tick = rules.tick(rules.max_price)?;
            Some(
                rules
                    .tick(best_ask)?
                    .saturating_add(span)
                    .min(max_tick)
                    .max(max_seen),
            )
        }
    } else {
        None
    };

    let mut orders = Vec::new();
    let mut visited = 0usize;
    for (side, levels) in [(Side::Buy, bids), (Side::Sell, asks)] {
        for (price, aggregate) in levels {
            let mut sum = 0_u128;
            let mut pointer = level_head(rpc, config, market, hash, price).await?;
            while pointer != 0 {
                ensure!(
                    visited < max_orders,
                    "Crystal FIFO walk exceeded {max_orders} orders at price {price}"
                );
                let (size, next) =
                    order_size_and_next(rpc, config, market, hash, price, pointer).await?;
                if size > 0 {
                    sum = sum
                        .checked_add(size)
                        .context("Crystal seed size overflow")?;
                    orders.push(SeedOrder {
                        side,
                        price_raw: price,
                        order_id: pointer,
                        size_raw: size,
                    });
                }
                pointer = next;
                visited += 1;
            }
            ensure!(
                sum == aggregate,
                "Crystal seed walk sum {sum} != aggregate {aggregate} at price {price}"
            );
        }
    }
    Ok(WalkedBook {
        orders,
        rules,
        bid_min_tick,
        ask_max_tick,
    })
}

/// Convert walked orders into a per-order [`BookSnapshot`] the normalizer can
/// seed from. Order ids are `"{price_raw}:{pointer}"`, matching the keys the
/// normalizer derives from events; quantities are in base units.
pub(super) fn seed_snapshot(
    market: &CrystalMarket,
    timestamp: u64,
    orders: &[SeedOrder],
) -> BookSnapshot {
    let base = |order: &SeedOrder, price: f64| match order.side {
        Side::Buy => order.size_raw as f64 / 10_f64.powi(market.quote_decimals as i32) / price,
        Side::Sell => order.size_raw as f64 / 10_f64.powi(market.base_decimals as i32),
    };
    let build = |side: Side| -> Vec<FeedBookLevel> {
        // Gather each level's orders before building it: a level holds its
        // orders in a shared slice, which one `push` at a time rebuilds per
        // order.
        let mut levels: Vec<(f64, Vec<BookOrder>)> = Vec::new();
        for order in orders.iter().filter(|order| order.side == side) {
            let price = market.price(order.price_raw);
            let book_order = BookOrder::new(
                format!("{}:{}", order.price_raw, order.order_id),
                base(order, price),
            );
            match levels
                .iter_mut()
                .find(|(level_price, _)| *level_price == price)
            {
                Some((_, orders)) => orders.push(book_order),
                None => levels.push((price, vec![book_order])),
            }
        }
        let mut levels: Vec<FeedBookLevel> = levels
            .into_iter()
            .map(|(price, orders)| FeedBookLevel::new(price, orders))
            .collect();
        match side {
            Side::Buy => levels.sort_by(|a, b| b.price.total_cmp(&a.price)),
            Side::Sell => levels.sort_by(|a, b| a.price.total_cmp(&b.price)),
        }
        levels
    };
    BookSnapshot::new(
        timestamp,
        market.instrument(),
        build(Side::Buy),
        build(Side::Sell),
    )
}

#[cfg(test)]
#[path = "seed_tests.rs"]
mod tests;
