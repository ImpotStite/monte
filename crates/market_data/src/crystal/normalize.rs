//! Stateful order-by-order normalization of Crystal chain logs.
//!
//! Keeps a per-order book keyed by `"{price_raw}:{order_id}"` (order ids are
//! unique within a `(side, price)` level, and a resting price is single-sided in
//! a CLOB) and turns each decoded [`CrystalOrderEvent`] into normalized
//! `MarketDataUpdate`s:
//! - `OrdersUpdated` place/cancel/decrease -> `crystal_order_update`.
//! - `Fill` -> `crystal_maker_order_filled` (combined book reduction + trade).
//!
//! Sizes on chain are quote-denominated for bids and base-denominated for asks;
//! everything is converted to base units here, matching the legacy snapshot
//! decode. Order moves are emitted by the contract as separate cancel + place,
//! so no `previous_order_location` handling is needed.
//!
//! A cancel/decrease for an untracked order is a sign of a missed earlier
//! event and is skipped; the book self-heals once a later event references a
//! known order. An untracked fill can also arise when Crystal buffers
//! `OrdersUpdated` and emits a `Fill` for a newly placed order before its
//! `Place` entry in the same transaction: seeding any positive remainder and
//! suppressing the matching deferred `Place` in that transaction keeps the
//! per-order book aligned with on-chain state.
use super::CrystalMarket;
use super::order_events::{CrystalOrderEvent, decode_log};
use super::seed::{SeedOrder, seed_snapshot};
use crate::stale_orders::remove_stale_orders;
use anyhow::Result;
use monte_core::Side;
use monte_engine::{
    BookSnapshot, CrystalSourceEventType, CrystalTradeOrderUpdate, MarketDataUpdate,
};
use monte_feed::OrderKeyedBook;
use monte_feed::{BlockchainAttrs, BookUpdate, OrderBookUpdate, TradeUpdate};
use serde_json::Value;
use std::collections::HashMap;

/// Source provenance for the block a log belongs to.
#[derive(Clone, Debug)]
pub(crate) struct CrystalBlockContext {
    pub timestamp_ns: u64,
    pub block_number: u64,
    pub transaction_index: Option<u64>,
    pub log_index: u64,
    pub transaction_hash: Option<String>,
}

#[derive(Clone, Debug)]
struct CrystalRestingOrder {
    side: Side,
    price_raw: u128,
    order_id: u128,
    /// Raw on-chain size: quote units for bids, base units for asks.
    size_raw: u128,
    /// Queue position: orders at a price fill in ascending order.
    queue: u64,
}

/// Per-order Crystal book that emits normalized order-by-order updates. It
/// keeps raw on-chain sizes, so it also yields exact archive snapshots.
#[derive(Clone)]
pub(crate) struct CrystalBookState {
    market: CrystalMarket,
    instrument: String,
    orders: HashMap<String, CrystalRestingOrder>,
    next_queue: u64,
    /// Transaction `(block_number, transaction_index)` that
    /// `deferred_places_filled_in_tx` belongs to. Cleared on transaction
    /// boundaries so reused cloid order keys in later transactions are never
    /// suppressed.
    current_tx: Option<(u64, Option<u64>)>,
    /// Counts of untracked `Fill`s seen per `(is_ask, price_raw, order_id)` in
    /// `current_tx` before their buffered `OrdersUpdated` `Place` arrived. Each
    /// count suppresses one matching deferred `Place` in the same transaction.
    deferred_places_filled_in_tx: HashMap<(bool, u128, u128), usize>,
}

fn order_key(price_raw: u128, order_id: u128) -> String {
    format!("{price_raw}:{order_id}")
}

fn opposite(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

impl CrystalBookState {
    pub(crate) fn new(market: CrystalMarket) -> Self {
        let instrument = market.instrument();
        Self {
            market,
            instrument,
            orders: HashMap::new(),
            next_queue: 0,
            current_tx: None,
            deferred_places_filled_in_tx: HashMap::new(),
        }
    }

    /// A book holding `orders`, in queue order within each price level.
    pub(crate) fn from_orders(market: CrystalMarket, orders: &[SeedOrder]) -> Self {
        let mut state = Self::new(market);
        for order in orders {
            state.insert(order.side, order.price_raw, order.order_id, order.size_raw);
        }
        state
    }

    fn insert(&mut self, side: Side, price_raw: u128, order_id: u128, size_raw: u128) {
        let queue = self.next_queue;
        self.next_queue += 1;
        let order = CrystalRestingOrder {
            side,
            price_raw,
            order_id,
            size_raw,
            queue,
        };
        self.orders.insert(order_key(price_raw, order_id), order);
    }

    /// Resting orders sorted by side, price, then queue position.
    pub(crate) fn orders(&self) -> Vec<SeedOrder> {
        let mut orders: Vec<&CrystalRestingOrder> = self.orders.values().collect();
        orders.sort_by_key(|order| (order.side == Side::Sell, order.price_raw, order.queue));
        orders
            .into_iter()
            .map(|order| SeedOrder {
                side: order.side,
                price_raw: order.price_raw,
                order_id: order.order_id,
                size_raw: order.size_raw,
            })
            .collect()
    }

    /// Normalized book snapshot for the live feed.
    pub(crate) fn book_snapshot(&self, timestamp_ns: u64) -> BookSnapshot {
        seed_snapshot(&self.market, timestamp_ns, &self.orders())
    }

    /// Raw quote units as a quote amount.
    fn quote_amount(&self, raw: u128) -> f64 {
        raw as f64 / 10_f64.powi(self.market.quote_decimals as i32)
    }

    /// Raw base units as a base amount.
    fn base_amount(&self, raw: u128) -> f64 {
        raw as f64 / 10_f64.powi(self.market.base_decimals as i32)
    }

    /// Convert a raw on-chain size to base units. Bid sizes are quote
    /// denominated (divide by the price to reach base); ask sizes are already
    /// base denominated.
    fn to_base(&self, side: Side, price: f64, raw: u128) -> f64 {
        match side {
            Side::Buy => self.quote_amount(raw) / price,
            Side::Sell => self.base_amount(raw),
        }
    }

    /// The maker fee in quote units, from what the maker paid out against what
    /// it took in. A resting bid pays quote and receives base; a resting ask is
    /// the other way round. Negative is a rebate.
    fn maker_fee_quote(
        &self,
        maker_side: Side,
        price: f64,
        paid_raw: u128,
        received_raw: u128,
    ) -> f64 {
        match maker_side {
            Side::Buy => self.quote_amount(paid_raw) - self.base_amount(received_raw) * price,
            Side::Sell => self.base_amount(paid_raw) * price - self.quote_amount(received_raw),
        }
    }

    fn base_qty(&self, order: &CrystalRestingOrder) -> f64 {
        let price = self.market.price(order.price_raw);
        self.to_base(order.side, price, order.size_raw)
    }

    fn quantity_at(&self, side: Side, price_raw: u128) -> f64 {
        self.orders
            .values()
            .filter(|order| order.side == side && order.price_raw == price_raw)
            .map(|order| self.base_qty(order))
            .sum()
    }

    fn attrs(&self, ctx: &CrystalBlockContext) -> BlockchainAttrs {
        let attrs =
            BlockchainAttrs::new_optional(ctx.block_number, ctx.transaction_index, ctx.log_index);
        match &ctx.transaction_hash {
            Some(hash) => attrs.with_transaction_hash(hash.clone()),
            None => attrs,
        }
    }

    fn order_book_update(
        &self,
        ctx: &CrystalBlockContext,
        side: Side,
        price: f64,
        qty_before: f64,
        qty_after: f64,
        order_key: String,
        order_qty_after: f64,
    ) -> OrderBookUpdate {
        OrderBookUpdate::new(
            BookUpdate::new(ctx.timestamp_ns, side, price, qty_before, qty_after),
            order_key,
            order_qty_after,
        )
        .with_blockchain_attrs(self.attrs(ctx))
    }

    /// Normalize every order-by-order update carried by one raw chain log.
    /// Recording decodes+stores events and replay re-normalizes from stored rows,
    /// so this whole-log path is exercised only by tests.
    #[allow(dead_code)]
    pub(crate) fn apply_log(
        &mut self,
        log: &Value,
        ctx: &CrystalBlockContext,
    ) -> Result<Vec<MarketDataUpdate>> {
        let maker = log["topics"][2]
            .as_str()
            .map(|topic| format!("0x{}", &topic[topic.len().saturating_sub(40)..]))
            .unwrap_or_default();
        let mut updates = Vec::new();
        for event in decode_log(log)? {
            self.apply_event(event, ctx, &maker, &mut updates);
        }
        Ok(updates)
    }

    /// Normalize a single already-decoded event (replay path, from stored rows).
    pub(crate) fn apply_decoded(
        &mut self,
        event: CrystalOrderEvent,
        ctx: &CrystalBlockContext,
        maker: &str,
    ) -> Vec<MarketDataUpdate> {
        let mut updates = Vec::new();
        self.apply_event(event, ctx, maker, &mut updates);
        updates
    }

    /// Apply one event, then drop the orders its updates prove stale, as
    /// every consumer's feed drops them, so a snapshot never restores one.
    fn apply_event(
        &mut self,
        event: CrystalOrderEvent,
        ctx: &CrystalBlockContext,
        maker: &str,
        updates: &mut Vec<MarketDataUpdate>,
    ) {
        let start = updates.len();
        self.normalize_event(event, ctx, maker, updates);
        let instrument = self.instrument.clone();
        remove_stale_orders(self, &instrument, &updates[start..]);
    }

    fn normalize_event(
        &mut self,
        event: CrystalOrderEvent,
        ctx: &CrystalBlockContext,
        maker: &str,
        updates: &mut Vec<MarketDataUpdate>,
    ) {
        let tx = (ctx.block_number, ctx.transaction_index);
        if self.current_tx != Some(tx) {
            self.current_tx = Some(tx);
            self.deferred_places_filled_in_tx.clear();
        }
        match event {
            CrystalOrderEvent::Place {
                side,
                price_raw,
                order_id,
                size_raw,
            } => {
                let deferred_key = (side == Side::Sell, price_raw, order_id);
                if let Some(count) = self.deferred_places_filled_in_tx.get_mut(&deferred_key) {
                    // Buffered OrdersUpdated Place for an order already filled
                    // earlier in this transaction: its size_raw is the original
                    // placement size, so skip it to preserve the post-fill state.
                    *count -= 1;
                    if *count == 0 {
                        self.deferred_places_filled_in_tx.remove(&deferred_key);
                    }
                    return;
                }
                let key = order_key(price_raw, order_id);
                let price = self.market.price(price_raw);
                let base = self.to_base(side, price, size_raw);
                let qty_before = self.quantity_at(side, price_raw);
                self.insert(side, price_raw, order_id, size_raw);
                let qty_after = self.quantity_at(side, price_raw);
                let obu =
                    self.order_book_update(ctx, side, price, qty_before, qty_after, key, base);
                updates.push(MarketDataUpdate::crystal_order_update(
                    self.instrument.clone(),
                    CrystalSourceEventType::OrderPlaced,
                    obu,
                ));
            }
            CrystalOrderEvent::Cancel {
                side,
                price_raw,
                order_id,
                ..
            } => {
                let key = order_key(price_raw, order_id);
                let price = self.market.price(price_raw);
                let qty_before = self.quantity_at(side, price_raw);
                if self.orders.remove(&key).is_none() {
                    return; // untracked order: missed a prior event; self-heals
                }
                let qty_after = self.quantity_at(side, price_raw);
                let obu = self.order_book_update(ctx, side, price, qty_before, qty_after, key, 0.0);
                updates.push(MarketDataUpdate::crystal_order_update(
                    self.instrument.clone(),
                    CrystalSourceEventType::OrderCanceled,
                    obu,
                ));
            }
            CrystalOrderEvent::Decrease {
                side,
                price_raw,
                order_id,
                removed_raw,
            } => {
                let key = order_key(price_raw, order_id);
                let price = self.market.price(price_raw);
                let qty_before = self.quantity_at(side, price_raw);
                let remaining_raw = match self.orders.get_mut(&key) {
                    Some(order) => {
                        order.size_raw = order.size_raw.saturating_sub(removed_raw);
                        order.size_raw
                    }
                    None => return, // untracked order: self-heals
                };
                let remaining = self.to_base(side, price, remaining_raw);
                let qty_after = self.quantity_at(side, price_raw);
                let obu =
                    self.order_book_update(ctx, side, price, qty_before, qty_after, key, remaining);
                updates.push(MarketDataUpdate::crystal_order_update(
                    self.instrument.clone(),
                    CrystalSourceEventType::OrderDecreased,
                    obu,
                ));
            }
            CrystalOrderEvent::Fill {
                maker_side,
                price_raw,
                order_id,
                fill_raw,
                remaining_raw,
                received_raw,
            } => {
                let price = self.market.price(price_raw);
                let fill_base = self.to_base(maker_side, price, fill_raw);
                let remaining_base = self.to_base(maker_side, price, remaining_raw);
                let taker_side = opposite(maker_side);
                let trade = TradeUpdate::new(ctx.timestamp_ns, taker_side, price, fill_base);
                let key = order_key(price_raw, order_id);
                let qty_before = self.quantity_at(maker_side, price_raw);
                let tracked = self.orders.contains_key(&key);
                if !tracked {
                    *self
                        .deferred_places_filled_in_tx
                        .entry((maker_side == Side::Sell, price_raw, order_id))
                        .or_insert(0) += 1;
                    if remaining_raw == 0 {
                        // Untracked maker order with nothing left resting: emit
                        // a plain public trade and suppress any deferred Place
                        // for this order later in the same transaction.
                        updates.push(MarketDataUpdate::trade_update(
                            self.instrument.clone(),
                            trade,
                        ));
                        return;
                    }
                    // Seed the order with its post-fill remainder so the book
                    // reflects the net resting liquidity immediately.
                    self.insert(maker_side, price_raw, order_id, remaining_raw);
                } else if remaining_raw == 0 {
                    self.orders.remove(&key);
                } else if let Some(order) = self.orders.get_mut(&key) {
                    order.size_raw = remaining_raw;
                }
                let qty_after = self.quantity_at(maker_side, price_raw);
                let obu = self.order_book_update(
                    ctx,
                    maker_side,
                    price,
                    qty_before,
                    qty_after,
                    key,
                    remaining_base.max(0.0),
                );
                updates.push(MarketDataUpdate::crystal_maker_order_filled(
                    self.instrument.clone(),
                    CrystalTradeOrderUpdate {
                        order_book_update: obu,
                        trade_update: trade,
                        order_id: order_id as u64,
                        maker: maker.to_owned(),
                        maker_side,
                        taker_side,
                        price_raw,
                        price,
                        filled_size_raw: fill_raw,
                        filled_size: fill_base,
                        remaining_size_raw: remaining_raw,
                        remaining_size: remaining_base,
                        notional: price * fill_base,
                        received_size_raw: received_raw,
                        fee_quote: received_raw.map(|received| {
                            self.maker_fee_quote(maker_side, price, fill_raw, received)
                        }),
                    },
                ));
            }
        }
    }
}

impl OrderKeyedBook for CrystalBookState {
    type OrderKey = String;

    fn resting_orders(&self) -> impl Iterator<Item = (&String, Side, f64)> {
        self.orders
            .iter()
            .map(|(key, order)| (key, order.side, self.market.price(order.price_raw)))
    }

    fn remove_stale_order(&mut self, key: &String) {
        self.orders.remove(key);
    }
}

#[cfg(test)]
#[path = "normalize_tests.rs"]
mod tests;
