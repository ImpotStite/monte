//! One KURU2 market's book, kept order-by-order from decoded records.
//!
//! Orders are keyed by order id, which is unique within a market. Depth comes
//! from two sources: active orders, changed by book records (rest, remove) and
//! active trade records (the only record of a fill's depth change), and passive
//! bands, whose displayed depth is recomputed from each `PassiveBandUpdated`.
//! A passive trade record is tape only: its band update already moved the book.
//!
//! A record that names an order the book does not hold means an earlier event
//! was missed. The book mutation is skipped (a fill still prints its trade), as
//! the other order-keyed venues do; the per-window `getL2Book` check reports it.
use super::Kuru2Market;
use super::events::{DecodedRecord, Kuru2Event, LogContext, TradeFees};
use super::passive::{PassiveDepth, passive_depth};
use super::store::{StoredBand, StoredSide, StoredSnapshot, StoredSnapshotOrder};
use crate::stale_orders::remove_stale_orders;
use anyhow::{Context, Result};
use monte_core::Side;
use monte_engine::{BookSnapshot, Kuru2SourceEventType, Kuru2TradeOrderUpdate, MarketDataUpdate};
use monte_feed::OrderKeyedBook;
use monte_feed::{
    BlockchainAttrs, BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate,
};
use monte_venues::kuru2::packed::{
    BookRecord, BookRecordKind, PPS_DENOMINATOR, PassiveBand, TradeRecord,
};
use std::collections::{BTreeMap, HashMap};

/// Raw `(price, size)` levels, best first.
pub(crate) type Levels = Vec<(u64, u128)>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RestingOrder {
    pub order_id: u64,
    pub user_id: u64,
    pub slot_idx: u8,
    pub side: Side,
    pub price_raw: u64,
    pub size_raw: u128,
    pub min_size_after_block: u32,
    pub maker_fee_pps: u32,
    /// Arrival order, for FIFO position within a price level.
    queue: u64,
}

#[derive(Clone)]
pub(crate) struct Kuru2Book {
    market: Kuru2Market,
    instrument: String,
    orders: HashMap<u64, RestingOrder>,
    /// Raw displayed size per `(is_buy, price)`, active and passive together.
    levels: HashMap<(bool, u64), u128>,
    bands: BTreeMap<u32, (PassiveBand, PassiveDepth)>,
    next_queue: u64,
    warned_reduce_after_block: bool,
}

fn opposite(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

fn side_of(is_buy: bool) -> Side {
    if is_buy { Side::Buy } else { Side::Sell }
}

fn passive_order_id(side: Side, low_price: u32) -> String {
    match side {
        Side::Buy => format!("passive-bid-{low_price}"),
        Side::Sell => format!("passive-ask-{low_price}"),
    }
}

fn attrs(ctx: &LogContext) -> BlockchainAttrs {
    BlockchainAttrs::new(ctx.block_number, ctx.transaction_index, ctx.log_index)
        .with_transaction_hash(ctx.transaction_hash.clone())
}

impl Kuru2Book {
    pub(crate) fn new(market: Kuru2Market) -> Self {
        let instrument = market.instrument();
        Self {
            market,
            instrument,
            orders: HashMap::new(),
            levels: HashMap::new(),
            bands: BTreeMap::new(),
            next_queue: 0,
            warned_reduce_after_block: false,
        }
    }

    /// The book a stored snapshot describes, orders in their stored (queue)
    /// order.
    pub(crate) fn from_snapshot(market: Kuru2Market, snapshot: &StoredSnapshot) -> Result<Self> {
        let mut book = Self::new(market);
        for order in &snapshot.orders {
            book.insert(RestingOrder {
                order_id: order.order_id.parse().context("invalid snapshot orderId")?,
                user_id: u64::try_from(order.user_id)?,
                slot_idx: u8::try_from(order.slot_idx)?,
                side: order.side.into(),
                price_raw: u64::try_from(order.price_raw)?,
                size_raw: order.size_raw.parse().context("invalid snapshot sizeRaw")?,
                min_size_after_block: u32::try_from(order.min_size_after_block)?,
                maker_fee_pps: u32::try_from(order.maker_fee_pps)?,
                queue: 0,
            });
        }
        for band in &snapshot.passive_bands {
            let band = PassiveBand {
                low_price: u32::try_from(band.low_price)?,
                base_at_high: band.base_at_high.parse().context("invalid baseAtHigh")?,
                quote_at_low: band.quote_at_low.parse().context("invalid quoteAtLow")?,
                total_shares: band.total_shares.parse().context("invalid totalShares")?,
            };
            book.set_band(band);
        }
        Ok(book)
    }

    pub(crate) fn market(&self) -> &Kuru2Market {
        &self.market
    }

    fn insert(&mut self, mut order: RestingOrder) {
        order.queue = self.next_queue;
        self.next_queue += 1;
        *self
            .levels
            .entry((order.side == Side::Buy, order.price_raw))
            .or_default() += order.size_raw;
        self.orders.insert(order.order_id, order);
    }

    fn level(&self, side: Side, price_raw: u64) -> u128 {
        self.levels
            .get(&(side == Side::Buy, price_raw))
            .copied()
            .unwrap_or(0)
    }

    fn adjust_level(&mut self, side: Side, price_raw: u64, removed: u128, added: u128) {
        let key = (side == Side::Buy, price_raw);
        let level = self.levels.entry(key).or_default();
        *level = level.saturating_sub(removed) + added;
        if *level == 0 {
            self.levels.remove(&key);
        }
    }

    /// Apply one record, returning the normalized updates it produces. The
    /// active orders those updates prove stale are dropped as every
    /// consumer's feed drops them, so a snapshot never restores one.
    pub(crate) fn apply(&mut self, record: &DecodedRecord) -> Vec<MarketDataUpdate> {
        let updates = match &record.event {
            Kuru2Event::Book(book) => self.apply_book(&record.ctx, book),
            Kuru2Event::Trade(trade, fees) => self.apply_trade(&record.ctx, trade, fees),
            Kuru2Event::PassiveBand(band) => self.apply_band(&record.ctx, band),
        };
        let instrument = self.instrument.clone();
        remove_stale_orders(self, &instrument, &updates);
        updates
    }

    fn order_update(
        &self,
        ctx: &LogContext,
        side: Side,
        price_raw: u64,
        qty_before: u128,
        order_id: String,
        order_qty_after: u128,
    ) -> OrderBookUpdate {
        let market = &self.market;
        OrderBookUpdate::new(
            BookUpdate::new(
                ctx.timestamp_ns as u64,
                side,
                market.price(price_raw),
                market.size(qty_before),
                market.size(self.level(side, price_raw)),
            ),
            order_id,
            market.size(order_qty_after),
        )
        .with_blockchain_attrs(attrs(ctx))
    }

    fn apply_book(&mut self, ctx: &LogContext, record: &BookRecord) -> Vec<MarketDataUpdate> {
        let side = side_of(record.is_buy);
        let price_raw = u64::from(record.price);
        let (source_event_type, order_qty_after) = match record.kind {
            BookRecordKind::Sentinel => return Vec::new(),
            BookRecordKind::Live => {
                if record.min_size_after_block != 0 && !self.warned_reduce_after_block {
                    // The contract caps a stale order's visible size from the
                    // block after `minSizeAfterBlock`, without an event. This
                    // book keeps the full size, so depth can overstate it.
                    eprintln!(
                        "{}: order {} uses minSizeAfterBlock; stale-size caps are not modelled",
                        self.instrument, record.order_id
                    );
                    self.warned_reduce_after_block = true;
                }
                if let Some(previous) = self.orders.remove(&record.order_id) {
                    eprintln!(
                        "{}: order {} rested twice; replacing it",
                        self.instrument, record.order_id
                    );
                    self.adjust_level(previous.side, previous.price_raw, previous.size_raw, 0);
                }
                let qty_before = self.level(side, price_raw);
                self.insert(RestingOrder {
                    order_id: record.order_id,
                    user_id: record.user_id,
                    slot_idx: record.slot_idx,
                    side,
                    price_raw,
                    size_raw: record.size,
                    min_size_after_block: record.min_size_after_block,
                    maker_fee_pps: record.maker_fee_pps,
                    queue: 0,
                });
                let update = self.order_update(
                    ctx,
                    side,
                    price_raw,
                    qty_before,
                    record.order_id.to_string(),
                    record.size,
                );
                return vec![MarketDataUpdate::kuru2_order_update(
                    self.instrument.clone(),
                    Kuru2SourceEventType::OrderPlaced,
                    update,
                )];
            }
            BookRecordKind::Delete => (Kuru2SourceEventType::OrderRemoved, 0),
        };
        let Some(order) = self.orders.remove(&record.order_id) else {
            eprintln!(
                "{}: removal of unknown order {} in {}",
                self.instrument, record.order_id, ctx.transaction_hash
            );
            return Vec::new();
        };
        // The order's own side and price, which the record repeats.
        let qty_before = self.level(order.side, order.price_raw);
        self.adjust_level(order.side, order.price_raw, order.size_raw, 0);
        let update = self.order_update(
            ctx,
            order.side,
            order.price_raw,
            qty_before,
            order.order_id.to_string(),
            order_qty_after,
        );
        vec![MarketDataUpdate::kuru2_order_update(
            self.instrument.clone(),
            source_event_type,
            update,
        )]
    }

    fn apply_trade(
        &mut self,
        ctx: &LogContext,
        record: &TradeRecord,
        _fees: &TradeFees,
    ) -> Vec<MarketDataUpdate> {
        let maker_side = side_of(record.maker_is_buy);
        let taker_side = opposite(maker_side);
        let price_raw = u64::from(record.price);
        let price = self.market.price(price_raw);
        let filled_size = self.market.size(record.fill_size);
        let trade = TradeUpdate::new(ctx.timestamp_ns as u64, taker_side, price, filled_size);
        if record.passive {
            // The band update before this record already moved the book.
            return vec![MarketDataUpdate::trade_update(
                self.instrument.clone(),
                trade,
            )];
        }
        let Some(order) = self.orders.get(&record.order_id).cloned() else {
            eprintln!(
                "{}: fill of unknown order {} in {}",
                self.instrument, record.order_id, ctx.transaction_hash
            );
            return vec![MarketDataUpdate::trade_update(
                self.instrument.clone(),
                trade,
            )];
        };
        let qty_before = self.level(order.side, order.price_raw);
        // A zero remainder takes the whole order, including a dust tail the
        // fill itself does not cover.
        let remaining = record.updated_size;
        self.adjust_level(order.side, order.price_raw, order.size_raw, remaining);
        if remaining == 0 {
            self.orders.remove(&record.order_id);
        } else if let Some(order) = self.orders.get_mut(&record.order_id) {
            order.size_raw = remaining;
        }
        let order_book_update = self.order_update(
            ctx,
            order.side,
            order.price_raw,
            qty_before,
            order.order_id.to_string(),
            remaining,
        );
        let quote_scale = 10f64.powi(i32::from(self.market.quote_decimals));
        let fill_quote =
            self.market
                .quote_scales()
                .fill(record.maker_is_buy, price_raw, record.fill_size);
        let maker_fee_atoms = fill_quote * u128::from(record.maker_fee_pps) / PPS_DENOMINATOR;
        vec![MarketDataUpdate::kuru2_trade_order(
            self.instrument.clone(),
            Kuru2TradeOrderUpdate {
                order_book_update,
                trade_update: trade,
                trade_id: record.trade_id,
                order_id: record.order_id,
                maker_account_id: record.user_id,
                taker_account_id: ctx.account_id.unwrap_or_default(),
                maker_side,
                taker_side,
                price_raw,
                price,
                filled_size_raw: record.fill_size,
                filled_size,
                remaining_size_raw: remaining,
                remaining_size: self.market.size(remaining),
                notional: fill_quote as f64 / quote_scale,
                maker_fee_pps: record.maker_fee_pps,
                maker_fee_quote: maker_fee_atoms as f64 / quote_scale,
            },
        )]
    }

    /// Store `band`, returning its previous displayed depth.
    fn set_band(&mut self, band: PassiveBand) -> Option<PassiveDepth> {
        let depth = passive_depth(&self.market, &band);
        let previous =
            match band.base_at_high == 0 && band.quote_at_low == 0 && band.total_shares == 0 {
                true => self.bands.remove(&band.low_price),
                false => self.bands.insert(band.low_price, (band, depth)),
            }
            .map(|(_, depth)| depth);
        let before = previous.unwrap_or(PassiveDepth {
            bid_price: depth.bid_price,
            bid_size: 0,
            ask_price: depth.ask_price,
            ask_size: 0,
        });
        self.adjust_level(Side::Buy, before.bid_price, before.bid_size, depth.bid_size);
        self.adjust_level(
            Side::Sell,
            before.ask_price,
            before.ask_size,
            depth.ask_size,
        );
        previous
    }

    fn apply_band(&mut self, ctx: &LogContext, band: &PassiveBand) -> Vec<MarketDataUpdate> {
        let qty_before = [
            (Side::Buy, self.level(Side::Buy, u64::from(band.low_price))),
            (
                Side::Sell,
                self.level(
                    Side::Sell,
                    u64::from(band.low_price)
                        + self.market.passive_spread_ticks * self.market.tick_size,
                ),
            ),
        ];
        let previous = self.set_band(*band);
        let depth = passive_depth(&self.market, band);
        let mut updates = Vec::new();
        for (side, level_before) in qty_before {
            let (price, before, after) = match side {
                Side::Buy => (
                    depth.bid_price,
                    previous.map_or(0, |p| p.bid_size),
                    depth.bid_size,
                ),
                Side::Sell => (
                    depth.ask_price,
                    previous.map_or(0, |p| p.ask_size),
                    depth.ask_size,
                ),
            };
            if before == after {
                continue;
            }
            let update = self.order_update(
                ctx,
                side,
                price,
                level_before,
                passive_order_id(side, band.low_price),
                after,
            );
            let source_event_type = match before {
                0 => Kuru2SourceEventType::OrderPlaced,
                _ => Kuru2SourceEventType::PassiveBandUpdated,
            };
            updates.push(MarketDataUpdate::kuru2_order_update(
                self.instrument.clone(),
                source_event_type,
                update,
            ));
        }
        updates
    }

    /// Resting orders by side, price, then queue position.
    fn sorted_orders(&self) -> Vec<&RestingOrder> {
        let mut orders: Vec<&RestingOrder> = self.orders.values().collect();
        orders.sort_by_key(|order| (order.side == Side::Sell, order.price_raw, order.queue));
        orders
    }

    /// Archive snapshot of the book after block `block_number`.
    pub(crate) fn stored_snapshot(
        &self,
        timestamp_ns: i64,
        block_number: u64,
        block_hash: &str,
    ) -> StoredSnapshot {
        StoredSnapshot {
            snapshot_timestamp_ns: timestamp_ns,
            block_number: block_number as i64,
            block_hash: block_hash.to_owned(),
            received_timestamp_ns: None,
            orders: self
                .sorted_orders()
                .into_iter()
                .map(|order| StoredSnapshotOrder {
                    side: StoredSide::from(order.side),
                    price_raw: order.price_raw as i64,
                    order_id: order.order_id.to_string(),
                    user_id: order.user_id as i64,
                    slot_idx: i32::from(order.slot_idx),
                    size_raw: order.size_raw.to_string(),
                    min_size_after_block: i64::from(order.min_size_after_block),
                    maker_fee_pps: order.maker_fee_pps as i32,
                })
                .collect(),
            passive_bands: self
                .bands
                .values()
                .map(|(band, _)| StoredBand {
                    low_price: i64::from(band.low_price),
                    base_at_high: band.base_at_high.to_string(),
                    quote_at_low: band.quote_at_low.to_string(),
                    total_shares: band.total_shares.to_string(),
                })
                .collect(),
        }
    }

    /// Normalized per-order snapshot for the live feed and replay. Each price
    /// level lists its orders in queue order, then any passive depth.
    pub(crate) fn book_snapshot(&self, timestamp_ns: u64) -> BookSnapshot {
        let mut bids: BTreeMap<u64, Vec<BookOrder>> = BTreeMap::new();
        let mut asks: BTreeMap<u64, Vec<BookOrder>> = BTreeMap::new();
        for order in self.sorted_orders() {
            let levels = match order.side {
                Side::Buy => &mut bids,
                Side::Sell => &mut asks,
            };
            levels
                .entry(order.price_raw)
                .or_default()
                .push(BookOrder::new(
                    order.order_id.to_string(),
                    self.market.size(order.size_raw),
                ));
        }
        for (low_price, (_, depth)) in &self.bands {
            if depth.bid_size > 0 {
                bids.entry(depth.bid_price)
                    .or_default()
                    .push(BookOrder::new(
                        passive_order_id(Side::Buy, *low_price),
                        self.market.size(depth.bid_size),
                    ));
            }
            if depth.ask_size > 0 {
                asks.entry(depth.ask_price)
                    .or_default()
                    .push(BookOrder::new(
                        passive_order_id(Side::Sell, *low_price),
                        self.market.size(depth.ask_size),
                    ));
            }
        }
        let level = |(price, orders): (u64, Vec<BookOrder>)| {
            FeedBookLevel::new(self.market.price(price), orders)
        };
        BookSnapshot::new(
            timestamp_ns,
            self.instrument.clone(),
            bids.into_iter().rev().map(level).collect::<Vec<_>>(),
            asks.into_iter().map(level).collect::<Vec<_>>(),
        )
    }

    /// The top `depth` displayed levels per side, as raw `(price, size)`,
    /// best first, for comparing with `getL2Book`.
    pub(crate) fn top_levels(&self, depth: usize) -> (Levels, Levels) {
        let mut bids = Levels::new();
        let mut asks = Levels::new();
        for (&(is_buy, price), &size) in &self.levels {
            match is_buy {
                true => bids.push((price, size)),
                false => asks.push((price, size)),
            }
        }
        bids.sort_by_key(|&(price, _)| std::cmp::Reverse(price));
        asks.sort_by_key(|&(price, _)| price);
        bids.truncate(depth);
        asks.truncate(depth);
        (bids, asks)
    }
}

/// Only active orders. A passive band's depth on both sides comes from one
/// on-chain state that each band update replaces whole, so it cannot be
/// dropped one side at a time; a consumer's feed may drop that depth, and the
/// band's next update restores it.
impl OrderKeyedBook for Kuru2Book {
    type OrderKey = u64;

    fn resting_orders(&self) -> impl Iterator<Item = (&u64, Side, f64)> {
        self.orders
            .iter()
            .map(|(id, order)| (id, order.side, self.market.price(order.price_raw)))
    }

    fn remove_stale_order(&mut self, key: &u64) {
        if let Some(order) = self.orders.remove(key) {
            self.adjust_level(order.side, order.price_raw, order.size_raw, 0);
        }
    }
}

#[cfg(test)]
#[path = "book_tests.rs"]
mod tests;
