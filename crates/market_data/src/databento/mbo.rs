//! Order-by-order (`mbo`) book state, 1-minute snapshot encoding, and
//! normalization shared between Databento live recording, backfill, and
//! historical replay.

use super::events::DatabentoTradeSideInferer;
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate};
use apache_avro::types::Value;
use databento::dbn::FlagSet;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};

/// How often an MBO recorder or backfill writes a full book snapshot.
pub(super) const SNAPSHOT_INTERVAL_NS: i64 = 60_000_000_000;

/// One resting order in an archived MBO snapshot.
#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchivedSnapshotOrder {
    pub(crate) side: ArchivedSnapshotSide,
    pub(crate) price: f64,
    pub(crate) order_id: String,
    pub(crate) size: f64,
    /// The writer's `insertion_seq` for the order, bit-cast to Avro's `long`.
    pub(crate) queue_sequence: i64,
}

#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Copy, Debug, Deserialize)]
pub(crate) enum ArchivedSnapshotSide {
    Buy,
    Sell,
}

impl From<ArchivedSnapshotSide> for Side {
    fn from(side: ArchivedSnapshotSide) -> Self {
        match side {
            ArchivedSnapshotSide::Buy => Side::Buy,
            ArchivedSnapshotSide::Sell => Side::Sell,
        }
    }
}

/// One row of a Databento MBO snapshot segment.
#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchivedMboSnapshot {
    pub(crate) snapshot_timestamp_ns: i64,
    pub(crate) sequence_number: i64,
    /// The writer's next `insertion_seq`, bit-cast to Avro's `long`.
    pub(crate) next_queue_sequence: i64,
    pub(crate) orders: Vec<ArchivedSnapshotOrder>,
}

/// Lightweight resting order captured on the feed thread so Avro `Value`
/// construction can run on the background writer thread.
#[derive(Clone, Debug)]
pub(crate) struct SnapshotOrderData {
    side: Side,
    price: f64,
    order_id: String,
    size: f64,
    insertion_seq: u64,
}

/// A book captured on the feed thread: its resting orders and the queue
/// sequence the next order would get.
#[derive(Clone, Debug)]
pub(crate) struct CapturedSnapshot {
    orders: Vec<SnapshotOrderData>,
    next_insertion_seq: u64,
}

/// Encode a [`CapturedSnapshot`] as a `DatabentoOrderBookSnapshot` Avro
/// record. Called on the background writer thread during live recording.
/// Queue sequences are `u64` in memory and bit-cast to Avro's `long`.
pub(crate) fn encode_snapshot_avro(
    snapshot_ts_ns: i64,
    sequence_number: i64,
    raw_symbol: &str,
    snapshot: CapturedSnapshot,
) -> Value {
    let CapturedSnapshot {
        mut orders,
        next_insertion_seq,
    } = snapshot;
    orders.sort_by(|a, b| {
        side_rank(a.side)
            .cmp(&side_rank(b.side))
            .then(OrderedPrice(a.price).cmp(&OrderedPrice(b.price)))
            .then(a.insertion_seq.cmp(&b.insertion_seq))
    });
    let avro_orders = orders
        .into_iter()
        .map(|order| {
            let side_val = match order.side {
                Side::Buy => Value::Enum(0, "Buy".to_string()),
                Side::Sell => Value::Enum(1, "Sell".to_string()),
            };
            Value::Record(vec![
                ("side".to_string(), side_val),
                ("price".to_string(), Value::Double(order.price)),
                ("orderId".to_string(), Value::String(order.order_id)),
                ("size".to_string(), Value::Double(order.size)),
                (
                    "queueSequence".to_string(),
                    Value::Long(order.insertion_seq as i64),
                ),
            ])
        })
        .collect();
    Value::Record(vec![
        (
            "snapshotTimestampNs".to_string(),
            Value::Long(snapshot_ts_ns),
        ),
        ("sequenceNumber".to_string(), Value::Long(sequence_number)),
        ("rawSymbol".to_string(), Value::String(raw_symbol.to_owned())),
        (
            "nextQueueSequence".to_string(),
            Value::Long(next_insertion_seq as i64),
        ),
        ("orders".to_string(), Value::Array(avro_orders)),
    ])
}

/// One MBO event record, whether decoded live from DBN or read from Avro.
#[derive(Clone, Debug)]
pub(crate) struct MboRecord<'a> {
    pub(crate) timestamp_ns: i64,
    pub(crate) action: &'a str,
    pub(crate) side: Option<Side>,
    pub(crate) order_id: &'a str,
    pub(crate) price: f64,
    pub(crate) size: f64,
    pub(crate) flags: u8,
}

#[derive(Clone, Debug)]
struct RestingOrder {
    side: Side,
    price: f64,
    price_key: u64,
    size: f64,
    insertion_seq: u64,
}

/// In-memory order-by-order book state for one Databento MBO market.
///
/// Both live publishing and historical replay drive the exact same
/// [`MboBookState::apply_record`] so live and replayed `MarketDataUpdate`s
/// match identically.
#[derive(Default)]
pub(crate) struct MboBookState {
    orders: HashMap<String, RestingOrder>,
    bid_totals: BTreeMap<OrderedPrice, f64>,
    ask_totals: BTreeMap<OrderedPrice, f64>,
    next_insertion_seq: u64,
    in_snapshot: bool,
    /// True only once the book has seen a full image (`F_SNAPSHOT` ending in
    /// `F_LAST`, `Action::Clear`, an archived snapshot, or an explicit
    /// known-empty backfill start). Never set by a bare `Add` or `Modify`, so
    /// a partial book is never archived as a replay seed snapshot.
    complete: bool,
    /// True after an empty `BookSnapshot` (from `Clear` or an empty seed
    /// snapshot): the next resting order emits a non-empty `BookSnapshot` so
    /// `Feed::from_levels` marks the feed valid.
    needs_non_empty_snapshot: bool,
    side_inferer: DatabentoTradeSideInferer,
}

impl MboBookState {
    /// Whether this book holds a complete image (safe to snapshot for replay).
    pub(crate) fn is_complete(&self) -> bool {
        self.complete
    }

    /// Mark an empty book as complete when starting from a point known to have
    /// no resting orders (for example, the ITCH overnight closed window).
    pub(crate) fn mark_complete_empty(&mut self) {
        self.clear_orders();
        self.in_snapshot = false;
        self.complete = true;
        self.needs_non_empty_snapshot = true;
    }

    /// Whether a Databento `F_SNAPSHOT` stream is currently being accumulated.
    pub(crate) fn in_snapshot(&self) -> bool {
        self.in_snapshot
    }

    /// Seed the book from an archived 1-minute snapshot.
    ///
    /// Orders keep the queue sequence the writer gave them, and new orders
    /// continue from the writer's counter, so the `queue_sequence` values
    /// replay publishes are the ones the live stream published.
    pub(crate) fn seed_from_snapshot(&mut self, snapshot: &ArchivedMboSnapshot) {
        self.clear_orders();
        for order in &snapshot.orders {
            if !order.price.is_finite() || order.price <= 0.0 || order.size <= 0.0 {
                continue;
            }
            self.insert_order_at(
                order.order_id.clone(),
                Side::from(order.side),
                order.price,
                order.size,
                order.queue_sequence as u64,
            );
        }
        self.next_insertion_seq = snapshot.next_queue_sequence as u64;
        self.in_snapshot = false;
        self.complete = true;
        self.needs_non_empty_snapshot = self.orders.is_empty();
        self.refresh_bbo();
    }

    /// Apply one MBO record, returning the normalized [`MarketDataUpdate`]s it
    /// produces.
    pub(crate) fn apply_record(
        &mut self,
        instrument: &InstrumentId,
        record: &MboRecord<'_>,
    ) -> Vec<MarketDataUpdate> {
        let Ok(timestamp) = Timestamp::try_from(record.timestamp_ns) else {
            return Vec::new();
        };
        let flags = FlagSet::from(record.flags);
        let mut updates = Vec::new();

        if flags.is_snapshot() {
            self.in_snapshot = true;
            match record.action {
                "R" => {
                    self.clear_orders();
                    self.side_inferer = DatabentoTradeSideInferer::default();
                }
                "A" => {
                    if let Some(side) = record.side
                        && record.price.is_finite()
                        && record.price > 0.0
                        && record.size > 0.0
                    {
                        self.insert_order(
                            record.order_id.to_owned(),
                            side,
                            record.price,
                            record.size,
                        );
                    }
                }
                _ => {}
            }
            if flags.is_last() {
                self.in_snapshot = false;
                self.complete = true;
                self.needs_non_empty_snapshot = self.orders.is_empty();
                self.refresh_bbo();
                updates.push(MarketDataUpdate::book_snapshot(
                    self.to_book_snapshot(timestamp, instrument.clone()),
                ));
            }
            return updates;
        }

        // If a snapshot stream ended without F_LAST on its final record, emit
        // the accumulated snapshot before applying the first live event.
        if self.in_snapshot {
            self.in_snapshot = false;
            self.complete = true;
            self.needs_non_empty_snapshot = self.orders.is_empty();
            self.refresh_bbo();
            updates.push(MarketDataUpdate::book_snapshot(
                self.to_book_snapshot(timestamp, instrument.clone()),
            ));
        }

        match record.action {
            "R" => {
                self.clear_orders();
                self.side_inferer = DatabentoTradeSideInferer::default();
                self.complete = true;
                self.needs_non_empty_snapshot = true;
                updates.push(MarketDataUpdate::book_snapshot(
                    self.to_book_snapshot(timestamp, instrument.clone()),
                ));
            }
            "A" => {
                if let Some(side) = record.side
                    && record.price.is_finite()
                    && record.price > 0.0
                    && record.size > 0.0
                {
                    let price_key = normalize_price_key(record.price);
                    let qty_before = self.level_total(side, price_key);
                    let prev = self.orders.remove(record.order_id);
                    if let Some(prev_order) = &prev {
                        self.subtract_level(prev_order.side, prev_order.price_key, prev_order.size);
                    }
                    let seq = self.insert_order(
                        record.order_id.to_owned(),
                        side,
                        record.price,
                        record.size,
                    );
                    let qty_after = self.level_total(side, price_key);
                    self.refresh_bbo();
                    if self.needs_non_empty_snapshot {
                        self.needs_non_empty_snapshot = false;
                        updates.push(MarketDataUpdate::book_snapshot(
                            self.to_book_snapshot(timestamp, instrument.clone()),
                        ));
                    } else {
                        let mut order_update = OrderBookUpdate::new(
                            BookUpdate::new(timestamp, side, record.price, qty_before, qty_after),
                            record.order_id,
                            record.size,
                        );
                        order_update.queue_sequence = Some(seq);
                        if let Some(prev_order) = prev
                            && (prev_order.side != side || prev_order.price_key != price_key)
                        {
                            order_update = order_update
                                .with_previous_order_location(prev_order.side, prev_order.price);
                        }
                        updates.push(MarketDataUpdate::order_added(
                            instrument.clone(),
                            order_update,
                        ));
                    }
                }
            }
            "M" => {
                if let Some(side) = record.side
                    && record.price.is_finite()
                    && record.price > 0.0
                {
                    if record.size <= 0.0 {
                        if let Some(update) = self.cancel_order(
                            timestamp,
                            instrument,
                            record.order_id,
                            f64::INFINITY,
                        ) {
                            updates.push(update);
                        }
                    } else if let Some(prev) = self.orders.remove(record.order_id) {
                        let new_key = normalize_price_key(record.price);
                        if prev.side == side && prev.price_key == new_key {
                            let qty_before = self.level_total(side, new_key);
                            let qty_after = (qty_before - prev.size + record.size).max(0.0);
                            self.set_level_total(side, new_key, qty_after);
                            let insertion_seq = if record.size > prev.size {
                                self.alloc_seq()
                            } else {
                                prev.insertion_seq
                            };
                            self.orders.insert(
                                record.order_id.to_owned(),
                                RestingOrder {
                                    side,
                                    price: record.price,
                                    price_key: new_key,
                                    size: record.size,
                                    insertion_seq,
                                },
                            );
                            self.refresh_bbo();
                            let mut order_update = OrderBookUpdate::new(
                                BookUpdate::new(
                                    timestamp,
                                    side,
                                    record.price,
                                    qty_before,
                                    qty_after,
                                ),
                                record.order_id,
                                record.size,
                            );
                            order_update.queue_sequence = Some(insertion_seq);
                            updates.push(MarketDataUpdate::order_changed(
                                instrument.clone(),
                                order_update,
                            ));
                        } else {
                            self.subtract_level(prev.side, prev.price_key, prev.size);
                            let qty_before = self.level_total(side, new_key);
                            let seq = self.insert_order(
                                record.order_id.to_owned(),
                                side,
                                record.price,
                                record.size,
                            );
                            let qty_after = self.level_total(side, new_key);
                            self.refresh_bbo();
                            let mut order_update = OrderBookUpdate::new(
                                BookUpdate::new(
                                    timestamp,
                                    side,
                                    record.price,
                                    qty_before,
                                    qty_after,
                                ),
                                record.order_id,
                                record.size,
                            )
                            .with_previous_order_location(prev.side, prev.price);
                            order_update.queue_sequence = Some(seq);
                            updates.push(MarketDataUpdate::order_changed(
                                instrument.clone(),
                                order_update,
                            ));
                        }
                    } else {
                        // Unknown order id on Modify: treat as Add.
                        let price_key = normalize_price_key(record.price);
                        let qty_before = self.level_total(side, price_key);
                        let seq = self.insert_order(
                            record.order_id.to_owned(),
                            side,
                            record.price,
                            record.size,
                        );
                        let qty_after = self.level_total(side, price_key);
                        self.refresh_bbo();
                        if self.needs_non_empty_snapshot {
                            self.needs_non_empty_snapshot = false;
                            updates.push(MarketDataUpdate::book_snapshot(
                                self.to_book_snapshot(timestamp, instrument.clone()),
                            ));
                        } else {
                            let mut order_update = OrderBookUpdate::new(
                                BookUpdate::new(
                                    timestamp,
                                    side,
                                    record.price,
                                    qty_before,
                                    qty_after,
                                ),
                                record.order_id,
                                record.size,
                            );
                            order_update.queue_sequence = Some(seq);
                            updates.push(MarketDataUpdate::order_added(
                                instrument.clone(),
                                order_update,
                            ));
                        }
                    }
                }
            }
            "C" => {
                if let Some(update) =
                    self.cancel_order(timestamp, instrument, record.order_id, record.size)
                {
                    updates.push(update);
                }
            }
            // In Databento MBO, Trade and Fill do not modify the book (fills
            // are always accompanied by Cancel records). Only Trade emits a
            // public trade print so executions are never double-counted.
            "T" => {
                if record.price.is_finite()
                    && record.price > 0.0
                    && record.size > 0.0
                    && let Some(side) = self.side_inferer.side_for_trade(record.side, record.price)
                {
                    updates.push(MarketDataUpdate::trade_update(
                        instrument.clone(),
                        TradeUpdate::new(timestamp, side, record.price, record.size),
                    ));
                }
            }
            _ => {}
        }

        updates
    }

    /// Build a full [`BookSnapshot`] of the current resting book.
    pub(crate) fn to_book_snapshot(
        &self,
        timestamp: Timestamp,
        instrument: InstrumentId,
    ) -> BookSnapshot {
        let mut bids_by_price: BTreeMap<OrderedPrice, Vec<(u64, &str, f64)>> = BTreeMap::new();
        let mut asks_by_price: BTreeMap<OrderedPrice, Vec<(u64, &str, f64)>> = BTreeMap::new();
        for (order_id, order) in &self.orders {
            let entry = match order.side {
                Side::Buy => bids_by_price.entry(OrderedPrice(order.price)),
                Side::Sell => asks_by_price.entry(OrderedPrice(order.price)),
            };
            entry
                .or_default()
                .push((order.insertion_seq, order_id.as_str(), order.size));
        }

        let bids: Vec<_> = bids_by_price
            .into_iter()
            .rev()
            .map(|(price, mut orders)| {
                orders.sort_by_key(|(seq, _, _)| *seq);
                FeedBookLevel::new(
                    price.0,
                    orders
                        .into_iter()
                        .map(|(seq, id, size)| {
                            let mut order = BookOrder::new(id, size);
                            order.queue_sequence = Some(seq);
                            order
                        })
                        .collect::<Vec<_>>(),
                )
            })
            .collect();

        let asks: Vec<_> = asks_by_price
            .into_iter()
            .map(|(price, mut orders)| {
                orders.sort_by_key(|(seq, _, _)| *seq);
                FeedBookLevel::new(
                    price.0,
                    orders
                        .into_iter()
                        .map(|(seq, id, size)| {
                            let mut order = BookOrder::new(id, size);
                            order.queue_sequence = Some(seq);
                            order
                        })
                        .collect::<Vec<_>>(),
                )
            })
            .collect();

        BookSnapshot::new(timestamp, instrument, bids, asks)
    }

    /// Capture a lightweight copy of the book so Avro encoding can run off
    /// the live feed thread.
    pub(crate) fn capture_snapshot(&self) -> CapturedSnapshot {
        CapturedSnapshot {
            orders: self
                .orders
                .iter()
                .map(|(order_id, order)| SnapshotOrderData {
                    side: order.side,
                    price: order.price,
                    order_id: order_id.clone(),
                    size: order.size,
                    insertion_seq: order.insertion_seq,
                })
                .collect(),
            next_insertion_seq: self.next_insertion_seq,
        }
    }

    /// Encode the current resting book as a `DatabentoOrderBookSnapshot` Avro
    /// record.
    pub(crate) fn to_snapshot_avro(
        &self,
        snapshot_ts_ns: i64,
        sequence_number: i64,
        raw_symbol: &str,
    ) -> Value {
        encode_snapshot_avro(
            snapshot_ts_ns,
            sequence_number,
            raw_symbol,
            self.capture_snapshot(),
        )
    }

    fn cancel_order(
        &mut self,
        timestamp: Timestamp,
        instrument: &InstrumentId,
        order_id: &str,
        cancel_size: f64,
    ) -> Option<MarketDataUpdate> {
        let existing = self.orders.get(order_id)?.clone();
        let removed = if cancel_size <= 0.0 || cancel_size >= existing.size {
            existing.size
        } else {
            cancel_size
        };
        let remaining = (existing.size - removed).max(0.0);
        let qty_before = self.level_total(existing.side, existing.price_key);
        let qty_after = (qty_before - removed).max(0.0);
        self.set_level_total(existing.side, existing.price_key, qty_after);
        if remaining <= 0.0 {
            self.orders.remove(order_id);
            self.refresh_bbo();
            let mut order_update = OrderBookUpdate::new(
                BookUpdate::new(
                    timestamp,
                    existing.side,
                    existing.price,
                    qty_before,
                    qty_after,
                ),
                order_id,
                0.0,
            );
            order_update.queue_sequence = Some(existing.insertion_seq);
            Some(MarketDataUpdate::order_canceled(
                instrument.clone(),
                order_update,
            ))
        } else {
            if let Some(entry) = self.orders.get_mut(order_id) {
                entry.size = remaining;
            }
            self.refresh_bbo();
            let mut order_update = OrderBookUpdate::new(
                BookUpdate::new(
                    timestamp,
                    existing.side,
                    existing.price,
                    qty_before,
                    qty_after,
                ),
                order_id,
                remaining,
            );
            order_update.queue_sequence = Some(existing.insertion_seq);
            Some(MarketDataUpdate::order_changed(
                instrument.clone(),
                order_update,
            ))
        }
    }

    fn clear_orders(&mut self) {
        self.orders.clear();
        self.bid_totals.clear();
        self.ask_totals.clear();
    }

    fn alloc_seq(&mut self) -> u64 {
        let seq = self.next_insertion_seq;
        self.next_insertion_seq = self.next_insertion_seq.wrapping_add(1);
        seq
    }

    fn insert_order(&mut self, order_id: String, side: Side, price: f64, size: f64) -> u64 {
        let insertion_seq = self.alloc_seq();
        self.insert_order_at(order_id, side, price, size, insertion_seq)
    }

    fn insert_order_at(
        &mut self,
        order_id: String,
        side: Side,
        price: f64,
        size: f64,
        insertion_seq: u64,
    ) -> u64 {
        if let Some(prev) = self.orders.remove(&order_id) {
            self.subtract_level(prev.side, prev.price_key, prev.size);
        }
        let price_key = normalize_price_key(price);
        let total = self.level_total(side, price_key) + size;
        self.set_level_total(side, price_key, total);
        self.orders.insert(
            order_id,
            RestingOrder {
                side,
                price,
                price_key,
                size,
                insertion_seq,
            },
        );
        insertion_seq
    }

    fn side_totals(&self, side: Side) -> &BTreeMap<OrderedPrice, f64> {
        match side {
            Side::Buy => &self.bid_totals,
            Side::Sell => &self.ask_totals,
        }
    }

    fn side_totals_mut(&mut self, side: Side) -> &mut BTreeMap<OrderedPrice, f64> {
        match side {
            Side::Buy => &mut self.bid_totals,
            Side::Sell => &mut self.ask_totals,
        }
    }

    fn level_total(&self, side: Side, price_key: u64) -> f64 {
        self.side_totals(side)
            .get(&OrderedPrice(f64::from_bits(price_key)))
            .copied()
            .unwrap_or(0.0)
    }

    fn set_level_total(&mut self, side: Side, price_key: u64, total: f64) {
        let key = OrderedPrice(f64::from_bits(price_key));
        let totals = self.side_totals_mut(side);
        if total <= 0.0 {
            totals.remove(&key);
        } else {
            totals.insert(key, total);
        }
    }

    fn subtract_level(&mut self, side: Side, price_key: u64, amount: f64) {
        let after = (self.level_total(side, price_key) - amount).max(0.0);
        self.set_level_total(side, price_key, after);
    }

    fn refresh_bbo(&mut self) {
        if let (Some(best_bid), Some(best_ask)) = (
            self.bid_totals.keys().next_back(),
            self.ask_totals.keys().next(),
        ) {
            self.side_inferer.observe_bbo(best_bid.0, best_ask.0);
        }
    }
}

fn side_rank(side: Side) -> u8 {
    match side {
        Side::Buy => 0,
        Side::Sell => 1,
    }
}

fn normalize_price_key(price: f64) -> u64 {
    if price == 0.0 {
        0.0f64.to_bits()
    } else {
        price.to_bits()
    }
}

#[derive(Clone, Copy, Debug)]
struct OrderedPrice(f64);

impl PartialEq for OrderedPrice {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0).is_eq()
    }
}

impl Eq for OrderedPrice {}

impl PartialOrd for OrderedPrice {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedPrice {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}
