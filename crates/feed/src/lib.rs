use monte_core::{
    BookEvent, BookLevel as AggregateBookLevel, InstrumentId, OrderId, Side, SignalId, Timestamp,
};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fmt;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

pub mod aftermath_perps;
mod book_orders;
mod curve;
mod decimal_string;
mod hex_bytes;
mod level_batch;
pub mod market_data;
mod maturity;
mod scalars;
mod side_levels;
mod source_exchange;
mod stale_orders;
pub use aftermath_perps::*;
pub use book_orders::BookOrders;
pub use curve::{BookCurves, ClmmGrid, CurveRange, CurveTable, LevelCurve};
pub use market_data::*;
pub use maturity::{maturity_ns, parse_ddmmmyyyy_utc_seconds};
pub use scalars::{FeedScalarUpdate, FeedScalars, ScalarUpdate};
pub use source_exchange::SourceExchange;
pub use stale_orders::{OrderKeyedBook, remove_orders_crossed_by};

use level_batch::ListedOrder;
use side_levels::SideLevels;

const TRADE_IMPACT_QTY_EPSILON: f64 = 1e-9;

/// How far from the midpoint a level venue's feed keeps levels, in basis
/// points, unless its strategy says otherwise with `max_book_depth_bps`.
///
/// Wide enough for signals that read near the touch, and far short of the
/// whole book a venue streams: a Coinbase ETH-USD book runs to about 19,500
/// levels, the furthest beyond a hundred times the midpoint. A strategy that
/// reads deeper than this, which a `PriceForNotional` with a large
/// `target_notional` and no `max_depth_bps` can, sets its own depth or sets
/// `0` to keep every level.
pub const DEFAULT_MAX_BOOK_DEPTH_BPS: f64 = 200.0;

/// A side is never cut below this many levels, however wide it is. A thin
/// side is cheap to hold whole and is the one a cut would hurt.
pub const MIN_RETAINED_LEVELS: usize = 20;

/// Level updates a feed applies before it counts as seeded, for venues that
/// send a snapshot only on subscribe. See `Feed::is_valid`.
pub const LEVEL_UPDATES_TO_SEED: u32 = 30;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookOrder {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_id: Option<OrderId>,
    pub quantity: f64,
    /// Optional venue FIFO priority; absent for feeds that order by identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_sequence: Option<u64>,
}

impl BookOrder {
    pub fn new(order_id: impl Into<OrderId>, quantity: f64) -> Self {
        Self {
            order_id: Some(order_id.into()),
            quantity,
            queue_sequence: None,
        }
    }

    pub fn aggregate(quantity: f64) -> Self {
        Self {
            order_id: None,
            quantity,
            queue_sequence: None,
        }
    }
}

/// One price on one side of a book: its quantity, and the orders resting
/// there where the venue names them.
///
/// An aggregate venue's level is a price and a quantity, which a book holds
/// as just that: such a level is made, changed, and dropped many times a
/// second at a deep book's edge, and giving it an order list cost an
/// allocation and a free each time, and a pointer to follow for every read of
/// its quantity. A level whose venue names its orders keeps them, and its
/// quantity is their sum. Either way it formats, compares, and serializes as
/// it always has, an aggregate level as one unnamed order for the whole level.
#[derive(Clone, PartialEq)]
pub struct FeedBookLevel {
    pub price: f64,
    /// The level's quantity: its own, for an aggregate level; else the sum
    /// of `orders`, kept in step by every change to them.
    quantity: f64,
    /// `None` for an aggregate level: one unnamed order for the whole level.
    orders: Option<BookOrders>,
    /// How many orders rest at this level, as an aggregate venue that counts
    /// them reports it. `None` where the venue does not, and once the feed
    /// changes the level's quantity itself, since a trade or level update
    /// does not say how many orders it took.
    pub order_count: Option<u32>,
}

impl FeedBookLevel {
    pub fn new(price: f64, orders: impl Into<Vec<BookOrder>>) -> Self {
        let mut level = Self::aggregate(price, 0.0);
        level.set_orders(BookOrders::from(orders.into()));
        level
    }

    pub fn aggregate(price: f64, quantity: f64) -> Self {
        Self {
            price,
            quantity,
            orders: None,
            order_count: None,
        }
    }

    pub fn with_order_count(mut self, order_count: Option<u32>) -> Self {
        self.order_count = order_count;
        self
    }

    pub fn quantity(&self) -> f64 {
        self.quantity
    }

    /// The orders the venue names at this level, in queue order. An
    /// aggregate level names none.
    pub fn orders(&self) -> &[BookOrder] {
        self.orders.as_deref().unwrap_or(&[])
    }

    /// Multiply the level's quantity, and every order's, by `multiplier`.
    pub fn scale_quantities(&mut self, multiplier: f64) {
        match self.orders {
            None => self.quantity *= multiplier,
            Some(_) => self.edit_orders(|orders| {
                for order in orders.iter_mut() {
                    order.quantity *= multiplier;
                }
            }),
        }
    }

    /// The level's orders as it has always listed them: an aggregate level's
    /// is one unnamed order for the whole level.
    fn listed_orders(&self) -> BookOrders {
        match &self.orders {
            Some(orders) => orders.clone(),
            None => BookOrders::from([BookOrder::aggregate(self.quantity)]),
        }
    }

    /// Change the level's orders through `edit`, keeping its quantity their
    /// sum. An aggregate level is edited as its one unnamed order.
    fn edit_orders<R>(&mut self, edit: impl FnOnce(&mut BookOrders) -> R) -> R {
        let mut orders = match self.orders.take() {
            Some(orders) => orders,
            None => BookOrders::from([BookOrder::aggregate(self.quantity)]),
        };
        let result = edit(&mut orders);
        self.set_orders(orders);
        result
    }

    /// Hold `orders`, as an aggregate level when they are one unnamed order.
    fn set_orders(&mut self, orders: BookOrders) {
        self.quantity = orders.iter().map(|order| order.quantity).sum();
        self.orders = match &*orders {
            [order] if order.order_id.is_none() && order.queue_sequence.is_none() => None,
            _ => Some(orders),
        };
    }

    /// Make this the aggregate level `FeedBookLevel::aggregate` would build
    /// at its price.
    fn set_aggregate_quantity(&mut self, quantity: f64) {
        self.quantity = quantity;
        self.orders = None;
        self.order_count = None;
    }

    fn aggregate_level(&self) -> AggregateBookLevel {
        AggregateBookLevel::new(self.price, self.quantity())
    }
}

impl fmt::Debug for FeedBookLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FeedBookLevel")
            .field("price", &self.price)
            .field("orders", &self.listed_orders())
            .field("order_count", &self.order_count)
            .finish()
    }
}

/// A level as the live stream and archives carry it: its price, its orders
/// (one unnamed order for an aggregate level), and the order count a venue
/// reports.
#[derive(Serialize, Deserialize)]
#[serde(rename = "FeedBookLevel")]
struct WireLevel {
    price: f64,
    orders: BookOrders,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    order_count: Option<u32>,
}

impl Serialize for FeedBookLevel {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        WireLevel {
            price: self.price,
            orders: self.listed_orders(),
            order_count: self.order_count,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for FeedBookLevel {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = WireLevel::deserialize(deserializer)?;
        let mut level = Self::aggregate(wire.price, 0.0);
        level.set_orders(wire.orders);
        Ok(level.with_order_count(wire.order_count))
    }
}

impl From<AggregateBookLevel> for FeedBookLevel {
    fn from(level: AggregateBookLevel) -> Self {
        Self::aggregate(level.price, level.quantity)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SideBook<const IS_BUY: bool> {
    levels: SideLevels,
    /// The curve range of each level drawn from an AMM pool; empty for every
    /// other venue's book.
    curves: CurveTable,
}

pub type BuyBook = SideBook<true>;
pub type SellBook = SideBook<false>;

impl<const IS_BUY: bool> SideBook<IS_BUY> {
    const SIDE: Side = if IS_BUY { Side::Buy } else { Side::Sell };

    pub fn new(levels: impl Into<Vec<FeedBookLevel>>) -> Self {
        Self {
            levels: SideLevels::new(sorted_levels(levels.into(), Self::SIDE)),
            curves: CurveTable::default(),
        }
    }

    /// The curve range of each level drawn from an AMM pool, by level price.
    pub fn curves(&self) -> &CurveTable {
        &self.curves
    }

    /// The side's levels, best first.
    pub fn levels(&self) -> &VecDeque<FeedBookLevel> {
        self.levels.levels()
    }

    pub fn best(&self) -> Option<&FeedBookLevel> {
        self.levels.levels().front()
    }

    pub fn quantity_at(&self, price: f64) -> f64 {
        quantity_at(self.levels.levels(), Self::SIDE, price)
    }

    /// Set the level at `price` to `quantity`, as an ordinary level: any
    /// curve range it had no longer describes it.
    pub fn set_level_quantity(&mut self, price: f64, quantity: f64) -> (f64, f64) {
        self.set_level(price, quantity, None)
    }

    /// Set the level at `price` to `quantity`, covering `curve` when it is
    /// drawn from an AMM pool.
    pub fn set_level(
        &mut self,
        price: f64,
        quantity: f64,
        curve: Option<CurveRange>,
    ) -> (f64, f64) {
        let before = set_level_quantity(self.levels.levels_mut(), Self::SIDE, price, quantity);
        self.curves.set(price, quantity, curve);
        (before, quantity.max(0.0))
    }

    pub fn set_order_quantity(
        &mut self,
        price: f64,
        order_id: &OrderId,
        quantity: f64,
    ) -> (f64, f64) {
        self.set_order_quantity_with_sequence(price, order_id, quantity, None)
    }

    pub(crate) fn set_order_quantity_with_sequence(
        &mut self,
        price: f64,
        order_id: &OrderId,
        quantity: f64,
        queue_sequence: Option<u64>,
    ) -> (f64, f64) {
        let quantity = quantity.max(0.0);
        let found = level_search(self.levels.levels(), Self::SIDE, price);
        if found.is_err() && quantity <= 0.0 {
            return (0.0, 0.0);
        }
        set_found_order_quantity(
            self.levels.levels_mut(),
            found,
            price,
            order_id,
            quantity,
            queue_sequence,
        )
    }

    /// The side as prices and aggregate quantities, shared rather than
    /// copied: callers only read it, and it is rebuilt when the side changes.
    pub fn aggregate_levels(&self) -> Arc<Vec<AggregateBookLevel>> {
        self.levels.aggregate()
    }

    /// Drop the tail further than `max_bps` from `midpoint`.
    fn trim_beyond(&mut self, midpoint: f64, max_bps: f64) {
        let keep = retained_level_count(self.levels.levels(), midpoint, max_bps);
        if keep < self.levels.levels().len() {
            self.levels.levels_mut().truncate(keep);
        }
    }
}

/// The signals a feed notifies, shared between copies of the feed.
///
/// The engine copies a feed for every update it applies, and the lists change
/// only while a strategy is being built, so a copy shares them rather than
/// allocating its own.
#[derive(Clone, Default, PartialEq)]
pub struct FeedSubscriptions(Arc<SubscriberLists>);

#[derive(Clone, Default)]
struct SubscriberLists {
    book_update_subscribers: Vec<SignalId>,
    trade_update_subscribers: Vec<SignalId>,
    scalar_update_subscribers: Vec<SignalId>,
    graph_id: Option<u64>,
    book_update_indices: Vec<usize>,
    trade_update_indices: Vec<usize>,
}

impl PartialEq for SubscriberLists {
    fn eq(&self, other: &Self) -> bool {
        self.book_update_subscribers == other.book_update_subscribers
            && self.trade_update_subscribers == other.trade_update_subscribers
            && self.scalar_update_subscribers == other.scalar_update_subscribers
    }
}

impl FeedSubscriptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe_book_updates(&mut self, signal_id: impl Into<SignalId>) {
        let signal_id = signal_id.into();
        if !self.0.book_update_subscribers.contains(&signal_id) {
            let lists = Arc::make_mut(&mut self.0);
            lists.book_update_subscribers.push(signal_id);
            lists.graph_id = None;
            lists.book_update_indices.clear();
            lists.trade_update_indices.clear();
        }
    }

    pub fn subscribe_book_updates_with_index(
        &mut self,
        graph_id: u64,
        signal_id: impl Into<SignalId>,
        index: usize,
    ) {
        let signal_id = signal_id.into();
        if !self.0.book_update_subscribers.contains(&signal_id) {
            let lists = Arc::make_mut(&mut self.0);
            let same_graph = match lists.graph_id {
                None if lists.book_update_subscribers.is_empty()
                    && lists.trade_update_subscribers.is_empty() =>
                {
                    lists.graph_id = Some(graph_id);
                    true
                }
                Some(existing) => existing == graph_id,
                None => false,
            };
            let keep_indices = same_graph
                && lists.book_update_indices.len() == lists.book_update_subscribers.len();
            lists.book_update_subscribers.push(signal_id);
            if keep_indices {
                lists.book_update_indices.push(index);
            } else {
                lists.graph_id = None;
                lists.book_update_indices.clear();
                lists.trade_update_indices.clear();
            }
        }
    }

    pub fn subscribe_trade_updates(&mut self, signal_id: impl Into<SignalId>) {
        let signal_id = signal_id.into();
        if !self.0.trade_update_subscribers.contains(&signal_id) {
            let lists = Arc::make_mut(&mut self.0);
            lists.trade_update_subscribers.push(signal_id);
            lists.graph_id = None;
            lists.book_update_indices.clear();
            lists.trade_update_indices.clear();
        }
    }

    pub fn subscribe_trade_updates_with_index(
        &mut self,
        graph_id: u64,
        signal_id: impl Into<SignalId>,
        index: usize,
    ) {
        let signal_id = signal_id.into();
        if !self.0.trade_update_subscribers.contains(&signal_id) {
            let lists = Arc::make_mut(&mut self.0);
            let same_graph = match lists.graph_id {
                None if lists.book_update_subscribers.is_empty()
                    && lists.trade_update_subscribers.is_empty() =>
                {
                    lists.graph_id = Some(graph_id);
                    true
                }
                Some(existing) => existing == graph_id,
                None => false,
            };
            let keep_indices = same_graph
                && lists.trade_update_indices.len() == lists.trade_update_subscribers.len();
            lists.trade_update_subscribers.push(signal_id);
            if keep_indices {
                lists.trade_update_indices.push(index);
            } else {
                lists.graph_id = None;
                lists.book_update_indices.clear();
                lists.trade_update_indices.clear();
            }
        }
    }

    pub fn subscribe_scalar_updates(&mut self, signal_id: impl Into<SignalId>) {
        let signal_id = signal_id.into();
        if !self.0.scalar_update_subscribers.contains(&signal_id) {
            Arc::make_mut(&mut self.0)
                .scalar_update_subscribers
                .push(signal_id);
        }
    }

    pub fn book_update_subscribers(&self) -> &[SignalId] {
        &self.0.book_update_subscribers
    }

    pub fn book_update_subscriber_indices_for_graph(&self, graph_id: u64) -> Option<&[usize]> {
        if self.0.book_update_subscribers.is_empty() {
            return Some(&[]);
        }
        (self.0.graph_id == Some(graph_id)
            && self.0.book_update_indices.len() == self.0.book_update_subscribers.len())
        .then_some(self.0.book_update_indices.as_slice())
    }

    pub fn trade_update_subscribers(&self) -> &[SignalId] {
        &self.0.trade_update_subscribers
    }

    pub fn scalar_update_subscribers(&self) -> &[SignalId] {
        &self.0.scalar_update_subscribers
    }

    pub fn contains_subscriber(&self, id: &SignalId) -> bool {
        self.0.book_update_subscribers.contains(id)
            || self.0.trade_update_subscribers.contains(id)
            || self.0.scalar_update_subscribers.contains(id)
    }

    pub fn trade_update_subscriber_indices_for_graph(&self, graph_id: u64) -> Option<&[usize]> {
        if self.0.trade_update_subscribers.is_empty() {
            return Some(&[]);
        }
        (self.0.graph_id == Some(graph_id)
            && self.0.trade_update_indices.len() == self.0.trade_update_subscribers.len())
        .then_some(self.0.trade_update_indices.as_slice())
    }
}

impl fmt::Debug for FeedSubscriptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FeedSubscriptions")
            .field("book_update_subscribers", &self.0.book_update_subscribers)
            .field("trade_update_subscribers", &self.0.trade_update_subscribers)
            .field(
                "scalar_update_subscribers",
                &self.0.scalar_update_subscribers,
            )
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Feed {
    instrument: InstrumentId,
    buy_book: BuyBook,
    sell_book: SellBook,
    blockchain_attrs: Option<BlockchainAttrs>,
    scalars: FeedScalars,
    subscriptions: FeedSubscriptions,
    valid: bool,
    seen_book_snapshot: bool,
    /// Whether any book data has been applied: a snapshot, an empty one
    /// included, or a level or order update. Unlike `has_book_data()`, which
    /// says whether the book has levels now, this tells a feed that has shown
    /// an empty book, which is known to be empty, from one that has shown
    /// nothing yet.
    book_data_received: bool,
    seen_finite_scalar: bool,
    /// Whether a finite scalar update may seed this feed when no book updates
    /// have arrived. Off by default; enabled only for scalar-only feeds with
    /// no book/trade subscribers or actors reading their book.
    seed_on_scalar: bool,
    level_updates: u32,
    /// Whether `level_updates_to_seed` level updates may seed this feed. False
    /// for a venue that has a whole book coming on its own, which waits for it
    /// instead: see `SourceExchange::feed_waits_for_a_snapshot`.
    level_updates_seed: bool,
    /// Number of level updates required to seed when `level_updates_seed` is
    /// true. Defaults to [`LEVEL_UPDATES_TO_SEED`]; `1` seeds immediately on
    /// the first book update.
    level_updates_to_seed: u32,
    /// `None` keeps every level, which is what an order feed always does:
    /// its levels carry the venue order ids the simulator queues against.
    max_book_depth_bps: Option<f64>,
    /// Timestamp of the most recent book snapshot or book update applied to
    /// this feed. Trades do not advance it, so a trade stream cannot mask a
    /// stalled book.
    last_book_timestamp: Option<Timestamp>,
}

impl Feed {
    pub fn new(instrument: impl Into<InstrumentId>) -> Self {
        Self {
            instrument: instrument.into(),
            buy_book: BuyBook::default(),
            sell_book: SellBook::default(),
            blockchain_attrs: None,
            scalars: FeedScalars::default(),
            subscriptions: FeedSubscriptions::default(),
            valid: false,
            seen_book_snapshot: false,
            book_data_received: false,
            seen_finite_scalar: false,
            seed_on_scalar: false,
            level_updates: 0,
            level_updates_seed: true,
            level_updates_to_seed: LEVEL_UPDATES_TO_SEED,
            max_book_depth_bps: None,
            last_book_timestamp: None,
        }
    }

    /// Whether level updates may seed this feed, which a venue publishing its
    /// own book snapshots sets false. Carried across a snapshot, which rebuilds
    /// the feed.
    pub fn with_level_updates_seed(mut self, level_updates_seed: bool) -> Self {
        self.level_updates_seed = level_updates_seed;
        self
    }

    pub fn level_updates_seed(&self) -> bool {
        self.level_updates_seed
    }

    /// How many level updates seed this feed when `level_updates_seed` is true
    /// (clamped to at least 1). `1` seeds immediately on the first book update.
    pub fn with_level_updates_to_seed(mut self, level_updates_to_seed: u32) -> Self {
        self.level_updates_to_seed = level_updates_to_seed.max(1);
        self
    }

    pub fn level_updates_to_seed(&self) -> u32 {
        self.level_updates_to_seed
    }

    /// Update the feed's seeding policy in place.
    pub fn set_seeding(&mut self, level_updates_seed: bool, level_updates_to_seed: u32) {
        self.level_updates_seed = level_updates_seed;
        self.level_updates_to_seed = level_updates_to_seed.max(1);
    }

    /// Whether a finite scalar update may seed this feed before any book data
    /// arrives. Carried across a snapshot, which rebuilds the feed.
    pub fn with_seed_on_scalar(mut self, seed_on_scalar: bool) -> Self {
        self.seed_on_scalar = seed_on_scalar;
        self
    }

    pub fn seed_on_scalar(&self) -> bool {
        self.seed_on_scalar
    }

    pub fn set_seed_on_scalar(&mut self, seed_on_scalar: bool) {
        self.seed_on_scalar = seed_on_scalar;
    }

    /// How far from the midpoint this feed keeps levels. `None` keeps every
    /// level, which a strategy asks for with `max_book_depth_bps: 0`.
    pub fn with_max_book_depth_bps(mut self, max_book_depth_bps: Option<f64>) -> Self {
        self.set_max_book_depth_bps(max_book_depth_bps);
        self
    }

    /// Applies at once, so a book already held deeper than the new setting,
    /// which is what a snapshot carries, is brought down to it rather than
    /// waiting for its next change.
    pub fn set_max_book_depth_bps(&mut self, max_book_depth_bps: Option<f64>) {
        self.max_book_depth_bps = max_book_depth_bps;
        self.trim_to_depth();
    }

    /// A feed holding a whole book, which is what a snapshot carries, so the
    /// result is valid. A snapshot with no levels on either side carries no
    /// book at all: a recorder sends one to say the book is unknown, as the
    /// Binance diff-depth recorder does while it buffers after a lost diff,
    /// so it leaves the feed unseeded rather than valid with no prices. A
    /// one-sided book is still a book, and seeds.
    pub fn from_levels(
        instrument: impl Into<InstrumentId>,
        buy_levels: impl Into<Vec<FeedBookLevel>>,
        sell_levels: impl Into<Vec<FeedBookLevel>>,
    ) -> Self {
        let buy_levels = buy_levels.into();
        let sell_levels = sell_levels.into();
        let valid = !buy_levels.is_empty() || !sell_levels.is_empty();
        Self {
            instrument: instrument.into(),
            buy_book: BuyBook::new(buy_levels),
            sell_book: SellBook::new(sell_levels),
            blockchain_attrs: None,
            scalars: FeedScalars::default(),
            subscriptions: FeedSubscriptions::default(),
            valid,
            seen_book_snapshot: true,
            book_data_received: true,
            seen_finite_scalar: false,
            seed_on_scalar: false,
            level_updates: 0,
            level_updates_seed: true,
            level_updates_to_seed: LEVEL_UPDATES_TO_SEED,
            max_book_depth_bps: None,
            last_book_timestamp: None,
        }
    }

    /// Record the timestamp of the snapshot that built this feed.
    pub fn with_last_book_timestamp(mut self, timestamp: Option<Timestamp>) -> Self {
        self.last_book_timestamp = timestamp;
        self
    }

    pub fn last_book_timestamp(&self) -> Option<Timestamp> {
        self.last_book_timestamp
    }

    /// Give each side the curve ranges a book snapshot lists for its
    /// levels, for a book drawn from an AMM pool.
    pub fn with_curves(mut self, curves: Option<&BookCurves>) -> Self {
        if let Some(curves) = curves {
            self.buy_book.curves = CurveTable::from_levels(&curves.bids);
            self.sell_book.curves = CurveTable::from_levels(&curves.asks);
        }
        self
    }

    pub fn with_subscriptions(mut self, subscriptions: FeedSubscriptions) -> Self {
        self.subscriptions = subscriptions;
        self
    }

    pub fn instrument(&self) -> &InstrumentId {
        &self.instrument
    }

    pub fn buy_book(&self) -> &BuyBook {
        &self.buy_book
    }

    pub fn sell_book(&self) -> &SellBook {
        &self.sell_book
    }

    pub fn blockchain_attrs(&self) -> Option<&BlockchainAttrs> {
        self.blockchain_attrs.as_ref()
    }

    pub fn subscriptions(&self) -> &FeedSubscriptions {
        &self.subscriptions
    }

    pub fn subscriptions_mut(&mut self) -> &mut FeedSubscriptions {
        &mut self.subscriptions
    }

    pub fn block_number(&self) -> Option<u64> {
        self.blockchain_attrs
            .as_ref()
            .map(|attrs| attrs.block_number)
    }

    pub fn transaction_index(&self) -> Option<u64> {
        self.blockchain_attrs
            .as_ref()
            .and_then(|attrs| attrs.transaction_index)
    }

    pub fn log_index(&self) -> Option<u64> {
        self.blockchain_attrs.as_ref().map(|attrs| attrs.log_index)
    }

    pub fn transaction_hash(&self) -> Option<&str> {
        self.blockchain_attrs
            .as_ref()
            .and_then(|attrs| attrs.transaction_hash.as_deref())
    }

    /// Quantity resting at `price`, zero when the feed holds no such level.
    pub fn quantity_at(&self, side: Side, price: f64) -> f64 {
        match side {
            Side::Buy => self.buy_book.quantity_at(price),
            Side::Sell => self.sell_book.quantity_at(price),
        }
    }

    pub fn best_bid(&self) -> Option<AggregateBookLevel> {
        self.buy_book.best().map(FeedBookLevel::aggregate_level)
    }

    pub fn best_ask(&self) -> Option<AggregateBookLevel> {
        self.sell_book.best().map(FeedBookLevel::aggregate_level)
    }

    /// Best bid above best ask. No venue's book can cross, so a crossed feed
    /// is missing an update or holds one it should not.
    pub fn is_crossed(&self) -> bool {
        matches!(
            (self.best_bid(), self.best_ask()),
            (Some(bid), Some(ask)) if bid.price > ask.price
        )
    }

    pub fn update_level_quantity(
        &mut self,
        timestamp: Timestamp,
        side: Side,
        price: f64,
        qty_after: f64,
    ) -> BookUpdate {
        self.last_book_timestamp = Some(timestamp);
        let (qty_before, qty_after) = match side {
            Side::Buy => self.buy_book.set_level_quantity(price, qty_after),
            Side::Sell => self.sell_book.set_level_quantity(price, qty_after),
        };
        self.trim_to_depth();
        BookUpdate {
            timestamp,
            side,
            price,
            qty_before,
            qty_after,
            level: None,
            blockchain_attrs: None,
            curve: None,
        }
    }

    pub fn update_order_quantity(
        &mut self,
        timestamp: Timestamp,
        side: Side,
        price: f64,
        order_id: impl Into<OrderId>,
        order_qty_after: f64,
    ) -> OrderBookUpdate {
        self.last_book_timestamp = Some(timestamp);
        let order_id = order_id.into();
        let (qty_before, qty_after) = match side {
            Side::Buy => self
                .buy_book
                .set_order_quantity(price, &order_id, order_qty_after),
            Side::Sell => self
                .sell_book
                .set_order_quantity(price, &order_id, order_qty_after),
        };
        OrderBookUpdate::new(
            BookUpdate::new(timestamp, side, price, qty_before, qty_after),
            order_id,
            order_qty_after,
        )
    }

    pub fn max_book_depth_bps(&self) -> Option<f64> {
        self.max_book_depth_bps
    }

    pub fn apply_book_update(&mut self, update: &BookUpdate) {
        self.apply_book_update_untrimmed(update);
        self.trim_to_depth();
    }

    fn apply_book_update_untrimmed(&mut self, update: &BookUpdate) {
        self.apply_book_update_untrimmed_no_seed(update);
        self.maybe_seed_after_level_updates();
    }

    fn apply_book_update_untrimmed_no_seed(&mut self, update: &BookUpdate) -> f64 {
        self.record_level_update(update);
        let (before, _) = match update.side {
            Side::Buy => self
                .buy_book
                .set_level(update.price, update.qty_after, update.curve),
            Side::Sell => self
                .sell_book
                .set_level(update.price, update.qty_after, update.curve),
        };
        before
    }

    /// What a level update does to the feed besides changing its level.
    fn record_level_update(&mut self, update: &BookUpdate) {
        self.last_book_timestamp = Some(update.timestamp);
        self.book_data_received = true;
        self.level_updates = self.level_updates.saturating_add(1);
        if self.level_updates_seed
            && self.level_updates_to_seed > 1
            && self.level_updates >= self.level_updates_to_seed
        {
            self.valid = true;
        }
        if let Some(attrs) = update.blockchain_attrs.clone() {
            self.blockchain_attrs = Some(attrs);
        }
    }

    /// Immediate seeding (`level_updates_to_seed == 1`) requires at least one
    /// resting level so a zero-quantity deletion on an empty book does not
    /// mark an empty feed valid (matching `apply_order_book_update`).
    fn maybe_seed_after_level_updates(&mut self) {
        if self.level_updates_seed
            && self.level_updates_to_seed == 1
            && self.level_updates >= 1
            && self.has_book_data()
        {
            self.valid = true;
        }
    }

    /// Apply a batch and fill in each change's actual previous quantity.
    /// Some sources send only absolute sizes, including for existing prices.
    pub fn apply_multi_level_book_update(&mut self, update: &mut MultiLevelBookUpdate) {
        self.apply_level_batch(update);
        self.trim_to_depth();
    }

    /// Apply every level in `update`, untrimmed, returning how it listed each
    /// side's changes. A side listed in price order, either way round, is
    /// applied in book order with one search cursor moving down the side,
    /// which ends where the last change was found; any other side is applied
    /// change by change in the order listed. See `level_batch`.
    fn apply_level_batch(&mut self, update: &mut MultiLevelBookUpdate) -> [ListedOrder; 2] {
        let listed = level_batch::listed_orders(&update.updates);
        for level_update in &mut update.updates {
            match listed[level_batch::side_index(level_update.side)] {
                ListedOrder::Unordered => {
                    level_update.qty_before =
                        self.apply_book_update_untrimmed_no_seed(level_update);
                }
                _ => self.record_level_update(level_update),
            }
        }
        for side in [Side::Buy, Side::Sell] {
            let (levels, curves) = match side {
                Side::Buy => (&mut self.buy_book.levels, &mut self.buy_book.curves),
                Side::Sell => (&mut self.sell_book.levels, &mut self.sell_book.curves),
            };
            // An unordered side already set the ranges change by change.
            let order = listed[level_batch::side_index(side)];
            if order == ListedOrder::Unordered {
                continue;
            }
            let mut touched = false;
            for change in update.updates.iter().filter(|change| change.side == side) {
                touched = true;
                curves.set(change.price, change.qty_after, change.curve);
            }
            // Borrowing levels mutably drops the cached aggregate.
            if !touched {
                continue;
            }
            let changes = update
                .updates
                .iter_mut()
                .filter(|change| change.side == side);
            match order {
                ListedOrder::BookOrder => {
                    level_batch::set_in_book_order(levels.levels_mut(), side, changes);
                }
                ListedOrder::ReverseBookOrder => {
                    level_batch::set_in_book_order(levels.levels_mut(), side, changes.rev());
                }
                ListedOrder::Unordered => {}
            }
        }
        self.maybe_seed_after_level_updates();
        listed
    }

    /// Drop the levels this feed holds further than `max_book_depth_bps` from
    /// the midpoint.
    ///
    /// A book is left whole when the feed keeps every level, when it is
    /// one-sided and so has no midpoint, and when it is crossed, because then
    /// distance from the midpoint does not grow steadily down a side and the
    /// levels past the cap are no longer its tail.
    fn trim_to_depth(&mut self) {
        let Some(max_bps) = self.max_book_depth_bps else {
            return;
        };
        let (Some(bid), Some(ask)) = (self.buy_book.best(), self.sell_book.best()) else {
            return;
        };
        if bid.price > ask.price {
            return;
        }
        // Not finite covers a midpoint that is NaN, which no comparison
        // against it would reject.
        let midpoint = (bid.price + ask.price) / 2.0;
        if !midpoint.is_finite() || midpoint <= 0.0 {
            return;
        }
        self.buy_book.trim_beyond(midpoint, max_bps);
        self.sell_book.trim_beyond(midpoint, max_bps);
    }

    /// Apply `update` and drop whatever it crosses on the other side. A level
    /// venue sends absolute quantities per price and never a book that
    /// crosses, so a level left resting through the other side is one whose
    /// removal this feed missed: the venue would have matched it. A delta that
    /// empties its own level leaves nothing resting and proves nothing.
    /// Returns what was dropped, for an operator to see.
    pub fn apply_book_update_uncrossed(
        &mut self,
        update: &BookUpdate,
    ) -> Option<StaleOrderRemoval> {
        self.apply_book_update(update);
        if !self.touch_may_cross() {
            return None;
        }
        let evidence = self.resting_level_evidence(update)?;
        self.remove_stale_orders(update.timestamp, evidence)
    }

    /// Apply every level in `update`, then drop whatever the batch still
    /// leaves crossed.
    ///
    /// The batch is one venue message, and the venue's own book does not
    /// cross, so its levels are consistent with each other: a batch that
    /// raises a bid through an ask carries that ask's removal too. Judging the
    /// book only once the whole batch is applied lets the venue's own removal
    /// clear the crossing, and leaves this rule for what the batch cannot
    /// explain — a level whose removal never arrived. That also makes the
    /// result independent of the order the venue happened to list the changes.
    ///
    /// Evidence is what the book holds once the batch is applied, not what
    /// each delta says, since a later delta in the same batch may have emptied
    /// a level an earlier one filled. A side whose deltas name distinct prices
    /// has no such later delta, so each delta's own quantity is that answer
    /// and the book need not be searched for it.
    pub fn apply_multi_level_book_update_uncrossed(
        &mut self,
        update: &mut MultiLevelBookUpdate,
    ) -> Vec<StaleOrderRemoval> {
        let listed = self.apply_level_batch(update);
        self.trim_to_depth();
        // Every piece of evidence below is a level the book now holds, so a
        // bid's is at or below the best bid and an ask's at or above the best
        // ask. While those do not cross, no evidence crosses the other side or
        // the batch's own, and nothing is removed: the usual case, decided
        // without gathering any.
        if !self.touch_may_cross() {
            return Vec::new();
        }
        let evidence = update
            .updates
            .iter()
            .filter_map(|level_update| {
                match listed[level_batch::side_index(level_update.side)].distinct() {
                    true => self.distinct_level_evidence(level_update),
                    false => self.resting_level_evidence(level_update),
                }
            })
            .collect::<Vec<_>>();
        // A batch that crosses itself says both sides at once and so says
        // nothing about which one is stale. Removing on it would take the
        // levels the batch itself just rested: everything on the other side
        // from the touch up to the crossing price. What was left would no
        // longer cross, so the crossed-book hold would not catch it either,
        // and the book would look healthy with its levels nearest the touch
        // gone. Leave it crossed for that hold instead.
        if evidence_crosses_itself(&evidence) {
            return Vec::new();
        }
        evidence
            .into_iter()
            .filter_map(|evidence| self.remove_stale_orders(update.timestamp, evidence))
            .collect()
    }

    /// Whether the best bid may be above the best ask: it is, or a price at
    /// the touch is NaN and so compares as neither. A one-sided book cannot.
    fn touch_may_cross(&self) -> bool {
        match (self.buy_book.best(), self.sell_book.best()) {
            (Some(bid), Some(ask)) => !(bid.price <= ask.price),
            _ => false,
        }
    }

    /// The evidence `update`'s price carries now, if the book still has a
    /// level resting there once everything around it has been applied.
    fn resting_level_evidence(&self, update: &BookUpdate) -> Option<CrossingEvidence> {
        let resting = match update.side {
            Side::Buy => self.buy_book.quantity_at(update.price),
            Side::Sell => self.sell_book.quantity_at(update.price),
        };
        (resting > 0.0).then_some(CrossingEvidence::RestingOrder {
            side: update.side,
            price: update.price,
        })
    }

    /// `resting_level_evidence` for a delta no other delta in its batch shares
    /// a price and side with. The delta left its price resting if it set a
    /// quantity, and the depth cap kept that price if it is no worse than the
    /// worst level the side still holds: the cap keeps a prefix of the side.
    fn distinct_level_evidence(&self, update: &BookUpdate) -> Option<CrossingEvidence> {
        let worst_kept = match update.side {
            Side::Buy => self.buy_book.levels().back(),
            Side::Sell => self.sell_book.levels().back(),
        }?;
        let kept = level_order(update.side, update.price, worst_kept.price) != Ordering::Greater;
        (update.qty_after > 0.0 && kept).then_some(CrossingEvidence::RestingOrder {
            side: update.side,
            price: update.price,
        })
    }

    pub fn apply_order_book_update(&mut self, update: &OrderBookUpdate) {
        self.book_data_received = true;
        let book_update = &update.book_update;
        self.last_book_timestamp = Some(book_update.timestamp);
        if let (Some(previous_side), Some(previous_price)) =
            (update.previous_order_side, update.previous_order_price)
        {
            if previous_side != book_update.side || previous_price != book_update.price {
                match previous_side {
                    Side::Buy => {
                        self.buy_book
                            .set_order_quantity(previous_price, &update.order_id, 0.0);
                    }
                    Side::Sell => {
                        self.sell_book
                            .set_order_quantity(previous_price, &update.order_id, 0.0);
                    }
                }
            }
        }

        match book_update.side {
            Side::Buy => {
                self.buy_book.set_order_quantity_with_sequence(
                    book_update.price,
                    &update.order_id,
                    update.order_qty_after,
                    update.queue_sequence,
                );
            }
            Side::Sell => {
                self.sell_book.set_order_quantity_with_sequence(
                    book_update.price,
                    &update.order_id,
                    update.order_qty_after,
                    update.queue_sequence,
                );
            }
        }
        if let Some(attrs) = book_update.blockchain_attrs.clone() {
            self.blockchain_attrs = Some(attrs);
        }
        if self.level_updates_seed && self.level_updates_to_seed == 1 && self.has_book_data() {
            self.valid = true;
        }
    }

    /// Remove the orders `evidence` proves are no longer resting, which a
    /// venue would have matched: bids above a trade or a resting ask, asks
    /// below a trade or a resting bid. Comparisons are strict, so a locked
    /// book is left alone. Returns `None` when nothing crossed the evidence.
    ///
    /// No venue's book crosses, so anything resting through the evidence is a
    /// level this feed missed the removal of. An order-by-order book names the
    /// orders it drops; an aggregate book drops whole levels, which is what a
    /// level venue's own delta proves stale. See `apply_book_update_uncrossed`.
    pub fn remove_stale_orders(
        &mut self,
        timestamp: Timestamp,
        evidence: CrossingEvidence,
    ) -> Option<StaleOrderRemoval> {
        // Count before mutating: the levels are shared with every feed clone
        // a cycle handed out, and `make_mut` would copy them. Levels are best
        // first, so the stale ones are a prefix.
        let stale_bids = self
            .buy_book
            .levels
            .levels()
            .iter()
            .take_while(|level| evidence.crosses(Side::Buy, level.price))
            .count();
        let stale_asks = self
            .sell_book
            .levels
            .levels()
            .iter()
            .take_while(|level| evidence.crosses(Side::Sell, level.price))
            .count();
        if stale_bids == 0 && stale_asks == 0 {
            return None;
        }
        let bids = match stale_bids {
            0 => Vec::new(),
            count => self.buy_book.levels.levels_mut().drain(..count).collect(),
        };
        let asks = match stale_asks {
            0 => Vec::new(),
            count => self.sell_book.levels.levels_mut().drain(..count).collect(),
        };
        Some(StaleOrderRemoval {
            timestamp,
            instrument: self.instrument.clone(),
            evidence,
            bids,
            asks,
        })
    }

    /// Apply a trade the venue printed before the book message showing it.
    ///
    /// The trade reduces the level at its price. It also proves every level
    /// it printed through is gone: a buy at 101 lifted all the offers below
    /// 101, whatever size the print itself shows. Those levels are removed by
    /// the rule `remove_stale_orders` applies, and not reported, since on a
    /// venue whose trades lead its book a trade through the touch is the
    /// expected gap rather than a missed removal. Returns whether the book
    /// changed.
    pub fn apply_trade_impact(&mut self, update: &TradeUpdate) -> bool {
        if update.size <= 0.0 {
            return false;
        }
        let cleared_through = self
            .remove_stale_orders(
                update.timestamp,
                CrossingEvidence::Trade {
                    price: update.price,
                },
            )
            .is_some();
        let qty_before = match trade_impacted_resting_side(update.side) {
            Side::Buy => self.buy_book.quantity_at(update.price),
            Side::Sell => self.sell_book.quantity_at(update.price),
        };
        if qty_before <= 0.0 {
            return cleared_through;
        }
        let qty_after = trade_impacted_quantity_after(qty_before, update.size);
        match trade_impacted_resting_side(update.side) {
            Side::Buy => self.buy_book.set_level_quantity(update.price, qty_after),
            Side::Sell => self.sell_book.set_level_quantity(update.price, qty_after),
        };
        true
    }

    pub fn to_book_event(&self) -> BookEvent {
        BookEvent::from_shared(
            self.instrument.clone(),
            self.buy_book.aggregate_levels(),
            self.sell_book.aggregate_levels(),
        )
        .with_timestamp(self.last_book_timestamp)
    }

    pub fn has_book_data(&self) -> bool {
        !self.buy_book.levels().is_empty() || !self.sell_book.levels().is_empty()
    }

    /// Whether the feed has applied any book data, even a snapshot with no
    /// levels. See `book_data_received`.
    pub fn has_received_book_data(&self) -> bool {
        self.book_data_received
    }

    /// Whether the book is complete enough to price against.
    ///
    /// A snapshot settles it outright: it carries the whole book. Failing
    /// that, `LEVEL_UPDATES_TO_SEED` level updates do, which is how a feed
    /// from a venue that snapshots only on subscribe becomes valid at all. A
    /// level update names an absolute quantity at a price, so applying enough
    /// of them fills in the book around the touch, where they land. That is a
    /// measure of activity rather than of completeness: a quiet market takes
    /// longer to get there and arrives with less depth.
    ///
    /// That second way is off for a venue whose recorder sends whole books of
    /// its own, which since the Binance diff-depth stream includes a venue
    /// that also sends level updates. Thirty of those describe only what moved
    /// in the last tenth of a second, and a book snapshot is at most a minute
    /// away, so the feed waits for it: see
    /// `SourceExchange::feed_waits_for_a_snapshot`.
    ///
    /// An order-keyed feed is not covered, because its updates are keyed by
    /// order rather than by level and go through `apply_order_book_update`.
    /// Those venues publish an internal snapshot every minute, so they have
    /// one to wait for.
    /// Scalar-only feeds (with `seed_on_scalar` enabled and no book updates
    /// seen) seed once at least one finite scalar update has arrived; a leading
    /// `None` invalidation never seeds the feed.
    pub fn is_valid(&self) -> bool {
        self.is_valid_for(self.seed_on_scalar)
    }

    /// [`Self::is_valid`] for a reader that lets a scalar seed the feed or
    /// not, whatever the feed's own `seed_on_scalar` says. Strategies sharing
    /// a feed can differ on it: only one of them may read the feed's book.
    pub fn is_valid_for(&self, seed_on_scalar: bool) -> bool {
        self.valid
            || (seed_on_scalar
                && !self.seen_book_snapshot
                && self.level_updates == 0
                && self.seen_finite_scalar)
    }
}

fn trade_impacted_resting_side(aggressor_side: Side) -> Side {
    match aggressor_side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

fn trade_impacted_quantity_after(qty_before: f64, trade_size: f64) -> f64 {
    let qty_after = qty_before - trade_size;
    if qty_after <= TRADE_IMPACT_QTY_EPSILON {
        0.0
    } else {
        qty_after
    }
}

/// What proves a resting order is gone: a venue matches orders that cross,
/// so neither a trade nor a resting order can have a crossing order beside it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CrossingEvidence {
    /// A trade at `price`: no bid above it or ask below it was resting.
    Trade { price: f64 },
    /// An order resting on `side` at `price`, just placed or changed: nothing
    /// on the other side rests through it.
    RestingOrder { side: Side, price: f64 },
}

impl CrossingEvidence {
    /// The evidence an order update carries, if it leaves the order resting.
    /// A cancel or a full fill proves nothing.
    pub fn of_order_update(update: &OrderBookUpdate) -> Option<Self> {
        (update.order_qty_after > 0.0).then_some(Self::RestingOrder {
            side: update.book_update.side,
            price: update.book_update.price,
        })
    }

    /// Whether an order resting on `side` at `price` is proved stale: a bid
    /// above a trade or a resting ask, an ask below a trade or a resting bid.
    /// Strict, so an order at the evidence's own price stays. This is the one
    /// rule every feed, every order-by-order recorder, and the exchange
    /// simulator apply; see `crossed_prices`.
    pub fn crosses(&self, side: Side, price: f64) -> bool {
        self.crossed_prices(side)
            .is_some_and(|prices| prices.contains(&price))
    }

    /// The prices on `side` this evidence proves stale, or `None` when it
    /// proves nothing on that side. A book kept in price order can look up
    /// just this range instead of checking every order with `crosses`.
    pub fn crossed_prices(&self, side: Side) -> Option<(Bound<f64>, Bound<f64>)> {
        match (*self, side) {
            (Self::Trade { price }, Side::Buy)
            | (
                Self::RestingOrder {
                    side: Side::Sell,
                    price,
                },
                Side::Buy,
            ) => Some((Bound::Excluded(price), Bound::Unbounded)),
            (Self::Trade { price }, Side::Sell)
            | (
                Self::RestingOrder {
                    side: Side::Buy,
                    price,
                },
                Side::Sell,
            ) => Some((Bound::Unbounded, Bound::Excluded(price))),
            (Self::RestingOrder { .. }, _) => None,
        }
    }
}

impl fmt::Display for CrossingEvidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Trade { price } => write!(f, "a trade at {price}"),
            Self::RestingOrder {
                side: Side::Buy,
                price,
            } => write!(f, "a bid resting at {price}"),
            Self::RestingOrder {
                side: Side::Sell,
                price,
            } => write!(f, "an ask resting at {price}"),
        }
    }
}

/// Whether a batch's own resting levels cross each other, which no venue
/// sends and which leaves no side to trust. Strict, so a locked batch is fine.
pub fn evidence_crosses_itself(evidence: &[CrossingEvidence]) -> bool {
    let price_on = |want: Side| {
        evidence.iter().filter_map(move |evidence| match *evidence {
            CrossingEvidence::RestingOrder { side, price } if side == want => Some(price),
            _ => None,
        })
    };
    let Some(best_bid) = price_on(Side::Buy).reduce(f64::max) else {
        return false;
    };
    let Some(best_ask) = price_on(Side::Sell).reduce(f64::min) else {
        return false;
    };
    best_bid > best_ask
}

/// Orders a feed removed because `evidence` crossed them, or whole levels
/// where the venue sends levels rather than orders. See
/// `Feed::remove_stale_orders`.
#[derive(Clone, Debug, PartialEq)]
pub struct StaleOrderRemoval {
    pub timestamp: Timestamp,
    pub instrument: InstrumentId,
    pub evidence: CrossingEvidence,
    /// The bid levels removed, best first, with every order each held.
    pub bids: Vec<FeedBookLevel>,
    /// The ask levels removed, best first.
    pub asks: Vec<FeedBookLevel>,
}

impl StaleOrderRemoval {
    /// One line for an operator: what was removed and why.
    pub fn message(&self) -> String {
        let mut removed = Vec::new();
        for (name, levels) in [("bid", &self.bids), ("ask", &self.asks)] {
            if levels.is_empty() {
                continue;
            }
            // An aggregate level holds one unnamed order standing for the
            // whole level, so counting orders there would say "order" for
            // what is really a level.
            let identified = levels
                .iter()
                .flat_map(|level| level.orders())
                .filter(|order| order.order_id.is_some())
                .count();
            let (count, noun) = match identified {
                0 => (levels.len(), format!("{name} level")),
                identified => (identified, name.to_owned()),
            };
            let quantity: f64 = levels.iter().map(FeedBookLevel::quantity).sum();
            let prices = levels
                .iter()
                .map(|level| level.price.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            removed.push(format!(
                "{count} stale {noun}{} ({quantity} at {prices})",
                if count == 1 { "" } else { "s" }
            ));
        }
        format!(
            "feed {} removed {} crossed by {}",
            self.instrument,
            removed.join(" and "),
            self.evidence
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeUpdate {
    pub timestamp: Timestamp,
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

impl TradeUpdate {
    pub fn new(timestamp: Timestamp, side: Side, price: f64, size: f64) -> Self {
        Self {
            timestamp,
            side,
            price,
            size,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookUpdate {
    pub timestamp: Timestamp,
    pub side: Side,
    pub price: f64,
    pub qty_before: f64,
    pub qty_after: f64,
    /// Rank of `price` among same-side levels at the time of the update
    /// (0 = best). Populated for parsers that publish per-level deltas; `None`
    /// when the source does not identify a specific rank (e.g. the synthetic
    /// update paired with a full snapshot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blockchain_attrs: Option<BlockchainAttrs>,
    /// The curve range the level covers after the update, for a level drawn
    /// from an AMM pool; see [`CurveRange`]. Absent for every other venue,
    /// and in envelopes from before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curve: Option<CurveRange>,
}

impl BookUpdate {
    pub fn new(
        timestamp: Timestamp,
        side: Side,
        price: f64,
        qty_before: f64,
        qty_after: f64,
    ) -> Self {
        Self {
            timestamp,
            side,
            price,
            qty_before,
            qty_after,
            level: None,
            blockchain_attrs: None,
            curve: None,
        }
    }

    pub fn with_curve(mut self, curve: Option<CurveRange>) -> Self {
        self.curve = curve;
        self
    }

    pub fn with_level(mut self, level: usize) -> Self {
        self.level = Some(level);
        self
    }

    pub fn with_blockchain_attrs(mut self, attrs: BlockchainAttrs) -> Self {
        self.blockchain_attrs = Some(attrs);
        self
    }
}

/// A Pendle swap redraws both instruments but prints on only one of them.
/// Price proximity alone cannot distinguish a small swap from a clock tick.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum PendleRedraw {
    Swap,
    Reprice,
    /// Proportional Mint or Burn. Curve quantities scale with PT reserves.
    Liquidity {
        scale: f64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MultiLevelBookUpdate {
    pub timestamp: Timestamp,
    pub updates: Vec<BookUpdate>,
    /// Absent on other venues, unclassified changes and older envelopes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pendle_redraw: Option<PendleRedraw>,
    /// PT the pool paid out in a `Swap`, negative when it took PT in. Absent
    /// in envelopes from before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pendle_pt_out: Option<f64>,
}

impl MultiLevelBookUpdate {
    pub fn new(timestamp: Timestamp, updates: Vec<BookUpdate>) -> Self {
        assert!(
            updates.iter().all(|update| update.timestamp == timestamp),
            "multi-level book updates must share a timestamp"
        );
        Self {
            timestamp,
            updates,
            pendle_redraw: None,
            pendle_pt_out: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OrderBookUpdate {
    pub book_update: BookUpdate,
    pub order_id: OrderId,
    pub order_qty_after: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_order_side: Option<Side>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_order_price: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_sequence: Option<u64>,
}

impl OrderBookUpdate {
    pub fn new(
        book_update: BookUpdate,
        order_id: impl Into<OrderId>,
        order_qty_after: f64,
    ) -> Self {
        Self {
            book_update,
            order_id: order_id.into(),
            order_qty_after: order_qty_after.max(0.0),
            previous_order_side: None,
            previous_order_price: None,
            queue_sequence: None,
        }
    }

    pub fn with_previous_order_location(mut self, side: Side, price: f64) -> Self {
        self.previous_order_side = Some(side);
        self.previous_order_price = Some(price);
        self
    }

    pub fn with_blockchain_attrs(mut self, attrs: BlockchainAttrs) -> Self {
        self.book_update = self.book_update.with_blockchain_attrs(attrs);
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockchainAttrs {
    /// EVM block number containing the source market-data log.
    pub block_number: u64,
    /// Transaction position within the block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_index: Option<u64>,
    /// Log position within the block, across all transactions. This does not
    /// reset for each transaction.
    pub log_index: u64,
    /// Transaction hash containing the source market-data log, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_hash: Option<String>,
}

impl BlockchainAttrs {
    pub fn new(block_number: u64, transaction_index: u64, log_index: u64) -> Self {
        Self::new_optional(block_number, Some(transaction_index), log_index)
    }

    pub fn new_optional(block_number: u64, transaction_index: Option<u64>, log_index: u64) -> Self {
        Self {
            block_number,
            transaction_index,
            log_index,
            transaction_hash: None,
        }
    }

    pub fn with_transaction_hash(mut self, transaction_hash: impl Into<String>) -> Self {
        self.transaction_hash = Some(transaction_hash.into());
        self
    }
}

/// A book update as signals see it: the engine's feed as the update leaves
/// it, borrowed for the callback, and what changed.
#[derive(Clone, Debug)]
pub struct FeedBookUpdate<'a> {
    pub feed: &'a Feed,
    /// Source book update when the exchange emitted one. Synthetic callbacks
    /// use `None` because only the feed state changed locally.
    pub update: Option<BookUpdate>,
    pub is_synthetic: bool,
    /// The source price alone cannot describe a move, uncrossing, or batch.
    pub changed_other_levels: bool,
    /// For an order that changed price or side, the old and new levels with
    /// the feed's own quantities before and after the move.
    pub order_move: Option<[BookUpdate; 2]>,
    /// The engine will dispatch the linked execution immediately after this update.
    pub is_trade_order: bool,
    pub timestamp: Timestamp,
}

impl<'a> FeedBookUpdate<'a> {
    pub fn new(feed: &'a Feed, update: BookUpdate) -> Self {
        let timestamp = update.timestamp;
        Self {
            feed,
            update: Some(update),
            is_trade_order: false,
            changed_other_levels: false,
            order_move: None,
            is_synthetic: false,
            timestamp,
        }
    }

    pub fn synthetic(feed: &'a Feed, timestamp: Timestamp) -> Self {
        Self {
            feed,
            update: None,
            is_trade_order: false,
            changed_other_levels: true,
            order_move: None,
            is_synthetic: true,
            timestamp,
        }
    }
}

/// A multi-level book update or snapshot as signals see it, with the feed
/// borrowed as for [`FeedBookUpdate`].
#[derive(Clone, Debug)]
pub struct FeedMultiLevelBookUpdate<'a> {
    pub feed: &'a Feed,
    pub updates: Vec<BookUpdate>,
    pub is_snapshot: bool,
    pub timestamp: Timestamp,
}

impl<'a> FeedMultiLevelBookUpdate<'a> {
    pub fn new(feed: &'a Feed, update: MultiLevelBookUpdate) -> Self {
        Self {
            feed,
            updates: update.updates,
            is_snapshot: false,
            timestamp: update.timestamp,
        }
    }

    pub fn snapshot(feed: &'a Feed, timestamp: Timestamp) -> Self {
        Self {
            feed,
            updates: Vec::new(),
            is_snapshot: true,
            timestamp,
        }
    }

    pub fn as_book_update(&self) -> FeedBookUpdate<'a> {
        FeedBookUpdate {
            feed: self.feed,
            update: self.updates.last().cloned(),
            changed_other_levels: true,
            order_move: None,
            is_trade_order: false,
            is_synthetic: false,
            timestamp: self.timestamp,
        }
    }
}

/// A trade as signals see it, with the feed borrowed as for
/// [`FeedBookUpdate`].
#[derive(Clone, Debug)]
pub struct FeedTradeUpdate<'a> {
    pub feed: &'a Feed,
    pub update: TradeUpdate,
    /// Quantity the feed already removed at the trade's price, on a venue
    /// whose trades lead its book. Zero when the trade left that level alone.
    pub book_reduction: f64,
    /// False for an off-book trade, such as one that filled a Retail Price
    /// Improvement order. No visible level shrinks because of it, so a signal
    /// must not match it to a book reduction.
    pub book_trade: bool,
}

impl<'a> FeedTradeUpdate<'a> {
    pub fn new(feed: &'a Feed, update: TradeUpdate) -> Self {
        Self {
            feed,
            update,
            book_reduction: 0.0,
            book_trade: true,
        }
    }
}

/// How many of a side's leading levels to keep: those within `max_bps` of the
/// midpoint, and never fewer than `MIN_RETAINED_LEVELS`.
///
/// A side runs from the touch outwards, so distance from the midpoint only
/// grows along it and the levels to drop are its tail.
fn retained_level_count(levels: &VecDeque<FeedBookLevel>, midpoint: f64, max_bps: f64) -> usize {
    if levels.len() <= MIN_RETAINED_LEVELS {
        return levels.len();
    }
    levels
        .partition_point(|level| ((level.price - midpoint).abs() / midpoint) * 10_000.0 <= max_bps)
        .max(MIN_RETAINED_LEVELS)
}

/// Book order for one side: bids from the highest price down, asks from the
/// lowest price up.
fn level_order(side: Side, left: f64, right: f64) -> Ordering {
    let order = match side {
        Side::Buy => right.partial_cmp(&left),
        Side::Sell => left.partial_cmp(&right),
    };
    order.unwrap_or(Ordering::Equal)
}

/// Where `price` sits on a side: `Ok` is the level resting there, `Err` the
/// index it would be inserted at. Each side holds one level per price in book
/// order, so this is a binary search rather than a scan of the whole book.
fn level_search(levels: &VecDeque<FeedBookLevel>, side: Side, price: f64) -> Result<usize, usize> {
    levels.binary_search_by(|level| level_order(side, level.price, price))
}

/// `levels` in book order for `side`, one level per price.
fn sorted_levels(mut levels: Vec<FeedBookLevel>, side: Side) -> Vec<FeedBookLevel> {
    levels.sort_by(|left, right| level_order(side, left.price, right.price));
    merge_duplicate_prices(&mut levels);
    levels
}

/// Levels reach a book one per price. Merging any repeat keeps that true,
/// which is what lets every later change binary search its side.
fn merge_duplicate_prices(levels: &mut Vec<FeedBookLevel>) {
    levels.dedup_by(|later, earlier| {
        if earlier.price != later.price {
            return false;
        }
        let mut later_orders = later.listed_orders();
        earlier.edit_orders(|orders| orders.append(&mut later_orders));
        earlier.order_count = earlier
            .order_count
            .zip(later.order_count)
            .map(|(a, b)| a + b);
        true
    });
}

fn quantity_at(levels: &VecDeque<FeedBookLevel>, side: Side, price: f64) -> f64 {
    match level_search(levels, side, price) {
        Ok(index) => levels[index].quantity(),
        Err(_) => 0.0,
    }
}

/// Set the aggregate quantity at `price`, returning what rested there before.
///
/// A side is a `VecDeque` so that adding or removing a level moves only the
/// levels between it and the nearer end of the side. Level venues change most
/// levels near the touch, which a `Vec` held best first would answer by moving
/// nearly the whole side, and a deep book such as Binance's holds thousands.
fn set_level_quantity(
    levels: &mut VecDeque<FeedBookLevel>,
    side: Side,
    price: f64,
    quantity: f64,
) -> f64 {
    let found = level_search(levels, side, price);
    set_found_level_quantity(levels, found, price, quantity)
}

/// `set_level_quantity` once `price` has been searched for: `found` is
/// `level_search`'s answer.
fn set_found_level_quantity(
    levels: &mut VecDeque<FeedBookLevel>,
    found: Result<usize, usize>,
    price: f64,
    quantity: f64,
) -> f64 {
    match found {
        // A price keeps its slot when only its quantity changes, so no change
        // has to re-sort the side.
        Ok(index) if quantity <= 0.0 => levels.remove(index).map_or(0.0, |level| level.quantity()),
        Ok(index) => {
            let before = levels[index].quantity();
            levels[index].set_aggregate_quantity(quantity);
            before
        }
        Err(_) if quantity <= 0.0 => 0.0,
        Err(index) => {
            levels.insert(index, FeedBookLevel::aggregate(price, quantity));
            0.0
        }
    }
}

/// `set_order_quantity_with_sequence` once `price` has been searched for:
/// `found` is `level_search`'s answer and `quantity` is already clamped to
/// `>= 0.0`.
///
/// Only re-sorts the level's orders when an order is inserted or its
/// `queue_sequence` changes; cancels and same-sequence quantity edits preserve
/// the existing slice order (and skip unnecessary `BookOrders` CoW cloning on
/// no-op cancels).
fn set_found_order_quantity(
    levels: &mut VecDeque<FeedBookLevel>,
    found: Result<usize, usize>,
    price: f64,
    order_id: &OrderId,
    quantity: f64,
    queue_sequence: Option<u64>,
) -> (f64, f64) {
    let level_index = match found {
        Ok(index) => index,
        Err(index) => {
            if quantity > 0.0 {
                let mut order = BookOrder::new(order_id.clone(), quantity);
                order.queue_sequence = queue_sequence;
                levels.insert(index, FeedBookLevel::new(price, vec![order]));
                return (0.0, quantity);
            }
            return (0.0, 0.0);
        }
    };

    let (before, after, remove_level) = {
        let level = &mut levels[level_index];
        let before = level.quantity();
        level.order_count = None;
        let remove_level = level.edit_orders(|orders| {
            orders.retain(|order| order.order_id.is_some());
            let mut needs_sort = false;
            if quantity <= 0.0 {
                orders.retain(|order| order.order_id.as_ref() != Some(order_id));
            } else if let Some(order) = orders
                .iter_mut()
                .find(|order| order.order_id.as_ref() == Some(order_id))
            {
                order.quantity = quantity;
                if let Some(sequence) = queue_sequence
                    && order.queue_sequence != Some(sequence)
                {
                    order.queue_sequence = Some(sequence);
                    needs_sort = true;
                }
            } else {
                let mut order = BookOrder::new(order_id.clone(), quantity);
                order.queue_sequence = queue_sequence;
                orders.push(order);
                needs_sort = true;
            }
            if needs_sort && orders.len() > 1 {
                sort_orders(orders);
            }
            orders.is_empty()
        });
        (before, level.quantity(), remove_level)
    };
    if remove_level {
        levels.remove(level_index);
        (before, 0.0)
    } else {
        (before, after)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An empty snapshot, a level update and an order update each count as
    /// book data, and a book emptied after any of them stays known.
    #[test]
    fn a_feed_has_received_book_data_once_any_book_arrives() {
        let unknown = Feed::new("KURU2.MONUSDC");
        assert!(!unknown.has_received_book_data());

        let empty = Feed::from_levels("KURU2.MONUSDC", Vec::new(), Vec::new());
        assert!(
            empty.has_received_book_data(),
            "an empty snapshot is book data"
        );
        assert!(!empty.has_book_data());
        assert!(!empty.is_valid());

        let mut level = Feed::new("KURU2.MONUSDC");
        level.apply_book_update(&BookUpdate::new(1, Side::Buy, 100.0, 0.0, 1.0));
        assert!(level.has_received_book_data());

        let mut batch = Feed::new("KURU2.MONUSDC");
        batch.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(
            1,
            vec![BookUpdate::new(1, Side::Sell, 101.0, 0.0, 1.0)],
        ));
        assert!(batch.has_received_book_data());

        let mut order = Feed::new("KURU2.MONUSDC");
        order.apply_order_book_update(&OrderBookUpdate::new(
            BookUpdate::new(1, Side::Buy, 100.0, 0.0, 2.0),
            "1",
            2.0,
        ));
        assert!(order.has_received_book_data());

        let mut emptied = Feed::new("KURU2.MONUSDC");
        emptied.apply_book_update(&BookUpdate::new(1, Side::Buy, 100.0, 0.0, 1.0));
        emptied.apply_book_update(&BookUpdate::new(2, Side::Buy, 100.0, 1.0, 0.0));
        assert!(!emptied.has_book_data());
        assert!(
            emptied.has_received_book_data(),
            "an emptied book stays known"
        );
    }

    /// A book arriving whole, which is what a snapshot carries, is brought
    /// down to the cap at once rather than waiting for its next change. The
    /// snapshot path rebuilds a feed, so it has to carry the setting over.
    #[test]
    fn an_aggregate_level_reads_formats_and_serializes_as_one_unnamed_order() {
        let compact = FeedBookLevel::aggregate(100.0, 2.5);
        // Built the way every level was before: one unnamed order.
        let listed = FeedBookLevel::new(100.0, vec![BookOrder::aggregate(2.5)]);
        assert_eq!(compact, listed);
        assert_eq!(compact.quantity(), 2.5);
        assert!(compact.orders().is_empty());
        let wire = serde_json::to_string(&compact).unwrap();
        assert_eq!(wire, r#"{"price":100.0,"orders":[{"quantity":2.5}]}"#);
        assert_eq!(
            serde_json::from_str::<FeedBookLevel>(&wire).unwrap(),
            compact
        );
        assert_eq!(
            format!("{compact:?}"),
            "FeedBookLevel { price: 100.0, orders: [BookOrder { order_id: None, quantity: 2.5, \
             queue_sequence: None }], order_count: None }"
        );
        let counted = compact.clone().with_order_count(Some(3));
        assert_eq!(
            serde_json::to_string(&counted).unwrap(),
            r#"{"price":100.0,"orders":[{"quantity":2.5}],"order_count":3}"#
        );
    }

    #[test]
    fn named_orders_keep_their_list_and_their_sum() {
        let level = FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("a", 1.0), BookOrder::new("b", 2.0)],
        );
        assert_eq!(level.quantity(), 3.0);
        assert_eq!(level.orders().len(), 2);
        let mut scaled = level.clone();
        scaled.scale_quantities(10.0);
        assert_eq!(scaled.quantity(), 30.0);
        assert_eq!(scaled.orders()[1].quantity, 20.0);
        let mut aggregate = FeedBookLevel::aggregate(100.0, 2.0);
        aggregate.scale_quantities(10.0);
        assert_eq!(aggregate, FeedBookLevel::aggregate(100.0, 20.0));
    }

    #[test]
    fn two_aggregate_levels_at_one_price_merge_into_two_unnamed_orders() {
        let book = BuyBook::new(vec![
            FeedBookLevel::aggregate(100.0, 1.0),
            FeedBookLevel::aggregate(100.0, 2.0),
        ]);
        let level = &book.levels()[0];
        assert_eq!(level.quantity(), 3.0);
        assert_eq!(
            *level,
            FeedBookLevel::new(
                100.0,
                vec![BookOrder::aggregate(1.0), BookOrder::aggregate(2.0)]
            )
        );
    }

    #[test]
    fn setting_a_cap_trims_a_book_already_held() {
        let bids: Vec<FeedBookLevel> = (0..60)
            .map(|i| FeedBookLevel::aggregate(100.0 - (i as f64 * 0.05), 1.0))
            .collect();
        let feed = Feed::from_levels(
            "COINBASE.ETHUSD",
            bids,
            vec![FeedBookLevel::aggregate(100.5, 1.0)],
        );
        assert_eq!(feed.buy_book().levels().len(), 60);

        let feed = feed.with_max_book_depth_bps(Some(200.0));

        assert!(
            feed.buy_book().levels().len() < 60,
            "a cap must reach a book already held: {}",
            feed.buy_book().levels().len()
        );
    }

    /// Levels far from the midpoint are dropped, those within the cap kept.
    #[test]
    fn a_level_feed_drops_levels_past_its_depth_cap() {
        let mut feed = Feed::new("COINBASE.ETHUSD").with_max_book_depth_bps(Some(200.0));
        // 60 bids in 0.05 steps below 100.00, against a 100.50 ask: about 36
        // fall within 200 bps of the 100.25 midpoint, comfortably above the
        // floor, so the cap and not the floor does the cutting.
        for i in 0..60 {
            feed.update_level_quantity(1, Side::Buy, 100.0 - (i as f64 * 0.05), 1.0);
        }
        feed.update_level_quantity(1, Side::Sell, 100.5, 1.0);

        let bids = feed.buy_book().levels();
        assert!(
            bids.len() < 60,
            "far levels should be dropped: {}",
            bids.len()
        );
        assert!(
            bids.len() > MIN_RETAINED_LEVELS,
            "the cap, not the floor, should be cutting: {}",
            bids.len()
        );
        let midpoint = (bids[0].price + 100.5) / 2.0;
        for level in bids {
            let bps = ((level.price - midpoint).abs() / midpoint) * 10_000.0;
            assert!(bps <= 200.0, "kept a level {bps} bps out");
        }
    }

    /// A side at or under the floor is kept whole however wide it is.
    #[test]
    fn a_thin_side_is_never_cut() {
        let mut feed = Feed::new("COINBASE.ETHUSD").with_max_book_depth_bps(Some(200.0));
        // Ten bids spread far past the cap, and an ask to give a midpoint.
        for i in 0..10 {
            feed.update_level_quantity(1, Side::Buy, 100.0 - (i as f64 * 10.0), 1.0);
        }
        feed.update_level_quantity(1, Side::Sell, 101.0, 1.0);

        assert_eq!(feed.buy_book().levels().len(), 10);
    }

    /// With no ask there is no midpoint, so nothing is measured or dropped.
    #[test]
    fn a_one_sided_book_is_never_cut() {
        let mut feed = Feed::new("COINBASE.ETHUSD").with_max_book_depth_bps(Some(200.0));
        for i in 0..40 {
            feed.update_level_quantity(1, Side::Buy, 100.0 - (i as f64 * 10.0), 1.0);
        }

        assert_eq!(feed.buy_book().levels().len(), 40);
    }

    /// A crossed book is left whole: distance from the midpoint no longer
    /// grows steadily down a side, so its far levels are not its tail.
    #[test]
    fn a_crossed_book_is_never_cut() {
        let mut feed = Feed::new("COINBASE.ETHUSD").with_max_book_depth_bps(Some(200.0));
        for i in 0..40 {
            feed.update_level_quantity(1, Side::Buy, 100.0 - (i as f64 * 10.0), 1.0);
        }
        for i in 0..40 {
            feed.update_level_quantity(1, Side::Sell, 90.0 + (i as f64 * 10.0), 1.0);
        }
        assert!(feed.is_crossed());

        assert_eq!(feed.buy_book().levels().len(), 40);
        assert_eq!(feed.sell_book().levels().len(), 40);
    }

    /// `max_book_depth_bps: 0` in a strategy reaches the feed as no cap.
    #[test]
    fn a_feed_with_no_cap_keeps_every_level() {
        let mut feed = Feed::new("COINBASE.ETHUSD").with_max_book_depth_bps(None);
        for i in 0..40 {
            feed.update_level_quantity(1, Side::Buy, 100.0 - (i as f64 * 10.0), 1.0);
        }
        feed.update_level_quantity(1, Side::Sell, 101.0, 1.0);

        assert_eq!(feed.buy_book().levels().len(), 40);
    }

    /// An order feed keeps every level: its levels carry the venue order ids
    /// the simulator queues against.
    #[test]
    fn an_order_feed_keeps_every_level() {
        let mut feed = Feed::new("KURU1.MONUSDC").with_max_book_depth_bps(Some(200.0));
        for i in 0..40 {
            feed.update_order_quantity(
                1,
                Side::Buy,
                100.0 - (i as f64 * 10.0),
                format!("b{i}"),
                1.0,
            );
        }
        feed.update_order_quantity(1, Side::Sell, 101.0, "a0", 1.0);

        assert_eq!(feed.buy_book().levels().len(), 40);
    }

    /// The touch stays put when the tail is cut.
    #[test]
    fn trimming_leaves_the_touch_alone() {
        let mut feed = Feed::new("COINBASE.ETHUSD").with_max_book_depth_bps(Some(200.0));
        for i in 0..40 {
            feed.update_level_quantity(1, Side::Buy, 100.0 - (i as f64 * 0.5), 1.0);
        }
        feed.update_level_quantity(1, Side::Sell, 100.5, 2.0);

        assert_eq!(feed.best_bid(), Some(AggregateBookLevel::new(100.0, 1.0)));
        assert_eq!(feed.best_ask(), Some(AggregateBookLevel::new(100.5, 2.0)));
    }

    /// A side read twice with nothing changed in between hands back the same
    /// allocation, which is what makes building a `BookEvent` cheap.
    #[test]
    fn an_unchanged_side_shares_its_aggregate() {
        let feed = Feed::from_levels(
            "KURU1.MONUSDC",
            vec![FeedBookLevel::aggregate(100.0, 5.0)],
            vec![FeedBookLevel::aggregate(101.0, 2.0)],
        );

        let first = feed.to_book_event();
        let second = feed.to_book_event();

        assert!(Arc::ptr_eq(&first.bids, &second.bids));
        assert!(Arc::ptr_eq(&first.asks, &second.asks));
    }

    /// A level update must be visible to the next read: the aggregate a
    /// `BookEvent` carries cannot outlive the levels it came from.
    #[test]
    fn a_level_update_is_visible_to_the_next_read() {
        let mut feed = Feed::new("KURU1.MONUSDC");
        feed.update_level_quantity(1, Side::Buy, 100.0, 5.0);
        let before = feed.to_book_event();
        assert_eq!(before.best_bid(), Some(AggregateBookLevel::new(100.0, 5.0)));

        feed.update_level_quantity(2, Side::Buy, 100.0, 9.0);
        let after = feed.to_book_event();

        assert_eq!(after.best_bid(), Some(AggregateBookLevel::new(100.0, 9.0)));
        // The earlier event keeps the book it was handed, unchanged.
        assert_eq!(before.best_bid(), Some(AggregateBookLevel::new(100.0, 5.0)));
    }

    /// A better price arriving must reorder what the next read calls best.
    #[test]
    fn a_new_best_level_is_visible_to_the_next_read() {
        let mut feed = Feed::new("KURU1.MONUSDC");
        feed.update_level_quantity(1, Side::Buy, 100.0, 5.0);
        assert_eq!(
            feed.to_book_event().best_bid(),
            Some(AggregateBookLevel::new(100.0, 5.0))
        );

        feed.update_level_quantity(2, Side::Buy, 101.0, 1.0);

        assert_eq!(
            feed.to_book_event().best_bid(),
            Some(AggregateBookLevel::new(101.0, 1.0))
        );
    }

    /// A level emptied to nothing must leave the next read as well.
    #[test]
    fn a_removed_level_is_gone_from_the_next_read() {
        let mut feed = Feed::new("KURU1.MONUSDC");
        feed.update_level_quantity(1, Side::Buy, 100.0, 5.0);
        feed.update_level_quantity(2, Side::Buy, 99.0, 3.0);
        assert_eq!(feed.to_book_event().bids.len(), 2);

        feed.update_level_quantity(3, Side::Buy, 100.0, 0.0);
        let after = feed.to_book_event();

        assert_eq!(after.bids.len(), 1);
        assert_eq!(after.best_bid(), Some(AggregateBookLevel::new(99.0, 3.0)));
    }

    /// An order-level change moves the level's aggregate quantity, so it has
    /// to reach the next read too.
    #[test]
    fn an_order_update_is_visible_to_the_next_read() {
        let mut feed = Feed::new("KURU1.MONUSDC");
        feed.update_order_quantity(1, Side::Buy, 100.0, "a", 4.0);
        assert_eq!(
            feed.to_book_event().best_bid(),
            Some(AggregateBookLevel::new(100.0, 4.0))
        );

        feed.update_order_quantity(2, Side::Buy, 100.0, "b", 6.0);

        assert_eq!(
            feed.to_book_event().best_bid(),
            Some(AggregateBookLevel::new(100.0, 10.0))
        );
    }

    #[test]
    fn book_event_carries_last_applied_book_timestamp_and_ignores_trades() {
        let mut feed = Feed::new("KURU2.WETHUSDC");
        assert_eq!(feed.to_book_event().timestamp, None);

        feed.apply_book_update(&BookUpdate::new(100, Side::Buy, 100.0, 0.0, 5.0));
        assert_eq!(feed.to_book_event().timestamp, Some(100));

        // A delayed book update records the timestamp of the update actually applied.
        feed.apply_book_update(&BookUpdate::new(80, Side::Sell, 101.0, 0.0, 3.0));
        assert_eq!(feed.to_book_event().timestamp, Some(80));

        // An order-level book update updates it.
        feed.apply_order_book_update(&OrderBookUpdate::new(
            BookUpdate::new(250, Side::Buy, 100.0, 5.0, 6.0),
            "o1",
            1.0,
        ));
        assert_eq!(feed.to_book_event().timestamp, Some(250));

        // A trade impacting the book must not mask a stalled book feed.
        let trade = TradeUpdate::new(999, Side::Sell, 100.0, 1.0);
        assert!(feed.apply_trade_impact(&trade));
        assert_eq!(feed.to_book_event().timestamp, Some(250));
    }

    #[test]
    fn books_sort_levels_best_to_worst() {
        let feed = Feed::from_levels(
            "KURU1.MONUSDC",
            vec![
                FeedBookLevel::aggregate(99.0, 5.0),
                FeedBookLevel::aggregate(101.0, 2.0),
                FeedBookLevel::aggregate(100.0, 3.0),
            ],
            vec![
                FeedBookLevel::aggregate(103.0, 5.0),
                FeedBookLevel::aggregate(101.0, 2.0),
                FeedBookLevel::aggregate(102.0, 3.0),
            ],
        );

        assert_eq!(feed.buy_book().levels()[0].price, 101.0);
        assert_eq!(feed.sell_book().levels()[0].price, 101.0);
    }

    #[test]
    fn feed_updates_book_and_reports_before_after_quantities() {
        let mut feed = Feed::new("KURU1.MONUSDC");

        assert_eq!(
            feed.update_level_quantity(1, Side::Buy, 100.0, 5.0),
            BookUpdate::new(1, Side::Buy, 100.0, 0.0, 5.0)
        );
        assert_eq!(
            feed.update_level_quantity(2, Side::Buy, 100.0, 7.0),
            BookUpdate::new(2, Side::Buy, 100.0, 5.0, 7.0)
        );
        assert_eq!(feed.buy_book().quantity_at(100.0), 7.0);
    }

    /// What a snapshot carrying order ids buys: the depth it seeds stays on the
    /// book while the orders behind it are cancelled one at a time. Seeded as
    /// one anonymous quantity, the first order-keyed update at the price
    /// discards all of it.
    #[test]
    fn seeded_order_level_survives_a_cancel_of_one_of_its_orders() {
        let mut named = BuyBook::new(vec![FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("a", 6.0), BookOrder::new("b", 4.0)],
        )]);
        assert_eq!(named.quantity_at(100.0), 10.0);

        named.set_order_quantity(100.0, &OrderId::from("b"), 0.0);
        assert_eq!(named.quantity_at(100.0), 6.0);
        named.set_order_quantity(100.0, &OrderId::from("c"), 2.0);
        assert_eq!(named.quantity_at(100.0), 8.0);

        let mut anonymous = BuyBook::new(vec![FeedBookLevel::aggregate(100.0, 10.0)]);
        anonymous.set_order_quantity(100.0, &OrderId::from("b"), 0.0);
        assert_eq!(anonymous.quantity_at(100.0), 0.0);
    }

    /// A venue's order count describes the level it sent. A partial fill
    /// does not say how many orders it took, so the count goes with it.
    #[test]
    fn changing_a_levels_quantity_drops_its_order_count() {
        let counted = |price, quantity, count| {
            FeedBookLevel::aggregate(price, quantity).with_order_count(Some(count))
        };
        let mut feed = Feed::from_levels(
            "HELLOTRADE.BTCUSDCP",
            vec![counted(100.0, 5.0, 3)],
            vec![counted(101.0, 2.0, 1), counted(102.0, 4.0, 2)],
        );

        feed.apply_trade_impact(&TradeUpdate::new(2, Side::Buy, 101.0, 1.0));

        assert_eq!(feed.sell_book().levels()[0].order_count, None);
        assert_eq!(feed.sell_book().levels()[1].order_count, Some(2));
        assert_eq!(feed.buy_book().levels()[0].order_count, Some(3));
    }

    /// A level update sets the level's whole quantity, so a level that held
    /// named orders becomes one aggregate order, as a new level would be.
    #[test]
    fn a_level_update_replaces_a_levels_named_orders() {
        let mut feed = Feed::from_levels(
            "BINANCE.MONUSDTP",
            vec![FeedBookLevel::new(
                100.0,
                vec![BookOrder::new("a", 1.0), BookOrder::new("b", 2.0)],
            )],
            Vec::new(),
        );

        feed.apply_book_update(&BookUpdate::new(2, Side::Buy, 100.0, 3.0, 4.0));

        assert_eq!(
            feed.buy_book().levels()[0],
            FeedBookLevel::aggregate(100.0, 4.0)
        );
    }

    #[test]
    fn cloned_feeds_keep_independent_book_snapshots() {
        let mut feed = Feed::from_levels(
            "BINANCE.MONUSDTP",
            vec![FeedBookLevel::aggregate(100.0, 2.0)],
            vec![FeedBookLevel::aggregate(101.0, 3.0)],
        );
        let snapshot = feed.clone();

        feed.apply_book_update(&BookUpdate::new(2, Side::Buy, 100.0, 2.0, 5.0));
        feed.apply_book_update(&BookUpdate::new(3, Side::Sell, 101.0, 3.0, 0.0));

        assert_eq!(snapshot.buy_book().quantity_at(100.0), 2.0);
        assert_eq!(snapshot.sell_book().quantity_at(101.0), 3.0);
        assert_eq!(feed.buy_book().quantity_at(100.0), 5.0);
        assert!(feed.sell_book().levels().is_empty());
    }

    #[test]
    fn feed_updates_order_quantities_without_collapsing_level_orders() {
        let mut feed = Feed::new("KURU1.MONUSDC");

        let first = feed.update_order_quantity(1, Side::Buy, 100.0, "1", 2.0);
        assert_eq!(
            first,
            OrderBookUpdate::new(BookUpdate::new(1, Side::Buy, 100.0, 0.0, 2.0), "1", 2.0)
        );

        let second = feed.update_order_quantity(2, Side::Buy, 100.0, "2", 3.0);
        assert_eq!(
            second,
            OrderBookUpdate::new(BookUpdate::new(2, Side::Buy, 100.0, 2.0, 5.0), "2", 3.0)
        );
        assert_eq!(
            feed.buy_book().levels()[0].orders(),
            vec![BookOrder::new("1", 2.0), BookOrder::new("2", 3.0)]
        );

        feed.apply_order_book_update(&OrderBookUpdate::new(
            BookUpdate::new(3, Side::Buy, 100.0, 5.0, 3.0),
            "1",
            0.0,
        ));
        assert_eq!(
            feed.buy_book().levels()[0].orders(),
            vec![BookOrder::new("2", 3.0)]
        );
        assert_eq!(feed.buy_book().quantity_at(100.0), 3.0);

        feed.apply_order_book_update(
            &OrderBookUpdate::new(BookUpdate::new(4, Side::Buy, 101.0, 0.0, 3.0), "2", 3.0)
                .with_previous_order_location(Side::Buy, 100.0),
        );
        assert_eq!(feed.buy_book().quantity_at(100.0), 0.0);
        assert_eq!(
            feed.buy_book().levels()[0].orders(),
            vec![BookOrder::new("2", 3.0)]
        );
        assert_eq!(feed.buy_book().levels()[0].price, 101.0);
    }

    #[test]
    fn feed_trade_impact_reduces_opposite_side_level() {
        let mut feed = Feed::from_levels(
            "BINANCE.MONUSDTP",
            vec![FeedBookLevel::aggregate(100.0, 2.0)],
            vec![FeedBookLevel::aggregate(101.0, 3.0)],
        );

        assert!(feed.apply_trade_impact(&TradeUpdate::new(2, Side::Buy, 101.0, 1.25)));

        assert_eq!(feed.sell_book().quantity_at(101.0), 1.75);
        assert_eq!(feed.buy_book().quantity_at(100.0), 2.0);
    }

    #[test]
    fn feed_trade_impact_clamps_depleted_level_to_zero() {
        let mut feed = Feed::from_levels(
            "BYBIT.MONUSDTP",
            vec![FeedBookLevel::aggregate(100.0, 2.0)],
            vec![FeedBookLevel::aggregate(101.0, 3.0)],
        );

        assert!(feed.apply_trade_impact(&TradeUpdate::new(2, Side::Sell, 100.0, 5.0)));

        assert_eq!(feed.buy_book().quantity_at(100.0), 0.0);
        assert!(feed.buy_book().levels().is_empty());
    }

    #[test]
    fn feed_trade_impact_clamps_near_zero_residual_to_zero() {
        let mut feed = Feed::from_levels(
            "BYBIT.MONUSDT",
            Vec::new(),
            vec![FeedBookLevel::aggregate(101.0, 23609.2)],
        );

        for size in [8970.0, 1500.3, 1500.3, 7828.6, 3810.0] {
            assert!(feed.apply_trade_impact(&TradeUpdate::new(2, Side::Buy, 101.0, size)));
        }

        assert_eq!(feed.sell_book().quantity_at(101.0), 0.0);
        assert!(feed.sell_book().levels().is_empty());
    }

    #[test]
    fn feed_trade_impact_ignores_a_trade_inside_the_book() {
        let mut feed = Feed::from_levels(
            "OKX.MONUSDTP",
            vec![FeedBookLevel::aggregate(100.0, 2.0)],
            vec![FeedBookLevel::aggregate(102.0, 3.0)],
        );

        assert!(!feed.apply_trade_impact(&TradeUpdate::new(2, Side::Buy, 101.0, 1.0)));

        assert_eq!(feed.buy_book().quantity_at(100.0), 2.0);
        assert_eq!(feed.sell_book().quantity_at(102.0), 3.0);
    }

    /// Issue #185: best bid 99, best offer 100, a buy at 101. Every offer at
    /// 100 is gone, even though the print's size alone would leave some.
    #[test]
    fn feed_trade_impact_clears_every_level_a_trade_printed_through() {
        let mut feed = Feed::from_levels(
            "BYBIT.MONUSDTP",
            vec![FeedBookLevel::aggregate(99.0, 2.0)],
            vec![
                FeedBookLevel::aggregate(100.0, 5.0),
                FeedBookLevel::aggregate(101.0, 3.0),
                FeedBookLevel::aggregate(102.0, 4.0),
            ],
        );

        assert!(feed.apply_trade_impact(&TradeUpdate::new(2, Side::Buy, 101.0, 1.0)));

        assert_eq!(feed.sell_book().quantity_at(100.0), 0.0);
        assert_eq!(feed.sell_book().quantity_at(101.0), 2.0);
        assert_eq!(feed.sell_book().quantity_at(102.0), 4.0);
        assert_eq!(feed.buy_book().quantity_at(99.0), 2.0);
    }

    #[test]
    fn feed_trade_impact_clears_levels_through_a_trade_with_none_at_its_price() {
        let mut feed = Feed::from_levels(
            "BINANCE.MONUSDTP",
            vec![
                FeedBookLevel::aggregate(101.0, 2.0),
                FeedBookLevel::aggregate(100.0, 2.0),
                FeedBookLevel::aggregate(98.0, 1.0),
            ],
            vec![FeedBookLevel::aggregate(102.0, 3.0)],
        );

        assert!(feed.apply_trade_impact(&TradeUpdate::new(2, Side::Sell, 99.0, 1.0)));

        assert!(
            feed.buy_book().quantity_at(101.0) == 0.0 && feed.buy_book().quantity_at(100.0) == 0.0
        );
        assert_eq!(feed.buy_book().quantity_at(98.0), 1.0);
        assert_eq!(feed.sell_book().quantity_at(102.0), 3.0);
    }

    /// Only a best bid above the best ask is crossed: a locked book (equal
    /// prices) and a one-sided book are not.
    #[test]
    fn a_feed_is_crossed_only_when_its_best_bid_is_above_its_best_ask() {
        let book = |bid: f64, ask: f64| {
            Feed::from_levels(
                "CRYSTAL.MONUSDC",
                vec![FeedBookLevel::aggregate(bid, 1.0)],
                vec![FeedBookLevel::aggregate(ask, 1.0)],
            )
        };
        assert!(!book(0.021685, 0.021949).is_crossed());
        assert!(!book(0.0217, 0.0217).is_crossed());
        assert!(book(0.021685, 0.021556).is_crossed());
        assert!(book(0.021685, 0.021556).to_book_event().is_crossed());

        let mut one_sided = Feed::new("CRYSTAL.MONUSDC");
        one_sided.apply_book_update(&BookUpdate::new(1, Side::Buy, 0.0217, 0.0, 5.0));
        assert!(!one_sided.is_crossed());
    }

    fn stale_order_book() -> Feed {
        Feed::from_levels(
            "CRYSTAL.MONUSDC",
            vec![
                FeedBookLevel::new(0.0215, vec![BookOrder::new("b1", 10.0)]),
                FeedBookLevel::new(
                    0.0214,
                    vec![BookOrder::new("b2", 20.0), BookOrder::new("b3", 5.0)],
                ),
                FeedBookLevel::new(0.0212, vec![BookOrder::new("b4", 7.0)]),
            ],
            vec![
                FeedBookLevel::new(0.0211, vec![BookOrder::new("a1", 3.0)]),
                FeedBookLevel::new(0.0213, vec![BookOrder::new("a2", 4.0)]),
                FeedBookLevel::new(0.0216, vec![BookOrder::new("a3", 6.0)]),
            ],
        )
    }

    /// A trade at P proves no bid above P or ask below P was resting; orders
    /// at P itself stay.
    #[test]
    fn a_trade_removes_the_bids_above_it_and_the_asks_below_it() {
        let mut feed = stale_order_book();

        let removal = feed
            .remove_stale_orders(7, CrossingEvidence::Trade { price: 0.0213 })
            .unwrap();

        assert_eq!(removal.timestamp, 7);
        assert_eq!(removal.instrument, InstrumentId::from("CRYSTAL.MONUSDC"));
        assert_eq!(
            removal.bids.iter().map(|l| l.price).collect::<Vec<_>>(),
            vec![0.0215, 0.0214]
        );
        assert_eq!(
            removal.asks.iter().map(|l| l.price).collect::<Vec<_>>(),
            vec![0.0211]
        );
        assert_eq!(feed.best_bid().unwrap().price, 0.0212);
        assert_eq!(feed.best_ask().unwrap().price, 0.0213);
        assert_eq!(
            removal.message(),
            "feed CRYSTAL.MONUSDC removed 3 stale bids (35 at 0.0215, 0.0214) and 1 stale ask (3 at 0.0211) crossed by a trade at 0.0213"
        );
    }

    /// A resting order is evidence only against the other side.
    #[test]
    fn a_resting_order_removes_only_the_other_side_orders_crossing_it() {
        let mut feed = stale_order_book();

        let removal = feed
            .remove_stale_orders(
                7,
                CrossingEvidence::RestingOrder {
                    side: Side::Sell,
                    price: 0.0214,
                },
            )
            .unwrap();
        assert_eq!(
            removal.bids.iter().map(|l| l.price).collect::<Vec<_>>(),
            vec![0.0215]
        );
        assert!(removal.asks.is_empty());
        assert_eq!(feed.best_bid().unwrap().price, 0.0214);
        assert_eq!(feed.best_ask().unwrap().price, 0.0211);

        let removal = feed
            .remove_stale_orders(
                8,
                CrossingEvidence::RestingOrder {
                    side: Side::Buy,
                    price: 0.0214,
                },
            )
            .unwrap();
        assert!(removal.bids.is_empty());
        assert_eq!(
            removal.asks.iter().map(|l| l.price).collect::<Vec<_>>(),
            vec![0.0211, 0.0213]
        );
        assert_eq!(
            removal.message(),
            "feed CRYSTAL.MONUSDC removed 2 stale asks (7 at 0.0211, 0.0213) crossed by a bid resting at 0.0214"
        );
        assert!(!feed.is_crossed());
    }

    /// Nothing crossing the evidence leaves the book, and its shared levels,
    /// untouched.
    #[test]
    fn evidence_that_crosses_nothing_removes_nothing() {
        let mut feed = stale_order_book();
        let shared = feed.clone();

        assert_eq!(
            feed.remove_stale_orders(
                7,
                CrossingEvidence::RestingOrder {
                    side: Side::Buy,
                    price: 0.0211,
                },
            ),
            None
        );
        assert!(
            feed.buy_book
                .levels
                .shares_levels_with(&shared.buy_book.levels)
        );
        assert!(
            feed.sell_book
                .levels
                .shares_levels_with(&shared.sell_book.levels)
        );
    }

    #[test]
    fn apply_book_update_uncrossed_handles_uncrossed_locked_crossing_and_emptied() {
        let mut feed = Feed::from_levels(
            "PERPL.MONUSDP",
            vec![FeedBookLevel::aggregate(0.0209, 5.0)],
            vec![
                FeedBookLevel::aggregate(0.0211, 4.0),
                FeedBookLevel::aggregate(0.0213, 3.0),
                FeedBookLevel::aggregate(0.0216, 2.0),
            ],
        );
        assert!(!feed.touch_may_cross());

        // Uncrossed update takes the fast path and leaves the opposite side intact.
        let uncrossed = BookUpdate::new(1, Side::Buy, 0.0210, 0.0, 5.0);
        assert_eq!(feed.apply_book_update_uncrossed(&uncrossed), None);
        assert!(!feed.touch_may_cross());
        assert_eq!(feed.sell_book.best().unwrap().price, 0.0211);

        // Locked book (bid == ask) is not crossed and also takes the fast path.
        let locked = BookUpdate::new(2, Side::Buy, 0.0211, 0.0, 4.0);
        assert_eq!(feed.apply_book_update_uncrossed(&locked), None);
        assert!(!feed.touch_may_cross());
        assert_eq!(feed.sell_book.best().unwrap().price, 0.0211);

        // Emptying a level leaves no resting evidence and removes nothing.
        let emptied = BookUpdate::new(3, Side::Buy, 0.0211, 4.0, 0.0);
        assert_eq!(feed.apply_book_update_uncrossed(&emptied), None);
        assert!(!feed.touch_may_cross());
        assert_eq!(feed.sell_book.best().unwrap().price, 0.0211);

        // Crossing bid removes stale asks strictly below the new bid.
        let crossing = BookUpdate::new(4, Side::Buy, 0.0214, 0.0, 3.0);
        let removal = feed.apply_book_update_uncrossed(&crossing).unwrap();
        assert!(removal.bids.is_empty());
        assert_eq!(
            removal.asks.iter().map(|l| l.price).collect::<Vec<_>>(),
            vec![0.0211, 0.0213]
        );
        assert!(!feed.is_crossed());
        assert_eq!(feed.sell_book.best().unwrap().price, 0.0216);
    }

    #[test]
    fn only_an_order_left_resting_is_evidence() {
        let update = |qty: f64| {
            OrderBookUpdate::new(BookUpdate::new(1, Side::Buy, 0.0214, 0.0, qty), "b9", qty)
        };
        assert_eq!(
            CrossingEvidence::of_order_update(&update(5.0)),
            Some(CrossingEvidence::RestingOrder {
                side: Side::Buy,
                price: 0.0214
            })
        );
        assert_eq!(CrossingEvidence::of_order_update(&update(0.0)), None);
    }

    /// Depth is not the same as a seeded book: a handful of incremental
    /// updates describe only what changed since the consumer connected.
    #[test]
    fn a_feed_stays_invalid_until_it_holds_a_whole_book() {
        let mut feed = Feed::new("KURU1.MONUSDC");
        assert!(!feed.is_valid());

        feed.apply_book_update(&BookUpdate::new(1, Side::Buy, 100.0, 0.0, 5.0));
        assert!(feed.has_book_data());
        assert!(!feed.is_valid());

        let seeded = Feed::from_levels(
            "KURU1.MONUSDC",
            vec![FeedBookLevel::aggregate(100.0, 5.0)],
            Vec::new(),
        );
        assert!(seeded.is_valid());
    }

    /// A recorder that has lost its place sends an empty book to say so. It
    /// carries no prices, so it unseeds the feed rather than leaving it valid
    /// with nothing to price against, and the next real snapshot seeds again.
    #[test]
    fn an_empty_snapshot_leaves_a_feed_unseeded() {
        let levels = || vec![FeedBookLevel::aggregate(100.0, 5.0)];
        let feed = Feed::from_levels("BINANCE.BTCUSDTP", levels(), levels());
        assert!(feed.is_valid());

        let outage = Feed::from_levels("BINANCE.BTCUSDTP", Vec::new(), Vec::new());
        assert!(!outage.is_valid());
        assert!(!outage.has_book_data());

        let resynced = Feed::from_levels("BINANCE.BTCUSDTP", levels(), levels());
        assert!(resynced.is_valid());
    }

    /// A venue sending book images of its own has one coming, so its level
    /// updates never seed: thirty of them hold only what moved since the
    /// consumer connected, and the image is at most a minute away.
    #[test]
    fn level_updates_do_not_seed_a_feed_that_gets_its_own_snapshots() {
        let mut feed = Feed::new("BINANCE.BTCUSDTP").with_level_updates_seed(false);
        for index in 0..LEVEL_UPDATES_TO_SEED * 2 {
            feed.apply_book_update(&BookUpdate::new(
                index as u64,
                Side::Buy,
                100.0 - index as f64 * 0.01,
                0.0,
                1.0,
            ));
        }
        assert!(feed.has_book_data());
        assert!(!feed.is_valid(), "level updates must not seed this feed");

        let seeded = Feed::from_levels(
            "BINANCE.BTCUSDTP",
            vec![FeedBookLevel::aggregate(100.0, 5.0)],
            vec![FeedBookLevel::aggregate(101.0, 5.0)],
        );
        assert!(seeded.is_valid());
    }

    /// A venue that snapshots only on subscribe leaves a consumer nothing to
    /// wait for, so enough level updates seed the feed instead.
    #[test]
    fn level_updates_seed_a_feed_that_gets_no_snapshot() {
        let mut feed = Feed::new("COINBASE.MONUSD");
        for index in 0..LEVEL_UPDATES_TO_SEED - 1 {
            feed.apply_book_update(&BookUpdate::new(
                index as u64 + 1,
                Side::Buy,
                100.0 - index as f64,
                0.0,
                5.0,
            ));
            assert!(!feed.is_valid(), "{} updates is not a book", index + 1);
        }

        feed.apply_book_update(&BookUpdate::new(99, Side::Sell, 101.0, 0.0, 5.0));
        assert!(feed.is_valid());
    }

    /// An order-keyed feed is not covered: its updates go through
    /// `apply_order_book_update`, and its venue publishes a snapshot every
    /// minute for it to wait for.
    #[test]
    fn order_updates_do_not_seed_a_feed() {
        let mut feed = Feed::new("KURU1.MONUSDC");
        for index in 0..LEVEL_UPDATES_TO_SEED * 2 {
            feed.update_order_quantity(
                index as u64 + 1,
                Side::Buy,
                100.0,
                format!("order-{index}"),
                5.0,
            );
        }

        assert!(feed.has_book_data());
        assert!(!feed.is_valid());
    }

    #[test]
    fn immediate_seeding_marks_feed_valid_on_first_book_update() {
        let mut feed = Feed::new("BINANCE.BTCUSDT")
            .with_level_updates_seed(true)
            .with_level_updates_to_seed(1);
        assert!(!feed.is_valid());
        feed.apply_book_update(&BookUpdate::new(1, Side::Buy, 100.0, 0.0, 1.0));
        assert!(feed.is_valid());
    }

    #[test]
    fn immediate_seeding_unordered_batch_netting_to_empty_stays_invalid() {
        let mut feed = Feed::new("BINANCE.BTCUSDT")
            .with_level_updates_seed(true)
            .with_level_updates_to_seed(1);
        let mut batch = MultiLevelBookUpdate::new(
            1,
            vec![
                BookUpdate::new(1, Side::Buy, 100.0, 0.0, 5.0),
                BookUpdate::new(1, Side::Buy, 102.0, 0.0, 0.0),
                BookUpdate::new(1, Side::Buy, 100.0, 5.0, 0.0),
            ],
        );
        feed.apply_multi_level_book_update(&mut batch);
        assert!(!feed.has_book_data());
        assert!(!feed.is_valid());
    }

    #[test]
    fn feed_subscriptions_contains_subscriber_checks_all_update_kinds() {
        let mut subs = FeedSubscriptions::new();
        let book_id = SignalId::from("Midpoint:b");
        let trade_id = SignalId::from("TradeAttrImpulse:t");
        let scalar_id = SignalId::from("ExternalScalar:s");
        let other_id = SignalId::from("Midpoint:other");

        subs.subscribe_book_updates(book_id.clone());
        subs.subscribe_trade_updates(trade_id.clone());
        subs.subscribe_scalar_updates(scalar_id.clone());

        assert!(subs.contains_subscriber(&book_id));
        assert!(subs.contains_subscriber(&trade_id));
        assert!(subs.contains_subscriber(&scalar_id));
        assert!(!subs.contains_subscriber(&other_id));
    }

    #[test]
    fn set_order_quantity_returns_before_and_after_totals() {
        let mut book = BuyBook::new(vec![FeedBookLevel::aggregate(99.0, 10.0)]);

        // Canceling a missing price is a no-op returning (0.0, 0.0).
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("a"), 0.0),
            (0.0, 0.0)
        );
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("a"), -1.0),
            (0.0, 0.0)
        );
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("a"), f64::NAN),
            (0.0, 0.0)
        );

        // Inserting into a missing level creates it and returns (0.0, qty).
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("a"), 2.5),
            (0.0, 2.5)
        );
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("b"), 3.5),
            (2.5, 6.0)
        );
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("a"), 4.0),
            (6.0, 7.5)
        );

        // Removing individual orders updates totals (including NaN and negative as 0.0)
        // and drops the level when empty.
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("a"), f64::NAN),
            (7.5, 3.5)
        );
        assert_eq!(
            book.set_order_quantity(100.0, &OrderId::from("b"), -2.0),
            (3.5, 0.0)
        );
        assert_eq!(book.quantity_at(100.0), 0.0);

        // Named order update on an aggregate level replaces unnamed liquidity.
        assert_eq!(
            book.set_order_quantity(99.0, &OrderId::from("x"), 1.5),
            (10.0, 1.5)
        );
        assert_eq!(
            book.set_order_quantity(99.0, &OrderId::from("x"), 0.0),
            (1.5, 0.0)
        );
        assert!(book.levels().is_empty());
    }

    #[test]
    fn apply_order_book_update_handles_queue_sequence_ordering_and_transitions() {
        let mut feed = Feed::new("XNAS.DBMBO.SPY");

        // Insert an order with queue_sequence = None, then assign Some(seq) later.
        let add_unsequenced =
            OrderBookUpdate::new(BookUpdate::new(0, Side::Buy, 100.0, 0.0, 2.0), "ord-b", 2.0);
        feed.apply_order_book_update(&add_unsequenced);

        let mut assign_seq =
            OrderBookUpdate::new(BookUpdate::new(1, Side::Buy, 100.0, 2.0, 2.0), "ord-b", 2.0);
        assign_seq.queue_sequence = Some(10);
        feed.apply_order_book_update(&assign_seq);

        // Second order with lexicographically smaller order_id but larger queue_sequence stays behind.
        let mut add_second =
            OrderBookUpdate::new(BookUpdate::new(2, Side::Buy, 100.0, 2.0, 5.0), "ord-a", 3.0);
        add_second.queue_sequence = Some(20);
        feed.apply_order_book_update(&add_second);

        let ids_and_seqs = |feed: &Feed, price: f64| -> Vec<(Option<OrderId>, f64, Option<u64>)> {
            feed.buy_book()
                .levels()
                .iter()
                .find(|l| l.price == price)
                .map(|l| {
                    l.orders()
                        .iter()
                        .map(|o| (o.order_id.clone(), o.quantity, o.queue_sequence))
                        .collect()
                })
                .unwrap_or_default()
        };

        assert_eq!(
            ids_and_seqs(&feed, 100.0),
            vec![
                (Some(OrderId::from("ord-b")), 2.0, Some(10)),
                (Some(OrderId::from("ord-a")), 3.0, Some(20)),
            ]
        );

        // Quantity edit with queue_sequence = None preserves the existing sequence.
        let edit_preserve =
            OrderBookUpdate::new(BookUpdate::new(3, Side::Buy, 100.0, 5.0, 4.0), "ord-b", 1.0);
        feed.apply_order_book_update(&edit_preserve);
        assert_eq!(
            ids_and_seqs(&feed, 100.0),
            vec![
                (Some(OrderId::from("ord-b")), 1.0, Some(10)),
                (Some(OrderId::from("ord-a")), 3.0, Some(20)),
            ]
        );

        // Quantity edit with unchanged queue_sequence keeps order position.
        let mut edit_same_seq =
            OrderBookUpdate::new(BookUpdate::new(4, Side::Buy, 100.0, 4.0, 4.5), "ord-b", 1.5);
        edit_same_seq.queue_sequence = Some(10);
        feed.apply_order_book_update(&edit_same_seq);
        assert_eq!(
            ids_and_seqs(&feed, 100.0),
            vec![
                (Some(OrderId::from("ord-b")), 1.5, Some(10)),
                (Some(OrderId::from("ord-a")), 3.0, Some(20)),
            ]
        );

        // Losing queue priority (higher queue_sequence) re-sorts ord-b behind ord-a.
        let mut lose_priority =
            OrderBookUpdate::new(BookUpdate::new(5, Side::Buy, 100.0, 4.5, 6.0), "ord-b", 3.0);
        lose_priority.queue_sequence = Some(30);
        feed.apply_order_book_update(&lose_priority);
        assert_eq!(
            ids_and_seqs(&feed, 100.0),
            vec![
                (Some(OrderId::from("ord-a")), 3.0, Some(20)),
                (Some(OrderId::from("ord-b")), 3.0, Some(30)),
            ]
        );

        // Relocating an order carries its new queue_sequence to the destination level.
        let mut relocate =
            OrderBookUpdate::new(BookUpdate::new(6, Side::Buy, 101.0, 0.0, 3.0), "ord-b", 3.0)
                .with_previous_order_location(Side::Buy, 100.0);
        relocate.queue_sequence = Some(40);
        feed.apply_order_book_update(&relocate);
        assert_eq!(
            ids_and_seqs(&feed, 100.0),
            vec![(Some(OrderId::from("ord-a")), 3.0, Some(20))]
        );
        assert_eq!(
            ids_and_seqs(&feed, 101.0),
            vec![(Some(OrderId::from("ord-b")), 3.0, Some(40))]
        );

        // Canceling with queue_sequence = Some(...) removes the order and empty level cleanly.
        let mut cancel_a =
            OrderBookUpdate::new(BookUpdate::new(7, Side::Buy, 100.0, 3.0, 0.0), "ord-a", 0.0);
        cancel_a.queue_sequence = Some(20);
        feed.apply_order_book_update(&cancel_a);
        assert_eq!(feed.buy_book().quantity_at(100.0), 0.0);
        assert_eq!(ids_and_seqs(&feed, 100.0), vec![]);
    }

    #[test]
    fn missing_level_order_cancel_preserves_shared_levels() {
        let mut book = BuyBook::new(vec![FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("ord-1", 5.0)],
        )]);
        let cloned = book.clone();
        assert!(book.levels.shares_levels_with(&cloned.levels));

        assert_eq!(
            book.set_order_quantity(99.0, &OrderId::from("missing"), 0.0),
            (0.0, 0.0)
        );
        assert_eq!(
            book.set_order_quantity(99.0, &OrderId::from("missing"), -1.0),
            (0.0, 0.0)
        );
        assert_eq!(
            book.set_order_quantity(99.0, &OrderId::from("missing"), f64::NAN),
            (0.0, 0.0)
        );
        assert!(book.levels.shares_levels_with(&cloned.levels));
    }
}

fn sort_orders(orders: &mut [BookOrder]) {
    orders.sort_by(|left, right| {
        left.queue_sequence
            .cmp(&right.queue_sequence)
            .then_with(|| left.order_id.cmp(&right.order_id))
            .then_with(|| {
                left.quantity
                    .partial_cmp(&right.quantity)
                    .unwrap_or(Ordering::Equal)
            })
    });
}
