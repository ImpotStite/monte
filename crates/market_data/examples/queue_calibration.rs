//! Measure Monte's level-venue queue-position models against order-by-order
//! books recorded in Monte's historical archives.
//!
//! ```sh
//! cargo run -p monte-market-data --example queue_calibration -- \
//!     --market-data-root tests/fixtures/market_data \
//!     --instrument KURU2.MONUSDC \
//!     --start-ns 1796395500000000000 \
//!     --end-ns 1796397300000000000
//! ```
//!
//! Replays an order-by-order book (e.g., `KURU2`, `CRYSTAL`, `AFTERMATHPERPS`),
//! periodically inserts hypothetical passive probe orders at the back of the
//! best levels on both sides, and tracks each probe twice:
//!
//! 1. In the real order-by-order queue using individual order identities.
//! 2. Through Monte's real [`LevelQueueEstimate`] seeing only aggregate level
//!    totals and trades, per packet (`--batch-ms 0`), with periodic L2 batching
//!    (e.g., `--batch-ms 100`), or in a `--per-event` diagnostic mode.
//!
//! The real queue ahead of a probe is never tracked on its own. It is read off
//! the replayed book when the probe is scored, so no event can leave the two
//! out of step.

use anyhow::{Context, Result, bail};
use monte_core::{InstrumentId, OrderId, Side, Timestamp};
use monte_engine::{
    BookSnapshot, MarketDataPacket, MarketDataUpdate, MarketDataUpdatePayload, TradeOrderUpdate,
};
use monte_feed::{CrossingEvidence, OrderBookUpdate, SourceExchange, TradeUpdate};
use monte_market_data::replay::HistoricalMarketDataReader;
use monte_simulator::{DEFAULT_CANCEL_AHEAD_EXPONENT, LevelQueueEstimate, LevelQueueModel};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::PathBuf;

const EPS: f64 = 1e-9;
const NS_PER_MS: Timestamp = 1_000_000;
const NS_PER_SEC: Timestamp = 1_000_000_000;
const MINUTE_NS: Timestamp = 60 * NS_PER_SEC;

#[derive(Clone, Copy, Debug)]
struct ModelSpec {
    name: &'static str,
    model: LevelQueueModel,
}

const MODELS: [ModelSpec; 4] = [
    ModelSpec {
        name: "power, exponent 1",
        model: LevelQueueModel::Power {
            cancel_ahead_exponent: 1.0,
        },
    },
    ModelSpec {
        name: "power, exponent 2 (default)",
        model: LevelQueueModel::Power {
            cancel_ahead_exponent: DEFAULT_CANCEL_AHEAD_EXPONENT,
        },
    },
    ModelSpec {
        name: "power, exponent 3",
        model: LevelQueueModel::Power {
            cancel_ahead_exponent: 3.0,
        },
    },
    ModelSpec {
        name: "risk_averse",
        model: LevelQueueModel::RiskAverse,
    },
];

const DEFAULT_IDX: usize = 1;
const AVERSE_IDX: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct PriceKey(u64);

impl PriceKey {
    fn new(price: f64) -> Self {
        let normalized = if price == 0.0 { 0.0 } else { price };
        Self(normalized.to_bits())
    }

    fn price(self) -> f64 {
        f64::from_bits(self.0)
    }
}

#[derive(Clone, Debug)]
struct RealOrder {
    id: OrderId,
    size: f64,
    place: u64,
    queue_sequence: Option<u64>,
}

/// Which orders a trade reached at its price, relative to a probe there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reached {
    /// An order at this place in the queue. It reached every probe ahead of it.
    Place(u64),
    /// Liquidity behind every probe already resting.
    BehindProbes,
    /// An order the book does not hold, so its place is not known.
    Unknown,
}

#[derive(Clone, Debug)]
struct Probe {
    born_ns: Timestamp,
    place: u64,
    /// Everything resting at the price when the probe joined, the scale for
    /// queue error.
    start_quantity: f64,
    true_filled: bool,
    /// A trade reached an order the book does not hold, so whether the probe
    /// really filled is not known unless a later trade settles it.
    unattributed: bool,
    /// An opposite order came to rest at or through our price. A real order
    /// would have met it, unless it was post-only and refused, so nothing
    /// after that says anything about the queue.
    crossed: bool,
    estimates: [LevelQueueEstimate; MODELS.len()],
    model_filled: [bool; MODELS.len()],
    due_horizons: VecDeque<u64>,
    cancels_seen: u64,
}

impl Probe {
    /// `visible` is the quantity the level feed and trades show, which is all
    /// the models know. `quantity` is what really rests there.
    fn new(
        born_ns: Timestamp,
        place: u64,
        quantity: f64,
        visible: f64,
        horizons_sec: &[u64],
    ) -> Self {
        let estimates = MODELS.map(|spec| {
            LevelQueueEstimate::joining(visible, spec.model)
                .expect("built-in model specs are valid")
        });
        Self {
            born_ns,
            place,
            start_quantity: quantity,
            true_filled: false,
            unattributed: false,
            crossed: false,
            estimates,
            model_filled: [false; MODELS.len()],
            due_horizons: horizons_sec.iter().copied().collect(),
            cancels_seen: 0,
        }
    }

    /// A trade printed at a worse price for its taker than ours, so it would
    /// have met this order first, whatever the queue.
    fn on_trade_through(&mut self) {
        if self.crossed {
            return;
        }
        self.true_filled = true;
        for est in &mut self.estimates {
            est.clear_through();
        }
        self.model_filled = [true; MODELS.len()];
    }

    fn on_trade(&mut self, size: f64, reached: Reached) {
        if self.crossed {
            return;
        }
        match reached {
            Reached::Place(place) if place <= self.place => {}
            Reached::Place(_) | Reached::BehindProbes => self.true_filled = true,
            Reached::Unknown => self.unattributed = true,
        }
        for (est, filled) in self.estimates.iter_mut().zip(&mut self.model_filled) {
            *filled |= est.on_trade(size) > EPS;
        }
    }
}

#[derive(Default)]
struct SideBook {
    orders: HashMap<OrderId, (PriceKey, usize)>,
    levels: BTreeMap<PriceKey, Vec<RealOrder>>,
    totals: BTreeMap<PriceKey, f64>,
    /// The totals the level feed last showed. Under batching they trail
    /// `totals`.
    published: BTreeMap<PriceKey, f64>,
    /// What trades took from each level since it was last published.
    traded: BTreeMap<PriceKey, f64>,
    probes: BTreeMap<PriceKey, Vec<Probe>>,
    dirty: BTreeSet<PriceKey>,
}

impl SideBook {
    fn clear(&mut self) {
        self.orders.clear();
        self.levels.clear();
        self.totals.clear();
        self.published.clear();
        self.traded.clear();
        self.dirty.clear();
    }

    fn best_prices(&self, side: Side, count: usize) -> Vec<PriceKey> {
        match side {
            Side::Buy => self
                .totals
                .iter()
                .rev()
                .filter(|(_, qty)| **qty > EPS)
                .take(count)
                .map(|(k, _)| *k)
                .collect(),
            Side::Sell => self
                .totals
                .iter()
                .filter(|(_, qty)| **qty > EPS)
                .take(count)
                .map(|(k, _)| *k)
                .collect(),
        }
    }

    fn is_better(side: Side, a: PriceKey, b: PriceKey) -> bool {
        match side {
            Side::Buy => a.price() > b.price(),
            Side::Sell => a.price() < b.price(),
        }
    }

    fn reindex_level(&mut self, key: PriceKey) {
        if let Some(queue) = self.levels.get(&key) {
            for (idx, order) in queue.iter().enumerate() {
                self.orders.insert(order.id.clone(), (key, idx));
            }
        }
    }

    fn insert(
        &mut self,
        id: OrderId,
        price: f64,
        size: f64,
        place: u64,
        queue_sequence: Option<u64>,
    ) {
        if size <= EPS {
            return;
        }
        let key = PriceKey::new(price);
        let queue = self.levels.entry(key).or_default();
        let idx = queue.len();
        queue.push(RealOrder {
            id: id.clone(),
            size,
            place,
            queue_sequence,
        });
        self.orders.insert(id, (key, idx));
        *self.totals.entry(key).or_insert(0.0) += size;
        self.dirty.insert(key);
    }

    fn get(&self, id: &OrderId) -> Option<(PriceKey, &RealOrder)> {
        let &(key, idx) = self.orders.get(id)?;
        Some((key, &self.levels[&key][idx]))
    }

    /// The real quantity ahead of a probe at `key` that joined at `place`.
    fn quantity_ahead(&self, key: PriceKey, place: u64) -> f64 {
        self.levels
            .get(&key)
            .into_iter()
            .flatten()
            .filter(|order| order.place <= place)
            .map(|order| order.size)
            .sum()
    }

    fn remove(&mut self, id: &OrderId) -> Option<(PriceKey, RealOrder)> {
        let (key, idx) = self.orders.remove(id)?;
        let queue = self.levels.get_mut(&key)?;
        let order = queue.remove(idx);
        if queue.is_empty() {
            self.levels.remove(&key);
            self.totals.remove(&key);
        } else {
            self.reindex_level(key);
            self.resum(key);
        }
        self.dirty.insert(key);
        Some((key, order))
    }

    /// Sum the level afresh. Adjusting a running total would let rounding
    /// drift it away from `quantity_ahead`.
    fn resum(&mut self, key: PriceKey) {
        let total = self.levels[&key].iter().map(|order| order.size).sum();
        self.totals.insert(key, total);
    }

    /// Change an order's size without moving it. Returns how much it shrank.
    fn resize(&mut self, id: &OrderId, new_size: f64) -> Option<(PriceKey, f64)> {
        let &(key, idx) = self.orders.get(id)?;
        let order = &mut self.levels.get_mut(&key)?[idx];
        let reduction = order.size - new_size;
        order.size = new_size;
        self.resum(key);
        self.dirty.insert(key);
        Some((key, reduction))
    }

    /// What the level feed leads a new order to expect ahead of it: the total
    /// last published less the trades since, as in the exchange simulator.
    fn visible_at(&self, key: PriceKey) -> f64 {
        let published = self.published.get(&key).copied().unwrap_or(0.0);
        let traded = self.traded.get(&key).copied().unwrap_or(0.0);
        (published - traded).max(0.0)
    }

    fn total_at(&self, key: PriceKey) -> f64 {
        self.totals.get(&key).copied().unwrap_or(0.0)
    }

    fn remove_crossed_orders(&mut self, side: Side, evidence: CrossingEvidence) -> usize {
        let crossed_keys: Vec<PriceKey> = self
            .levels
            .keys()
            .copied()
            .filter(|key| evidence.crosses(side, key.price()))
            .collect();
        let mut removed = 0;
        for key in crossed_keys {
            if let Some(orders) = self.levels.remove(&key) {
                removed += orders.len();
                for order in orders {
                    self.orders.remove(&order.id);
                }
            }
            self.totals.remove(&key);
            self.dirty.insert(key);
        }
        if let CrossingEvidence::RestingOrder {
            side: resting,
            price,
        } = evidence
            && resting != side
        {
            for (&key, probes) in &mut self.probes {
                if !Self::is_better(side, PriceKey::new(price), key) {
                    probes.iter_mut().for_each(|probe| probe.crossed = true);
                }
            }
        }
        removed
    }

    fn apply_trade(&mut self, side: Side, key: PriceKey, size: f64, reached: Reached) {
        *self.traded.entry(key).or_default() += size;
        for (&probe_key, probes) in &mut self.probes {
            if Self::is_better(side, probe_key, key) {
                probes.iter_mut().for_each(Probe::on_trade_through);
            } else if probe_key == key {
                for probe in probes {
                    probe.on_trade(size, reached);
                }
            }
        }
    }

    /// Show the models every changed level. The book already reflects every
    /// trade so far, so none is left to subtract.
    fn publish(&mut self) {
        self.traded.clear();
        for key in std::mem::take(&mut self.dirty) {
            let total = self.total_at(key);
            if total > EPS {
                self.published.insert(key, total);
            } else {
                self.published.remove(&key);
            }
            for probe in self.probes.get_mut(&key).into_iter().flatten() {
                for est in &mut probe.estimates {
                    est.on_level(total);
                }
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
struct MinuteBlock {
    usable: u64,
    abs_error: [f64; MODELS.len()],
    signed_error: [f64; MODELS.len()],
}

#[derive(Clone, Debug, Default)]
struct HorizonStats {
    orders: u64,
    /// Probes left out because a trade reached an order the book lacked.
    unattributed: u64,
    /// Probes an opposite order crossed before any trade filled them. They
    /// count as they stood at that moment.
    crossed: u64,
    really_filled: u64,
    caught: [u64; MODELS.len()],
    false_fills: [u64; MODELS.len()],
    missed_fills: [u64; MODELS.len()],
    blocks: BTreeMap<u64, MinuteBlock>,
}

impl HorizonStats {
    fn usable_count(&self) -> u64 {
        self.blocks.values().map(|b| b.usable).sum()
    }

    fn avg_abs_error(&self, model_idx: usize) -> f64 {
        let usable = self.usable_count();
        if usable == 0 {
            return f64::NAN;
        }
        self.blocks
            .values()
            .map(|b| b.abs_error[model_idx])
            .sum::<f64>()
            / usable as f64
    }

    fn avg_signed_bias(&self, model_idx: usize) -> f64 {
        let usable = self.usable_count();
        if usable == 0 {
            return f64::NAN;
        }
        self.blocks
            .values()
            .map(|b| b.signed_error[model_idx])
            .sum::<f64>()
            / usable as f64
    }

    /// 90% block-bootstrap interval for `default - risk_averse` abs error,
    /// resampling whole minutes.
    fn default_minus_averse_ci90(&self) -> Option<(f64, f64)> {
        if self.blocks.len() < 10 {
            return None;
        }
        let blocks: Vec<&MinuteBlock> = self.blocks.values().collect();
        let mut rng = StdRng::seed_from_u64(1);
        let draws = 2_000usize;
        let mut gaps = Vec::with_capacity(draws);
        for _ in 0..draws {
            let mut usable = 0u64;
            let mut diff_sum = 0.0f64;
            for _ in 0..blocks.len() {
                let b = blocks[rng.random_range(0..blocks.len())];
                usable += b.usable;
                diff_sum += b.abs_error[DEFAULT_IDX] - b.abs_error[AVERSE_IDX];
            }
            if usable > 0 {
                gaps.push(diff_sum / usable as f64);
            }
        }
        gaps.sort_by(f64::total_cmp);
        Some((gaps[draws * 5 / 100], gaps[draws * 95 / 100]))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateCadence {
    /// Update level models once at the end of each packet (already netted
    /// within the packet).
    PerPacket,
    /// Update level models at most once every `ms` milliseconds.
    BatchedMs(u64),
    /// Diagnostic mode: update level models after every individual order
    /// event inside a packet (information a level feed does not give).
    PerEventDiagnostic,
}

impl UpdateCadence {
    fn label(self) -> String {
        match self {
            Self::PerPacket => "per packet".to_owned(),
            Self::BatchedMs(ms) => format!("batched ({ms} ms)"),
            Self::PerEventDiagnostic => {
                "per-event diagnostic (information a level feed does not give)".to_owned()
            }
        }
    }
}

#[derive(Clone, Debug)]
struct CalibrationConfig {
    /// Earlier packets only build the book.
    start_ns: Timestamp,
    every_ns: Timestamp,
    levels: usize,
    holds_sec: Vec<u64>,
    cadence: UpdateCadence,
}

#[derive(Clone, Debug)]
struct CalibrationSummary {
    cadence: UpdateCadence,
    packets: u64,
    order_events: u64,
    trades: u64,
    cancels: u64,
    first_ts: Option<Timestamp>,
    last_ts: Option<Timestamp>,
    horizons: BTreeMap<u64, HorizonStats>,
}

impl CalibrationSummary {
    fn new(cadence: UpdateCadence) -> Self {
        Self {
            cadence,
            packets: 0,
            order_events: 0,
            trades: 0,
            cancels: 0,
            first_ts: None,
            last_ts: None,
            horizons: BTreeMap::new(),
        }
    }
}

/// What a trade against an order the book does not hold says about probes at
/// its price.
///
/// Crystal publishes a transaction's placements after its fills, so there the
/// order was placed in the transaction that filled it, behind every probe.
/// Elsewhere the book missed the order, which may have been ahead or behind.
fn reached_unheld_order(update: &MarketDataUpdate) -> Reached {
    match SourceExchange::from_instrument(update.instrument()) {
        SourceExchange::Crystal => Reached::BehindProbes,
        _ => Reached::Unknown,
    }
}

struct Calibrator {
    config: CalibrationConfig,
    bids: SideBook,
    asks: SideBook,
    next_place: u64,
    /// When the next probes join: on a clock, so they land anywhere between
    /// two packets and two batches. `None` joins them after the next packet.
    next_join_ns: Option<Timestamp>,
    next_due_ns: Timestamp,
    batch_deadline_ns: Option<Timestamp>,
    seeded: bool,
    summary: CalibrationSummary,
}

impl Calibrator {
    fn new(config: CalibrationConfig) -> Self {
        let mut horizons = BTreeMap::new();
        for &h in &config.holds_sec {
            horizons.insert(h, HorizonStats::default());
        }
        let cadence = config.cadence;
        Self {
            config,
            bids: SideBook::default(),
            asks: SideBook::default(),
            next_place: 0,
            next_join_ns: None,
            next_due_ns: Timestamp::MAX,
            batch_deadline_ns: None,
            seeded: false,
            summary: CalibrationSummary {
                horizons,
                ..CalibrationSummary::new(cadence)
            },
        }
    }

    fn alloc_place(&mut self) -> u64 {
        self.next_place += 1;
        self.next_place
    }

    fn side_mut(&mut self, side: Side) -> &mut SideBook {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    fn advance_before(&mut self, now: Timestamp) {
        loop {
            let batch = self.batch_deadline_ns.unwrap_or(Timestamp::MAX);
            let join = self.next_join_ns.unwrap_or(Timestamp::MAX);
            let next = batch.min(self.next_due_ns).min(join);
            if next >= now {
                break;
            }
            if batch == next {
                self.flush_levels();
            } else if self.next_due_ns == next {
                self.finish_due_probes(next);
            } else {
                self.join_probes(next);
            }
        }
    }

    fn join_probes(&mut self, now: Timestamp) {
        self.next_join_ns = Some(now.saturating_add(self.config.every_ns));
        self.spawn_probes(now);
    }

    fn apply_crossing_evidence(&mut self, update: &MarketDataUpdate) -> usize {
        let mut removed = 0;
        for evidence in update.crossing_evidence().into_iter().flatten() {
            removed += self.bids.remove_crossed_orders(Side::Buy, evidence);
            removed += self.asks.remove_crossed_orders(Side::Sell, evidence);
        }
        removed
    }

    fn on_packet(&mut self, packet: &MarketDataPacket) {
        let now = packet.timestamp();
        self.advance_before(now);

        self.summary.packets += 1;
        self.summary.first_ts.get_or_insert(now);
        self.summary.last_ts = Some(now);

        if let Some(deadline) = self.batch_deadline_ns
            && now >= deadline
        {
            self.flush_levels();
        }

        for update in packet.updates() {
            if let Some(snapshot) = update.as_book_snapshot() {
                self.on_snapshot(snapshot);
                continue;
            }
            match &update.payload {
                MarketDataUpdatePayload::TradeOrder(trade_order) => {
                    let (order_update, trade_update) = match trade_order {
                        TradeOrderUpdate::AftermathPerps(u) => {
                            (&u.order_book_update, &u.trade_update)
                        }
                        TradeOrderUpdate::Kuru(u) => (&u.order_book_update, &u.trade_update),
                        TradeOrderUpdate::Kuru2(u) => (&u.order_book_update, &u.trade_update),
                        TradeOrderUpdate::Crystal(u) => (&u.order_book_update, &u.trade_update),
                    };
                    self.on_trade_order(update, order_update, trade_update);
                }
                MarketDataUpdatePayload::PublicTrade(trade) if trade.is_book_trade() => {
                    let t = trade.trade_update();
                    let resting_is_buy = matches!(t.side, Side::Sell);
                    let key = PriceKey::new(t.price);
                    let reached = reached_unheld_order(update);
                    self.summary.trades += 1;
                    let side = if resting_is_buy {
                        Side::Buy
                    } else {
                        Side::Sell
                    };
                    self.side_mut(side).apply_trade(side, key, t.size, reached);
                }
                _ => {
                    if let Some(order) = update.as_order_book_update() {
                        self.on_order_update(order);
                    }
                }
            }
            self.apply_crossing_evidence(update);
            if self.config.cadence == UpdateCadence::PerEventDiagnostic {
                self.flush_levels();
            }
        }

        match self.config.cadence {
            UpdateCadence::BatchedMs(ms) if ms > 0 => {
                if self.batch_deadline_ns.is_none()
                    && (!self.bids.dirty.is_empty() || !self.asks.dirty.is_empty())
                {
                    self.batch_deadline_ns = Some(now.saturating_add(ms * NS_PER_MS));
                }
            }
            UpdateCadence::PerPacket | UpdateCadence::BatchedMs(_) => {
                self.flush_levels();
            }
            UpdateCadence::PerEventDiagnostic => {
                // Already flushed after each individual order event.
                self.flush_levels();
            }
        }

        self.finish_due_probes(now);

        if now < self.config.start_ns {
            self.summary = CalibrationSummary {
                horizons: std::mem::take(&mut self.summary.horizons),
                ..CalibrationSummary::new(self.config.cadence)
            };
            return;
        }
        if self.seeded && self.next_join_ns.is_none_or(|due| now >= due) {
            self.join_probes(now);
        }
    }

    fn on_snapshot(&mut self, snapshot: &BookSnapshot) {
        self.bids.clear();
        self.asks.clear();
        self.bids.probes.clear();
        self.asks.probes.clear();
        self.batch_deadline_ns = None;
        self.next_due_ns = Timestamp::MAX;
        self.next_join_ns = None;
        for level in &snapshot.bids {
            for order in level.orders() {
                if let Some(id) = &order.order_id {
                    let place = self.alloc_place();
                    self.bids.insert(
                        id.clone(),
                        level.price,
                        order.quantity,
                        place,
                        order.queue_sequence,
                    );
                }
            }
        }
        for level in &snapshot.asks {
            for order in level.orders() {
                if let Some(id) = &order.order_id {
                    let place = self.alloc_place();
                    self.asks.insert(
                        id.clone(),
                        level.price,
                        order.quantity,
                        place,
                        order.queue_sequence,
                    );
                }
            }
        }
        self.flush_levels();
        self.seeded = true;
    }

    fn on_order_update(&mut self, update: &OrderBookUpdate) {
        self.summary.order_events += 1;
        let side = update.book_update.side;
        let price = update.book_update.price;
        let qty_after = update.order_qty_after;
        let held = self.side_mut(side).get(&update.order_id);
        // As in the exchange simulator, an order keeps its place through any
        // resize unless the venue gives it a new sequence.
        let keeps_place = held.is_some_and(|(key, order)| {
            key == PriceKey::new(price)
                && (order.queue_sequence.is_none()
                    || update.queue_sequence.is_none()
                    || order.queue_sequence == update.queue_sequence)
        });
        let reduction = if keeps_place && qty_after > EPS {
            self.side_mut(side).resize(&update.order_id, qty_after)
        } else {
            let removed = self.side_mut(side).remove(&update.order_id);
            if qty_after > EPS {
                let place = self.alloc_place();
                self.side_mut(side).insert(
                    update.order_id.clone(),
                    price,
                    qty_after,
                    place,
                    update.queue_sequence,
                );
            }
            removed.map(|(key, order)| (key, order.size))
        };
        let Some((key, reduction)) = reduction else {
            return;
        };
        if reduction > EPS {
            self.summary.cancels += 1;
            for probe in self
                .side_mut(side)
                .probes
                .get_mut(&key)
                .into_iter()
                .flatten()
            {
                probe.cancels_seen += 1;
            }
        }
    }

    fn on_trade_order(
        &mut self,
        update: &MarketDataUpdate,
        order_update: &OrderBookUpdate,
        trade_update: &TradeUpdate,
    ) {
        self.summary.order_events += 1;
        self.summary.trades += 1;
        let side = order_update.book_update.side;
        // The maker's own price: a KURU print can differ from it.
        let price = order_update.book_update.price;
        let id = &order_update.order_id;
        let left = order_update.order_qty_after;
        let held = self.side_mut(side).get(id).map(|(_, order)| order.place);
        let reached = held.map_or_else(|| reached_unheld_order(update), Reached::Place);
        // Trades reach the models before the depth they removed.
        let key = PriceKey::new(price);
        self.side_mut(side)
            .apply_trade(side, key, trade_update.size, reached);

        if left <= EPS {
            // This also drops any dust the fill left uncovered.
            self.side_mut(side).remove(id);
        } else if held.is_some() {
            self.side_mut(side).resize(id, left);
        } else {
            let place = self.alloc_place();
            let sequence = order_update.queue_sequence;
            self.side_mut(side)
                .insert(id.clone(), price, left, place, sequence);
        }
    }

    fn flush_levels(&mut self) {
        self.bids.publish();
        self.asks.publish();
        self.batch_deadline_ns = None;
    }

    fn spawn_probes(&mut self, now: Timestamp) {
        let Some(&first_hold) = self.config.holds_sec.first() else {
            return;
        };
        let place = self.next_place;
        for side in [Side::Buy, Side::Sell] {
            let best = match side {
                Side::Buy => self.bids.best_prices(Side::Buy, self.config.levels),
                Side::Sell => self.asks.best_prices(Side::Sell, self.config.levels),
            };
            for key in best {
                let qty = match side {
                    Side::Buy => self.bids.total_at(key),
                    Side::Sell => self.asks.total_at(key),
                };
                if qty > EPS {
                    let visible = self.side_mut(side).visible_at(key);
                    let probe = Probe::new(now, place, qty, visible, &self.config.holds_sec);
                    self.side_mut(side)
                        .probes
                        .entry(key)
                        .or_default()
                        .push(probe);
                    self.next_due_ns = self
                        .next_due_ns
                        .min(now.saturating_add(first_hold * NS_PER_SEC));
                }
            }
        }
    }

    fn finish_due_probes(&mut self, now: Timestamp) {
        if now < self.next_due_ns {
            return;
        }
        self.next_due_ns = Timestamp::MAX;
        for side in [Side::Buy, Side::Sell] {
            let keys: Vec<PriceKey> = match side {
                Side::Buy => self.bids.probes.keys().copied().collect(),
                Side::Sell => self.asks.probes.keys().copied().collect(),
            };
            for key in keys {
                let total = match side {
                    Side::Buy => self.bids.total_at(key),
                    Side::Sell => self.asks.total_at(key),
                };
                let mut completed = Vec::new();
                let mut next_due = Timestamp::MAX;
                {
                    let sb = self.side_mut(side);
                    if let Some(mut probes) = sb.probes.remove(&key) {
                        for probe in probes.iter_mut() {
                            while let Some(&hold) = probe.due_horizons.front() {
                                if now >= probe.born_ns.saturating_add(hold * NS_PER_SEC) {
                                    probe.due_horizons.pop_front();
                                    completed.push((
                                        hold,
                                        probe.start_quantity,
                                        sb.quantity_ahead(key, probe.place),
                                        probe.unattributed && !probe.true_filled,
                                        probe.crossed,
                                        probe.true_filled,
                                        probe.cancels_seen,
                                        probe.estimates.each_ref().map(LevelQueueEstimate::ahead),
                                        probe.model_filled,
                                    ));
                                } else {
                                    break;
                                }
                            }
                        }
                        probes.retain(|p| !p.due_horizons.is_empty());
                        for p in probes.iter() {
                            if let Some(&h) = p.due_horizons.front() {
                                next_due = next_due.min(p.born_ns.saturating_add(h * NS_PER_SEC));
                            }
                        }
                        if !probes.is_empty() {
                            sb.probes.insert(key, probes);
                        }
                    }
                }
                self.next_due_ns = self.next_due_ns.min(next_due);
                for (
                    hold,
                    start,
                    true_ahead,
                    unattributed,
                    crossed,
                    true_filled,
                    cancels,
                    est_aheads,
                    model_filled,
                ) in completed
                {
                    let stats = self.summary.horizons.entry(hold).or_default();
                    if unattributed {
                        stats.unattributed += 1;
                        continue;
                    }
                    stats.orders += 1;
                    if true_filled {
                        stats.really_filled += 1;
                    } else if crossed {
                        stats.crossed += 1;
                    }
                    for (i, &filled) in model_filled.iter().enumerate() {
                        match (filled, true_filled) {
                            (true, true) => stats.caught[i] += 1,
                            (true, false) => stats.false_fills[i] += 1,
                            (false, true) => stats.missed_fills[i] += 1,
                            (false, false) => {}
                        }
                    }
                    if !true_filled
                        && !crossed
                        && cancels > 0
                        && true_ahead > EPS
                        && true_ahead < total - EPS
                    {
                        // Orders held together share their luck, so a block is
                        // never shorter than the hold.
                        let block_ns = hold.max(60) * NS_PER_SEC;
                        let block_id = now / block_ns;
                        let block = stats.blocks.entry(block_id).or_default();
                        block.usable += 1;
                        for (i, &est_ahead) in est_aheads.iter().enumerate() {
                            let err = (est_ahead - true_ahead) / start;
                            block.abs_error[i] += err.abs();
                            block.signed_error[i] += err;
                        }
                    }
                }
            }
        }
    }

    fn finish(mut self) -> CalibrationSummary {
        if let Some(last) = self.summary.last_ts {
            self.flush_levels();
            self.finish_due_probes(last);
        }
        self.summary
    }
}

fn run_calibration(packets: &[MarketDataPacket], config: CalibrationConfig) -> CalibrationSummary {
    let mut cal = Calibrator::new(config);
    for packet in packets {
        cal.on_packet(packet);
    }
    cal.finish()
}

fn print_summary(instrument: &InstrumentId, summary: &CalibrationSummary) {
    let minutes = match (summary.first_ts, summary.last_ts) {
        (Some(a), Some(b)) => (b.saturating_sub(a)) as f64 / MINUTE_NS as f64,
        _ => 0.0,
    };
    let mode = summary.cadence.label();
    println!("\n=== {instrument} — {mode} ===");
    println!(
        "Span: {:.1} min | packets: {} | order events: {} | trades: {} | cancels: {}",
        minutes, summary.packets, summary.order_events, summary.trades, summary.cancels
    );

    for (&hold, stats) in &summary.horizons {
        let usable = stats.usable_count();
        println!(
            "\nHeld {hold}s: {} probes, {} really filled by trades, {} crossed by the book first, {usable} usable for queue error",
            stats.orders, stats.really_filled, stats.crossed
        );
        if stats.unattributed > 0 {
            println!(
                "  Left out {} more probes: a trade reached an order missing from the book",
                stats.unattributed
            );
        }
        println!("  Queue position error (on {usable} usable orders):");
        println!("  {:<30}{:>12}{:>10}", "model", "avg error", "bias");
        for (i, spec) in MODELS.iter().enumerate() {
            if usable == 0 {
                println!("  {:<30}{:>12}{:>10}", spec.name, "n/a", "n/a");
            } else {
                println!(
                    "  {:<30}{:>11.1}%{:>+9.1}%",
                    spec.name,
                    stats.avg_abs_error(i) * 100.0,
                    stats.avg_signed_bias(i) * 100.0,
                );
            }
        }
        if let Some((low, high)) = stats.default_minus_averse_ci90() {
            let verdict = if low > 0.0 {
                "risk_averse has lower queue error"
            } else if high < 0.0 {
                "default has lower queue error"
            } else {
                "no clear queue-error difference"
            };
            println!(
                "  default minus risk_averse error: {:+.1}% to {:+.1}% (90% block bootstrap, {verdict})",
                low * 100.0,
                high * 100.0
            );
        } else {
            println!("  (too few separate periods with usable orders to compare the models)");
        }
        println!("  Fill outcomes (across all {} probes):", stats.orders);
        println!(
            "  {:<30}{:>10}{:>10}{:>10}",
            "model", "caught", "false", "missed"
        );
        for (i, spec) in MODELS.iter().enumerate() {
            println!(
                "  {:<30}{:>10}{:>10}{:>10}",
                spec.name, stats.caught[i], stats.false_fills[i], stats.missed_fills[i]
            );
        }
    }
}

struct CliArgs {
    market_data_root: PathBuf,
    instrument: InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    every_ns: Timestamp,
    levels: usize,
    holds_sec: Vec<u64>,
    cadences: Vec<UpdateCadence>,
}

const USAGE: &str = "\
Usage: queue_calibration [OPTIONS]

Measure Monte's level-venue queue models against an order-by-order archive.

Options:
  --market-data-root PATH  Archive root (default: tests/fixtures/market_data)
  --instrument ID          Instrument ID (default: KURU2.MONUSDC)
  --start-ns NS            Start timestamp in ns (default: 1796395500000000000)
  --end-ns NS              End timestamp in ns (default: 1796397300000000000)
  --every SEC              Seconds between probes, > 0 (default: 2.0)
  --levels N               Best levels per side to join, > 0 (default: 3)
  --hold SEC               Hold horizon in seconds, > 0 (repeatable; default: 10, 60)
  --batch-ms MS            L2 batch interval in ms; 0 = per packet (repeatable; default: 0, 100)
  --per-event              Also run per-event diagnostic mode (updates models after each
                           order event; information a level feed does not give)
  -h, --help               Show this help message and exit";

fn parse_args_from(args: impl IntoIterator<Item = String>) -> Result<Option<CliArgs>> {
    let mut args = args.into_iter();
    let mut market_data_root = PathBuf::from("tests/fixtures/market_data");
    let mut instrument = InstrumentId::from("KURU2.MONUSDC");
    let mut start_ns: Timestamp = 1_796_395_500_000_000_000;
    let mut end_ns: Timestamp = 1_796_397_300_000_000_000;
    let mut every_sec: f64 = 2.0;
    let mut levels: usize = 3;
    let mut holds_sec: Vec<u64> = Vec::new();
    let mut batch_ms_list: Vec<u64> = Vec::new();
    let mut per_event = false;

    while let Some(flag) = args.next() {
        let mut val = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "-h" | "--help" => return Ok(None),
            "--market-data-root" => market_data_root = PathBuf::from(val()?),
            "--instrument" => instrument = InstrumentId::from(val()?),
            "--start-ns" => start_ns = val()?.parse()?,
            "--end-ns" => end_ns = val()?.parse()?,
            "--every" => every_sec = val()?.parse()?,
            "--levels" => levels = val()?.parse()?,
            "--hold" => holds_sec.push(val()?.parse()?),
            "--batch-ms" => batch_ms_list.push(val()?.parse()?),
            "--per-event" => per_event = true,
            other => bail!("unknown argument {other}"),
        }
    }
    if !(every_sec.is_finite() && every_sec > 0.0) {
        bail!("--every must be positive and finite; got {every_sec}");
    }
    let every_ns = (every_sec * NS_PER_SEC as f64).round() as Timestamp;
    if every_ns == 0 {
        bail!("--every must be at least 1 ns; got {every_sec} seconds");
    }
    if levels == 0 {
        bail!("--levels must be at least 1");
    }
    if holds_sec.is_empty() {
        holds_sec = vec![10, 60];
    }
    if holds_sec.contains(&0) {
        bail!("--hold must be at least 1 second");
    }
    holds_sec.sort_unstable();
    holds_sec.dedup();
    if batch_ms_list.is_empty() {
        batch_ms_list = vec![0, 100];
    }
    let mut cadences: Vec<UpdateCadence> = batch_ms_list
        .into_iter()
        .map(|ms| {
            if ms == 0 {
                UpdateCadence::PerPacket
            } else {
                UpdateCadence::BatchedMs(ms)
            }
        })
        .collect();
    if per_event {
        cadences.push(UpdateCadence::PerEventDiagnostic);
    }
    Ok(Some(CliArgs {
        market_data_root,
        instrument,
        start_ns,
        end_ns,
        every_ns,
        levels,
        holds_sec,
        cadences,
    }))
}

/// Without a starting snapshot the replayed book lacks every order placed
/// earlier, so no probe's real queue is known.
fn ensure_snapshot(packets: &[MarketDataPacket]) -> Result<()> {
    let mut updates = packets.iter().flat_map(|packet| packet.updates());
    if !updates.any(|update| update.as_book_snapshot().is_some()) {
        bail!(
            "the archive has no book snapshot at or before the start, so no queue can be measured"
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let Some(cli) = parse_args_from(std::env::args().skip(1))? else {
        println!("{USAGE}");
        return Ok(());
    };
    let reader = HistoricalMarketDataReader::new(Some(cli.market_data_root))?;
    let packets = reader.load_packets(&cli.instrument, cli.start_ns, cli.end_ns)?;
    if packets.is_empty() {
        bail!(
            "no packets loaded for {} between {} and {}",
            cli.instrument,
            cli.start_ns,
            cli.end_ns
        );
    }
    ensure_snapshot(&packets)?;
    for &cadence in &cli.cadences {
        let summary = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: cli.start_ns,
                every_ns: cli.every_ns,
                levels: cli.levels,
                holds_sec: cli.holds_sec.clone(),
                cadence,
            },
        );
        print_summary(&cli.instrument, &summary);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_engine::{
        Kuru2SourceEventType, KuruTradeOrderUpdate, MarketUpdateHeader, OrderUpdate,
        SourceEventType,
    };
    use monte_feed::{
        AddOrderUpdate, BookOrder, BookUpdate, FeedBookLevel, GenericSourceEventType,
    };

    fn snapshot_packet(ts: Timestamp, bids: Vec<(f64, Vec<(&str, f64)>)>) -> MarketDataPacket {
        let bid_levels: Vec<FeedBookLevel> = bids
            .into_iter()
            .map(|(price, orders)| {
                FeedBookLevel::new(
                    price,
                    orders
                        .into_iter()
                        .map(|(id, qty)| BookOrder::new(id, qty))
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        MarketDataPacket::book_snapshot(BookSnapshot::new(
            ts,
            "KURU2.MONUSDC",
            bid_levels,
            Vec::<FeedBookLevel>::new(),
        ))
    }

    fn order_packet(ts: Timestamp, id: &str, price: f64, qty_after: f64) -> MarketDataPacket {
        let header = MarketUpdateHeader::new(
            ts,
            "KURU2.MONUSDC",
            SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
        );
        let upd = OrderBookUpdate::new(
            BookUpdate::new(ts, Side::Buy, price, 0.0, qty_after),
            id,
            qty_after,
        );
        MarketDataPacket::new(vec![MarketDataUpdate::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(upd))),
        )])
    }

    fn trade_packet(ts: Timestamp, price: f64, size: f64) -> MarketDataPacket {
        MarketDataPacket::trade_update(
            "KURU2.MONUSDC",
            TradeUpdate::new(ts, Side::Sell, price, size),
        )
    }

    #[test]
    fn uniform_cancels_favor_power_exponent_one_over_risk_averse() {
        let mut packets = vec![snapshot_packet(
            0,
            vec![(100.0, vec![("front-1", 40.0), ("front-2", 60.0)])],
        )];
        // Probe joins at t=0 behind 100. Add 100 behind (total 200), then cancel
        // 40 from the front and 40 from the back (uniform across the queue) in one
        // batch so net cancel is 80 (40 ahead, 40 behind; true ahead = 60).
        packets.push(order_packet(10 * NS_PER_MS, "back-1", 100.0, 60.0));
        packets.push(order_packet(20 * NS_PER_MS, "back-2", 100.0, 40.0));
        packets.push(order_packet(120 * NS_PER_MS, "front-1", 100.0, 0.0));
        packets.push(order_packet(130 * NS_PER_MS, "back-1", 100.0, 20.0));
        packets.push(order_packet(11 * NS_PER_SEC, "back-3", 100.0, 10.0));

        let batched = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        let h = &batched.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.usable_count(), 1);
        // True ahead = 60; power(k=1) predicts 60 (0% error), while risk_averse
        // keeps 100 ahead (40% error).
        assert!(h.avg_abs_error(0) < 1e-9);
        assert!(h.avg_abs_error(AVERSE_IDX) > 0.35);
    }

    #[test]
    fn back_of_queue_cancels_under_batching_separate_power_from_risk_averse() {
        let mut packets = vec![snapshot_packet(
            0,
            vec![(100.0, vec![("front-1", 50.0), ("front-2", 50.0)])],
        )];
        // Probe joins at t=0 behind 100.
        // Add three distinct orders behind, then cancel two of them in one 100 ms batch
        // so the net drop (-35) does not match any single join (+25, +20, +15).
        packets.push(order_packet(10 * NS_PER_MS, "back-1", 100.0, 25.0));
        packets.push(order_packet(20 * NS_PER_MS, "back-2", 100.0, 20.0));
        packets.push(order_packet(30 * NS_PER_MS, "back-3", 100.0, 15.0));
        packets.push(order_packet(120 * NS_PER_MS, "back-2", 100.0, 0.0));
        packets.push(order_packet(130 * NS_PER_MS, "back-3", 100.0, 0.0));
        // Advance past 10 s hold so probe is scored.
        packets.push(order_packet(11 * NS_PER_SEC, "back-4", 100.0, 10.0));

        let batched = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        let h = &batched.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.usable_count(), 1);
        // True ahead is still 100.0; risk_averse stays exact (0% error), while
        // power models optimistically advance ahead of the probe.
        assert!(h.avg_abs_error(AVERSE_IDX) < 1e-9);
        assert!(h.avg_abs_error(DEFAULT_IDX) > 0.05);
        assert!(h.avg_abs_error(0) > h.avg_abs_error(DEFAULT_IDX));
    }

    #[test]
    fn trade_through_fills_better_levels_and_cancel_alone_never_fills() {
        let packets = vec![
            snapshot_packet(
                0,
                vec![(100.0, vec![("b1", 10.0)]), (99.0, vec![("b2", 10.0)])],
            ),
            // Cancel the only order ahead at 100.0 — must NOT fill the probe.
            order_packet(NS_PER_SEC, "b1", 100.0, 0.0),
            order_packet(11 * NS_PER_SEC, "b3", 99.0, 5.0),
        ];
        let cancel_only = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let h = &cancel_only.horizons[&10];
        assert_eq!(h.really_filled, 0);
        assert_eq!(h.false_fills, [0; MODELS.len()]);

        // Now a trade prints through 100.0 at 99.0 — fills the probe at 100.0.
        let trade_through = vec![
            snapshot_packet(
                0,
                vec![(100.0, vec![("b1", 10.0)]), (99.0, vec![("b2", 10.0)])],
            ),
            trade_packet(NS_PER_SEC, 99.0, 1.0),
            order_packet(11 * NS_PER_SEC, "b3", 99.0, 5.0),
        ];
        let traded = run_calibration(
            &trade_through,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let h = &traded.horizons[&10];
        assert_eq!(h.really_filled, 1);
        assert_eq!(h.caught, [1; MODELS.len()]);
        assert_eq!(h.false_fills, [0; MODELS.len()]);
        assert_eq!(h.missed_fills, [0; MODELS.len()]);
    }

    #[test]
    fn second_snapshot_drops_live_probes_and_resets_timers() {
        let packets = vec![
            snapshot_packet(0, vec![(100.0, vec![("b1", 50.0)])]),
            // Dirty level to arm a batch deadline at t=110 ms.
            order_packet(10 * NS_PER_MS, "b2", 100.0, 20.0),
            // Second snapshot at t=5 s must drop the live probe from t=0 and
            // reset the batch deadline and next_due timer.
            snapshot_packet(5 * NS_PER_SEC, vec![(100.0, vec![("b3", 40.0)])]),
            // At t=11 s the probe from t=0 would have matured if not dropped;
            // the new probe from t=5 s matures at t=15 s.
            order_packet(11 * NS_PER_SEC, "b4", 100.0, 10.0),
        ];
        let summary = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        // Probe from t=0 was dropped on the second snapshot; probe from t=5 s
        // has not reached t=15 s yet.
        assert_eq!(summary.horizons[&10].orders, 0);
    }

    #[test]
    fn cli_supports_help_and_rejects_nonpositive_parameters() {
        assert!(parse_args_from(["--help".to_owned()]).unwrap().is_none());
        assert!(parse_args_from(["-h".to_owned()]).unwrap().is_none());
        assert!(parse_args_from(["--every".to_owned(), "0".to_owned()]).is_err());
        assert!(parse_args_from(["--every".to_owned(), "-1".to_owned()]).is_err());
        // Rounds to 0 ns, which would join probes forever.
        assert!(parse_args_from(["--every".to_owned(), "0.0000000001".to_owned()]).is_err());
        assert!(parse_args_from(["--hold".to_owned(), "0".to_owned()]).is_err());
        assert!(parse_args_from(["--levels".to_owned(), "0".to_owned()]).is_err());
        let with_per_event = parse_args_from(["--per-event".to_owned()])
            .unwrap()
            .unwrap();
        assert_eq!(
            with_per_event.cadences,
            vec![
                UpdateCadence::PerPacket,
                UpdateCadence::BatchedMs(100),
                UpdateCadence::PerEventDiagnostic,
            ]
        );
    }

    #[test]
    fn kuru2_fixture_replays_per_packet_batched_and_per_event() {
        let root =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        let reader = HistoricalMarketDataReader::new(Some(root)).unwrap();
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        let packets = reader
            .load_packets(
                &instrument,
                1_796_395_500_000_000_000,
                1_796_397_300_000_000_000,
            )
            .unwrap();
        assert!(!packets.is_empty());

        let per_packet = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 2 * NS_PER_SEC,
                levels: 3,
                holds_sec: vec![10, 60],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let batched = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 2 * NS_PER_SEC,
                levels: 3,
                holds_sec: vec![10, 60],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        let per_event = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 2 * NS_PER_SEC,
                levels: 3,
                holds_sec: vec![10, 60],
                cadence: UpdateCadence::PerEventDiagnostic,
            },
        );
        assert!(per_packet.trades > 0);
        assert!(per_packet.cancels > 0);
        assert!(per_packet.horizons[&10].orders > 0);
        assert_eq!(
            per_packet.horizons[&10].orders,
            batched.horizons[&10].orders
        );
        assert_eq!(
            per_packet.horizons[&10].orders,
            per_event.horizons[&10].orders
        );
        assert_eq!(
            per_packet.horizons[&10].really_filled,
            batched.horizons[&10].really_filled
        );
    }

    #[test]
    fn expired_probes_ignore_late_events_and_respect_batch_order() {
        // Part 1: probe born at t=0 with 10s hold must be scored before a trade at t=11s.
        let late_trade = vec![
            snapshot_packet(0, vec![(100.0, vec![("b1", 50.0)])]),
            trade_packet(11 * NS_PER_SEC, 100.0, 200.0),
        ];
        let summary = run_calibration(
            &late_trade,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let h = &summary.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.really_filled, 0);
        assert_eq!(h.caught, [0; MODELS.len()]);
        assert_eq!(h.false_fills, [0; MODELS.len()]);

        // Part 2: batch deadline at 9.97s fires before probe deadline at 10s,
        // which fires before the late packet at 11s.
        let batch_before_probe = vec![
            snapshot_packet(0, vec![(100.0, vec![("b1", 50.0), ("b2", 50.0)])]),
            order_packet(9_950 * NS_PER_MS, "b3", 100.0, 50.0),
            order_packet(9_960 * NS_PER_MS, "b1", 100.0, 0.0),
            trade_packet(11 * NS_PER_SEC, 100.0, 200.0),
        ];
        let summary = run_calibration(
            &batch_before_probe,
            CalibrationConfig {
                start_ns: 0,
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(20),
            },
        );
        let h = &summary.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.really_filled, 0);
        assert_eq!(h.usable_count(), 1);
        // True ahead = 50 (b1 cancelled), level total = 100 (b2 + b3).
        // Because the 9.97s batch flushed before the 10s probe deadline,
        // risk_averse sees total 100 (ahead = 100 -> 50% error) and was not
        // filled by the 11s trade.
        assert!((h.avg_abs_error(AVERSE_IDX) - 0.5).abs() < 1e-9);
    }

    fn config(cadence: UpdateCadence) -> CalibrationConfig {
        CalibrationConfig {
            start_ns: 0,
            every_ns: 20 * NS_PER_SEC,
            levels: 1,
            holds_sec: vec![10],
            cadence,
        }
    }

    fn sell_print(instrument: &str, ts: Timestamp, price: f64, size: f64) -> MarketDataUpdate {
        MarketDataUpdate::trade_update(instrument, TradeUpdate::new(ts, Side::Sell, price, size))
    }

    /// The only probe on the bid at 100, and the real quantity ahead of it.
    fn probe_at_100(cal: &Calibrator) -> (&Probe, f64) {
        let key = PriceKey::new(100.0);
        let [probe] = &cal.bids.probes[&key][..] else {
            panic!("expected one probe");
        };
        (probe, cal.bids.quantity_ahead(key, probe.place))
    }

    #[test]
    fn an_order_keeps_its_place_as_it_grows_unless_the_venue_requeues_it() {
        let resized = |ts, qty, sequence| {
            let mut update =
                OrderBookUpdate::new(BookUpdate::new(ts, Side::Buy, 100.0, 0.0, qty), "a1", qty);
            update.queue_sequence = sequence;
            update
        };
        let mut cal = Calibrator::new(config(UpdateCadence::PerPacket));
        cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("a1", 10.0)])]));
        cal.on_order_update(&resized(1, 12.0, Some(1)));
        assert_eq!(probe_at_100(&cal).1, 12.0);
        assert_eq!(cal.summary.cancels, 0);

        let mut cal = Calibrator::new(config(UpdateCadence::PerPacket));
        cal.bids.insert("a1".into(), 100.0, 10.0, 0, Some(1));
        cal.seeded = true;
        cal.spawn_probes(0);
        cal.on_order_update(&resized(1, 12.0, Some(2)));
        assert_eq!(probe_at_100(&cal).1, 0.0);
        assert_eq!(probe_at_100(&cal).0.cancels_seen, 1);
    }

    fn kuru_fill(ts: Timestamp, id: &str, print: f64, size: f64, left: f64) -> MarketDataUpdate {
        MarketDataUpdate::kuru_trade_order(
            "KURU1.MONUSDC",
            KuruTradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(ts, Side::Buy, 100.0, 0.0, left),
                    id,
                    left,
                ),
                trade_update: TradeUpdate::new(ts, Side::Sell, print, size),
                order_id: 1,
                maker: String::new(),
                taker: String::new(),
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: String::new(),
                price: print,
                filled_size_raw: String::new(),
                filled_size: size,
                remaining_size_raw: String::new(),
                remaining_size: left,
                notional: 0.0,
            },
        )
    }

    #[test]
    fn a_fill_is_placed_at_its_makers_price_not_its_print() {
        for print in [99.99, 100.01] {
            let mut cal = Calibrator::new(config(UpdateCadence::PerPacket));
            cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("a1", 10.0)])]));
            cal.on_packet(&MarketDataPacket::new(vec![kuru_fill(
                1, "a1", print, 4.0, 6.0,
            )]));
            let (probe, ahead) = probe_at_100(&cal);
            assert_eq!(ahead, 6.0);
            assert!(!probe.true_filled);
            for est in &probe.estimates {
                assert_eq!(est.ahead(), 6.0);
            }
        }
    }

    #[test]
    fn a_fill_of_an_order_missing_from_the_book_is_left_out_except_on_crystal() {
        let later = order_packet(11 * NS_PER_SEC, "b9", 99.0, 5.0);
        let run = |fill: MarketDataUpdate| {
            let snapshot = snapshot_packet(0, vec![(100.0, vec![("a1", 10.0)])]);
            let packets = [snapshot, MarketDataPacket::new(vec![fill]), later.clone()];
            let summary = run_calibration(&packets, config(UpdateCadence::PerPacket));
            let h = &summary.horizons[&10];
            (h.orders, h.really_filled, h.unattributed)
        };
        assert_eq!(run(kuru_fill(1, "missed", 100.0, 4.0, 6.0)), (0, 0, 1));
        for (instrument, expected) in [
            ("KURU2.MONUSDC", (0, 0, 1)),
            ("AFTERMATHPERPS.BTCUSDCP", (0, 0, 1)),
            ("CRYSTAL.MONUSDC", (1, 1, 0)),
        ] {
            let got = run(sell_print(instrument, 1, 100.0, 4.0));
            assert_eq!(got, expected, "{instrument}");
        }
    }

    #[test]
    fn a_batched_probe_starts_from_the_depth_last_published() {
        let mut cal = Calibrator::new(config(UpdateCadence::BatchedMs(100)));
        cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("a1", 100.0)])]));
        cal.bids.probes.clear();
        cal.on_packet(&order_packet(10 * NS_PER_MS, "a2", 100.0, 100.0));
        cal.spawn_probes(20 * NS_PER_MS);
        let (probe, ahead) = probe_at_100(&cal);
        assert_eq!(ahead, 200.0);
        assert_eq!(probe.estimates[AVERSE_IDX].ahead(), 100.0);
    }

    #[test]
    fn a_batched_probe_does_not_start_behind_quantity_already_traded() {
        let mut cal = Calibrator::new(config(UpdateCadence::BatchedMs(100)));
        cal.on_packet(&snapshot_packet(
            0,
            vec![(100.0, vec![("a1", 50.0), ("a2", 50.0)])],
        ));
        cal.bids.probes.clear();
        cal.on_packet(&MarketDataPacket::new(vec![kuru_fill(
            NS_PER_MS, "a1", 100.0, 50.0, 0.0,
        )]));
        cal.spawn_probes(2 * NS_PER_MS);
        // An order joins behind before the batch shows both changes at once.
        cal.on_packet(&order_packet(3 * NS_PER_MS, "a3", 100.0, 30.0));
        cal.flush_levels();
        let (probe, ahead) = probe_at_100(&cal);
        assert_eq!(ahead, 50.0);
        for est in &probe.estimates {
            assert_eq!(est.ahead(), 50.0);
        }
        assert_eq!(cal.bids.visible_at(PriceKey::new(100.0)), 80.0);
    }

    #[test]
    fn a_certain_fill_counts_even_after_a_trade_nobody_can_place() {
        let packets = [
            snapshot_packet(0, vec![(100.0, vec![("a1", 10.0)])]),
            trade_packet(NS_PER_SEC, 100.0, 1.0),
            trade_packet(2 * NS_PER_SEC, 99.0, 1.0),
            order_packet(11 * NS_PER_SEC, "b9", 98.0, 5.0),
        ];
        let summary = run_calibration(&packets, config(UpdateCadence::PerPacket));
        let h = &summary.horizons[&10];
        assert_eq!((h.orders, h.really_filled, h.unattributed), (1, 1, 0));
        assert_eq!(h.caught, [1; MODELS.len()]);
    }

    #[test]
    fn a_book_needs_a_snapshot_which_may_be_empty() {
        let order = order_packet(1, "a1", 100.0, 10.0);
        assert!(ensure_snapshot(std::slice::from_ref(&order)).is_err());
        let packets = [snapshot_packet(0, vec![]), order];
        assert!(ensure_snapshot(&packets).is_ok());
        let mut cal = Calibrator::new(CalibrationConfig {
            every_ns: 1,
            ..config(UpdateCadence::PerPacket)
        });
        for packet in &packets {
            cal.on_packet(packet);
        }
        assert_eq!(probe_at_100(&cal).1, 10.0);
    }

    #[test]
    fn rounding_never_puts_quantity_behind_the_last_probe() {
        let key = PriceKey::new(100.0);
        let mut book = SideBook::default();
        let mut rng = StdRng::seed_from_u64(7);
        book.insert("keep".into(), 100.0, 0.1, 0, None);
        for place in 1..2_000_u64 {
            let id = OrderId::from(place.to_string());
            book.insert(id, 100.0, rng.random_range(0.1..1e6), place, None);
            if place > 4 {
                book.remove(&OrderId::from((place - 4).to_string()));
            }
            assert_eq!(book.total_at(key), book.quantity_ahead(key, place));
        }
    }

    #[test]
    fn an_ask_resting_at_the_probes_price_ends_its_queue() {
        for (ask, crosses) in [(99.0, true), (100.0, true), (101.0, false)] {
            let mut cal = Calibrator::new(config(UpdateCadence::PerPacket));
            cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("a1", 10.0)])]));
            cal.on_packet(&order_packet(1, "a1", 100.0, 0.0));
            let update =
                OrderBookUpdate::new(BookUpdate::new(2, Side::Sell, ask, 0.0, 5.0), "ask", 5.0);
            cal.on_packet(&MarketDataPacket::new(vec![
                MarketDataUpdate::kuru2_order_update(
                    "KURU2.MONUSDC",
                    Kuru2SourceEventType::OrderPlaced,
                    update,
                ),
            ]));
            // A later trade through the price fills only a probe still there.
            cal.on_packet(&trade_packet(3, 98.0, 1.0));
            let probe = &cal.bids.probes[&PriceKey::new(100.0)][0];
            assert_eq!(probe.crossed, crosses, "ask {ask}");
            assert_eq!(probe.true_filled, !crosses, "ask {ask}");
            assert_eq!(probe.model_filled, [!crosses; MODELS.len()], "ask {ask}");
        }
    }

    #[test]
    fn probes_join_on_the_clock_between_packets() {
        let mut cal = Calibrator::new(CalibrationConfig {
            every_ns: 2 * NS_PER_SEC,
            ..config(UpdateCadence::PerPacket)
        });
        cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("a1", 10.0)])]));
        cal.on_packet(&order_packet(4_500 * NS_PER_MS, "a2", 100.0, 5.0));
        let born: Vec<_> = cal.bids.probes[&PriceKey::new(100.0)]
            .iter()
            .map(|probe| probe.born_ns)
            .collect();
        assert_eq!(born, [0, 2 * NS_PER_SEC, 4 * NS_PER_SEC]);
    }

    #[test]
    fn packets_before_the_start_only_build_the_book() {
        let packets = [
            snapshot_packet(0, vec![(100.0, vec![("a1", 50.0)])]),
            order_packet(5 * NS_PER_SEC, "a2", 100.0, 20.0),
            order_packet(30 * NS_PER_SEC, "a3", 100.0, 10.0),
            order_packet(41 * NS_PER_SEC, "a4", 100.0, 10.0),
        ];
        let summary = run_calibration(
            &packets,
            CalibrationConfig {
                start_ns: 30 * NS_PER_SEC,
                ..config(UpdateCadence::PerPacket)
            },
        );
        assert_eq!((summary.packets, summary.order_events), (2, 2));
        assert_eq!(summary.first_ts, Some(30 * NS_PER_SEC));
        assert_eq!(summary.horizons[&10].orders, 1);
    }

    #[test]
    fn crossed_orders_are_removed_from_book_before_spawning_probes() {
        let ask_header = MarketUpdateHeader::new(
            NS_PER_SEC,
            "KURU2.MONUSDC",
            SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
        );
        let crossing_ask = MarketDataPacket::new(vec![MarketDataUpdate::new(
            ask_header,
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(
                OrderBookUpdate::new(
                    BookUpdate::new(NS_PER_SEC, Side::Sell, 99.0, 0.0, 10.0),
                    "a1",
                    10.0,
                ),
            ))),
        )]);

        let mut cal = Calibrator::new(CalibrationConfig {
            start_ns: 0,
            every_ns: 2 * NS_PER_SEC,
            levels: 1,
            holds_sec: vec![10],
            cadence: UpdateCadence::PerPacket,
        });
        cal.on_packet(&snapshot_packet(
            0,
            vec![(100.0, vec![("stale-bid", 10.0)])],
        ));
        assert_eq!(cal.bids.total_at(PriceKey::new(100.0)), 10.0);

        // Resting ask at 99.0 crosses the stale bid at 100.0.
        cal.on_packet(&crossing_ask);
        assert_eq!(cal.bids.total_at(PriceKey::new(100.0)), 0.0);
        assert!(cal.bids.orders.is_empty());

        // At t=2s, probes spawn on asks (99.0) but not on the removed bid (100.0).
        cal.on_packet(&order_packet(2 * NS_PER_SEC, "b2", 98.0, 20.0));
        assert!(cal.bids.probes.contains_key(&PriceKey::new(98.0)));
        // The probe there is crossed, which is not a fill by a trade.
        let crossed = &cal.bids.probes[&PriceKey::new(100.0)];
        assert_eq!(crossed.len(), 1);
        assert!(crossed[0].crossed && !crossed[0].true_filled);
    }

    #[test]
    fn trade_removing_maker_clears_untraded_dust_without_counting_as_trade() {
        let trade_order = MarketDataUpdate::kuru2_trade_order(
            "KURU2.MONUSDC",
            monte_engine::Kuru2TradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(NS_PER_SEC, Side::Buy, 100.0, 10.0, 0.0),
                    "m1",
                    0.0,
                ),
                trade_update: TradeUpdate::new(NS_PER_SEC, Side::Sell, 100.0, 9.0),
                trade_id: 1,
                order_id: 1,
                maker_account_id: 1,
                taker_account_id: 2,
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 100,
                price: 100.0,
                filled_size_raw: 9,
                filled_size: 9.0,
                remaining_size_raw: 0,
                remaining_size: 0.0,
                notional: 900.0,
                maker_fee_pps: 0,
                maker_fee_quote: 0.0,
            },
        );
        let mut cal = Calibrator::new(CalibrationConfig {
            start_ns: 0,
            every_ns: 20 * NS_PER_SEC,
            levels: 1,
            holds_sec: vec![10],
            cadence: UpdateCadence::PerPacket,
        });
        cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("m1", 10.0)])]));
        cal.on_packet(&MarketDataPacket::new(vec![trade_order]));
        let key = PriceKey::new(100.0);
        let probe = &cal.bids.probes[&key][0];
        // The 1.0 dust tail leaves the queue with its order, without counting
        // as trade volume that would fill the probe.
        assert_eq!(cal.bids.quantity_ahead(key, probe.place), 0.0);
        assert!(!probe.true_filled);
    }

    #[test]
    fn crystal_partial_fill_inserts_missing_maker_remainder() {
        let trade_order = MarketDataUpdate::kuru2_trade_order(
            "CRYSTAL.MONUSDC",
            monte_engine::Kuru2TradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(NS_PER_SEC, Side::Buy, 100.0, 10.0, 6.0),
                    "m2",
                    6.0,
                ),
                trade_update: TradeUpdate::new(NS_PER_SEC, Side::Sell, 100.0, 4.0),
                trade_id: 2,
                order_id: 2,
                maker_account_id: 1,
                taker_account_id: 2,
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 100,
                price: 100.0,
                filled_size_raw: 4,
                filled_size: 4.0,
                remaining_size_raw: 6,
                remaining_size: 6.0,
                notional: 400.0,
                maker_fee_pps: 0,
                maker_fee_quote: 0.0,
            },
        );
        let mut cal = Calibrator::new(CalibrationConfig {
            start_ns: 0,
            every_ns: 20 * NS_PER_SEC,
            levels: 1,
            holds_sec: vec![10],
            cadence: UpdateCadence::PerPacket,
        });
        cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("m1", 10.0)])]));
        cal.on_packet(&MarketDataPacket::new(vec![trade_order]));
        // The 6.0 remainder of unseen maker "m2" must now be in the book (10 + 6 = 16).
        assert!((cal.bids.total_at(PriceKey::new(100.0)) - 16.0).abs() < 1e-9);

        // The remainder is behind the existing probe, so canceling it must not
        // move the probe forward.
        let key = PriceKey::new(100.0);
        let place = cal.bids.probes[&key][0].place;
        assert_eq!(cal.bids.quantity_ahead(key, place), 10.0);
        // It was also filled, so the trade passed the probe on its way there.
        assert!(cal.bids.probes[&key][0].true_filled);
        cal.on_packet(&order_packet(2 * NS_PER_SEC, "m2", 100.0, 0.0));
        assert!((cal.bids.total_at(key) - 10.0).abs() < 1e-9);
        assert_eq!(cal.bids.quantity_ahead(key, place), 10.0);
    }
}
