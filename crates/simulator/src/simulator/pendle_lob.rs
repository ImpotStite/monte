//! Implied-APY-keyed queue model helpers for Pendle Limit Order Book (`PENDLELOB`).
//!
//! Pendle Limit Orders rest at a fixed `lnImpliedRate` (implied APY), while the
//! Socket.IO book feed converts resting orders to `accountingAsset` prices using
//! a periodically refreshed clock (~2-3 min cadence) and on-chain `OrderFilledV2`
//! fills price at exact `block.timestamp`. Because PT prices drift upward (and
//! YT prices downward) by `~3e-7` every few minutes purely from time decay,
//! keying `LevelBook` by raw `f64` price would create phantom full-book cancels
//! on every clock refresh and false trade-throughs on every on-chain fill.
//!
//! Mapping book levels, trades, and resting orders onto their implied-APY bucket
//! (`0.001%` = `1e-5` APY, matching `precision_decimal = 3`) via a strictly
//! monotonic canonical key in `(0, 1)`:
//! - `PT`: `k = 1 / (1 + apy_q)` (higher PT price <=> lower APY <=> higher `k`)
//! - `YT`: `k = apy_q / (1 + apy_q)` (higher YT price <=> higher APY <=> higher `k`)
//!
//! preserves all `LevelBook` ordering, queue-estimation, and `book_lead_ns`
//! invariants while:
//! - preserving per-exact-price executable depth inside each APY bucket so an
//!   IOC never consumes worse-priced liquidity at a better price;
//! - holding the cached Socket.IO pricing clock steady across repeated cached
//!   images so unchanged levels keep their APY bucket and consumed liquidity;
//! - applying the same exact-price marketability check to post-only admission,
//!   aggressive execution, and passive crossing fills; and
//! - invalidating the book as soon as simulated time reaches maturity even
//!   without a subsequent snapshot.

use super::{
    CrossedRealLiquidity, LevelBook, LevelFeed, LevelKey, LevelQueuePosition,
    OrderBookExchangeSimulator, QueueModel,
};
use crate::util::{QTY_EPSILON, limit_price_crosses_resting, opposite_side};
use monte_core::{BookLevel, InstrumentId, Side, Timestamp};
use monte_engine::BookSnapshot;
use monte_feed::FeedBookLevel;
use std::collections::BTreeMap;

/// Seconds per Pendle 365-day year (`MarketMathCore.IMPLIED_RATE_TIME`), in ns.
const YEAR_NS: f64 = 365.0 * 86_400.0 * 1_000_000_000.0;
/// Quantization grid for implied APY (`1e-5` = `0.001%` = `0.1 bp` APY,
/// matching `PENDLELOB`'s default `precision_decimal = 3`).
const APY_BUCKET_SCALE: f64 = 100_000.0;
/// Minimum positive quantized APY bucket (`0.001%`) so keys stay strictly in `(0, 1)`.
const MIN_QUANTIZED_APY: f64 = 1.0 / APY_BUCKET_SCALE;
/// Saturated lower bound in `(0, 1)` when implied APY overflows `f64` near
/// maturity on `PT`. Strictly below every finite APY key.
const MIN_SATURATED_KEY: f64 = f64::MIN_POSITIVE;
/// Saturated upper bound in `(0, 1)` when implied APY overflows `f64` or
/// rounds to `1.0` near maturity on `YT`. Strictly above every finite APY key.
const MAX_SATURATED_KEY: f64 = 1.0_f64.next_down();

/// Whether a `PENDLELOB` instrument quotes Principal Tokens or Yield Tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PendleLobKind {
    Pt,
    Yt,
}

/// Static parameters for one `PENDLELOB` simulator instance, parsed from its
/// canonical `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PendleLobModel {
    pub(super) kind: PendleLobKind,
    pub(super) expiry_ns: Timestamp,
    pub(super) feed: LevelFeed,
}

impl PendleLobModel {
    /// Parse `instrument` into a [`PendleLobModel`], or `None` if the symbol
    /// does not encode a valid `PT`/`YT` kind and `DDMMMYYYY` UTC expiry.
    pub(super) fn from_instrument(instrument: &InstrumentId, feed: LevelFeed) -> Option<Self> {
        let (kind, expiry_s) = parse_instrument(instrument.as_str())?;
        let expiry_ns = expiry_s.checked_mul(1_000_000_000)?;
        Some(Self {
            kind,
            expiry_ns,
            feed,
        })
    }

    /// Map a real `accountingAsset` price at `timestamp` onto its time-invariant
    /// canonical APY key in `(0, 1)`, monotonically non-decreasing with `price`
    /// on both `PT` and `YT`. Returns `None` at or past expiry or for prices
    /// outside `(0, 1)`. Extreme implied APYs near maturity saturate to the
    /// monotonic boundaries of `(0, 1)` instead of dropping out of order.
    pub(super) fn apy_key(self, price: f64, timestamp: Timestamp) -> Option<f64> {
        if timestamp >= self.expiry_ns || !(price > 0.0 && price < 1.0) || !price.is_finite() {
            return None;
        }
        let pt_price = match self.kind {
            PendleLobKind::Pt => price,
            PendleLobKind::Yt => 1.0 - price,
        };
        if !(pt_price > 0.0 && pt_price < 1.0) {
            return None;
        }
        let years = (self.expiry_ns - timestamp) as f64 / YEAR_NS;
        if !(years > 0.0 && years.is_finite()) {
            return None;
        }
        let ln_rate = -libm::log(pt_price) / years;
        if !(ln_rate > 0.0 && ln_rate.is_finite()) {
            return None;
        }
        let apy = libm::expm1(ln_rate);
        if apy.is_nan() || apy < 0.0 {
            return None;
        }
        if !apy.is_finite() {
            return Some(match self.kind {
                PendleLobKind::Pt => MIN_SATURATED_KEY,
                PendleLobKind::Yt => MAX_SATURATED_KEY,
            });
        }
        let scaled = apy * APY_BUCKET_SCALE;
        if !scaled.is_finite() {
            return Some(match self.kind {
                PendleLobKind::Pt => MIN_SATURATED_KEY,
                PendleLobKind::Yt => MAX_SATURATED_KEY,
            });
        }
        let apy_q = (scaled.round() / APY_BUCKET_SCALE).max(MIN_QUANTIZED_APY);
        let key = match self.kind {
            PendleLobKind::Pt => (1.0 / (1.0 + apy_q)).clamp(MIN_SATURATED_KEY, MAX_SATURATED_KEY),
            PendleLobKind::Yt => {
                (apy_q / (1.0 + apy_q)).clamp(MIN_SATURATED_KEY, MAX_SATURATED_KEY)
            }
        };
        (key > 0.0 && key < 1.0 && key.is_finite()).then_some(key)
    }

    /// Monotonic queue key for any positive strategy order price, including
    /// prices at or above par (`>= 1.0`, mapped to `1.0` strictly above every
    /// `(0, 1)` book key) so out-of-range quotes never invert queue ordering.
    pub(super) fn order_queue_key(self, price: f64, timestamp: Timestamp) -> f64 {
        if price >= 1.0 {
            return 1.0;
        }
        self.apy_key(price, timestamp).unwrap_or(0.0)
    }

    /// Project a resting order's submitted `accountingAsset` price from its
    /// submission pricing clock (`from_ts`) to `to_ts` at constant implied APY.
    ///
    /// Returns `price` verbatim when `from_ts == to_ts`, at/past maturity, or
    /// for out-of-range prices.
    pub(super) fn implied_price_at(
        self,
        price: f64,
        from_ts: Timestamp,
        to_ts: Timestamp,
    ) -> f64 {
        if from_ts == to_ts
            || from_ts >= self.expiry_ns
            || to_ts >= self.expiry_ns
            || !(price > 0.0 && price < 1.0)
            || !price.is_finite()
        {
            return price;
        }
        let pt_price = match self.kind {
            PendleLobKind::Pt => price,
            PendleLobKind::Yt => 1.0 - price,
        };
        if !(pt_price > 0.0 && pt_price < 1.0) {
            return price;
        }
        let ratio = (self.expiry_ns - to_ts) as f64 / (self.expiry_ns - from_ts) as f64;
        let pt_at_to = libm::exp(libm::log(pt_price) * ratio);
        if !(pt_at_to > 0.0 && pt_at_to < 1.0 && pt_at_to.is_finite()) {
            return price;
        }
        match self.kind {
            PendleLobKind::Pt => pt_at_to,
            PendleLobKind::Yt => 1.0 - pt_at_to,
        }
    }
}

/// One exact-price depth slice inside an APY bucket.
#[derive(Clone, Copy, Debug, PartialEq)]
struct RealPriceSlice {
    previous_price: Option<f64>,
    price: f64,
    quantity: f64,
    aggressed: f64,
}

impl RealPriceSlice {
    fn carry_from(&mut self, old: &Self) {
        self.previous_price = Some(old.price);
        self.aggressed = old.aggressed.min(self.quantity);
    }
}

/// Exact-price depth slices sharing one APY `LevelKey`, ordered best-to-worst
/// real price (descending for bids, ascending for asks).
#[derive(Clone, Debug, Default)]
struct PendleLobBucket {
    total_quantity: f64,
    slices: Vec<RealPriceSlice>,
}

/// Live per-simulator state for `PENDLELOB`: cached Socket.IO pricing clock and
/// exact-price slices per APY bucket.
#[derive(Clone, Debug, Default)]
pub(super) struct PendleLobState {
    pricing_ts: Option<Timestamp>,
    last_raw_prices: BTreeMap<(u8, u64), f64>,
    last_total_qty: f64,
    buckets: BTreeMap<LevelKey, PendleLobBucket>,
}

impl PendleLobState {
    pub(super) fn clear(&mut self) {
        self.pricing_ts = None;
        self.last_raw_prices.clear();
        self.last_total_qty = 0.0;
        self.buckets.clear();
    }

    /// Pricing clock to invert resting order prices submitted against the
    /// currently displayed Socket.IO snapshot.
    pub(super) fn pricing_timestamp(&self, fallback: Timestamp) -> Timestamp {
        self.pricing_ts.unwrap_or(fallback)
    }

    /// Advance the inferred Socket.IO pricing clock only when the snapshot's
    /// raw prices actually shift rather than repeating cached values.
    ///
    /// Returns `(pricing_ts, clock_advanced)`.
    fn update_pricing_timestamp(&mut self, snapshot: &BookSnapshot) -> (Timestamp, bool) {
        let mut curr_prices: BTreeMap<(u8, u64), f64> = BTreeMap::new();
        let mut curr_total_qty = 0.0;
        for (side_rank, levels) in [(0u8, &snapshot.bids), (1u8, &snapshot.asks)] {
            for level in levels {
                let qty = level.quantity();
                if qty > QTY_EPSILON && level.price.is_finite() {
                    *curr_prices
                        .entry((side_rank, level.price.to_bits()))
                        .or_insert(0.0) += qty;
                    curr_total_qty += qty;
                }
            }
        }
        if curr_total_qty <= QTY_EPSILON {
            self.last_raw_prices.clear();
            self.last_total_qty = 0.0;
            self.pricing_ts = None;
            return (snapshot.timestamp, true);
        }

        let mut prev_matched_qty = 0.0;
        let mut curr_matched_qty = 0.0;
        for (key, &qty) in &curr_prices {
            if let Some(&prev_qty) = self.last_raw_prices.get(key) {
                prev_matched_qty += prev_qty;
                curr_matched_qty += qty;
            }
        }
        let is_cached_clock = self.pricing_ts.is_some()
            && ((self.last_total_qty > QTY_EPSILON
                && prev_matched_qty >= 0.05 * self.last_total_qty)
                || curr_matched_qty >= 0.05 * curr_total_qty);

        self.last_raw_prices = curr_prices;
        self.last_total_qty = curr_total_qty;

        if is_cached_clock {
            (self.pricing_ts.unwrap(), false)
        } else {
            self.pricing_ts = Some(snapshot.timestamp);
            (snapshot.timestamp, true)
        }
    }

    /// Project a raw `accountingAsset` snapshot into APY-keyed levels, keeping
    /// exact-price slices per bucket and preserving consumed liquidity across
    /// both repeated cached snapshots and Pendle clock refreshes.
    pub(super) fn map_snapshot(
        &mut self,
        model: PendleLobModel,
        snapshot: &BookSnapshot,
    ) -> BookSnapshot {
        let old_ts = self.pricing_timestamp(snapshot.timestamp);
        let (pricing_ts, clock_advanced) = self.update_pricing_timestamp(snapshot);
        let prev_buckets = std::mem::take(&mut self.buckets);

        let mut new_buckets = BTreeMap::new();
        let bids = map_side(
            model,
            Side::Buy,
            &snapshot.bids,
            pricing_ts,
            &mut new_buckets,
        );
        let asks = map_side(
            model,
            Side::Sell,
            &snapshot.asks,
            pricing_ts,
            &mut new_buckets,
        );

        // Reserve unchanged prices first, including unconsumed ones. A surviving
        // sibling must never inherit the consumption of a deleted slice.
        let mut previous = BTreeMap::new();
        for (&key, bucket) in &prev_buckets {
            for slice in &bucket.slices {
                previous.insert((key.side() == Side::Sell, slice.price.to_bits()), slice);
            }
        }
        for (&key, bucket) in &mut new_buckets {
            for slice in &mut bucket.slices {
                if let Some(old) =
                    previous.remove(&(key.side() == Side::Sell, slice.price.to_bits()))
                {
                    slice.carry_from(old);
                }
            }
        }
        if clock_advanced {
            for (&key, bucket) in &mut new_buckets {
                let Some(prev) = prev_buckets.get(&key) else {
                    continue;
                };
                let mut unmatched: Vec<_> = prev
                    .slices
                    .iter()
                    .filter(|old| {
                        previous.contains_key(&(key.side() == Side::Sell, old.price.to_bits()))
                    })
                    .collect();
                for slice in bucket
                    .slices
                    .iter_mut()
                    .filter(|s| s.previous_price.is_none())
                {
                    if let Some(i) = unmatched.iter().position(|old| {
                        (model.implied_price_at(old.price, old_ts, pricing_ts) - slice.price).abs()
                            <= f64::EPSILON
                    }) {
                        slice.carry_from(unmatched.remove(i));
                    }
                }
                // Receipt time only approximates the backend clock. Constant-rate
                // projection preserves rank when the remaining counts agree.
                let remaining = bucket
                    .slices
                    .iter_mut()
                    .filter(|s| s.previous_price.is_none());
                if remaining.count() == unmatched.len() {
                    for (slice, old) in bucket
                        .slices
                        .iter_mut()
                        .filter(|s| s.previous_price.is_none())
                        .zip(unmatched)
                    {
                        slice.carry_from(old);
                    }
                }
            }
        }
        self.buckets = new_buckets;

        BookSnapshot {
            instrument: snapshot.instrument.clone(),
            timestamp: snapshot.timestamp,
            bids,
            asks,
            curves: None,
        }
    }

    // A full image establishes zero depth even beyond the last occupied price.
    pub(super) fn queue_depth(&self, book: &LevelBook, key: LevelKey, price: f64) -> Option<f64> {
        if book.awaiting_seed(key.side()) {
            return None;
        }
        let Some(bucket) = self.buckets.get(&key) else {
            return Some(0.0);
        };
        let mut skip = bucket.total_quantity - book.visible_quantity(key).unwrap_or_default();
        for slice in &bucket.slices {
            if slice.price == price {
                return Some((slice.quantity - skip.max(0.0)).max(0.0));
            }
            skip -= slice.quantity;
        }
        Some(0.0)
    }

    pub(super) fn refreshed_price(&self, key: LevelKey, previous: f64, projected: f64) -> f64 {
        let Some(bucket) = self.buckets.get(&key) else {
            return projected;
        };
        bucket
            .slices
            .iter()
            .find(|s| s.previous_price == Some(previous))
            .or_else(|| {
                bucket
                    .slices
                    .iter()
                    .find(|s| (s.price - projected).abs() <= f64::EPSILON)
            })
            .map_or(projected, |s| s.price)
    }

    /// LevelBook accounts for prints as a best-first prefix. Remove everything
    /// better than the print, but never spend excess volume on a worse slice.
    pub(super) fn print_depletion(
        &self,
        book: &LevelBook,
        key: LevelKey,
        model: PendleLobModel,
        print: f64,
        ts: Timestamp,
        size: f64,
    ) -> (f64, Option<f64>) {
        let Some(bucket) = self.buckets.get(&key) else {
            return (0.0, None);
        };
        let mut skip = bucket.total_quantity - book.visible_quantity(key).unwrap_or_default();
        let mut removed = 0.0;
        for slice in &bucket.slices {
            let visible = (slice.quantity - skip.max(0.0)).max(0.0);
            skip -= slice.quantity;
            let projected = model.implied_price_at(slice.price, self.pricing_timestamp(ts), ts);
            if slice.price == print || (projected - print).abs() <= f64::EPSILON {
                return (removed + size.min(visible), Some(slice.price));
            }
            if !limit_price_crosses_resting(key.side(), projected, print) {
                break;
            }
            removed += visible;
        }
        (removed, None)
    }

    /// Record aggressive or passive-crossing consumption against one exact slice.
    pub(super) fn aggress_slice(&mut self, key: LevelKey, real_price: f64, quantity: f64) {
        let Some(bucket) = self.buckets.get_mut(&key) else {
            return;
        };
        let target_bits = real_price.to_bits();
        if let Some(slice) = bucket
            .slices
            .iter_mut()
            .find(|s| s.price.to_bits() == target_bits)
        {
            slice.aggressed = (slice.aggressed + quantity).min(slice.quantity);
        }
    }

    /// Whether the real `accountingAsset` book itself has a bid at or above an
    /// ask (ignoring benign same-bucket APY rounding when `best_bid < best_ask`).
    pub(super) fn book_crosses_itself(&self, level_book: &LevelBook) -> bool {
        let best_bid = self.best_visible_real_price(Side::Buy, level_book);
        let best_ask = self.best_visible_real_price(Side::Sell, level_book);
        matches!((best_bid, best_ask), (Some(bid), Some(ask)) if bid >= ask)
    }

    fn best_visible_real_price(&self, side: Side, level_book: &LevelBook) -> Option<f64> {
        let iter: Box<dyn Iterator<Item = (&LevelKey, &PendleLobBucket)> + '_> = match side {
            Side::Buy => Box::new(self.buckets.iter().rev()),
            Side::Sell => Box::new(self.buckets.iter()),
        };
        for (&key, bucket) in iter {
            if key.side() != side {
                continue;
            }
            let Some(visible) = level_book.visible_quantity(key) else {
                continue;
            };
            if visible <= QTY_EPSILON {
                continue;
            }
            let mut traded_skip = (bucket.total_quantity - visible).max(0.0);
            for slice in &bucket.slices {
                let rem_visible = (slice.quantity - traded_skip).max(0.0);
                traded_skip = (traded_skip - slice.quantity).max(0.0);
                if rem_visible > QTY_EPSILON {
                    return Some(slice.price);
                }
            }
        }
        None
    }
}

fn map_side(
    model: PendleLobModel,
    side: Side,
    levels: &[FeedBookLevel],
    timestamp: Timestamp,
    buckets: &mut BTreeMap<LevelKey, PendleLobBucket>,
) -> Vec<FeedBookLevel> {
    let mut by_key: BTreeMap<LevelKey, BTreeMap<u64, (f64, f64)>> = BTreeMap::new();
    for level in levels {
        let qty = level.quantity();
        if qty <= QTY_EPSILON {
            continue;
        }
        let Some(key_price) = model.apy_key(level.price, timestamp) else {
            continue;
        };
        let key = LevelKey::new(side, key_price);
        let entry = by_key
            .entry(key)
            .or_default()
            .entry(level.price.to_bits())
            .or_insert((level.price, 0.0));
        entry.1 += qty;
    }

    let mut out = Vec::with_capacity(by_key.len());
    for (key, price_map) in &by_key {
        let mut slices: Vec<RealPriceSlice> = price_map
            .values()
            .map(|&(price, quantity)| RealPriceSlice {
                price,
                quantity,
                aggressed: 0.0,
                previous_price: None,
            })
            .collect();
        match side {
            Side::Buy => slices.sort_by(|a, b| b.price.total_cmp(&a.price)),
            Side::Sell => slices.sort_by(|a, b| a.price.total_cmp(&b.price)),
        }
        let total_quantity = slices.iter().map(|s| s.quantity).sum();
        buckets.insert(
            *key,
            PendleLobBucket {
                total_quantity,
                slices,
            },
        );
    }

    match side {
        Side::Buy => {
            for &key in by_key.keys().rev() {
                let qty = buckets[&key].total_quantity;
                out.push(BookLevel::new(key.price(), qty).into());
            }
        }
        Side::Sell => {
            for &key in by_key.keys() {
                let qty = buckets[&key].total_quantity;
                out.push(BookLevel::new(key.price(), qty).into());
            }
        }
    }
    out
}

impl OrderBookExchangeSimulator {
    /// Invalidate a `PENDLELOB` or `PENDLE` AMM book once simulated time
    /// reaches or passes maturity, even if no new snapshot arrives.
    pub(super) fn invalidate_if_pendle_expired(&mut self, timestamp: Timestamp) -> bool {
        let expired = match self.queue_model {
            QueueModel::PendleLob(model) => timestamp >= model.expiry_ns,
            QueueModel::PendleAmm(model) => timestamp >= model.expiry_ns,
            _ => false,
        };
        if !expired {
            return false;
        }
        self.level_book.invalidate();
        self.pendle_lob.clear();
        self.pendle_amm.clear();
        for order in self.live_orders.values_mut() {
            order.level_queue = Some(LevelQueuePosition::OutOfView);
        }
        true
    }

    /// Check whether a `post_only` order at real `accountingAsset` `limit_price`
    /// would cross any resting liquidity in the `PENDLELOB` book, checking each
    /// exact-price slice individually.
    pub(super) fn pendle_lob_crossed_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        let resting_side = opposite_side(taker_side);
        let mut simulated_only = false;
        let iter: Box<dyn Iterator<Item = (&LevelKey, &PendleLobBucket)> + '_> = match taker_side {
            Side::Buy => Box::new(self.pendle_lob.buckets.iter()),
            Side::Sell => Box::new(self.pendle_lob.buckets.iter().rev()),
        };
        for (&key, bucket) in iter {
            if key.side() != resting_side {
                continue;
            }
            let Some(visible) = self.level_book.visible_quantity(key) else {
                continue;
            };
            if visible <= QTY_EPSILON {
                continue;
            }
            let mut traded_skip = (bucket.total_quantity - visible).max(0.0);
            for slice in &bucket.slices {
                let rem_visible = (slice.quantity - traded_skip).max(0.0);
                traded_skip = (traded_skip - slice.quantity).max(0.0);
                if rem_visible <= QTY_EPSILON {
                    continue;
                }
                if !limit_price_crosses_resting(taker_side, limit_price, slice.price) {
                    break;
                }
                let rem_available = (rem_visible - slice.aggressed).max(0.0);
                if rem_available > QTY_EPSILON {
                    return Some(CrossedRealLiquidity::MarketData);
                }
                simulated_only = true;
            }
        }
        simulated_only.then_some(CrossedRealLiquidity::SimulatedOnly)
    }

    /// Find the opposite-side exact-price slice nearest `order_price` that
    /// actually crosses `order_price` in real `accountingAsset` terms, for
    /// passive crossing fills in `fill_level_crosses`.
    pub(super) fn pendle_lob_nearest_level_crossing(
        &self,
        side: Side,
        order_price: f64,
    ) -> Option<(LevelKey, Option<f64>, f64)> {
        let resting_side = opposite_side(side);
        let iter: Box<dyn Iterator<Item = (&LevelKey, &PendleLobBucket)> + '_> = match side {
            Side::Buy => Box::new(self.pendle_lob.buckets.iter()),
            Side::Sell => Box::new(self.pendle_lob.buckets.iter().rev()),
        };
        let mut nearest = None;
        for (&key, bucket) in iter {
            if key.side() != resting_side {
                continue;
            }
            let Some(visible) = self.level_book.visible_quantity(key) else {
                continue;
            };
            if visible <= QTY_EPSILON {
                continue;
            }
            let mut traded_skip = (bucket.total_quantity - visible).max(0.0);
            for slice in &bucket.slices {
                let rem_visible = (slice.quantity - traded_skip).max(0.0);
                traded_skip = (traded_skip - slice.quantity).max(0.0);
                let rem_available = (rem_visible - slice.aggressed).max(0.0);
                if rem_available <= QTY_EPSILON {
                    continue;
                }
                if limit_price_crosses_resting(side, order_price, slice.price) {
                    nearest = Some((key, Some(slice.price), rem_available));
                } else {
                    break;
                }
            }
        }
        nearest
    }

    /// Take the best available opposite-side `PENDLELOB` exact-price slice
    /// crossed by `limit_price`, returning `(filled_quantity, real_execution_price)`.
    pub(super) fn aggress_pendle_lob_level(
        &mut self,
        side: Side,
        limit_price: f64,
        remaining_size: f64,
    ) -> Option<(f64, f64)> {
        let resting_side = opposite_side(side);
        let iter: Box<dyn Iterator<Item = (&LevelKey, &PendleLobBucket)> + '_> = match side {
            Side::Buy => Box::new(self.pendle_lob.buckets.iter()),
            Side::Sell => Box::new(self.pendle_lob.buckets.iter().rev()),
        };
        let mut best = None;
        'outer: for (&key, bucket) in iter {
            if key.side() != resting_side {
                continue;
            }
            let Some(visible) = self.level_book.visible_quantity(key) else {
                continue;
            };
            if visible <= QTY_EPSILON {
                continue;
            }
            let mut traded_skip = (bucket.total_quantity - visible).max(0.0);
            for slice in &bucket.slices {
                let rem_visible = (slice.quantity - traded_skip).max(0.0);
                traded_skip = (traded_skip - slice.quantity).max(0.0);
                if !limit_price_crosses_resting(side, limit_price, slice.price) {
                    break;
                }
                let rem_available = (rem_visible - slice.aggressed).max(0.0);
                if rem_available > QTY_EPSILON {
                    best = Some((key, rem_available, slice.price));
                    break 'outer;
                }
            }
        }
        best.map(|(key, available, real_price)| {
            let quantity = available.min(remaining_size);
            self.level_book.aggress(key, quantity);
            self.pendle_lob.aggress_slice(key, real_price, quantity);
            (quantity, real_price)
        })
    }
}

/// Parse `<prefix><chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` into
/// `(kind, expiry_utc_seconds)` with no external date crate dependency.
pub(super) fn parse_pendle_instrument(
    prefix: &str,
    instrument: &str,
) -> Option<(PendleLobKind, u64)> {
    let rest = instrument.strip_prefix(prefix)?;
    let (chain_str, body) = rest.split_once('.')?;
    if chain_str.is_empty() || !chain_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (kind_str, after_kind) = body.split_once('_')?;
    let kind = match kind_str {
        "PT" => PendleLobKind::Pt,
        "YT" => PendleLobKind::Yt,
        _ => return None,
    };
    let (before_addr, addr6) = after_kind.rsplit_once('_')?;
    if addr6.len() != 6 || !addr6.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let (asset, date_str) = before_addr.rsplit_once('_')?;
    if asset.is_empty() {
        return None;
    }
    let expiry_s = parse_ddmmmyyyy_utc_seconds(date_str)?;
    Some((kind, expiry_s))
}

/// Parse `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` into
/// `(kind, expiry_utc_seconds)` with no external date crate dependency.
fn parse_instrument(instrument: &str) -> Option<(PendleLobKind, u64)> {
    parse_pendle_instrument("PENDLELOB.", instrument)
}

/// Convert `DDMMMYYYY` to `00:00:00 UTC` Unix seconds using Howard Hinnant's
/// civil-from-days inverse (`days_from_civil`).
fn parse_ddmmmyyyy_utc_seconds(raw: &str) -> Option<u64> {
    if raw.len() != 9 || !raw.is_ascii() {
        return None;
    }
    let day: u32 = raw[0..2].parse().ok()?;
    let month: u32 = match &raw[2..5] {
        "JAN" => 1,
        "FEB" => 2,
        "MAR" => 3,
        "APR" => 4,
        "MAY" => 5,
        "JUN" => 6,
        "JUL" => 7,
        "AUG" => 8,
        "SEP" => 9,
        "OCT" => 10,
        "NOV" => 11,
        "DEC" => 12,
        _ => return None,
    };
    let year: i64 = raw[5..9].parse().ok()?;
    if !(1970..=9999).contains(&year) || day == 0 {
        return None;
    }
    let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap {
                29
            } else {
                28
            }
        }
        _ => return None,
    };
    if day > max_day {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days_since_epoch = era * 146_097 + (doe as i64) - 719_468;
    u64::try_from(days_since_epoch).ok()?.checked_mul(86_400)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pendle_lob_expiry_and_kind_matching_utc_timestamps() {
        assert_eq!(
            parse_instrument("PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C"),
            Some((PendleLobKind::Pt, 1_801_094_400))
        );
        assert_eq!(
            parse_instrument("PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8"),
            Some((PendleLobKind::Yt, 1_799_884_800))
        );
        assert_eq!(
            parse_instrument("PENDLELOB.1.PT_REUSD_20MAY2027_081E16"),
            Some((PendleLobKind::Pt, 1_810_771_200))
        );
        assert_eq!(
            parse_instrument("PENDLELOB.1.PT_WETH_29FEB2028_ABCDEF"),
            Some((PendleLobKind::Pt, 1_835_395_200))
        );
        assert_eq!(
            parse_instrument("PENDLELOB.1.PT_WETH_29FEB2027_ABCDEF"),
            None
        );
        assert_eq!(
            parse_instrument("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"),
            None
        );
    }

    #[test]
    fn apy_key_stays_invariant_across_pendle_clock_refresh_and_preserves_monotonicity() {
        // Real timestamps and prices from the Monad sUSDe PENDLELOB fixture
        // across Pendle's ~3-minute backend clock refresh (+138.9 s).
        let pt_model = PendleLobModel::from_instrument(
            &InstrumentId::from("PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C"),
            LevelFeed::default(),
        )
        .unwrap();
        let yt_model = PendleLobModel::from_instrument(
            &InstrumentId::from("PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C"),
            LevelFeed::default(),
        )
        .unwrap();

        let t1: Timestamp = 1_797_428_032_000_000_000;
        let t2: Timestamp = 1_797_428_170_920_000_000;

        let bid_t1 = pt_model.apy_key(0.994_179_737_792_323, t1).unwrap();
        let bid_t2 = pt_model.apy_key(0.994_180_022_700_931, t2).unwrap();
        assert_eq!(
            bid_t1.to_bits(),
            bid_t2.to_bits(),
            "same resting 5.149% APY PT bid must map to the exact same key after time decay"
        );

        let ask_t1 = pt_model.apy_key(0.994_597_191_936_952, t1).unwrap();
        let ask_t2 = pt_model.apy_key(0.994_597_456_466_263, t2).unwrap();
        assert_eq!(
            ask_t1.to_bits(),
            ask_t2.to_bits(),
            "same resting 4.770% APY PT ask must map to the exact same key after time decay"
        );
        assert!(bid_t1 < ask_t1, "PT bid key must stay strictly below PT ask key");

        let yt_bid_t1 = yt_model.apy_key(1.0 - 0.994_597_191_936_952, t1).unwrap();
        let yt_bid_t2 = yt_model.apy_key(1.0 - 0.994_597_456_466_263, t2).unwrap();
        let yt_ask_t1 = yt_model.apy_key(1.0 - 0.994_179_737_792_323, t1).unwrap();
        assert_eq!(yt_bid_t1.to_bits(), yt_bid_t2.to_bits());
        assert!(yt_bid_t1 < yt_ask_t1, "YT bid key must stay strictly below YT ask key");

        // At expiry, apy_key returns None.
        assert_eq!(pt_model.apy_key(0.999, pt_model.expiry_ns), None);
    }
}
