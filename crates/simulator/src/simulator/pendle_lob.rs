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
//! (`0.001%` = `1e-5` APY at `precision_decimal = 3`) via a strictly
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
    LevelBook, LevelFeed, LevelKey, LevelQueuePosition, OrderBookExchangeSimulator, QueueModel,
};
use crate::util::{QTY_EPSILON, limit_price_crosses_resting, opposite_side, side_rank};
use monte_core::{BookLevel, InstrumentId, Side, Timestamp};
use monte_engine::BookSnapshot;
use monte_feed::FeedBookLevel;
use std::{collections::BTreeMap, ops::RangeInclusive};

/// Seconds per Pendle 365-day year (`MarketMathCore.IMPLIED_RATE_TIME`), in ns.
const YEAR_NS: f64 = 365.0 * 86_400.0 * 1_000_000_000.0;
/// The `precision_decimal` a recording uses when its definition names none.
const DEFAULT_PRECISION_DECIMAL: u8 = 3;
/// Grid most makers choose their rate on: `0.001%` APY, whatever the precision
/// of the recorded book.
const APY_GRID_SCALE: f64 = 100_000.0;
/// How long Pendle can keep serving the price it computed for a level. Its
/// cache was refreshed every 180 s on 16 December 2026.
const MAX_PRICE_AGE_NS: Timestamp = 200 * 1_000_000_000;
/// Time between two refreshes of that cache.
const REFRESH_NS: Timestamp = 180 * 1_000_000_000;
/// Margin for an image priced before we received the previous one.
const IMAGE_DELAY_NS: Timestamp = 10 * 1_000_000_000;
/// How far apart Pendle can price two levels of one image. It prices a large
/// book in batches, up to 2 s apart on 24 and 25 December 2026.
const PRICING_SPREAD_NS: Timestamp = 2 * 1_000_000_000;
/// How long Pendle can keep sending a level without a trade that filled it. Of
/// 7 fills on 24 December 2026, the slowest showed 21 s after its block.
const BOOK_LAG_NS: Timestamp = 30 * 1_000_000_000;
/// How long after its block a print without a block time can arrive.
pub(super) const PRINT_DELAY_NS: Timestamp = 10 * 1_000_000_000;
/// Coarsest raw token unit. The contract settles whole units, so a price
/// computed from a small quantity can miss its implied rate by a few of them.
const TOKEN_UNIT: f64 = 1e-6;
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

/// Whether a `PENDLELOB` market's token decimals are explicitly known from its
/// recorded `market_definition` or inferred from observed quantities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenDecimals {
    /// Explicit `pt_decimals` from `market_definition`.
    Configured(u8),
    /// Fallback heuristic (`Some(true)` = 6 decimals, `Some(false)` = finer,
    /// `None` = not yet observed) used only when `pt_decimals` is unavailable.
    Inferred(Option<bool>),
}

/// Static parameters for one `PENDLELOB` simulator instance, parsed from its
/// canonical `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PendleLobModel {
    pub(super) kind: PendleLobKind,
    pub(super) expiry_ns: Timestamp,
    pub(super) feed: LevelFeed,
    decimals: TokenDecimals,
    /// Pendle shows one level per `10^-precision_decimal` percent of APY.
    precision_decimal: u8,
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
            decimals: TokenDecimals::Inferred(None),
            precision_decimal: DEFAULT_PRECISION_DECIMAL,
        })
    }

    /// Set the width of a displayed level from
    /// `market_definition.precision_decimal`.
    pub(super) fn set_precision_decimal(&mut self, precision_decimal: u8) {
        self.precision_decimal = precision_decimal;
    }

    /// Displayed levels per `1.0` of implied APY.
    fn bucket_scale(self) -> f64 {
        10f64.powi(i32::from(self.precision_decimal) + 2)
    }

    /// Pin the market's token decimals from `market_definition.pt_decimals`,
    /// disabling quantity-based inference.
    pub(super) fn set_pt_decimals(&mut self, pt_decimals: u8) {
        self.decimals = TokenDecimals::Configured(pt_decimals);
    }

    /// Learn the token's decimals from quantities the venue sent when
    /// `pt_decimals` was not configured from `market_definition`.
    pub(super) fn observe_quantities(&mut self, quantities: impl Iterator<Item = f64>) {
        let TokenDecimals::Inferred(six_decimals) = &mut self.decimals else {
            return;
        };
        for quantity in quantities {
            let units = quantity / TOKEN_UNIT;
            let off = (units - units.round()).abs();
            if !(units < 1e14) || *six_decimals == Some(false) {
                continue;
            }
            if off > 1e-6 + 4.0 * f64::EPSILON * units {
                *six_decimals = Some(false);
            } else if units.round() % 1_000.0 != 0.0 {
                // A round quantity fits both.
                *six_decimals = Some(true);
            }
        }
    }

    /// Raw token units per `1.0` token when whole-unit settlement fits in `f64`
    /// (`pt_decimals <= 8`, e.g. `1e6` for 6-decimal tokens, or inferred 6
    /// decimals). `None` for 18-decimal tokens, whose smallest units are below
    /// `f64` precision.
    pub(super) fn units_per_token(self) -> Option<f64> {
        match self.decimals {
            TokenDecimals::Configured(decimals) if decimals <= 8 => {
                Some(10f64.powi(i32::from(decimals)))
            }
            TokenDecimals::Configured(_) => None,
            TokenDecimals::Inferred(Some(true)) => Some(1.0 / TOKEN_UNIT),
            TokenDecimals::Inferred(_) => None,
        }
    }

    /// Whether amounts settle in whole representable token units.
    pub(super) fn settles_in_token_units(self) -> bool {
        self.units_per_token().is_some()
    }

    /// Whether makers on `side` buy PT, and so are filled as rates rise.
    pub(super) fn buys_pt(self, side: Side) -> bool {
        (self.kind == PendleLobKind::Pt) == (side == Side::Buy)
    }

    /// Most a price can move over `slack` before `timestamp`.
    pub(super) fn drift(self, price: f64, timestamp: Timestamp, slack: Timestamp) -> f64 {
        (self.implied_price_at(price, timestamp.saturating_sub(slack), timestamp) - price).abs()
    }

    /// How far one whole token unit can move a price settled or displayed for
    /// `quantity`.
    ///
    /// Pendle sizes a YT order by dividing its proceeds by the YT price, so one
    /// unit lost on the proceeds is `1 / YT price` units of size. That matters
    /// with 6 decimals. Neither a print nor a level tells whether its makers
    /// traded PT or YT.
    fn unit_error(self, price: f64, quantity: f64) -> f64 {
        let yt_price = match self.kind {
            PendleLobKind::Pt => 1.0 - price,
            PendleLobKind::Yt => price,
        };
        match self.units_per_token() {
            Some(units_per_token) => (1.0 / units_per_token) / yt_price / quantity,
            None => TOKEN_UNIT / quantity,
        }
    }

    /// How far rounding to whole tokens can move the price of a fill.
    pub(super) fn settlement_error(self, price: f64, size: f64) -> f64 {
        2.0 * self.unit_error(price, size) + f64::EPSILON
    }

    /// Map a real `accountingAsset` price at `timestamp` onto its time-invariant
    /// canonical APY key in `(0, 1)`, monotonically non-decreasing with `price`
    /// on both `PT` and `YT`. Returns `None` at or past expiry or for prices
    /// outside `(0, 1)`. Extreme implied APYs near maturity saturate to the
    /// monotonic boundaries of `(0, 1)` instead of dropping out of order.
    ///
    /// Buckets round the way Pendle labels a level: its rate rounded up where
    /// makers buy PT, down where they sell it. `error` is how far `price` can
    /// be from the exact one.
    pub(super) fn apy_key(
        self,
        side: Side,
        price: f64,
        timestamp: Timestamp,
        error: f64,
    ) -> Option<f64> {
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
        let scaled = apy * self.bucket_scale();
        if !scaled.is_finite() {
            return Some(match self.kind {
                PendleLobKind::Pt => MIN_SATURATED_KEY,
                PendleLobKind::Yt => MAX_SATURATED_KEY,
            });
        }
        let error = (error / pt_price / years * (1.0 + apy) * self.bucket_scale() + 1e-6).min(0.5);
        let bucket = if self.buys_pt(side) {
            (scaled - error).ceil()
        } else {
            (scaled + error).floor()
        };
        let apy_q = bucket.max(1.0) / self.bucket_scale();
        let key = match self.kind {
            PendleLobKind::Pt => (1.0 / (1.0 + apy_q)).clamp(MIN_SATURATED_KEY, MAX_SATURATED_KEY),
            PendleLobKind::Yt => {
                (apy_q / (1.0 + apy_q)).clamp(MIN_SATURATED_KEY, MAX_SATURATED_KEY)
            }
        };
        (key > 0.0 && key < 1.0 && key.is_finite()).then_some(key)
    }

    /// The rate of an [`Self::apy_key`], as Pendle labels the level.
    pub(super) fn key_apy(self, key: f64) -> f64 {
        match self.kind {
            PendleLobKind::Pt => 1.0 / key - 1.0,
            PendleLobKind::Yt => key / (1.0 - key),
        }
    }

    /// Whether a level Pendle labels `apy` holds orders in `range`. The label is
    /// rounded up where makers buy PT and down where they sell it, so an order
    /// right at the edge can show up to one bucket past it. Large makers quote
    /// there.
    pub(super) fn label_in_range(self, side: Side, apy: f64, range: &RangeInclusive<f64>) -> bool {
        const NOISE: f64 = 1e-9;
        let (below, above) = if self.buys_pt(side) {
            (NOISE, 1.0 / self.bucket_scale() + NOISE)
        } else {
            (1.0 / self.bucket_scale() + NOISE, NOISE)
        };
        (range.start() - below..=range.end() + above).contains(&apy)
    }

    /// The `PT` price of an implied APY.
    pub(super) fn pt_price(self, apy: f64, timestamp: Timestamp) -> f64 {
        let years = self.expiry_ns.saturating_sub(timestamp) as f64 / YEAR_NS;
        libm::exp(-libm::log1p(apy) * years)
    }

    /// The `PT` price and implied APY of `price`, or `None` where it has none.
    pub(super) fn pt_price_and_apy(self, price: f64, timestamp: Timestamp) -> Option<(f64, f64)> {
        let pt_price = match self.kind {
            PendleLobKind::Pt => price,
            PendleLobKind::Yt => 1.0 - price,
        };
        if timestamp >= self.expiry_ns || !(pt_price > 0.0 && pt_price < 1.0) {
            return None;
        }
        let years = (self.expiry_ns - timestamp) as f64 / YEAR_NS;
        Some((pt_price, libm::expm1(-libm::log(pt_price) / years)))
    }

    /// Monotonic queue key for any positive strategy order price, including
    /// prices at or above par (`>= 1.0`, mapped to `1.0` strictly above every
    /// `(0, 1)` book key) so out-of-range quotes never invert queue ordering.
    pub(super) fn order_queue_key(self, side: Side, price: f64, timestamp: Timestamp) -> f64 {
        if price >= 1.0 {
            return 1.0;
        }
        self.apy_key(side, price, timestamp, 0.0).unwrap_or(0.0)
    }

    /// Project a resting order's submitted `accountingAsset` price from its
    /// submission pricing clock (`from_ts`) to `to_ts` at constant implied APY.
    ///
    /// Returns `price` verbatim when `from_ts == to_ts`, at/past maturity, or
    /// for out-of-range prices.
    pub(super) fn implied_price_at(self, price: f64, from_ts: Timestamp, to_ts: Timestamp) -> f64 {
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
#[derive(Clone, Debug, PartialEq)]
struct RealPriceSlice {
    previous_price: Option<f64>,
    /// The price this bucket's level had in the last image, where the two do
    /// not show the same makers. Our order keeps its place in the level.
    replaces: Option<f64>,
    price: f64,
    /// When Pendle priced this level. Levels of one image can differ.
    clock: Timestamp,
    /// How much earlier than `clock` it may have been priced.
    slack: Timestamp,
    quantity: f64,
    aggressed: f64,
    /// Trades that took from `quantity` and that no image has shown yet: their
    /// block time and what they took, oldest first.
    trades: Vec<(Timestamp, f64)>,
}

/// An on-chain print matched to the resting price it filled.
#[derive(Clone, Copy, Debug)]
pub(super) struct PendlePrint {
    pub(super) key: f64,
    /// The resting price at the block, without settlement rounding.
    pub(super) price: f64,
    pub(super) timestamp: Timestamp,
    /// Displayed price of the public slice that was filled.
    pub(super) slice: Option<f64>,
    /// How far rounding can put `price` from the maker's.
    pub(super) error: f64,
}

/// Where one of our orders rests in the public book.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct PendleRest {
    /// Our price as displayed at `clock`, which fixes our implied rate.
    pub(super) price: f64,
    pub(super) clock: Timestamp,
    pub(super) slack: Timestamp,
    pub(super) key: f64,
}

impl RealPriceSlice {
    /// Whether `level` repeats this price. Pendle sends a price as a ratio of
    /// two whole amounts, so a new quantity alone can move its last digits, and
    /// more with 6 decimals. Near maturity a wider margin would take a refreshed
    /// price for the old one of a close level.
    fn still_shown_by(&self, level: &FeedBookLevel, model: PendleLobModel) -> bool {
        let off = (level.price - self.price).abs();
        off <= f64::EPSILON
            || (model.settles_in_token_units()
                && off
                    <= model.unit_error(self.price, self.quantity)
                        + model.unit_error(level.price, level.quantity())
                && off <= model.drift(self.price, self.clock, REFRESH_NS / 3))
    }

    /// Whether `level` shows that this price was not computed again. With 6
    /// decimals, a small quantity rounds its price by more than a refresh moves
    /// it. It then also fits other levels of a refreshed image, and tells
    /// nothing unless its price is the same.
    fn proves_repeat(&self, level: &FeedBookLevel, model: PendleLobModel) -> bool {
        (level.price - self.price).abs() <= f64::EPSILON
            || (self.still_shown_by(level, model) && !self.rounding_hides_refresh(level, model))
    }

    fn rounding_hides_refresh(&self, level: &FeedBookLevel, model: PendleLobModel) -> bool {
        let rounding = model.unit_error(self.price, self.quantity)
            + model.unit_error(level.price, level.quantity());
        model.settles_in_token_units()
            && rounding > model.drift(self.price, self.clock, REFRESH_NS / 3)
    }

    /// Whether an order resting at `rest` has the rate this level shows. With 6
    /// decimals the shown price is rounded.
    fn shows_rate_of(&self, rest: PendleRest, model: PendleLobModel) -> bool {
        let rounding = if model.settles_in_token_units() {
            model.unit_error(self.price, self.quantity)
        } else {
            0.0
        };
        self.distance_to(rest, model) <= rounding + f64::EPSILON
    }

    fn distance_to(&self, rest: PendleRest, model: PendleLobModel) -> f64 {
        (model.implied_price_at(rest.price, rest.clock, self.clock) - self.price).abs()
    }

    /// Whether `old` shows the same makers, repriced at constant implied rate.
    fn reprices(&self, old: &Self, model: PendleLobModel) -> bool {
        let at = |clock| model.implied_price_at(old.price, clock, self.clock);
        let earliest = at(old.clock.saturating_sub(old.slack + PRICING_SPREAD_NS));
        let drift = (at(old.clock) - earliest).abs()
            + model.drift(self.price, self.clock, self.slack + PRICING_SPREAD_NS);
        let rounding = model.unit_error(old.price, old.quantity)
            + model.unit_error(self.price, self.quantity)
            + f64::EPSILON;
        (at(old.clock) - self.price).abs() <= drift + rounding
    }

    /// Whether this level can belong to the bucket `key` of `old`, in an image
    /// received at `received`. Pendle may have priced it with the cached image.
    /// With the same quantity, it may also have priced it alone since then.
    fn fits_bucket(
        &self,
        key: LevelKey,
        old: &Self,
        received: Timestamp,
        model: PendleLobModel,
    ) -> bool {
        let at = |clock| {
            let error = model.unit_error(self.price, self.quantity)
                + model.drift(self.price, clock, PRICING_SPREAD_NS);
            model.apy_key(key.side(), self.price, clock, error)
        };
        let same_quantity = (self.quantity - old.quantity).abs() <= QTY_EPSILON;
        let latest = if same_quantity { received } else { self.clock };
        let earliest = old.clock.min(self.clock.saturating_sub(self.slack));
        let (Some(a), Some(b)) = (at(latest), at(earliest)) else {
            return false;
        };
        (a.min(b)..=a.max(b)).contains(&key.price())
    }

    fn carry_from(&mut self, old: &Self) {
        self.previous_price = Some(old.price);
        self.aggressed = old.aggressed.min(self.quantity);
        // Pendle can send a level again before it shows a trade. A drop shows
        // the oldest trades, even if it is smaller: other makers joined.
        let mut dropped = old.quantity - self.quantity;
        self.trades = old.trades.clone();
        self.trades.retain(|&(_, quantity)| {
            let shown = dropped > QTY_EPSILON;
            dropped -= quantity;
            !shown
        });
    }

    /// What trades took that no image has shown yet.
    fn traded(&self) -> f64 {
        self.trades.iter().map(|(_, quantity)| quantity).sum()
    }
}

/// Exact-price depth slices sharing one APY `LevelKey`, ordered best-to-worst
/// real price (descending for bids, ascending for asks).
#[derive(Clone, Debug, Default)]
struct PendleLobBucket {
    total_quantity: f64,
    slices: Vec<RealPriceSlice>,
}

impl PendleLobBucket {
    /// The price of each slice and what is left of it, best first: `visible` is
    /// what trades left of the bucket, and our IOCs took from single slices.
    fn available(&self, visible: f64) -> impl Iterator<Item = (f64, f64)> + '_ {
        self.untraded(visible)
            .map(|(slice, left)| (slice.price, (left - slice.aggressed).max(0.0)))
    }

    /// Each price with what real trades left of it when `visible` is left of
    /// the whole bucket.
    fn untraded(&self, visible: f64) -> impl Iterator<Item = (&RealPriceSlice, f64)> + '_ {
        let mut traded = (self.total_quantity - visible).max(0.0);
        self.slices.iter().map(move |slice| {
            let left = (slice.quantity - traded).max(0.0);
            traded = (traded - slice.quantity).max(0.0);
            (slice, left)
        })
    }
}

/// When Pendle priced the levels of one side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PricingClock {
    timestamp: Timestamp,
    /// How much earlier than `timestamp` it may have been.
    slack: Timestamp,
}

/// Live per-simulator state for `PENDLELOB`: cached Socket.IO pricing clocks and
/// exact-price slices per APY bucket.
#[derive(Clone, Debug, Default)]
pub(super) struct PendleLobState {
    /// Bids, then asks. Pendle caches the two sides separately.
    clocks: [Option<PricingClock>; 2],
    last_image_ts: Option<Timestamp>,
    buckets: BTreeMap<LevelKey, PendleLobBucket>,
}

impl PendleLobState {
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    /// Pricing clock to invert resting order prices submitted against the
    /// currently displayed Socket.IO snapshot.
    pub(super) fn pricing_timestamp(&self, side: Side, fallback: Timestamp) -> Timestamp {
        self.pricing_clock(side, fallback).timestamp
    }

    fn pricing_clock(&self, side: Side, fallback: Timestamp) -> PricingClock {
        let own = side_rank(side) as usize;
        self.clocks[own]
            .or(self.clocks[1 - own])
            .unwrap_or(PricingClock {
                timestamp: fallback,
                slack: 0,
            })
    }

    /// Whether one side of an image repeats cached prices, as `repeats` tells
    /// for two levels. A quantity change can replace most of the depth without
    /// a new price.
    fn repeats_prices(
        &self,
        side: Side,
        levels: &[FeedBookLevel],
        repeats: impl Fn(&RealPriceSlice, &FeedBookLevel) -> bool,
    ) -> bool {
        let shown = |slice: &RealPriceSlice| {
            levels
                .iter()
                .any(|l| l.quantity() > QTY_EPSILON && repeats(slice, l))
        };
        let old = || {
            self.buckets
                .iter()
                .filter(move |(key, _)| key.side() == side)
                .flat_map(|(_, bucket)| &bucket.slices)
        };
        let old_total: f64 = old().map(|s| s.quantity).sum();
        let old_kept: f64 = old().filter(|s| shown(s)).map(|s| s.quantity).sum();
        let new_total: f64 = levels.iter().map(FeedBookLevel::quantity).sum();
        let new_kept: f64 = levels
            .iter()
            .filter(|l| l.quantity() > QTY_EPSILON && old().any(|s| repeats(s, l)))
            .map(FeedBookLevel::quantity)
            .sum();
        (old_total > QTY_EPSILON && old_kept >= 0.05 * old_total)
            || (new_kept > QTY_EPSILON && new_kept >= 0.05 * new_total)
    }

    /// Advance each side's pricing clock only when its raw prices shift rather
    /// than repeat cached values. Returns which sides, bids then asks, repeat.
    fn update_clocks(
        &mut self,
        model: PendleLobModel,
        snapshot: &BookSnapshot,
        slack: Timestamp,
    ) -> [bool; 2] {
        let received = snapshot.timestamp;
        let sides = [&snapshot.bids, &snapshot.asks];
        let cached = [Side::Buy, Side::Sell].map(|side| {
            let i = side_rank(side) as usize;
            self.clocks[i].filter(|_| {
                self.repeats_prices(side, sides[i], |old, new| old.proves_repeat(new, model))
            })
        });
        // Small levels can hide whether an image is refreshed. It can then be
        // older than the last one we received.
        let slacks = [Side::Buy, Side::Sell].map(|side| {
            let i = side_rank(side) as usize;
            let hidden = cached[i].is_none()
                && self.repeats_prices(side, sides[i], |old, new| old.still_shown_by(new, model));
            if hidden { MAX_PRICE_AGE_NS } else { slack }
        });
        let infer = |levels: &[&[FeedBookLevel]], slack, cached: Option<PricingClock>| {
            infer_clock(model, levels, received, slack, cached.map(|c| c.timestamp)).map(
                |timestamp| PricingClock {
                    timestamp,
                    slack: 0,
                },
            )
        };
        let mut own = [None; 2];
        for i in 0..2 {
            if cached[i].is_none() {
                own[i] = infer(&[sides[i].as_slice()], slacks[i], cached[1 - i]);
            }
        }
        let slack = slacks[0].max(slacks[1]);
        let shared = own[0]
            .or(own[1])
            .or_else(|| infer(&sides.map(Vec::as_slice), slack, None))
            .unwrap_or(PricingClock {
                timestamp: received,
                slack,
            });
        for i in 0..2 {
            self.clocks[i] = Some(cached[i].or(own[i]).unwrap_or(shared));
        }
        cached.map(|clock| clock.is_some())
    }

    /// Project a raw `accountingAsset` snapshot into APY-keyed levels, keeping
    /// exact-price slices per bucket and preserving consumed liquidity across
    /// both repeated cached snapshots and Pendle clock refreshes.
    pub(super) fn map_snapshot(
        &mut self,
        model: PendleLobModel,
        snapshot: &BookSnapshot,
    ) -> BookSnapshot {
        let slack = self.last_image_ts.map_or(MAX_PRICE_AGE_NS, |last| {
            (snapshot.timestamp.saturating_sub(last) + IMAGE_DELAY_NS).min(MAX_PRICE_AGE_NS)
        });
        let repeats = self.update_clocks(model, snapshot, slack);
        self.last_image_ts = Some(snapshot.timestamp);
        let prev_buckets = std::mem::take(&mut self.buckets);
        // Reserve unchanged prices first, including unconsumed ones. A surviving
        // sibling must never inherit the consumption of a deleted slice.
        let mut previous: BTreeMap<_, _> = prev_buckets
            .iter()
            .flat_map(|(key, bucket)| {
                bucket.slices.iter().map(move |slice| {
                    (
                        (key.side() == Side::Sell, slice.price.to_bits()),
                        (*key, slice.clone()),
                    )
                })
            })
            .collect();

        let mut new_buckets = BTreeMap::new();
        let clocks = self.clocks.map(Option::unwrap);
        let mut map = |side, levels: &[FeedBookLevel]| {
            map_side(
                model,
                side,
                levels,
                clocks[side_rank(side) as usize],
                repeats[side_rank(side) as usize],
                (snapshot.timestamp, slack),
                &mut previous,
                &mut new_buckets,
            )
        };
        let bids = map(Side::Buy, &snapshot.bids);
        let asks = map(Side::Sell, &snapshot.asks);

        // Follow each repriced level at constant implied rate. An unchanged
        // quantity is the stronger evidence, so match those first.
        for same_quantity in [true, false] {
            for (&key, bucket) in &mut new_buckets {
                for slice in bucket
                    .slices
                    .iter_mut()
                    .filter(|s| s.previous_price.is_none())
                {
                    let side = key.side() == Side::Sell;
                    let distance = |old: &RealPriceSlice| {
                        (model.implied_price_at(old.price, old.clock, slice.clock) - slice.price)
                            .abs()
                    };
                    let nearest = previous
                        .range((side, 0)..=(side, u64::MAX))
                        .filter(|(_, (_, old))| {
                            (!same_quantity || old.quantity == slice.quantity)
                                && slice.reprices(old, model)
                        })
                        .min_by(|(_, (_, a)), (_, (_, b))| distance(a).total_cmp(&distance(b)))
                        .map(|(&id, _)| id);
                    if let Some((_, old)) = nearest.and_then(|id| previous.remove(&id)) {
                        slice.carry_from(&old);
                    }
                }
            }
        }
        if repeats == [false; 2] {
            for (&key, bucket) in &mut new_buckets {
                // Constant-rate projection preserves rank when the remaining
                // counts agree.
                let mut unmatched: Vec<_> = previous
                    .values()
                    .filter(|(old_key, _)| *old_key == key)
                    .map(|(_, old)| old.clone())
                    .collect();
                if key.side() == Side::Buy {
                    unmatched.reverse();
                }
                let remaining = bucket
                    .slices
                    .iter()
                    .filter(|s| s.previous_price.is_none())
                    .count();
                if remaining == unmatched.len() {
                    for (slice, old) in bucket
                        .slices
                        .iter_mut()
                        .filter(|s| s.previous_price.is_none())
                        .zip(&unmatched)
                    {
                        slice.carry_from(old);
                    }
                }
            }
        }
        // Pendle shows one level per bucket, at the average price of its makers.
        // That average moves when one joins or leaves. Our order keeps its place
        // even though the makers, and so what we took from them, may be new.
        for (old_key, old) in previous.values() {
            let side = old_key.side();
            let nearest = (new_buckets.iter_mut())
                .filter(|(key, _)| key.side() == side)
                .flat_map(|(key, bucket)| bucket.slices.iter_mut().map(move |s| (key, s)))
                .filter(|(_, s)| s.previous_price.is_none() && s.replaces.is_none())
                .filter(|(key, s)| {
                    *key == old_key || s.fits_bucket(*old_key, old, snapshot.timestamp, model)
                })
                .min_by(|(_, a), (_, b)| {
                    let off = |s: &RealPriceSlice| (s.price - old.price).abs();
                    off(a).total_cmp(&off(b))
                });
            if let Some((_, slice)) = nearest {
                slice.replaces = Some(old.price);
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

    /// Remember what a print of block time `block` took from each level of the
    /// last image, best price first. A print can arrive long after the images
    /// that show it, so its block time tells how long to remember it.
    pub(super) fn note_trade(&mut self, book: &LevelBook, block: Timestamp) {
        for (&key, bucket) in &mut self.buckets {
            let visible = book.visible_quantity(key).unwrap_or_default();
            let known: f64 = bucket.slices.iter().map(RealPriceSlice::traded).sum();
            let mut taken = bucket.total_quantity - visible - known;
            for slice in &mut bucket.slices {
                if taken <= QTY_EPSILON {
                    break;
                }
                let quantity = taken.min(slice.quantity - slice.traded());
                if quantity > 0.0 {
                    slice.trades.push((block, quantity));
                    slice.trades.sort_by_key(|&(at, _)| at);
                    taken -= quantity;
                }
            }
        }
    }

    /// Forget the trades that an image received at `now` must show.
    pub(super) fn forget_shown_trades(&mut self, now: Timestamp) {
        for slice in self.buckets.values_mut().flat_map(|b| &mut b.slices) {
            slice
                .trades
                .retain(|&(at, _)| now.saturating_sub(at) <= BOOK_LAG_NS);
        }
    }

    /// Trades that the last image does not show yet: the level, their last
    /// block time and what they took.
    pub(super) fn unshown_trades(&self) -> impl Iterator<Item = (LevelKey, Timestamp, f64)> {
        self.buckets.iter().filter_map(|(&key, bucket)| {
            let traded: f64 = bucket.slices.iter().map(RealPriceSlice::traded).sum();
            let trades = bucket.slices.iter().flat_map(|s| &s.trades);
            let at = trades.map(|&(at, _)| at).max()?;
            (traded > QTY_EPSILON).then_some((key, at, traded))
        })
    }

    /// Real quantity ahead of an order joining at `rest`. A full image
    /// establishes zero depth even beyond the last occupied price.
    ///
    /// A displayed level can average makers at several rates of one bucket.
    /// Only a price better than that average goes ahead of it.
    pub(super) fn queue_depth(
        &self,
        book: &LevelBook,
        model: PendleLobModel,
        side: Side,
        rest: PendleRest,
    ) -> Option<f64> {
        if book.awaiting_seed(side) {
            return None;
        }
        let key = LevelKey::new(side, rest.key);
        let Some(bucket) = self.buckets.get(&key) else {
            return Some(0.0);
        };
        let mut skip = bucket.total_quantity - book.visible_quantity(key).unwrap_or_default();
        let mut ahead = 0.0;
        for slice in &bucket.slices {
            let ours = model.implied_price_at(rest.price, rest.clock, slice.clock);
            let same = rest.price == slice.price || slice.shows_rate_of(rest, model);
            if !same && limit_price_crosses_resting(opposite_side(side), slice.price, ours) {
                break;
            }
            ahead = (slice.quantity - skip.max(0.0)).max(0.0);
            skip -= slice.quantity;
        }
        Some(ahead)
    }

    /// Where an order submitted at a displayed price rests. A public level at
    /// that price fixes its implied rate.
    pub(super) fn join(
        &self,
        model: PendleLobModel,
        side: Side,
        price: f64,
        timestamp: Timestamp,
    ) -> PendleRest {
        if let Some(rest) = self.find_slice(side, |_, s| s.price == price) {
            return rest;
        }
        let clock = self.pricing_clock(side, timestamp);
        PendleRest {
            price,
            clock: clock.timestamp,
            slack: clock.slack,
            key: model.order_queue_key(side, price, clock.timestamp),
        }
    }

    /// The public level whose queue an order resting at `rate` joins. With 6
    /// decimals it can show a slightly different price, but in the same bucket:
    /// a tiny level is rounded by more than the gap to better prices.
    pub(super) fn level_of(
        &self,
        model: PendleLobModel,
        side: Side,
        rate: PendleRest,
    ) -> PendleRest {
        self.find_slice(side, |_, s| s.price == rate.price)
            .or_else(|| self.find_rate(model, side, rate))
            .unwrap_or(rate)
    }

    /// Whether `level` can stand for the uncertain `rate` of an order: not when
    /// the two differ by more than the age of our price explains. A small
    /// level's price is rounded by far more.
    pub(super) fn refines(model: PendleLobModel, rate: PendleRest, level: PendleRest) -> bool {
        let ours = model.implied_price_at(rate.price, rate.clock, level.clock);
        rate.slack > 0
            && level.slack <= rate.slack
            && (level.price - ours).abs()
                <= model.drift(ours, level.clock, rate.slack) + f64::EPSILON
    }

    /// Follow an order's level across an image: repriced, unchanged, newly
    /// shown at the rate where our order already rests, or with other makers.
    pub(super) fn follow(
        &self,
        model: PendleLobModel,
        side: Side,
        rest: PendleRest,
    ) -> Option<PendleRest> {
        self.find_slice(side, |_, s| s.previous_price == Some(rest.price))
            .or_else(|| self.find_rate(model, side, rest))
            .or_else(|| self.find_slice(side, |_, s| s.replaces == Some(rest.price)))
    }

    /// The public level that shows the rate of `rest`.
    fn find_rate(&self, model: PendleLobModel, side: Side, rest: PendleRest) -> Option<PendleRest> {
        self.find_slice(side, |_, s| s.distance_to(rest, model) <= f64::EPSILON)
            .or_else(|| {
                self.find_slice(side, |key, s| {
                    key == rest.key && s.shows_rate_of(rest, model)
                })
            })
    }

    fn find_slice(
        &self,
        side: Side,
        matches: impl Fn(f64, &RealPriceSlice) -> bool,
    ) -> Option<PendleRest> {
        self.buckets
            .iter()
            .filter(|(key, _)| key.side() == side)
            .find_map(|(key, bucket)| {
                let slice = bucket.slices.iter().find(|s| matches(key.price(), s))?;
                Some(PendleRest {
                    price: slice.price,
                    clock: slice.clock,
                    slack: slice.slack,
                    key: key.price(),
                })
            })
    }

    /// Match a print to the public slice it filled. Settlement rounding and
    /// the unknown age of a displayed price keep the two from being equal, and
    /// a level can average several makers of its bucket. Returns how far the
    /// displayed price was from the print.
    ///
    /// The maker held at least the `size` it filled. A smaller level does not
    /// show that maker, so the wide rounding of its own price does not count:
    /// a level of 0.01 token would otherwise claim any print near it.
    pub(super) fn match_print(
        &self,
        model: PendleLobModel,
        side: Side,
        print: PendlePrint,
        size: f64,
    ) -> Option<(f64, PendlePrint)> {
        self.buckets
            .iter()
            .filter(|(key, _)| key.side() == side)
            .flat_map(|(key, bucket)| bucket.slices.iter().map(move |slice| (key, slice)))
            .filter_map(|(key, slice)| {
                let price = model.implied_price_at(slice.price, slice.clock, print.timestamp);
                let error = print.error + model.unit_error(slice.price, slice.quantity.max(size));
                let off = print.price - price;
                let same_rate = off.abs() <= error
                    || (off.abs() <= error + model.drift(price, print.timestamp, slice.slack)
                        && (slice.slack < MAX_PRICE_AGE_NS || !model.buys_pt(side))
                        && (off > 0.0) == (model.kind == PendleLobKind::Pt));
                let matched = PendlePrint {
                    key: key.price(),
                    slice: Some(slice.price),
                    ..print
                };
                if same_rate {
                    Some((false, off.abs(), PendlePrint { price, ..matched }))
                } else {
                    (key.price() == print.key).then_some((true, off.abs(), matched))
                }
            })
            .min_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)))
            .map(|(_, distance, print)| (distance, print))
    }

    /// The best public level that a print of a token with few decimals can have
    /// filled.
    ///
    /// Rounding to whole tokens only moves such a print deeper into the book,
    /// sometimes onto the exact price of a worse level. The taker meets the
    /// best level first, so that one made the fill if it held the whole `size`.
    pub(super) fn best_level_for_print(
        &self,
        book: &LevelBook,
        model: PendleLobModel,
        side: Side,
        print: PendlePrint,
        size: f64,
    ) -> Option<(f64, PendlePrint)> {
        if !model.settles_in_token_units() {
            return None;
        }
        // Best first: bids from the highest key, asks from the lowest.
        let mut levels: Vec<_> = self
            .buckets
            .iter()
            .filter(|(key, _)| key.side() == side)
            .collect();
        if side == Side::Buy {
            levels.reverse();
        }
        levels
            .into_iter()
            .flat_map(|(key, bucket)| {
                let visible = book.visible_quantity(*key).unwrap_or_default();
                bucket.untraded(visible).map(move |left| (key, left))
            })
            .find_map(|(key, (slice, left))| {
                let price = model.implied_price_at(slice.price, slice.clock, print.timestamp);
                let better_by = match side {
                    Side::Buy => price - print.price,
                    Side::Sell => print.price - price,
                };
                let fits = (0.0..=print.error).contains(&better_by) && left + QTY_EPSILON >= size;
                fits.then(|| {
                    let print = PendlePrint {
                        key: key.price(),
                        price,
                        slice: Some(slice.price),
                        ..print
                    };
                    (better_by, print)
                })
            })
    }

    /// LevelBook accounts for prints as a best-first prefix. Remove everything
    /// better than the print, but never spend excess volume on a worse slice.
    pub(super) fn print_depletion(
        &self,
        book: &LevelBook,
        key: LevelKey,
        model: PendleLobModel,
        print: PendlePrint,
        size: f64,
    ) -> f64 {
        let Some(bucket) = self.buckets.get(&key) else {
            return 0.0;
        };
        let mut skip = bucket.total_quantity - book.visible_quantity(key).unwrap_or_default();
        let mut removed = 0.0;
        for slice in &bucket.slices {
            let visible = (slice.quantity - skip.max(0.0)).max(0.0);
            skip -= slice.quantity;
            if print.slice == Some(slice.price) {
                return removed + size.min(visible);
            }
            let projected = model.implied_price_at(slice.price, slice.clock, print.timestamp);
            if !limit_price_crosses_resting(key.side(), projected, print.price) {
                break;
            }
            removed += visible;
        }
        removed
    }

    /// What is left of each bucket of the last image after trades and our IOCs.
    pub(super) fn remaining_levels(
        &self,
        book: &LevelBook,
    ) -> impl Iterator<Item = (LevelKey, f64)> {
        self.buckets.iter().map(|(&key, bucket)| {
            let visible = book.visible_quantity(key).unwrap_or_default();
            let left = bucket.available(visible).map(|(_, quantity)| quantity);
            (key, left.sum())
        })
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
}

/// Find when Pendle priced `levels`, received at `received` and at most
/// `max_age` old. `cached` is another possible time.
///
/// Pendle prices a book at one whole second, and most makers choose a rate on
/// the APY grid. At the right second those prices all give grid rates. `None`
/// when they do not single one out.
fn infer_clock(
    model: PendleLobModel,
    levels: &[&[FeedBookLevel]],
    received: Timestamp,
    max_age: Timestamp,
    cached: Option<Timestamp>,
) -> Option<Timestamp> {
    const SECOND: Timestamp = 1_000_000_000;
    /// Odds against a coincidence among all the seconds tried.
    const CONFIDENCE: f64 = 100.0;
    if received >= model.expiry_ns {
        return None;
    }
    // Per level, -ln(PT price) and the errors left by whole token units: if its
    // makers trade PT, and if they trade YT.
    let logs: Vec<(f64, [f64; 2])> = levels
        .iter()
        .flat_map(|side| side.iter())
        .filter(|level| level.quantity() > QTY_EPSILON)
        .filter_map(|level| {
            let pt_price = match model.kind {
                PendleLobKind::Pt => level.price,
                PendleLobKind::Yt => 1.0 - level.price,
            };
            let log = -libm::log(pt_price);
            (log > 0.0 && log.is_finite()).then(|| {
                let unit = model.units_per_token().map_or(TOKEN_UNIT, |u| 1.0 / u);
                let errors = [
                    unit / level.quantity(),
                    model.unit_error(level.price, level.quantity()),
                ];
                (log, errors.map(|error| error + 2.0 * f64::EPSILON))
            })
        })
        .collect();
    let newest = received / SECOND;
    let oldest = received.saturating_sub(max_age).div_ceil(SECOND);
    let evidence = |second: Timestamp| -> f64 {
        let per_year = YEAR_NS / (model.expiry_ns - second * SECOND) as f64;
        logs.iter()
            .map(|&(log, errors)| {
                let rate = libm::expm1(log * per_year);
                let scaled = rate * APY_GRID_SCALE;
                let off = (scaled - scaled.round()).abs();
                errors
                    .into_iter()
                    .map(|error| error * per_year * (1.0 + rate) * APY_GRID_SCALE + 1e-6)
                    .find(|&error| error < 0.5 && scaled >= 0.5 && off <= error)
                    .map_or(0.0, |error| -libm::log(2.0 * error))
            })
            .sum()
    };
    let mut best = (0.0, None);
    let mut second_best = 0.0;
    let candidates = oldest..=newest;
    let tried = (newest + 1).saturating_sub(oldest) as f64 + 1.0;
    for second in candidates.chain(
        cached
            .map(|c| c / SECOND)
            .filter(|c| *c < oldest || *c > newest),
    ) {
        let found = evidence(second);
        if found > best.0 {
            second_best = best.0;
            best = (found, Some(second * SECOND));
        } else if found > second_best {
            second_best = found;
        }
    }
    (best.0 >= libm::log(tried * CONFIDENCE) && best.0 >= second_best + libm::log(CONFIDENCE))
        .then_some(best.1)
        .flatten()
}

type PreviousSlices = BTreeMap<(bool, u64), (LevelKey, RealPriceSlice)>;

fn map_side(
    model: PendleLobModel,
    side: Side,
    levels: &[FeedBookLevel],
    pricing: PricingClock,
    repeats: bool,
    (received, slack): (Timestamp, Timestamp),
    previous: &mut PreviousSlices,
    buckets: &mut BTreeMap<LevelKey, PendleLobBucket>,
) -> Vec<FeedBookLevel> {
    let mut by_key: BTreeMap<LevelKey, BTreeMap<u64, RealPriceSlice>> = BTreeMap::new();
    let gone: Vec<LevelKey> = previous
        .values()
        .filter(|(key, old)| {
            key.side() == side && !levels.iter().any(|level| old.still_shown_by(level, model))
        })
        .map(|(key, _)| *key)
        .collect();
    // A maker who joins or leaves a level moves its average price, while Pendle
    // keeps the cached prices of the others.
    let joins_cached_level = |level: &FeedBookLevel| {
        let error = model.unit_error(level.price, level.quantity())
            + model.drift(level.price, pricing.timestamp, PRICING_SPREAD_NS);
        model
            .apy_key(side, level.price, pricing.timestamp, error)
            .is_some_and(|key| gone.contains(&LevelKey::new(side, key)))
    };
    for level in levels {
        let qty = level.quantity();
        if qty <= QTY_EPSILON {
            continue;
        }
        let id = (side == Side::Sell, level.price.to_bits());
        let shown_before = || {
            previous
                .range((id.0, 0)..=(id.0, u64::MAX))
                .map(|(_, entry)| entry)
                .filter(|(_, old)| old.still_shown_by(level, model))
                .min_by(|(_, a), (_, b)| {
                    let off = |old: &RealPriceSlice| (old.price - level.price).abs();
                    off(a).total_cmp(&off(b))
                })
        };
        // In a refreshed image, rounding can bring a small level back to its
        // old price, or near the old price of another one.
        let repeated = previous
            .get(&id)
            .or_else(shown_before)
            .filter(|(_, old)| repeats || !old.rounding_hides_refresh(level, model));
        let (clock, slack) = match repeated {
            // A repeated price was not computed again.
            Some((_, old)) => (old.clock, old.slack),
            None if !repeats || joins_cached_level(level) => (pricing.timestamp, pricing.slack),
            // Pendle can price one level again while the rest stays cached.
            None => infer_clock(
                model,
                &[std::slice::from_ref(level)],
                received,
                slack,
                Some(pricing.timestamp),
            )
            .map_or((received, slack), |clock| (clock, 0)),
        };
        let error = model.unit_error(level.price, qty)
            + model.drift(level.price, clock, slack + PRICING_SPREAD_NS);
        let Some(key_price) = model.apy_key(side, level.price, clock, error) else {
            continue;
        };
        by_key
            .entry(LevelKey::new(side, key_price))
            .or_default()
            .entry(level.price.to_bits())
            .or_insert(RealPriceSlice {
                previous_price: None,
                replaces: None,
                price: level.price,
                clock,
                slack,
                quantity: 0.0,
                aggressed: 0.0,
                trades: Vec::new(),
            })
            .quantity += qty;
    }

    let mut out = Vec::with_capacity(by_key.len());
    for (key, price_map) in &by_key {
        let mut slices: Vec<RealPriceSlice> = price_map.values().cloned().collect();
        for slice in &mut slices {
            if let Some((_, old)) = previous.remove(&(side == Side::Sell, slice.price.to_bits())) {
                slice.carry_from(&old);
            }
        }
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
            for (price, available) in bucket.available(visible) {
                if !limit_price_crosses_resting(side, limit_price, price) {
                    break;
                }
                if available > QTY_EPSILON {
                    best = Some((key, available, price));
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
    fn levels_with_six_decimals_date_their_image() {
        // Ethereum sUSDat, received on 24 December 2026 and priced 70 s before.
        // Two makers sell YT, so their levels are rounded by 1 / YT price units.
        const SEC: Timestamp = 1_000_000_000;
        let received = 1_798_075_333_033_566_893;
        let mut model = PendleLobModel::from_instrument(
            &InstrumentId::from("PENDLELOB.1.PT_SUSDAT_14JAN2027_B6FE0F"),
            LevelFeed::default(),
        )
        .unwrap();
        let bids: Vec<FeedBookLevel> = [
            (0.990_068_198_538_461_5, 13_000.0),
            (0.986_881_196_115_633_7, 32_813.066_709),
            (0.986_880_296_824_556_8, 234_082.422_135),
        ]
        .map(|(price, quantity)| BookLevel::new(price, quantity).into())
        .to_vec();
        model.observe_quantities(bids.iter().map(FeedBookLevel::quantity));
        assert_eq!(
            infer_clock(model, &[&bids], received, MAX_PRICE_AGE_NS, None),
            Some(1_798_075_263 * SEC)
        );
    }

    /// A market with 6 decimals or 18, 20 days before its maturity, and the
    /// level of a `YT` maker at `apy` as Pendle priced it at `clock` seconds.
    fn yt_market(
        decimals_quantity: f64,
    ) -> (PendleLobModel, impl Fn(f64, u64, f64) -> FeedBookLevel) {
        const SEC: Timestamp = 1_000_000_000;
        let mut model = PendleLobModel::from_instrument(
            &InstrumentId::from("PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8"),
            LevelFeed::default(),
        )
        .unwrap();
        model.observe_quantities(std::iter::once(decimals_quantity));
        let level = move |apy: f64, clock: u64, quantity: f64| {
            let years = (model.expiry_ns - clock * SEC) as f64 / YEAR_NS;
            let pt = libm::pow(1.0 + apy, -years);
            let pt = if let Some(units_per_token) = model.units_per_token() {
                (pt * quantity * units_per_token).round() / units_per_token / quantity
            } else {
                pt
            };
            BookLevel::new(1.0 - pt, quantity).into()
        };
        (model, level)
    }

    fn image(received: u64, bids: Vec<FeedBookLevel>) -> BookSnapshot {
        BookSnapshot {
            instrument: InstrumentId::from("PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8"),
            timestamp: received * 1_000_000_000,
            bids,
            asks: Vec::new(),
            curves: None,
        }
    }

    #[test]
    fn a_price_repeated_in_a_refreshed_image_keeps_its_clock() {
        const SEC: Timestamp = 1_000_000_000;
        let (model, level) = yt_market(50.107_227_046_711_88);
        let start = model.expiry_ns / SEC - 20 * 86_400;
        let mut state = PendleLobState::default();
        let kept = level(0.0612, start, 100.0);
        let bids = vec![
            level(0.07, start, 9_000.0),
            level(0.065, start, 8_000.0),
            kept.clone(),
        ];
        state.map_snapshot(model, &image(start + 3, bids));
        let next = start + 180;
        let bids = vec![
            level(0.07, next, 9_000.0),
            level(0.065, next, 8_000.0),
            kept.clone(),
        ];
        state.map_snapshot(model, &image(next + 3, bids));
        let clock = |price: f64| {
            state
                .find_slice(Side::Buy, |_, s| s.price == price)
                .unwrap()
                .clock
        };
        assert_eq!(clock(level(0.07, next, 9_000.0).price), next * SEC);
        assert_eq!(clock(kept.price), start * SEC);
    }

    #[test]
    fn a_lone_small_level_partly_filled_does_not_get_a_wrong_clock() {
        const SEC: Timestamp = 1_000_000_000;
        let (model, level) = yt_market(1.234_567);
        let start = model.expiry_ns / SEC - 20 * 86_400;
        let mut state = PendleLobState::default();
        state.map_snapshot(
            model,
            &image(start + 3, vec![level(0.07, start, 900.123_457)]),
        );
        for received in [start + 10, start + 120] {
            state.map_snapshot(
                model,
                &image(received, vec![level(0.07, start, 900.123_457)]),
            );
        }
        let part = level(0.07, start, 411.7);
        state.map_snapshot(model, &image(start + 125, vec![part.clone()]));
        let rest = state
            .find_slice(Side::Buy, |_, s| s.price == part.price)
            .unwrap();
        assert!(rest.clock - rest.slack <= start * SEC, "{rest:?} {start}");
    }

    /// Rounding brought a small level back near its old price. The image is
    /// still refreshed, and so is that level.
    #[test]
    fn a_small_level_takes_the_clock_of_a_refreshed_image() {
        const SEC: Timestamp = 1_000_000_000;
        let (model, level) = yt_market(1.234_567);
        let start = model.expiry_ns / SEC - 20 * 86_400;
        let next = start + 180;
        let small = level(0.0612, start, 1.0);
        let mut state = PendleLobState::default();
        for clock in [start, next] {
            let bids = vec![level(0.07, clock, 900_000.0), small.clone()];
            state.map_snapshot(model, &image(clock + 3, bids));
        }
        let rest = state.find_slice(Side::Buy, |_, s| s.price == small.price);
        assert_eq!(rest.unwrap().clock, next * SEC);
    }

    #[test]
    fn a_level_refines_a_rate_only_within_the_age_of_its_price() {
        const SEC: Timestamp = 1_000_000_000;
        let (model, level) = yt_market(1.234_567);
        let clock = model.expiry_ns / SEC - 20 * 86_400;
        let at = |price: f64, second: u64, slack: u64| PendleRest {
            price,
            clock: second * SEC,
            slack: slack * SEC,
            key: 0.065,
        };
        // We took the price of a level that Pendle had priced 100 s earlier.
        let ours = at(level(0.07, clock - 100, 900_000.0).price, clock, 200);
        let known = at(level(0.07, clock, 900_000.0).price, clock, 0);
        assert!(PendleLobState::refines(model, ours, known));
        // A level of 0.1 token in the same bucket shows a price far from ours.
        let tiny = at(known.price + 5e-6, clock, 0);
        assert!(!PendleLobState::refines(model, ours, tiny));
        // Nothing refines a rate we know.
        assert!(!PendleLobState::refines(
            model,
            at(ours.price, clock, 0),
            known
        ));
    }

    /// Days are counted one by one from 1 January 2024.
    #[test]
    fn dates_follow_the_calendar() {
        const MONTHS: [(&str, u32); 12] = [
            ("JAN", 31),
            ("FEB", 28),
            ("MAR", 31),
            ("APR", 30),
            ("MAY", 31),
            ("JUN", 30),
            ("JUL", 31),
            ("AUG", 31),
            ("SEP", 30),
            ("OCT", 31),
            ("NOV", 30),
            ("DEC", 31),
        ];
        let mut day_number = 19_723;
        for year in 2024..2032 {
            for (month, days) in MONTHS {
                let days = days + u32::from(month == "FEB" && year % 4 == 0);
                for day in 1..=days {
                    assert_eq!(
                        parse_ddmmmyyyy_utc_seconds(&format!("{day:02}{month}{year}")),
                        Some(day_number * 86_400)
                    );
                    day_number += 1;
                }
                for day in [0, days + 1] {
                    let raw = format!("{day:02}{month}{year}");
                    assert_eq!(parse_ddmmmyyyy_utc_seconds(&raw), None, "{raw}");
                }
            }
        }
    }

    #[test]
    fn quantities_tell_the_decimals() {
        let decimals = |quantities: &[f64]| {
            let mut model = PendleLobModel::from_instrument(
                &InstrumentId::from("PENDLELOB.1.PT_SUSDAT_14JAN2027_B6FE0F"),
                LevelFeed::default(),
            )
            .unwrap();
            model.observe_quantities(quantities.iter().copied());
            match model.decimals {
                TokenDecimals::Inferred(inferred) => inferred,
                TokenDecimals::Configured(_) => unreachable!(),
            }
        };
        assert_eq!(decimals(&[13_000.0, 0.5]), None);
        assert_eq!(decimals(&[13_000.0, 32_813.066_709]), Some(true));
        assert_eq!(decimals(&[7_991_623.835_287_116]), Some(false));
        // One finer quantity settles it, whatever comes next.
        assert_eq!(decimals(&[50.107_227_046_711_88, 1.234_567]), Some(false));

        // Explicit pt_decimals pins settlement regardless of observed quantities.
        let mut model_18 = PendleLobModel::from_instrument(
            &InstrumentId::from("PENDLELOB.1.PT_STRCX_28JAN2027_B6FE0F"),
            LevelFeed::default(),
        )
        .unwrap();
        model_18.set_pt_decimals(18);
        model_18.observe_quantities([100.123_456, 32_813.066_709].into_iter());
        assert_eq!(model_18.units_per_token(), None);
        assert!(!model_18.settles_in_token_units());

        let mut model_6 = PendleLobModel::from_instrument(
            &InstrumentId::from("PENDLELOB.1.PT_USD3_28JAN2027_B6FE0F"),
            LevelFeed::default(),
        )
        .unwrap();
        model_6.set_pt_decimals(6);
        model_6.observe_quantities([1_000.0, 5_000.0].into_iter());
        assert_eq!(model_6.units_per_token(), Some(1e6));
        assert!(model_6.settles_in_token_units());
    }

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

        let bid_t1 = pt_model
            .apy_key(Side::Buy, 0.994_179_737_792_323, t1, 2e-9)
            .unwrap();
        let bid_t2 = pt_model
            .apy_key(Side::Buy, 0.994_180_022_700_931, t2, 2e-9)
            .unwrap();
        assert_eq!(
            bid_t1.to_bits(),
            bid_t2.to_bits(),
            "same resting 5.149% APY PT bid must map to the exact same key after time decay"
        );

        let ask_t1 = pt_model
            .apy_key(Side::Sell, 0.994_597_191_936_952, t1, 2e-9)
            .unwrap();
        let ask_t2 = pt_model
            .apy_key(Side::Sell, 0.994_597_456_466_263, t2, 2e-9)
            .unwrap();
        assert_eq!(
            ask_t1.to_bits(),
            ask_t2.to_bits(),
            "same resting 4.770% APY PT ask must map to the exact same key after time decay"
        );
        assert!(
            bid_t1 < ask_t1,
            "PT bid key must stay strictly below PT ask key"
        );

        let yt_bid_t1 = yt_model
            .apy_key(Side::Buy, 1.0 - 0.994_597_191_936_952, t1, 2e-9)
            .unwrap();
        let yt_bid_t2 = yt_model
            .apy_key(Side::Buy, 1.0 - 0.994_597_456_466_263, t2, 2e-9)
            .unwrap();
        let yt_ask_t1 = yt_model
            .apy_key(Side::Sell, 1.0 - 0.994_179_737_792_323, t1, 2e-9)
            .unwrap();
        assert_eq!(yt_bid_t1.to_bits(), yt_bid_t2.to_bits());
        assert!(
            yt_bid_t1 < yt_ask_t1,
            "YT bid key must stay strictly below YT ask key"
        );

        // At expiry, apy_key returns None.
        assert_eq!(
            pt_model.apy_key(Side::Buy, 0.999, pt_model.expiry_ns, 0.0),
            None
        );
    }
}
