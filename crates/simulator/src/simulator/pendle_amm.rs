//! Simulator helpers for Pendle V2 AMM (`PENDLE.*`) markets.
//!
//! Pendle V2 AMM books are redrawn on a fixed implied-APY grid on every minute
//! boundary (`timeToExpiry` drift) and on `YT.NewInterestIndex` updates even
//! when no swaps occur. Because every marginal level price shifts slightly in
//! `accountingAsset` terms on each redraw, raw-price `LevelBook::aggressed`
//! entries would otherwise be dropped and replenish already-consumed pool
//! liquidity.
//!
//! `PendleAmmModel` parses the token kind and UTC maturity from the canonical
//! `PENDLE.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` ID to:
//! - invalidate the simulated book as soon as simulated time reaches maturity,
//!   even without a subsequent snapshot; and
//! - project consumed levels at constant implied rate for unclassified updates.
//!   Tagged swaps, repricing, Mint and Burn carry consumption in cumulative
//!   token quantities independent of delivery latency.

use super::pendle_lob::{PendleLobKind, parse_pendle_instrument};
use super::{LevelBook, LevelKey};
use crate::util::{QTY_EPSILON, limit_price_crosses_resting, opposite_side, side_rank};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_feed::BookUpdate;
use std::{collections::BTreeSet, ops::Range};

/// Seconds per Pendle 365-day year (`MarketMathCore.IMPLIED_RATE_TIME`), in ns.
const YEAR_NS: f64 = 365.0 * 86_400.0 * 1_000_000_000.0;
/// Maximum `accountingAsset` price residual between a constant-rate projected
/// level and its redrawn sibling (guards against false matches on real swaps
/// that replace levels at a different price).
const MAX_PROJECTED_PRICE_DRIFT: f64 = 5e-6;
/// Base tolerance in implied `ln_rate` space (`0.25 bp`, half of
/// `PendlePoolBook`'s `0.5 bp` fine APY step).
const BASE_IMPLIED_LN_RATE_TOL: f64 = 2.5e-5;
/// Relative tolerance in implied `ln_rate` space for extreme near-maturity
/// rates where `ln_rate` is large.
const REL_IMPLIED_LN_RATE_TOL: f64 = 5e-4;

/// Static parameters for one `PENDLE.*` AMM simulator instance, parsed from its
/// canonical `PENDLE.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PendleAmmModel {
    pub(super) kind: PendleLobKind,
    pub(super) expiry_ns: Timestamp,
}

impl PendleAmmModel {
    /// Parse `instrument` into a [`PendleAmmModel`], or `None` if the symbol
    /// does not encode a valid `PT`/`YT` kind and `DDMMMYYYY` UTC expiry.
    pub(super) fn from_instrument(instrument: &InstrumentId) -> Option<Self> {
        let (kind, expiry_s) = parse_pendle_instrument("PENDLE.", instrument.as_str())?;
        let expiry_ns = expiry_s.checked_mul(1_000_000_000)?;
        Some(Self { kind, expiry_ns })
    }

    /// Implied continuous rate `-ln(pt_price) / years` at `timestamp`.
    fn implied_ln_rate(self, price: f64, timestamp: Timestamp) -> Option<f64> {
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
        (ln_rate > 0.0 && ln_rate.is_finite()).then_some(ln_rate)
    }

    /// Project a drawn `accountingAsset` price from `from_ts` to `to_ts` at
    /// constant implied rate (preserving both exchange rate and fee decay,
    /// since both `E(T)` and `feeRate(T)` are exponential in `T`).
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

/// Snapshot of pre-update `PendleAmm` keys and consumed (`aggressed`) depth,
/// only populated when the book currently holds consumed levels.
pub(super) struct PendleAmmPreUpdate {
    old_ts: Option<Timestamp>,
    pre_keys: BTreeSet<LevelKey>,
    old_aggressed: Vec<(LevelKey, f64)>,
}

/// The consumed intervals and the curve boundaries are independent. A single
/// fill can span several slices, and a quiet redraw can merge those slices.
#[derive(Clone, Debug, Default)]
struct CurveSide {
    consumed: Vec<Range<f64>>,
    slice_ends: Vec<f64>,
}

impl CurveSide {
    /// Replace the visible prefix and retain hidden levels by rank. A
    /// merged level can cover several old boundaries. Remember even levels
    /// beyond the last fill: a later fee change can shorten the first quote
    /// enough that a previously untouched boundary limits a Burn.
    fn remember_slices(&mut self, quantities: impl Iterator<Item = f64>) {
        let mut end = 0.0;
        let mut visible = 0;
        for qty in quantities {
            end += qty;
            if visible < self.slice_ends.len() {
                self.slice_ends[visible] = end;
            } else {
                self.slice_ends.push(end);
            }
            visible += 1;
        }
        let covered = self.slice_ends[visible..].partition_point(|&x| x <= end);
        self.slice_ends.drain(visible..visible + covered);
    }

    /// Another swap took `taken` from the front of this side, or put quantity
    /// back there when negative. Our consumption keeps its place on the curve:
    /// what the swap took of it is gone, what it put back is fresh.
    fn advance(&mut self, taken: f64) {
        self.consumed.retain_mut(|range| {
            range.start = (range.start - taken).max(0.0);
            range.end -= taken;
            range.end - range.start > QTY_EPSILON
        });
        // Levels are drawn again from the new price.
        self.slice_ends.clear();
    }

    fn resize(&mut self, scale: f64) {
        resize_consumption(&mut self.consumed, &self.slice_ends, scale);
        for end in &mut self.slice_ends {
            *end *= scale;
        }
    }
}

/// Scale each slice's location, keeping the quantity taken up to its new size.
fn resize_consumption(ranges: &mut Vec<Range<f64>>, slice_ends: &[f64], scale: f64) {
    let mut resized = Vec::with_capacity(ranges.len());
    let mut pending = ranges.as_slice();
    let mut start: f64 = 0.0;
    // A hidden tail with no known boundary has no known cap.
    for end in slice_ends.iter().copied().chain([f64::INFINITY]) {
        if pending.is_empty() {
            break;
        }
        let count = pending.partition_point(|r| r.start < end);
        // All units within a price level are interchangeable. Carry its
        // total debit as a prefix so fill history cannot affect a later split.
        let taken: f64 = pending[..count]
            .iter()
            .map(|r| r.end.min(end) - r.start.max(start))
            .sum();
        let left = start * scale;
        let right = (left + taken).min(end * scale);
        if right - left > QTY_EPSILON {
            resized.push(left..right);
        }
        // A fill straddling this boundary also contributes to the next slice.
        pending = &pending[pending.partition_point(|r| r.end <= end)..];
        start = end;
    }
    *ranges = resized;
}

/// How a tagged pool event moves the curve under our consumption.
#[derive(Clone, Copy, Debug)]
pub(super) enum CurveChange {
    /// A redraw, a Mint or a Burn scales quantities.
    Scale(f64),
    /// Another swap took this much of the asks, and gave it to the bids.
    Swap { asks_taken: f64 },
}

/// Average price of the first `quantity` tokens drawn on `side`, capped at the
/// drawn depth. At zero, it extends the line through the averages at the end
/// of the first two levels.
fn average_price(book: &LevelBook, side: Side, quantity: f64) -> Option<f64> {
    let mut levels = book.curve_levels(side).filter(|(_, qty)| *qty > 0.0);
    if quantity <= QTY_EPSILON {
        let (first, size) = levels.next()?;
        let slope = levels.next().map_or(0.0, |(second, next)| {
            (second.price() - first.price()) / (size + next)
        });
        return Some(first.price() - slope * size);
    }
    let (mut depth, mut cost) = (0.0, 0.0);
    for (key, size) in levels {
        let taken = size.min(quantity - depth);
        depth += taken;
        cost += taken * key.price();
        if depth >= quantity {
            break;
        }
    }
    (depth > 0.0).then(|| cost / depth)
}

/// What one swap has taken so far.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct SwapProgress {
    quantity: f64,
    cost: f64,
}

impl SwapProgress {
    /// The next level this swap takes, with its quantity and price.
    ///
    /// The drawn levels split the cost of one swap starting from the pool as
    /// it stands. The contract charges a whole swap at the average price at
    /// its end, so a swap of `q` after `c` already taken costs `q * P(c + q)`,
    /// where `P(x)` is the average price of the first `x` tokens. Walking the
    /// remaining levels instead would charge `c * (P(c + q) - P(c))` too much.
    pub(super) fn next_level(
        &mut self,
        book: &LevelBook,
        side: Side,
        limit: f64,
        remaining: f64,
    ) -> Option<(LevelKey, f64, f64)> {
        let resting = opposite_side(side);
        let (mut start, mut cost) = (0.0, 0.0);
        for (key, size) in book.curve_levels(resting) {
            let taken = book.aggressed_at(key);
            if size - taken <= QTY_EPSILON {
                start += size;
                cost += size * key.price();
                continue;
            }
            let quantity = (size - taken).min(remaining);
            let end = start + taken + quantity;
            let total = self.quantity + quantity;
            let level = key.price();
            // The limit stops at the same level as before, so repeating an
            // exhausted order still fills nothing.
            if !limit_price_crosses_resting(side, limit, level) {
                return None;
            }
            // Nothing was taken before this swap, so the level price is exact.
            let price = if end - total <= QTY_EPSILON {
                level
            } else {
                let average = (cost + (end - start) * level) / end;
                let price = (total * average - self.cost) / quantity;
                match side {
                    Side::Buy => price.min(level),
                    Side::Sell => price.max(level),
                }
            };
            self.quantity = total;
            self.cost += quantity * price;
            return Some((key, quantity, price));
        }
        None
    }
}

/// A swap that starts by returning what our swaps the other way hold.
pub(super) struct ReturnSwap {
    /// The quantity it returns.
    pub(super) returned: f64,
    /// What it then takes of the drawn levels.
    pub(super) taken: Vec<(LevelKey, f64)>,
    /// The contract charges the whole swap one price, the one at its end.
    pub(super) price: f64,
}

impl ReturnSwap {
    /// Plan a swap of up to `size` while earlier ones the other way hold
    /// `held`. It goes as far as the price of the whole swap meets `limit`, so
    /// repeating an exhausted order fills nothing.
    pub(super) fn plan(
        kind: PendleLobKind,
        book: &LevelBook,
        side: Side,
        limit: f64,
        size: f64,
        held: f64,
    ) -> Option<Self> {
        let pt = |price: f64| match kind {
            PendleLobKind::Pt => price,
            PendleLobKind::Yt => 1.0 - price,
        };
        // The price at the pool as drawn. Without the other side to read the
        // fee from, use it throughout: it is worse for us than the one before.
        let drawn = average_price(book, opposite_side(side), 0.0)?;
        let origin = average_price(book, side, 0.0);
        let price_at = |left: f64| match (origin, average_price(book, side, left)) {
            // Both sides charge the same fee factor on PT, at any point.
            (Some(origin), Some(there)) => pt(pt(there) * pt(drawn) / pt(origin)),
            _ => drawn,
        };
        let meets = |price: f64| {
            price > 0.0 && price < 1.0 && limit_price_crosses_resting(side, limit, price)
        };

        // Stop where the size ends, or else at a boundary of the levels that
        // our earlier swaps took.
        let end = (held - size).max(0.0);
        let mut stops = vec![end];
        let mut depth = 0.0;
        for (_, quantity) in book.curve_levels(side) {
            depth += quantity;
            if depth >= held {
                break;
            }
            if depth > end {
                stops.push(depth);
            }
        }
        // The price only gets worse on the way, so the first that fits is the
        // furthest.
        let (left, price) = stops
            .into_iter()
            .map(|left| (left, price_at(left)))
            .find(|&(_, price)| meets(price))?;
        let mut swap = Self {
            returned: held - left,
            taken: Vec::new(),
            price,
        };
        let mut remaining = size - swap.returned;
        if left > 0.0 {
            return Some(swap);
        }

        let (mut start, mut cost) = (0.0, 0.0);
        for (key, quantity) in book.curve_levels(opposite_side(side)) {
            let level = key.price();
            if remaining <= QTY_EPSILON || !meets(level) {
                break;
            }
            let before = book.aggressed_at(key);
            let take = (quantity - before).min(remaining);
            if take > QTY_EPSILON {
                let inside = before + take;
                let average = if start == 0.0 {
                    // The level price is the average at its end. Applied from
                    // its start, it would drop on all we return at once.
                    drawn + (level - drawn) * (inside / quantity)
                } else {
                    (cost + inside * level) / (start + inside)
                };
                // At the end of a level, rounding must not pass its price.
                swap.price = match side {
                    Side::Buy => average.min(level),
                    Side::Sell => average.max(level),
                };
                swap.taken.push((key, take));
                remaining -= take;
            }
            start += quantity;
            cost += quantity * level;
        }
        Some(swap)
    }
}

/// Live per-simulator state for `PENDLE.*` AMM books.
#[derive(Clone, Debug, Default)]
pub(super) struct PendleAmmState {
    last_book_ts: Option<Timestamp>,
    // Each side is measured in cumulative token quantity from the best price.
    // Keep the full ranges even when the current fee hides part of the curve.
    sides: [CurveSide; 2],
}

impl PendleAmmState {
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    /// A mint can leave fresh quantity between consumed slices. Preserve those
    /// gaps through quiet redraws, including temporary merges and splits.
    pub(super) fn apply_curve_reprice(
        &mut self,
        book: &mut LevelBook,
        timestamp: Timestamp,
        changes: &[BookUpdate],
        pricing_ts: Timestamp,
        change: CurveChange,
    ) {
        for side in [Side::Buy, Side::Sell] {
            self.capture(book, side);
            let curve = &mut self.sides[side_rank(side) as usize];
            // A fee change can hide a boundary before the first simulated fill.
            curve.remember_slices(book.curve_levels(side).map(|(_, qty)| qty));
            match change {
                CurveChange::Scale(1.0) => {}
                CurveChange::Scale(scale) => curve.resize(scale),
                CurveChange::Swap { asks_taken } => curve.advance(match side {
                    Side::Buy => -asks_taken,
                    Side::Sell => asks_taken,
                }),
            }
        }
        book.clear_aggressed();
        book.apply_changes_at(timestamp, changes, None, |_, _, _| {});
        self.last_book_ts = book.has_levels().then_some(pricing_ts);
        for side in [Side::Buy, Side::Sell] {
            self.project(book, side);
        }
    }

    /// Read the consumed ranges of `side` from the levels, unless a reprice
    /// already did.
    fn capture(&mut self, book: &LevelBook, side: Side) {
        let consumed = &mut self.sides[side_rank(side) as usize].consumed;
        if consumed.is_empty() && book.has_aggressed() {
            let mut start = 0.0;
            for (key, qty) in book.curve_levels(side) {
                let taken = book.aggressed_at(key);
                if taken > QTY_EPSILON {
                    consumed.push(start..start + taken);
                }
                start += qty;
            }
        }
    }

    /// Mark the consumed ranges of `side` on its levels, which hold no mark.
    fn project(&self, book: &mut LevelBook, side: Side) {
        let mut ranges = self.sides[side_rank(side) as usize].consumed.as_slice();
        if ranges.is_empty() {
            return;
        }
        let mut start = 0.0;
        let mut projected = Vec::new();
        for (key, qty) in book.curve_levels(side) {
            let end = start + qty;
            let mut taken = 0.0;
            while let Some(range) = ranges.first() {
                if range.start >= end {
                    break;
                }
                taken += range.end.min(end) - range.start.max(start);
                if range.end > end {
                    break;
                }
                ranges = &ranges[1..];
            }
            if taken > QTY_EPSILON {
                projected.push((key, taken.min(qty)));
            }
            if ranges.is_empty() {
                break;
            }
            start = end;
        }
        for (key, taken) in projected {
            book.aggress(key, taken);
        }
    }

    /// What our swaps still hold of `side`, including what fees hide.
    pub(super) fn consumed(&self, book: &LevelBook, side: Side) -> f64 {
        let ranges = &self.sides[side_rank(side) as usize].consumed;
        if ranges.is_empty() {
            return book.aggressed_on(side);
        }
        ranges.iter().map(|range| range.end - range.start).sum()
    }

    /// A swap the other way put `quantity` back on `side`, where the pool
    /// stood last: the far end of what we had taken.
    pub(super) fn give_back(&mut self, book: &mut LevelBook, side: Side, mut quantity: f64) {
        self.capture(book, side);
        let consumed = &mut self.sides[side_rank(side) as usize].consumed;
        while let Some(last) = consumed.last_mut() {
            let size = last.end - last.start;
            if size > quantity + QTY_EPSILON {
                last.end -= quantity;
                break;
            }
            quantity -= size;
            consumed.pop();
        }
        book.clear_aggressed_on(side);
        self.project(book, side);
    }

    /// Between reprices an IOC takes the earliest available units, filling
    /// gaps in the saved ranges before extending the consumed prefix.
    pub(super) fn record_fill(&mut self, side: Side, quantity: f64) {
        let ranges = &mut self.sides[side_rank(side) as usize].consumed;
        if ranges.is_empty() {
            // The first reprice captures consumption from the level book.
            return;
        }
        let mut end = quantity;
        let mut merged = 0;
        for range in ranges.iter() {
            if range.start > end {
                break;
            }
            end += range.end - range.start;
            merged += 1;
        }
        ranges.splice(..merged, std::iter::once(0.0..end));
    }

    /// Capture existing keys and aggressed quantities before a `LevelBook`
    /// snapshot or diff is applied. Cheap no-op when nothing was aggressed.
    pub(super) fn before_update(&self, book: &LevelBook) -> Option<PendleAmmPreUpdate> {
        if !book.has_aggressed() {
            return None;
        }
        Some(PendleAmmPreUpdate {
            old_ts: self.last_book_ts,
            pre_keys: book.level_keys(),
            old_aggressed: book.aggressed_entries(),
        })
    }

    /// Track the book timestamp and project levels for unclassified updates.
    pub(super) fn after_update(
        &mut self,
        model: PendleAmmModel,
        book: &mut LevelBook,
        pre: Option<PendleAmmPreUpdate>,
        new_ts: Timestamp,
    ) {
        // A swap, snapshot or unclassified change establishes a new curve.
        // Its visible levels become the baseline for the next quiet redraw.
        self.sides = Default::default();
        if !book.has_levels() {
            self.last_book_ts = None;
            return;
        }
        self.last_book_ts = Some(new_ts);
        let Some(pre) = pre else {
            return;
        };
        let Some(old_ts) = pre.old_ts else {
            return;
        };
        if old_ts >= model.expiry_ns || new_ts >= model.expiry_ns {
            return;
        }

        // Only newly-inserted levels (not present before this update) can
        // receive migrated consumption, and each new level matches at most once.
        let mut claimed: BTreeSet<LevelKey> = BTreeSet::new();
        for (old_key, old_agg) in pre.old_aggressed {
            if old_agg <= QTY_EPSILON || book.raw_quantity(old_key).is_some() {
                continue;
            }
            let side = old_key.side();
            let old_price = old_key.price();
            let projected = model.implied_price_at(old_price, old_ts, new_ts);
            let old_ln_rate = model.implied_ln_rate(old_price, old_ts);

            let best_match = book
                .curve_levels(side)
                .filter(|(new_key, qty)| {
                    *qty > QTY_EPSILON
                        && !pre.pre_keys.contains(new_key)
                        && !claimed.contains(new_key)
                })
                .filter_map(|(new_key, new_qty)| {
                    let new_price = new_key.price();
                    let price_err = (new_price - projected).abs();
                    if price_err > MAX_PROJECTED_PRICE_DRIFT {
                        return None;
                    }
                    if let (Some(old_r), Some(new_r)) =
                        (old_ln_rate, model.implied_ln_rate(new_price, new_ts))
                    {
                        let tol =
                            BASE_IMPLIED_LN_RATE_TOL.max(old_r.abs() * REL_IMPLIED_LN_RATE_TOL);
                        if (new_r - old_r).abs() > tol {
                            return None;
                        }
                    }
                    Some((new_key, new_qty, price_err))
                })
                .min_by(|a, b| a.2.total_cmp(&b.2));

            if let Some((new_key, new_qty, _)) = best_match {
                let carry = old_agg.min(new_qty);
                if carry > QTY_EPSILON {
                    book.aggress(new_key, carry);
                    claimed.insert(new_key);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn liquidity_changes_split_consumption_and_cap_burns_without_overlap() {
        let mut ranges: Vec<_> = std::iter::once(0.0..18.0).collect();
        resize_consumption(&mut ranges, &[10.0, 20.0], 1.5);
        assert_eq!(ranges, [0.0..10.0, 15.0..23.0]);
        // Both ranges are now inside one merged slice. A Burn must not
        // charge any part of the resized slice twice.
        resize_consumption(&mut ranges, &[30.0], 0.5);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0], 0.0..15.0);

        let mut hidden: Vec<_> = std::iter::once(0.0..3.0).collect();
        resize_consumption(&mut hidden, &[], 0.5);
        assert_eq!(hidden[0], 0.0..3.0);
    }

    #[test]
    fn resizing_preserves_consumption_up_to_each_slices_capacity() {
        // Enumerate every fill pattern across eight units, with and without
        // a slice boundary at each possible position.
        for mask in 0u32..256 {
            let mut ranges = Vec::<Range<f64>>::new();
            for i in 0..8 {
                if mask & (1 << i) != 0 {
                    let start = f64::from(i);
                    if let Some(last) = ranges.last_mut()
                        && last.end == start
                    {
                        last.end += 1.0;
                    } else {
                        ranges.push(start..start + 1.0);
                    }
                }
            }
            for split in 1..=8 {
                let boundary = f64::from(split);
                let ends = if split == 8 {
                    vec![8.0]
                } else {
                    vec![boundary, 8.0]
                };
                for scale in [0.25, 0.5, 0.75, 1.5] {
                    let mut resized = ranges.clone();
                    resize_consumption(&mut resized, &ends, scale);
                    assert!(resized.windows(2).all(|w| w[0].end <= w[1].start));
                    assert!(
                        resized
                            .iter()
                            .all(|r| r.start >= 0.0 && r.start < r.end && r.end <= 8.0 * scale)
                    );
                    for (lo, hi) in [(0, split), (split, 8)] {
                        let taken = (lo..hi).filter(|i| mask & (1 << i) != 0).count() as f64;
                        let start = f64::from(lo) * scale;
                        let end = f64::from(hi) * scale;
                        let actual: f64 = resized
                            .iter()
                            .map(|r| (r.end.min(end) - r.start.max(start)).max(0.0))
                            .sum();
                        assert_eq!(
                            actual,
                            taken.min(end - start),
                            "mask={mask}, split={split}, scale={scale}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_shorter_first_quote_keeps_the_next_cap_even_before_the_first_fill() {
        let mut curve = CurveSide::default();
        curve.remember_slices([100.0, 100.0].into_iter());
        curve.remember_slices([100.0].into_iter());
        curve.consumed.push(0.0..90.0);
        curve.remember_slices([20.0].into_iter());
        curve.resize(0.25);
        assert_eq!(curve.consumed, [0.0..5.0, 5.0..50.0]);
    }

    #[test]
    fn a_visible_merge_replaces_old_boundaries_but_keeps_the_hidden_tail() {
        let mut curve = CurveSide::default();
        curve.consumed.push(0.0..25.0);
        curve.remember_slices([10.0, 10.0, 10.0].into_iter());
        curve.remember_slices([20.0].into_iter());
        assert_eq!(curve.slice_ends, [20.0, 30.0]);
        curve.resize(0.5);
        assert_eq!(curve.consumed, [0.0..10.0, 10.0..15.0]);
    }

    #[test]
    fn hidden_boundaries_follow_repeated_burns_and_mints() {
        let mut curve = CurveSide::default();
        curve.consumed.push(0.0..80.0);
        curve.remember_slices([100.0, 100.0].into_iter());
        curve.remember_slices(std::iter::empty());
        curve.resize(0.5);
        assert_eq!(curve.consumed[0], 0.0..50.0);
        curve.remember_slices(std::iter::empty());
        curve.resize(0.5);
        assert_eq!(curve.consumed[0], 0.0..25.0);
        curve.resize(4.0);
        assert_eq!(curve.consumed[0], 0.0..25.0);
    }

    #[test]
    fn parses_pendle_amm_instrument_and_rejects_lob_or_malformed() {
        let pt = PendleAmmModel::from_instrument(&InstrumentId::from(
            "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
        ))
        .unwrap();
        assert_eq!(pt.kind, PendleLobKind::Pt);
        assert_eq!(pt.expiry_ns, 1_801_094_400_000_000_000);

        let yt = PendleAmmModel::from_instrument(&InstrumentId::from(
            "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
        ))
        .unwrap();
        assert_eq!(yt.kind, PendleLobKind::Yt);
        assert_eq!(yt.expiry_ns, 1_801_094_400_000_000_000);

        assert!(
            PendleAmmModel::from_instrument(&InstrumentId::from(
                "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C"
            ))
            .is_none()
        );
        assert!(
            PendleAmmModel::from_instrument(&InstrumentId::from("PENDLE.143.INVALID")).is_none()
        );
    }

    #[test]
    fn projects_time_decayed_amm_price_within_nanodollar() {
        let model = PendleAmmModel::from_instrument(&InstrumentId::from(
            "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
        ))
        .unwrap();
        // Real Monad sUSDe quiet-minute prices across 60 seconds of pure time decay.
        let t0 = 1_793_308_500_000_000_000;
        let t1 = 1_793_308_560_000_000_000;
        let ask0_t0 = 0.989_238_274_143_622;
        let ask0_t1 = 0.989_238_356_628_191;
        let projected = model.implied_price_at(ask0_t0, t0, t1);
        assert!(
            (projected - ask0_t1).abs() < 1e-8,
            "projected={projected} actual={ask0_t1}"
        );
    }
}
