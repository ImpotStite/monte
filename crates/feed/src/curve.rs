//! A level drawn from an AMM curve rather than from resting orders.
//!
//! A concentrated-liquidity pool (Uniswap v3 and v4) holds constant liquidity
//! between two prices, and over that range trades along `x * y = L^2`. A venue
//! that draws such a pool as a book of levels gives each level the range it
//! covers as a [`CurveRange`]: the price a taker starts at (`near_price`) and
//! the one it ends at having taken the whole level (`far_price`), both before
//! the pool's fee. Uniswap displays the far price and carries the input
//! fee separately. Slipstream includes the fee in the level price.
//!
//! A feed keeps each side's ranges in a [`CurveTable`] beside its levels, a
//! level update carries its level's range, and a book snapshot lists them in
//! [`BookCurves`].
//!
//! With the range, a level's quantity, and its price, the exact cost of any
//! part of the level follows: the liquidity from the quantity and the range,
//! and any embedded fee from `price / far_price`. Prices are in quote per base, and
//! quantities in base, as everywhere else in a feed; the curve is the same
//! shape in those units as in the pool's raw ones.
use monte_core::Side;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

/// Pool coordinates used to snap post-only orders. Only the best levels
/// carry these so a change of current tick does not redraw the entire book.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClmmGrid {
    pub tick: i32,
    pub tick_spacing: i32,
    pub token0_decimals: u32,
    pub token1_decimals: u32,
    pub inverted: bool,
}

/// The stretch of an AMM curve one level covers, before fees.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct CurveRange {
    /// Where a taker of the level starts: the pool's price, for the level
    /// the price is in.
    pub near_price: f64,
    /// Where a taker who took the whole level ends.
    pub far_price: f64,
    /// Input fee in millionths for this direction on pre-fee Uniswap books.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_fee_pips: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grid: Option<ClmmGrid>,
}

impl CurveRange {
    pub fn new(near_price: f64, far_price: f64) -> Self {
        Self {
            near_price,
            far_price,
            swap_fee_pips: None,
            grid: None,
        }
    }

    /// The quote a taker pays (asks) or receives (bids) for the first
    /// `quantity` of a level on `side` holding `level_quantity` at
    /// `level_price`. `quantity` past the level is priced at its far edge.
    pub fn notional_for_quantity(
        &self,
        side: Side,
        level_price: f64,
        level_quantity: f64,
        quantity: f64,
    ) -> f64 {
        let quantity = quantity.max(0.0);
        let Some(curve) = self.solve(side, level_price, level_quantity) else {
            return quantity * level_price;
        };
        let taken = quantity.min(level_quantity);
        let past = (quantity - taken) * level_price;
        let near = curve.near;
        match side {
            // A buyer takes base out; the curve's price rises from near.
            Side::Sell => {
                let end = 1.0 / (1.0 / near - taken / curve.liquidity);
                curve.liquidity * (end - near) / curve.keep + past
            }
            // A seller puts base in, less the fee; the price falls from near.
            Side::Buy => {
                let end = 1.0 / (1.0 / near + taken * curve.keep / curve.liquidity);
                curve.liquidity * (near - end) + past
            }
        }
    }

    /// The base a taker gets (asks) or gives (bids) for `notional` of quote,
    /// the inverse of [`Self::notional_for_quantity`].
    pub fn quantity_for_notional(
        &self,
        side: Side,
        level_price: f64,
        level_quantity: f64,
        notional: f64,
    ) -> f64 {
        let notional = notional.max(0.0);
        let Some(curve) = self.solve(side, level_price, level_quantity) else {
            return notional / level_price;
        };
        let whole = self.notional_for_quantity(side, level_price, level_quantity, level_quantity);
        if notional >= whole {
            return level_quantity + (notional - whole) / level_price;
        }
        let near = curve.near;
        match side {
            Side::Sell => {
                let end = near + notional * curve.keep / curve.liquidity;
                curve.liquidity * (1.0 / near - 1.0 / end)
            }
            Side::Buy => {
                let end = near - notional / curve.liquidity;
                curve.liquidity * (1.0 / end - 1.0 / near) / curve.keep
            }
        }
    }

    /// The level's liquidity and fee, in square-root price terms, or `None`
    /// for a range or level that does not describe a curve, which is then
    /// priced flat at `level_price`.
    fn solve(&self, side: Side, level_price: f64, level_quantity: f64) -> Option<Solved> {
        let near = self.near_price.sqrt();
        let far = self.far_price.sqrt();
        // What of the level's price is the fee: a bid is the far price net
        // of it, an ask the far price grossed up by it.
        let keep = match side {
            Side::Buy => level_price / self.far_price,
            Side::Sell => self.far_price / level_price,
        };
        let usable = near.is_finite()
            && far.is_finite()
            && near > 0.0
            && far > 0.0
            && near != far
            && level_quantity > 0.0
            && keep > 0.0
            && keep <= 1.0;
        if !usable {
            return None;
        }
        // The base the curve trades over the range: all of the level for an
        // ask, the level less the seller's fee for a bid.
        let curve_base = match side {
            Side::Sell => level_quantity,
            Side::Buy => level_quantity * keep,
        };
        let liquidity = curve_base / (1.0 / near.min(far) - 1.0 / near.max(far));
        Some(Solved {
            near,
            keep,
            liquidity,
        })
    }
}

/// The curve ranges of one side's levels, by level price, for a book drawn
/// from an AMM pool.
///
/// The ranges live beside the levels rather than on them: a level is 32
/// bytes, and a deep side moves its levels on every insert and removal, so a
/// field every venue's levels carried for the few drawn from a pool would
/// cost every venue. Every other book's table is empty and unallocated. A
/// clone shares the table until one side changes it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CurveTable(Option<Arc<HashMap<u64, CurveRange>>>);

impl CurveTable {
    /// The range of the level at `price`, if it has one.
    pub fn get(&self, price: f64) -> Option<CurveRange> {
        self.0.as_ref()?.get(&price.to_bits()).copied()
    }

    pub fn is_empty(&self) -> bool {
        self.0.as_ref().is_none_or(|table| table.is_empty())
    }

    /// Record that the level at `price` now holds `quantity` and covers
    /// `curve`. A level emptied, or set without a range, drops any range it
    /// had; only setting one allocates.
    pub(crate) fn set(&mut self, price: f64, quantity: f64, curve: Option<CurveRange>) {
        let key = price.to_bits();
        match curve.filter(|_| quantity > 0.0) {
            Some(curve) => {
                let table = self.0.get_or_insert_with(Default::default);
                if table.get(&key) != Some(&curve) {
                    Arc::make_mut(table).insert(key, curve);
                }
            }
            None => {
                if let Some(table) = &mut self.0
                    && table.contains_key(&key)
                {
                    Arc::make_mut(table).remove(&key);
                }
            }
        }
    }

    /// A side's table from the ranges a book snapshot lists.
    pub(crate) fn from_levels(curves: &[LevelCurve]) -> Self {
        if curves.is_empty() {
            return Self::default();
        }
        Self(Some(Arc::new(
            curves
                .iter()
                .map(|level| (level.price.to_bits(), level.curve))
                .collect(),
        )))
    }
}

/// A level's curve range, by the level's price, as a book snapshot lists it.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct LevelCurve {
    pub price: f64,
    pub curve: CurveRange,
}

/// The curve ranges a book snapshot's levels cover, for a book drawn from an
/// AMM pool: each side's, by level price.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BookCurves {
    pub bids: Vec<LevelCurve>,
    pub asks: Vec<LevelCurve>,
}

/// A level's curve in square-root price terms.
struct Solved {
    /// The square root of the near price.
    near: f64,
    /// One less the fee.
    keep: f64,
    liquidity: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An ask from 100 to 101 before a 0.3% fee, holding what L = 1,000
    /// trades over it.
    fn ask() -> (CurveRange, f64, f64) {
        let (near, far) = (100.0_f64, 101.0_f64);
        let quantity = 1_000.0 * (1.0 / near.sqrt() - 1.0 / far.sqrt());
        (CurveRange::new(near, far), far / 0.997, quantity)
    }

    fn bid() -> (CurveRange, f64, f64) {
        let (near, far) = (100.0_f64, 99.0_f64);
        let curve_base = 1_000.0 * (1.0 / far.sqrt() - 1.0 / near.sqrt());
        (CurveRange::new(near, far), far * 0.997, curve_base / 0.997)
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * a.abs().max(b.abs())
    }

    /// Taking a whole ask costs the curve's quote over the range, grossed up
    /// by the fee: L * (sqrt(far) - sqrt(near)) / 0.997.
    #[test]
    fn a_whole_ask_costs_the_curve_plus_the_fee() {
        let (curve, price, quantity) = ask();
        let cost = curve.notional_for_quantity(Side::Sell, price, quantity, quantity);
        assert!(close(cost, 1_000.0 * (101f64.sqrt() - 10.0) / 0.997));
        // On average, better than the level's price.
        assert!(cost / quantity < price);
    }

    #[test]
    fn a_whole_bid_pays_the_curve_net_of_the_fee() {
        let (curve, price, quantity) = bid();
        let proceeds = curve.notional_for_quantity(Side::Buy, price, quantity, quantity);
        assert!(close(proceeds, 1_000.0 * (10.0 - 99f64.sqrt())));
        assert!(proceeds / quantity > price);
    }

    /// The first part of a level is cheaper than the rest: the price moves
    /// along the curve as it is taken.
    #[test]
    fn the_first_part_of_a_level_is_cheaper_than_the_rest() {
        let (curve, price, quantity) = ask();
        let first = curve.notional_for_quantity(Side::Sell, price, quantity, 0.3 * quantity);
        let whole = curve.notional_for_quantity(Side::Sell, price, quantity, quantity);
        let first_average = first / (0.3 * quantity);
        let rest_average = (whole - first) / (0.7 * quantity);
        assert!(first_average < rest_average);
        // Starting at the near price grossed up by the fee.
        assert!(first_average > 100.0 / 0.997);
    }

    #[test]
    fn quantity_for_notional_inverts_notional_for_quantity() {
        for (side, (curve, price, quantity)) in [(Side::Sell, ask()), (Side::Buy, bid())] {
            for share in [0.1, 0.5, 0.9, 1.0] {
                let notional = curve.notional_for_quantity(side, price, quantity, share * quantity);
                let back = curve.quantity_for_notional(side, price, quantity, notional);
                assert!(close(back, share * quantity), "{side:?} {share}");
            }
        }
    }

    /// Past the level, more is priced at the level's price, as a flat level
    /// would be.
    #[test]
    fn past_the_level_is_its_price() {
        let (curve, price, quantity) = ask();
        let whole = curve.notional_for_quantity(Side::Sell, price, quantity, quantity);
        let more = curve.notional_for_quantity(Side::Sell, price, quantity, quantity + 2.0);
        assert!(close(more - whole, 2.0 * price));
    }

    /// A level stays 32 bytes: ranges ride beside levels, not on them, so a
    /// venue that never draws a pool does not pay for them.
    #[test]
    fn a_level_is_32_bytes() {
        assert_eq!(std::mem::size_of::<crate::FeedBookLevel>(), 32);
    }

    /// A level update sets its level's range, an empty level or an ordinary
    /// update drops it, and a book that never sees one never allocates.
    #[test]
    fn a_side_keeps_the_ranges_its_updates_carry() {
        use crate::{BookUpdate, Feed, MultiLevelBookUpdate};
        let range = CurveRange::new(100.0, 101.0);
        let mut feed = Feed::new("UNIV4.143.TEST_500");
        feed.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(
            1,
            vec![
                BookUpdate::new(1, Side::Sell, 101.3, 0.0, 5.0).with_curve(Some(range)),
                BookUpdate::new(1, Side::Sell, 102.3, 0.0, 5.0)
                    .with_curve(Some(CurveRange::new(101.0, 102.0))),
            ],
        ));
        assert_eq!(feed.sell_book().curves().get(101.3), Some(range));
        assert!(feed.buy_book().curves().is_empty());
        // Emptied: gone.
        feed.apply_book_update(&BookUpdate::new(2, Side::Sell, 102.3, 5.0, 0.0));
        assert_eq!(feed.sell_book().curves().get(102.3), None);
        // Set by an update without a range, as a trade the feed applies
        // itself would: the range no longer describes it.
        feed.update_level_quantity(3, Side::Sell, 101.3, 4.0);
        assert_eq!(feed.sell_book().curves().get(101.3), None);
        assert_eq!(feed.sell_book().quantity_at(101.3), 4.0);
    }

    #[test]
    fn a_snapshot_seeds_each_sides_ranges() {
        use crate::{Feed, FeedBookLevel};
        let curves = BookCurves {
            bids: vec![LevelCurve {
                price: 99.7,
                curve: CurveRange::new(100.0, 99.99),
            }],
            asks: vec![],
        };
        let feed = Feed::from_levels(
            "UNIV4.143.TEST_500",
            vec![FeedBookLevel::aggregate(99.7, 3.0)],
            vec![FeedBookLevel::aggregate(100.3, 3.0)],
        )
        .with_curves(Some(&curves));
        assert_eq!(
            feed.buy_book().curves().get(99.7),
            Some(CurveRange::new(100.0, 99.99))
        );
        assert!(feed.sell_book().curves().is_empty());
    }

    #[test]
    fn a_range_that_is_no_curve_is_priced_flat() {
        let flat = CurveRange::new(100.0, 100.0);
        assert_eq!(
            flat.notional_for_quantity(Side::Sell, 101.0, 5.0, 2.0),
            202.0
        );
        assert_eq!(
            flat.quantity_for_notional(Side::Sell, 101.0, 5.0, 202.0),
            2.0
        );
    }
}
