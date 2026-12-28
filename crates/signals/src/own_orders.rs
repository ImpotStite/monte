//! The strategy's own resting orders, as a signal sees them.
//!
//! A live venue's book shows every resting order, ours included, so a signal
//! that prices the rest of the market takes our quantity back off it. The
//! strategy hands the graph its orders the venue has on the book; signal
//! sampling and simulation hand it none, since the recorded books they replay
//! never show this strategy's orders.

use monte_core::Side;
use monte_feed::FeedBookLevel;

/// Prices within this relative distance are one level: an order's price and
/// the book's can differ in the last bits after tick rounding.
const SAME_PRICE_RELATIVE_TOLERANCE: f64 = 1e-9;

/// Levels per side a signal keeps to recompute when only our orders change.
/// Our orders rest on a handful of levels at most; a side whose kept levels
/// are all ours is treated as empty.
const KEPT_LEVELS: usize = 16;

/// Raw levels a reader of `depth` levels without our orders may need: it
/// passes over each level that is entirely ours.
pub(crate) const fn raw_depth(depth: usize) -> usize {
    depth.saturating_add(KEPT_LEVELS - 1)
}

/// Our resting quantity on one instrument, summed by price, best price first
/// on each side.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OwnRestingOrders {
    bids: Vec<OwnLevel>,
    asks: Vec<OwnLevel>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OwnLevel {
    pub price: f64,
    pub quantity: f64,
}

impl OwnRestingOrders {
    /// Orders as `(side, price, remaining quantity)`. Orders at one price
    /// are summed; a non-positive or non-finite quantity or price is skipped.
    pub fn from_orders(orders: impl IntoIterator<Item = (Side, f64, f64)>) -> Self {
        let mut own = Self::default();
        for (side, price, quantity) in orders {
            if !(price.is_finite() && price > 0.0 && quantity.is_finite() && quantity > 0.0) {
                continue;
            }
            let levels = match side {
                Side::Buy => &mut own.bids,
                Side::Sell => &mut own.asks,
            };
            match levels
                .iter_mut()
                .find(|level| same_price(level.price, price))
            {
                Some(level) => level.quantity += quantity,
                None => levels.push(OwnLevel { price, quantity }),
            }
        }
        own.bids.sort_by(|a, b| b.price.total_cmp(&a.price));
        own.asks.sort_by(|a, b| a.price.total_cmp(&b.price));
        own
    }

    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    pub fn levels(&self, side: Side) -> &[OwnLevel] {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }

    /// Our resting quantity at `price` on `side`.
    pub fn quantity_at(&self, side: Side, price: f64) -> f64 {
        self.levels(side)
            .iter()
            .find(|level| same_price(level.price, price))
            .map_or(0.0, |level| level.quantity)
    }

    /// What other traders rest of a book level's `quantity` at `price`, or
    /// `None` when the level is entirely ours.
    ///
    /// A walk down `side` reads both books in step: it starts `next_own` at 0
    /// and passes it back for each worse price, so our orders are gone through
    /// once per walk rather than once per level.
    #[inline]
    pub(crate) fn others_quantity(
        &self,
        side: Side,
        price: f64,
        quantity: f64,
        next_own: &mut usize,
    ) -> Option<f64> {
        let own = self.levels(side);
        while let Some(ours) = own.get(*next_own) {
            if same_price(ours.price, price) {
                let others = quantity - ours.quantity;
                // Ignore rounding residue after removing our whole quantity.
                return (others > quantity * 1e-9).then_some(others);
            }
            let ahead = match side {
                Side::Buy => ours.price > price,
                Side::Sell => ours.price < price,
            };
            if !ahead {
                break;
            }
            *next_own += 1;
        }
        Some(quantity)
    }
}

#[inline]
pub(crate) fn same_price(a: f64, b: f64) -> bool {
    (a - b).abs() <= SAME_PRICE_RELATIVE_TOLERANCE * a.abs().max(b.abs())
}

/// One aggregate book level, kept by a signal that takes our orders off it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct KeptLevel {
    pub(crate) price: f64,
    pub(crate) quantity: f64,
}

impl From<&FeedBookLevel> for KeptLevel {
    fn from(level: &FeedBookLevel) -> Self {
        Self {
            price: level.price,
            quantity: level.quantity(),
        }
    }
}

/// Replaces `kept` with the best `count` of a side's `levels`.
fn keep_levels<'a>(
    kept: &mut Vec<KeptLevel>,
    levels: impl IntoIterator<Item = &'a FeedBookLevel>,
    count: usize,
) {
    kept.clear();
    kept.extend(levels.into_iter().take(count).map(KeptLevel::from));
}

/// Retain enough raw levels to handle an order-only update, but compute
/// only as many external levels as subscribers actually read.
#[derive(Clone, Debug, Default)]
struct CachedSide {
    depth: usize,
    raw: Vec<KeptLevel>,
    adjusted: Vec<KeptLevel>,
    has_own: bool,
}

impl CachedSide {
    fn refresh(&mut self, side: Side, own: Option<&OwnRestingOrders>) {
        let own = own.filter(|orders| !orders.levels(side).is_empty());
        self.has_own = own.is_some();
        let Some(own) = own else { return };
        self.adjusted.clear();
        // Preserve the original per-reader cutoff, even when another
        // subscriber requests a much deeper level on this side.
        let (mut skipped, mut next_own) = (0, 0);
        for level in &self.raw {
            let others = own.others_quantity(side, level.price, level.quantity, &mut next_own);
            if let Some(quantity) = others {
                self.adjusted.push(KeptLevel {
                    price: level.price,
                    quantity,
                });
                if self.adjusted.len() == self.depth {
                    break;
                }
            } else {
                skipped += 1;
                if skipped == KEPT_LEVELS {
                    break;
                }
            }
        }
    }

    fn get(&self, index: usize) -> Option<KeptLevel> {
        if self.has_own {
            self.adjusted.get(index).copied()
        } else {
            self.raw.get(index).copied()
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct AdjustedBook {
    bid: CachedSide,
    ask: CachedSide,
}

impl AdjustedBook {
    pub(crate) fn request(&mut self, [bids, asks]: [usize; 2]) {
        self.bid.depth = self.bid.depth.max(bids);
        self.ask.depth = self.ask.depth.max(asks);
    }

    pub(crate) fn capture(&mut self, feed: &monte_feed::Feed, own: Option<&OwnRestingOrders>) {
        if self.bid.depth > 0 {
            keep_levels(
                &mut self.bid.raw,
                feed.buy_book().levels(),
                raw_depth(self.bid.depth),
            );
        }
        if self.ask.depth > 0 {
            keep_levels(
                &mut self.ask.raw,
                feed.sell_book().levels(),
                raw_depth(self.ask.depth),
            );
        }
        self.refresh(own);
    }

    pub(crate) fn refresh(&mut self, own: Option<&OwnRestingOrders>) {
        self.bid.refresh(Side::Buy, own);
        self.ask.refresh(Side::Sell, own);
    }

    pub(crate) fn level(&self, side: Side, index: usize) -> Option<KeptLevel> {
        match side {
            Side::Buy => self.bid.get(index),
            Side::Sell => self.ask.get(index),
        }
    }

    pub(crate) fn best(&self) -> (Option<KeptLevel>, Option<KeptLevel>) {
        (self.bid.get(0), self.ask.get(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_orders_at_one_price_and_sorts_best_first() {
        let own = OwnRestingOrders::from_orders([
            (Side::Buy, 0.009035, 1_000.0),
            (Side::Buy, 0.009040000000000001, 4_000.0),
            (Side::Buy, 0.00904, 500.0),
            (Side::Sell, 0.009050, 2_000.0),
            (Side::Sell, 0.009045, 3_000.0),
        ]);
        assert_eq!(
            own.levels(Side::Buy),
            &[
                OwnLevel {
                    price: 0.009040000000000001,
                    quantity: 4_500.0
                },
                OwnLevel {
                    price: 0.009035,
                    quantity: 1_000.0
                },
            ]
        );
        assert_eq!(own.levels(Side::Sell)[0].price, 0.009045);
        assert_eq!(own.quantity_at(Side::Buy, 0.00904), 4_500.0);
        assert_eq!(own.quantity_at(Side::Sell, 0.00904), 0.0);
    }

    #[test]
    fn skips_empty_and_invalid_orders() {
        let own = OwnRestingOrders::from_orders([
            (Side::Buy, 1.0, 0.0),
            (Side::Buy, 0.0, 5.0),
            (Side::Sell, f64::NAN, 5.0),
            (Side::Sell, 2.0, f64::INFINITY),
        ]);
        assert!(own.is_empty());
    }
}
