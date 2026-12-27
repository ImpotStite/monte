//! A pool drawn as a book of levels.
//!
//! Each tick `t` covers prices from `1.0001^t` to `1.0001^(t+1)`, one basis
//! point, and the liquidity active over it is constant. Its level holds the
//! base (`currency0`) the pool would trade moving its price across that range:
//!
//! Uniswap shows the far edge before fees. Bid size includes the seller's
//! input fee. Slipstream embeds fees in prices too. Levels are keyed by tick, so a
//! swap within a tick changes only the two levels of the tick it ends in, and
//! one that crosses `k` ticks changes about `k + 1` on each side. Ticks further
//! than [`DEPTH_TICKS`] from the pool's tick are left out.
use super::math::{MAX_TICK, MIN_TICK, amount0, sqrt_price, sqrt_price_x96_at_tick};
use super::pool::PoolState;
use super::{ClmmMarket, EventContext, PoolChange};
use monte_core::Side;
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{
    BlockchainAttrs, BookCurves, BookUpdate, CurveRange, FeedBookLevel, LevelCurve,
    MultiLevelBookUpdate, TradeUpdate,
};
use monte_venues::clmm::math::{raw_price_scale, token0_price};
use anyhow::Result;
use std::collections::{BTreeMap, HashMap};

/// How many ticks either side of the pool's tick the book shows: about 5%.
pub(crate) const DEPTH_TICKS: i32 = 500;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Level {
    pub price: f64,
    pub quantity: f64,
    pub curve: CurveRange,
}

/// The levels of one side, by tick.
pub(crate) type Levels = BTreeMap<i32, Level>;

#[derive(Clone)]
pub(crate) struct PoolBook {
    market: ClmmMarket,
    pool: PoolState,
    bids: Levels,
    asks: Levels,
    /// Square-root prices of tick boundaries, computed exactly once each.
    sqrt_prices: HashMap<i32, f64>,
}

impl PoolBook {
    pub(crate) fn new(market: ClmmMarket, pool: PoolState) -> Result<Self> {
        let mut book = Self {
            market,
            pool,
            bids: Levels::new(),
            asks: Levels::new(),
            sqrt_prices: HashMap::new(),
        };
        let (bids, asks) = book.draw()?;
        book.bids = bids;
        book.asks = asks;
        Ok(book)
    }

    pub(crate) fn market(&self) -> &ClmmMarket {
        &self.market
    }

    pub(crate) fn pool(&self) -> &PoolState {
        &self.pool
    }

    #[cfg(test)]
    pub(crate) fn bids(&self) -> &Levels {
        &self.bids
    }

    #[cfg(test)]
    pub(crate) fn asks(&self) -> &Levels {
        &self.asks
    }

    /// Apply one change, returning what it did to the book: for a swap, its
    /// trade and then the levels it moved; otherwise the levels alone.
    pub(crate) fn apply(
        &mut self,
        change: &PoolChange,
        ctx: &EventContext,
    ) -> Result<Vec<MarketDataUpdate>> {
        let mut updates = Vec::new();
        match change {
            PoolChange::Swap {
                fee_pips,
                amount0,
                amount1,
                sqrt_price_x96,
                liquidity,
                tick,
            } => {
                if let Some(trade) = self.trade(*amount0, *amount1, *fee_pips, ctx.timestamp_ns) {
                    updates.push(MarketDataUpdate::trade_update(
                        self.market.instrument.as_str(),
                        trade,
                    ));
                }
                self.pool.swap(sqrt_price_x96.clone(), *liquidity, *tick);
            }
            PoolChange::Liquidity {
                lower,
                upper,
                delta,
            } => self.pool.modify(*lower, *upper, *delta)?,
            PoolChange::ProtocolFee(protocol_fee) => {
                self.pool.protocol_fee = *protocol_fee;
            }
        }
        let changes = self.redraw(ctx)?;
        if !changes.is_empty() {
            updates.push(MarketDataUpdate::multi_level_book_update(
                self.market.instrument.as_str(),
                MultiLevelBookUpdate::new(ctx.timestamp_ns, changes),
            ));
        }
        Ok(updates)
    }

    /// Replace the pool's state wholesale, as a check against the chain does.
    /// Nothing is published for the change, as with Crystal's repair: a live
    /// feed corrects each level the next time an update sets it, and the
    /// whole book at its next re-seed. Leaves the book untouched if drawing
    /// the replacement fails.
    pub(crate) fn reset(&mut self, pool: PoolState) -> Result<()> {
        let previous = std::mem::replace(&mut self.pool, pool);
        match self.draw() {
            Ok((bids, asks)) => {
                self.bids = bids;
                self.asks = asks;
                Ok(())
            }
            Err(error) => {
                self.pool = previous;
                Err(error)
            }
        }
    }

    /// Update the live pool's dynamic swap fee (e.g. Slipstream `swapFeeManager`)
    /// and return any level diff (`MultiLevelBookUpdate`) between the previous
    /// and newly drawn books. Rolls back `dynamic_fee_pips` cleanly on `Err`.
    pub(crate) fn set_dynamic_fee_pips(
        &mut self,
        fee: Option<u32>,
        timestamp_ns: u64,
        block_number: u64,
    ) -> Result<Option<MarketDataUpdate>> {
        let previous = self.pool.dynamic_fee_pips;
        self.pool.dynamic_fee_pips = fee;
        match self.draw() {
            Ok((bids, asks)) => {
                let attrs = BlockchainAttrs::new_optional(block_number, None, 0);
                let mut changes = diff(Side::Buy, &self.bids, &bids, timestamp_ns, &attrs);
                changes.extend(diff(Side::Sell, &self.asks, &asks, timestamp_ns, &attrs));
                self.bids = bids;
                self.asks = asks;
                if changes.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(MarketDataUpdate::multi_level_book_update(
                        self.market.instrument.as_str(),
                        MultiLevelBookUpdate::new(timestamp_ns, changes),
                    )))
                }
            }
            Err(error) => {
                self.pool.dynamic_fee_pips = previous;
                Err(error)
            }
        }
    }

    /// Update the live pool's Slipstream unstaked LP fee skim (`unstakedFee()`).
    pub(crate) fn set_unstaked_fee_pips(&mut self, fee: Option<u32>) {
        self.pool.unstaked_fee_pips = fee;
    }

    /// The whole book, best levels first, with the curve range each level
    /// covers.
    pub(crate) fn book_snapshot(&self, timestamp_ns: u64) -> BookSnapshot {
        let level = |level: &Level| FeedBookLevel::aggregate(level.price, level.quantity);
        let curve = |level: &Level| LevelCurve {
            price: level.price,
            curve: level.curve,
        };
        BookSnapshot::new(
            timestamp_ns,
            self.market.instrument.as_str(),
            self.bids.values().rev().map(level).collect::<Vec<_>>(),
            self.asks.values().map(level).collect::<Vec<_>>(),
        )
        .with_curves(BookCurves {
            bids: self.bids.values().rev().map(curve).collect(),
            asks: self.asks.values().map(curve).collect(),
        })
    }

    /// A swap's trade, from the swapper's side: a swapper who got the named
    /// base (`currency0`, or `currency1` when inverted) bought it. `None` for
    /// a swap that moved nothing of one side.
    fn trade(
        &self,
        amount0: i128,
        amount1: i128,
        fee_pips: Option<u32>,
        timestamp_ns: u64,
    ) -> Option<TradeUpdate> {
        if amount0 == 0 || amount1 == 0 {
            return None;
        }
        let (base, quote) = if self.market.inverted {
            (
                amount1 as f64 / self.quote_scale(),
                amount0 as f64 / self.base_scale(),
            )
        } else {
            (
                amount0 as f64 / self.base_scale(),
                amount1 as f64 / self.quote_scale(),
            )
        };
        let side = if base > 0.0 { Side::Buy } else { Side::Sell };
        let gross = (quote / base).abs();
        let price = if matches!(self.market.fees, super::Fees::Slipstream { .. }) {
            gross
        } else {
            let (sell0, sell1) = self.market.fees.swap_fees(self.pool.protocol_fee, None);
            let fee = fee_pips.unwrap_or(if amount0 < 0 { sell0 } else { sell1 });
            let input = if amount0 < 0 { amount0 } else { amount1 };
            monte_venues::clmm::math::pre_fee_swap_price(side, gross, input.unsigned_abs(), fee)?
        };
        Some(TradeUpdate::new(timestamp_ns, side, price, base.abs()))
    }

    fn base_scale(&self) -> f64 {
        10_f64.powi(self.market.base_decimals as i32)
    }

    fn quote_scale(&self) -> f64 {
        10_f64.powi(self.market.quote_decimals as i32)
    }

    /// The square-root price at `tick`'s lower boundary.
    fn sqrt_at(&mut self, tick: i32) -> f64 {
        let tick = tick.clamp(MIN_TICK, MAX_TICK);
        *self
            .sqrt_prices
            .entry(tick)
            .or_insert_with(|| sqrt_price(&sqrt_price_x96_at_tick(tick)))
    }

    /// Both sides of the book the pool's state draws.
    fn draw(&mut self) -> Result<(Levels, Levels)> {
        let center = self.pool.tick;
        let from = (center - DEPTH_TICKS).max(MIN_TICK);
        let to = (center + DEPTH_TICKS + 1).min(MAX_TICK);
        let liquidity = self.pool.liquidity_by_tick(from, to)?;
        let (bid_fee, ask_fee) = self
            .market
            .fees
            .swap_fees(self.pool.protocol_fee, self.pool.dynamic_fee_pips);
        // A direction whose fee takes the whole input trades nothing: it
        // shows no levels, rather than a zero or infinite price.
        let denominator = monte_venues::univ4::PIPS_DENOMINATOR;
        let (show_bids, show_asks) = (bid_fee < denominator, ask_fee < denominator);
        let pips = f64::from(denominator);
        let bid_keep = 1.0 - f64::from(bid_fee) / pips;
        let ask_keep = 1.0 - f64::from(ask_fee) / pips;
        let price_scale = raw_price_scale(self.market.quote_decimals, self.market.base_decimals);
        let base_scale = self.base_scale();
        let price = sqrt_price(&self.pool.sqrt_price_x96);

        let mut bids = Levels::new();
        let mut asks = Levels::new();
        for (tick, liquidity) in (from..to).zip(liquidity) {
            if liquidity == 0 {
                continue;
            }
            let liquidity = liquidity as f64;
            let lower = self.sqrt_at(tick);
            let upper = self.sqrt_at(tick + 1);
            let split = price.clamp(lower, upper);
            let (bid_range, ask_range) = match tick.cmp(&center) {
                std::cmp::Ordering::Less => ((lower, upper), (upper, upper)),
                std::cmp::Ordering::Greater => ((lower, lower), (lower, upper)),
                std::cmp::Ordering::Equal => ((lower, split), (split, upper)),
            };
            // A seller pays the fee in base, so selling the range takes more
            // base than the curve absorbs.
            // Ranges run from where a taker starts to where it ends: down
            // from the price for a bid, up from it for an ask.
            let sold = amount0(liquidity, bid_range.0, bid_range.1) / bid_keep / base_scale;
            if show_bids && sold > 0.0 {
                let far = token0_price(bid_range.0, price_scale);
                let near = token0_price(bid_range.1, price_scale);
                bids.insert(
                    tick,
                    Level {
                        price: far * bid_keep,
                        quantity: sold,
                        curve: CurveRange::new(near, far),
                    },
                );
            }
            let bought = amount0(liquidity, ask_range.0, ask_range.1) / base_scale;
            if show_asks && bought > 0.0 {
                let near = token0_price(ask_range.0, price_scale);
                let far = token0_price(ask_range.1, price_scale);
                asks.insert(
                    tick,
                    Level {
                        price: far / ask_keep,
                        quantity: bought,
                        curve: CurveRange::new(near, far),
                    },
                );
            }
        }
        // Inversion uses the input fee to recover the other token's amount.
        // Publish the pre-fee edge only after both quantities are final.
        let (mut bids, mut asks) = self.orient(bids, asks);
        if !matches!(self.market.fees, super::Fees::Slipstream { .. }) {
            let (sell, buy) = if self.market.inverted {
                (ask_fee, bid_fee)
            } else {
                (bid_fee, ask_fee)
            };
            let grid = monte_feed::ClmmGrid {
                tick: center,
                tick_spacing: self.market.tick_spacing,
                token0_decimals: self.market.base_decimals,
                token1_decimals: self.market.quote_decimals,
                inverted: self.market.inverted,
            };
            for level in bids
                .values_mut()
                .next_back()
                .into_iter()
                .chain(asks.values_mut().next())
            {
                level.curve.grid = Some(grid);
            }
            for (levels, fee) in [(&mut bids, sell), (&mut asks, buy)] {
                for level in levels.values_mut() {
                    level.price = level.curve.far_price;
                    level.curve.swap_fee_pips = Some(fee);
                }
            }
        }
        Ok((bids, asks))
    }

    /// A pool whose base is `currency1` is drawn with that token as the base.
    /// The pool's own price is base per quote, so each level's price flips
    /// and the two sides swap. Keys are negated so both maps still run in
    /// ascending price order (bids worst-to-best, asks best-to-worst), as
    /// `book_snapshot` expects.
    fn orient(&self, bids: Levels, asks: Levels) -> (Levels, Levels) {
        if !self.market.inverted {
            return (bids, asks);
        }
        let flip = |levels: Levels, side: Side| -> Levels {
            levels
                .into_iter()
                .map(|(tick, level)| (-tick, invert_level(&level, side)))
                .collect()
        };
        (flip(asks, Side::Sell), flip(bids, Side::Buy))
    }

    /// Redraw the book, returning each level that changed, in book order.
    fn redraw(&mut self, ctx: &EventContext) -> Result<Vec<BookUpdate>> {
        let (bids, asks) = self.draw()?;
        let attrs = BlockchainAttrs {
            block_number: ctx.block_number,
            transaction_index: Some(ctx.transaction_index),
            log_index: ctx.log_index,
            transaction_hash: Some(ctx.transaction_hash.clone()),
        };
        let mut changes = diff(Side::Buy, &self.bids, &bids, ctx.timestamp_ns, &attrs);
        changes.extend(diff(
            Side::Sell,
            &self.asks,
            &asks,
            ctx.timestamp_ns,
            &attrs,
        ));
        self.bids = bids;
        self.asks = asks;
        Ok(changes)
    }
}

/// The same level priced in the other currency: `currency0` per `currency1`.
///
/// `side` is the level's side before inverting. Over a range the pool
/// trades `currency1` at the geometric mean of the range's edges before the
/// fee: `amount1 = amount0 * sqrt(near * far)`. The fee is charged on the
/// input, so it stays on the side that pays it:
///
/// - a straight bid (a seller puts in `currency0`, fee included) becomes an
///   ask: a buyer takes `currency1` out, which carries no fee;
/// - a straight ask (a buyer takes `currency0` out) becomes a bid: a seller
///   puts `currency1` in and pays the fee on it.
///
/// The level's price and range flip; the range keeps its order, near to far.
fn invert_level(level: &Level, side: Side) -> Level {
    let mean = (level.curve.near_price * level.curve.far_price).sqrt();
    let quantity = match side {
        // price = far * keep, quantity = amount0 / keep.
        Side::Buy => level.quantity * (level.price / level.curve.far_price) * mean,
        // price = far / keep, quantity = amount0.
        Side::Sell => level.quantity * mean / (level.curve.far_price / level.price),
    };
    Level {
        price: 1.0 / level.price,
        quantity,
        curve: CurveRange::new(1.0 / level.curve.near_price, 1.0 / level.curve.far_price),
    }
}

/// What turns `old` into `new` on one side, best level first. A tick whose
/// price moved (a fee change) is two changes: its old price emptied, its new
/// one filled. A level whose quantity or range changed is one.
fn diff(
    side: Side,
    old: &Levels,
    new: &Levels,
    timestamp_ns: u64,
    attrs: &BlockchainAttrs,
) -> Vec<BookUpdate> {
    let mut changes: Vec<(f64, f64, f64, Option<CurveRange>)> = Vec::new();
    for (tick, before) in old {
        match new.get(tick) {
            Some(after) if after.price == before.price => {
                if after != before {
                    changes.push((
                        before.price,
                        before.quantity,
                        after.quantity,
                        Some(after.curve),
                    ));
                }
            }
            Some(after) => {
                changes.push((before.price, before.quantity, 0.0, None));
                changes.push((after.price, 0.0, after.quantity, Some(after.curve)));
            }
            None => changes.push((before.price, before.quantity, 0.0, None)),
        }
    }
    for (tick, after) in new {
        if !old.contains_key(tick) {
            changes.push((after.price, 0.0, after.quantity, Some(after.curve)));
        }
    }
    match side {
        Side::Buy => changes.sort_by(|a, b| b.0.total_cmp(&a.0)),
        Side::Sell => changes.sort_by(|a, b| a.0.total_cmp(&b.0)),
    }
    changes
        .into_iter()
        .map(|(price, before, after, curve)| {
            BookUpdate::new(timestamp_ns, side, price, before, after)
                .with_blockchain_attrs(attrs.clone())
                .with_curve(curve)
        })
        .collect()
}

#[cfg(test)]
#[path = "book_tests.rs"]
pub(crate) mod tests;
