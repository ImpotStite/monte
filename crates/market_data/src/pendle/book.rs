//! Pendle V2 AMM pool drawn as a coupled PT or YT order book.
//!
//! Uses a 2-tier implied-APY grid:
//! - Near touch: 100 steps × `0.5 bp` (`0.00005` APY) per side (±0.50% APY).
//! - Deep book: 100 steps × `5.0 bp` (`0.0005` APY) per side (out to ±5.50% APY).
//!
//! Each slice `[Q_{k-1}, Q_k]` carries its **marginal telescoping price**
//! `ΔC_k / ΔQ_k` (for asks) or `ΔR_k / ΔQ_k` (for bids) in `accountingAsset`
//! (e.g. `USDe`), so walking to a grid point reproduces the
//! continuous swap cost before integer rounding and minimum fee checks, with
//! exact PT/YT duality for matching router fees (`P_YT_bid = 1 - P_PT_ask`, `P_YT_ask = 1 - P_PT_bid`).

use super::events::PendleEvent;
use super::math::{
    MAX_MARKET_PROPORTION, MarketPreCompute, PendlePoolState, calc_pt_trade,
    exchange_rate_from_implied_apy, max_sell_exchange_rate, net_pt_for_exchange_rate, pre_compute,
};
use crate::clmm::EventContext;
use anyhow::Result;
use monte_core::Side;
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{
    BlockchainAttrs, BookUpdate, FeedBookLevel, MultiLevelBookUpdate, PendleRedraw, ScalarUpdate,
    TradeUpdate,
};
use monte_venues::pendle::definition::PendleTokenKind;
use std::collections::BTreeMap;

/// Near-touch grid spacing: `0.5 bp` of implied APY (`0.00005`).
const STEP_FINE_APY: f64 = 0.000_05;
/// Coarse grid multiplier (`10 × 0.5 bp = 5.0 bp` of implied APY).
const COARSE_MULT: i64 = 10;
/// Number of fine steps per side (covers ±0.50% implied APY).
const FINE_STEPS: i64 = 100;
/// Number of coarse steps per side (covers an additional ±5.00% implied APY).
const COARSE_STEPS: i64 = 100;
/// Guard against integer overflow if `spot_implied_apy` spikes near maturity.
const MAX_GRID_INDEX: f64 = 1e12;
/// Above 1000% spot implied APY (typical only very close to maturity or on
/// distressed markets), fixed `0.5 bp` linear APY steps shrink below 1 ULP /
/// collapse depth; switch to a dimensionless 2-tier logit grid along the curve.
const MAX_APY_GRID_SPOT: f64 = 10.0;
/// Near-touch logit spacing for the high-APY / near-maturity fallback grid.
const STEP_FINE_LOGIT: f64 = 0.01;
/// Deep logit spacing for the high-APY / near-maturity fallback grid.
const STEP_COARSE_LOGIT: f64 = 0.1;

/// Key of the feed scalar that carries `pyIndex`: the accounting asset one `SY`
/// is worth.
pub(crate) const PY_INDEX_KEY: &str = "py_index";

/// Minimum quantity delta to emit a level or level diff.
const QTY_EPSILON: f64 = 1e-12;
/// Minimum valid level price (guards against zero-priced YT bids at `E == feeRate`).
const MIN_PRICE: f64 = 1e-9;

/// Static market parameters needed to draw one PT or YT book.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendleBookMarket {
    pub instrument: String,
    pub token_kind: PendleTokenKind,
    pub pt_decimals: u8,
    pub sy_decimals: u8,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Level {
    pub price: f64,
    pub quantity: f64,
}

/// Price-keyed side of the book (`price.to_bits()`, ascending because all prices
/// are strictly positive finite `f64`).
pub(crate) type Levels = BTreeMap<u64, Level>;

#[derive(Clone)]
pub(crate) struct PendlePoolBook {
    market: PendleBookMarket,
    pool: PendlePoolState,
    bids: Levels,
    asks: Levels,
}

impl PendlePoolBook {
    pub(crate) fn new(market: PendleBookMarket, pool: PendlePoolState, timestamp_ns: u64) -> Self {
        let (bids, asks) = draw_book(&market, &pool, timestamp_ns);
        Self {
            market,
            pool,
            bids,
            asks,
        }
    }

    pub(crate) fn market(&self) -> &PendleBookMarket {
        &self.market
    }

    pub(crate) fn pool(&self) -> &PendlePoolState {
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

    /// Apply one archived or live [`PendleEvent`], emitting a `TradeUpdate`
    /// (only when `Swap` is attributed to this `token_kind`) followed by the
    /// minimal `MultiLevelBookUpdate` diff.
    pub(crate) fn apply(
        &mut self,
        event: &PendleEvent,
        ctx: &EventContext,
    ) -> Result<Vec<MarketDataUpdate>> {
        let mut updates = Vec::new();
        let old_pt = self.pool.total_pt;
        let old_index = self.pool.py_index;
        match *event {
            PendleEvent::Swap {
                net_pt_out,
                net_sy_out,
                net_sy_to_reserve,
                last_ln_implied_rate,
                is_yt_trade,
                yt_amount,
                ..
            } => {
                let yt_amount = is_yt_trade.then(|| yt_amount.unwrap_or(net_pt_out.unsigned_abs()));
                if let Some(trade) = self.trade(net_pt_out, net_sy_out, yt_amount, ctx.timestamp_ns)
                {
                    updates.push(MarketDataUpdate::trade_update(
                        self.market.instrument.as_str(),
                        trade,
                    ));
                }
                self.pool.apply_swap(
                    net_pt_out,
                    net_sy_out,
                    net_sy_to_reserve,
                    last_ln_implied_rate,
                )?;
            }
            PendleEvent::Mint {
                net_lp_minted,
                net_sy_used,
                net_pt_used,
                last_ln_implied_rate,
                ..
            } => {
                self.pool.apply_mint(
                    net_lp_minted,
                    net_sy_used,
                    net_pt_used,
                    last_ln_implied_rate,
                )?;
            }
            PendleEvent::Burn {
                net_lp_burned,
                net_sy_out,
                net_pt_out,
                last_ln_implied_rate,
                ..
            } => {
                self.pool.apply_burn(
                    net_lp_burned,
                    net_sy_out,
                    net_pt_out,
                    last_ln_implied_rate,
                )?;
            }
            PendleEvent::UpdateImpliedRate { ln_implied_rate } => {
                self.pool.last_ln_implied_rate = ln_implied_rate;
            }
            PendleEvent::NewInterestIndex { py_index } => {
                self.pool.py_index = py_index;
            }
        }
        let attrs = BlockchainAttrs {
            block_number: ctx.block_number,
            transaction_index: Some(ctx.transaction_index),
            log_index: ctx.log_index,
            transaction_hash: Some(ctx.transaction_hash.clone()),
        };
        let pt_out = match *event {
            PendleEvent::Swap { net_pt_out, .. } => Some(net_pt_out),
            _ => None,
        };
        let cause = match event {
            PendleEvent::Swap { .. } => Some(PendleRedraw::Swap),
            PendleEvent::NewInterestIndex { .. } => Some(PendleRedraw::Reprice),
            PendleEvent::Mint { .. } | PendleEvent::Burn { .. }
                if old_pt > 0 && self.pool.total_pt > 0 =>
            {
                Some(PendleRedraw::Liquidity {
                    scale: self.pool.total_pt as f64 / old_pt as f64,
                })
            }
            _ => None,
        };
        updates.extend(self.redraw(ctx.timestamp_ns, attrs, cause, pt_out));
        updates.extend(self.index_change(old_index, ctx.timestamp_ns));
        Ok(updates)
    }

    /// `pyIndex` as a feed scalar, for signals. `None` before the pool is read.
    pub(crate) fn index_update(&self, timestamp_ns: u64) -> Option<MarketDataUpdate> {
        if self.pool.py_index == 0 {
            return None;
        }
        // The contract scales the index by 1e18 between raw token units.
        let decimals = f64::from(self.market.sy_decimals) - f64::from(self.market.pt_decimals);
        let index = self.pool.py_index as f64 / super::math::WAD * libm::pow(10.0, decimals);
        Some(MarketDataUpdate::scalar_update(ScalarUpdate::new(
            timestamp_ns,
            self.market.instrument.as_str(),
            PY_INDEX_KEY,
            Some(index),
        )))
    }

    fn index_change(&self, old_index: u128, timestamp_ns: u64) -> Option<MarketDataUpdate> {
        (self.pool.py_index != old_index)
            .then(|| self.index_update(timestamp_ns))
            .flatten()
    }

    /// [`Self::refresh`], followed by `pyIndex` if it changed.
    pub(crate) fn reconcile(
        &mut self,
        pool: PendlePoolState,
        timestamp_ns: u64,
        block_number: u64,
    ) -> Vec<MarketDataUpdate> {
        let old_index = self.pool.py_index;
        let mut updates = Vec::from_iter(self.refresh(pool, timestamp_ns, block_number));
        updates.extend(self.index_change(old_index, timestamp_ns));
        updates
    }

    /// Replace the complete pool and reconcile against the last published levels.
    pub(crate) fn refresh(
        &mut self,
        pool: PendlePoolState,
        timestamp_ns: u64,
        block_number: u64,
    ) -> Option<MarketDataUpdate> {
        // A boundary snapshot may repair missed events. Only treat it as a
        // quiet redraw when the reserves and implied rate are unchanged.
        let cause = if pool.total_pt == self.pool.total_pt
            && pool.total_sy == self.pool.total_sy
            && pool.last_ln_implied_rate == self.pool.last_ln_implied_rate
        {
            Some(PendleRedraw::Reprice)
        } else if (pool.total_pt > self.pool.total_pt && pool.total_sy < self.pool.total_sy)
            || (pool.total_pt < self.pool.total_pt && pool.total_sy > self.pool.total_sy)
        {
            Some(PendleRedraw::Swap)
        } else {
            proportional_resize(&self.pool, &pool)
        };
        let pt_out =
            (cause == Some(PendleRedraw::Swap)).then(|| self.pool.total_pt - pool.total_pt);
        self.pool = pool;
        self.redraw(
            timestamp_ns,
            BlockchainAttrs::new_optional(block_number, None, 0),
            cause,
            pt_out,
        )
    }

    fn redraw(
        &mut self,
        timestamp_ns: u64,
        attrs: BlockchainAttrs,
        cause: Option<PendleRedraw>,
        pt_out: Option<i128>,
    ) -> Option<MarketDataUpdate> {
        let (bids, asks) = draw_book(&self.market, &self.pool, timestamp_ns);
        let mut changes = diff(Side::Buy, &self.bids, &bids, timestamp_ns, &attrs);
        changes.extend(diff(Side::Sell, &self.asks, &asks, timestamp_ns, &attrs));
        self.bids = bids;
        self.asks = asks;
        // The simulator can still hold consumption when fees hide both sides.
        // A resize or swap changes that state even without a visible diff.
        if changes.is_empty() && matches!(cause, None | Some(PendleRedraw::Reprice)) {
            return None;
        }
        let mut update = MultiLevelBookUpdate::new(timestamp_ns, changes);
        update.pendle_redraw = cause;
        update.pendle_pt_out =
            pt_out.map(|raw| raw as f64 / libm::pow(10.0, f64::from(self.market.pt_decimals)));
        Some(MarketDataUpdate::multi_level_book_update(
            self.market.instrument.as_str(),
            update,
        ))
    }

    /// New subscribers must start from the exact baseline of the next diff.
    pub(crate) fn book_snapshot(&self, timestamp_ns: u64) -> BookSnapshot {
        let to_feed = |level: &Level| FeedBookLevel::aggregate(level.price, level.quantity);
        BookSnapshot::new(
            timestamp_ns,
            self.market.instrument.as_str(),
            self.bids.values().rev().map(to_feed).collect::<Vec<_>>(),
            self.asks.values().map(to_feed).collect::<Vec<_>>(),
        )
    }

    fn trade(
        &self,
        net_pt_out: i128,
        net_sy_out: i128,
        yt_amount: Option<u128>,
        timestamp_ns: u64,
    ) -> Option<TradeUpdate> {
        if net_pt_out == 0
            || net_sy_out == 0
            || (net_pt_out > 0) == (net_sy_out > 0)
            || self.pool.py_index == 0
        {
            return None;
        }
        // Attribute YT flash-swaps only to the YT instrument, and PT swaps only
        // to PT. A direct swap between PT and YT trades some of each.
        let pool_pt = net_pt_out.unsigned_abs();
        let yt_amount = yt_amount.unwrap_or(0);
        let traded = match self.market.token_kind {
            PendleTokenKind::Pt => pool_pt.saturating_sub(yt_amount),
            PendleTokenKind::Yt => yt_amount,
        };
        if traded == 0 {
            return None;
        }
        let pt_scale = libm::pow(10.0, f64::from(self.market.pt_decimals));
        let py_index = (self.pool.py_index as f64) / super::math::WAD;
        let qty = (pool_pt as f64) / pt_scale;
        let asset_qty = (net_sy_out.unsigned_abs() as f64) * py_index / pt_scale;
        if !(qty > 0.0 && asset_qty > 0.0 && qty.is_finite() && asset_qty.is_finite()) {
            return None;
        }
        let pt_price = asset_qty / qty;
        let (side, price) = match self.market.token_kind {
            PendleTokenKind::Pt => {
                let side = if net_pt_out > 0 {
                    Side::Buy
                } else {
                    Side::Sell
                };
                (side, pt_price)
            }
            PendleTokenKind::Yt => {
                // YT Buy = mint PY + sell PT (`net_pt_out < 0`); YT Sell = buy PT (`net_pt_out > 0`) + burn PY.
                let side = if net_pt_out < 0 {
                    Side::Buy
                } else {
                    Side::Sell
                };
                (side, 1.0 - pt_price)
            }
        };
        // Both PT and YT prices in `accountingAsset` lie strictly in (0, 1);
        // drop 1-wei integer rounding artifacts where `pt_price >= 1.0`.
        if !(price.is_finite() && price > 0.0 && price < 1.0) {
            return None;
        }
        Some(TradeUpdate::new(
            timestamp_ns,
            side,
            price,
            traded as f64 / pt_scale,
        ))
    }
}

/// A repair snapshot may span a missed Mint or Burn. Cross-multiply in raw
/// units so one unit of reserve rounding is allowed even for low-decimal PT.
/// The products of two on-chain quantities can exceed i128.
fn proportional_resize(old: &PendlePoolState, new: &PendlePoolState) -> Option<PendleRedraw> {
    use num_bigint::BigInt;
    if old.is_empty()
        || new.is_empty()
        || old.total_lp <= 0
        || new.total_lp <= 0
        || old.total_lp == new.total_lp
        || old.last_ln_implied_rate != new.last_ln_implied_rate
    {
        return None;
    }
    let proportional = |before: i128, after: i128| {
        let error = BigInt::from(after) * old.total_lp - BigInt::from(before) * new.total_lp;
        error.magnitude() <= &num_bigint::BigUint::from(old.total_lp as u128)
    };
    (proportional(old.total_pt, new.total_pt) && proportional(old.total_sy, new.total_sy))
        .then_some(PendleRedraw::Liquidity {
            scale: new.total_pt as f64 / old.total_pt as f64,
        })
}

/// Draw `(bids, asks)` for `market` from `pool` at `timestamp_ns`.
fn draw_book(
    market: &PendleBookMarket,
    pool: &PendlePoolState,
    timestamp_ns: u64,
) -> (Levels, Levels) {
    let block_ts_s = timestamp_ns / 1_000_000_000;
    let Some(comp) = pre_compute(pool, market.pt_decimals, block_ts_s) else {
        return (Levels::new(), Levels::new());
    };
    let pt_bids = draw_pt_sell_side(&comp);
    let pt_asks = draw_pt_buy_side(&comp);

    match market.token_kind {
        PendleTokenKind::Pt => (pt_bids, pt_asks),
        PendleTokenKind::Yt => {
            // Exact PT/YT duality:
            // - YT Ask (buy YT = sell PT): price = 1 - pt_bid_price
            // - YT Bid (sell YT = buy PT): price = 1 - pt_ask_price
            //
            // Walk best-to-worst on each side so any prefix slices that fall
            // at or below `MIN_PRICE` (near maturity on YT asks) or round onto
            // `best_yt_ask` (near `1.0` at zero fee on YT bids) merge into the
            // first valid slice rather than being dropped mid-curve, keeping
            // both exact telescoping and strict `best_bid < best_ask`.
            let mut yt_asks = Levels::new();
            let mut skip_qty = 0.0;
            let mut skip_cost = 0.0;
            for level in pt_bids.values().rev() {
                if level.quantity <= QTY_EPSILON {
                    continue;
                }
                let raw_price = 1.0 - level.price;
                if !raw_price.is_finite() {
                    continue;
                }
                let (qty, price) = if skip_qty == 0.0 {
                    (level.quantity, raw_price)
                } else {
                    let q = skip_qty + level.quantity;
                    (q, (skip_cost + level.quantity * raw_price) / q)
                };
                if yt_asks.is_empty() && !(price > MIN_PRICE && price < 1.0) {
                    skip_qty += level.quantity;
                    skip_cost += level.quantity * raw_price;
                    continue;
                }
                if price.is_finite() && price > MIN_PRICE && price < 1.0 && qty > QTY_EPSILON {
                    insert_level(&mut yt_asks, price, qty);
                    skip_qty = 0.0;
                    skip_cost = 0.0;
                }
            }

            let best_yt_ask = yt_asks.values().next().map(|l| l.price);
            let mut yt_bids = Levels::new();
            let mut skip_qty = 0.0;
            let mut skip_rev = 0.0;
            for level in pt_asks.values() {
                if level.quantity <= QTY_EPSILON {
                    continue;
                }
                let raw_price = 1.0 - level.price;
                if !(raw_price.is_finite() && raw_price > MIN_PRICE) {
                    break;
                }
                let (qty, price) = if skip_qty == 0.0 {
                    (level.quantity, raw_price)
                } else {
                    let q = skip_qty + level.quantity;
                    (q, (skip_rev + level.quantity * raw_price) / q)
                };
                if yt_bids.is_empty() && best_yt_ask.is_some_and(|ask| price >= ask) {
                    skip_qty += level.quantity;
                    skip_rev += level.quantity * raw_price;
                    continue;
                }
                if price.is_finite()
                    && price > MIN_PRICE
                    && price < 1.0
                    && best_yt_ask.is_none_or(|ask| price < ask)
                    && qty > QTY_EPSILON
                {
                    insert_level(&mut yt_bids, price, qty);
                    skip_qty = 0.0;
                    skip_rev = 0.0;
                }
            }
            (yt_bids, yt_asks)
        }
    }
}

/// Whether the standard 2-tier linear-APY grid is well-conditioned for `comp`.
fn use_apy_grid(comp: &MarketPreCompute) -> bool {
    comp.spot_implied_apy.is_finite()
        && comp.spot_implied_apy <= MAX_APY_GRID_SPOT
        && (comp.spot_implied_apy / STEP_FINE_APY).abs() <= MAX_GRID_INDEX
}

/// PT Bids (trader sells PT into the pool -> implied APY rises from `spot_implied_apy`).
fn draw_pt_sell_side(comp: &MarketPreCompute) -> Levels {
    let mut levels = Levels::new();
    let max_e = max_sell_exchange_rate(comp);
    let total = comp.total_pt + comp.total_asset;
    // Keep the capped trade inside the contract bound even if division
    // rounds the post-trade proportion one ULP above 0.96.
    let max_sell_pt = (MAX_MARKET_PROPORTION * total).next_down() - comp.total_pt;
    if max_sell_pt <= QTY_EPSILON {
        return levels;
    }

    let mut target_es = Vec::with_capacity((FINE_STEPS + COARSE_STEPS + 1) as usize);
    if use_apy_grid(comp) {
        let spot_idx = libm::floor(comp.spot_implied_apy / STEP_FINE_APY);
        if !(spot_idx.is_finite() && spot_idx.abs() <= MAX_GRID_INDEX) {
            return levels;
        }
        let first_fine = (spot_idx as i64) + 1;
        for i in 0..FINE_STEPS {
            let apy = ((first_fine + i) as f64) * STEP_FINE_APY;
            let Some(rate) = exchange_rate_from_implied_apy(apy, comp.time_to_expiry) else {
                break;
            };
            target_es.push(rate);
        }
        let last_fine = first_fine + FINE_STEPS - 1;
        let coarse_start = (last_fine.div_euclid(COARSE_MULT) + 1) * COARSE_MULT;
        for i in 0..COARSE_STEPS {
            let apy = ((coarse_start + i * COARSE_MULT) as f64) * STEP_FINE_APY;
            let Some(rate) = exchange_rate_from_implied_apy(apy, comp.time_to_expiry) else {
                break;
            };
            target_es.push(rate);
        }
    } else {
        // Near maturity / high-APY fallback: step in dimensionless logit space
        // along the AMM curve so depth never vanishes or collapses under 1 ULP.
        let spot_logit = libm::log(comp.proportion / (1.0 - comp.proportion));
        for i in 1..=FINE_STEPS {
            let logit = spot_logit + (i as f64) * STEP_FINE_LOGIT;
            let rate = logit / comp.rate_scalar + comp.rate_anchor;
            if rate.is_finite() {
                target_es.push(rate);
            }
        }
        let fine_end = spot_logit + (FINE_STEPS as f64) * STEP_FINE_LOGIT;
        for i in 1..=COARSE_STEPS {
            let logit = fine_end + (i as f64) * STEP_COARSE_LOGIT;
            let rate = logit / comp.rate_scalar + comp.rate_anchor;
            if rate.is_finite() {
                target_es.push(rate);
            }
        }
        if target_es.last().is_none_or(|&last| last < max_e) && max_e.is_finite() {
            target_es.push(max_e);
        }
    }

    let spot_pt = 1.0 / comp.last_exchange_rate;
    let mut prev_q = 0.0;
    let mut prev_rev = 0.0;
    let mut best_floor = spot_pt;
    for target_e in target_es {
        let hit_cap = target_e >= max_e;
        let q = if hit_cap {
            max_sell_pt
        } else {
            let Some((net_pt, proportion)) = net_pt_for_exchange_rate(comp, target_e) else {
                break;
            };
            if proportion > MAX_MARKET_PROPORTION {
                max_sell_pt
            } else {
                (-net_pt).min(max_sell_pt)
            }
        };
        let dq = q - prev_q;
        if dq <= QTY_EPSILON {
            if hit_cap {
                break;
            }
            continue;
        }
        let Some(quote) = calc_pt_trade(comp, -q) else {
            break;
        };
        let rev = quote.net_asset_to_account;
        let marginal_price = (rev - prev_rev) / dq;
        // Stop if marginal revenue turns non-positive near p=0.96 or stops decreasing.
        if !(marginal_price.is_finite() && marginal_price > MIN_PRICE) {
            break;
        }
        if marginal_price >= best_floor {
            if hit_cap {
                break;
            }
            continue;
        }
        insert_level(&mut levels, marginal_price, dq);
        best_floor = marginal_price;
        prev_q = q;
        prev_rev = rev;
        if hit_cap {
            break;
        }
    }
    levels
}

/// PT Asks (trader buys PT from the pool -> implied APY falls from `spot_implied_apy`).
fn draw_pt_buy_side(comp: &MarketPreCompute) -> Levels {
    let mut levels = Levels::new();
    let min_e = comp.fee_rate;
    if comp.last_exchange_rate <= min_e {
        return levels;
    }

    let mut raw_targets = Vec::with_capacity((FINE_STEPS + COARSE_STEPS) as usize);
    if use_apy_grid(comp) {
        let spot_idx = libm::ceil(comp.spot_implied_apy / STEP_FINE_APY);
        if !(spot_idx.is_finite() && spot_idx.abs() <= MAX_GRID_INDEX) {
            return levels;
        }
        let first_fine = (spot_idx as i64) - 1;
        for i in 0..FINE_STEPS {
            let idx = first_fine - i;
            if idx <= 0 {
                break;
            }
            let Some(rate) =
                exchange_rate_from_implied_apy((idx as f64) * STEP_FINE_APY, comp.time_to_expiry)
            else {
                break;
            };
            raw_targets.push(rate);
        }
        let last_fine = first_fine - FINE_STEPS + 1;
        let coarse_start = (last_fine - 1).div_euclid(COARSE_MULT) * COARSE_MULT;
        for i in 0..COARSE_STEPS {
            let idx = coarse_start - i * COARSE_MULT;
            if idx <= 0 {
                break;
            }
            let Some(rate) =
                exchange_rate_from_implied_apy((idx as f64) * STEP_FINE_APY, comp.time_to_expiry)
            else {
                break;
            };
            raw_targets.push(rate);
        }
    } else {
        let spot_logit = libm::log(comp.proportion / (1.0 - comp.proportion));
        for i in 1..=FINE_STEPS {
            let logit = spot_logit - (i as f64) * STEP_FINE_LOGIT;
            let rate = logit / comp.rate_scalar + comp.rate_anchor;
            if !rate.is_finite() || rate <= min_e {
                break;
            }
            raw_targets.push(rate);
        }
        let fine_end = spot_logit - (FINE_STEPS as f64) * STEP_FINE_LOGIT;
        for i in 1..=COARSE_STEPS {
            let logit = fine_end - (i as f64) * STEP_COARSE_LOGIT;
            let rate = logit / comp.rate_scalar + comp.rate_anchor;
            if !rate.is_finite() || rate <= min_e {
                break;
            }
            raw_targets.push(rate);
        }
    }

    let spot_pt = 1.0 / comp.last_exchange_rate;
    let mut prev_q = 0.0;
    let mut prev_cost = 0.0;
    let mut best_ceiling = spot_pt;
    // If even the first grid step crosses the fee floor, quote an interior
    // size in the remaining executable interval. This also covers sub-step APYs.
    let mut targets = raw_targets
        .into_iter()
        .take_while(|&rate| rate > min_e)
        .peekable();
    let fallback = targets
        .peek()
        .is_none()
        .then(|| f64::midpoint(min_e, comp.last_exchange_rate));
    for target_e in targets.chain(fallback) {
        let Some((net_pt, proportion)) = net_pt_for_exchange_rate(comp, target_e) else {
            break;
        };
        if proportion <= super::math::MIN_TRADE_PROPORTION || net_pt >= comp.total_pt {
            break;
        }
        let q = net_pt;
        let dq = q - prev_q;
        if dq <= QTY_EPSILON {
            continue;
        }
        let Some(quote) = calc_pt_trade(comp, q) else {
            break;
        };
        let cost = -quote.net_asset_to_account;
        let marginal_price = (cost - prev_cost) / dq;
        // Never emit a PT ask >= 1.0 (which would imply negative YT bid).
        if !(marginal_price.is_finite() && marginal_price > MIN_PRICE && marginal_price < 1.0) {
            break;
        }
        if marginal_price <= best_ceiling {
            continue;
        }
        insert_level(&mut levels, marginal_price, dq);
        best_ceiling = marginal_price;
        prev_q = q;
        prev_cost = cost;
    }
    levels
}

fn insert_level(levels: &mut Levels, price: f64, quantity: f64) {
    debug_assert!(price.is_finite() && price > 0.0);
    levels
        .entry(price.to_bits())
        .and_modify(|existing| existing.quantity += quantity)
        .or_insert(Level { price, quantity });
}

fn diff(
    side: Side,
    previous: &Levels,
    current: &Levels,
    timestamp_ns: u64,
    attrs: &BlockchainAttrs,
) -> Vec<BookUpdate> {
    let mut changes: Vec<(f64, f64, f64)> = Vec::new();
    for (&key, prev) in previous {
        if !current.contains_key(&key) {
            changes.push((prev.price, prev.quantity, 0.0));
        }
    }
    for (&key, curr) in current {
        let prev_qty = previous.get(&key).map(|prev| prev.quantity);
        let unchanged = prev_qty.is_some_and(|qty| (qty - curr.quantity).abs() <= QTY_EPSILON);
        if !unchanged {
            changes.push((curr.price, prev_qty.unwrap_or(0.0), curr.quantity));
        }
    }
    match side {
        Side::Buy => changes.sort_by(|a, b| b.0.total_cmp(&a.0)),
        Side::Sell => changes.sort_by(|a, b| a.0.total_cmp(&b.0)),
    }
    changes
        .into_iter()
        .map(|(price, qty_before, qty_after)| {
            BookUpdate::new(timestamp_ns, side, price, qty_before, qty_after)
                .with_blockchain_attrs(attrs.clone())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pendle::math::{calc_yt_buy_cost, calc_yt_sell_proceeds};

    mod simulator;

    fn monad_susde_state() -> PendlePoolState {
        PendlePoolState {
            total_pt: 6_439_981_011_968_969_223_184_988,
            total_sy: 5_350_338_913_335_879_107_022_296,
            total_lp: 5_867_731_671_742_178_651_248_252,
            scalar_root: 75_742_575_689_254_618_507,
            expiry: 1_801_094_400,
            ln_fee_rate_root: 1_440_392_983_174_847,
            reserve_fee_percent: 80,
            last_ln_implied_rate: 48_007_314_779_127_117,
            py_index: 1_263_510_328_141_625_962,
        }
    }

    const TS_NS: u64 = 1_797_346_873_000_000_000;

    fn pt_market() -> PendleBookMarket {
        PendleBookMarket {
            instrument: "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C".to_owned(),
            token_kind: PendleTokenKind::Pt,
            pt_decimals: 18,
            sy_decimals: 18,
        }
    }

    fn yt_market() -> PendleBookMarket {
        PendleBookMarket {
            instrument: "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C".to_owned(),
            token_kind: PendleTokenKind::Yt,
            pt_decimals: 18,
            sy_decimals: 18,
        }
    }

    fn walk_cost(levels: &[FeedBookLevel], target_qty: f64) -> f64 {
        let mut rem = target_qty;
        let mut cost = 0.0;
        for level in levels {
            let take = rem.min(level.quantity());
            cost += take * level.price;
            rem -= take;
            if rem <= 1e-12 {
                break;
            }
        }
        assert!(rem <= 1e-9, "book lacked depth: remaining {rem}");
        cost
    }

    #[test]
    fn index_scalar_is_in_whole_tokens() {
        // X Layer sUSDat: 18-decimal SY, 6-decimal PT. The raw index is 1.0534e6.
        let mut state = monad_susde_state();
        state.py_index = 1_053_400;
        let market = PendleBookMarket {
            pt_decimals: 6,
            ..pt_market()
        };
        let mut book = PendlePoolBook::new(market, state.clone(), TS_NS);
        let index = |update: MarketDataUpdate| update.as_scalar_update().unwrap().value.unwrap();
        assert!((index(book.index_update(TS_NS).unwrap()) - 1.0534).abs() < 1e-12);

        // Only a change is published, after the book.
        let quiet = book.reconcile(state.clone(), TS_NS, 1);
        assert!(
            quiet
                .iter()
                .all(|update| update.as_scalar_update().is_none())
        );
        state.py_index = 1_053_500;
        let last = book.reconcile(state, TS_NS, 2).pop().unwrap();
        assert!((index(last) - 1.0535).abs() < 1e-12);

        // A pool that was never read has no index.
        let empty = PendlePoolBook::new(pt_market(), PendlePoolState::empty(), 0);
        assert!(empty.index_update(TS_NS).is_none());
    }

    #[test]
    fn snapshot_repair_rejects_mixed_reserve_changes() {
        let old = monad_susde_state();
        let mut new = old.clone();
        new.total_pt /= 2;
        new.total_sy /= 2;
        assert_eq!(proportional_resize(&old, &new), None);
        new.total_lp /= 2;
        new.total_sy += 10;
        assert_eq!(proportional_resize(&old, &new), None);
    }

    #[test]
    fn draws_uncrossed_monotonic_pt_and_yt_books_with_duality_and_telescoping_cost() {
        let state = monad_susde_state();
        let pt_book = PendlePoolBook::new(pt_market(), state.clone(), TS_NS);
        let yt_book = PendlePoolBook::new(yt_market(), state.clone(), TS_NS);

        let pt_snap = pt_book.book_snapshot(TS_NS);
        let yt_snap = yt_book.book_snapshot(TS_NS);
        assert!(!pt_snap.bids.is_empty() && pt_snap.bids.len() <= 200);
        assert!(!pt_snap.asks.is_empty() && pt_snap.asks.len() <= 200);
        assert!(!yt_snap.bids.is_empty() && yt_snap.bids.len() <= 200);
        assert!(!yt_snap.asks.is_empty() && yt_snap.asks.len() <= 200);

        for snap in [&pt_snap, &yt_snap] {
            assert!(snap.bids[0].price < snap.asks[0].price, "crossed book");
            for w in snap.bids.windows(2) {
                assert!(w[0].price > w[1].price, "bids not strictly descending");
            }
            for w in snap.asks.windows(2) {
                assert!(w[0].price < w[1].price, "asks not strictly ascending");
            }
            for lvl in snap.bids.iter().chain(snap.asks.iter()) {
                assert!(lvl.price > 0.0 && lvl.price < 1.0);
                assert!(lvl.quantity() > 0.0);
            }
        }

        // Exact PT/YT midpoint duality: PT_mid + YT_mid == 1.0.
        let pt_mid = 0.5 * (pt_snap.bids[0].price + pt_snap.asks[0].price);
        let yt_mid = 0.5 * (yt_snap.bids[0].price + yt_snap.asks[0].price);
        assert!((pt_mid + yt_mid - 1.0).abs() < 1e-12);

        // Walking 100k PT/YT reproduces exact on-chain execution cost within < 0.05 USDe.
        let comp = pre_compute(&state, 18, TS_NS / 1_000_000_000).unwrap();
        let exact_pt_buy = -calc_pt_trade(&comp, 100_000.0)
            .unwrap()
            .net_asset_to_account;
        let book_pt_buy = walk_cost(&pt_snap.asks, 100_000.0);
        assert!(
            book_pt_buy >= exact_pt_buy - 1e-6 && (book_pt_buy - exact_pt_buy).abs() < 0.05,
            "book_pt_buy={book_pt_buy} exact={exact_pt_buy}"
        );
        let (exact_yt_buy, _) = calc_yt_buy_cost(&comp, 100_000.0).unwrap();
        let book_yt_buy = walk_cost(&yt_snap.asks, 100_000.0);
        assert!(
            book_yt_buy >= exact_yt_buy - 1e-6 && (book_yt_buy - exact_yt_buy).abs() < 0.05,
            "book_yt_buy={book_yt_buy} exact={exact_yt_buy}"
        );
        // At complete bid slices the telescoping proceeds equal a single swap.
        for (bids, is_yt) in [(&pt_snap.bids, false), (&yt_snap.bids, true)] {
            let qty = bids.iter().take(10).map(FeedBookLevel::quantity).sum();
            let proceeds = if is_yt {
                calc_yt_sell_proceeds(&comp, qty).unwrap().0
            } else {
                calc_pt_trade(&comp, -qty).unwrap().net_asset_to_account
            };
            assert!((walk_cost(bids, qty) - proceeds).abs() < 1e-7);
        }
    }

    #[test]
    fn attributes_pt_and_yt_trades_without_double_counting() {
        let state = monad_susde_state();
        let mut pt_book = PendlePoolBook::new(pt_market(), state.clone(), TS_NS);
        let mut yt_book = PendlePoolBook::new(yt_market(), state, TS_NS);
        let ctx = EventContext {
            timestamp_ns: TS_NS + 1_000_000_000,
            block_number: 131_042_227,
            transaction_index: 1,
            log_index: 97,
            transaction_hash: "0xdead".to_owned(),
        };

        // YT flash-swap sell (account sells 20,000 YT -> buys 20,000 PT from pool).
        let yt_sell_event = PendleEvent::Swap {
            caller: "0x8888".to_owned(),
            receiver: "0x8888".to_owned(),
            net_pt_out: 20_000_000_000_000_000_000_000,
            net_sy_out: -15_744_408_200_000_000_000_000,
            net_sy_fee: 3_811_100_000_000_000_000,
            net_sy_to_reserve: 3_048_900_000_000_000_000,
            last_ln_implied_rate: Some(48_240_849_815_084_493),
            is_yt_trade: true,
            yt_amount: None,
        };
        let pt_updates = pt_book.apply(&yt_sell_event, &ctx).unwrap();
        let yt_updates = yt_book.apply(&yt_sell_event, &ctx).unwrap();

        // PT gets book update only; YT gets TradeUpdate(Sell) + book update.
        assert!(pt_updates.iter().all(|u| u.as_trade_update().is_none()));
        assert!(
            pt_updates
                .iter()
                .any(|u| u.as_multi_level_book_update().is_some())
        );
        let yt_trade = yt_updates
            .iter()
            .find_map(|u| u.as_trade_update())
            .expect("YT trade expected");
        assert_eq!(yt_trade.side, Side::Sell);
        assert!((yt_trade.size - 20_000.0).abs() < 1e-6);
        assert!(yt_trade.price > 0.001 && yt_trade.price < 0.02);

        // Pure PT swap buy -> only PT gets TradeUpdate(Buy).
        let pt_buy_event = PendleEvent::Swap {
            caller: "0x8888".to_owned(),
            receiver: "0x8888".to_owned(),
            net_pt_out: 10_000_000_000_000_000_000_000,
            net_sy_out: -7_870_000_000_000_000_000_000,
            net_sy_fee: 1_500_000_000_000_000_000,
            net_sy_to_reserve: 1_200_000_000_000_000_000,
            last_ln_implied_rate: Some(48_200_000_000_000_000),
            is_yt_trade: false,
            yt_amount: None,
        };
        let ctx2 = EventContext {
            timestamp_ns: ctx.timestamp_ns + 1_000_000_000,
            block_number: ctx.block_number + 1,
            log_index: 10,
            ..ctx
        };
        let pt_u2 = pt_book.apply(&pt_buy_event, &ctx2).unwrap();
        let yt_u2 = yt_book.apply(&pt_buy_event, &ctx2).unwrap();
        let pt_trade = pt_u2
            .iter()
            .find_map(|u| u.as_trade_update())
            .expect("PT trade expected");
        assert_eq!(pt_trade.side, Side::Buy);
        assert!(pt_trade.price > 0.98 && pt_trade.price < 1.0);
        assert!(yt_u2.iter().all(|u| u.as_trade_update().is_none()));
    }

    #[test]
    fn negative_pt_out_attributes_pt_sells_and_yt_buys() {
        let state = monad_susde_state();
        let pt = PendlePoolBook::new(pt_market(), state.clone(), TS_NS);
        let yt = PendlePoolBook::new(yt_market(), state, TS_NS);
        let trade = |book: &PendlePoolBook, yt_amount| {
            book.trade(
                -15_000_000_000_000_000_000_000,
                11_800_000_000_000_000_000_000,
                yt_amount,
                TS_NS,
            )
        };
        let whole = Some(15_000_000_000_000_000_000_000);
        let sell = trade(&pt, None).unwrap();
        let buy = trade(&yt, whole).unwrap();
        assert!(trade(&yt, None).is_none() && trade(&pt, whole).is_none());
        assert_eq!((sell.side, buy.side), (Side::Sell, Side::Buy));
        assert_eq!(sell.size, 15_000.0);
        assert_eq!(buy.size, sell.size);
        assert_eq!(buy.price, 1.0 - sell.price);

        // A direct swap of 1,000 PT into YT sells them with the 14,000 minted.
        let minted = Some(14_000_000_000_000_000_000_000);
        let (sell, buy) = (trade(&pt, minted).unwrap(), trade(&yt, minted).unwrap());
        assert_eq!((sell.side, sell.size), (Side::Sell, 1_000.0));
        assert_eq!((buy.side, buy.size), (Side::Buy, 14_000.0));
        assert_eq!(buy.price, 1.0 - sell.price);
    }

    #[test]
    fn sell_cap_rounding_preserves_the_last_executable_bid() {
        let mut state = monad_susde_state();
        state.total_pt = 9_605 * 10_i128.pow(18);
        state.total_sy = 401 * 10_i128.pow(18);
        state.py_index = 10_u128.pow(18);
        state.scalar_root = 100 * 10_i128.pow(18);
        state.last_ln_implied_rate = (libm::log1p(0.050001) * super::super::math::WAD) as u128;
        let ts = (state.expiry - 31_536_000) * 1_000_000_000;
        let pt = PendlePoolBook::new(pt_market(), state, ts);
        let bid = pt.bids().values().next_back().unwrap();
        assert!((bid.quantity - 0.76).abs() < 1e-10);
    }

    #[test]
    fn spot_within_one_step_of_fee_still_quotes_both_tokens() {
        for fee in [0, 1_440_392_983_174_847] {
            let mut state = monad_susde_state();
            state.ln_fee_rate_root = fee;
            state.last_ln_implied_rate = fee + 3_000_000_000_000;
            let pt = PendlePoolBook::new(pt_market(), state.clone(), TS_NS);
            let yt = PendlePoolBook::new(yt_market(), state, TS_NS);
            let ask = pt.asks().values().next().unwrap();
            let bid = yt.bids().values().next_back().unwrap();
            assert_eq!(ask.quantity, bid.quantity);
            assert_eq!(bid.price, 1.0 - ask.price);
        }
    }

    #[test]
    fn expired_market_clears_book_cleanly() {
        let state = monad_susde_state();
        let mut pt_book = PendlePoolBook::new(pt_market(), state.clone(), TS_NS);
        assert!(!pt_book.bids().is_empty());
        let expiry_ns = state.expiry * 1_000_000_000;
        let diff = pt_book
            .refresh(state, expiry_ns, 140_000_000)
            .expect("clearing expired book must emit zero-quantity removals");
        let ml = diff.as_multi_level_book_update().unwrap();
        assert!(ml.updates.iter().all(|u| u.qty_after == 0.0));
        assert!(pt_book.bids().is_empty() && pt_book.asks().is_empty());
    }

    #[test]
    fn near_maturity_high_rate_uses_logit_grid_without_vanishing_or_crossing() {
        // Covers high implied APY > 1000% (T=1d PT=0.95 -> ln_rate ~ 18.7, T=1h PT=0.997 -> 26.3)
        // and extreme expm1 overflow near maturity (T=10m PT=0.98 -> ln_rate ~ 1062, expm1 == +inf).
        let cases = [
            (86_400_u64, 0.95_f64),
            (3_600_u64, 0.997_f64),
            (600_u64, 0.98_f64),
        ];
        for (ttl_s, target_pt) in cases {
            let mut state = monad_susde_state();
            let years = (ttl_s as f64) / (365.0 * 86_400.0);
            let ln_rate = -libm::log(target_pt) / years;
            state.last_ln_implied_rate = (ln_rate * super::super::math::WAD) as u128;
            let ts_ns = (state.expiry - ttl_s) * 1_000_000_000;

            let pt = PendlePoolBook::new(pt_market(), state.clone(), ts_ns);
            let yt = PendlePoolBook::new(yt_market(), state.clone(), ts_ns);
            assert!(
                !pt.bids().is_empty() && !pt.asks().is_empty(),
                "PT book vanished at ttl_s={ttl_s}, target_pt={target_pt}"
            );
            assert!(
                !yt.bids().is_empty() && !yt.asks().is_empty(),
                "YT book vanished at ttl_s={ttl_s}, target_pt={target_pt}"
            );
            let pt_bid = pt.bids().values().next_back().unwrap().price;
            let pt_ask = pt.asks().values().next().unwrap().price;
            assert!(
                pt_bid < pt_ask && pt_bid > MIN_PRICE && pt_ask < 1.0,
                "invalid PT BBO ({pt_bid}, {pt_ask}) at ttl_s={ttl_s}"
            );
            let yt_bid = yt.bids().values().next_back().unwrap().price;
            let yt_ask = yt.asks().values().next().unwrap().price;
            assert!(
                yt_bid < yt_ask && yt_bid > MIN_PRICE && yt_ask < 1.0,
                "invalid YT BBO ({yt_bid}, {yt_ask}) at ttl_s={ttl_s}"
            );

            // Verify telescoping on PT asks and YT asks against exact MarketMathCore.
            let comp = pre_compute(&state, 18, state.expiry - ttl_s).unwrap();
            let (mut q_pt, mut cost_pt) = (0.0, 0.0);
            for lvl in pt.asks().values().take(10) {
                q_pt += lvl.quantity;
                cost_pt += lvl.quantity * lvl.price;
                let exact = -calc_pt_trade(&comp, q_pt).unwrap().net_asset_to_account;
                assert!(
                    (cost_pt - exact).abs() / exact.max(1e-12) < 1e-6,
                    "PT ask telescoping mismatch at ttl_s={ttl_s}: {cost_pt} vs {exact}"
                );
            }
            let (mut q_yt, mut cost_yt) = (0.0, 0.0);
            for lvl in yt.asks().values().take(10) {
                q_yt += lvl.quantity;
                cost_yt += lvl.quantity * lvl.price;
                let exact_rev = calc_pt_trade(&comp, -q_yt).unwrap().net_asset_to_account;
                let exact_yt_cost = q_yt - exact_rev;
                assert!(
                    (cost_yt - exact_yt_cost).abs() / exact_yt_cost.max(1e-12) < 1e-6,
                    "YT ask telescoping mismatch at ttl_s={ttl_s}: {cost_yt} vs {exact_yt_cost}"
                );
            }
        }
    }

    #[test]
    fn yt_book_merges_sub_min_price_asks_and_zero_fee_locked_bids_preserving_telescoping() {
        // 1. Sub-MIN_PRICE YT ask top slices (1 - pt_bid <= 1e-9) must merge into the
        // first valid YT ask slice instead of being dropped mid-curve.
        let mut near_par = monad_susde_state();
        near_par.ln_fee_rate_root = 0;
        near_par.last_ln_implied_rate = 1_000_000_000_000_000; // ~0.1% APY
        let ttl_s = 10_u64; // PT ~ 1 - 3e-10, so top YT asks are < MIN_PRICE (1e-9)
        let ts_ns = (near_par.expiry - ttl_s) * 1_000_000_000;
        let pt_near = PendlePoolBook::new(pt_market(), near_par.clone(), ts_ns);
        let yt_near = PendlePoolBook::new(yt_market(), near_par.clone(), ts_ns);
        assert!(
            pt_near
                .bids()
                .values()
                .next_back()
                .is_some_and(|l| 1.0 - l.price <= MIN_PRICE),
            "test setup requires top PT bid within MIN_PRICE of 1.0"
        );
        assert!(
            !yt_near.asks().is_empty(),
            "YT asks must merge sub-MIN_PRICE prefix into deeper levels"
        );
        let comp = pre_compute(&near_par, 18, near_par.expiry - ttl_s).unwrap();
        let (mut q, mut cost) = (0.0, 0.0);
        for lvl in yt_near.asks().values().take(5) {
            assert!(lvl.price > MIN_PRICE && lvl.price < 1.0);
            q += lvl.quantity;
            cost += lvl.quantity * lvl.price;
            let exact = q - calc_pt_trade(&comp, -q).unwrap().net_asset_to_account;
            assert!(
                (cost - exact).abs() / exact.max(1e-12) < 1e-6,
                "merged YT ask broke telescoping: {cost} vs {exact}"
            );
        }

        // 2. Zero-fee extreme ln_rate must never produce a locked or crossed book.
        let mut zero_fee = monad_susde_state();
        zero_fee.ln_fee_rate_root = 0;
        zero_fee.last_ln_implied_rate = 15 * super::super::math::WAD as u128;
        let ts_zf = (zero_fee.expiry - 86_400) * 1_000_000_000;
        let pt_zf = PendlePoolBook::new(pt_market(), zero_fee.clone(), ts_zf);
        let yt_zf = PendlePoolBook::new(yt_market(), zero_fee, ts_zf);
        if let (Some(b), Some(a)) = (
            pt_zf.bids().values().next_back(),
            pt_zf.asks().values().next(),
        ) {
            assert!(
                b.price < a.price,
                "PT locked/crossed: {} >= {}",
                b.price,
                a.price
            );
        }
        if let (Some(b), Some(a)) = (
            yt_zf.bids().values().next_back(),
            yt_zf.asks().values().next(),
        ) {
            assert!(
                b.price < a.price,
                "YT locked/crossed: {} >= {}",
                b.price,
                a.price
            );
        }
    }

    #[test]
    fn trade_drops_one_wei_out_of_range_and_same_sign_swaps() {
        let state = monad_susde_state();
        let pt = PendlePoolBook::new(pt_market(), state.clone(), TS_NS);
        let yt = PendlePoolBook::new(yt_market(), state, TS_NS);

        // 1-wei PT with 1-wei SY and pyIndex ~ 1.26 yields pt_price ~ 1.26 >= 1.0 -> dropped.
        assert!(pt.trade(1, -1, None, TS_NS).is_none());
        assert!(yt.trade(1, -1, Some(1), TS_NS).is_none());
        // Same-sign reserves delta cannot represent a valid swap -> dropped.
        assert!(pt.trade(1_000, 1_000, None, TS_NS).is_none());
        assert!(pt.trade(-1_000, -1_000, None, TS_NS).is_none());
    }

    #[test]
    fn mixed_sy_pt_decimals_maintain_exact_duality_trades_and_expiry() {
        // Case A: X Layer SY-sUSDat (sy=18, pt=6, pyIndex ~ 1.0534e6 = 10^(6-18)*1e18*1.0534)
        // Case B: Inverse (sy=6, pt=18, pyIndex ~ 1.0534e30 = 10^(18-6)*1e18*1.0534)
        for (pt_dec, total_pt, total_sy, py_index, swap_pt, swap_sy) in [
            (
                6_u8,
                500_000_i128 * 10_i128.pow(6),
                450_000_i128 * 10_i128.pow(18),
                1_053_400_u128,
                -10_000_i128 * 10_i128.pow(6),
                9_000_i128 * 10_i128.pow(18),
            ),
            (
                18_u8,
                500_000_i128 * 10_i128.pow(18),
                450_000_i128 * 10_i128.pow(6),
                1_053_400_000_000_000_000_000_000_000_000_u128,
                -10_000_i128 * 10_i128.pow(18),
                9_000_i128 * 10_i128.pow(6),
            ),
        ] {
            let mut state = monad_susde_state();
            state.total_pt = total_pt;
            state.total_sy = total_sy;
            state.py_index = py_index;

            let mut pt_mkt = pt_market();
            pt_mkt.pt_decimals = pt_dec;
            let mut yt_mkt = yt_market();
            yt_mkt.pt_decimals = pt_dec;

            let mut pt = PendlePoolBook::new(pt_mkt, state.clone(), TS_NS);
            let mut yt = PendlePoolBook::new(yt_mkt, state.clone(), TS_NS);

            let pt_bid = pt.bids().values().next_back().unwrap();
            let pt_ask = pt.asks().values().next().unwrap();
            let yt_bid = yt.bids().values().next_back().unwrap();
            let yt_ask = yt.asks().values().next().unwrap();
            assert!(pt_bid.price > 0.5 && pt_bid.price < pt_ask.price && pt_ask.price < 1.0);
            assert!((pt_bid.price + yt_ask.price - 1.0).abs() < 1e-12);
            assert!((pt_ask.price + yt_bid.price - 1.0).abs() < 1e-12);
            assert!((pt_bid.quantity - yt_ask.quantity).abs() < 1e-9);

            // PT sell & YT flash-swap buy both price cleanly at 9000 * 1.0534 / 10000 = 0.94806.
            let pt_trade = pt.trade(swap_pt, swap_sy, None, TS_NS).unwrap();
            let yt_trade = yt
                .trade(swap_pt, swap_sy, Some(swap_pt.unsigned_abs()), TS_NS)
                .unwrap();
            assert!((pt_trade.size - 10_000.0).abs() < 1e-9);
            assert!(
                (pt_trade.price - 0.94806).abs() < 1e-9,
                "pt_px={}",
                pt_trade.price
            );
            assert!((yt_trade.price - (1.0 - 0.94806)).abs() < 1e-9);

            // Clearing at expiry works for both decimal scales.
            let exp_ns = state.expiry * 1_000_000_000;
            pt.refresh(state.clone(), exp_ns, 1);
            yt.refresh(state, exp_ns, 1);
            assert!(pt.bids().is_empty() && pt.asks().is_empty());
            assert!(yt.bids().is_empty() && yt.asks().is_empty());
        }
    }
}
