//! Pendle V2 AMM pool drawn as a coupled PT or YT order book.
//!
//! Uses a 2-tier implied-APY grid:
//! - Near touch: 100 steps × `0.5 bp` (`0.00005` APY) per side (±0.50% APY).
//! - Deep book: 100 steps × `5.0 bp` (`0.0005` APY) per side (out to ±5.50% APY).
//!
//! Each slice `[Q_{k-1}, Q_k]` carries its **marginal telescoping price**
//! `ΔC_k / ΔQ_k` (for asks) or `ΔR_k / ΔQ_k` (for bids) in `accountingAsset`
//! (e.g. `USDe`), so walking the book reproduces exact `MarketMathCore`
//! single-swap execution cost/revenue across any size, while preserving the
//! exact PT/YT duality (`P_YT_bid = 1 - P_PT_ask`, `P_YT_ask = 1 - P_PT_bid`).

use super::events::PendleEvent;
use super::math::{
    MAX_MARKET_PROPORTION, MarketPreCompute, PendlePoolState, calc_pt_trade,
    exchange_rate_from_implied_apy, max_sell_exchange_rate, net_pt_for_exchange_rate, pre_compute,
};
use crate::clmm::EventContext;
use anyhow::Result;
use monte_core::Side;
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{BlockchainAttrs, BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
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
    last_timestamp_ns: u64,
    bids: Levels,
    asks: Levels,
}

impl PendlePoolBook {
    pub(crate) fn new(market: PendleBookMarket, pool: PendlePoolState, timestamp_ns: u64) -> Self {
        let (bids, asks) = draw_book(&market, &pool, timestamp_ns);
        Self {
            market,
            pool,
            last_timestamp_ns: timestamp_ns,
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
        match *event {
            PendleEvent::Swap {
                net_pt_out,
                net_sy_out,
                net_sy_to_reserve,
                last_ln_implied_rate,
                is_yt_trade,
                ..
            } => {
                if let Some(trade) =
                    self.trade(net_pt_out, net_sy_out, is_yt_trade, ctx.timestamp_ns)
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
        let changes = self.redraw(ctx);
        if !changes.is_empty() {
            updates.push(MarketDataUpdate::multi_level_book_update(
                self.market.instrument.as_str(),
                MultiLevelBookUpdate::new(ctx.timestamp_ns, changes),
            ));
        }
        Ok(updates)
    }

    /// Replace the pool state wholesale (e.g. after `verify` drift repair).
    pub(crate) fn reset(&mut self, pool: PendlePoolState, timestamp_ns: u64) {
        self.pool = pool;
        self.last_timestamp_ns = timestamp_ns;
        let (bids, asks) = draw_book(&self.market, &self.pool, timestamp_ns);
        self.bids = bids;
        self.asks = asks;
    }

    /// Refresh out-of-band dynamic state (`py_index`, `ln_fee_rate_root`,
    /// `reserve_fee_percent`) and redraw at `timestamp_ns` (also capturing
    /// time-to-expiry drift), returning any `MultiLevelBookUpdate` diff.
    pub(crate) fn refresh_dynamic_state(
        &mut self,
        py_index: u128,
        ln_fee_rate_root: u128,
        reserve_fee_percent: u8,
        timestamp_ns: u64,
        block_number: u64,
    ) -> Option<MarketDataUpdate> {
        self.pool.py_index = py_index;
        self.pool.ln_fee_rate_root = ln_fee_rate_root;
        self.pool.reserve_fee_percent = reserve_fee_percent;
        self.last_timestamp_ns = timestamp_ns;
        let (bids, asks) = draw_book(&self.market, &self.pool, timestamp_ns);
        let attrs = BlockchainAttrs::new_optional(block_number, None, 0);
        let mut changes = diff(Side::Buy, &self.bids, &bids, timestamp_ns, &attrs);
        changes.extend(diff(Side::Sell, &self.asks, &asks, timestamp_ns, &attrs));
        self.bids = bids;
        self.asks = asks;
        (!changes.is_empty()).then(|| {
            MarketDataUpdate::multi_level_book_update(
                self.market.instrument.as_str(),
                MultiLevelBookUpdate::new(timestamp_ns, changes),
            )
        })
    }

    /// Snapshot the book drawn at `timestamp_ns` (recomputed at `timestamp_ns`
    /// if time advanced since `last_timestamp_ns` so minute live snapshots
    /// always reflect current `timeToExpiry`).
    pub(crate) fn book_snapshot(&self, timestamp_ns: u64) -> BookSnapshot {
        let drawn;
        let (bids, asks) = if timestamp_ns == self.last_timestamp_ns {
            (&self.bids, &self.asks)
        } else {
            drawn = draw_book(&self.market, &self.pool, timestamp_ns);
            (&drawn.0, &drawn.1)
        };
        let to_feed = |level: &Level| FeedBookLevel::aggregate(level.price, level.quantity);
        BookSnapshot::new(
            timestamp_ns,
            self.market.instrument.as_str(),
            bids.values().rev().map(to_feed).collect::<Vec<_>>(),
            asks.values().map(to_feed).collect::<Vec<_>>(),
        )
    }

    fn trade(
        &self,
        net_pt_out: i128,
        net_sy_out: i128,
        is_yt_trade: bool,
        timestamp_ns: u64,
    ) -> Option<TradeUpdate> {
        if net_pt_out == 0 || net_sy_out == 0 || self.pool.py_index == 0 {
            return None;
        }
        // Attribute YT flash-swaps only to the YT instrument, and PT swaps only to PT.
        match (self.market.token_kind, is_yt_trade) {
            (PendleTokenKind::Pt, true) | (PendleTokenKind::Yt, false) => return None,
            _ => {}
        }
        let pt_scale = libm::pow(10.0, f64::from(self.market.pt_decimals));
        let py_index = (self.pool.py_index as f64) / super::math::WAD;
        let qty = (net_pt_out.unsigned_abs() as f64) / pt_scale;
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
        if !(price.is_finite() && price > 0.0) {
            return None;
        }
        Some(TradeUpdate::new(timestamp_ns, side, price, qty))
    }

    fn redraw(&mut self, ctx: &EventContext) -> Vec<BookUpdate> {
        self.last_timestamp_ns = ctx.timestamp_ns;
        let (bids, asks) = draw_book(&self.market, &self.pool, ctx.timestamp_ns);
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
        changes
    }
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
            // - YT Bid (sell YT = buy PT): price = 1 - pt_ask_price
            // - YT Ask (buy YT = sell PT): price = 1 - pt_bid_price
            let mut yt_bids = Levels::new();
            for level in pt_asks.values() {
                let price = 1.0 - level.price;
                if price.is_finite() && price > MIN_PRICE && level.quantity > QTY_EPSILON {
                    insert_level(&mut yt_bids, price, level.quantity);
                }
            }
            let mut yt_asks = Levels::new();
            for level in pt_bids.values() {
                let price = 1.0 - level.price;
                if price.is_finite() && price > MIN_PRICE && level.quantity > QTY_EPSILON {
                    insert_level(&mut yt_asks, price, level.quantity);
                }
            }
            (yt_bids, yt_asks)
        }
    }
}

/// PT Bids (trader sells PT into the pool -> implied APY rises from `spot_implied_apy`).
fn draw_pt_sell_side(comp: &MarketPreCompute) -> Levels {
    let mut levels = Levels::new();
    let max_e = max_sell_exchange_rate(comp);
    let max_sell_pt =
        (MAX_MARKET_PROPORTION * (comp.total_pt + comp.total_asset) - comp.total_pt).max(0.0);
    if max_sell_pt <= QTY_EPSILON {
        return levels;
    }

    let spot_idx = libm::floor(comp.spot_implied_apy / STEP_FINE_APY);
    if !(spot_idx.is_finite() && spot_idx.abs() <= MAX_GRID_INDEX) {
        return levels;
    }
    let first_fine = (spot_idx as i64) + 1;
    let mut grid_apys = Vec::with_capacity((FINE_STEPS + COARSE_STEPS) as usize);
    for i in 0..FINE_STEPS {
        grid_apys.push(((first_fine + i) as f64) * STEP_FINE_APY);
    }
    let last_fine = first_fine + FINE_STEPS - 1;
    let coarse_start = (last_fine.div_euclid(COARSE_MULT) + 1) * COARSE_MULT;
    for i in 0..COARSE_STEPS {
        grid_apys.push(((coarse_start + i * COARSE_MULT) as f64) * STEP_FINE_APY);
    }

    let mut prev_q = 0.0;
    let mut prev_rev = 0.0;
    let mut best_floor = f64::INFINITY;
    for apy in grid_apys {
        let Some(target_e) = exchange_rate_from_implied_apy(apy, comp.time_to_expiry) else {
            break;
        };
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

    let spot_idx = libm::ceil(comp.spot_implied_apy / STEP_FINE_APY);
    if !(spot_idx.is_finite() && spot_idx.abs() <= MAX_GRID_INDEX) {
        return levels;
    }
    let first_fine = (spot_idx as i64) - 1;
    let mut grid_apys = Vec::with_capacity((FINE_STEPS + COARSE_STEPS) as usize);
    for i in 0..FINE_STEPS {
        let idx = first_fine - i;
        if idx <= 0 {
            break;
        }
        grid_apys.push((idx as f64) * STEP_FINE_APY);
    }
    let last_fine = first_fine - FINE_STEPS + 1;
    let coarse_start = (last_fine - 1).div_euclid(COARSE_MULT) * COARSE_MULT;
    for i in 0..COARSE_STEPS {
        let idx = coarse_start - i * COARSE_MULT;
        if idx <= 0 {
            break;
        }
        grid_apys.push((idx as f64) * STEP_FINE_APY);
    }

    let mut prev_q = 0.0;
    let mut prev_cost = 0.0;
    let mut best_ceiling = 0.0;
    for apy in grid_apys {
        let Some(target_e) = exchange_rate_from_implied_apy(apy, comp.time_to_expiry) else {
            break;
        };
        if target_e <= min_e {
            break;
        }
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
    use crate::pendle::math::calc_yt_buy_cost;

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
        }
    }

    fn yt_market() -> PendleBookMarket {
        PendleBookMarket {
            instrument: "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C".to_owned(),
            token_kind: PendleTokenKind::Yt,
            pt_decimals: 18,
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
    fn expired_market_clears_book_cleanly() {
        let state = monad_susde_state();
        let mut pt_book = PendlePoolBook::new(pt_market(), state.clone(), TS_NS);
        assert!(!pt_book.bids().is_empty());
        let expiry_ns = state.expiry * 1_000_000_000;
        let diff = pt_book
            .refresh_dynamic_state(
                state.py_index,
                state.ln_fee_rate_root,
                state.reserve_fee_percent,
                expiry_ns,
                140_000_000,
            )
            .expect("clearing expired book must emit zero-quantity removals");
        let ml = diff.as_multi_level_book_update().unwrap();
        assert!(ml.updates.iter().all(|u| u.qty_after == 0.0));
        assert!(pt_book.bids().is_empty() && pt_book.asks().is_empty());
    }
}
