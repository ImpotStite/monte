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
//! - project consumed (`aggressed`) levels across pure time-decay and
//!   `pyIndex` redraws at constant implied rate while leaving genuine
//!   swap-driven price moves and newly added liquidity unblocked.

use super::pendle_lob::{PendleLobKind, parse_pendle_instrument};
use super::{LevelBook, LevelKey};
use crate::util::QTY_EPSILON;
use monte_core::{InstrumentId, Timestamp};
use std::collections::BTreeSet;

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

/// Snapshot of pre-update `PendleAmm` keys and consumed (`aggressed`) depth,
/// only populated when the book currently holds consumed levels.
pub(super) struct PendleAmmPreUpdate {
    old_ts: Option<Timestamp>,
    pre_keys: BTreeSet<LevelKey>,
    old_aggressed: Vec<(LevelKey, f64)>,
}

/// Live per-simulator state for `PENDLE.*` AMM books.
#[derive(Clone, Debug, Default)]
pub(super) struct PendleAmmState {
    last_book_ts: Option<Timestamp>,
}

impl PendleAmmState {
    pub(super) fn clear(&mut self) {
        self.last_book_ts = None;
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

    /// Update the tracked book timestamp and migrate any disappeared aggressed
    /// levels onto their time-decayed / `pyIndex`-shifted counterparts.
    pub(super) fn after_update(
        &mut self,
        model: PendleAmmModel,
        book: &mut LevelBook,
        pre: Option<PendleAmmPreUpdate>,
        new_ts: Timestamp,
    ) {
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
                .levels_on_side(side)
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
                        let tol = BASE_IMPLIED_LN_RATE_TOL.max(old_r.abs() * REL_IMPLIED_LN_RATE_TOL);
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
