//! Implied-APY-keyed queue model helpers for Pendle Limit Order Book (`PENDLELOB`).
//!
//! Pendle Limit Orders rest at a fixed `lnImpliedRate` (implied APY), while the
//! Socket.IO book feed converts resting orders to `accountingAsset` prices using
//! a periodically refreshed clock (~3 min cadence) and on-chain `OrderFilledV2`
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
//! invariants while executing aggressive fills at exact current `accountingAsset`
//! prices and passive fills at each order's resting limit price.

use super::{CrossedRealLiquidity, LevelFeed, LevelKey, OrderBookExchangeSimulator};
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
    /// canonical APY key in `(0, 1)`, strictly increasing with `price` on both
    /// `PT` and `YT`. Returns `None` at or past expiry or for out-of-range prices.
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
        if !(apy >= 0.0 && apy.is_finite()) {
            return None;
        }
        let apy_q = ((apy * APY_BUCKET_SCALE).round() / APY_BUCKET_SCALE).max(MIN_QUANTIZED_APY);
        let key = match self.kind {
            PendleLobKind::Pt => 1.0 / (1.0 + apy_q),
            PendleLobKind::Yt => apy_q / (1.0 + apy_q),
        };
        (key > 0.0 && key < 1.0 && key.is_finite()).then_some(key)
    }

    /// Project a raw `accountingAsset` book snapshot into APY-keyed levels and
    /// return both the mapped snapshot and the exact current `accountingAsset`
    /// price per APY key (best price if two wire entries share a bucket).
    pub(super) fn map_snapshot(
        self,
        snapshot: &BookSnapshot,
    ) -> (BookSnapshot, BTreeMap<LevelKey, f64>) {
        let mut real_prices = BTreeMap::new();
        let bids = map_side(
            self,
            Side::Buy,
            &snapshot.bids,
            snapshot.timestamp,
            &mut real_prices,
        );
        let asks = map_side(
            self,
            Side::Sell,
            &snapshot.asks,
            snapshot.timestamp,
            &mut real_prices,
        );
        let mapped = BookSnapshot {
            instrument: snapshot.instrument.clone(),
            timestamp: snapshot.timestamp,
            bids,
            asks,
            curves: None,
        };
        (mapped, real_prices)
    }
}

fn map_side(
    model: PendleLobModel,
    side: Side,
    levels: &[FeedBookLevel],
    timestamp: Timestamp,
    real_prices: &mut BTreeMap<LevelKey, f64>,
) -> Vec<FeedBookLevel> {
    let mut by_key: BTreeMap<LevelKey, f64> = BTreeMap::new();
    for level in levels {
        let qty = level.quantity();
        if qty <= QTY_EPSILON {
            continue;
        }
        let Some(key_price) = model.apy_key(level.price, timestamp) else {
            continue;
        };
        let key = LevelKey::new(side, key_price);
        *by_key.entry(key).or_insert(0.0) += qty;
        real_prices
            .entry(key)
            .and_modify(|existing| {
                *existing = match side {
                    Side::Buy => existing.max(level.price),
                    Side::Sell => existing.min(level.price),
                };
            })
            .or_insert(level.price);
    }

    let mut out = Vec::with_capacity(by_key.len());
    match side {
        Side::Buy => {
            for (key, qty) in by_key.into_iter().rev() {
                out.push(BookLevel::new(key.price(), qty).into());
            }
        }
        Side::Sell => {
            for (key, qty) in by_key {
                out.push(BookLevel::new(key.price(), qty).into());
            }
        }
    }
    out
}

impl OrderBookExchangeSimulator {
    /// Check whether a `post_only` order at real `accountingAsset` `limit_price`
    /// would cross any resting liquidity in the `PENDLELOB` book, comparing
    /// against each bucket's exact current `accountingAsset` price rather than
    /// quantized APY keys.
    pub(super) fn pendle_lob_crossed_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        let resting_side = opposite_side(taker_side);
        let mut simulated_only = false;
        let iter: Box<dyn Iterator<Item = (&LevelKey, &f64)> + '_> = match taker_side {
            Side::Buy => Box::new(self.pendle_lob_prices.iter()),
            Side::Sell => Box::new(self.pendle_lob_prices.iter().rev()),
        };
        for (&key, &real_price) in iter {
            if key.side() != resting_side {
                continue;
            }
            if !limit_price_crosses_resting(taker_side, limit_price, real_price) {
                continue;
            }
            let Some(visible) = self.level_book.visible_quantity(key) else {
                continue;
            };
            if visible <= QTY_EPSILON {
                continue;
            }
            let available = self.level_book.available_quantity(key);
            if available > QTY_EPSILON {
                return Some(CrossedRealLiquidity::MarketData);
            }
            simulated_only = true;
        }
        simulated_only.then_some(CrossedRealLiquidity::SimulatedOnly)
    }

    /// Take the best available opposite-side `PENDLELOB` level whose exact
    /// current `accountingAsset` price is crossed by `limit_price`, returning
    /// `(filled_quantity, real_execution_price)`.
    pub(super) fn aggress_pendle_lob_level(
        &mut self,
        side: Side,
        limit_price: f64,
        remaining_size: f64,
    ) -> Option<(f64, f64)> {
        let resting_side = opposite_side(side);
        let best = match side {
            Side::Buy => self
                .pendle_lob_prices
                .iter()
                .filter(|(k, real_px)| {
                    k.side() == resting_side
                        && limit_price_crosses_resting(side, limit_price, **real_px)
                })
                .find_map(|(&k, &real_px)| {
                    let avail = self.level_book.available_quantity(k);
                    (avail > QTY_EPSILON).then_some((k, avail, real_px))
                }),
            Side::Sell => self
                .pendle_lob_prices
                .iter()
                .rev()
                .filter(|(k, real_px)| {
                    k.side() == resting_side
                        && limit_price_crosses_resting(side, limit_price, **real_px)
                })
                .find_map(|(&k, &real_px)| {
                    let avail = self.level_book.available_quantity(k);
                    (avail > QTY_EPSILON).then_some((k, avail, real_px))
                }),
        };
        best.map(|(key, available, real_price)| {
            let quantity = available.min(remaining_size);
            self.level_book.aggress(key, quantity);
            (quantity, real_price)
        })
    }
}

/// Parse `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` into
/// `(kind, expiry_utc_seconds)` with no external date crate dependency.
fn parse_instrument(instrument: &str) -> Option<(PendleLobKind, u64)> {
    let rest = instrument.strip_prefix("PENDLELOB.")?;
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
