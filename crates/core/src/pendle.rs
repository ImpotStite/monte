//! What a Pendle limit order is worth as time passes.
//!
//! A `PENDLELOB` order fixes an implied rate, not a price: as maturity nears,
//! the price of a rate rises for `PT` and falls for `YT`.

use crate::{InstrumentId, Timestamp};

/// How far Pendle's displayed prices can lag. Its book is priced again every
/// 180 s (observed on 16 December 2026), and an image takes time to arrive.
pub const MAX_PRICE_AGE_NS: Timestamp = 200 * 1_000_000_000;

/// Whether an instrument is a Principal Token or a Yield Token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendleToken {
    Pt,
    Yt,
}

/// A `PENDLELOB` instrument, which is all it takes to follow the price of a
/// resting order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendleLobInstrument {
    token: PendleToken,
    expiry_ns: Timestamp,
}

impl PendleLobInstrument {
    /// `None` for any other venue.
    pub fn parse(instrument: &InstrumentId) -> Option<Self> {
        let (token, expiry_s) = parse_pendle_instrument("PENDLELOB.", instrument.as_str())?;
        Some(Self {
            token,
            expiry_ns: expiry_s.checked_mul(1_000_000_000)?,
        })
    }

    /// The price at `now` of an order submitted at `price`, and how far the
    /// displayed price of its rate can be from it.
    pub fn resting_price(self, price: f64, submitted: Timestamp, now: Timestamp) -> (f64, f64) {
        let at = |price, from| price_at_rate(self.token, self.expiry_ns, price, from, now);
        let current = at(price, submitted);
        let aged = at(current, now.saturating_sub(MAX_PRICE_AGE_NS));
        (current, (aged - current).abs())
    }
}

/// Project an `accountingAsset` price from `from_ts` to `to_ts` at constant
/// implied APY. Returns `price` verbatim when `from_ts == to_ts`, at or past
/// maturity, or for out-of-range prices.
pub fn price_at_rate(
    token: PendleToken,
    expiry_ns: Timestamp,
    price: f64,
    from_ts: Timestamp,
    to_ts: Timestamp,
) -> f64 {
    if from_ts == to_ts
        || from_ts >= expiry_ns
        || to_ts >= expiry_ns
        || !(price > 0.0 && price < 1.0)
        || !price.is_finite()
    {
        return price;
    }
    let pt_price = match token {
        PendleToken::Pt => price,
        PendleToken::Yt => 1.0 - price,
    };
    if !(pt_price > 0.0 && pt_price < 1.0) {
        return price;
    }
    let ratio = (expiry_ns - to_ts) as f64 / (expiry_ns - from_ts) as f64;
    let pt_at_to = libm::exp(libm::log(pt_price) * ratio);
    if !(pt_at_to > 0.0 && pt_at_to < 1.0 && pt_at_to.is_finite()) {
        return price;
    }
    match token {
        PendleToken::Pt => pt_at_to,
        PendleToken::Yt => 1.0 - pt_at_to,
    }
}

/// Parse `<prefix><chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` into
/// `(kind, expiry_utc_seconds)` with no external date crate dependency.
pub fn parse_pendle_instrument(prefix: &str, instrument: &str) -> Option<(PendleToken, u64)> {
    let rest = instrument.strip_prefix(prefix)?;
    let (chain_str, body) = rest.split_once('.')?;
    if chain_str.is_empty() || !chain_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (kind_str, after_kind) = body.split_once('_')?;
    let kind = match kind_str {
        "PT" => PendleToken::Pt,
        "YT" => PendleToken::Yt,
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

    const HOUR: Timestamp = 3_600_000_000_000;

    #[test]
    fn a_resting_price_follows_its_rate() {
        // 13 days before the maturity of 14 January 2027.
        let t0 = (1_799_884_800 - 13 * 86_400) * 1_000_000_000;
        let instrument =
            |id: &str| PendleLobInstrument::parse(&InstrumentId::from(id)).expect("a market");
        let pt = instrument("PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8");
        let yt = instrument("PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8");

        // A YT is worth about its rate times the time left.
        let (price, slack) = yt.resting_price(0.0025, t0, t0 + 24 * HOUR);
        assert!((price / 0.0025 - 12.0 / 13.0).abs() < 1e-3, "{price}");
        // 200 s of the 12 days left.
        assert!((slack / price - 200.0 / (12.0 * 86_400.0)).abs() < 1e-5);
        // PT and YT at one rate always add up to 1.
        let (pt_price, _) = pt.resting_price(0.9975, t0, t0 + 24 * HOUR);
        assert!((pt_price + price - 1.0).abs() < 1e-12);

        assert_eq!(yt.resting_price(0.0025, t0, t0).0, 0.0025);
        let matured = t0 + 14 * 24 * HOUR;
        assert_eq!(yt.resting_price(0.0025, t0, matured), (0.0025, 0.0));
    }

    #[test]
    fn only_pendle_limit_orders_drift() {
        for id in [
            "PENDLE.143.PT_USDAT_14JAN2027_88C5D8",
            "BINANCE.BTCUSDT",
            "PENDLELOB.143.USDAT",
        ] {
            assert_eq!(PendleLobInstrument::parse(&InstrumentId::from(id)), None);
        }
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
}
