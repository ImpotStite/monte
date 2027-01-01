//! When an instrument that expires stops trading, from its ID.

use monte_core::{InstrumentId, Timestamp};

/// When `instrument` matures, or `None` if it never does.
///
/// Only Pendle tokens do, at midnight UTC on the date in their ID,
/// `<PENDLE|PENDLELOB>.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`. From
/// then on their market takes no trade and its book is gone for good.
pub fn maturity_ns(instrument: &InstrumentId) -> Option<Timestamp> {
    let (venue, rest) = instrument.as_str().split_once('.')?;
    if !matches!(venue, "PENDLE" | "PENDLELOB") {
        return None;
    }
    let (_, symbol) = rest.split_once('.')?;
    if !matches!(symbol.split_once('_')?.0, "PT" | "YT") {
        return None;
    }
    let date = symbol.rsplit('_').nth(1)?;
    parse_ddmmmyyyy_utc_seconds(date)?.checked_mul(1_000_000_000)
}

/// Convert `DDMMMYYYY` to `00:00:00 UTC` Unix seconds using Howard Hinnant's
/// civil-from-days inverse (`days_from_civil`).
pub fn parse_ddmmmyyyy_utc_seconds(raw: &str) -> Option<u64> {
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
    fn only_pendle_tokens_mature() {
        let maturity = |id: &str| maturity_ns(&InstrumentId::from(id));
        for id in [
            "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
        ] {
            assert_eq!(maturity(id), Some(1_801_094_400_000_000_000), "{id}");
        }
        for id in [
            "BINANCE.BTCUSDT",
            "KURU2.MONUSDC",
            "OTHER.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLE.143.LP_SUSDE_28JAN2027_9BF15C",
            "PENDLE.143.PT_SUSDE_30FEB2027_9BF15C",
        ] {
            assert_eq!(maturity(id), None, "{id}");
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
