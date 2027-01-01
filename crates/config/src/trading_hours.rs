//! A strategy's trading hours: the daily window, in a named time zone, in which
//! it may place orders. Wall-clock times in an IANA zone, not UTC offsets, so
//! the window follows daylight saving time.

use chrono::{DateTime, Datelike, Days, LocalResult, NaiveDate, NaiveTime, TimeZone};
use chrono_tz::Tz;
use monte_core::Timestamp;
use serde::Deserialize;
use std::fmt;

/// Wall-clock times are resolved within this many minutes past a local time
/// that does not exist, such as one skipped by a spring-forward change.
const MAX_GAP_MINUTES: u32 = 24 * 60;

/// `days` names, in `Weekday::num_days_from_monday` order.
const DAY_NAMES: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

/// `trading_hours` in a strategy config. Each listed day's window opens at
/// `start` and closes at `end`, local time in `time_zone`. An `end` at or
/// before `start` closes the next day, so a window can run overnight; `days`
/// then names the day it opens. Without `days`, every day has a window.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawTradingHours")]
pub struct TradingHours {
    time_zone: Tz,
    start: NaiveTime,
    end: NaiveTime,
    /// Indexed by `Weekday::num_days_from_monday`.
    days: [bool; 7],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTradingHours {
    time_zone: String,
    start: String,
    end: String,
    #[serde(default)]
    days: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradingHoursError(String);

impl fmt::Display for TradingHoursError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "trading_hours: {}", self.0)
    }
}

impl std::error::Error for TradingHoursError {}

impl TryFrom<RawTradingHours> for TradingHours {
    type Error = TradingHoursError;

    fn try_from(raw: RawTradingHours) -> Result<Self, Self::Error> {
        let error = |message: String| TradingHoursError(message);
        let time_zone = raw.time_zone.parse::<Tz>().map_err(|_| {
            error(format!(
                "time_zone must be an IANA time zone such as America/New_York; got {:?}",
                raw.time_zone
            ))
        })?;
        let start = parse_time(&raw.start).map_err(|message| error(format!("start {message}")))?;
        let end = parse_time(&raw.end).map_err(|message| error(format!("end {message}")))?;
        if start == end {
            return Err(error(format!(
                "start and end must differ; both are {}",
                raw.start
            )));
        }
        let days = match raw.days {
            None => [true; 7],
            Some(names) => {
                if names.is_empty() {
                    return Err(error(
                        "days must name at least one day, or be left out for every day".to_owned(),
                    ));
                }
                let mut days = [false; 7];
                for name in &names {
                    let index = DAY_NAMES
                        .iter()
                        .position(|day| day == name)
                        .ok_or_else(|| {
                            error(format!(
                                "days must be among {}; got {name:?}",
                                DAY_NAMES.join(", ")
                            ))
                        })?;
                    days[index] = true;
                }
                days
            }
        };
        Ok(Self {
            time_zone,
            start,
            end,
            days,
        })
    }
}

fn parse_time(value: &str) -> Result<NaiveTime, String> {
    NaiveTime::parse_from_str(value, "%H:%M:%S")
        .or_else(|_| NaiveTime::parse_from_str(value, "%H:%M"))
        .map_err(|_| format!("must be a 24-hour local time HH:MM or HH:MM:SS; got {value:?}"))
}

/// Whether trading hours contain a time, and when that next changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TradingHoursStatus {
    pub open: bool,
    pub next_change_ns: Timestamp,
}

impl TradingHours {
    /// Whether `timestamp_ns` (Unix nanoseconds) falls in a window, and the
    /// next window boundary after it. Windows include their start and exclude
    /// their end.
    pub fn status_at(&self, timestamp_ns: Timestamp) -> TradingHoursStatus {
        let today = self.local_date(timestamp_ns);
        // Yesterday's window can still be open when it runs overnight.
        for date in [today.pred_opt(), Some(today)].into_iter().flatten() {
            if let Some((start_ns, end_ns)) = self.window(date)
                && start_ns <= timestamp_ns
                && timestamp_ns < end_ns
            {
                return TradingHoursStatus {
                    open: true,
                    next_change_ns: end_ns,
                };
            }
        }
        // Validation keeps at least one day, so a window opens within a week.
        let next_change_ns = (0..=8)
            .filter_map(|offset| today.checked_add_days(Days::new(offset)))
            .filter_map(|date| self.window(date))
            .map(|(start_ns, _)| start_ns)
            .find(|&start_ns| start_ns > timestamp_ns)
            .unwrap_or(Timestamp::MAX);
        TradingHoursStatus {
            open: false,
            next_change_ns,
        }
    }

    /// The window opening on `date`, in Unix nanoseconds, if it has one.
    fn window(&self, date: NaiveDate) -> Option<(Timestamp, Timestamp)> {
        if !self.days[date.weekday().num_days_from_monday() as usize] {
            return None;
        }
        let end_date = if self.end <= self.start {
            date.succ_opt()?
        } else {
            date
        };
        Some((
            self.resolve(date, self.start)?,
            self.resolve(end_date, self.end)?,
        ))
    }

    /// The instant of a local wall-clock time. An ambiguous one, repeated by
    /// a fall-back change, is its first occurrence; one skipped by a
    /// spring-forward change is the first local time after the gap.
    fn resolve(&self, date: NaiveDate, time: NaiveTime) -> Option<Timestamp> {
        let local = date.and_time(time);
        let instant = (0..=MAX_GAP_MINUTES).find_map(|minutes| {
            let candidate = local + chrono::Duration::minutes(i64::from(minutes));
            match self.time_zone.from_local_datetime(&candidate) {
                LocalResult::Single(instant) | LocalResult::Ambiguous(instant, _) => Some(instant),
                LocalResult::None => None,
            }
        })?;
        Some(u64::try_from(instant.timestamp_nanos_opt()?).unwrap_or(0))
    }

    fn local_date(&self, timestamp_ns: Timestamp) -> NaiveDate {
        let nanos = i64::try_from(timestamp_ns).unwrap_or(i64::MAX);
        DateTime::from_timestamp_nanos(nanos)
            .with_timezone(&self.time_zone)
            .date_naive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn hours(json: &str) -> TradingHours {
        serde_json::from_str(json).unwrap()
    }

    fn ns(utc: &str) -> Timestamp {
        let instant = DateTime::parse_from_rfc3339(utc)
            .unwrap()
            .with_timezone(&Utc);
        instant.timestamp_nanos_opt().unwrap() as Timestamp
    }

    fn new_york_day() -> TradingHours {
        hours(r#"{"time_zone": "America/New_York", "start": "09:00", "end": "16:00"}"#)
    }

    #[test]
    fn window_follows_daylight_saving_time() {
        let hours = new_york_day();
        // EST (UTC-5) in January: 09:00 local is 14:00 UTC.
        assert_eq!(
            hours.status_at(ns("2026-01-15T13:59:59Z")),
            TradingHoursStatus {
                open: false,
                next_change_ns: ns("2026-01-15T14:00:00Z"),
            }
        );
        assert_eq!(
            hours.status_at(ns("2026-01-15T14:00:00Z")),
            TradingHoursStatus {
                open: true,
                next_change_ns: ns("2026-01-15T21:00:00Z"),
            }
        );
        // EDT (UTC-4) in July: 09:00 local is 13:00 UTC.
        assert_eq!(
            hours.status_at(ns("2026-07-15T13:00:00Z")),
            TradingHoursStatus {
                open: true,
                next_change_ns: ns("2026-07-15T20:00:00Z"),
            }
        );
        assert_eq!(
            hours.status_at(ns("2026-07-15T20:00:00Z")),
            TradingHoursStatus {
                open: false,
                next_change_ns: ns("2026-07-16T13:00:00Z"),
            }
        );
    }

    #[test]
    fn next_open_crosses_a_daylight_saving_change() {
        // New York springs forward on 2026-03-08: Saturday's close is 21:00
        // UTC, Sunday's open 13:00 UTC.
        let hours = new_york_day();
        assert_eq!(
            hours.status_at(ns("2026-03-07T21:00:00Z")),
            TradingHoursStatus {
                open: false,
                next_change_ns: ns("2026-03-08T13:00:00Z"),
            }
        );
    }

    #[test]
    fn days_skip_the_weekend() {
        let hours = hours(
            r#"{"time_zone": "America/New_York", "start": "09:30", "end": "16:00",
                "days": ["Mon", "Tue", "Wed", "Thu", "Fri"]}"#,
        );
        // Friday 2026-11-20 closes at 21:00 UTC; Monday opens at 14:30 UTC.
        assert_eq!(
            hours.status_at(ns("2026-11-20T21:00:00Z")),
            TradingHoursStatus {
                open: false,
                next_change_ns: ns("2026-11-23T14:30:00Z"),
            }
        );
        assert!(!hours.status_at(ns("2026-11-22T15:00:00Z")).open);
    }

    #[test]
    fn overnight_window_opens_on_its_listed_day() {
        let hours = hours(
            r#"{"time_zone": "Asia/Tokyo", "start": "22:00", "end": "02:00",
                "days": ["Fri"]}"#,
        );
        // Friday 22:00 JST is 13:00 UTC; it closes Saturday 02:00 JST, 17:00
        // UTC Friday.
        assert_eq!(
            hours.status_at(ns("2026-11-20T16:00:00Z")),
            TradingHoursStatus {
                open: true,
                next_change_ns: ns("2026-11-20T17:00:00Z"),
            }
        );
        // Saturday 22:00 JST is outside: only Friday's window is listed.
        assert_eq!(
            hours.status_at(ns("2026-11-21T13:30:00Z")),
            TradingHoursStatus {
                open: false,
                next_change_ns: ns("2026-11-27T13:00:00Z"),
            }
        );
    }

    #[test]
    fn skipped_local_time_opens_after_the_gap() {
        // 02:30 does not exist in New York on 2026-03-08; it opens at 03:00
        // EDT, 07:00 UTC.
        let hours = hours(r#"{"time_zone": "America/New_York", "start": "02:30", "end": "05:00"}"#);
        assert_eq!(
            hours.status_at(ns("2026-03-08T06:00:00Z")),
            TradingHoursStatus {
                open: false,
                next_change_ns: ns("2026-03-08T07:00:00Z"),
            }
        );
    }

    #[test]
    fn rejects_invalid_hours() {
        for (json, expected) in [
            (
                r#"{"time_zone": "Eastern", "start": "09:00", "end": "16:00"}"#,
                "IANA time zone",
            ),
            (
                r#"{"time_zone": "UTC", "start": "9am", "end": "16:00"}"#,
                "start must be a 24-hour local time",
            ),
            (
                r#"{"time_zone": "UTC", "start": "09:00", "end": "09:00"}"#,
                "start and end must differ",
            ),
            (
                r#"{"time_zone": "UTC", "start": "09:00", "end": "16:00", "days": []}"#,
                "at least one day",
            ),
            (
                r#"{"time_zone": "UTC", "start": "09:00", "end": "16:00", "days": ["Funday"]}"#,
                "days must be among",
            ),
            (
                r#"{"time_zone": "UTC", "start": "09:00", "end": "16:00", "until": "x"}"#,
                "unknown field",
            ),
        ] {
            let error = serde_json::from_str::<TradingHours>(json).unwrap_err();
            assert!(
                error.to_string().contains(expected),
                "{json}: {error} lacks {expected:?}"
            );
        }
    }
}
