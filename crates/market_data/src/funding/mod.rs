//! Universal funding archive. Coverage belongs to the segment, independently
//! of the number of settlements in the requested interval.
mod sync;
use crate::replay::recorded_markets::{MARKET_DEFINITION_KEY, market_dir_name};
use anyhow::{Context, Result, ensure};
use apache_avro::{Reader, from_value};
use monte_core::{InstrumentId, Timestamp, is_perp_instrument};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::File,
    path::{Path, PathBuf},
};
pub use sync::run;

const SECOND: u64 = 1_000_000_000;
const HOUR: u64 = 3600 * SECOND;
const DAY: u64 = 24 * HOUR;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Settlement {
    pub timestamp_ns: Timestamp,
    pub funding_rate: f64,
    pub reference_price: Option<f64>,
}

impl Settlement {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.funding_rate.is_finite()
                && self.reference_price.is_none_or(|p| p.is_finite() && p > 0.),
            "invalid funding settlement {self:?}"
        );
        Ok(())
    }
}

fn stream(venue: &str) -> Option<&'static str> {
    match venue {
        "BINANCE" => Some("binance/usdm/funding"),
        "BYBIT" => Some("bybit/linear/funding"),
        "HELLOTRADE" => Some("hellotrade/funding"),
        "HYPERLIQUID" => Some("hyperliquid/funding"),
        "AFPERPS" => Some("afperps/funding"),
        "ATLAS" => Some("atlas/perp/funding"),
        "BASED" => Some("based/perp/funding"),
        "BITGET" => Some("bitget/perp/funding"),
        "CDC" => Some("cdc/funding"),
        "EXTENDED" => Some("extended/perp/funding"),
        "GATE" => Some("gate/perp/funding"),
        "KALSHI" => Some("kalshi/perp/funding"),
        "KUCOIN" => Some("kucoin/perp/funding"),
        "LIGHTER" => Some("lighter/perp/funding"),
        "OKX" => Some("okx/swap/funding"),
        "QFEX" => Some("qfex/funding"),
        "TRAVIX" => Some("travix/funding"),
        _ => None,
    }
}

fn path(dir: &Path, day: u64, closed: bool) -> PathBuf {
    let date = chrono::DateTime::from_timestamp_nanos(day as i64);
    let name = if closed {
        format!("{day}_{}.avro", day + DAY)
    } else {
        format!("{day}.avro")
    };
    dir.join(date.format("%Y/%m/%d").to_string()).join(name)
}

fn read(file: &Path, instrument: &str, start: u64, end: u64) -> Result<Vec<Settlement>> {
    let mut reader =
        Reader::new(File::open(file).with_context(|| format!("opening {}", file.display()))?)?;
    let metadata = reader.user_metadata();
    let definition: serde_json::Value = serde_json::from_slice(
        metadata
            .get(MARKET_DEFINITION_KEY)
            .context("missing funding market definition")?,
    )?;
    ensure!(
        definition["instrument"] == instrument,
        "wrong funding instrument"
    );
    let bounds: [u64; 3] = serde_json::from_slice(
        metadata
            .get("funding_coverage")
            .context("missing funding coverage")?,
    )?;
    let [from, to, count] = bounds;
    ensure!(
        from <= start && end <= to && from < to && (to - 1) / DAY == from / DAY,
        "funding coverage [{from},{to}) does not cover [{start},{end})"
    );
    let mut rows = Vec::new();
    for value in &mut reader {
        let row: Settlement = from_value(&value?)?;
        row.validate()?;
        ensure!(
            (from..to).contains(&row.timestamp_ns)
                && rows
                    .last()
                    .is_none_or(|p: &Settlement| p.timestamp_ns < row.timestamp_ns),
            "invalid funding event order or timestamp"
        );
        rows.push(row);
    }
    ensure!(rows.len() as u64 == count, "incomplete funding segment");
    rows.retain(|row| (start..end).contains(&row.timestamp_ns));
    Ok(rows)
}

// A research host can fetch a rolling snapshot before its first finalized
// segment. Always prefer the finalized file and fail if it is corrupt.
fn read_day(
    root: &Path,
    dir: Option<&Path>,
    name: &str,
    start: u64,
    end: u64,
    today: u64,
) -> Result<Vec<Settlement>> {
    let day = start / DAY * DAY;
    ensure!(!name.contains('/'), "invalid funding snapshot name");
    let cached = root.join(".funding-open").join(format!("{name}.avro"));
    if let Some(closed) = dir.map(|d| path(d, day, true)).filter(|p| p.exists()) {
        return read(&closed, name, start, end);
    }
    ensure!(
        day == today,
        "missing finalized funding for {name} on UTC day {day}"
    );
    if let Some(dir) = dir {
        let open = path(dir, day, false);
        if open.exists() {
            let local = read(&open, name, start, end);
            // A manual backfill may cover less of today than the latest sync.
            if local.is_ok() || !cached.exists() {
                return local;
            }
        }
    }
    read(&cached, name, start, end)
}

pub type Schedule = BTreeMap<Timestamp, Vec<(InstrumentId, Settlement)>>;

pub fn load<'a>(
    root: &Path,
    instruments: impl Iterator<Item = &'a InstrumentId>,
    start: u64,
    end: u64,
) -> Result<Schedule> {
    ensure!(
        start < end && end <= i64::MAX as u64,
        "invalid funding replay interval"
    );
    let today = chrono::Utc::now().timestamp_nanos_opt().unwrap() as u64 / DAY * DAY;
    let mut schedule = Schedule::new();
    for id in instruments {
        let name = id.as_str();
        if !is_perp_instrument(name) {
            continue;
        }
        let Some((venue, _)) = name.split_once('.') else {
            continue;
        };
        let prefix = stream(venue).with_context(|| {
            format!("unsupported funding instrument {name} with include_funding enabled")
        })?;
        let stream_root = root.join(prefix);
        let selector = match venue {
            "AFPERPS" | "LIGHTER" | "ATLAS" | "KUCOIN" | "KALSHI" => {
                format!("--venue {venue} --native <recorder-native-id>")
            }
            "HYPERLIQUID" if name.matches('.').count() > 1 => {
                format!("--venue {venue} --native <coin>")
            }
            _ => format!("--instrument {name}"),
        };
        let hint = || {
            format!(
                "missing or invalid funding coverage for {name} [{start},{end}) under {}. Run MARKET_DATA_ROOT={} MARKET_DATA_SEGMENT_SPOOL=none target/release/funding_sync {selector} --start-ns {start} --end-ns {end}",
                stream_root.display(),
                root.display()
            )
        };
        let dir = market_dir_name(&stream_root, name)?.map(|dir| stream_root.join(dir));
        let mut day = start / DAY * DAY;
        while day < end {
            let rows = read_day(
                root,
                dir.as_deref(),
                name,
                start.max(day),
                end.min(day + DAY),
                today,
            )
            .with_context(hint)?;
            for row in rows {
                schedule
                    .entry(row.timestamp_ns)
                    .or_default()
                    .push((id.clone(), row));
            }
            day += DAY;
        }
    }
    Ok(schedule)
}
