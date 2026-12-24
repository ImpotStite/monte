//! What holding a Pendle position pays, for strategy simulation: the interest
//! of a `YT`, from the archived `pyIndex`, and the maturity both tokens redeem
//! at.
//!
//! `pyIndex` is the accounting asset one SY is worth. It never falls. Between
//! two readings `YT` accrues `amount * (1 / previous - 1 / current)` SY
//! (`InterestManagerYT._distributeInterestPrivate`), worth
//! `amount * (current / previous - 1)` in the accounting asset the books are
//! quoted in. Accrual stops at maturity, when 1 `PT` redeems for 1 accounting
//! asset and 1 `YT` for nothing (`PendleYieldToken._redeemPY`).

use super::PendleMarket;
use super::replay::resolve_archived_market;
use super::store::{StoredEvent, StoredSnapshot};
use super::venue::{incremental_root, read_snapshots, snapshot_root};
use crate::avro_files::discover_avro_files;
use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use monte_core::{InstrumentId, Timestamp};
use monte_venues::pendle::definition::PendleTokenKind;
use std::path::Path;

/// The longest stretch without a `pyIndex` reading that still counts as
/// covered. The recorder and its backfills store one every minute.
const MAX_INDEX_GAP_NS: i64 = 3_600_000_000_000;

/// The token kind and maturity of a `PENDLE` or `PENDLELOB` instrument, from
/// its ID (`<venue>.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`). `None`
/// for any other instrument.
pub fn token_and_maturity(instrument: &InstrumentId) -> Option<(PendleTokenKind, Timestamp)> {
    let (_, symbol) = chain_and_symbol(instrument)?;
    let (kind, rest) = symbol.split_once('_')?;
    let kind = match kind {
        "PT" => PendleTokenKind::Pt,
        "YT" => PendleTokenKind::Yt,
        _ => return None,
    };
    let date = rest.rsplit('_').nth(1)?;
    let midnight = NaiveDate::parse_from_str(date, "%d%b%Y")
        .ok()?
        .and_hms_opt(0, 0, 0)?
        .and_utc();
    Some((kind, u64::try_from(midnight.timestamp_nanos_opt()?).ok()?))
}

fn chain_and_symbol(instrument: &InstrumentId) -> Option<(&str, &str)> {
    let (venue, rest) = instrument.as_str().split_once('.')?;
    matches!(venue, "PENDLE" | "PENDLELOB")
        .then(|| rest.split_once('.'))
        .flatten()
}

/// The interest one `YT` earns in `[start_ns, end_ns)`, before Pendle's fee:
/// each time `pyIndex` rose and by what fraction. Accrual ends at maturity, on
/// the first index read from then on, as `PostExpiryData.firstPYIndex` does.
///
/// A `PENDLELOB` archive does not store `pyIndex`, so both venues read it from
/// the market's `PENDLE` archive, whichever of its two tokens was recorded.
pub fn yt_interest(
    root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<Vec<(Timestamp, f64)>> {
    let (chain, symbol) = chain_and_symbol(instrument)
        .with_context(|| format!("{instrument} is not a Pendle instrument"))?;
    let (_, maturity) =
        token_and_maturity(instrument).with_context(|| format!("{instrument} has no maturity"))?;
    let yt = format!("PENDLE.{chain}.{symbol}");
    let pt = format!("PENDLE.{chain}.{}", symbol.replacen("YT_", "PT_", 1));
    let read = || {
        let market = resolve_archived_market(root, &yt.as_str().into())
            .or_else(|_| resolve_archived_market(root, &pt.as_str().into()))?;
        let (start, end) = (i64::try_from(start_ns)?, i64::try_from(end_ns)?);
        let maturity = i64::try_from(maturity)?;
        if maturity >= end {
            return index_rises(read_index(root, &market, start, end)?, start, end);
        }
        let mut readings = read_index(root, &market, start, maturity + MAX_INDEX_GAP_NS)?;
        settle_at_maturity(&mut readings, maturity);
        index_rises(readings, start, maturity)
    };
    read().with_context(|| {
        format!(
            "no complete pyIndex history for {instrument} in [{start_ns},{end_ns}) under {}. \
             Record or backfill {yt} with pendle_recorder",
            root.display()
        )
    })
}

/// Every archived `pyIndex` from the last snapshot at or before `start_ns` up
/// to `end_ns`, on the clock replay runs on, oldest first.
fn read_index(
    root: &Path,
    market: &PendleMarket,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<(i64, u128)>> {
    let from = start_ns - MAX_INDEX_GAP_NS;
    let mut readings = Vec::new();
    for path in discover_avro_files(&snapshot_root(root, market), from, end_ns)? {
        for StoredSnapshot {
            snapshot_timestamp_ns,
            py_index,
            ..
        } in read_snapshots(&path)?
        {
            readings.push((snapshot_timestamp_ns, py_index.parse()?));
        }
    }
    for path in discover_avro_files(&incremental_root(root, market), from, end_ns)? {
        crate::avro_decode::read_rows(&path, |row: StoredEvent| {
            if let Some(index) = &row.py_index {
                let timestamp = row.received_timestamp_ns.unwrap_or(row.timestamp_ns);
                readings.push((timestamp, index.parse()?));
            }
            Ok(())
        })?;
    }
    readings.retain(|(timestamp, _)| (from..end_ns).contains(timestamp));
    readings.sort_unstable();
    Ok(readings)
}

/// Move the first of `readings` (oldest first) from `maturity` on to
/// `maturity`, and drop the later ones.
fn settle_at_maturity(readings: &mut Vec<(i64, u128)>, maturity: i64) {
    let after = readings.partition_point(|(timestamp, _)| *timestamp < maturity);
    readings.truncate(after + 1);
    if let Some(last) = readings.get_mut(after) {
        last.0 = maturity;
    }
}

/// The rises of `readings` (oldest first) after `start_ns`, once they are
/// known to cover `[start_ns, end_ns)` without a gap.
fn index_rises(
    readings: Vec<(i64, u128)>,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<(Timestamp, f64)>> {
    let mut rises = Vec::new();
    let mut index = 0_u128;
    let mut covered = None;
    for (timestamp, reading) in readings {
        ensure!(reading > 0, "pyIndex is zero at {timestamp}");
        if timestamp > start_ns {
            let last = covered.context("no reading in the hour before the start")?;
            ensure_no_gap(last, timestamp)?;
            // Snapshots and events run on slightly different clocks, so an
            // older index can follow a newer one. The index itself never falls.
            if reading > index {
                let fraction = (reading - index) as f64 / index as f64;
                rises.push((u64::try_from(timestamp)?, fraction));
            }
        }
        index = index.max(reading);
        covered = Some(timestamp);
    }
    ensure_no_gap(
        covered.context("no reading in the hour before the start")?,
        end_ns,
    )?;
    Ok(rises)
}

fn ensure_no_gap(from: i64, to: i64) -> Result<()> {
    ensure!(
        to - from <= MAX_INDEX_GAP_NS,
        "no reading between {from} and {to}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: i64 = 3_600_000_000_000;
    const ONE: u128 = 1_000_000_000_000_000_000;

    #[test]
    fn maturity_and_token_come_from_the_instrument_id() {
        let maturity = 1_801_094_400_000_000_000;
        for (id, expected) in [
            (
                "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
                Some((PendleTokenKind::Pt, maturity)),
            ),
            (
                "PENDLELOB.143.YT_SY_X_28JAN2027_9BF15C",
                Some((PendleTokenKind::Yt, maturity)),
            ),
            ("PENDLE.143.PT_SUSDE_31FEB2027_9BF15C", None),
            ("PENDLE.143.LP_SUSDE_28JAN2027_9BF15C", None),
            ("OTHER.143.PT_SUSDE_28JAN2027_9BF15C", None),
            ("KURU2.MONUSDC", None),
        ] {
            assert_eq!(token_and_maturity(&id.into()), expected, "{id}");
        }
    }

    #[test]
    fn rises_after_the_start_compound_to_the_whole_move() {
        let readings = vec![
            (-60, ONE * 11 / 10),
            (0, ONE * 12 / 10), // before the position: not earned
            (10, ONE * 12 / 10),
            (20, ONE * 1203 / 1000),
            (21, ONE * 12 / 10), // a late, older reading is not a fall
            (30, ONE * 1206 / 1000),
        ];
        let rises = index_rises(readings, 0, 40).unwrap();
        assert_eq!(rises.iter().map(|r| r.0).collect::<Vec<_>>(), [20, 30]);
        let total: f64 = rises.iter().map(|r| 1.0 + r.1).product();
        assert!((total - 1.005).abs() < 1e-12, "{total}");
    }

    #[test]
    fn accrual_ends_on_the_first_index_from_maturity_on() {
        let mut readings = vec![(0, 10), (50, 11), (103, 12), (110, 13)];
        settle_at_maturity(&mut readings, 100);
        assert_eq!(readings, [(0, 10), (50, 11), (100, 12)]);
        // An archive that stops before maturity keeps what it has.
        let mut readings = vec![(0, 10), (50, 11)];
        settle_at_maturity(&mut readings, 100);
        assert_eq!(readings, [(0, 10), (50, 11)]);
    }

    /// Both venues read the same archive, which may hold only the `PT` half,
    /// on the clock replay runs on.
    #[test]
    fn both_venues_read_the_pendle_archive() {
        use super::super::store::{
            INCREMENTAL, SNAPSHOT, StoredEventType, to_stored_event, to_stored_snapshot,
        };
        use super::super::{events::PendleEvent, math::PendlePoolState, venue_tests};
        use crate::clmm::EventContext;
        use crate::onchain::files::{WindowFile, publish};
        use crate::replay::recorded_markets::MARKET_DEFINITION_KEY;

        let root = std::env::temp_dir().join(format!("monte-pendle-yields-{}", std::process::id()));
        let definition = venue_tests::sample_definition(PendleTokenKind::Pt);
        let market = PendleMarket::from_definition(&definition).unwrap();
        let start = 1_793_307_600_000_000_000_i64;
        let second = 1_000_000_000;
        let context = EventContext {
            timestamp_ns: (start + 60 * second) as u64,
            block_number: 200,
            transaction_index: 0,
            log_index: 0,
            transaction_hash: "0xdef".to_owned(),
        };
        let index = PendleEvent::NewInterestIndex {
            py_index: ONE * 1206 / 1000,
        };
        let mut event = to_stored_event(&index, &context).unwrap();
        assert_eq!(event.event_type, StoredEventType::NewInterestIndex);
        event.received_timestamp_ns = Some(start + 61 * second);
        let write = |dir, schema, start_ns, row: apache_avro::types::Value| {
            let file = WindowFile {
                market_dir: dir,
                start_ns,
                end_ns: start_ns + 180 * second,
                schema,
                rows: &[row.resolve(schema).unwrap()],
                metadata: &[(
                    MARKET_DEFINITION_KEY,
                    serde_json::to_string(&definition).unwrap(),
                )],
            };
            publish(&file, apache_avro::Codec::Null, None).unwrap();
        };
        let event = apache_avro::to_value(&event).unwrap();
        let events = incremental_root(&root, &market);
        write(events, &*INCREMENTAL, start - 60 * second, event);
        let maturity = 1_801_094_400_000_000_000_i64;
        for (at, py_index) in [
            (start - 60 * second, ONE * 12 / 10),
            (maturity - 600 * second, ONE * 12 / 10),
            // The first index from maturity on is the last one YT earns.
            (maturity + 60 * second, ONE * 1206 / 1000),
            (maturity + 300 * second, ONE * 13 / 10),
        ] {
            let pool = PendlePoolState {
                py_index,
                ..PendlePoolState::empty()
            };
            let snapshot = to_stored_snapshot(&pool, at, 100, "0xabc").unwrap();
            let snapshot = apache_avro::to_value(&snapshot).unwrap();
            write(snapshot_root(&root, &market), &*SNAPSHOT, at, snapshot);
        }

        let (from, to) = (start as u64, (start + 120 * second) as u64);
        for venue in ["PENDLE", "PENDLELOB"] {
            let id = format!("{venue}.143.YT_SUSDE_28JAN2027_9BF15C").into();
            let interest = yt_interest(&root, &id, from, to).unwrap();
            assert_eq!(interest.len(), 1);
            assert_eq!(interest[0].0, (start + 61 * second) as u64);
            assert!((interest[0].1 - 0.005).abs() < 1e-15);
            let (from, to) = (maturity - 300 * second, maturity + 600 * second);
            let last = yt_interest(&root, &id, from as u64, to as u64).unwrap();
            assert_eq!(last, [(maturity as u64, interest[0].1)]);
        }
        let other = "PENDLELOB.143.YT_OTHER_28JAN2027_ABCDEF".into();
        let error = yt_interest(&root, &other, from, to).unwrap_err();
        assert!(error.to_string().contains("PENDLE.143.YT_OTHER"), "{error}");
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn missing_history_is_an_error_not_zero_yield() {
        let at = |times: &[i64]| times.iter().map(|&t| (t, ONE)).collect::<Vec<_>>();
        assert!(index_rises(at(&[0, HOUR, 2 * HOUR]), 0, 3 * HOUR).is_ok());
        for (name, times, end) in [
            ("empty", &[][..], HOUR),
            ("starts late", &[1], HOUR),
            ("hole", &[0, HOUR + 1], 2 * HOUR),
            ("stops early", &[0], HOUR + 1),
        ] {
            assert!(index_rises(at(times), 0, end).is_err(), "{name}");
        }
    }
}
