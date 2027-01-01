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

/// How close to the end of the hour after maturity the readings must come to
/// show that no call settled in it. Snapshots are a minute apart.
const SETTLEMENT_END_SLACK_NS: i64 = 300_000_000_000;

/// One archived `pyIndex`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Reading {
    /// When replay sees it.
    at: i64,
    /// When the chain had it. A snapshot holds the last block before `at`.
    block: i64,
    index: u128,
    /// Whether a transaction updated the index, rather than a snapshot asking
    /// what it would be.
    call: bool,
}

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

/// The `PENDLE` instrument of the same token as `instrument`, which is on
/// `PENDLE` or `PENDLELOB`.
pub(super) fn pool_instrument(instrument: &InstrumentId) -> String {
    instrument.as_str().replacen("PENDLELOB.", "PENDLE.", 1)
}

/// The `PENDLE` archive of `instrument`'s market, whichever of its two tokens
/// was recorded.
pub(super) fn pool_archive(root: &Path, instrument: &InstrumentId) -> Result<PendleMarket> {
    let token = pool_instrument(instrument);
    let other = if token.contains(".YT_") {
        token.replacen(".YT_", ".PT_", 1)
    } else {
        token.replacen(".PT_", ".YT_", 1)
    };
    resolve_archived_market(root, &token.as_str().into())
        .or_else(|_| resolve_archived_market(root, &other.as_str().into()))
}

/// The interest one `YT` earns in `[start_ns, end_ns)`, before Pendle's fee:
/// each time `pyIndex` rose and by what fraction. Accrual ends at maturity, on
/// the index of the first later call, as `PostExpiryData.firstPYIndex` does
/// (see [`settle_at_maturity`]).
///
/// A `PENDLELOB` archive does not store `pyIndex`, so both venues read it from
/// the market's `PENDLE` archive, whichever of its two tokens was recorded.
pub fn yt_interest(
    root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<Vec<(Timestamp, f64)>> {
    let (_, maturity) =
        token_and_maturity(instrument).with_context(|| format!("{instrument} has no maturity"))?;
    let read = || {
        let market = pool_archive(root, instrument)?;
        let (start, end) = (i64::try_from(start_ns)?, i64::try_from(end_ns)?);
        let maturity = i64::try_from(maturity)?;
        let read_until = if maturity < end {
            maturity + MAX_INDEX_GAP_NS
        } else {
            end
        };
        let readings = read_index(root, &market, start, read_until)?;
        interest_between(readings, start, end, maturity)
    };
    read().with_context(|| {
        format!(
            "no complete pyIndex history for {instrument} in [{start_ns},{end_ns}) under {}. \
             Record or backfill {} with pendle_recorder",
            root.display(),
            pool_instrument(instrument)
        )
    })
}

/// The rises of `readings` (oldest first) that a position earns in
/// `[start_ns, end_ns)`.
fn interest_between(
    mut readings: Vec<Reading>,
    start_ns: i64,
    end_ns: i64,
    maturity: i64,
) -> Result<Vec<(Timestamp, f64)>> {
    // Before settling, which moves the last reading.
    ensure_covered(
        &readings,
        start_ns,
        end_ns.min(maturity.saturating_add(MAX_INDEX_GAP_NS)),
    )?;
    if maturity < end_ns {
        ensure_settlement_known(&readings, maturity)?;
        readings = settle_at_maturity(readings, maturity);
    }
    index_rises(readings, start_ns)
}

/// Every archived `pyIndex` from the last snapshot at or before `start_ns` up
/// to `end_ns`, on the clock replay runs on, oldest first.
fn read_index(
    root: &Path,
    market: &PendleMarket,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<Reading>> {
    let from = start_ns - MAX_INDEX_GAP_NS;
    let mut readings = Vec::new();
    for path in discover_avro_files(&snapshot_root(root, market), from, end_ns)? {
        for StoredSnapshot {
            snapshot_timestamp_ns,
            py_index,
            received_timestamp_ns,
            ..
        } in read_snapshots(&path)?
        {
            readings.push(Reading {
                at: received_timestamp_ns.unwrap_or(snapshot_timestamp_ns),
                block: snapshot_timestamp_ns - 1,
                index: py_index.parse()?,
                call: false,
            });
        }
    }
    for path in discover_avro_files(&incremental_root(root, market), from, end_ns)? {
        crate::avro_decode::read_rows(&path, |row: StoredEvent| {
            if let Some(index) = &row.py_index {
                readings.push(Reading {
                    at: row.received_timestamp_ns.unwrap_or(row.timestamp_ns),
                    block: row.timestamp_ns,
                    index: index.parse()?,
                    call: true,
                });
            }
            Ok(())
        })?;
    }
    open_at_start(&mut readings, start_ns);
    readings.retain(|reading| (from..end_ns).contains(&reading.at));
    readings.sort_unstable();
    Ok(readings)
}

/// Where no reading was received by `start_ns`, as when a recording begins
/// there, open on the newest snapshot stamped by then. It was received moments
/// later, but a segment must be enough to start from, and the index feeds
/// accounting, not Signals.
fn open_at_start(readings: &mut Vec<Reading>, start_ns: i64) {
    if readings.iter().any(|reading| reading.at <= start_ns) {
        return;
    }
    let opening = readings
        .iter()
        .filter(|reading| !reading.call && reading.block < start_ns)
        .max_by_key(|reading| reading.block)
        .copied();
    readings.extend(opening.map(|reading| Reading {
        at: start_ns,
        ..reading
    }));
}

/// End `readings` (oldest first) at `maturity`: keep those of earlier blocks,
/// then the index of the first later call, on which the contract settles.
/// It may not have moved, and later rises are then not earned.
///
/// A snapshot shows an index that no call has settled yet. Without any call,
/// the first higher one is the best estimate. Older archives lack the calls
/// that left the index unchanged, so there a later rise can count.
fn settle_at_maturity(readings: Vec<Reading>, maturity: i64) -> Vec<Reading> {
    let (mut settled, after): (Vec<_>, Vec<_>) = readings
        .into_iter()
        .partition(|reading| reading.block < maturity);
    let index = settled.iter().map(|reading| reading.index).max();
    // In chain order: an event can be received after a snapshot that already
    // holds later rises.
    let first = after
        .into_iter()
        .filter(|reading| reading.call || Some(reading.index) > index)
        .min_by_key(|reading| (!reading.call, reading.block, reading.index));
    settled.extend(first);
    for reading in &mut settled {
        reading.at = reading.at.min(maturity);
    }
    settled
}

/// The rises of `readings` (oldest first) after `start_ns`.
fn index_rises(readings: Vec<Reading>, start_ns: i64) -> Result<Vec<(Timestamp, f64)>> {
    let mut rises = Vec::new();
    let mut highest = 0_u128;
    for Reading { at, index, .. } in readings {
        ensure!(index > 0, "pyIndex is zero at {at}");
        // Snapshots and events run on slightly different clocks, so an older
        // index can follow a newer one. The index itself never falls.
        if at > start_ns && index > highest {
            let fraction = (index - highest) as f64 / highest as f64;
            rises.push((u64::try_from(at)?, fraction));
        }
        highest = highest.max(index);
    }
    Ok(rises)
}

/// Check that `readings` (oldest first) cover `[start_ns, end_ns)` without a
/// gap.
fn ensure_covered(readings: &[Reading], start_ns: i64, end_ns: i64) -> Result<()> {
    let first = readings.partition_point(|reading| reading.at <= start_ns);
    let mut covered = first
        .checked_sub(1)
        .map(|last| readings[last].at)
        .context("no reading in the hour before the start")?;
    for reading in &readings[first..] {
        ensure_no_gap(covered, reading.at)?;
        covered = reading.at;
    }
    ensure_no_gap(covered, end_ns)
}

/// Check that `readings` (oldest first) hold the call that settled the last
/// interest, or cover the hour after `maturity` it was looked for in. An
/// archive fetched for a run that ends sooner can stop before that call.
fn ensure_settlement_known(readings: &[Reading], maturity: i64) -> Result<()> {
    let settled = readings
        .iter()
        .any(|reading| reading.call && reading.block >= maturity);
    let until = maturity.saturating_add(MAX_INDEX_GAP_NS);
    ensure!(
        settled
            || readings
                .last()
                .is_some_and(|last| last.at >= until - SETTLEMENT_END_SLACK_NS),
        "no index call after maturity {maturity}, and the readings stop before {until}. \
         The last interest is unknown: fetch the archive up to there, or end the run at maturity"
    );
    Ok(())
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

    /// Snapshots of `readings`: when, and which index.
    fn snapshots(readings: &[(i64, u128)]) -> Vec<Reading> {
        let snapshot = |&(at, index)| Reading {
            at,
            block: at - 1,
            index,
            call: false,
        };
        readings.iter().map(snapshot).collect()
    }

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
        let readings = snapshots(&[
            (-60, ONE * 11 / 10),
            (0, ONE * 12 / 10), // before the position: not earned
            (10, ONE * 12 / 10),
            (20, ONE * 1203 / 1000),
            (21, ONE * 12 / 10), // a late, older reading is not a fall
            (30, ONE * 1206 / 1000),
        ]);
        let rises = index_rises(readings, 0).unwrap();
        assert_eq!(rises.iter().map(|r| r.0).collect::<Vec<_>>(), [20, 30]);
        let total: f64 = rises.iter().map(|r| 1.0 + r.1).product();
        assert!((total - 1.005).abs() < 1e-12, "{total}");
    }

    #[test]
    fn a_recording_that_begins_at_the_start_opens_on_its_first_snapshot() {
        let second = 1_000_000_000;
        let snapshot = |stamp, at, index| Reading {
            at,
            block: stamp - 1,
            index,
            call: false,
        };
        let first = snapshot(0, 2 * second, 11);
        let event = |at, block, index| Reading {
            at,
            block,
            index,
            call: true,
        };
        // The first event is received after the start, but the snapshot
        // already holds it: the position does not earn it.
        let held = event(second, -second, 11);
        let later = event(12 * second, 10 * second, 12);
        let mut readings = vec![first, held, later];
        open_at_start(&mut readings, 0);
        readings.sort_unstable();
        assert_eq!(readings[0], Reading { at: 0, ..first });
        assert!(ensure_covered(&readings, 0, HOUR).is_ok());
        let rises = index_rises(readings, 0).unwrap();
        assert_eq!(rises, [(12 * second as u64, 1.0 / 11.0)]);
        // What had been received by the start wins over the later snapshot.
        let mut readings = vec![snapshot(-60 * second, -58 * second, 10), first];
        open_at_start(&mut readings, 0);
        assert_eq!(readings.len(), 2);
        // A recording that begins after the start still has no opening index.
        let mut readings = vec![snapshot(60 * second, 62 * second, 10)];
        open_at_start(&mut readings, 0);
        assert!(ensure_covered(&readings, 0, HOUR).is_err());
    }

    #[test]
    fn accrual_ends_on_the_first_call_after_maturity() {
        let event = |at, block, index| Reading {
            at,
            block,
            index,
            call: true,
        };
        let settle = |readings: &[Reading]| {
            let settled = settle_at_maturity(readings.to_vec(), 100);
            settled.iter().map(|r| (r.at, r.index)).collect::<Vec<_>>()
        };
        // The snapshot at maturity holds the block before it, and the next one
        // repeats it: neither is the index the contract settles on.
        let mut readings = snapshots(&[(50, 10), (100, 11), (160, 11)]);
        assert_eq!(settle(&readings), [(50, 10), (100, 11)]);
        readings.extend([event(171, 170, 12), event(181, 180, 13)]);
        assert_eq!(settle(&readings), [(50, 10), (100, 11), (100, 12)]);
        // A block before maturity can be received after it; one at maturity
        // has expired.
        let readings = [event(90, 89, 10), event(101, 99, 11), event(102, 100, 12)];
        assert_eq!(settle(&readings), [(90, 10), (100, 11), (100, 12)]);
        // The snapshot at 160 holds both rises, whose events come later.
        let mut readings = snapshots(&[(100, 11), (160, 13)]);
        readings.extend([event(161, 110, 12), event(162, 150, 13)]);
        assert_eq!(settle(&readings), [(100, 11), (100, 12)]);
        // The first call did not move the index: a later rise is not earned.
        let mut readings = snapshots(&[(100, 11), (160, 11)]);
        readings.extend([event(151, 150, 11), event(171, 170, 12)]);
        assert_eq!(settle(&readings), [(100, 11), (100, 11)]);
        // An index that rises on its own keeps rising until the first call.
        let mut readings = snapshots(&[(100, 11), (160, 12), (220, 14)]);
        readings.push(event(201, 200, 13));
        assert_eq!(settle(&readings), [(100, 11), (100, 13)]);
        // An archive that stops before maturity keeps what it has.
        assert_eq!(settle(&snapshots(&[(90, 10)])), [(90, 10)]);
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
            (maturity, ONE * 12 / 10),
            // The first higher index after maturity is the last YT earns.
            (maturity + 180 * second, ONE * 1206 / 1000),
            (maturity + 360 * second, ONE * 13 / 10),
            (maturity + 3540 * second, ONE * 13 / 10),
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
        let at = |times: &[i64]| snapshots(&times.iter().map(|&t| (t, ONE)).collect::<Vec<_>>());
        assert!(ensure_covered(&at(&[0, HOUR, 2 * HOUR]), 0, 3 * HOUR).is_ok());
        for (name, times, end) in [
            ("empty", &[][..], HOUR),
            ("starts late", &[1], HOUR),
            ("hole", &[0, HOUR + 1], 2 * HOUR),
            ("stops early", &[0], HOUR + 1),
        ] {
            assert!(ensure_covered(&at(times), 0, end).is_err(), "{name}");
        }
        // Both sides of maturity are within the hour, the hole is not.
        let minute = HOUR / 60;
        let readings = at(&[0, 10 * minute, 115 * minute]);
        assert!(interest_between(readings, 0, 2 * HOUR, HOUR).is_err());
        let readings = at(&[0, 10 * minute, 65 * minute, 119 * minute]);
        assert!(interest_between(readings, 0, 2 * HOUR, HOUR).is_ok());
    }

    /// A run that ends just after maturity can be given an archive that stops
    /// before the call that settles the last interest.
    #[test]
    fn an_archive_that_stops_before_the_settling_call_is_an_error() {
        let minute = HOUR / 60;
        let end = HOUR + minute;
        let until = |last: i64| {
            let times = (0..=last).map(|i| (i * minute, ONE));
            snapshots(&times.collect::<Vec<_>>())
        };
        for last in [59, 61, 75, 114] {
            for end in [end, 24 * HOUR] {
                let result = interest_between(until(last), 0, end, HOUR);
                assert!(result.is_err(), "stops at minute {last}");
            }
        }
        // The whole hour without a call: nothing more was earned.
        assert!(
            interest_between(until(119), 0, end, HOUR)
                .unwrap()
                .is_empty()
        );
        // With the call, the rest of the hour does not matter.
        let mut readings = until(75);
        readings.push(Reading {
            at: 75 * minute + 1,
            block: 75 * minute,
            index: ONE * 1005 / 1000,
            call: true,
        });
        let rises = interest_between(readings, 0, end, HOUR).unwrap();
        assert_eq!(rises.len(), 1);
        assert_eq!(rises[0].0, HOUR as u64);
        // A run that ends by maturity does not settle.
        assert!(interest_between(until(59), 0, HOUR, HOUR).is_ok());
    }
}
