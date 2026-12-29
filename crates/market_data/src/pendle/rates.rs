//! A Pendle market's implied APY over time, from its archived `PENDLE` pool.
//!
//! The pool's `lastLnImpliedRate` is the rate Pendle's website shows and
//! centers its maker rewards on. It moves only when someone trades with the
//! pool, never with time alone.

use super::store::{StoredEvent, StoredSnapshot};
use super::venue::{incremental_root, read_snapshots, snapshot_root};
use super::yields::{pool_archive, pool_instrument};
use crate::avro_files::discover_avro_files;
use anyhow::{Context, Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use std::path::Path;

/// The longest stretch without a reading that still counts as covered. The
/// recorder and its backfills store one every minute.
const MAX_GAP_NS: i64 = 3_600_000_000_000;

/// The implied APY of the market of `instrument`, a `PENDLE` or `PENDLELOB`
/// one, each time it was read: from the last reading at or before `start_ns` up
/// to `end_ns`, oldest first. Fails if they leave more than an hour uncovered.
pub fn implied_apys(
    root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<Vec<(Timestamp, f64)>> {
    let read = || {
        let market = pool_archive(root, instrument)?;
        let (start, end) = (i64::try_from(start_ns)?, i64::try_from(end_ns)?);
        let from = start - MAX_GAP_NS;
        let mut rates = Vec::new();
        let mut stamped = None;
        for path in discover_avro_files(&snapshot_root(root, &market), from, end)? {
            for StoredSnapshot {
                snapshot_timestamp_ns,
                last_ln_implied_rate,
                received_timestamp_ns,
                ..
            } in read_snapshots(&path)?
            {
                let at = received_timestamp_ns.unwrap_or(snapshot_timestamp_ns);
                let rate = last_ln_implied_rate.parse()?;
                rates.push((at, rate));
                if snapshot_timestamp_ns <= start {
                    stamped = stamped.max(Some((snapshot_timestamp_ns, rate)));
                }
            }
        }
        for path in discover_avro_files(&incremental_root(root, &market), from, end)? {
            crate::avro_decode::read_rows(&path, |row: StoredEvent| {
                if let Some(rate) = &row.last_ln_implied_rate {
                    let at = row.received_timestamp_ns.unwrap_or(row.timestamp_ns);
                    rates.push((at, rate.parse()?));
                }
                Ok(())
            })?;
        }
        // Stable, so the events of one block keep their order.
        rates.sort_by_key(|&(at, _)| at);
        open_at_start(&mut rates, stamped, start);
        between(&rates, start, end)
    };
    read().with_context(|| {
        format!(
            "no complete implied APY history for {instrument} in [{start_ns},{end_ns}) under {}. \
             Record or backfill {} with pendle_recorder",
            root.display(),
            pool_instrument(instrument)
        )
    })
}

/// Where no reading was received by `start`, as when a recording begins there,
/// open `rates` (oldest first) on `stamped`: the newest snapshot stamped by
/// then. It was received moments later, but a segment must be enough to start
/// from, and this rate feeds accounting, not Signals.
fn open_at_start(rates: &mut Vec<(i64, u128)>, stamped: Option<(i64, u128)>, start: i64) {
    if let Some((_, rate)) = stamped
        && rates.first().is_none_or(|&(at, _)| at > start)
    {
        rates.insert(0, (start, rate));
    }
}

/// The APYs that hold in `[start, end)`, from `rates` (oldest first): when, and
/// `lastLnImpliedRate`.
fn between(rates: &[(i64, u128)], start: i64, end: i64) -> Result<Vec<(Timestamp, f64)>> {
    let first = rates
        .partition_point(|&(at, _)| at <= start)
        .checked_sub(1)
        .context("no reading in the hour before the start")?;
    let rates = &rates[first..rates.partition_point(|&(at, _)| at < end).max(first + 1)];
    let next = rates[1..].iter().map(|&(at, _)| at).chain([end]);
    for (&(at, _), next) in rates.iter().zip(next) {
        ensure!(
            next - at <= MAX_GAP_NS,
            "no reading between {at} and {next}"
        );
    }
    rates
        .iter()
        .map(|&(at, rate)| Ok((u64::try_from(at)?, (rate as f64 / 1e18).exp_m1())))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000_000_000;

    #[test]
    fn a_recording_that_begins_at_the_start_opens_on_its_first_snapshot() {
        let received = 1_500_000_000;
        let open = |mut rates: Vec<(i64, u128)>, stamped| {
            open_at_start(&mut rates, stamped, 0);
            rates
        };
        let rates = open(vec![(received, 5), (MINUTE, 6)], Some((0, 5)));
        assert_eq!(rates, [(0, 5), (received, 5), (MINUTE, 6)]);
        assert!(between(&rates, 0, 2 * MINUTE).is_ok());
        // What had been received by the start wins over the later snapshot.
        let earlier = vec![(-MINUTE, 4), (received, 5)];
        assert_eq!(open(earlier.clone(), Some((0, 5))), earlier);
        // A recording that begins after the start still has no opening rate.
        assert!(between(&open(vec![(received, 5)], None), 0, MINUTE).is_err());
    }

    #[test]
    fn the_rate_before_the_start_holds_until_the_next_one() {
        let rate = |apy: f64| (apy.ln_1p() * 1e18) as u128;
        let rates = [
            (0, rate(0.03)),
            (MINUTE, rate(0.05)),
            (5 * MINUTE, rate(0.06)),
            (9 * MINUTE, rate(0.07)),
        ];
        let read = |start, end| between(&rates, start, end);
        let apys = read(2 * MINUTE, 9 * MINUTE).unwrap();
        let expected = [(MINUTE, 0.05), (5 * MINUTE, 0.06)];
        assert_eq!(apys.len(), expected.len());
        for ((at, apy), expected) in apys.into_iter().zip(expected) {
            assert_eq!(at as i64, expected.0);
            assert!((apy - expected.1).abs() < 1e-12, "{apy}");
        }
        assert!(read(-1, MINUTE).is_err(), "nothing before the start");
        assert!(read(2 * MINUTE, 69 * MINUTE).is_ok());
        assert!(read(2 * MINUTE, 70 * MINUTE).is_err(), "over an hour");
    }
}
