//! Inspect the files Tardis replay will open, including its initial snapshot.
//! Seed files must be readable but cannot extend the requested coverage.

use super::segments::Segments;
use super::tardis::{find_tardis_market_dir, newest_snapshot_ns};
use crate::avro_decode::validate_record_header;
use crate::avro_files::{discover_avro_files, parse_avro_file_name};
use anyhow::{Context, Result, bail};
use monte_core::InstrumentId;
use std::path::Path;

/// Half-open intervals available from finalized segments for each window.
/// A missing market is distinct from an empty window for manifest diagnostics.
pub fn tardis_prefetch_coverage(
    root: &Path,
    instrument: &InstrumentId,
    windows: &[(i64, i64)],
) -> Result<Option<Vec<Vec<(i64, i64)>>>> {
    let Some(directory) = find_tardis_market_dir(root, instrument)? else {
        return Ok(None);
    };
    let mut coverage = Vec::with_capacity(windows.len());
    for &(start, end) in windows {
        let intervals = inspect_files(&directory, start, end)?;
        if !intervals.is_empty() {
            // The snapshot can move discovery across midnight. Only inspect
            // earlier candidates until replay has found its seed.
            let mut segments = Segments::transient();
            if let Some(seed) = newest_snapshot_ns(&directory, &mut segments, start)?
                && seed < start
            {
                inspect_files(&directory, seed, end)?;
            }
        }
        coverage.push(intervals);
    }
    Ok(Some(coverage))
}

fn inspect_files(directory: &Path, start: i64, end: i64) -> Result<Vec<(i64, i64)>> {
    let paths = discover_avro_files(directory, start, end)?;
    let mut intervals = Vec::new();
    let mut previous: Option<(&Path, i64)> = None;
    for path in &paths {
        let file = parse_avro_file_name(path).context("missing Avro window")?;
        if file.stop_ns.is_none() && file.start_ns < end {
            bail!(
                "unfinalized Tardis segment: {}. Resolve the unfinished write before replay.",
                path.display()
            );
        }
        validate_record_header(path)
            .with_context(|| format!("unreadable Tardis segment {}", path.display()))?;
        let left = start.max(file.start_ns);
        let right = end.min(file.stop_ns.unwrap_or(end));
        if left >= right {
            continue;
        }
        // Replay reads files in start order and emits both copies of any
        // repeated trades. Never hide an overlap by merging the intervals.
        if let Some((prior, stop)) = previous
            && left < stop
        {
            bail!(
                "overlapping Tardis segments: {} and {}. Resolve the overlap before replay.",
                prior.display(),
                path.display()
            );
        }
        intervals.push((left, right));
        previous = Some((path, right));
    }
    Ok(intervals)
}
