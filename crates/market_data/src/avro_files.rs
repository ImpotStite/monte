use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Reader, Writer, types::Value as AvroValue};
use chrono::Datelike;
use serde_json::json;
use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

pub const DAY_NS: i64 = 24 * 60 * 60 * 1_000_000_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AvroFileWindow {
    pub path: PathBuf,
    pub start_ns: i64,
    pub stop_ns: Option<i64>,
}

pub fn floor_to_utc_day_start(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(DAY_NS) * DAY_NS
}

pub fn next_utc_day_start(timestamp_ns: i64) -> i64 {
    floor_to_utc_day_start(timestamp_ns).saturating_add(DAY_NS)
}

pub fn live_segment_end_for(segment_start_ns: i64, segment_duration_ns: Option<i64>) -> i64 {
    let Some(segment_duration_ns) = segment_duration_ns.filter(|duration_ns| *duration_ns > 0)
    else {
        return next_utc_day_start(segment_start_ns);
    };
    segment_start_ns
        .div_euclid(segment_duration_ns)
        .saturating_add(1)
        .saturating_mul(segment_duration_ns)
}

pub fn live_segment_start_for(
    timestamp_ns: i64,
    recording_start_ns: i64,
    segment_duration_ns: Option<i64>,
) -> i64 {
    let Some(segment_duration_ns) = segment_duration_ns.filter(|duration_ns| *duration_ns > 0)
    else {
        let first_segment_end_ns = next_utc_day_start(recording_start_ns);
        if timestamp_ns < first_segment_end_ns {
            return recording_start_ns;
        }
        return floor_to_utc_day_start(timestamp_ns);
    };
    let first_segment_end_ns = live_segment_end_for(recording_start_ns, Some(segment_duration_ns));
    if timestamp_ns < first_segment_end_ns {
        return recording_start_ns;
    }
    timestamp_ns.div_euclid(segment_duration_ns) * segment_duration_ns
}

/// Name a finalized file for the interval it actually covers, `start_ns` to
/// `stop_ns`. Callers that know their window pass its cutoff; the repair tool,
/// which only has the file, derives one from the rows (see
/// [`finalize_avro_file`]). A caller deriving a stop has to read the same
/// clock the file was segmented on, which for off-chain venues is receive
/// time, not the exchange's event time.
pub fn finalize_avro_file_at(path: &Path, start_ns: i64, stop_ns: i64) -> Result<Option<PathBuf>> {
    finalize_avro_file_at_with_spool(path, start_ns, stop_ns, segment_spool_from_env().as_deref())
}

fn finalize_avro_file_at_with_spool(
    path: &Path,
    start_ns: i64,
    stop_ns: i64,
    spool: Option<&Path>,
) -> Result<Option<PathBuf>> {
    finalize_to(path, start_ns, stop_ns, spool)
}

pub fn finalize_avro_file(
    path: &Path,
    start_ns: i64,
    timestamp_fields: &[&str],
) -> Result<Option<PathBuf>> {
    let Some(stop_ns) = last_avro_timestamp_ns(path, timestamp_fields)? else {
        return Ok(None);
    };
    finalize_to(path, start_ns, stop_ns, segment_spool_from_env().as_deref())
}

/// The fields a row's own clock may be in, searched in order so the first a
/// record carries wins. Off-chain records carry both a receive time and an
/// exchange time, and receive time is the clock that segments their files and
/// that replay filters by; reading the exchange time instead would misname
/// them. On-chain records only have `timestampNs`, the block time.
pub const ROW_TIMESTAMP_FIELDS: &[&str] = &[
    // External envelopes may carry an embedded packet clock.
    "packetTimestampNs",
    "receivedTimestampNs",
    "tsRecvNs",
    "timestampNs",
    "snapshotTimestampNs",
    // Pyth: the tick time, which segments its files; its local receive time
    // is null on backfilled rows.
    "tsUpdateNs",
];

/// Finalize a file a run left named only for its start (`<start>.avro`)
/// because it ended without closing it: a crash, a kill, or a host restart.
/// The file is named for its last readable row, which is where its data
/// stops, so the gap before the next run's file stays visible in the names.
///
/// A kill can leave the last block half written. The rows before it are kept
/// and the file is rewritten without the torn tail, in `codec`. A file with no
/// readable row holds nothing and is removed. Returns the finalized path, or
/// `None` when the file was removed.
pub fn recover_unfinalized_avro_file(
    path: &Path,
    start_ns: i64,
    codec: Codec,
) -> Result<Option<PathBuf>> {
    recover_unfinalized_avro_file_with_spool(
        path,
        start_ns,
        codec,
        segment_spool_from_env().as_deref(),
    )
}

fn recover_unfinalized_avro_file_with_spool(
    path: &Path,
    start_ns: i64,
    codec: Codec,
    spool: Option<&Path>,
) -> Result<Option<PathBuf>> {
    let readable = readable_rows(path)?;
    let Some(stop_ns) = readable.last_timestamp_ns else {
        fs::remove_file(path).with_context(|| format!("failed to remove {}", path.display()))?;
        return Ok(None);
    };
    if readable.torn {
        rewrite_readable_rows(path, path, readable.rows, codec)?;
    }
    finalize_to(path, start_ns, stop_ns, spool)
}

/// Save the readable rows of a damaged segment set aside at `source` as a new
/// segment beside it, named `start_ns` to its last readable row. `source` is
/// kept. Returns the new segment and its end, or `None` if no row is readable.
///
/// Repeating this after an interruption gives the same segment. A different
/// file already under that name is an error, never overwritten.
pub(crate) fn salvage_readable_rows(
    source: &Path,
    start_ns: i64,
    codec: Codec,
) -> Result<Option<(PathBuf, i64)>> {
    let readable = readable_rows(source)?;
    let Some(stop_ns) = readable.last_timestamp_ns else {
        return Ok(None);
    };
    let salvaged = finalized_avro_file_path(source, start_ns, stop_ns)?;
    if salvaged.exists() {
        let existing = readable_rows(&salvaged)?;
        if existing.torn || existing.rows != readable.rows {
            bail!(
                "refusing to replace {} with rows salvaged from {}",
                salvaged.display(),
                source.display()
            );
        }
    } else {
        rewrite_readable_rows(source, &salvaged, readable.rows, codec)?;
    }
    Ok(Some((salvaged, stop_ns)))
}

struct ReadableRows {
    rows: usize,
    last_timestamp_ns: Option<i64>,
    /// Reading stopped at a row it could not decode rather than at the end.
    torn: bool,
}

fn readable_rows(path: &Path) -> Result<ReadableRows> {
    // Read whole before decoding, so a disk error is returned rather than
    // taken for the end of the readable rows.
    let bytes = fs::read(path).with_context(|| format!("failed to read {}", path.display()))?;
    let Ok(reader) = Reader::new(bytes.as_slice()) else {
        // Not even the header made it to disk.
        return Ok(ReadableRows {
            rows: 0,
            last_timestamp_ns: None,
            torn: true,
        });
    };
    let mut readable = ReadableRows {
        rows: 0,
        last_timestamp_ns: None,
        torn: false,
    };
    for value in reader {
        let Ok(value) = value else {
            readable.torn = true;
            break;
        };
        let timestamp_ns = timestamp_field(record_fields(&value)?, ROW_TIMESTAMP_FIELDS)
            .with_context(|| format!("unreadable row timestamp in {}", path.display()))?;
        readable.rows += 1;
        readable.last_timestamp_ns = readable.last_timestamp_ns.max(Some(timestamp_ns));
    }
    Ok(readable)
}

/// Write the first `rows` rows of `path` to `target`, which may be `path`
/// itself, with the same schema and metadata.
fn rewrite_readable_rows(path: &Path, target: &Path, rows: usize, codec: Codec) -> Result<()> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    let schema = reader.writer_schema().clone();
    let metadata = reader.user_metadata().clone();
    // A recovery interrupted before its rename leaves this behind; start over.
    let rewritten = target.with_extension("avro.recovering");
    let output = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&rewritten)
        .with_context(|| format!("failed to create {}", rewritten.display()))?;
    let mut writer = Writer::builder()
        .schema(&schema)
        .writer(BufWriter::new(output))
        .codec(codec)
        .block_size(AVRO_BLOCK_SIZE)
        .build();
    for (key, value) in metadata {
        writer.add_user_metadata(key, value)?;
    }
    for value in reader.take(rows) {
        writer.append(value.with_context(|| format!("failed to decode {}", path.display()))?)?;
    }
    writer
        .into_inner()?
        .into_inner()
        .map_err(|error| error.into_error())?
        .sync_all()?;
    fs::rename(&rewritten, target).with_context(|| {
        format!(
            "failed to replace {} with {}",
            target.display(),
            rewritten.display()
        )
    })
}

fn finalize_to(
    path: &Path,
    start_ns: i64,
    stop_ns: i64,
    spool: Option<&Path>,
) -> Result<Option<PathBuf>> {
    let finalized_path = finalized_avro_file_path(path, start_ns, stop_ns)?;
    if finalized_path == path {
        return Ok(Some(finalized_path));
    }
    if finalized_path.exists() {
        bail!(
            "refusing to rename {} to existing {}",
            path.display(),
            finalized_path.display()
        );
    }
    fs::rename(path, &finalized_path).with_context(|| {
        format!(
            "failed to rename {} -> {}",
            path.display(),
            finalized_path.display()
        )
    })?;
    // Recovery finds the segments left to finish by name, so a file named
    // for its stop must have been announced. If the spool refuses the event,
    // the file goes back to its open name, for recovery to finish once the
    // spool works.
    if let Some(spool_root) = spool
        && let Err(error) =
            write_segment_spool_event(spool_root, &finalized_path, start_ns, stop_ns)
    {
        if let Err(undo) = fs::rename(&finalized_path, path) {
            return Err(error.context(format!(
                "and {} could not be renamed back to {} ({undo}): register it by hand",
                finalized_path.display(),
                path.display()
            )));
        }
        return Err(error);
    }
    Ok(Some(finalized_path))
}

/// How much a writer buffers before it compresses and flushes a block.
///
/// Avro compresses each block on its own, so a small one gives the codec
/// little to work with. Recording Binance beside the production recorder for
/// five minutes, the same eleven markets over the same window, 256 KB blocks
/// wrote 26% fewer bytes than apache-avro's 16 KB default. A megabyte adds
/// only about 2% at zstd's default level, but the higher levels set by
/// `AVRO_ZSTD_LEVEL` use it: rewriting six large exchange segments from
/// 2026-10-28 at level 19 left 0.670 of their 16 KB-block bytes with 1 MB
/// blocks, against 0.699 with 256 KB, in two thirds of the CPU time.
/// Block length is part of the container framing, so a reader takes whatever
/// size it finds and files written either way stay readable.
///
/// The cost is buffering: a writer allocates this much up front and a hard
/// kill loses whatever has not flushed. Recorders finalize their segments on
/// SIGINT and SIGTERM, so only a kill -9 or a power loss reaches it.
pub const AVRO_BLOCK_SIZE: usize = 1_000_000;

/// `MARKET_DATA_SEGMENT_SPOOL` value meaning "no spool, on purpose".
pub const NO_SEGMENT_SPOOL: &str = "none";

/// Segment spool directory from `MARKET_DATA_SEGMENT_SPOOL`, or `None` for
/// [`NO_SEGMENT_SPOOL`].
///
/// Unset is an error rather than a quiet `None`. A writer without a spool
/// keeps recording while every file it finalizes goes unannounced: never
/// registered in `market_data_segments`, never uploaded, never on the
/// dashboard. From the outside that is indistinguishable from working, so it
/// has to be said out loud either way. A backfill that registers its files
/// afterwards sets `none`.
pub fn require_segment_spool() -> Result<Option<PathBuf>> {
    parse_segment_spool(env::var("MARKET_DATA_SEGMENT_SPOOL").ok().as_deref())
}

fn parse_segment_spool(raw: Option<&str>) -> Result<Option<PathBuf>> {
    let Some(spool_root) = raw else {
        bail!(
            "MARKET_DATA_SEGMENT_SPOOL is required: without it finalized files are never \
             registered for upload. Set it to the spool directory, or to `{NO_SEGMENT_SPOOL}` \
             to record without one on purpose."
        );
    };
    let spool_root = spool_root.trim();
    ensure!(
        !spool_root.is_empty(),
        "MARKET_DATA_SEGMENT_SPOOL is blank: set it to the spool directory, or to \
         `{NO_SEGMENT_SPOOL}` to record without one on purpose."
    );
    Ok((!spool_root.eq_ignore_ascii_case(NO_SEGMENT_SPOOL)).then(|| PathBuf::from(spool_root)))
}

/// The spool for a writer already past [`require_segment_spool`] at startup.
pub fn segment_spool_from_env() -> Option<PathBuf> {
    require_segment_spool().ok().flatten()
}

/// Announce a finalized segment to spool ingestion, which registers it in
/// `market_data_segments` for upload. Writers that publish files without
/// [`finalize_avro_file`] must call this for every published file, or the file
/// is never cataloged or uploaded.
pub fn write_segment_spool_event(
    spool_root: &Path,
    path: &Path,
    start_ns: i64,
    stop_ns: i64,
) -> Result<()> {
    fs::create_dir_all(spool_root)
        .with_context(|| format!("failed to create segment spool {}", spool_root.display()))?;
    let basename = format!("segment-{start_ns}-{stop_ns}-{}.json", spool_event_id()?);
    let tmp_path = spool_root.join(format!(".{basename}.tmp"));
    let event_path = spool_root.join(basename);
    let payload = json!({
        "schema_version": 1,
        "local_path": path.to_string_lossy(),
        "segment_start_ns": start_ns,
        "segment_end_ns": stop_ns,
        "created_at": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    {
        // Never truncate another writer's file: a repeated name fails here
        // rather than losing an event.
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .with_context(|| {
                format!(
                    "failed to create segment spool event {}",
                    tmp_path.display()
                )
            })?;
        serde_json::to_writer(&mut file, &payload).with_context(|| {
            format!("failed to write segment spool event {}", tmp_path.display())
        })?;
        file.write_all(b"\n").with_context(|| {
            format!(
                "failed to finish segment spool event {}",
                tmp_path.display()
            )
        })?;
        file.sync_all().with_context(|| {
            format!("failed to sync segment spool event {}", tmp_path.display())
        })?;
    }
    fs::rename(&tmp_path, &event_path).with_context(|| {
        format!(
            "failed to rename segment spool event {} -> {}",
            tmp_path.display(),
            event_path.display()
        )
    })?;
    Ok(())
}

/// What makes a spool event's name unique: the process, the time, and a
/// count of the events this process has named.
///
/// The time alone is not enough. A recorder finalizes each market's segment
/// on that market's writer thread, and at a window boundary they all finalize
/// at once with the same window start and stop. Two threads can read the same
/// nanosecond; the second then truncates the first's temporary file, and the
/// first's rename finds nothing and stops the recorder.
pub(crate) fn spool_event_id() -> Result<String> {
    static EVENTS_NAMED: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before the Unix epoch")?;
    Ok(format!(
        "{}-{}-{}",
        process::id(),
        now.as_nanos(),
        EVENTS_NAMED.fetch_add(1, Ordering::Relaxed)
    ))
}

pub fn find_avro_file_by_start(active_path: &Path, start_ns: i64) -> Result<Option<PathBuf>> {
    if active_path.exists() {
        return Ok(Some(active_path.to_path_buf()));
    }
    let Some(parent) = active_path.parent() else {
        return Ok(None);
    };
    if !parent.exists() {
        return Ok(None);
    }

    let mut matches = Vec::new();
    for entry in fs::read_dir(parent)
        .with_context(|| format!("failed to read directory {}", parent.display()))?
    {
        let entry =
            entry.with_context(|| format!("failed to read entry in {}", parent.display()))?;
        let path = entry.path();
        let Some(window) = parse_avro_file_name(&path) else {
            continue;
        };
        if window.start_ns == start_ns {
            matches.push(path);
        }
    }
    matches.sort();
    match matches.len() {
        0 => Ok(None),
        1 => Ok(matches.pop()),
        _ => bail!(
            "found multiple Avro files for start {start_ns} in {}",
            parent.display()
        ),
    }
}

/// How far outside the requested range to look for files.
///
/// A file is named for the interval it covers, but archives written before
/// that was true are named from their last row's timestamp, and off-chain
/// archives are named on a clock replay no longer searches by. Either way a
/// row inside the range can sit in a file whose name falls outside it, so
/// widen the search and let each reader's own row filter decide what is in
/// range. A second is far wider than the worst observed gap.
const FILE_SEARCH_SLACK_NS: i64 = 1_000_000_000;

pub fn discover_avro_files(
    partition_root: &Path,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<PathBuf>> {
    if start_ns >= end_ns {
        return Ok(Vec::new());
    }
    let search_start_ns = start_ns.saturating_sub(FILE_SEARCH_SLACK_NS);
    let search_end_ns = end_ns.saturating_add(FILE_SEARCH_SLACK_NS);

    let mut files = Vec::new();
    let first_day_start_ns = floor_to_utc_day_start(search_start_ns);
    let end_day_start_ns = floor_to_utc_day_start(search_end_ns);
    // Segments are filed under the UTC day of their start timestamp, so a
    // finalized segment starting before 00:00 UTC and ending after it (such as
    // a block-aligned on-chain window) lives in the previous day's directory.
    // Check that day too, requiring an end timestamp (`stop_ns`) so an
    // abandoned open file from the prior day cannot claim coverage of a later
    // day.
    let mut day_start_ns = first_day_start_ns
        .checked_sub(DAY_NS)
        .filter(|&prev| dated_partition_dir(partition_root, prev).is_ok())
        .unwrap_or(first_day_start_ns);
    while day_start_ns <= end_day_start_ns {
        let finalized_only = day_start_ns < first_day_start_ns;
        let day_dir = dated_partition_dir(partition_root, day_start_ns)?;
        if day_dir.exists() {
            for entry in fs::read_dir(&day_dir)
                .with_context(|| format!("failed to read directory {}", day_dir.display()))?
            {
                let entry = entry
                    .with_context(|| format!("failed to read entry in {}", day_dir.display()))?;
                let path = entry.path();
                let Some(window) = parse_avro_file_name(&path) else {
                    continue;
                };
                if finalized_only && window.stop_ns.is_none() {
                    continue;
                }
                if window_overlaps(
                    window.start_ns,
                    window.stop_ns,
                    search_start_ns,
                    search_end_ns,
                ) {
                    files.push(window);
                }
            }
        }
        let Some(next_day) = day_start_ns.checked_add(DAY_NS) else {
            break;
        };
        day_start_ns = next_day;
    }

    files.sort_by(|left, right| {
        (left.start_ns, left.stop_ns.unwrap_or(i64::MAX), &left.path).cmp(&(
            right.start_ns,
            right.stop_ns.unwrap_or(i64::MAX),
            &right.path,
        ))
    });
    Ok(files.into_iter().map(|window| window.path).collect())
}

pub fn ensure_avro_files_cover_start(
    files: &[PathBuf],
    start_ns: i64,
    dataset_name: &str,
) -> Result<()> {
    for path in files {
        let Some(window) = parse_avro_file_name(path) else {
            continue;
        };
        if window.start_ns <= start_ns
            && window
                .stop_ns
                .map(|stop_ns| stop_ns >= start_ns)
                .unwrap_or(true)
        {
            return Ok(());
        }
    }

    let first = files
        .iter()
        .filter_map(|path| parse_avro_file_name(path))
        .min_by(|left, right| {
            (left.start_ns, left.stop_ns.unwrap_or(i64::MAX), &left.path).cmp(&(
                right.start_ns,
                right.stop_ns.unwrap_or(i64::MAX),
                &right.path,
            ))
        });
    let first_text = first
        .map(|window| format!("; first discovered segment starts at {}", window.start_ns))
        .unwrap_or_default();
    bail!("missing {dataset_name} Avro segment covering replay start {start_ns}{first_text}")
}

pub fn ensure_avro_files_cover_end(
    files: &[PathBuf],
    end_ns: i64,
    dataset_name: &str,
) -> Result<()> {
    for path in files {
        let Some(window) = parse_avro_file_name(path) else {
            continue;
        };
        if window.start_ns <= end_ns
            && window
                .stop_ns
                .map(|stop_ns| stop_ns >= end_ns)
                .unwrap_or(true)
        {
            return Ok(());
        }
    }

    let latest = files
        .iter()
        .filter_map(|path| parse_avro_file_name(path))
        .filter_map(|window| window.stop_ns.map(|stop_ns| (stop_ns, window.path)))
        .max_by(|left, right| (left.0, &left.1).cmp(&(right.0, &right.1)));
    let latest_text = latest
        .map(|(stop_ns, _)| format!("; latest discovered segment ends at {stop_ns}"))
        .unwrap_or_else(|| "; no finalized Avro segments discovered".to_owned());
    bail!("data for {dataset_name} cuts off before replay end {end_ns}{latest_text}")
}

/// [`ensure_avro_files_cover_end`] for `files` discovered under
/// `partition_root`. A short replay window can overlap no segment at all, so
/// on failure this names the newest finalized segment anywhere before
/// `end_ns`. Only `files` decide whether the end is covered: an older segment
/// left open would otherwise count as reaching any end.
pub fn ensure_partition_covers_end(
    partition_root: &Path,
    files: &[PathBuf],
    end_ns: i64,
    dataset_name: &str,
) -> Result<()> {
    let Err(error) = ensure_avro_files_cover_end(files, end_ns, dataset_name) else {
        return Ok(());
    };
    let mut finalized = discover_avro_files_at_or_before(partition_root, end_ns)?;
    finalized
        .retain(|path| parse_avro_file_name(path).is_some_and(|window| window.stop_ns.is_some()));
    finalized.extend_from_slice(files);
    // A finalized segment reaching the end would have been among `files`.
    Err(
        ensure_avro_files_cover_end(&finalized, end_ns, dataset_name)
            .err()
            .unwrap_or(error),
    )
}

pub fn discover_avro_files_at_or_before(
    partition_root: &Path,
    target_ns: i64,
) -> Result<Vec<PathBuf>> {
    if !partition_root.exists() {
        return Ok(Vec::new());
    }

    let mut files = Vec::new();
    for year_entry in fs::read_dir(partition_root)
        .with_context(|| format!("failed to read directory {}", partition_root.display()))?
    {
        let year_entry = year_entry
            .with_context(|| format!("failed to read entry in {}", partition_root.display()))?;
        let year_path = year_entry.path();
        if !year_path.is_dir() {
            continue;
        }
        for month_entry in fs::read_dir(&year_path)
            .with_context(|| format!("failed to read directory {}", year_path.display()))?
        {
            let month_entry = month_entry
                .with_context(|| format!("failed to read entry in {}", year_path.display()))?;
            let month_path = month_entry.path();
            if !month_path.is_dir() {
                continue;
            }
            for day_entry in fs::read_dir(&month_path)
                .with_context(|| format!("failed to read directory {}", month_path.display()))?
            {
                let day_entry = day_entry
                    .with_context(|| format!("failed to read entry in {}", month_path.display()))?;
                let day_path = day_entry.path();
                if !day_path.is_dir() {
                    continue;
                }
                for file_entry in fs::read_dir(&day_path)
                    .with_context(|| format!("failed to read directory {}", day_path.display()))?
                {
                    let file_entry = file_entry.with_context(|| {
                        format!("failed to read entry in {}", day_path.display())
                    })?;
                    let path = file_entry.path();
                    let Some(window) = parse_avro_file_name(&path) else {
                        continue;
                    };
                    if window.start_ns <= target_ns {
                        files.push(window);
                    }
                }
            }
        }
    }

    files.sort_by(|left, right| {
        (
            right.start_ns,
            right.stop_ns.unwrap_or(i64::MAX),
            &right.path,
        )
            .cmp(&(left.start_ns, left.stop_ns.unwrap_or(i64::MAX), &left.path))
    });
    Ok(files.into_iter().map(|window| window.path).collect())
}

pub fn last_avro_timestamp_ns(path: &Path, timestamp_fields: &[&str]) -> Result<Option<i64>> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    let mut last_timestamp_ns = None;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        let fields = record_fields(&value)?;
        last_timestamp_ns = Some(timestamp_field(fields, timestamp_fields)?);
    }
    Ok(last_timestamp_ns)
}

/// Returns the timestamp of the first row of an Avro file, or `None` if it has no rows.
pub fn first_avro_timestamp_ns(path: &Path, timestamp_fields: &[&str]) -> Result<Option<i64>> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut reader =
        Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    let Some(value) = reader.next() else {
        return Ok(None);
    };
    let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
    Ok(Some(timestamp_field(
        record_fields(&value)?,
        timestamp_fields,
    )?))
}

fn timestamp_field(fields: &[(String, AvroValue)], timestamp_fields: &[&str]) -> Result<i64> {
    for name in timestamp_fields {
        let Some((_, value)) = fields.iter().find(|(field_name, _)| field_name == name) else {
            continue;
        };
        return match value {
            AvroValue::Long(value) => Ok(*value),
            other => bail!("field {name} expected long timestamp, got {other:?}"),
        };
    }
    bail!("record has none of timestamp fields {timestamp_fields:?}")
}

fn record_fields(value: &AvroValue) -> Result<&[(String, AvroValue)]> {
    match value {
        AvroValue::Record(fields) => Ok(fields),
        other => bail!("expected record, got {other:?}"),
    }
}

fn finalized_avro_file_path(path: &Path, start_ns: i64, stop_ns: i64) -> Result<PathBuf> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow!("Avro file path has no parent: {}", path.display()))?;
    Ok(parent.join(format!("{start_ns}_{stop_ns}.avro")))
}

pub fn parse_avro_file_name(path: &Path) -> Option<AvroFileWindow> {
    if path.extension().and_then(|extension| extension.to_str()) != Some("avro") {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    let (start, stop) = match stem.split_once('_') {
        Some((start, stop)) => (start, Some(stop)),
        None => (stem, None),
    };
    let start_ns = start.parse().ok()?;
    let stop_ns = stop.map(str::parse).transpose().ok()?;
    Some(AvroFileWindow {
        path: path.to_path_buf(),
        start_ns,
        stop_ns,
    })
}

fn window_overlaps(
    file_start_ns: i64,
    file_stop_ns: Option<i64>,
    start_ns: i64,
    end_ns: i64,
) -> bool {
    if file_start_ns > end_ns {
        return false;
    }
    file_stop_ns
        .map(|stop_ns| stop_ns >= start_ns)
        .unwrap_or(true)
}

pub fn dated_partition_dir(root: &Path, timestamp_ns: i64) -> Result<PathBuf> {
    let seconds = timestamp_ns.div_euclid(1_000_000_000);
    let dt = chrono::DateTime::from_timestamp(seconds, 0)
        .ok_or_else(|| anyhow!("timestamp out of range: {timestamp_ns}"))?;
    Ok(root
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day())))
}

#[cfg(test)]
mod tests {

    /// Unset and blank both mean "nobody said", which is the case that
    /// stranded archives on a recording host. Only the sentinel opts out.
    #[test]
    fn only_the_sentinel_opts_out_of_the_segment_spool() {
        for missing in [None, Some(""), Some("   ")] {
            assert!(
                parse_segment_spool(missing).is_err(),
                "{missing:?} must be refused"
            );
        }
        for sentinel in ["none", "NONE", " None "] {
            assert_eq!(
                parse_segment_spool(Some(sentinel)).unwrap(),
                None,
                "{sentinel:?}"
            );
        }
        assert_eq!(
            parse_segment_spool(Some(" /data/spool ")).unwrap(),
            Some(PathBuf::from("/data/spool"))
        );
    }

    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    const FIVE_MIN_NS: i64 = 5 * 60 * 1_000_000_000;

    #[test]
    fn live_segment_duration_ends_at_next_even_boundary() {
        let start_ns = 7 * 60 * 1_000_000_000 + 37 * 1_000_000_000;

        assert_eq!(
            live_segment_end_for(start_ns, Some(FIVE_MIN_NS)),
            10 * 60 * 1_000_000_000
        );
        assert_eq!(
            live_segment_end_for(10 * 60 * 1_000_000_000, Some(FIVE_MIN_NS)),
            15 * 60 * 1_000_000_000
        );
    }

    /// A recorder's writer threads finalize together at each window boundary,
    /// every segment with the same start and stop. Each announcement must
    /// land, even when two threads read the same nanosecond.
    #[test]
    fn writer_threads_finalizing_one_window_each_announce_their_segment() {
        let spool = unique_temp_dir("monte-spool-threads");
        let (threads, per_thread) = (9, 50);
        let barrier = std::sync::Barrier::new(threads);
        std::thread::scope(|scope| {
            for thread in 0..threads {
                let (spool, barrier) = (&spool, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    for event in 0..per_thread {
                        let segment = PathBuf::from(format!("/data/{thread}/{event}.avro"));
                        write_segment_spool_event(spool, &segment, 900, 1800).unwrap();
                    }
                });
            }
        });
        assert_eq!(fs::read_dir(&spool).unwrap().count(), threads * per_thread);
        fs::remove_dir_all(spool).unwrap();
    }

    #[test]
    fn discover_avro_files_at_or_before_returns_newest_first() {
        let root = unique_temp_dir("monte-avro-before");
        let day = root.join("2026").join("06").join("29");
        fs::create_dir_all(&day).unwrap();
        fs::write(day.join("100_199.avro"), b"").unwrap();
        fs::write(day.join("200.avro"), b"").unwrap();
        fs::write(day.join("300.avro"), b"").unwrap();
        fs::write(day.join("not-avro.txt"), b"").unwrap();

        let files = discover_avro_files_at_or_before(&root, 250).unwrap();
        let names = files
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(names, vec!["200.avro", "100_199.avro"]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn discover_avro_files_includes_segment_starting_at_replay_end() {
        let root = unique_temp_dir("monte-avro-end-boundary");
        let start_ns = 1_782_694_800_000_000_000;
        let end_ns = 1_782_695_700_000_000_000;
        let day = dated_partition_dir(&root, start_ns).unwrap();
        fs::create_dir_all(&day).unwrap();
        fs::write(
            day.join(format!("{start_ns}_1782695699516000000.avro")),
            b"",
        )
        .unwrap();
        fs::write(day.join(format!("{end_ns}_1782696599144000000.avro")), b"").unwrap();

        let files = discover_avro_files(&root, start_ns, end_ns).unwrap();
        let names = files
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(
            names,
            vec![
                "1782694800000000000_1782695699516000000.avro",
                "1782695700000000000_1782696599144000000.avro",
            ]
        );
        ensure_avro_files_cover_end(&files, end_ns, "feed").unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    /// A legacy file is named from its last row rather than from its window,
    /// so a row inside the replay range can sit in a file whose name ends
    /// just before it. The search has to reach past the range to find it.
    #[test]
    fn discover_avro_files_reaches_past_the_requested_range() {
        let root = unique_temp_dir("monte-avro-slack");
        let start_ns = 1_782_694_800_000_000_000;
        let end_ns = start_ns + 60 * 1_000_000_000;
        let day = dated_partition_dir(&root, start_ns).unwrap();
        fs::create_dir_all(&day).unwrap();
        // Ends 200ms before the range opens, but holds rows received inside it.
        let before_stop = start_ns - 200_000_000;
        fs::write(
            day.join(format!("{}_{before_stop}.avro", start_ns - 900_000_000_000)),
            b"",
        )
        .unwrap();
        // Starts 200ms after the range closes, for the same reason.
        let after_start = end_ns + 200_000_000;
        fs::write(
            day.join(format!("{after_start}_{}.avro", after_start + 1)),
            b"",
        )
        .unwrap();
        // Two seconds out on either side is beyond what mis-naming explains.
        fs::write(
            day.join(format!(
                "{}_{}.avro",
                start_ns - 10_000_000_000,
                start_ns - 2_000_000_000
            )),
            b"",
        )
        .unwrap();
        let far = end_ns + 2_000_000_000;
        fs::write(day.join(format!("{far}_{}.avro", far + 1)), b"").unwrap();

        let names = discover_avro_files(&root, start_ns, end_ns)
            .unwrap()
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(
            names,
            vec![
                format!("{}_{before_stop}.avro", start_ns - 900_000_000_000),
                format!("{after_start}_{}.avro", after_start + 1),
            ]
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ensure_avro_files_cover_start_requires_covering_segment() {
        let root = unique_temp_dir("monte-avro-cover");
        fs::create_dir_all(&root).unwrap();
        let first = root.join("100_199.avro");
        let second = root.join("200_299.avro");
        fs::write(&first, b"").unwrap();
        fs::write(&second, b"").unwrap();

        ensure_avro_files_cover_start(&[first.clone(), second], 150, "incremental").unwrap();
        let error = ensure_avro_files_cover_start(&[first], 99, "incremental").unwrap_err();

        assert!(
            error
                .to_string()
                .contains("missing incremental Avro segment covering replay start 99")
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ensure_avro_files_cover_end_requires_covering_segment() {
        let root = unique_temp_dir("monte-avro-cover-end");
        fs::create_dir_all(&root).unwrap();
        let first = root.join("100_199.avro");
        let second = root.join("200_299.avro");
        fs::write(&first, b"").unwrap();
        fs::write(&second, b"").unwrap();

        ensure_avro_files_cover_end(&[first.clone(), second.clone()], 250, "feed").unwrap();
        let error = ensure_avro_files_cover_end(&[first, second], 350, "feed").unwrap_err();

        assert!(
            error
                .to_string()
                .contains("data for feed cuts off before replay end 350")
        );
        assert!(
            error
                .to_string()
                .contains("latest discovered segment ends at 299")
        );
        fs::remove_dir_all(root).unwrap();
    }

    /// A replay window can overlap no segment, so the error looks back for the
    /// newest finalized one; an old segment left open must not count as
    /// reaching the end.
    #[test]
    fn partition_coverage_names_the_newest_segment_and_ignores_open_ones() {
        let root = unique_temp_dir("monte-avro-partition-end");
        let day = root.join("1970/01/01");
        fs::create_dir_all(&day).unwrap();
        for name in ["50.avro", "100_199.avro", "200_299.avro"] {
            fs::write(day.join(name), b"").unwrap();
        }

        // The last window, [340, 350), overlaps no segment.
        let error = ensure_partition_covers_end(&root, &[], 350, "feed").unwrap_err();
        assert!(
            error.to_string().contains(
                "data for feed cuts off before replay end 350; latest discovered segment ends at 299"
            ),
            "{error}"
        );
        // Files the window found still decide coverage.
        ensure_partition_covers_end(&root, &[day.join("200_299.avro")], 250, "feed").unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn discover_avro_files_finds_finalized_segment_crossing_utc_midnight() {
        let root = unique_temp_dir("monte-avro-utc-midnight");
        let sec = 1_000_000_000i64;
        // 2026-12-28 00:00:00 UTC
        let midnight = 1_798_416_000 * sec;
        let prev_day = dated_partition_dir(&root, midnight - sec).unwrap();
        let next_day = dated_partition_dir(&root, midnight).unwrap();
        fs::create_dir_all(&prev_day).unwrap();
        fs::create_dir_all(&next_day).unwrap();

        let earlier_name = format!("{}_{}.avro", midnight - 515 * sec, midnight - 215 * sec);
        let abandoned_open_name = format!("{}.avro", midnight - 3600 * sec);
        let crossing_name = format!("{}_{}.avro", midnight - 215 * sec, midnight + 85 * sec);
        let following_name = format!("{}_{}.avro", midnight + 85 * sec, midnight + 385 * sec);
        fs::write(prev_day.join(&earlier_name), b"").unwrap();
        fs::write(prev_day.join(&abandoned_open_name), b"").unwrap();
        fs::write(prev_day.join(&crossing_name), b"").unwrap();
        fs::write(next_day.join(&following_name), b"").unwrap();

        // A continuous-replay 60s chunk starting at +50s on day D+1 has
        // search_start_ns = +49s (day D+1), yet must still discover the
        // finalized segment stored in day D that ends at +85s.
        for end_offset in [51, 61, 84, 85] {
            let chunk_start = midnight + 50 * sec;
            let chunk_end = midnight + end_offset * sec;
            let files = discover_avro_files(&root, chunk_start, chunk_end).unwrap();
            let names: Vec<_> = files
                .iter()
                .map(|p| p.file_name().unwrap().to_str().unwrap().to_owned())
                .collect();
            assert!(
                names.contains(&crossing_name),
                "end +{end_offset}s must discover crossing segment; got {names:?}"
            );
            assert!(
                !names.contains(&earlier_name),
                "earlier day-D segment must not match; got {names:?}"
            );
            assert!(
                !names.contains(&abandoned_open_name),
                "abandoned unfinalized day-D file must not leak into day D+1; got {names:?}"
            );
            ensure_partition_covers_end(&root, &files, chunk_end, "feed").unwrap();
        }

        // Removing the crossing segment must NOT allow the abandoned open file
        // in day D to claim end coverage on day D+1.
        fs::remove_file(prev_day.join(&crossing_name)).unwrap();
        let files = discover_avro_files(&root, midnight + 50 * sec, midnight + 51 * sec).unwrap();
        assert!(files.is_empty(), "expected no files, got {files:?}");
        assert!(
            ensure_partition_covers_end(&root, &files, midnight + 51 * sec, "feed").is_err(),
            "abandoned open file from day D must not satisfy day D+1 end coverage"
        );

        // Near i64::MAX must terminate without overflowing day_start_ns.
        let near_max = discover_avro_files(&root, i64::MAX - 10 * sec, i64::MAX).unwrap();
        assert!(near_max.is_empty());

        fs::remove_dir_all(root).unwrap();
    }

    fn unique_temp_dir(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}-{nanos}"))
    }

    fn row_schema() -> apache_avro::Schema {
        apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"Row","fields":[{"name":"receivedTimestampNs","type":"long"}]}"#,
        )
        .expect("schema")
    }

    /// Write `blocks` of rows, one Avro block each, the way a run that was
    /// then killed leaves its file: named only for its start.
    fn left_open_file(dir: &Path, start_ns: i64, blocks: &[&[i64]]) -> PathBuf {
        let schema = row_schema();
        fs::create_dir_all(dir).expect("dir");
        let path = dir.join(format!("{start_ns}.avro"));
        let mut writer = apache_avro::Writer::builder()
            .schema(&schema)
            .writer(File::create(&path).expect("create"))
            .codec(Codec::Null)
            .build();
        writer
            .add_user_metadata("window_start_ns".to_string(), start_ns.to_string())
            .expect("metadata");
        for block in blocks {
            for timestamp_ns in *block {
                writer
                    .append(AvroValue::Record(vec![(
                        "receivedTimestampNs".to_string(),
                        AvroValue::Long(*timestamp_ns),
                    )]))
                    .expect("append");
            }
            writer.flush().expect("flush");
        }
        path
    }

    fn timestamps(path: &Path) -> Vec<i64> {
        Reader::new(File::open(path).expect("open"))
            .expect("reader")
            .map(|value| match value.expect("row") {
                AvroValue::Record(fields) => match fields[0].1 {
                    AvroValue::Long(timestamp_ns) => timestamp_ns,
                    _ => panic!("timestamp"),
                },
                _ => panic!("record"),
            })
            .collect()
    }

    #[test]
    fn a_file_left_open_is_named_for_its_last_row() {
        let dir = unique_temp_dir("recover-intact");
        let path = left_open_file(&dir, 100, &[&[110, 120], &[130]]);

        let finalized = recover_unfinalized_avro_file_with_spool(&path, 100, Codec::Null, None)
            .expect("recover")
            .expect("finalized");

        assert_eq!(finalized, dir.join("100_130.avro"));
        assert!(!path.exists());
        assert_eq!(timestamps(&finalized), vec![110, 120, 130]);
        fs::remove_dir_all(dir).ok();
    }

    /// A kill mid-write tears the last block. The rows before it are kept,
    /// with the file's metadata, and the name stops at the last kept row.
    #[test]
    fn a_torn_last_block_is_dropped_and_the_rows_before_it_kept() {
        let dir = unique_temp_dir("recover-torn");
        let path = left_open_file(&dir, 100, &[&[110, 120], &[130, 140]]);
        let length = fs::metadata(&path).expect("metadata").len();
        File::options()
            .write(true)
            .open(&path)
            .expect("open")
            .set_len(length - 5)
            .expect("truncate");

        let finalized = recover_unfinalized_avro_file_with_spool(&path, 100, Codec::Null, None)
            .expect("recover")
            .expect("finalized");

        assert_eq!(finalized, dir.join("100_120.avro"));
        assert_eq!(timestamps(&finalized), vec![110, 120]);
        let reader = Reader::new(File::open(&finalized).expect("open")).expect("reader");
        assert_eq!(
            reader.user_metadata().get("window_start_ns"),
            Some(&b"100".to_vec())
        );
        assert!(!dir.join("100.avro.recovering").exists());
        fs::remove_dir_all(dir).ok();
    }

    /// Startup recovery finds a segment to finish by its name alone, so a
    /// segment named for its stop must have been announced. If the spool
    /// cannot take the event, the file keeps its open name, and once the
    /// spool works, recovery finalizes and announces it.
    #[test]
    fn a_segment_the_spool_refuses_keeps_its_open_name() {
        let dir = unique_temp_dir("finalize-spool-refused");
        let path = left_open_file(&dir, 100, &[&[110, 120, 130]]);
        // A regular file where the spool directory should be.
        let broken_spool = dir.join("spool");
        fs::write(&broken_spool, b"").expect("write");

        assert!(finalize_avro_file_at_with_spool(&path, 100, 130, Some(&broken_spool)).is_err());
        assert!(path.exists(), "still named for its start");
        assert!(!dir.join("100_130.avro").exists());

        let spool = dir.join("spool-fixed");
        let finalized =
            recover_unfinalized_avro_file_with_spool(&path, 100, Codec::Null, Some(&spool))
                .expect("recover")
                .expect("finalized");
        assert_eq!(finalized, dir.join("100_130.avro"));
        assert_eq!(fs::read_dir(&spool).expect("spool").count(), 1, "announced");
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn a_file_left_open_with_no_readable_row_is_removed() {
        let dir = unique_temp_dir("recover-empty");
        let empty = left_open_file(&dir, 100, &[]);
        let headerless = dir.join("200.avro");
        fs::write(&headerless, b"Obj").expect("write");

        assert_eq!(
            recover_unfinalized_avro_file_with_spool(&empty, 100, Codec::Null, None)
                .expect("recover"),
            None
        );
        assert_eq!(
            recover_unfinalized_avro_file_with_spool(&headerless, 200, Codec::Null, None)
                .expect("recover"),
            None
        );
        assert!(!empty.exists());
        assert!(!headerless.exists());
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn live_segment_start_keeps_first_short_segment_then_aligns() {
        let recording_start_ns = 7 * 60 * 1_000_000_000 + 37 * 1_000_000_000;

        assert_eq!(
            live_segment_start_for(
                8 * 60 * 1_000_000_000,
                recording_start_ns,
                Some(FIVE_MIN_NS)
            ),
            recording_start_ns
        );
        assert_eq!(
            live_segment_start_for(
                10 * 60 * 1_000_000_000,
                recording_start_ns,
                Some(FIVE_MIN_NS)
            ),
            10 * 60 * 1_000_000_000
        );
        assert_eq!(
            live_segment_start_for(
                14 * 60 * 1_000_000_000,
                recording_start_ns,
                Some(FIVE_MIN_NS)
            ),
            10 * 60 * 1_000_000_000
        );
    }

    #[test]
    fn next_utc_day_start_saturates_near_i64_max() {
        assert_eq!(next_utc_day_start(i64::MAX), i64::MAX);
    }
}
