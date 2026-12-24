//! Phoenix Eternal market data: the live WebSocket recorder (`phoenix_recorder`)
//! and the segment writer the historical backfill (`phoenix_backfill`, in
//! `monte-market-data-backfill`) shares with it. Both write Monte's 15-minute
//! level-based Avro segments under
//! `{MARKET_DATA_ROOT}/phoenix/events/{symbol}/YYYY/MM/DD/{start_ns}_{end_ns}.avro`.

mod recorder;

pub use recorder::run_from_env;

use crate::avro_files::{
    AvroFileWindow, discover_avro_files_at_or_before, parse_avro_file_name, require_segment_spool,
};
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{AvroCodecChoice, market_data_root_env, parse_segment_duration_env};
use crate::replay::recorded_markets::MARKET_DEFINITION_KEY;
use crate::rotating_writer::{
    RotatingAvroWriter, RotatingWriterSpec, recover_unfinalized_files_under,
};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::{Codec, Reader, Schema as AvroSchema, types::Value as AvroValue};
use dotenvy::dotenv;
use monte_venues::phoenix::{ARCHIVE_DIR, EVENTS_STREAM, MarketDefinition, MarketRequest};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

static EVENT_SCHEMA: OnceLock<AvroSchema> = OnceLock::new();

pub(crate) fn event_schema() -> Result<&'static AvroSchema> {
    if let Some(schema) = EVENT_SCHEMA.get() {
        return Ok(schema);
    }
    let parsed = AvroSchema::parse_str(include_str!("../../schemas/phoenix_market_event.avsc"))
        .context("failed to parse Phoenix Avro schema")?;
    Ok(EVENT_SCHEMA.get_or_init(|| parsed))
}

/// The recorder settings a historical backfill shares with `phoenix_recorder`.
#[derive(Clone, Debug)]
pub struct BackfillEnv {
    pub market_data_root: PathBuf,
    pub markets: Vec<MarketRequest>,
    pub segment_duration: Duration,
    pub codec: Codec,
}

/// Loads `.env`, requires the segment spool, claims the Phoenix archive lock
/// under `MARKET_DATA_ROOT`, and reads the recorded markets, segment duration
/// and Avro codec from the environment.
pub fn backfill_env() -> Result<BackfillEnv> {
    dotenv().ok();
    require_segment_spool()?;
    let market_data_root = market_data_root_env();
    crate::archive_lock::claim(&market_data_root.join(ARCHIVE_DIR))?;
    Ok(BackfillEnv {
        markets: load_recorded()?,
        segment_duration: parse_segment_duration_env()?.unwrap_or(Duration::from_secs(900)),
        codec: AvroCodecChoice::from_env()?.codec(),
        market_data_root,
    })
}

const LABEL: &str = "Phoenix";

/// Header keys only a backfill writes: the range its run set out to write.
/// They tell its segments, which a rerun can rebuild, from recorded ones,
/// which nothing can.
const BACKFILL_START_KEY: &str = "backfill_start_ns";
const BACKFILL_END_KEY: &str = "backfill_end_ns";

/// What a backfill segment's header says about the run that wrote it.
struct BackfillHeader {
    asset_id: u32,
    /// Where the run began. It wrote its segments in order, so it had
    /// finished everything from here to the stop of any segment it finalized.
    run_start_ns: i64,
    /// Where the segment stops once finished.
    stop_ns: i64,
}

impl BackfillHeader {
    /// `None` for a file no backfill wrote, or one with no readable header.
    fn read(path: &Path) -> Option<Self> {
        let reader = Reader::new(File::open(path).ok()?).ok()?;
        let metadata = reader.user_metadata();
        let ns = |key: &str| -> Option<i64> {
            std::str::from_utf8(metadata.get(key)?).ok()?.parse().ok()
        };
        let definition: MarketDefinition =
            serde_json::from_slice(metadata.get(MARKET_DEFINITION_KEY)?).ok()?;
        Some(Self {
            asset_id: definition.asset_id,
            run_start_ns: ns(BACKFILL_START_KEY)?,
            stop_ns: ns("window_end_ns")?.min(ns(BACKFILL_END_KEY)?),
        })
    }
}

fn segments(market_dir: &Path) -> Result<Vec<AvroFileWindow>> {
    let mut segments: Vec<_> = discover_avro_files_at_or_before(market_dir, i64::MAX)?
        .iter()
        .filter_map(|path| parse_avro_file_name(path))
        .collect();
    segments.sort_by_key(|segment| segment.start_ns);
    Ok(segments)
}

fn remove_unfinished_segment(path: &Path) -> Result<()> {
    eprintln!(
        "{LABEL}: removing {}, left unfinished by an earlier backfill",
        path.display()
    );
    fs::remove_file(path).with_context(|| format!("failed to remove {}", path.display()))
}

/// How far earlier backfills of this listing already finished
/// `[start_ns, end_ns)`, counting from its start.
///
/// Errors when anything else in the range is already on disk, since writing
/// over it would leave two segments covering one time.
fn backfilled_until(market_dir: &Path, asset_id: u32, start_ns: i64, end_ns: i64) -> Result<i64> {
    let mut done_ns = start_ns;
    let mut cut_short = Vec::new();
    for segment in segments(market_dir)? {
        if segment.start_ns >= end_ns || segment.stop_ns.is_some_and(|stop| stop <= start_ns) {
            continue;
        }
        let header = BackfillHeader::read(&segment.path).filter(|h| h.asset_id == asset_id);
        match (header, segment.stop_ns) {
            // The recorder's startup recovery named an unfinished backfill
            // segment for its last row, which can be partway through a slot.
            (Some(header), Some(stop_ns))
                if stop_ns < header.stop_ns && segment.start_ns >= start_ns =>
            {
                cut_short.push(segment.path);
            }
            (Some(header), Some(stop_ns))
                if stop_ns == header.stop_ns && header.run_start_ns <= done_ns =>
            {
                done_ns = done_ns.max(stop_ns);
            }
            _ => bail!(
                "{} already covers part of the backfill range [{start_ns}, {end_ns}) for asset_id \
                 {asset_id}, which is finished only up to {done_ns}; backfill the time around that \
                 segment, or move it out of the archive",
                segment.path.display()
            ),
        }
    }
    for path in cut_short {
        remove_unfinished_segment(&path)?;
    }
    Ok(done_ns)
}

/// One market's backfilled Phoenix event segments over a fixed range, written
/// as `phoenix_recorder` writes them: the Phoenix event schema, and the market
/// definition in each file's header.
///
/// A segment is `<start_ns>.avro` until it is complete, then renamed to
/// `<start_ns>_<stop_ns>.avro`, so a finalized name always means a whole
/// segment.
pub struct EventSegmentWriter {
    writer: RotatingAvroWriter,
    start_ns: i64,
    end_ns: i64,
}

impl EventSegmentWriter {
    /// Opens the part of `[start_ns, end_ns)` that earlier backfills of this
    /// listing have not finished, or `None` if they finished all of it.
    /// Finalized segments are kept as they are. A segment an interrupted
    /// backfill left open is removed, to be written again whole.
    pub fn resume(
        market_data_root: &Path,
        definition: &MarketDefinition,
        codec: Codec,
        start_ns: i64,
        end_ns: i64,
        segment_duration: Duration,
    ) -> Result<Option<Self>> {
        ensure!(
            start_ns < end_ns,
            "invalid Phoenix backfill range [{start_ns}, {end_ns})"
        );
        let dataset_dir = market_data_root.join(ARCHIVE_DIR).join(EVENTS_STREAM);
        let market_dir = dataset_dir.join(definition.symbol());
        // Before recovery, which would finalize and announce them as if a
        // recording had stopped there.
        for segment in segments(&market_dir)? {
            if segment.stop_ns.is_none() && BackfillHeader::read(&segment.path).is_some() {
                remove_unfinished_segment(&segment.path)?;
            }
        }
        recover_unfinalized_files_under(&market_dir, codec, LABEL);
        let start_ns = backfilled_until(&market_dir, definition.asset_id, start_ns, end_ns)?;
        if start_ns >= end_ns {
            return Ok(None);
        }

        let definition_json = serde_json::to_string(definition)
            .context("failed to serialize Phoenix MarketDefinition")?;
        let writer = RotatingAvroWriter::new(RotatingWriterSpec {
            schema: event_schema()?,
            codec,
            dataset_dir,
            market_dir: definition.symbol().to_owned(),
            metadata: vec![
                (MARKET_DEFINITION_KEY.to_owned(), definition_json),
                (BACKFILL_START_KEY.to_owned(), start_ns.to_string()),
                (BACKFILL_END_KEY.to_owned(), end_ns.to_string()),
            ],
            recording_start_ns: start_ns,
            segment_duration: Some(segment_duration),
            label: LABEL,
        });
        Ok(Some(Self {
            writer,
            start_ns,
            end_ns,
        }))
    }

    /// The first time still to be written.
    pub fn start_ns(&self) -> i64 {
        self.start_ns
    }

    /// The end of the range, exclusive.
    pub fn end_ns(&self) -> i64 {
        self.end_ns
    }

    /// Appends one event record, filed by its `receivedTimestampNs`, which
    /// must be in `[start_ns, end_ns)`.
    pub fn append(&mut self, received_ns: i64, event: AvroValue) -> Result<()> {
        ensure!(
            (self.start_ns..self.end_ns).contains(&received_ns),
            "Phoenix event at {received_ns} is outside the backfill range [{}, {})",
            self.start_ns,
            self.end_ns
        );
        self.writer.append(received_ns, event)
    }

    /// Finalizes the open segment at the end of the range.
    pub fn close(&mut self) -> Result<()> {
        self.writer.close_at(self.end_ns)
    }
}
