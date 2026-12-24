use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_venue_events_packets};
use crate::level_events::ArchivedTradeSide;
use anyhow::{Context, Result};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::Path;

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    book_trade_type: None,
    // Every Phoenix `l2_book` event carries a whole unified (FIFO + Spline)
    // book image: top-50 levels from the history backfill, the served book
    // from the live recorder.
    seeds_from_snapshot: true,
};

pub(crate) struct PhoenixHistoricalSource;

impl PhoenixHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        load_venue_events_packets(
            &ARCHIVE,
            market_data_root,
            monte_venues::phoenix::ARCHIVE_DIR,
            monte_venues::phoenix::VENUE,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }
}

pub(super) fn definition(path: &Path) -> Result<monte_venues::phoenix::MarketDefinition> {
    let raw = crate::avro_decode::read_header_metadata(
        path,
        super::recorded_markets::MARKET_DEFINITION_KEY,
    )?
    .with_context(|| format!("missing Phoenix market definition in {}", path.display()))?;
    Ok(serde_json::from_slice(&raw)?)
}

/// A new listing may not have an opening image yet. Only its own
/// snapshots can initialize its book, even if the previous listing was
/// trading under the same symbol a few seconds ago.
pub(super) fn opening_asset(root: &Path, start: i64, end: i64) -> Result<Option<u32>> {
    for path in crate::avro_files::discover_avro_files(root, start, end)? {
        let window = crate::avro_files::parse_avro_file_name(&path)
            .context("invalid Phoenix segment name")?;
        if window.start_ns < end && window.stop_ns.is_none_or(|stop| stop > start) {
            return Ok(Some(definition(&path)?.asset_id));
        }
    }
    Ok(None)
}
