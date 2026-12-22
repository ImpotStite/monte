//! Replay of Pyth Pro recordings and backfills: each archived tick through
//! the normalizer the recorder publishes with, on the tick's own clock.

mod direct;

use super::collect_packets;
use super::continuation::ReplayContinuation;
use super::recorded_markets::market_dir_name;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::pyth::{PythQuoteNormalizer, PythTick};
use anyhow::{Context, Result, anyhow};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use monte_venues::pyth as definitions;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

pub(crate) struct PythHistoricalSource;

impl PythHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        mut continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let market_dir = market_dir_for_instrument(market_data_root, instrument)?;
        let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());
        let mut transient = Segments::transient();
        let segments = match continuation.as_deref_mut() {
            Some(state) => state.segments(),
            None => &mut transient,
        };
        let paths = discover_avro_files(&market_dir, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(&market_dir, &paths, end_ns, instrument.as_str())?;
        }
        segments.retain(&paths);
        let mut ticks: Vec<(i64, PythTick)> = Vec::new();
        for path in &paths {
            let rows = segments.rows_with(path, direct::compile, direct::decode)?;
            ticks.extend(
                rows.iter()
                    .filter(|row| row.ts_update_ns >= start_ns && row.ts_update_ns < end_ns)
                    .cloned()
                    .map(|row| (row.sequence_number, PythTick::from_archived(row))),
            );
        }
        // Replay runs on the tick time, in archive order within a tick.
        ticks.sort_by_key(|(sequence, tick)| (tick.ts_update_ns, *sequence));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), avro_start, ticks.len());

        let mut local = PythQuoteNormalizer::default();
        let normalizer = match continuation {
            Some(state) => state.book::<PythQuoteNormalizer>(),
            None => &mut local,
        };
        collect_packets(
            ticks,
            |(_, tick)| tick.ts_update_ns,
            end_ns,
            |(_, tick)| normalizer.apply(&tick, instrument),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }
}

/// The market directory `instrument` is recorded in, under
/// `{root}/pyth/events/`, as its newest segment's header names it.
pub(crate) fn market_dir_for_instrument(
    market_data_root: &Path,
    instrument: &InstrumentId,
) -> Result<PathBuf> {
    let events = market_data_root
        .join(definitions::ARCHIVE_DIR)
        .join(definitions::EVENTS_STREAM);
    let dir = market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
        anyhow!(
            "no Pyth market recorded under {} for instrument {instrument}",
            events.display()
        )
    })?;
    Ok(events.join(dir))
}
