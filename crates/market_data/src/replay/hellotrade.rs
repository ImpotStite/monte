use super::collect_packets;
use super::continuation::ReplayContinuation;
use super::recorded_markets::market_dir_name;
use super::segments::Segments;
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::hellotrade::{
    avro::ArchivedEvent,
    event::{Event, Payload},
};
use anyhow::{Result, anyhow, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::Path;

pub(crate) struct HelloTradeHistoricalSource;
impl HelloTradeHistoricalSource {
    /// The symbol `instrument` is recorded under, named by its market
    /// directory's newest segment header or, for segments recorded before
    /// the header existed, its sidecar.
    fn raw_symbol_for_instrument(&self, root: &Path, instrument: &InstrumentId) -> Result<String> {
        let events = root.join("hellotrade/events");
        market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no HelloTrade market recorded under {} for {instrument}",
                events.display()
            )
        })
    }
    pub fn load_packets(
        &self,
        root: &Path,
        instrument: &InstrumentId,
        start: Timestamp,
        end: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let raw_symbol = self.raw_symbol_for_instrument(root, instrument)?;
        let start = i64::try_from(start)?;
        let end = i64::try_from(end)?;
        #[cfg(feature = "profiling")]
        let timer = replay_profile_start(profile.as_deref());
        let partition_root = root.join("hellotrade/events").join(&raw_symbol);
        let paths = discover_avro_files(&partition_root, start, end)?;
        if require_end_coverage {
            ensure_partition_covers_end(&partition_root, &paths, end, instrument.as_str())?;
        }
        let mut transient = Segments::transient();
        let segments = match continuation {
            Some(state) => state.segments(),
            None => &mut transient,
        };
        segments.retain(&paths);
        let mut events = Vec::new();
        let mut seed = None;
        // Every window walks all the rows of the files it overlaps, so the ordering
        // guard stays per call; a carried-over value would trip on the first row.
        let mut last = -1;
        let mut cancellations = 0;
        for path in &paths {
            for event in segments.rows_as(path, |row: ArchivedEvent| Event::try_from(row))? {
                ensure!(
                    event.timestamp_ns >= last,
                    "HelloTrade timestamp mismatch or regression in {}",
                    path.display()
                );
                ensure!(
                    event.raw_symbol == raw_symbol,
                    "HelloTrade market directory symbol mismatch"
                );
                last = event.timestamp_ns;
                if event.timestamp_ns < start {
                    if !continuing && matches!(event.payload, Payload::Book { .. }) {
                        seed = Some(event.clone());
                    }
                } else if event.timestamp_ns < end {
                    if matches!(event.payload, Payload::Correction { .. }) {
                        // Replay the feed as observed. The engine cannot retract
                        // earlier trades, and a cancellation is not a sell print.
                        cancellations += 1;
                    } else {
                        events.push(event.clone());
                    }
                }
            }
        }
        if cancellations > 0 {
            eprintln!(
                "HelloTrade {instrument}: skipped {cancellations} trade cancellation(s) in [{start}, {end}); original trades remain in replay because historical trade retraction is unsupported"
            );
        }
        // Restore the latest preceding snapshot without replaying earlier trades.
        if let Some(mut seed) = seed.filter(|_| !continuing) {
            seed.timestamp_ns = start;
            seed.checkpoint = true;
            events.insert(0, seed);
        }
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), timer, events.len());
        collect_packets(
            events,
            |e| e.timestamp_ns,
            end,
            |e| e.updates(instrument.as_str()),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }
}
