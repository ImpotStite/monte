use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::level_events::ArchivedTradeSide;
use anyhow::Result;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::Path;

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;
use super::recorded_markets::find_market_dir;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // The public trades channel prints order-book trades.
    book_trade_type: None,
    // The sequenced recorder writes a full book snapshot on subscribe and every minute.
    seeds_from_snapshot: true,
};

pub(super) struct SequencedSource<'a> {
    directory: &'static str,
    venue: &'a str,
    categories: &'static [&'static str],
}

impl<'a> SequencedSource<'a> {
    pub(super) fn single(directory: &'static str, venue: &'a str) -> Self {
        Self {
            directory,
            venue,
            categories: &[""],
        }
    }

    pub(super) fn both(directory: &'static str, venue: &'a str) -> Self {
        Self {
            directory,
            venue,
            categories: &["spot", "perp"],
        }
    }

    pub(super) fn perps(directory: &'static str, venue: &'a str) -> Self {
        Self {
            directory,
            venue,
            categories: &["perp"],
        }
    }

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
        load_level_packets(
            &ARCHIVE,
            &find_market_dir(
                market_data_root,
                self.directory,
                self.categories,
                self.venue,
                instrument.as_str(),
            )?,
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
