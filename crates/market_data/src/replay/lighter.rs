use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use super::recorded_markets::find_market_dir;
use crate::level_events::ArchivedTradeSide;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use anyhow::Result;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Lighter archives a `tradeType` of its own, which says nothing about
    // whether the trade printed on the book. All of its trades did.
    book_trade_type: None,
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct LighterHistoricalSource;

impl LighterHistoricalSource {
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
            &self.market_dir(market_data_root, instrument)?,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    /// The market directory `instrument` is recorded in, named by its newest
    /// segment header or, for segments recorded before the header existed,
    /// its sidecar.
    fn market_dir(&self, market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
        find_market_dir(
            market_data_root,
            "lighter",
            &["perp", "spot"],
            "Lighter",
            instrument.as_str(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        crate::replay::recorded_markets::assert_legacy_market_dir(
            "lighter",
            "lighter/perp/events/MON",
            "LIGHTER.MONUSDCP",
            serde_json::json!({"market_type": "perp", "symbol": "MON", "market_index": 91}),
            &["LIGHTER.MON"],
            |root, id| LighterHistoricalSource.market_dir(root, id),
        );
    }
}
