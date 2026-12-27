use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::level_events::ArchivedTradeSide;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use anyhow::Result;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;
use super::recorded_markets::find_market_dir;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Preserve RPI prints for signals. Their flag excludes book impact.
    book_trade_type: None,
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct OkxHistoricalSource;

impl OkxHistoricalSource {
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
            &market_dir(market_data_root, instrument)?,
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

/// The market directory `instrument` is recorded in, named by its newest
/// segment header or, for segments recorded before the header existed, its
/// sidecar.
fn market_dir(market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
    find_market_dir(
        market_data_root,
        "okx",
        &["spot", "swap"],
        "OKX",
        instrument.as_str(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        crate::replay::recorded_markets::assert_legacy_market_dir(
            "okx",
            "okx/swap/events/MON-USDT-SWAP",
            "OKX.MONUSDTP",
            serde_json::json!({"category": "swap", "inst_id": "MON-USDT-SWAP"}),
            &["OKX.MONUSDT", "OKX_SWAP.MONUSDT"],
            market_dir,
        );
    }
}
