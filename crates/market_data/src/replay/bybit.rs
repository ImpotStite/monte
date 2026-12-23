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
    // Preserve block and RPI prints for signals. Their flags exclude book impact.
    book_trade_type: None,
    // The recorder archives its merged book every minute. A recording from
    // before it merged depths (2026-10-29) holds a venue snapshot only where
    // the recorder subscribed, which seeds a replay starting within 15
    // minutes of it.
    seeds_from_snapshot: true,
};

/// Load packets from a Bybit archive under `market_data_root` as replay does,
/// for the recorder's replay-seeding test.
#[cfg(test)]
pub(crate) fn load_test_packets(
    market_data_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<Vec<MarketDataPacket>> {
    BybitHistoricalSource.load_packets(
        market_data_root,
        instrument,
        start_ns,
        end_ns,
        false,
        None,
        #[cfg(feature = "profiling")]
        None,
    )
}

pub(crate) struct BybitHistoricalSource;

impl BybitHistoricalSource {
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
        "bybit",
        &["spot", "linear"],
        "Bybit",
        instrument.as_str(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        crate::replay::recorded_markets::assert_legacy_market_dir(
            "bybit",
            "bybit/linear/events/MONUSDT",
            "BYBIT.MONUSDTP",
            json!({"category": "perp", "symbol": "MONUSDT"}),
            &["BYBIT.MONUSDT", "BYBIT_PERP.MONUSDT"],
            market_dir,
        );
    }
}
