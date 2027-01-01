use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use super::recorded_markets::market_dir_name;
use crate::level_events::ArchivedTradeSide;
use anyhow::{Result, anyhow};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::Path;

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Kraken's spot trades all printed on the book.
    book_trade_type: None,
    // The recorder archives an image of its checksum-verified book every
    // minute, from the first recording on.
    seeds_from_snapshot: true,
};

/// For the Kraken recorder's archive test.
#[cfg(test)]
pub(crate) fn load_test_packets(
    market_data_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<Vec<MarketDataPacket>> {
    KrakenHistoricalSource.load_packets(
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

pub(crate) struct KrakenHistoricalSource;

impl KrakenHistoricalSource {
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
        let events = market_data_root.join("kraken").join("events");
        load_level_packets(
            &ARCHIVE,
            &events.join(self.market_dir(&events, instrument)?),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    /// The market directory under `events` that `instrument` is recorded
    /// in, named by its newest segment header or, for segments recorded
    /// before the header existed, its sidecar.
    fn market_dir(&self, events: &Path, instrument: &InstrumentId) -> Result<String> {
        market_dir_name(events, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no Kraken market recorded under {} for instrument {instrument}",
                events.display()
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::recorded_markets::write_legacy_market;
    use serde_json::json;

    #[test]
    fn a_sidecar_maps_a_pair_to_its_market_directory() {
        let events = std::env::temp_dir().join(format!("kraken_sidecar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&events);
        // Kraken's websocket v2 spells Bitcoin `BTC`, not the `XBT` its REST
        // `AssetPairs` still reports, so the market directory does too.
        write_legacy_market(
            &events.join("BTC-USD"),
            "kraken",
            "KRAKEN.BTCUSD",
            json!({"pair": "BTC/USD", "symbol": "BTCUSD"}),
            json!({}),
        );
        let source = KrakenHistoricalSource;
        assert_eq!(
            source
                .market_dir(&events, &InstrumentId::from("KRAKEN.BTCUSD"))
                .unwrap(),
            "BTC-USD"
        );
        for other in ["KRAKEN.BTC/USD", "KRAKEN.XBTUSD"] {
            assert!(
                source
                    .market_dir(&events, &InstrumentId::from(other))
                    .is_err()
            );
        }
        let _ = std::fs::remove_dir_all(&events);
    }
}
