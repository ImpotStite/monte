use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use super::recorded_markets::market_dir_name;
use anyhow::{Result, anyhow};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: crate::coinbase::TRADE_SIDE,
    // The venue's trades all printed on the book.
    book_trade_type: None,
    // It snapshots only on subscribe.
    seeds_from_snapshot: false,
};

pub(crate) struct CoinbaseHistoricalSource;

impl CoinbaseHistoricalSource {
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
        let product_id = self.product_id_for_instrument(market_data_root, instrument)?;
        load_level_packets(
            &ARCHIVE,
            &market_dir(market_data_root, &product_id),
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    /// The product `instrument` is recorded under, named by its market
    /// directory's newest segment header or, for segments recorded before
    /// the header existed, its sidecar.
    fn product_id_for_instrument(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
    ) -> Result<String> {
        let events = market_data_root.join("coinbase").join("events");
        market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no Coinbase market recorded under {} for instrument {instrument}",
                events.display()
            )
        })
    }
}

fn market_dir(market_data_root: &Path, product_id: &str) -> PathBuf {
    market_data_root
        .join("coinbase")
        .join("events")
        .join(product_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::recorded_markets::write_legacy_market;
    use serde_json::json;

    #[test]
    fn a_sidecar_names_a_product_recorded_before_headers() {
        let root = std::env::temp_dir().join(format!("coinbase_sidecar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        write_legacy_market(
            &root.join("coinbase/events/MON-USD"),
            "coinbase",
            "COINBASE.MONUSD",
            json!({"product_id": "MON-USD", "symbol": "MONUSD"}),
            json!({}),
        );
        let source = CoinbaseHistoricalSource;
        assert_eq!(
            source
                .product_id_for_instrument(&root, &InstrumentId::from("COINBASE.MONUSD"))
                .unwrap(),
            "MON-USD"
        );
        assert!(
            source
                .product_id_for_instrument(&root, &InstrumentId::from("COINBASE.BTCUSD"))
                .is_err()
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
