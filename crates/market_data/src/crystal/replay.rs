//! Order-by-order Crystal replay.
//!
//! Seeds the per-order book from the latest snapshot at or before the requested
//! start, then applies stored incremental events after that snapshot's block.
//! For windowed (continuation) replay the seeded book and last-applied chain
//! position carry across calls, so each window returns only its new packets.
use super::CrystalMarket;
use super::normalize::CrystalBookState;
use super::seed::{SeedOrder, seed_snapshot};
use super::store::{
    StoredEvent, StoredSnapshot, from_stored_event, incremental_partition_root, read_snapshot_file,
    snapshot_partition_root,
};
use crate::replay::continuation::ReplayContinuation;
use crate::replay::onchain::{OnchainReplay, Seeded, load_packets};
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::segments::Segments;
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_venues::crystal::definition::MarketDefinition;
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use crate::replay::HistoricalReplayProfile;

/// One configured market, ready to replay.
struct CrystalReplay {
    market: CrystalMarket,
    address: String,
}

impl OnchainReplay for CrystalReplay {
    type Row = StoredEvent;
    type Snapshot = StoredSnapshot;
    type Book = CrystalBookState;
    /// Block, then the log's index within it.
    type Position = (u64, u64);
    type Log = (i64, i64);

    const VENUE: &'static str = "Crystal";

    fn incremental_root(&self, root: &Path) -> PathBuf {
        incremental_partition_root(root, &self.address)
    }

    fn read_rows<'s>(&self, segments: &'s mut Segments, path: &Path) -> Result<&'s [StoredEvent]> {
        segments.rows(path).context("invalid CrystalMarketEvent")
    }

    fn newest_snapshot(&self, root: &Path, target_ns: i64) -> Result<Option<StoredSnapshot>> {
        latest_snapshot(root, &self.address, target_ns)
    }

    fn seed(&self, snapshot: StoredSnapshot) -> Result<Seeded<CrystalBookState, Self::Position>> {
        let orders = stored_orders(&snapshot)?;
        let seed = seed_snapshot(&self.market, snapshot.snapshot_timestamp_ns as u64, &orders);
        Ok(Seeded {
            book: CrystalBookState::from_orders(self.market.clone(), &orders),
            snapshot: MarketDataUpdate::crystal_order_book_snapshot(seed),
            timestamp_ns: snapshot.snapshot_timestamp_ns,
            received_ns: snapshot.received_timestamp_ns,
            // The snapshot already reflects every event through its block.
            position: (snapshot.block_number as u64, u64::MAX),
        })
    }

    fn empty_book(&self) -> CrystalBookState {
        CrystalBookState::new(self.market.clone())
    }

    fn row_timestamp_ns(row: &StoredEvent) -> i64 {
        row.timestamp_ns
    }

    fn row_received_timestamp_ns(row: &StoredEvent) -> Option<i64> {
        row.received_timestamp_ns
    }

    fn row_position(row: &StoredEvent) -> Self::Position {
        (row.block_number as u64, row.log_index as u64)
    }

    /// A batched `OrdersUpdated` writes several rows for one log.
    fn row_log(row: &StoredEvent) -> Self::Log {
        (row.block_number, row.log_index)
    }

    fn apply(book: &mut CrystalBookState, row: StoredEvent) -> Result<Vec<MarketDataUpdate>> {
        let (decoded, ctx, maker) = from_stored_event(&row)?;
        Ok(book.apply_decoded(decoded, &ctx, &maker))
    }
}

pub(crate) struct CrystalHistoricalSource;

impl CrystalHistoricalSource {
    /// The market `instrument` names, from its market directory's newest
    /// segment header or, for segments recorded before definitions were
    /// written, its sidecar, which holds the market's entry in the retired
    /// config.
    fn market(&self, root: &Path, instrument: &InstrumentId) -> Result<super::CrystalMarket> {
        let stream = root.join("crystal").join("incremental");
        let (_, recorded) =
            recorded_market::<MarketDefinition, CrystalMarket>(&stream, instrument.as_str())?
                .with_context(|| {
                    format!(
                        "no Crystal market recorded under {} for instrument {instrument}",
                        stream.display()
                    )
                })?;
        match recorded {
            RecordedMarket::Definition(definition) => {
                CrystalMarket::from_definition(&definition, &super::WalkLimits::default())
            }
            RecordedMarket::Legacy(legacy) => {
                legacy.market.validate()?;
                Ok(legacy.market)
            }
        }
    }

    pub(crate) fn load_packets(
        &self,
        root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let market = self.market(root, instrument)?;
        let venue = CrystalReplay {
            address: market.address.to_ascii_lowercase(),
            market,
        };
        load_packets(
            &venue,
            root,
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

fn latest_snapshot(root: &Path, address: &str, target_ns: i64) -> Result<Option<StoredSnapshot>> {
    crate::onchain::files::newest_snapshot_at_or_before(
        &snapshot_partition_root(root, address),
        target_ns,
        read_snapshot_file,
        |snapshot| snapshot.snapshot_timestamp_ns,
    )
}

/// A stored snapshot's orders with raw sizes, in stored (queue) order.
pub(super) fn stored_orders(snapshot: &StoredSnapshot) -> Result<Vec<SeedOrder>> {
    snapshot
        .orders
        .iter()
        .map(|order| {
            Ok(SeedOrder {
                side: match order.side {
                    super::store::StoredSide::Buy => Side::Buy,
                    super::store::StoredSide::Sell => Side::Sell,
                },
                price_raw: order.price_raw.parse().context("invalid snapshot price")?,
                order_id: order
                    .order_id
                    .parse()
                    .context("invalid snapshot order id")?,
                size_raw: order.size_raw.parse().context("invalid snapshot size")?,
            })
        })
        .collect()
}
