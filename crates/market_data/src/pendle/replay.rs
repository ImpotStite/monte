//! Historical replay for Pendle V2 AMM archives (`pendle/<chain_id>/`).
//!
//! Seeds each PT or YT book from the newest `pendle_pool_snapshot.avsc` at or
//! before `start_ns`, replays `pendle_pool_event.avsc` rows in chain order,
//! and refreshes `pyIndex`, dynamic router `lnFeeRateRoot`, and `timeToExpiry`
//! drift across continuous 1-minute replay windows via
//! [`OnchainReplay::refresh_on_continue`].

use super::PendleMarket;
use super::book::PendlePoolBook;
use super::math::PendlePoolState;
use super::store::{StoredEvent, StoredSnapshot, from_stored_event, from_stored_snapshot};
use super::venue::{ROOT_DIR, incremental_root, read_snapshots, snapshot_root};
use crate::clmm::replay::instrument_chain_segment;
use crate::replay::continuation::ReplayContinuation;
use crate::replay::onchain::{OnchainReplay, Seeded, load_packets};
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::segments::Segments;
use anyhow::{Context, Result, bail};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_venues::pendle::definition::{MarketDefinition, VENUE};
use std::path::{Path, PathBuf};

struct PendleReplay {
    market: PendleMarket,
}

impl OnchainReplay for PendleReplay {
    type Row = StoredEvent;
    type Snapshot = StoredSnapshot;
    type Book = PendlePoolBook;
    type Position = (u64, u64);
    type Log = (i64, i64);

    const VENUE: &'static str = VENUE;

    fn incremental_root(&self, root: &Path) -> PathBuf {
        incremental_root(root, &self.market)
    }

    fn read_rows<'s>(&self, segments: &'s mut Segments, path: &Path) -> Result<&'s [StoredEvent]> {
        segments
            .rows(path)
            .with_context(|| format!("invalid {VENUE} event row"))
    }

    fn newest_snapshot(&self, root: &Path, target_ns: i64) -> Result<Option<StoredSnapshot>> {
        crate::onchain::files::newest_snapshot_at_or_before(
            &snapshot_root(root, &self.market),
            target_ns,
            read_snapshots,
            |snap| snap.snapshot_timestamp_ns,
        )
    }

    fn seed(&self, snapshot: StoredSnapshot) -> Result<Seeded<PendlePoolBook, Self::Position>> {
        let state = from_stored_snapshot(&snapshot)?;
        let timestamp_ns = snapshot.snapshot_timestamp_ns;
        let ts_u64 = u64::try_from(timestamp_ns)?;
        let book = PendlePoolBook::new(self.market.book_market(), state, ts_u64);
        Ok(Seeded {
            snapshot: MarketDataUpdate::recorder_book_snapshot(book.book_snapshot(ts_u64)),
            book,
            timestamp_ns,
            position: (u64::try_from(snapshot.block_number)?, u64::MAX),
        })
    }

    fn empty_book(&self) -> PendlePoolBook {
        PendlePoolBook::new(self.market.book_market(), PendlePoolState::empty(), 0)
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

    fn row_log(row: &StoredEvent) -> Self::Log {
        (row.block_number, row.log_index)
    }

    fn apply(book: &mut PendlePoolBook, row: StoredEvent) -> Result<Vec<MarketDataUpdate>> {
        if book.pool().is_empty() {
            bail!(
                "{} has no snapshot at or before its events: a Pendle pool cannot replay from nothing",
                book.market().instrument
            );
        }
        let (event, ctx) = from_stored_event(&row)?;
        book.apply(&event, &ctx)
    }

    fn refresh_on_continue(
        &self,
        root: &Path,
        book: &mut PendlePoolBook,
        last_position: Option<Self::Position>,
        start_ns: i64,
    ) -> Result<Option<MarketDataPacket>> {
        if book.pool().is_empty() {
            return Ok(None);
        }
        let Some(last_pos) = last_position else {
            return Ok(None);
        };
        let Some(snapshot) = self.newest_snapshot(root, start_ns)? else {
            return Ok(None);
        };
        let snap_block = u64::try_from(snapshot.block_number)?;
        if (snap_block, u64::MAX) <= last_pos {
            return Ok(None);
        }
        let snap_state = from_stored_snapshot(&snapshot)?;
        let emit_ts = u64::try_from(snapshot.snapshot_timestamp_ns.max(start_ns))?;
        Ok(book
            .refresh_dynamic_state(
                snap_state.py_index,
                snap_state.ln_fee_rate_root,
                snap_state.reserve_fee_percent,
                emit_ts,
                snap_block,
            )
            .map(|update| MarketDataPacket::new(vec![update])))
    }
}

fn resolve_archived_market(root: &Path, instrument: &InstrumentId) -> Result<PendleMarket> {
    let chain = instrument_chain_segment(instrument).with_context(|| {
        format!("{VENUE} instrument {instrument} must have format {VENUE}.<chain_id>.<symbol>")
    })?;
    let scoped = root.join(ROOT_DIR).join(chain).join("incremental");
    if let Some((_, recorded)) =
        recorded_market::<MarketDefinition, serde_json::Value>(&scoped, instrument.as_str())?
    {
        return match recorded {
            RecordedMarket::Definition(definition) => PendleMarket::from_definition(&definition),
            RecordedMarket::Legacy(_) => {
                bail!("{VENUE} {instrument} has a sidecar, but every {VENUE} segment has a header")
            }
        };
    }
    bail!(
        "no {VENUE} market recorded under {} for instrument {instrument}",
        scoped.display()
    )
}

pub(crate) struct PendleHistoricalSource;

impl PendleHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut crate::replay::HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let venue = PendleReplay {
            market: resolve_archived_market(root, instrument)?,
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
