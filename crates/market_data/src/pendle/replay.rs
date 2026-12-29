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
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::clmm::replay::instrument_chain_segment;
use crate::replay::continuation::ReplayContinuation;
use crate::replay::onchain::{OnchainReplay, Seeded, load_packets};
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::mark_received;
use crate::replay::segments::Segments;
use anyhow::{Context, Result, bail};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_venues::pendle::definition::{MarketDefinition, VENUE};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

struct PendleReplay {
    market: PendleMarket,
    snapshots: BTreeMap<i64, StoredSnapshot>,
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
        if let Some(snapshot) = self.snapshots.get(&target_ns) {
            return Ok(Some(snapshot.clone()));
        }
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
            received_ns: snapshot.received_timestamp_ns,
            position: (u64::try_from(snapshot.block_number)?, u64::MAX),
        })
    }

    fn seed_scalars(book: &PendlePoolBook, timestamp_ns: i64) -> Result<Vec<MarketDataUpdate>> {
        let timestamp_ns = u64::try_from(timestamp_ns)?;
        Ok(Vec::from_iter(book.index_update(timestamp_ns)))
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
        // The unseeded sentinel has no expiry. A real pool can be awaiting its first Mint.
        if book.pool().expiry == 0 {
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
        _root: &Path,
        book: &mut PendlePoolBook,
        last_position: &mut Option<Self::Position>,
        start_ns: i64,
    ) -> Result<Option<MarketDataPacket>> {
        let Some(snapshot) = self.snapshots.get(&start_ns) else {
            return Ok(None);
        };
        let snap_block = u64::try_from(snapshot.block_number)?;
        if last_position.is_some_and(|(block, _)| block > snap_block) {
            return Ok(None);
        }
        if book.pool().expiry == 0 {
            let seeded = self.seed(snapshot.clone())?;
            *book = seeded.book;
            *last_position = Some(seeded.position);
            let mut updates = vec![seeded.snapshot];
            updates.extend(book.index_update(u64::try_from(start_ns)?));
            mark_received(&mut updates, snapshot.received_timestamp_ns);
            return Ok(Some(MarketDataPacket::new(updates)));
        }
        let snap_state = from_stored_snapshot(snapshot)?;
        let emit_ts = u64::try_from(start_ns)?;
        let snap_pos = (snap_block, u64::MAX);
        *last_position = Some(last_position.map_or(snap_pos, |prev| prev.max(snap_pos)));
        let mut updates = book.reconcile(snap_state, emit_ts, snap_block);
        mark_received(&mut updates, snapshot.received_timestamp_ns);
        Ok((!updates.is_empty()).then(|| MarketDataPacket::new(updates)))
    }
}

pub(super) fn resolve_archived_market(
    root: &Path,
    instrument: &InstrumentId,
) -> Result<PendleMarket> {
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
        let market = resolve_archived_market(root, instrument)?;
        let start = i64::try_from(start_ns)?;
        let end = i64::try_from(end_ns)?;
        if require_end_coverage {
            let dir = incremental_root(root, &market);
            let files = discover_avro_files(&dir, start, end)?;
            ensure_partition_covers_end(&dir, &files, end, instrument.as_str())?;
        }

        // A caller's chunks need not align with minute snapshots, and a
        // recorder restart can seed mid-minute. Split at the actual timestamps
        // so every repair takes effect before logs at the same time.
        let mut snapshots = BTreeMap::new();
        for path in discover_avro_files(&snapshot_root(root, &market), start, end)? {
            for snapshot in read_snapshots(&path)? {
                let ts = snapshot.snapshot_timestamp_ns;
                if (start..end).contains(&ts) {
                    snapshots.insert(ts, snapshot);
                }
            }
        }
        let venue = PendleReplay { market, snapshots };
        let mut local = ReplayContinuation::default();
        let carried = continuation.unwrap_or(&mut local);
        let mut packets = Vec::new();
        let mut start = start_ns;
        #[cfg(feature = "profiling")]
        let mut profile = profile;
        for stop in venue
            .snapshots
            .keys()
            .map(|&ts| ts as u64)
            .filter(|&ts| ts > start_ns)
            .chain([end_ns])
        {
            packets.extend(load_packets(
                &venue,
                root,
                instrument,
                start,
                stop,
                false,
                Some(carried),
                #[cfg(feature = "profiling")]
                profile.as_deref_mut(),
            )?);
            start = stop;
        }
        Ok(packets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clmm::EventContext;
    use crate::pendle::{book::PendleBookMarket, events::PendleEvent, store::to_stored_event};
    use monte_venues::pendle::definition::PendleTokenKind;

    #[test]
    fn first_mint_can_activate_a_seeded_pool_without_liquidity() {
        let market = PendleBookMarket {
            instrument: "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C".into(),
            token_kind: PendleTokenKind::Pt,
            pt_decimals: 18,
            sy_decimals: 18,
        };
        let state = PendlePoolState {
            expiry: 1_801_094_400,
            scalar_root: 75_742_575_689_254_618_507,
            py_index: 1_000_000_000_000_000_000,
            ..PendlePoolState::empty()
        };
        let ts = 1_797_346_800_000_000_000;
        let mut book = PendlePoolBook::new(market, state, ts);
        let mint = PendleEvent::Mint {
            receiver: "0x1111111111111111111111111111111111111111".into(),
            net_lp_minted: 10_u128.pow(24),
            net_sy_used: 10_u128.pow(24),
            net_pt_used: 10_u128.pow(24),
            last_ln_implied_rate: Some(48_007_314_779_127_117),
        };
        let ctx = EventContext {
            timestamp_ns: ts + 1_000_000_000,
            block_number: 101,
            transaction_index: 0,
            log_index: 1,
            transaction_hash: format!("0x{:064x}", 1),
        };
        let row = to_stored_event(&mint, &ctx).unwrap();
        assert!(!PendleReplay::apply(&mut book, row).unwrap().is_empty());
        assert!(!book.bids().is_empty());
        assert_eq!(book.pool().total_lp, 10_i128.pow(24) + 1_000);
    }
}
