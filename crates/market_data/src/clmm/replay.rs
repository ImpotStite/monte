//! Concentrated-liquidity pool replay.
//!
//! Seeds the pool from the newest snapshot at or before the requested start,
//! then applies the archived events after that snapshot's block, drawing the
//! book with the same [`PoolBook`] the live stream publishes from.
use super::book::PoolBook;
use super::pool::PoolState;
use super::venue::{
    ClmmPool, ClmmProtocol, incremental_root, legacy_incremental_root, legacy_snapshot_root,
    read_snapshots, snapshot_root,
};
use crate::replay::continuation::ReplayContinuation;
use crate::replay::mark_received;
use crate::replay::onchain::{OnchainReplay, Seeded, load_packets};
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::segments::Segments;
use anyhow::{Context, Result, bail};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use std::path::{Path, PathBuf};

struct PoolReplay<P: ClmmProtocol> {
    market: P::Market,
}

impl<P: ClmmProtocol> OnchainReplay for PoolReplay<P> {
    type Row = P::Row;
    type Snapshot = P::Snapshot;
    type Book = PoolBook;
    /// Block, then the log's index within it: unique per row.
    type Position = (u64, u64);
    type Log = (i64, i64);

    const VENUE: &'static str = P::VENUE;

    fn incremental_root(&self, root: &Path) -> PathBuf {
        incremental_root::<P>(root, &self.market)
    }

    fn incremental_roots(&self, root: &Path) -> Vec<PathBuf> {
        let mut roots = vec![incremental_root::<P>(root, &self.market)];
        if self.market.chain_id() == monte_venues::clmm::MONAD_CHAIN_ID {
            roots.push(legacy_incremental_root::<P>(root, &self.market));
        }
        roots
    }

    fn read_rows<'s>(&self, segments: &'s mut Segments, path: &Path) -> Result<&'s [P::Row]> {
        segments
            .rows(path)
            .with_context(|| format!("invalid {} event row", P::VENUE))
    }

    fn newest_snapshot(&self, root: &Path, target_ns: i64) -> Result<Option<P::Snapshot>> {
        let mut best = crate::onchain::files::newest_snapshot_at_or_before(
            &snapshot_root::<P>(root, &self.market),
            target_ns,
            read_snapshots::<P>,
            P::snapshot_timestamp_ns,
        )?;
        if self.market.chain_id() == monte_venues::clmm::MONAD_CHAIN_ID {
            let legacy = crate::onchain::files::newest_snapshot_at_or_before(
                &legacy_snapshot_root::<P>(root, &self.market),
                target_ns,
                read_snapshots::<P>,
                P::snapshot_timestamp_ns,
            )?;
            if let Some(candidate) = legacy {
                let replace = best.as_ref().is_none_or(|current| {
                    P::snapshot_timestamp_ns(&candidate) > P::snapshot_timestamp_ns(current)
                });
                if replace {
                    best = Some(candidate);
                }
            }
        }
        Ok(best)
    }

    fn seed(&self, snapshot: P::Snapshot) -> Result<Seeded<PoolBook, Self::Position>> {
        let book = PoolBook::new(self.market.clmm(), P::from_snapshot(&snapshot)?)?;
        let timestamp_ns = P::snapshot_timestamp_ns(&snapshot);
        Ok(Seeded {
            snapshot: MarketDataUpdate::recorder_book_snapshot(
                book.book_snapshot(u64::try_from(timestamp_ns)?),
            ),
            book,
            timestamp_ns,
            received_ns: P::snapshot_received_timestamp_ns(&snapshot),
            // The snapshot already reflects every event through its block.
            position: (u64::try_from(P::snapshot_block(&snapshot))?, u64::MAX),
        })
    }

    /// With no snapshot there is no pool to apply events to: refused when
    /// any event needs applying (see [`Self::apply`]).
    fn empty_book(&self) -> PoolBook {
        PoolBook::new(self.market.clmm(), PoolState::empty()).expect("an empty pool draws")
    }

    fn row_timestamp_ns(row: &P::Row) -> i64 {
        P::row_timestamp_ns(row)
    }

    fn row_received_timestamp_ns(row: &P::Row) -> Option<i64> {
        P::row_received_timestamp_ns(row)
    }

    fn row_position(row: &P::Row) -> Self::Position {
        (P::row_block(row) as u64, P::row_log_index(row) as u64)
    }

    fn row_log(row: &P::Row) -> Self::Log {
        (P::row_block(row), P::row_log_index(row))
    }

    fn apply(book: &mut PoolBook, row: P::Row) -> Result<Vec<MarketDataUpdate>> {
        if book.pool().is_empty() {
            bail!(
                "{} has no snapshot at or before its events: a pool cannot replay from nothing",
                book.market().instrument
            );
        }
        let (event, ctx) = P::from_row(&row)?;
        book.apply(&P::change(&event)?, &ctx)
    }

    fn refresh_on_continue(
        &self,
        root: &Path,
        book: &mut PoolBook,
        last_position: &mut Option<Self::Position>,
        start_ns: i64,
    ) -> Result<Option<MarketDataPacket>> {
        if !P::HAS_DYNAMIC_FEES {
            return Ok(None);
        }
        let Some(last_pos) = *last_position else {
            return Ok(None);
        };
        let Some(snapshot) = self.newest_snapshot(root, start_ns)? else {
            return Ok(None);
        };
        let snap_block = u64::try_from(P::snapshot_block(&snapshot))?;
        if (snap_block, u64::MAX) <= last_pos {
            return Ok(None);
        }
        let snap_state = P::from_snapshot(&snapshot)?;
        if snap_state.unstaked_fee_pips != book.pool().unstaked_fee_pips {
            book.set_unstaked_fee_pips(snap_state.unstaked_fee_pips);
        }
        if snap_state.dynamic_fee_pips != book.pool().dynamic_fee_pips {
            let snap_ts = P::snapshot_timestamp_ns(&snapshot);
            let emit_ts = u64::try_from(snap_ts.max(start_ns))?;
            if let Some(update) =
                book.set_dynamic_fee_pips(snap_state.dynamic_fee_pips, emit_ts, snap_block)?
            {
                let mut updates = vec![update];
                let received_ns = P::snapshot_received_timestamp_ns(&snapshot);
                mark_received(&mut updates, received_ns.map(|ns| ns.max(start_ns)));
                return Ok(Some(MarketDataPacket::new(updates)));
            }
        }
        Ok(None)
    }
}

pub(crate) fn instrument_chain_segment(instrument: &InstrumentId) -> Option<&str> {
    let mut parts = instrument.as_str().split('.');
    let _venue = parts.next()?;
    let chain = parts.next()?;
    let symbol = parts.next()?;
    if symbol.is_empty() || parts.next().is_some() || chain.parse::<u64>().is_err() {
        return None;
    }
    Some(chain)
}

/// The pool `instrument` names, from its market directory's newest segment
/// header. Checks `<root_dir>/<chain_id>/incremental/` first, then (for Monad)
/// falls back to the legacy `<root_dir>/incremental/` layout.
fn market<P: ClmmProtocol>(root: &Path, instrument: &InstrumentId) -> Result<P::Market> {
    let venue = P::VENUE;
    let venue_root = root.join(P::ROOT_DIR);
    let mut searched = Vec::new();
    let chain = instrument_chain_segment(instrument);
    if let Some(chain) = chain {
        let scoped = venue_root.join(chain).join("incremental");
        if let Some((_, recorded)) =
            recorded_market::<P::Definition, serde_json::Value>(&scoped, instrument.as_str())?
        {
            return match recorded {
                RecordedMarket::Definition(definition) => P::market(&definition),
                RecordedMarket::Legacy(_) => {
                    bail!(
                        "{venue} {instrument} has a sidecar, but every {venue} segment has a header"
                    )
                }
            };
        }
        searched.push(scoped.display().to_string());
    }
    if chain.is_none() || chain == Some("143") {
        let legacy = venue_root.join("incremental");
        if let Some((_, recorded)) =
            recorded_market::<P::Definition, serde_json::Value>(&legacy, instrument.as_str())?
        {
            return match recorded {
                RecordedMarket::Definition(definition) => P::market(&definition),
                RecordedMarket::Legacy(_) => {
                    bail!(
                        "{venue} {instrument} has a sidecar, but every {venue} segment has a header"
                    )
                }
            };
        }
        searched.push(legacy.display().to_string());
    }
    bail!(
        "no {venue} pool recorded under {} for instrument {instrument}",
        searched.join(" or ")
    )
}

/// The packets `instrument`'s pool replays over `start_ns..end_ns`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn load_pool_packets<P: ClmmProtocol>(
    root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] profile: Option<&mut crate::replay::HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    let venue = PoolReplay::<P> {
        market: market::<P>(root, instrument)?,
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
