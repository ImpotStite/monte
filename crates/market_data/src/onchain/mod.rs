//! Shared recording pipeline for on-chain venues.
//!
//! The [`engine`] owns everything that is the same for every venue: following
//! finalized blocks, fetching and ordering logs, one immutable file per market
//! per UTC window (`SEGMENT_SECONDS`), a book snapshot every minute, the
//! checkpoint that makes restarts exactly-once, the segment spool, and the live
//! stream. A venue plugs in through [`OnchainVenue`]: which logs to fetch,
//! how a block's logs change its book, and how to snapshot or seed that book.
//! [`speculative`] publishes a second live stream channel from proposed
//! blocks, with the same venue, to a book of its own.
pub(crate) mod engine;
pub(crate) mod event_stream;
pub(crate) mod files;
pub(crate) mod live;
#[cfg(any(test, feature = "mip16-backfill"))]
pub(crate) mod mip16;
pub(crate) mod proposed_logs;
pub(crate) mod resolve;
pub(crate) mod run;
pub(crate) mod source;
pub(crate) mod speculative;
#[cfg(test)]
pub(crate) mod test_chain;
pub(crate) mod window_writer;

use crate::evm_rpc::{EvmRpcClient, RpcLog};
use monte_engine::MarketDataUpdate;
use anyhow::Result;
use apache_avro::{Schema, types::Value as AvroValue};
use serde_json::Value as JsonValue;
use std::path::Path;

/// The incremental row field holding when the recorder received the row's
/// block. Every on-chain venue's incremental schema ends with it.
pub(crate) const RECEIVED_TIMESTAMP_FIELD: &str = "receivedTimestampNs";

/// The receive-time field of a row whose block was not received live: a
/// backfill, a catch-up, or a window re-fetched after a restart. A venue
/// builds its rows with it so they match the schema on their own; the engine
/// stamps it on the rows of blocks it receives live.
pub(crate) fn unreceived_field() -> (String, AvroValue) {
    (
        RECEIVED_TIMESTAMP_FIELD.to_owned(),
        AvroValue::Union(0, Box::new(AvroValue::Null)),
    )
}

/// Only blocks this recent are verified against chain state: a backfill's
/// blocks are older than the state most RPC providers keep.
const VERIFY_MAX_AGE_NS: i64 = 10 * 60 * 1_000_000_000;

/// Whether `block` is recent enough for a window-boundary [`OnchainVenue::verify`].
pub(crate) fn block_is_recent_for_verify(block: &BlockRef) -> bool {
    let Ok(elapsed) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
        return false;
    };
    let Ok(now_ns) = i64::try_from(elapsed.as_nanos()) else {
        return false;
    };
    now_ns.saturating_sub(block.timestamp_ns) <= VERIFY_MAX_AGE_NS
}

/// A block's number, hash, and timestamp.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct BlockRef {
    pub number: u64,
    pub hash: String,
    pub timestamp_ns: i64,
}

/// One market's place in the archive.
#[derive(Clone, Debug)]
pub(crate) struct MarketKey {
    /// Directory name under each dataset, for example the market address.
    pub dir: String,
    /// Instrument id, for example `CRYSTAL.MONUSDC`.
    pub instrument: String,
    /// Symbol used for the live NATS subject, for example `MONUSDC`.
    pub symbol: String,
    /// The market's definition as JSON, for a venue that resolves its own
    /// markets: every segment's header carries it as `market_definition`.
    pub definition: Option<String>,
}

/// An Avro dataset: its directory name and row schema.
#[derive(Clone, Copy)]
pub(crate) struct DatasetSpec {
    pub name: &'static str,
    pub schema: &'static Schema,
}

/// Where a venue's archive lives.
#[derive(Clone, Copy)]
pub(crate) struct Datasets {
    /// Directory under `MARKET_DATA_ROOT`, for example `crystal`.
    pub root_dir: &'static str,
    pub incremental: DatasetSpec,
    pub snapshot: DatasetSpec,
}

/// What applying one block produced, by market index.
#[derive(Default)]
pub(crate) struct BlockOutput {
    /// Incremental Avro rows, in chain order.
    pub rows: Vec<(usize, AvroValue)>,
    /// Normalized updates for the live feed.
    pub live: Vec<(usize, MarketDataUpdate)>,
}

/// The block a recovered book is valid as of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SeedBlock {
    /// The snapshot recorded the block it was taken at.
    At(u64),
    /// The snapshot predates `snapshotBlockNumber`, so the book is readable
    /// but there is no honest way to say where to resume it from. Guessing
    /// from the newest event each market happened to see is what let a quiet
    /// market drag the resume point back and hand record an empty book.
    Unknown,
}

/// A recovered book, and the number of the block each market's part of it is
/// valid as of. The engine fetches those blocks' headers, so a venue never
/// synthesises one.
///
/// Markets recover independently: each from its own newest snapshot, which
/// for a run that stopped partway through publishing a window leaves some a
/// window ahead of others. Recording resumes after `at`, the oldest; the
/// engine holds each market in `ahead` back until it passes that market's own
/// block, so no market's book sees a block twice.
pub(crate) struct Seed<S> {
    /// The block the furthest-behind market's book is valid as of.
    pub at: SeedBlock,
    pub state: S,
    /// Markets whose book is valid as of a block after `at`, by index into
    /// [`OnchainVenue::markets`], with that block.
    pub ahead: Vec<(usize, u64)>,
}

impl<S> Seed<S> {
    /// Every market's book valid as of the same block.
    pub(crate) fn at(at: SeedBlock, state: S) -> Self {
        Self {
            at,
            state,
            ahead: Vec::new(),
        }
    }

    /// Books recovered market by market, with the block each is valid as of
    /// in market order: `None` for a market with nothing to recover, which
    /// starts empty after `at` like a market that joined later. `None` when
    /// no market recovered anything. A market whose block is unknown makes
    /// the whole seed unknown, since its book cannot be placed in the chain.
    pub(crate) fn per_market(state: S, blocks: &[Option<SeedBlock>]) -> Option<Self> {
        let mut known = Vec::with_capacity(blocks.len());
        for (market, block) in blocks.iter().enumerate() {
            match block {
                Some(SeedBlock::At(block)) => known.push((market, *block)),
                Some(SeedBlock::Unknown) => return Some(Self::at(SeedBlock::Unknown, state)),
                None => {}
            }
        }
        let at = known.iter().map(|(_, block)| *block).min()?;
        Some(Self {
            at: SeedBlock::At(at),
            state,
            ahead: known.into_iter().filter(|(_, block)| *block > at).collect(),
        })
    }
}

/// The markets whose events a block must not change, because each one's
/// recovered book already holds that block (see [`Seed::ahead`]). Empty
/// outside the catch-up after a restart.
#[derive(Debug, Default)]
pub(crate) struct HeldMarkets {
    /// By index into [`OnchainVenue::markets`].
    held: Vec<bool>,
}

impl HeldMarkets {
    pub(crate) fn new(held: Vec<bool>) -> Self {
        Self { held }
    }

    pub(crate) fn contains(&self, market: usize) -> bool {
        self.held.get(market).copied().unwrap_or(false)
    }
}

/// What window-boundary [`OnchainVenue::verify`] changed on the venue's books.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct VerifyOutcome {
    /// Normalized book updates produced by verification (e.g. dynamic fee repricing).
    pub updates: Vec<(usize, MarketDataUpdate)>,
    /// Whether verification changed any market state (fee refresh or chain repair).
    pub state_changed: bool,
}

/// Which block a venue should recover its book as of.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SeedTarget<'a> {
    /// Bounded backfill: recover as of this exact block (`START_BLOCK - 1`).
    At(&'a BlockRef),
    /// Follow mode: resume as late as the archive reaches; if nothing is
    /// archived yet, a venue that seeds from chain state seeds as of this
    /// block (`start - 1`, where `start` is `START_BLOCK` or the finalized
    /// head), or as of the finalized head if that is earlier.
    ResumeOr(&'a BlockRef),
}

impl<'a> SeedTarget<'a> {
    /// The block to recover as of when seeding directly (bounded backfill) or
    /// starting fresh on an empty archive.
    pub(crate) fn block(self) -> &'a BlockRef {
        match self {
            Self::At(at) | Self::ResumeOr(at) => at,
        }
    }

    /// The block to read chain state at when nothing is archived:
    /// [`Self::block`], or the finalized head when that is not final yet.
    /// State read at a block that is later reorganized away would stay in the
    /// book, because recording applies only finalized blocks' logs. The engine
    /// replays from an earlier seed up to `start`.
    pub(crate) async fn finalized_block_number(self, rpc: &EvmRpcClient) -> Result<u64> {
        let (finalized, _) = rpc.finalized_head().await?;
        Ok(self.block().number.min(finalized))
    }
}

/// The venue-specific half of the pipeline.
pub(crate) trait OnchainVenue {
    /// Every market's book at a block boundary. Cloned when the proposed
    /// channel starts over from the finalized book (see [`speculative`]).
    type State: Clone;

    /// Exchange name for the live feed, for example `CRYSTAL`.
    fn exchange(&self) -> &'static str;
    fn market_type(&self) -> &'static str;
    /// Both schemas must have a nullable `receivedTimestampNs`
    /// ([`RECEIVED_TIMESTAMP_FIELD`]): the engine sets it on every row, to
    /// when the block, or a snapshot's last block, was received live, else
    /// null.
    fn datasets(&self) -> Datasets;
    /// Optional archive subdirectory under `datasets().root_dir` (e.g., chain
    /// ID for multi-chain CLMM recorders: `univ3/<chain_id>/...`). Also scopes
    /// the archive writer lock via `archive_lock::claim_category`. `None` uses
    /// `datasets().root_dir` directly and claims the whole venue.
    fn archive_category(&self) -> Option<String> {
        None
    }
    /// Root directory under `root` holding this venue's `incremental`/`snapshot`
    /// streams (`<root>/<root_dir>/<category>` when categorized, else `<root>/<root_dir>`).
    fn archive_root(&self, root: &Path) -> std::path::PathBuf {
        let venue_root = root.join(self.datasets().root_dir);
        match self.archive_category() {
            Some(category) => venue_root.join(category),
            None => venue_root,
        }
    }
    /// Optional legacy archive root to check alongside `archive_root` when
    /// resuming or announcing unspooled files after an in-place layout upgrade.
    fn legacy_archive_root(&self, _root: &Path) -> Option<std::path::PathBuf> {
        None
    }
    fn markets(&self) -> &[MarketKey];
    /// `eth_getLogs` filter objects, without the block range.
    fn log_filters(&self) -> Vec<JsonValue>;

    /// A book with no resting orders, used when there is nothing to recover.
    fn empty_state(&self) -> Self::State;

    /// Recover the book, and say which block it is valid as of.
    ///
    /// [`SeedTarget::At`] asks for the block to recover as of in a bounded
    /// backfill. [`SeedTarget::ResumeOr`] asks for the latest the venue's
    /// archive reaches in follow mode, falling back to the given block
    /// (`start - 1`) for venues that seed from chain state when nothing is
    /// archived yet.
    /// A venue recovers from the chain if it can read its book there, else
    /// from its own archive under `root`: the newest snapshot at or before the
    /// target, with the archived increments after it replayed forward.
    /// `None` when there is nothing to recover, and recording starts empty.
    async fn seed(&self, root: &Path, target: SeedTarget<'_>)
    -> Result<Option<Seed<Self::State>>>;

    /// Apply one block's logs, in chain order, to the book. A market in
    /// `held` must be left as it is, with no rows or live updates: its book
    /// already holds this block. Every other market's events apply as usual.
    fn apply_block(
        &mut self,
        state: &mut Self::State,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput>;

    /// Apply one block's logs to the book for live updates only, skipping
    /// archive Avro row construction. Used by the proposed channel, which
    /// never writes to the archive.
    fn apply_block_live(
        &mut self,
        state: &mut Self::State,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<Vec<(usize, MarketDataUpdate)>> {
        Ok(self
            .apply_block(state, block, logs, &HeldMarkets::default())?
            .live)
    }

    /// Archive snapshot row of `market`'s book after block `at`, stamped
    /// `timestamp_ns`. `None` declines the snapshot, for a venue that bounds
    /// which timestamps it persists.
    fn snapshot(
        &self,
        state: &Self::State,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>>;

    /// Advance time-dependent books before the first block of a snapshot interval.
    /// Existing subscribers skip recorder snapshots, so publish these changes separately.
    fn live_boundary(
        &self,
        _state: &mut Self::State,
        _timestamp_ns: i64,
        _first_block: u64,
    ) -> Vec<(usize, MarketDataUpdate)> {
        Vec::new()
    }

    /// Live-feed snapshot of `market`'s book, if the venue publishes one.
    fn live_snapshot(
        &self,
        state: &Self::State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate>;

    /// Feed scalars that go with [`Self::live_snapshot`], published after it in
    /// the same packet. Seeded consumers skip the snapshot but keep these.
    fn live_scalars(
        &self,
        _state: &Self::State,
        _market: usize,
        _timestamp_ns: i64,
    ) -> Vec<MarketDataUpdate> {
        Vec::new()
    }

    /// Compare the book with the chain after block `at` and repair drift.
    /// Called once per window, but not while any market is held (see
    /// [`HeldMarkets`]), whose book is ahead of `at`; the default does
    /// nothing.
    ///
    /// The engine bounds each call with a 10 s timeout and logs any timeout or
    /// returned `Err` without stopping recording. Implementations must remain
    /// cancel-safe: do not leave `state` partially mutated across `.await`
    /// points.
    async fn verify(&self, _state: &mut Self::State, _at: &BlockRef) -> Result<VerifyOutcome> {
        Ok(VerifyOutcome::default())
    }

    /// Pick up a market-list change, for example from a config watcher, and
    /// prepare any new market's book as of block `at`. Returns whether
    /// [`Self::markets`] changed.
    ///
    /// Called between blocks, never inside one, so the engine can resize its
    /// per-market buffers at a point where no block is half applied. A market
    /// that joins partway through a window gets a partial first file, like the
    /// first window of a run; a market that leaves keeps its buffered rows
    /// until that window is published, then drops out. The default never
    /// changes the list.
    async fn poll_markets(&mut self, _state: &mut Self::State, _at: &BlockRef) -> Result<bool> {
        Ok(false)
    }
}

#[cfg(test)]
mod verify_recency_tests {
    use super::*;

    fn block_at(timestamp_ns: i64) -> BlockRef {
        BlockRef {
            number: 1,
            hash: format!("0x{:064x}", 1),
            timestamp_ns,
        }
    }

    #[test]
    fn block_is_recent_for_verify_handles_recent_old_and_negative_timestamps() {
        let now_ns = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        assert!(block_is_recent_for_verify(&block_at(now_ns)));
        assert!(!block_is_recent_for_verify(&block_at(
            now_ns - VERIFY_MAX_AGE_NS - 1_000_000_000
        )));
        assert!(!block_is_recent_for_verify(&block_at(i64::MIN)));
    }
}
