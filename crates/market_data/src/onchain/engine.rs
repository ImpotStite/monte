//! The shared recording loop.
//!
//! Blocks are processed in order. Every `SNAPSHOT_SECONDS` boundary (one
//! minute) each market's book is snapshotted as it stood after the last block
//! before the boundary. Every `SEGMENT_SECONDS` boundary (15 minutes) the
//! window's incremental rows and snapshots are published as one immutable file
//! per market and dataset, named `{window_start}_{window_end}` so consecutive
//! files leave no gap, and follow mode checkpoints the book. A restart resumes
//! from that checkpoint and re-fetches the open window, so no row is written
//! twice or lost.
use super::files::{announce_unspooled, published_through, window_on_disk};
use super::live::LiveSink;
use super::source::LogSource;
use super::window_writer::{ClosedWindowFile, WindowWriter, write_window};
use super::{
    BlockRef, HeldMarkets, MarketKey, OnchainVenue, RECEIVED_TIMESTAMP_FIELD, Seed, SeedBlock,
};
use crate::evm_rpc::{RpcLog, parse_hex_u64};
use crate::replay::recorded_markets::MARKET_DEFINITION_KEY;
use anyhow::{Result, bail, ensure};
use apache_avro::{Codec, types::Value as AvroValue};
use std::{collections::BTreeMap, path::Path, time::Duration};

/// How long a window-boundary [`OnchainVenue::verify`] may take before the
/// engine gives up on this window's check and continues recording. Kept well
/// below the 30 s consumer stale-feed threshold so an unresponsive RPC or a
/// heavy chain state cannot stall live feeds.
const VERIFY_DEADLINE: Duration = Duration::from_secs(10);

/// Settings shared by every venue.
pub(crate) struct EngineSettings<'a> {
    pub root: &'a Path,
    /// File window (`SEGMENT_SECONDS`), 900s in production.
    pub segment_ns: i64,
    /// Snapshot interval, one minute.
    pub snapshot_ns: i64,
    /// Blocks per `eth_getLogs` request; the RPC caps the span near 100.
    pub batch: u64,
    pub codec: Codec,
    pub spool: Option<&'a Path>,
    /// Follow mode checkpoints and publishes live updates; bounded runs do
    /// neither.
    pub follow: bool,
    /// Write each closed window on a background thread rather than on the
    /// recording task, so compressing it does not hold up the live stream.
    /// See [`super::window_writer`].
    pub write_in_background: bool,
}

/// One market's buffered rows for the open window.
struct MarketWindow {
    key: MarketKey,
    /// File name start: the window start, or the time the market joined when
    /// it came in partway through the window.
    file_start_ns: i64,
    rows: Vec<AvroValue>,
    snapshots: Vec<AvroValue>,
}

struct Window {
    start_ns: i64,
    /// Buffers keyed by `MarketKey.dir`, the market's archive directory and so
    /// unique within a venue. Keying rather than indexing by position is what
    /// lets the market list change between blocks: a market that leaves the
    /// config keeps its buffer until the window is published, then drops out
    /// when the next window is built from the current list.
    markets: BTreeMap<String, MarketWindow>,
}

pub(crate) struct Engine<V: OnchainVenue> {
    venue: V,
    state: V::State,
    next_block: u64,
    /// Last block applied to `state`.
    last_block: BlockRef,
    window: Window,
    next_boundary_ns: i64,
    /// How far each file series is already on disk, from before a restart:
    /// the end of its newest file, keyed by (dataset name, market dir). The
    /// engine replays earlier windows to rebuild the book, but must not write
    /// a series' window a second time. Tracked per series, not as one
    /// venue-wide mark: a run that stopped partway through publishing a
    /// window leaves some markets' files for it on disk and others missing,
    /// and only the missing ones may be written on the replay.
    published_through: BTreeMap<(&'static str, String), i64>,
    /// Markets recovered as of a later block than the one recording resumed
    /// after, by market dir, with that block: their events are held back
    /// through it (see [`Seed::ahead`]). Keyed by dir so a market-list change
    /// during the catch-up cannot shift them onto another market. Emptied as
    /// recording passes each one.
    ahead: Vec<(String, u64)>,
    /// Unarchived markets seeded at `START_BLOCK - 1` when a bounded backfill
    /// stepped back to an unfinished window boundary for archived markets.
    /// Held through their seed block and opened into the current window once
    /// recording reaches `through + 1`.
    pending_join: Vec<(String, u64)>,
    live: bool,
    /// The last receive time stamped, so the next is later. See
    /// [`Self::receive_now`].
    last_received_ns: i64,
    /// Writes closed windows when `write_in_background` is set.
    writer: Option<WindowWriter>,
    /// Maximum duration a single `venue.verify` call may run.
    verify_deadline: Duration,
    /// Incremented whenever boundary verification modifies book state or fees.
    verify_generation: u64,
}

impl MarketWindow {
    fn new(key: MarketKey, file_start_ns: i64) -> Self {
        Self {
            key,
            file_start_ns,
            rows: Vec::new(),
            snapshots: Vec::new(),
        }
    }
}

/// Opt-in to starting recording from an empty book away from genesis.
pub(crate) const ALLOW_EMPTY_BOOK_START: &str = "ALLOW_EMPTY_BOOK_START";

pub(crate) fn empty_book_start_allowed() -> bool {
    std::env::var(ALLOW_EMPTY_BOOK_START)
        .map(|value| value.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

impl<V: OnchainVenue> Engine<V> {
    /// Resume from the checkpoint in follow mode, or start at `start` from a
    /// seeded (or empty) book.
    /// Recover the book and resume after the block it is valid as of.
    ///
    /// In follow mode that is as late as the venue's archive reaches, so a
    /// restart continues where recording stopped. A bounded backfill recovers as
    /// of the block before `start`, unless `start` falls inside the open window
    /// immediately following the archive's published frontier (for example,
    /// after an earlier bounded run stopped mid-window and left that window
    /// unwritten), in which case it steps back to the last block before that
    /// window so the unfinished window is recorded whole. With nothing to
    /// recover, recording begins at `start` from an empty book.
    pub(crate) async fn open(
        venue: V,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
        start: u64,
    ) -> Result<Self> {
        ensure!(start > 0, "START_BLOCK must be positive");
        Self::announce_unspooled(&venue, settings)?;
        let published_through = Self::published_frontier(&venue, settings)?;
        for end in published_through.values() {
            Self::ensure_window_aligned(&venue, settings, *end)?;
        }
        let exchange = venue.exchange();
        let before = source.block(start - 1).await?;
        let before_window = floor(before.timestamp_ns, settings.segment_ns);
        let (seed_before, resumed_mid_window) = if !settings.follow && before.number > 0 {
            if published_through.values().any(|&end| end == before_window)
                && floor(source.block(start).await?.timestamp_ns, settings.segment_ns)
                    == before_window
            {
                let resumed = last_block_before(source, before.number, before_window).await?;
                eprintln!(
                    "{exchange}: START_BLOCK {start} falls inside the open window starting at \
                     {before_window} after the archived frontier; resuming from block {} to \
                     record the window whole",
                    resumed.number + 1
                );
                (resumed, true)
            } else {
                (before.clone(), false)
            }
        } else {
            (before.clone(), false)
        };
        let archived_markets: Vec<bool> = venue
            .markets()
            .iter()
            .map(|market| {
                published_through
                    .iter()
                    .any(|((_, dir), &end)| dir == &market.dir && end <= before_window)
            })
            .collect();
        let recovered = match (settings.follow, resumed_mid_window) {
            // Live recording resumes as late as the archive allows.
            (true, _) => venue.seed(settings.root, None).await?,
            // A bounded backfill stepping back to an unfinished window boundary
            // seeds archived markets at `seed_before` and newly added markets
            // at `before` (`START_BLOCK - 1`) so pools deployed mid-window still
            // seed at a block where they exist.
            (false, true) => {
                venue
                    .seed_backfill_resume(settings.root, &seed_before, &before, &archived_markets)
                    .await?
            }
            (false, false) => venue.seed(settings.root, Some(&seed_before)).await?,
        };
        let (state, last_block, ahead, pending_join) = match recovered {
            // Resume where the book is actually valid, even when that is
            // behind `start`. Carrying a stale book forward to `start` would
            // miss everything in between, and an empty one is worse: it
            // reports orders resting on chain as absent. Replaying from the
            // snapshot re-derives the gap, and `published_through` keeps
            // files already on disk from being written twice, so blocks
            // that were never recorded get recorded now.
            Some(Seed {
                at: SeedBlock::At(at),
                state,
                ahead,
            }) => {
                if at < seed_before.number {
                    eprintln!(
                        "{exchange}: archive is valid as of block {at}, behind START_BLOCK \
                         {start}; replaying {}..{start} to carry the book forward",
                        at + 1
                    );
                }
                let mut archived_ahead = Vec::new();
                let mut pending_join = Vec::new();
                for (index, through) in ahead {
                    let dir = &venue.markets()[index].dir;
                    let has_any_archive = published_through.keys().any(|(_, d)| d == dir);
                    if resumed_mid_window && through == before.number && !has_any_archive {
                        pending_join.push((dir.clone(), through));
                    } else {
                        archived_ahead.push((index, through));
                    }
                }
                let ahead = Self::ahead_markets(
                    &venue,
                    source,
                    settings,
                    &published_through,
                    archived_ahead,
                )
                .await?;
                (state, source.block(at).await?, ahead, pending_join)
            }
            // The snapshot cannot say which block it is valid as of, so there
            // is no point to replay from. Guessing is what handed record an
            // empty book in the first place.
            Some(Seed {
                at: SeedBlock::Unknown,
                ..
            }) => {
                ensure!(
                    empty_book_start_allowed(),
                    "{exchange}: refusing to start from an empty book: the newest snapshot \
                     predates `snapshotBlockNumber`, so the block it is valid as of is \
                     unknown. An empty book is correct only at genesis; anywhere else it \
                     silently reports orders that rest on chain as absent. Regenerate the \
                     {exchange} archive, or set {ALLOW_EMPTY_BOOK_START}=true to start \
                     empty on purpose."
                );
                eprintln!(
                    "{exchange}: starting from an empty book on request; the newest \
                     snapshot does not say which block it is valid as of"
                );
                (
                    venue.empty_state(),
                    seed_before.clone(),
                    Vec::new(),
                    Vec::new(),
                )
            }
            // Nothing archived at all: at genesis an empty book is the truth.
            None => {
                eprintln!("{exchange}: nothing to recover; starting from an empty book");
                (
                    venue.empty_state(),
                    seed_before.clone(),
                    Vec::new(),
                    Vec::new(),
                )
            }
        };
        let resume = last_block.number + 1;
        let mut engine = Self::new(venue, state, last_block);
        if settings.write_in_background {
            engine.writer = Some(WindowWriter::spawn(
                exchange,
                settings.codec,
                settings.spool.map(Path::to_path_buf),
            )?);
        }
        engine.published_through = published_through;
        engine.ahead = ahead;
        engine.pending_join = pending_join;
        let first = source.block(resume).await?;
        let window_start = floor(first.timestamp_ns, settings.segment_ns);
        let file_start = match engine.last_block.timestamp_ns < window_start {
            true => window_start,
            false => first.timestamp_ns,
        };
        engine.window = engine.window_at(window_start, file_start);
        for (dir, _) in &engine.pending_join {
            engine.window.markets.remove(dir);
        }
        engine.boundary(settings, file_start)?;
        Ok(engine)
    }

    fn new(venue: V, state: V::State, last_block: BlockRef) -> Self {
        Self {
            venue,
            state,
            next_block: last_block.number + 1,
            last_block,
            window: Window {
                start_ns: 0,
                markets: BTreeMap::new(),
            },
            next_boundary_ns: 0,
            published_through: BTreeMap::new(),
            ahead: Vec::new(),
            pending_join: Vec::new(),
            live: false,
            last_received_ns: 0,
            writer: None,
            verify_deadline: VERIFY_DEADLINE,
            verify_generation: 0,
        }
    }

    /// Monotonic counter bumped whenever boundary `verify` changes state or fees.
    pub(crate) fn verify_generation(&self) -> u64 {
        self.verify_generation
    }

    #[cfg(test)]
    pub(crate) fn set_verify_deadline(&mut self, deadline: Duration) {
        self.verify_deadline = deadline;
    }

    /// An empty window holding a buffer for every market configured now.
    /// Restore and announce the window files an earlier run published but
    /// could not announce, so they count as published below.
    fn announce_unspooled(venue: &V, settings: &EngineSettings<'_>) -> Result<()> {
        let datasets = venue.datasets();
        let mut roots = vec![venue.archive_root(settings.root)];
        if let Some(legacy) = venue.legacy_archive_root(settings.root) {
            roots.push(legacy);
        }
        for root in roots {
            for market in venue.markets() {
                for dataset in [datasets.incremental, datasets.snapshot] {
                    let dir = root.join(dataset.name).join(&market.dir);
                    let restored = announce_unspooled(&dir, settings.spool)?;
                    if restored > 0 {
                        eprintln!(
                            "{}: announced {restored} {} files an earlier run could not",
                            dir.display(),
                            dataset.name
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// The end of the newest window already written for each market and
    /// dataset that has one. Each series resumes publishing at its own end.
    fn published_frontier(
        venue: &V,
        settings: &EngineSettings<'_>,
    ) -> Result<BTreeMap<(&'static str, String), i64>> {
        let datasets = venue.datasets();
        let mut roots = vec![venue.archive_root(settings.root)];
        if let Some(legacy) = venue.legacy_archive_root(settings.root) {
            roots.push(legacy);
        }
        let mut frontier: BTreeMap<(&'static str, String), i64> = BTreeMap::new();
        for root in roots {
            for market in venue.markets() {
                for dataset in [datasets.incremental, datasets.snapshot] {
                    let dir = root.join(dataset.name).join(&market.dir);
                    if let Some(end) = published_through(&dir)? {
                        frontier
                            .entry((dataset.name, market.dir.clone()))
                            .and_modify(|prev| *prev = (*prev).max(end))
                            .or_insert(end);
                    }
                }
            }
        }
        Ok(frontier)
    }

    /// Name the markets a seed recovered ahead of where recording resumes, and
    /// check each can be held back safely. Holding a market leaves its rows
    /// for the held blocks unbuilt, which is right only because they are
    /// already on disk: every held block must lie in a window the market has
    /// published in both datasets. Its snapshot there was written after its
    /// incremental file, so this holds for an archive the engine wrote; one
    /// edited by hand may not, and is refused rather than given an
    /// incomplete window.
    async fn ahead_markets(
        venue: &V,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
        published_through: &BTreeMap<(&'static str, String), i64>,
        ahead: Vec<(usize, u64)>,
    ) -> Result<Vec<(String, u64)>> {
        let datasets = venue.datasets();
        let mut named = Vec::with_capacity(ahead.len());
        for (index, through) in ahead {
            let market = &venue.markets()[index];
            let block = source.block(through).await?;
            let window_end = floor(block.timestamp_ns, settings.segment_ns) + settings.segment_ns;
            for dataset in [datasets.incremental, datasets.snapshot] {
                let end = published_through.get(&(dataset.name, market.dir.clone()));
                ensure!(
                    end.is_some_and(|end| *end >= window_end),
                    "{}: market {} was recovered as of block {through}, but its {} files end \
                     at {}, before that block's window ends at {window_end}. Its rows for the \
                     blocks up to {through} would never be written. Remove its files from \
                     that window on and restart.",
                    venue.exchange(),
                    market.dir,
                    dataset.name,
                    end.map_or("nothing".to_owned(), i64::to_string),
                );
            }
            eprintln!(
                "{}: market {} is recovered as of block {through}; holding its events \
                 until then",
                venue.exchange(),
                market.dir
            );
            named.push((market.dir.clone(), through));
        }
        Ok(named)
    }

    /// The markets whose events `block` must not change: those recovered as
    /// of `block` or later. Forgets each market once recording is past it.
    fn held_at(&mut self, block: u64) -> HeldMarkets {
        self.ahead.retain(|(_, through)| *through >= block);
        if self.ahead.is_empty() && self.pending_join.is_empty() {
            return HeldMarkets::default();
        }
        HeldMarkets::new(
            self.venue
                .markets()
                .iter()
                .map(|key| {
                    self.ahead.iter().any(|(dir, _)| *dir == key.dir)
                        || self.pending_join.iter().any(|(dir, _)| *dir == key.dir)
                })
                .collect(),
        )
    }

    /// Open window buffers and seed snapshots for any newly-added markets
    /// whose seed block has now been reached.
    async fn activate_pending_joins(
        &mut self,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
    ) -> Result<()> {
        if !self
            .pending_join
            .iter()
            .any(|(_, through)| *through < self.next_block)
        {
            return Ok(());
        }
        let join_block = source.block(self.next_block).await?;
        let join_ns = join_block.timestamp_ns;
        let received_ns = self.live.then(|| self.last_received_ns.max(join_ns));
        let mut joined = Vec::new();
        self.pending_join.retain(|(dir, through)| {
            if *through < self.next_block {
                joined.push(dir.clone());
                false
            } else {
                true
            }
        });
        let boundary_will_snapshot =
            join_ns >= self.next_boundary_ns && join_ns.rem_euclid(settings.snapshot_ns) == 0;
        for index in 0..self.venue.markets().len() {
            let key = self.venue.markets()[index].clone();
            if !joined.iter().any(|dir| dir == &key.dir) {
                continue;
            }
            let buffered = self
                .window
                .markets
                .entry(key.dir.clone())
                .or_insert_with(|| MarketWindow::new(key, join_ns));
            // If `join_ns` lands on a minute boundary that the boundary loop
            // below will visit before applying `join_block`, let it take this
            // opening snapshot once.
            if !boundary_will_snapshot
                && let Some(mut row) =
                    self.venue
                        .snapshot(&self.state, index, &self.last_block, join_ns)?
            {
                set_received_timestamp(&mut row, received_ns)?;
                buffered.snapshots.push(row);
            }
        }
        Ok(())
    }

    /// Whether the open window is already on disk for `dataset` of `market_dir`.
    fn already_published(&self, dataset: &'static str, market_dir: &str) -> bool {
        let key = (dataset, market_dir.to_owned());
        window_on_disk(&self.published_through, self.window.start_ns, &key)
    }

    /// Wait until every window handed to the background writer is on disk.
    pub(crate) fn wait_for_writes(&mut self) -> Result<()> {
        match &mut self.writer {
            Some(writer) => writer.wait(),
            None => Ok(()),
        }
    }

    /// Refuse an archive whose newest files end partway through a window, as
    /// a bounded run that stopped mid-window used to leave it. That window
    /// starts before the frontier, so it would be replayed and never written,
    /// losing everything after the frontier up to the window end.
    fn ensure_window_aligned(venue: &V, settings: &EngineSettings<'_>, end: i64) -> Result<()> {
        if end.rem_euclid(settings.segment_ns) == 0 {
            return Ok(());
        }
        let window_start = floor(end, settings.segment_ns);
        bail!(
            "{exchange}: the newest files under {root} end at {end}, partway through the \
             window {window_start}..{window_end}. Recording would skip the rest of that \
             window. Remove the files named `*_{end}.avro` (and their segment index rows, \
             if they are not uploaded yet), then restart: the window is re-recorded as one \
             file from the snapshot before it.",
            exchange = venue.exchange(),
            root = venue.archive_root(settings.root).display(),
            window_end = window_start + settings.segment_ns,
        )
    }

    fn window_at(&self, start_ns: i64, file_start_ns: i64) -> Window {
        let markets = self
            .venue
            .markets()
            .iter()
            .map(|key| {
                (
                    key.dir.clone(),
                    MarketWindow::new(key.clone(), file_start_ns),
                )
            })
            .collect();
        Window { start_ns, markets }
    }

    /// Give any market that joined since the last check a buffer, starting its
    /// first file at `at_ns`. Returns their indices in the current list. A
    /// market that left keeps its buffer so the open window still publishes.
    fn sync_markets(&mut self, at_ns: i64) -> Vec<usize> {
        // A market that joins before the window's first block is processed
        // still covers the whole window, as in `open`.
        let file_start_ns = at_ns.max(self.window.start_ns);
        let mut added = Vec::new();
        for (index, key) in self.venue.markets().iter().enumerate() {
            if !self.window.markets.contains_key(&key.dir)
                && !self.pending_join.iter().any(|(dir, _)| dir == &key.dir)
            {
                self.window.markets.insert(
                    key.dir.clone(),
                    MarketWindow::new(key.clone(), file_start_ns),
                );
                added.push(index);
            }
        }
        added
    }

    pub(crate) fn next_block(&self) -> u64 {
        self.next_block
    }

    /// The last block applied to the book.
    pub(crate) fn last_block(&self) -> &BlockRef {
        &self.last_block
    }

    /// The book as of [`Self::last_block`], which the proposed channel
    /// starts from.
    pub(crate) fn state(&self) -> &V::State {
        &self.state
    }

    pub(crate) fn venue(&self) -> &V {
        &self.venue
    }

    /// The proposed channel applies proposed blocks with the same venue,
    /// between the blocks this engine applies, to a book of its own.
    pub(crate) fn venue_mut(&mut self) -> &mut V {
        &mut self.venue
    }

    /// Start publishing to the live feed, beginning with a snapshot of every
    /// market. Called once follow mode has caught up, so a restart's re-fetch
    /// of the open window is never republished.
    pub(crate) fn start_live(&mut self, sink: &mut impl LiveSink) {
        self.live = true;
        // The books so far are caught up on, not received block by block, so
        // they count as received now.
        self.receive_now();
        let at = self.last_block.timestamp_ns;
        // No subscribers yet. Only the refreshed seed is needed.
        self.venue
            .live_boundary(&mut self.state, at, self.last_block.number);
        self.publish_live_snapshots(sink, at);
    }

    /// Record through block `end` (inclusive).
    pub(crate) async fn record_to(
        &mut self,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
        sink: &mut impl LiveSink,
        end: u64,
    ) -> Result<()> {
        let mut filters = self.venue.log_filters();
        while self.next_block <= end {
            // A window the background writer failed to write stops recording
            // here, as a failed inline write would have.
            if let Some(writer) = &mut self.writer {
                writer.check()?;
            }
            // Between blocks is the only safe point to change the market list:
            // no block is half applied, so a new market's rows start at a block
            // boundary and the filters match what is about to be fetched.
            let at = self.last_block.clone();
            if self.venue.poll_markets(&mut self.state, &at).await? {
                filters = self.venue.log_filters();
                let added = self.sync_markets(at.timestamp_ns);
                if self.live {
                    for index in added {
                        self.publish_live_snapshot(sink, index, at.timestamp_ns);
                    }
                }
            }
            self.activate_pending_joins(source, settings).await?;
            let batch_cap = end.min(self.next_block + source.batch_blocks(settings.batch) - 1);
            let next_join = self
                .pending_join
                .iter()
                .map(|(_, through)| *through)
                .min();
            let (from, to) = (
                self.next_block,
                next_join.map_or(batch_cap, |through| batch_cap.min(through)),
            );
            // Warm the headers this batch will ask for (e.g., boundary
            // search) so they cost one request rather than one each.
            source.prefetch_blocks(from, to).await?;
            let mut blocks = group_by_block(source.logs(&filters, from, to).await?);
            let to_block = source.block(to).await?;
            let mut lo = from;
            while self.next_boundary_ns <= to_block.timestamp_ns {
                let boundary =
                    first_block_at_or_after(source, lo, to, self.next_boundary_ns).await?;
                let later = blocks.split_off(&boundary);
                self.apply(source, sink, std::mem::replace(&mut blocks, later))
                    .await?;
                self.last_block = source.block(boundary - 1).await?;
                if self.next_boundary_ns == self.window.start_ns + settings.segment_ns {
                    // Verify before publishing: the window's rows are already
                    // buffered, so a repair cannot change them, but it must
                    // reach the checkpoint that `publish_window` writes.
                    // A held market's book is ahead of this block, so no
                    // check is meaningful until every market has caught up.
                    let applied = self.last_block.number;
                    self.ahead.retain(|(_, through)| *through > applied);
                    if self.ahead.is_empty() && self.pending_join.is_empty() {
                        match tokio::time::timeout(
                            self.verify_deadline,
                            self.venue.verify(&mut self.state, &self.last_block),
                        )
                        .await
                        {
                            Ok(Ok(outcome)) => {
                                if outcome.state_changed {
                                    self.verify_generation += 1;
                                }
                                // A repair is received once made, not with the
                                // block it follows, so the snapshot below must
                                // not show it sooner.
                                let received_ns = (self.live
                                    && (outcome.state_changed || !outcome.updates.is_empty()))
                                .then(|| self.receive_now());
                                if let Some(received_ns) = received_ns {
                                    let mut by_market: BTreeMap<usize, Vec<_>> = BTreeMap::new();
                                    for (index, update) in outcome.updates {
                                        by_market.entry(index).or_default().push(update);
                                    }
                                    let block_number = self.last_block.number;
                                    let timestamp_ns = self.last_block.timestamp_ns;
                                    let (exchange, kind) =
                                        (self.venue.exchange(), self.venue.market_type());
                                    for (index, updates) in by_market {
                                        let market = &self.venue.markets()[index];
                                        sink.publish_block(
                                            block_number,
                                            exchange,
                                            kind,
                                            market,
                                            timestamp_ns,
                                            received_ns,
                                            updates,
                                        );
                                    }
                                }
                            }
                            Ok(Err(error)) => eprintln!(
                                "{}: verify after block {} failed: {error:#}",
                                self.venue.exchange(),
                                self.last_block.number
                            ),
                            Err(_) => eprintln!(
                                "{}: verify after block {} timed out after {:?}; skipping",
                                self.venue.exchange(),
                                self.last_block.number,
                                self.verify_deadline
                            ),
                        }
                    }
                    self.publish_window(settings, self.next_boundary_ns)?;
                    let start = self.next_boundary_ns;
                    self.window = self.window_at(start, start);
                }
                let boundary_ns = self.next_boundary_ns;
                self.boundary(settings, boundary_ns)?;
                if self.live {
                    // Associate time decay with the incoming block so the proposed
                    // channel can compare or forward it even when that block has no logs.
                    for (index, update) in
                        self.venue
                            .live_boundary(&mut self.state, boundary_ns, boundary)
                    {
                        let received_ns = self.receive_now();
                        sink.publish_block(
                            boundary,
                            self.venue.exchange(),
                            self.venue.market_type(),
                            &self.venue.markets()[index],
                            boundary_ns,
                            received_ns,
                            vec![update],
                        );
                    }
                    self.publish_live_snapshots(sink, boundary_ns);
                }
                lo = boundary;
            }
            self.apply(source, sink, blocks).await?;
            self.last_block = to_block;
            self.next_block = to + 1;
        }
        Ok(())
    }

    /// End a bounded run: publish the open window if the run closed it, that
    /// is if the last applied block was the window's last. A window the run
    /// stopped partway through is left unwritten. Writing it would end its file
    /// mid-window, and the next run, live or bounded, would then skip the whole
    /// window as already published and lose the rest of it. Left alone, the
    /// next run re-records it whole from the snapshot before it.
    pub(crate) async fn finish(
        &mut self,
        source: &impl LogSource,
        settings: &EngineSettings<'_>,
    ) -> Result<()> {
        let window_end = self.window.start_ns + settings.segment_ns;
        let next = source.block(self.last_block.number + 1).await;
        if matches!(next, Ok(next) if next.timestamp_ns >= window_end) {
            self.publish_window(settings, window_end)?;
            return self.wait_for_writes();
        }
        let datasets = self.venue.datasets();
        let unwritten = self.window.markets.keys().any(|dir| {
            [datasets.incremental, datasets.snapshot]
                .iter()
                .any(|dataset| !self.already_published(dataset.name, dir))
        });
        if unwritten {
            eprintln!(
                "{}: block {} does not close the window {}..{window_end}; leaving it \
                 unwritten for the next run to record whole",
                self.venue.exchange(),
                self.last_block.number,
                self.window.start_ns
            );
        }
        Ok(())
    }

    /// Snapshot every market at `timestamp_ns` into the open window and
    /// schedule the next snapshot.
    fn boundary(&mut self, settings: &EngineSettings<'_>, timestamp_ns: i64) -> Result<()> {
        // When a live consumer had everything in these books: replay must not
        // show one sooner. Not before the minute itself, for a quiet chain.
        let received_ns = self.live.then(|| self.last_received_ns.max(timestamp_ns));
        for index in 0..self.venue.markets().len() {
            let dir = &self.venue.markets()[index].dir;
            if self.pending_join.iter().any(|(pending, _)| pending == dir) {
                continue;
            }
            if self
                .window
                .markets
                .get(dir)
                .is_some_and(|buffered| timestamp_ns < buffered.file_start_ns)
            {
                continue;
            }
            let Some(mut row) =
                self.venue
                    .snapshot(&self.state, index, &self.last_block, timestamp_ns)?
            else {
                continue;
            };
            set_received_timestamp(&mut row, received_ns)?;
            let Self { venue, window, .. } = self;
            let key = &venue.markets()[index];
            window
                .markets
                .entry(key.dir.clone())
                .or_insert_with(|| MarketWindow::new(key.clone(), timestamp_ns))
                .snapshots
                .push(row);
        }
        self.next_boundary_ns = floor(timestamp_ns, settings.snapshot_ns) + settings.snapshot_ns;
        Ok(())
    }

    fn publish_live_snapshots(&mut self, sink: &mut impl LiveSink, at: i64) {
        for index in 0..self.venue.markets().len() {
            self.publish_live_snapshot(sink, index, at);
        }
    }

    /// Publish one market's full book, so a consumer can start from it.
    fn publish_live_snapshot(&mut self, sink: &mut impl LiveSink, index: usize, at: i64) {
        if let Some(update) = self.venue.live_snapshot(&self.state, index, at) {
            let mut updates = vec![update];
            updates.extend(self.venue.live_scalars(&self.state, index, at));
            let received_ns = self.receive_now();
            sink.publish(
                self.venue.exchange(),
                self.venue.market_type(),
                &self.venue.markets()[index],
                at,
                received_ns,
                updates,
            );
        }
    }

    /// The time a block, or snapshot, is received: now, as the engine applies
    /// it straight after fetching it, but always later than the last, so
    /// every block a run receives replays as its own packet and a feed never
    /// steps back, even if the wall clock does.
    fn receive_now(&mut self) -> i64 {
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
        self.last_received_ns = now.max(self.last_received_ns + 1);
        self.last_received_ns
    }

    async fn apply(
        &mut self,
        source: &impl LogSource,
        sink: &mut impl LiveSink,
        blocks: BTreeMap<u64, Vec<RpcLog>>,
    ) -> Result<()> {
        for (number, logs) in blocks {
            let block = match source
                .cached_block(number)
                .or_else(|| block_ref_from_logs(number, &logs))
            {
                Some(block) => block,
                None => source.block(number).await?,
            };
            let held = self.held_at(number);
            let output = self
                .venue
                .apply_block(&mut self.state, &block, &logs, &held)?;
            // Only a block that goes out live is received: a catch-up or a
            // window re-fetched after a restart keeps its rows' null.
            let received_ns = self.live.then(|| self.receive_now());
            // Publish before buffering the block's rows: stamping and
            // buffering every row is archive work the live feed should not
            // wait on.
            if self.live && !output.live.is_empty() {
                let mut by_market: BTreeMap<usize, Vec<_>> = BTreeMap::new();
                for (index, update) in output.live {
                    by_market.entry(index).or_default().push(update);
                }
                for (index, updates) in by_market {
                    let market = &self.venue.markets()[index];
                    let (exchange, kind) = (self.venue.exchange(), self.venue.market_type());
                    let received_ns = received_ns.expect("a live block is received");
                    sink.publish_block(
                        block.number,
                        exchange,
                        kind,
                        market,
                        block.timestamp_ns,
                        received_ns,
                        updates,
                    );
                }
            }
            let Self { venue, window, .. } = self;
            for (index, mut row) in output.rows {
                set_received_timestamp(&mut row, received_ns)?;
                let key = &venue.markets()[index];
                // Look up before inserting: `entry` would clone the key on
                // every row, and this runs once per archived event. Measured
                // at ~13ns against ~27ns for the entry form.
                match window.markets.get_mut(&key.dir) {
                    Some(buffered) => buffered.rows.push(row),
                    None => {
                        let mut buffered = MarketWindow::new(key.clone(), block.timestamp_ns);
                        buffered.rows.push(row);
                        window.markets.insert(key.dir.clone(), buffered);
                    }
                }
            }
            self.last_block = block;
        }
        Ok(())
    }

    /// Publish the open window's files, then what the venue persists for
    /// it: on the window writer's thread in follow mode, inline otherwise.
    /// The window is replaced or done with once published, so its rows are
    /// moved out rather than copied.
    fn publish_window(&mut self, settings: &EngineSettings<'_>, end_ns: i64) -> Result<()> {
        let datasets = self.venue.datasets();
        let root = self.venue.archive_root(settings.root);
        let window_start = self.window.start_ns;
        let mut closed = Vec::new();
        for buffered in self.window.markets.values_mut() {
            let market = &buffered.key;
            let mut metadata = vec![
                ("exchange", self.venue.exchange().to_string()),
                ("instrument", market.instrument.clone()),
                ("market", market.dir.clone()),
                ("schema_version", "v1".to_string()),
            ];
            if let Some(definition) = &market.definition {
                metadata.push((MARKET_DEFINITION_KEY, definition.clone()));
            }
            for (dataset, rows) in [
                (datasets.incremental, &mut buffered.rows),
                (datasets.snapshot, &mut buffered.snapshots),
            ] {
                let key = (dataset.name, market.dir.clone());
                if window_on_disk(&self.published_through, window_start, &key) {
                    // Replayed to rebuild the book after a restart; this
                    // series already has the window on disk.
                    continue;
                }
                closed.push(ClosedWindowFile {
                    market_dir: root.join(dataset.name).join(&market.dir),
                    start_ns: buffered.file_start_ns,
                    end_ns,
                    schema: dataset.schema,
                    rows: std::mem::take(rows),
                    metadata: metadata.clone(),
                });
            }
        }
        if closed.is_empty() {
            return Ok(());
        }
        match &mut self.writer {
            Some(writer) => writer.submit(closed),
            None => write_window(&closed, settings.codec, settings.spool),
        }
    }
}

/// Stamp a row with when its block, or a snapshot's last block, was received, or
/// null when it was not received live, whatever its venue wrote.
pub(crate) fn set_received_timestamp(row: &mut AvroValue, received_ns: Option<i64>) -> Result<()> {
    let AvroValue::Record(fields) = row else {
        bail!("an archive row must be an Avro record");
    };
    let value = match received_ns {
        Some(received_ns) => AvroValue::Union(1, Box::new(AvroValue::Long(received_ns))),
        None => AvroValue::Union(0, Box::new(AvroValue::Null)),
    };
    match fields
        .iter_mut()
        .rfind(|(name, _)| name == RECEIVED_TIMESTAMP_FIELD)
    {
        Some((_, field)) => *field = value,
        None => fields.push((RECEIVED_TIMESTAMP_FIELD.to_owned(), value)),
    }
    Ok(())
}

fn floor(timestamp_ns: i64, interval_ns: i64) -> i64 {
    timestamp_ns.div_euclid(interval_ns) * interval_ns
}

fn group_by_block(logs: Vec<RpcLog>) -> BTreeMap<u64, Vec<RpcLog>> {
    let mut blocks: BTreeMap<u64, Vec<RpcLog>> = BTreeMap::new();
    for log in logs {
        let number = parse_hex_u64(&log.block_number).unwrap_or(0);
        blocks.entry(number).or_default().push(log);
    }
    blocks
}

/// The block's header fields as carried on its logs, when the RPC includes
/// them, saving a header request.
fn block_ref_from_logs(number: u64, logs: &[RpcLog]) -> Option<BlockRef> {
    let log = logs.first()?;
    let seconds = parse_hex_u64(log.block_timestamp.as_deref()?).ok()?;
    Some(BlockRef {
        number,
        hash: log.block_hash.clone()?,
        timestamp_ns: i64::try_from(seconds).ok()?.checked_mul(1_000_000_000)?,
    })
}

/// First block in `[lo, hi]` stamped at or after `target_ns`; `hi` must be.
async fn first_block_at_or_after(
    source: &impl LogSource,
    mut lo: u64,
    mut hi: u64,
    target_ns: i64,
) -> Result<u64> {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if source.block(mid).await?.timestamp_ns < target_ns {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

/// Last block strictly before `target_ns`, given that block `hi` is at or after
/// `target_ns`. Walks backward in doubling steps, then binary-searches the
/// bracketing range.
async fn last_block_before(
    source: &impl LogSource,
    hi: u64,
    target_ns: i64,
) -> Result<BlockRef> {
    let mut upper = hi;
    let mut step = 1u64;
    let mut lower = hi.saturating_sub(step);
    let mut lower_block = source.block(lower).await?;
    while lower > 0 && lower_block.timestamp_ns >= target_ns {
        upper = lower;
        step = step.saturating_mul(2);
        lower = hi.saturating_sub(step);
        lower_block = source.block(lower).await?;
    }
    ensure!(
        lower_block.timestamp_ns < target_ns,
        "no block before {target_ns} exists at or before block {hi}"
    );
    let first_in_window = first_block_at_or_after(source, lower + 1, upper, target_ns).await?;
    source.block(first_in_window - 1).await
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "engine_bench.rs"]
mod bench;
