//! The replay half every order-by-order on-chain venue shares.
//!
//! They all replay the same way: seed the book from the newest archived
//! snapshot stamped at or before the requested start, then apply the archived
//! records after it in chain order. What differs is the record and snapshot
//! types and what applying one does. What does not differ is the bookkeeping,
//! and that is the part worth having once:
//!
//! - a snapshot is stamped on block time but shows when it was received, so a
//!   segment is enough to start from and never shows a book nobody had yet,
//! - a record the seed snapshot already reflects must not be applied again,
//! - a restart can re-cut a window from the same block, so two files can hold
//!   the same log, and a log's records always publish together,
//! - a windowed (continuation) replay carries the book and the newest applied
//!   position across calls, so each window returns only its new packets.
use super::continuation::ReplayContinuation;
use super::segments::Segments;
use super::{collect_packets, mark_received};
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use anyhow::{Context, Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use std::collections::HashSet;
use std::hash::Hash;
use std::path::{Path, PathBuf};

/// A book seeded from a snapshot, and what that means for the records after it.
pub(crate) struct Seeded<B, P> {
    pub book: B,
    /// Publishes the seeded book before any record is applied.
    pub snapshot: MarketDataUpdate,
    /// When the snapshot is as of. Archive files are read from here, which can
    /// be before the requested start.
    pub timestamp_ns: i64,
    /// When the recorder had received every block in it, if it recorded that.
    pub received_ns: Option<i64>,
    /// Everything at or before this position is already in `book`.
    pub position: P,
}

/// Carried parser state for a windowed replay. One per instrument.
pub(crate) struct OnchainReplayState<B, P> {
    book: Option<B>,
    last_position: Option<P>,
}

impl<B, P> Default for OnchainReplayState<B, P> {
    fn default() -> Self {
        Self {
            book: None,
            last_position: None,
        }
    }
}

/// One venue's market, as replay sees it.
pub(crate) trait OnchainReplay {
    /// One archived incremental record.
    type Row: Clone + Send + 'static;
    /// One archived book snapshot.
    type Snapshot;
    type Book: Send + 'static;
    /// A record's place in the chain. Records apply in this order, and the
    /// seed names the position it already covers.
    ///
    /// It need not be unique per record: Crystal writes several rows for one
    /// batched `OrdersUpdated` and has no per-entry index to tell them apart,
    /// so they all share a position and keep their archived order through a
    /// stable sort. KURU2 carries a record index and so is unique.
    type Position: Copy + Ord + Send + 'static;
    /// Identifies the log a record came from, for dropping a window's repeats.
    type Log: Eq + Hash;

    /// Named when an instrument has no archive.
    const VENUE: &'static str;

    fn incremental_root(&self, root: &Path) -> PathBuf;
    /// All directories holding incremental segments for this instrument (defaults
    /// to `[self.incremental_root(root)]`). Used by Monad CLMM replay to read
    /// seamlessly across legacy depth-3 and chain-scoped depth-4 archives.
    fn incremental_roots(&self, root: &Path) -> Vec<PathBuf> {
        vec![self.incremental_root(root)]
    }
    /// Every record in the segment at `path`, in file order, decoded through
    /// `segments`.
    fn read_rows<'s>(&self, segments: &'s mut Segments, path: &Path) -> Result<&'s [Self::Row]>;
    /// The newest snapshot stamped at or before `target_ns`.
    fn newest_snapshot(&self, root: &Path, target_ns: i64) -> Result<Option<Self::Snapshot>>;

    fn seed(&self, snapshot: Self::Snapshot) -> Result<Seeded<Self::Book, Self::Position>>;
    /// Feed scalars that go with the seeded book, published in its packet.
    fn seed_scalars(_book: &Self::Book, _timestamp_ns: i64) -> Result<Vec<MarketDataUpdate>> {
        Ok(Vec::new())
    }
    fn empty_book(&self) -> Self::Book;

    fn row_timestamp_ns(row: &Self::Row) -> i64;
    /// When the recorder received the row's block, if it recorded that.
    fn row_received_timestamp_ns(row: &Self::Row) -> Option<i64>;
    fn row_position(row: &Self::Row) -> Self::Position;
    fn row_log(row: &Self::Row) -> Self::Log;
    fn apply(book: &mut Self::Book, row: Self::Row) -> Result<Vec<MarketDataUpdate>>;

    /// Refresh out-of-band boundary state (such as Slipstream dynamic fees or
    /// Pendle minute snapshots) when continuing across replay windows. May
    /// advance `last_position` when seeding or refreshing from a snapshot so
    /// events already reflected in that snapshot are never re-applied.
    fn refresh_on_continue(
        &self,
        _root: &Path,
        _book: &mut Self::Book,
        _last_position: &mut Option<Self::Position>,
        _start_ns: i64,
    ) -> Result<Option<MarketDataPacket>> {
        Ok(None)
    }
}

/// The packets `venue` replays over `start_ns..end_ns`.
pub(crate) fn load_packets<V: OnchainReplay>(
    venue: &V,
    root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] mut profile: Option<&mut super::HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    let start = i64::try_from(start_ns)?;
    let end = i64::try_from(end_ns)?;
    let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
    #[cfg(feature = "profiling")]
    let avro_start = super::replay_profile_start(profile.as_deref());

    let mut packets = Vec::new();
    // Used when this replay is not continuous; otherwise the seeded book and
    // chain position carry across windows.
    let mut local = OnchainReplayState::default();
    let mut continuation = continuation;
    let mut transient = Segments::transient();
    let (state, segments): (&mut OnchainReplayState<V::Book, V::Position>, _) =
        match continuation.as_deref_mut() {
            Some(carried) => carried.book_and_segments(),
            None => (&mut local, &mut transient),
        };

    let mut incremental_start = start;
    if !continuing {
        match venue.newest_snapshot(root, start)? {
            Some(snapshot) => {
                let seeded = venue.seed(snapshot)?;
                let mut updates = vec![seeded.snapshot];
                updates.extend(V::seed_scalars(&seeded.book, seeded.timestamp_ns)?);
                mark_received(&mut updates, seeded.received_ns);
                packets.push(MarketDataPacket::new(updates));
                state.book = Some(seeded.book);
                state.last_position = Some(seeded.position);
                incremental_start = incremental_start.min(seeded.timestamp_ns);
            }
            None => state.book = Some(venue.empty_book()),
        }
    }
    let book = state
        .book
        .as_mut()
        .with_context(|| format!("{} replay state was not seeded", V::VENUE))?;
    if continuing
        && let Some(packet) =
            venue.refresh_on_continue(root, book, &mut state.last_position, start)?
    {
        packets.push(packet);
    }

    let roots = venue.incremental_roots(root);
    let mut files = Vec::new();
    for dir in &roots {
        files.extend(discover_avro_files(dir, incremental_start, end)?);
    }
    if roots.len() > 1 {
        files.sort_by_key(|path| {
            crate::avro_files::parse_avro_file_name(path)
                .map(|window| (window.start_ns, window.stop_ns.unwrap_or(i64::MAX)))
                .unwrap_or((i64::MAX, i64::MAX))
        });
    }
    if require_end_coverage && !continuing {
        ensure_partition_covers_end(&roots[0], &files, end, instrument.as_str())?;
    }
    ensure!(
        continuing || !files.is_empty() || state.last_position.is_some(),
        "no {} archive files for {instrument}",
        V::VENUE
    );

    // A restart can re-cut a window from the same block, so two files may hold
    // the same log. A log's records are always published together, so keep
    // each log from the first file that has it.
    let floor = state.last_position;
    segments.retain(&files);
    let mut rows = Vec::new();
    let mut published = HashSet::new();
    for (index, path) in files.iter().enumerate() {
        let file_rows = venue.read_rows(segments, path)?;
        // Only a later file is checked against this file's logs, so the last
        // file's are not collected. A window usually reads one segment, and
        // otherwise every one-minute window would hash every log of its
        // fifteen-minute segment.
        let file_logs: HashSet<V::Log> = match index + 1 < files.len() {
            true => file_rows.iter().map(V::row_log).collect(),
            false => HashSet::new(),
        };
        rows.extend(
            file_rows
                .iter()
                .filter(|row| {
                    !published.contains(&V::row_log(row))
                        && floor.is_none_or(|floor| V::row_position(row) > floor)
                        && V::row_timestamp_ns(row) < end
                })
                .cloned(),
        );
        published.extend(file_logs);
    }
    // Stable, and that matters: a venue whose position is not unique per
    // record relies on this to keep one log's records in archived order.
    rows.sort_by_key(V::row_position);
    if let Some(last) = rows.last() {
        state.last_position = Some(V::row_position(last));
    }
    #[cfg(feature = "profiling")]
    super::record_replay_avro_read(profile.as_deref_mut(), avro_start, rows.len());

    packets.extend(collect_packets(
        rows,
        V::row_timestamp_ns,
        i64::MAX,
        |row| {
            let received_timestamp_ns = V::row_received_timestamp_ns(&row);
            let mut updates = V::apply(book, row)?;
            mark_received(&mut updates, received_timestamp_ns);
            Ok(updates)
        },
        #[cfg(feature = "profiling")]
        profile.as_deref_mut(),
    )?);

    if let Some(state) = continuation {
        state.initialized = true;
    }
    Ok(packets)
}
