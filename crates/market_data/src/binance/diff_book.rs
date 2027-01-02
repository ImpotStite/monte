//! Recording a Binance diff-depth book.
//!
//! Each market's canonical diffs (`@depth@100ms` on JSON, `@depth` on Spot SBE)
//! go through [`BookSync`]; what reaches the archive and the live stream is the
//! book as it is in sync, never a diff applied to a book known to be wrong:
//!
//! - a REST snapshot, as a `Snapshot` record, once it bridges the diffs held
//!   for it, followed by those diffs as `L2Update` records. They are stamped
//!   with the time the snapshot was accepted, the moment the book they build
//!   became known, so they replay in one packet after the snapshot. Their own
//!   `E` and `T` are kept. Diffs the snapshot already holds are not archived.
//! - each canonical diff that continues the book, as an `L2Update` record.
//! - on USD-M Futures with `BINANCE_USDM_FAST_DEPTH=true`, `@depth@0ms`
//!   fast diffs that continue or overlap the book are arbitrated ahead of
//!   `@depth@100ms` by update ID (`u`/`pu`); any `@depth@0ms` gap or stall falls back seamlessly to
//!   `@depth@100ms` without clearing the book or requesting a REST snapshot.
//! - after a lost canonical diff, an empty `Snapshot` record: the book is
//!   unknown until the next REST snapshot, and a consumer sees no prices rather
//!   than wrong ones. A lost connection does the same for every market.
//! - every minute while in sync, the recorder's own canonical book as a
//!   `Snapshot` record, so a replay starting mid-stream can seed from the
//!   newest one (`replay::binance`). Its `sourceSequence` is the last canonical
//!   update id it holds.

use super::book_sync::{BookSync, DepthDiff, DepthSequencing, DiffOutcome};
use super::{
    BinanceCategory, BinanceEvent, BinancePayload, BookStream, CategoryApp, VENUE, WsDepth,
    levels_from_ws,
};
use crate::background_avro_writer::WriterQueue;
use crate::binance::depth_snapshot::{SnapshotRequest, SnapshotResult};
use crate::level_events::{Level, LevelChange};
use crate::recorder_common::{next_image_ns, now_timestamp_ns, timestamp_ms_to_ns};
use anyhow::Result;
use monte_core::Side;
use tokio::time::{Duration, Instant};

/// How often retries and minute images are checked. Its own rather than
/// `recorder_common::IMAGE_TICK` because retries share it.
pub(super) const TICK: Duration = Duration::from_millis(100);

/// Tracks USD-M `@depth@0ms` fast-path contiguity relative to canonical
/// `@depth@100ms`. A `@depth@0ms` gap sets `broken = true` and drops further
/// fast diffs until the very next canonical `@depth@100ms` frame re-anchors it.
#[derive(Default)]
struct FastDepthTracker {
    fast_u: Option<i64>,
    broken: bool,
}

impl FastDepthTracker {
    fn on_canonical(&mut self, canonical_u: i64) {
        if self.broken || self.fast_u.is_none_or(|f| canonical_u >= f) {
            self.fast_u = Some(canonical_u);
            self.broken = false;
        }
    }

    fn reset(&mut self) {
        self.fast_u = None;
        self.broken = false;
    }
}

/// Limits how often one market's `@depth@0ms` gaps are logged. A busy market can
/// have several a second. The Kalshi recorder uses it for its own gaps.
#[derive(Default)]
pub(crate) struct FastGapLog {
    unlogged: u64,
    last_logged_ns: Option<i64>,
}

impl FastGapLog {
    const INTERVAL_NS: i64 = 60_000_000_000;

    /// Count a gap at `now_ns`. Returns the gaps since the last log line when
    /// another is due: at the first gap, then at most once a minute.
    pub(crate) fn record(&mut self, now_ns: i64) -> Option<u64> {
        self.unlogged += 1;
        if self
            .last_logged_ns
            .is_some_and(|last| now_ns.saturating_sub(last) < Self::INTERVAL_NS)
        {
            return None;
        }
        self.last_logged_ns = Some(now_ns);
        Some(std::mem::take(&mut self.unlogged))
    }
}

/// One market's diff-depth state.
pub(super) struct DiffBook {
    sync: BookSync<BinanceEvent>,
    fast_depth: FastDepthTracker,
    fast_gap_log: FastGapLog,
    request: SnapshotRequest,
    /// When the next minute image is due, once the book is in sync.
    next_image_ns: Option<i64>,
    /// Receive time of the last venue book message applied to the book.
    last_book_received_ns: Option<i64>,
}

impl DiffBook {
    pub(super) fn for_stream(stream: BookStream, category: BinanceCategory) -> Option<Self> {
        let sequencing = match category {
            BinanceCategory::Spot => DepthSequencing::Spot,
            BinanceCategory::Usdm => DepthSequencing::Usdm,
        };
        (stream == BookStream::Diff).then(|| Self {
            sync: BookSync::new(sequencing),
            fast_depth: FastDepthTracker::default(),
            fast_gap_log: FastGapLog::default(),
            request: SnapshotRequest::default(),
            next_image_ns: None,
            last_book_received_ns: None,
        })
    }

    /// Start over, as before the first diff. A fetch in flight seeds the book
    /// only if it bridges the diffs that arrive from here on.
    fn forget(&mut self) {
        self.sync.reset();
        self.fast_depth.reset();
        self.request.reset_backoff();
        self.next_image_ns = None;
        self.last_book_received_ns = None;
    }
}

impl CategoryApp {
    pub(super) fn handle_depth_diff(
        &mut self,
        symbol: String,
        data: WsDepth<'_>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let (Some(first_update_id), Some(final_update_id)) = (data.update_id, data.final_update_id)
        else {
            anyhow::bail!("{VENUE} {symbol} diff is missing U or u");
        };
        let event_timestamp_ns = data
            .event_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?;
        let timestamp_ns = data
            .transaction_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?
            .or(event_timestamp_ns)
            .unwrap_or(received_timestamp_ns);
        let changes = level_changes(
            levels_from_ws(data.bids, "diff bid")?,
            levels_from_ws(data.asks, "diff ask")?,
        );
        let event = BinanceEvent {
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            category: self.category,
            symbol: symbol.clone(),
            source_sequence: Some(final_update_id),
            first_update_id: Some(first_update_id),
            previous_final_update_id: data.previous_final_update_id,
            st: data.st,
            fast_depth: false,
            payload: BinancePayload::L2Update { changes },
        };
        self.handle_canonical_depth_diff_event(
            symbol,
            first_update_id,
            final_update_id,
            data.previous_final_update_id,
            event,
        )
    }

    /// Arbitrate an unofficial USD-M `@depth@0ms` fast diff alongside canonical
    /// `@depth@100ms`. A frame is emitted when it starts at or before the last
    /// update held and ends after it (`pu <= expected_u < u`). The two streams
    /// split updates at different ids, so frames often overlap a canonical diff;
    /// sizes are absolute, so applying one again is safe. Any gap
    /// (`pu > expected_u`) or stall falls back seamlessly to `@depth@100ms`
    /// without disturbing `BookSync` or requesting a REST snapshot.
    pub(super) fn handle_fast_depth_diff(
        &mut self,
        symbol: String,
        data: WsDepth<'_>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let (Some(market), Some(diff_book)) = (
            self.markets.get_mut(&symbol),
            self.diff_books.get_mut(&symbol),
        ) else {
            return Ok(());
        };
        let Some(canonical_u) = diff_book.sync.last_update_id() else {
            return Ok(());
        };
        if diff_book.fast_depth.broken {
            return Ok(());
        }
        let (Some(first_update_id), Some(final_update_id)) = (data.update_id, data.final_update_id)
        else {
            return Ok(());
        };
        let expected_pu = diff_book.fast_depth.fast_u.unwrap_or(canonical_u);
        if final_update_id <= expected_pu {
            return Ok(());
        }
        if data
            .previous_final_update_id
            .is_none_or(|pu| pu > expected_pu)
        {
            diff_book.fast_depth.broken = true;
            if let Some(gaps) = diff_book.fast_gap_log.record(received_timestamp_ns) {
                eprintln!(
                    "{VENUE} {} {symbol} @depth@0ms gaps={gaps} since last logged (latest \
                     pu={:?}, expected={expected_pu}); each falls back to @depth@100ms until \
                     the next canonical diff",
                    self.category.as_str(),
                    data.previous_final_update_id
                );
            }
            return Ok(());
        }
        diff_book.fast_depth.fast_u = Some(final_update_id);

        let event_timestamp_ns = data
            .event_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?;
        let timestamp_ns = data
            .transaction_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?
            .or(event_timestamp_ns)
            .unwrap_or(received_timestamp_ns);
        let changes = level_changes(
            levels_from_ws(data.bids, "fast diff bid")?,
            levels_from_ws(data.asks, "fast diff ask")?,
        );
        let event = BinanceEvent {
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence: Some(final_update_id),
            first_update_id: Some(first_update_id),
            previous_final_update_id: data.previous_final_update_id,
            st: data.st,
            fast_depth: true,
            payload: BinancePayload::L2Update { changes },
        };
        diff_book.last_book_received_ns = Some(received_timestamp_ns);
        market.append_fast_l2_event(final_update_id, event)
    }

    pub(super) fn handle_canonical_depth_diff_event(
        &mut self,
        symbol: String,
        first_update_id: i64,
        final_update_id: i64,
        previous_final_update_id: Option<i64>,
        event: BinanceEvent,
    ) -> Result<()> {
        let category = self.category;
        let received_timestamp_ns = event.received_timestamp_ns;
        let (Some(market), Some(diff_book)) = (
            self.markets.get_mut(&symbol),
            self.diff_books.get_mut(&symbol),
        ) else {
            return Ok(());
        };
        let request_snapshot = match diff_book.sync.handle_diff(DepthDiff {
            first_update_id,
            final_update_id,
            previous_final_update_id,
            value: event,
        }) {
            DiffOutcome::Apply(event) => {
                diff_book.fast_depth.on_canonical(final_update_id);
                diff_book.last_book_received_ns = Some(event.received_timestamp_ns);
                market.append_event(event)?;
                false
            }
            DiffOutcome::Skip => false,
            DiffOutcome::Buffered { request_snapshot } => request_snapshot,
            DiffOutcome::Gap { request_snapshot } => {
                crate::events::BookGap {
                    venue: "binance",
                    category: Some(category.as_str()),
                    symbol: Some(&symbol),
                    got: Some(first_update_id),
                    ..Default::default()
                }
                .log();
                diff_book.fast_depth.reset();
                diff_book.next_image_ns = None;
                diff_book.last_book_received_ns = None;
                market.append_event(snapshot_event(
                    category,
                    &symbol,
                    received_timestamp_ns,
                    None,
                    None,
                    Vec::new(),
                    Vec::new(),
                ))?;
                request_snapshot
            }
        };
        if request_snapshot && diff_book.request.start() {
            self.fetcher.spawn(symbol);
        }
        Ok(())
    }

    pub(super) fn handle_depth_snapshot(&mut self, result: SnapshotResult) -> Result<()> {
        let category = self.category;
        let SnapshotResult { symbol, snapshot } = result;
        let (Some(market), Some(diff_book)) = (
            self.markets.get_mut(&symbol),
            self.diff_books.get_mut(&symbol),
        ) else {
            return Ok(());
        };
        let Some((snapshot, replay)) = diff_book.request.accept(
            &mut diff_book.sync,
            snapshot,
            VENUE,
            category.as_str(),
            &symbol,
        ) else {
            return Ok(());
        };
        let accepted_ns = now_timestamp_ns()?;
        let event_timestamp_ns = snapshot
            .event_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?;
        let timestamp_ns = snapshot
            .transaction_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?
            .or(event_timestamp_ns);
        let mut event = snapshot_event(
            category,
            &symbol,
            accepted_ns,
            Some(snapshot.last_update_id),
            timestamp_ns,
            snapshot.bids,
            snapshot.asks,
        );
        event.event_timestamp_ns = event_timestamp_ns;
        market.append_event(event)?;
        let replayed = replay.len();
        for mut event in replay {
            event.received_timestamp_ns = accepted_ns;
            market.append_event(event)?;
        }
        if let Some(last_u) = diff_book.sync.last_update_id() {
            diff_book.fast_depth.on_canonical(last_u);
        }
        diff_book.last_book_received_ns = Some(accepted_ns);
        diff_book.next_image_ns = Some(next_image_ns(accepted_ns));
        eprintln!(
            "{VENUE} {} {symbol} book in sync at lastUpdateId={} ({replayed} buffered diffs \
             replayed)",
            category.as_str(),
            snapshot.last_update_id
        );
        Ok(())
    }

    /// Forget the lost connection's books: an empty `Snapshot`, published at
    /// once, for each market, until the new connection seeds it.
    pub(super) fn forget_books(&mut self) -> Result<Vec<WriterQueue>> {
        let received_timestamp_ns = now_timestamp_ns()?;
        for (symbol, market) in &mut self.markets {
            if let Some(diff_book) = self.diff_books.get_mut(symbol) {
                diff_book.forget();
            }
            market.append_event(snapshot_event(
                self.category,
                symbol,
                received_timestamp_ns,
                None,
                None,
                Vec::new(),
                Vec::new(),
            ))?;
        }
        self.flush_live()?;
        Ok(self
            .markets
            .values()
            .map(|market| market.writer.rotation_queue())
            .collect())
    }

    /// Retry depth-snapshot fetches whose backoff has elapsed.
    pub(super) fn retry_due_snapshots(&mut self, now: Instant) {
        for (symbol, diff_book) in &mut self.diff_books {
            if !self.markets.contains_key(symbol) {
                continue;
            }
            if diff_book.sync.awaiting_snapshot() && diff_book.request.retry_due(now) {
                self.fetcher.spawn(symbol.clone());
            }
        }
    }

    /// Write the book image of each diff-depth market whose minute image is due.
    pub(super) fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        let category = self.category;
        for (symbol, diff_book) in &mut self.diff_books {
            let Some(market) = self.markets.get_mut(symbol) else {
                continue;
            };
            let (Some(due_ns), Some(last_update_id), Some(last_received_ns)) = (
                diff_book.next_image_ns,
                diff_book.sync.last_update_id(),
                diff_book.last_book_received_ns,
            ) else {
                continue;
            };
            if now_ns < due_ns {
                continue;
            }
            let (bids, asks) = market.book_state.raw_book_image();
            diff_book.next_image_ns = Some(next_image_ns(now_ns));
            market.append_minute_image(
                snapshot_event(
                    category,
                    symbol,
                    now_ns,
                    Some(last_update_id),
                    None,
                    bids,
                    asks,
                ),
                last_received_ns,
            )?;
        }
        Ok(())
    }
}

/// A `Snapshot` record received at `received_timestamp_ns`.
fn snapshot_event(
    category: BinanceCategory,
    symbol: &str,
    received_timestamp_ns: i64,
    last_update_id: Option<i64>,
    timestamp_ns: Option<i64>,
    bids: Vec<Level>,
    asks: Vec<Level>,
) -> BinanceEvent {
    BinanceEvent {
        timestamp_ns: timestamp_ns.unwrap_or(received_timestamp_ns),
        event_timestamp_ns: None,
        received_timestamp_ns,
        category,
        symbol: symbol.to_string(),
        source_sequence: last_update_id,
        first_update_id: None,
        previous_final_update_id: None,
        st: None,
        fast_depth: false,
        payload: BinancePayload::Snapshot { bids, asks },
    }
}

pub(crate) fn level_changes(bids: Vec<Level>, asks: Vec<Level>) -> Vec<LevelChange> {
    let change = |side| {
        move |level: Level| LevelChange {
            side,
            price: level.price,
            size: level.size,
        }
    };
    bids.into_iter()
        .map(change(Side::Buy))
        .chain(asks.into_iter().map(change(Side::Sell)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_depth_tracker_does_not_rewind_when_ahead_of_canonical() {
        let mut tracker = FastDepthTracker::default();
        tracker.on_canonical(100);
        assert_eq!(tracker.fast_u, Some(100));
        // @depth@0ms advances to 110.
        tracker.fast_u = Some(110);
        // Canonical @depth@100ms arrives at 105 (< 110): must NOT rewind fast_u.
        tracker.on_canonical(105);
        assert_eq!(tracker.fast_u, Some(110));
        assert!(!tracker.broken);
        // After a @depth@0ms gap, canonical @depth@100ms re-anchors even if <= old fast_u.
        tracker.broken = true;
        tracker.on_canonical(108);
        assert_eq!(tracker.fast_u, Some(108));
        assert!(!tracker.broken);
    }

    #[test]
    fn fast_gaps_are_logged_at_most_once_a_minute() {
        let minute = FastGapLog::INTERVAL_NS;
        let mut log = FastGapLog::default();
        assert_eq!(log.record(1), Some(1));
        assert_eq!(log.record(2), None);
        assert_eq!(log.record(minute), None);
        // Counts the two held back as well as this one.
        assert_eq!(log.record(minute + 1), Some(3));
        assert_eq!(log.record(minute + 2), None);
    }

    #[test]
    fn diff_levels_become_bid_then_ask_changes() {
        let changes = level_changes(
            vec![Level {
                price: 99.0,
                size: 0.0,
            }],
            vec![Level {
                price: 101.0,
                size: 2.0,
            }],
        );
        assert_eq!(
            changes,
            vec![
                LevelChange {
                    side: Side::Buy,
                    price: 99.0,
                    size: 0.0
                },
                LevelChange {
                    side: Side::Sell,
                    price: 101.0,
                    size: 2.0
                },
            ]
        );
    }

    #[test]
    fn only_the_diff_stream_keeps_a_book() {
        assert!(DiffBook::for_stream(BookStream::Diff, BinanceCategory::Spot).is_some());
        assert!(DiffBook::for_stream(BookStream::Partial, BinanceCategory::Usdm).is_none());
    }
}
