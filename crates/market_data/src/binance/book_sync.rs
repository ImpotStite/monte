//! Sequencing for a Binance diff-depth book.
//!
//! Binance's diff-depth stream (`<symbol>@depth@100ms`) sends absolute level
//! quantities, and a REST depth snapshot seeds the book they apply to. The
//! rules for joining the two are Binance's "How to manage a local order book
//! correctly", which differ by market:
//!
//! - Spot: drop diffs with `u <= lastUpdateId`; every later diff must start at
//!   or before the previous `u` plus one (`U <= previous u + 1`).
//! - USD-M: drop diffs with `u < lastUpdateId`; the first diff applied must
//!   bridge the snapshot (`U <= lastUpdateId <= u`), and every later one must
//!   name the previous diff's `u` as its `pu`. A diff ending exactly at
//!   `lastUpdateId` is already in the snapshot.
//!
//! [`BookSync`] holds diffs until a snapshot bridges them, then checks each
//! later diff against the one before. A diff that breaks the sequence means a
//! message was lost: the book is discarded, the diff buffered, and a fresh
//! snapshot requested. Nothing is applied to a book known to be wrong.
//!
//! This follows NautilusTrader's Binance adapter (`crates/adapters/binance/
//! src/book/sync.rs`), written afresh here from the rules above.

use std::collections::VecDeque;

/// Diffs held while a book waits for its snapshot. At 100 ms a diff, this is
/// over a quarter of an hour; a snapshot that takes longer is refetched
/// anyway, since the oldest diffs it would need are gone.
const MAX_BUFFERED_DIFFS: usize = 10_000;

/// The Binance rule linking consecutive diffs of one book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DepthSequencing {
    /// Each diff continues at `U <= previous u + 1`.
    Spot,
    /// The first diff bridges the snapshot, then each links through
    /// `pu == previous u`.
    Usdm,
}

/// One diff's update ids, and what to emit once it applies.
#[derive(Clone, Debug)]
pub(crate) struct DepthDiff<T> {
    /// `U`.
    pub first_update_id: i64,
    /// `u`.
    pub final_update_id: i64,
    /// `pu`, which only USD-M sends.
    pub previous_final_update_id: Option<i64>,
    pub value: T,
}

/// What became of a diff.
#[derive(Debug)]
pub(crate) enum DiffOutcome<T> {
    /// The diff continues the book: apply it.
    Apply(T),
    /// The book already holds the diff.
    Skip,
    /// The book has no snapshot yet, so the diff waits for one.
    /// `request_snapshot` is true when no snapshot has been asked for yet.
    Buffered { request_snapshot: bool },
    /// The diff does not continue the book: a message was lost. The book is
    /// gone until a snapshot bridges the diffs from here on.
    Gap { request_snapshot: bool },
}

/// Why a snapshot could not seed the book.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SnapshotRejection {
    /// No snapshot was asked for: the book is already in sync.
    NotAwaited,
    /// The snapshot is too old for the buffered diffs: fetch another.
    DoesNotBridge { last_update_id: i64, diff: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Position {
    /// The last update id the book holds.
    last_update_id: i64,
    /// Whether a USD-M diff has bridged the snapshot yet.
    linked: bool,
    /// Historical snapshots can be exact end-of-diff book images whose next
    /// diff continues via `pu == last_update_id` rather than spanning it.
    accepts_pu_bridge: bool,
}

enum Verdict {
    Accept,
    Suppress,
    Recover,
}

impl DepthSequencing {
    /// Judge `diff` against the book at `position`, advancing it past a diff
    /// that applies or that bridges a USD-M snapshot.
    fn validate<T>(self, position: &mut Position, diff: &DepthDiff<T>) -> Verdict {
        let last = position.last_update_id;
        match self {
            Self::Spot => {
                if diff.final_update_id <= last {
                    return Verdict::Suppress;
                }
                if diff.first_update_id > last.saturating_add(1) {
                    return Verdict::Recover;
                }
            }
            Self::Usdm if position.linked => {
                if diff.previous_final_update_id != Some(last) {
                    return Verdict::Recover;
                }
            }
            Self::Usdm => {
                if diff.final_update_id < last {
                    return Verdict::Suppress;
                }
                if position.accepts_pu_bridge && diff.previous_final_update_id == Some(last) {
                    position.linked = true;
                    position.last_update_id = diff.final_update_id;
                    return Verdict::Accept;
                }
                if diff.first_update_id > last {
                    return Verdict::Recover;
                }
                position.linked = true;
                // The snapshot already holds the diff that ends at its id.
                if diff.final_update_id == last {
                    return Verdict::Suppress;
                }
            }
        }
        position.last_update_id = diff.final_update_id;
        Verdict::Accept
    }
}

/// One market's diff-depth sequencing.
pub(crate) struct BookSync<T> {
    sequencing: DepthSequencing,
    /// Where the book is, once a snapshot seeded it.
    position: Option<Position>,
    /// Diffs waiting for a snapshot.
    buffer: VecDeque<DepthDiff<T>>,
    /// Whether a snapshot has been asked for and not yet accepted.
    awaiting_snapshot: bool,
}

impl<T> BookSync<T> {
    pub(crate) fn new(sequencing: DepthSequencing) -> Self {
        Self {
            sequencing,
            position: None,
            buffer: VecDeque::new(),
            awaiting_snapshot: false,
        }
    }

    /// Forget the book and its held diffs: the next diff waits for a snapshot.
    pub(crate) fn reset(&mut self) {
        *self = Self::new(self.sequencing);
    }

    /// The last update id the book holds, once it is in sync.
    pub(crate) fn last_update_id(&self) -> Option<i64> {
        self.position.map(|position| position.last_update_id)
    }

    /// The last diff waiting for a snapshot, before the bridge is known.
    pub(crate) fn last_buffered_update_id(&self) -> Option<i64> {
        self.buffer.back().map(|diff| diff.final_update_id)
    }

    /// A USD-M snapshot alone cannot establish continuity until a diff spans it.
    pub(crate) fn linked(&self) -> bool {
        self.position.is_some_and(|position| position.linked)
    }

    /// Whether the book waits for a snapshot it has asked for.
    pub(crate) fn awaiting_snapshot(&self) -> bool {
        self.awaiting_snapshot
    }

    /// Read-only lookahead: whether applying a diff with these IDs would break
    /// continuity against the current seeded position.
    pub(crate) fn would_gap(
        &self,
        first_update_id: i64,
        final_update_id: i64,
        previous_final_update_id: Option<i64>,
    ) -> bool {
        let Some(position) = self.position else {
            return false;
        };
        let last = position.last_update_id;
        match self.sequencing {
            DepthSequencing::Spot => {
                final_update_id > last && first_update_id > last.saturating_add(1)
            }
            DepthSequencing::Usdm if position.linked => {
                final_update_id != last && previous_final_update_id != Some(last)
            }
            DepthSequencing::Usdm => {
                if final_update_id < last {
                    return false;
                }
                if position.accepts_pu_bridge && previous_final_update_id == Some(last) {
                    return false;
                }
                first_update_id > last
            }
        }
    }

    pub(crate) fn handle_diff(&mut self, diff: DepthDiff<T>) -> DiffOutcome<T> {
        let Some(position) = self.position.as_mut() else {
            self.push(diff);
            return DiffOutcome::Buffered {
                request_snapshot: self.claim_snapshot(),
            };
        };
        match self.sequencing.validate(position, &diff) {
            Verdict::Accept => DiffOutcome::Apply(diff.value),
            Verdict::Suppress => DiffOutcome::Skip,
            Verdict::Recover => {
                self.position = None;
                self.buffer.clear();
                self.push(diff);
                DiffOutcome::Gap {
                    request_snapshot: self.claim_snapshot(),
                }
            }
        }
    }

    /// Seed directly from a historical snapshot at `last_update_id`. The next
    /// diff may link either by `pu == last_update_id` (an exact end-of-diff
    /// image) or by `U <= last_update_id <= u` (a REST snapshot).
    pub(crate) fn seed_snapshot(&mut self, last_update_id: i64) {
        self.position = Some(Position {
            last_update_id,
            linked: false,
            accepts_pu_bridge: true,
        });
        self.buffer.clear();
        self.awaiting_snapshot = false;
    }

    /// Seed the book from a snapshot at `last_update_id`, returning the
    /// buffered diffs that follow it, in order, to apply after it. A snapshot
    /// that does not bridge the buffer leaves everything as it was, still
    /// awaiting a snapshot.
    pub(crate) fn accept_snapshot(
        &mut self,
        last_update_id: i64,
    ) -> Result<Vec<T>, SnapshotRejection> {
        if !self.awaiting_snapshot {
            return Err(SnapshotRejection::NotAwaited);
        }
        let mut position = Position {
            last_update_id,
            linked: false,
            accepts_pu_bridge: false,
        };
        let mut accepted = Vec::new();
        for (index, diff) in self.buffer.iter().enumerate() {
            match self.sequencing.validate(&mut position, diff) {
                Verdict::Accept => accepted.push(index),
                Verdict::Suppress => {}
                Verdict::Recover => {
                    return Err(SnapshotRejection::DoesNotBridge {
                        last_update_id,
                        diff: format!(
                            "U={} u={} pu={:?}",
                            diff.first_update_id,
                            diff.final_update_id,
                            diff.previous_final_update_id
                        ),
                    });
                }
            }
        }
        self.position = Some(position);
        self.awaiting_snapshot = false;
        let buffer = std::mem::take(&mut self.buffer);
        let mut accepted = accepted.into_iter().peekable();
        Ok(buffer
            .into_iter()
            .enumerate()
            .filter_map(|(index, diff)| accepted.next_if_eq(&index).map(|_| diff.value))
            .collect())
    }

    fn push(&mut self, diff: DepthDiff<T>) {
        if self.buffer.len() == MAX_BUFFERED_DIFFS {
            self.buffer.pop_front();
        }
        self.buffer.push_back(diff);
    }

    /// Mark a snapshot as asked for, returning whether it was not already.
    fn claim_snapshot(&mut self) -> bool {
        !std::mem::replace(&mut self.awaiting_snapshot, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spot(first: i64, last: i64) -> DepthDiff<i64> {
        DepthDiff {
            first_update_id: first,
            final_update_id: last,
            previous_final_update_id: None,
            value: last,
        }
    }

    fn usdm(first: i64, last: i64, previous: i64) -> DepthDiff<i64> {
        DepthDiff {
            first_update_id: first,
            final_update_id: last,
            previous_final_update_id: Some(previous),
            value: last,
        }
    }

    /// A book seeded at `last_update_id` with nothing buffered past it.
    fn synced(sequencing: DepthSequencing, last_update_id: i64) -> BookSync<i64> {
        let mut sync = BookSync::new(sequencing);
        let diff = match sequencing {
            DepthSequencing::Spot => spot(last_update_id, last_update_id),
            DepthSequencing::Usdm => usdm(last_update_id, last_update_id, last_update_id - 1),
        };
        assert!(matches!(
            sync.handle_diff(diff),
            DiffOutcome::Buffered {
                request_snapshot: true
            }
        ));
        assert_eq!(sync.accept_snapshot(last_update_id), Ok(vec![]));
        sync
    }

    fn applied(outcome: DiffOutcome<i64>) -> Option<i64> {
        match outcome {
            DiffOutcome::Apply(value) => Some(value),
            _ => None,
        }
    }

    #[test]
    fn diffs_wait_for_a_snapshot_and_ask_for_one_once() {
        let mut sync = BookSync::new(DepthSequencing::Spot);
        assert!(matches!(
            sync.handle_diff(spot(1, 5)),
            DiffOutcome::Buffered {
                request_snapshot: true
            }
        ));
        assert!(matches!(
            sync.handle_diff(spot(6, 9)),
            DiffOutcome::Buffered {
                request_snapshot: false
            }
        ));
        assert_eq!(sync.last_update_id(), None);
    }

    #[test]
    fn spot_snapshot_drops_the_diffs_it_holds_and_replays_the_rest() {
        let mut sync = BookSync::new(DepthSequencing::Spot);
        for diff in [spot(1, 5), spot(6, 9), spot(10, 14), spot(15, 20)] {
            sync.handle_diff(diff);
        }
        // `lastUpdateId` 12 falls inside 10..=14: that diff and the next apply.
        assert_eq!(sync.accept_snapshot(12), Ok(vec![14, 20]));
        assert_eq!(sync.last_update_id(), Some(20));
        // The snapshot ending exactly at a diff's `u` drops that diff.
        let mut sync = BookSync::new(DepthSequencing::Spot);
        for diff in [spot(1, 5), spot(6, 9), spot(10, 14)] {
            sync.handle_diff(diff);
        }
        assert_eq!(sync.accept_snapshot(9), Ok(vec![14]));
    }

    #[test]
    fn spot_snapshot_older_than_the_buffer_is_rejected() {
        let mut sync = BookSync::new(DepthSequencing::Spot);
        sync.handle_diff(spot(10, 14));
        // Binance: if `lastUpdateId` is below the first buffered `U`, fetch
        // again. 8 + 1 < 10 leaves update 9 unaccounted for.
        assert!(matches!(
            sync.accept_snapshot(8),
            Err(SnapshotRejection::DoesNotBridge {
                last_update_id: 8,
                ..
            })
        ));
        // The buffer is kept for the next snapshot.
        assert_eq!(sync.accept_snapshot(9), Ok(vec![14]));
    }

    #[test]
    fn spot_snapshot_newer_than_the_buffer_waits_for_the_next_diff() {
        let mut sync = BookSync::new(DepthSequencing::Spot);
        sync.handle_diff(spot(1, 5));
        assert_eq!(sync.accept_snapshot(30), Ok(vec![]));
        assert_eq!(applied(sync.handle_diff(spot(20, 25))), None);
        assert_eq!(applied(sync.handle_diff(spot(26, 40))), Some(40));
    }

    #[test]
    fn spot_diffs_apply_while_they_continue_the_book() {
        let mut sync = synced(DepthSequencing::Spot, 100);
        assert_eq!(applied(sync.handle_diff(spot(101, 110))), Some(110));
        // Overlapping the book is allowed: `U <= last + 1`.
        assert_eq!(applied(sync.handle_diff(spot(105, 120))), Some(120));
        // Already held.
        assert!(matches!(
            sync.handle_diff(spot(115, 120)),
            DiffOutcome::Skip
        ));
        assert_eq!(sync.last_update_id(), Some(120));
    }

    #[test]
    fn spot_gap_discards_the_book_and_buffers_the_diff() {
        let mut sync = synced(DepthSequencing::Spot, 100);
        assert!(matches!(
            sync.handle_diff(spot(102, 110)),
            DiffOutcome::Gap {
                request_snapshot: true
            }
        ));
        assert_eq!(sync.last_update_id(), None);
        // Later diffs wait with it, and no second snapshot is asked for.
        assert!(matches!(
            sync.handle_diff(spot(111, 115)),
            DiffOutcome::Buffered {
                request_snapshot: false
            }
        ));
        assert_eq!(sync.accept_snapshot(108), Ok(vec![110, 115]));
    }

    #[test]
    fn usdm_snapshot_bridges_on_the_diff_that_spans_it() {
        let mut sync = BookSync::new(DepthSequencing::Usdm);
        for diff in [
            usdm(1, 5, 0),
            usdm(6, 9, 5),
            usdm(10, 14, 9),
            usdm(15, 20, 14),
        ] {
            sync.handle_diff(diff);
        }
        assert_eq!(sync.accept_snapshot(12), Ok(vec![14, 20]));
        assert_eq!(sync.last_update_id(), Some(20));
        // Linked now, so the next diff must name 20 as its `pu`.
        assert_eq!(applied(sync.handle_diff(usdm(21, 25, 20))), Some(25));
    }

    #[test]
    fn usdm_diff_ending_at_the_snapshot_is_already_in_it() {
        let mut sync = BookSync::new(DepthSequencing::Usdm);
        for diff in [usdm(6, 9, 5), usdm(10, 14, 9)] {
            sync.handle_diff(diff);
        }
        assert_eq!(sync.accept_snapshot(9), Ok(vec![14]));
        // The `u == lastUpdateId` diff still links: the next one must follow it.
        let mut sync = BookSync::new(DepthSequencing::Usdm);
        sync.handle_diff(usdm(6, 9, 5));
        assert_eq!(sync.accept_snapshot(9), Ok(vec![]));
        assert_eq!(applied(sync.handle_diff(usdm(10, 14, 9))), Some(14));
    }

    #[test]
    fn usdm_snapshot_older_than_the_buffer_is_rejected() {
        let mut sync = BookSync::new(DepthSequencing::Usdm);
        sync.handle_diff(usdm(10, 14, 9));
        assert!(matches!(
            sync.accept_snapshot(8),
            Err(SnapshotRejection::DoesNotBridge { .. })
        ));
    }

    #[test]
    fn usdm_snapshot_newer_than_the_buffer_must_be_bridged_by_a_later_diff() {
        let mut sync = BookSync::new(DepthSequencing::Usdm);
        sync.handle_diff(usdm(1, 5, 0));
        assert_eq!(sync.accept_snapshot(30), Ok(vec![]));
        // Still before the snapshot.
        assert!(matches!(
            sync.handle_diff(usdm(6, 20, 5)),
            DiffOutcome::Skip
        ));
        // Spans it.
        assert_eq!(applied(sync.handle_diff(usdm(21, 35, 20))), Some(35));
        assert_eq!(applied(sync.handle_diff(usdm(36, 40, 35))), Some(40));
    }

    #[test]
    fn usdm_snapshot_never_bridged_is_a_gap() {
        let mut sync = BookSync::new(DepthSequencing::Usdm);
        sync.handle_diff(usdm(1, 5, 0));
        assert_eq!(sync.accept_snapshot(30), Ok(vec![]));
        // Starts after the snapshot: updates 31..=32 are missing.
        assert!(matches!(
            sync.handle_diff(usdm(33, 40, 32)),
            DiffOutcome::Gap {
                request_snapshot: true
            }
        ));
    }

    #[test]
    fn usdm_broken_previous_id_is_a_gap() {
        let mut sync = synced(DepthSequencing::Usdm, 100);
        assert_eq!(applied(sync.handle_diff(usdm(100, 110, 99))), None);
        let mut sync = BookSync::new(DepthSequencing::Usdm);
        sync.handle_diff(usdm(95, 105, 94));
        assert_eq!(sync.accept_snapshot(100), Ok(vec![105]));
        assert_eq!(applied(sync.handle_diff(usdm(106, 110, 105))), Some(110));
        assert!(matches!(
            sync.handle_diff(usdm(115, 120, 114)),
            DiffOutcome::Gap {
                request_snapshot: true
            }
        ));
        assert_eq!(sync.last_update_id(), None);
    }

    #[test]
    fn snapshot_nobody_asked_for_is_ignored() {
        let mut sync = synced(DepthSequencing::Spot, 100);
        assert_eq!(
            sync.accept_snapshot(200),
            Err(SnapshotRejection::NotAwaited)
        );
        assert_eq!(sync.last_update_id(), Some(100));
    }

    #[test]
    fn buffer_keeps_the_newest_diffs() {
        let mut sync = BookSync::new(DepthSequencing::Spot);
        for id in 1..=(MAX_BUFFERED_DIFFS as i64 + 5) {
            sync.handle_diff(spot(id, id));
        }
        // The first five are gone, so a snapshot at 3 cannot bridge.
        assert!(sync.accept_snapshot(3).is_err());
        let replayed = sync.accept_snapshot(5).unwrap();
        assert_eq!(replayed.first(), Some(&6));
        assert_eq!(replayed.len(), MAX_BUFFERED_DIFFS);
    }
}
