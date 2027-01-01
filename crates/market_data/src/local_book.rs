//! The book a diff-depth recorder holds, so it can archive and publish a full
//! image of it every minute: a replay or a live consumer starting mid-stream
//! seeds from the newest image rather than waiting for a REST snapshot that
//! only a gap or a restart fetches.

use crate::level_events::{Level, LevelChange};
use monte_core::Side;
use std::collections::BTreeMap;

/// Aggregate levels by price. Prices are positive and finite, so ordering their
/// IEEE 754 bit patterns orders the prices.
#[derive(Default)]
pub(crate) struct LocalBook {
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
}

impl LocalBook {
    /// Replace the book with a snapshot's levels.
    pub(crate) fn reset(&mut self, bids: &[Level], asks: &[Level]) {
        self.clear();
        for level in bids {
            set_level(&mut self.bids, level.price, level.size);
        }
        for level in asks {
            set_level(&mut self.asks, level.price, level.size);
        }
    }

    pub(crate) fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    /// Apply a diff's absolute quantities; zero removes a level, and removing
    /// one the book does not hold is normal.
    pub(crate) fn apply(&mut self, changes: &[LevelChange]) {
        for change in changes {
            let side = match change.side {
                Side::Buy => &mut self.bids,
                Side::Sell => &mut self.asks,
            };
            set_level(side, change.price, change.size);
        }
    }

    /// Every level, best first on each side, as a venue snapshot lists them.
    pub(crate) fn image(&self) -> (Vec<Level>, Vec<Level>) {
        (
            self.bids.iter().rev().map(level).collect(),
            self.asks.iter().map(level).collect(),
        )
    }

    /// Highest bid price currently in the book, if any.
    pub(crate) fn best_bid(&self) -> Option<f64> {
        self.bids.keys().next_back().copied().map(f64::from_bits)
    }

    /// Lowest ask price currently in the book, if any.
    pub(crate) fn best_ask(&self) -> Option<f64> {
        self.asks.keys().next().copied().map(f64::from_bits)
    }

    /// Aggregate quantity at `price` on `side`, or `0.0` when absent.
    pub(crate) fn size_at(&self, side: Side, price: f64) -> f64 {
        let map = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        map.get(&price.to_bits()).copied().unwrap_or(0.0)
    }

    /// Resting prices strictly better than `price` on `side` (bids `> price`
    /// highest-first, asks `< price` lowest-first).
    pub(crate) fn levels_better_than(&self, side: Side, price: f64) -> Vec<f64> {
        use std::ops::Bound;
        let bits = price.to_bits();
        match side {
            Side::Buy => self
                .bids
                .range((Bound::Excluded(bits), Bound::Unbounded))
                .rev()
                .map(|(k, _)| f64::from_bits(*k))
                .collect(),
            Side::Sell => self
                .asks
                .range((Bound::Unbounded, Bound::Excluded(bits)))
                .map(|(k, _)| f64::from_bits(*k))
                .collect(),
        }
    }
}

fn set_level(side: &mut BTreeMap<u64, f64>, price: f64, size: f64) {
    if size > 0.0 {
        side.insert(price.to_bits(), size);
    } else {
        side.remove(&price.to_bits());
    }
}

fn level((price, size): (&u64, &f64)) -> Level {
    Level {
        price: f64::from_bits(*price),
        size: *size,
    }
}

/// Outcome of applying an OBU incremental update `(first_seq, last_seq)`
/// against `last_update_id`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SequenceCheck {
    /// Update connects contiguously to the previous sequence
    /// (`first_seq <= last_seq_prev + 1 <= last_seq_new`).
    Apply,
    /// Stale or duplicate update (`last_seq_new <= last_seq_prev`); ignore
    /// without resyncing.
    Stale,
    /// Sequence gap (`first_seq > last_seq_prev + 1`); caller must mark
    /// unsynced and resubscribe.
    Gap { expected_next: i64, got_first: i64 },
}

/// Outcome of checking an incremental update `(prev_seq, seq)` where the venue
/// links each delta explicitly to the previous sequence ID (Bitget `pseq`/`seq`,
/// Crypto.com `pu`/`u`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrevSequenceCheck {
    /// Delta connects cleanly (`prev_seq == Some(last_update_id)` and `seq > last_update_id`).
    Apply,
    /// Stale or duplicate delta (`seq <= last_update_id`); ignore without resyncing.
    Stale,
    /// Sequence gap (`prev_seq != Some(last_update_id)`); caller must invalidate and resubscribe.
    Gap {
        expected_prev: i64,
        got_prev: Option<i64>,
    },
}

/// A [`LocalBook`] paired with the latest applied venue sequence ID, shared by
/// OBU recorders (Gate `U`/`u`, KuCoin `O`/`C`, Bitget `pseq`/`seq`, and
/// Crypto.com `pu`/`u`) that verify sequence continuity and archive minute book
/// images.
#[derive(Default)]
pub(crate) struct SequencedLocalBook {
    inner: LocalBook,
    last_update_id: Option<i64>,
}

impl SequencedLocalBook {
    pub(crate) fn is_synced(&self) -> bool {
        self.last_update_id.is_some()
    }

    pub(crate) fn last_update_id(&self) -> Option<i64> {
        self.last_update_id
    }

    /// Clear state after a sequence gap so subsequent incrementals are ignored
    /// until a fresh venue snapshot arrives.
    pub(crate) fn invalidate(&mut self) {
        self.inner.clear();
        self.last_update_id = None;
    }

    /// Replace the book with a full venue snapshot.
    pub(crate) fn reset(&mut self, bids: &[Level], asks: &[Level], update_id: i64) {
        self.inner.reset(bids, asks);
        self.last_update_id = Some(update_id);
    }

    /// Check whether an incremental update `(first_seq, last_seq)` connects to
    /// the current book state.
    #[cfg(test)]
    pub(crate) fn check_sequence(&self, first_seq: i64, last_seq: i64) -> Option<SequenceCheck> {
        let prev = self.last_update_id?;
        if last_seq <= prev {
            return Some(SequenceCheck::Stale);
        }
        let expected_next = prev.saturating_add(1);
        if first_seq > expected_next {
            return Some(SequenceCheck::Gap {
                expected_next,
                got_first: first_seq,
            });
        }
        Some(SequenceCheck::Apply)
    }

    /// Check whether an incremental update `(prev_seq, seq)` connects to the
    /// current book state (`prev_seq == Some(last_update_id)`).
    pub(crate) fn check_prev_sequence(
        &self,
        prev_seq: Option<i64>,
        seq: i64,
    ) -> Option<PrevSequenceCheck> {
        let last = self.last_update_id?;
        if seq <= last {
            return Some(PrevSequenceCheck::Stale);
        }
        match prev_seq {
            Some(p) if p == last => Some(PrevSequenceCheck::Apply),
            got_prev => Some(PrevSequenceCheck::Gap {
                expected_prev: last,
                got_prev,
            }),
        }
    }

    /// Apply incremental level changes and advance `last_update_id`.
    pub(crate) fn apply(&mut self, changes: &[LevelChange], update_id: i64) {
        self.inner.apply(changes);
        self.last_update_id = Some(update_id);
    }

    /// Snapshot the book in canonical order: bids best-first (descending),
    /// asks best-first (ascending).
    pub(crate) fn image(&self) -> (Vec<Level>, Vec<Level>) {
        self.inner.image()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn level(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    #[test]
    fn image_lists_each_side_best_first_after_changes() {
        let mut book = LocalBook::default();
        book.reset(
            &[level(99.0, 1.0), level(100.0, 2.0)],
            &[level(102.0, 1.0), level(101.0, 3.0)],
        );
        book.apply(&[
            LevelChange {
                side: Side::Buy,
                price: 100.5,
                size: 4.0,
            },
            LevelChange {
                side: Side::Buy,
                price: 99.0,
                size: 0.0,
            },
            // Not in the book: removing it is a no-op.
            LevelChange {
                side: Side::Sell,
                price: 150.0,
                size: 0.0,
            },
            LevelChange {
                side: Side::Sell,
                price: 101.0,
                size: 1.5,
            },
        ]);
        let (bids, asks) = book.image();
        assert_eq!(bids, vec![level(100.5, 4.0), level(100.0, 2.0)]);
        assert_eq!(asks, vec![level(101.0, 1.5), level(102.0, 1.0)]);
        assert_eq!(book.best_bid(), Some(100.5));
        assert_eq!(book.best_ask(), Some(101.0));
        book.clear();
        assert_eq!(book.image(), (vec![], vec![]));
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.best_ask(), None);
    }

    #[test]
    fn sequenced_book_reset_apply_and_sequence_checks() {
        let mut book = SequencedLocalBook::default();
        assert!(!book.is_synced());
        assert_eq!(book.check_sequence(10, 12), None);

        book.reset(
            &[level(100.0, 2.0), level(99.5, 5.0)],
            &[level(100.5, 3.0), level(101.0, 4.0)],
            100,
        );
        assert!(book.is_synced());
        assert_eq!(book.check_sequence(99, 100), Some(SequenceCheck::Stale));
        assert_eq!(book.check_sequence(101, 105), Some(SequenceCheck::Apply));
        assert_eq!(
            book.check_sequence(102, 105),
            Some(SequenceCheck::Gap {
                expected_next: 101,
                got_first: 102
            })
        );

        book.apply(
            &[
                LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 0.0,
                },
                LevelChange {
                    side: Side::Buy,
                    price: 99.8,
                    size: 1.5,
                },
                LevelChange {
                    side: Side::Sell,
                    price: 100.5,
                    size: 2.5,
                },
            ],
            105,
        );
        assert_eq!(book.last_update_id(), Some(105));
        let (bids, asks) = book.image();
        assert_eq!(bids, vec![level(99.8, 1.5), level(99.5, 5.0)]);
        assert_eq!(asks, vec![level(100.5, 2.5), level(101.0, 4.0)]);

        book.invalidate();
        assert!(!book.is_synced());
        assert_eq!(book.image(), (vec![], vec![]));
    }

    #[test]
    fn sequenced_book_check_prev_sequence_handles_apply_stale_and_gap() {
        let mut book = SequencedLocalBook::default();
        assert_eq!(book.check_prev_sequence(Some(10), 12), None);

        book.reset(&[level(100.0, 2.0)], &[level(101.0, 3.0)], 100);
        assert_eq!(
            book.check_prev_sequence(Some(99), 100),
            Some(PrevSequenceCheck::Stale)
        );
        assert_eq!(
            book.check_prev_sequence(Some(100), 100),
            Some(PrevSequenceCheck::Stale)
        );
        assert_eq!(
            book.check_prev_sequence(None, 99),
            Some(PrevSequenceCheck::Stale)
        );
        assert_eq!(
            book.check_prev_sequence(Some(100), 105),
            Some(PrevSequenceCheck::Apply)
        );
        assert_eq!(
            book.check_prev_sequence(Some(99), 105),
            Some(PrevSequenceCheck::Gap {
                expected_prev: 100,
                got_prev: Some(99),
            })
        );
        assert_eq!(
            book.check_prev_sequence(Some(102), 105),
            Some(PrevSequenceCheck::Gap {
                expected_prev: 100,
                got_prev: Some(102),
            })
        );
        assert_eq!(
            book.check_prev_sequence(None, 105),
            Some(PrevSequenceCheck::Gap {
                expected_prev: 100,
                got_prev: None,
            })
        );
    }
}
