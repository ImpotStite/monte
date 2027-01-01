//! Pure, deterministic 100 ms `books` + 10 ms `bbo-tbt` merger for OKX.
//!
//! OKX's public `books` channel pushes a 400-level venue snapshot on subscribe
//! followed by incremental level deltas every ~100 ms, while public `bbo-tbt`
//! pushes 1-level top-of-book snapshots every 10 ms in the same per-instrument
//! `seqId` space. [`OkxBookMerger`] overlays fresher `bbo-tbt` updates onto the
//! merged book between `books` updates while maintaining the authoritative
//! `books` state separately so every `books` update with `seqId >= last_bbo_seq`
//! reconciles all touched levels with zero drift.

use crate::bbo_overlay::{PriceKey, reconcile_side};
use crate::level_events::{Level, LevelChange};
use monte_core::Side;
use std::collections::{BTreeMap, HashMap};

/// Freshness tag comparing `books` and `bbo-tbt` updates.
///
/// OKX shares `seqId` across `books` and `bbo-tbt`, so `seqId` is compared
/// whenever both sides carry one, falling back to venue millisecond timestamp
/// `ts_ms` if either omits `seqId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Freshness {
    seq: Option<i64>,
    ts_ms: i64,
}

impl Freshness {
    const MIN: Self = Self {
        seq: Some(i64::MIN),
        ts_ms: i64::MIN,
    };

    /// True if `self` is strictly newer than `other`.
    fn is_newer_than(self, other: Self) -> bool {
        match (self.seq, other.seq) {
            (Some(a), Some(b)) => a > b,
            _ => self.ts_ms > other.ts_ms,
        }
    }

    /// True if `self` is at least as fresh as `other`.
    fn is_at_least(self, other: Self) -> bool {
        !other.is_newer_than(self)
    }
}

/// Outcome of feeding one `books` or `bbo-tbt` message into [`OkxBookMerger`].
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum MergeOutcome {
    /// No book update emitted (e.g. unseeded, stale `bbo-tbt`, or no-op delta).
    None,
    /// Full venue book snapshot from `books`.
    Snapshot { bids: Vec<Level>, asks: Vec<Level> },
    /// Incremental absolute level updates to the merged book.
    L2Update { changes: Vec<LevelChange> },
    /// `books` `prevSeqId` did not match the previous `books` `seqId`. The
    /// merger has reset itself; the caller must emit an empty book snapshot
    /// unseed marker and resubscribe `books` for a fresh venue snapshot.
    SequenceGap { expected: i64, got: i64 },
}

/// Outcome of validating `prevSeqId` continuity on a non-merged incremental
/// channel (`books50-l2-tbt`, `books-l2-tbt`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SeqCheck {
    /// Update is contiguous; apply it normally.
    Ok,
    /// Unseeded (waiting for an initial or post-gap venue snapshot); drop update.
    DropUnseeded,
    /// `prevSeqId` mismatch; tracker reset to unseeded so caller must emit an
    /// empty book snapshot unseed marker and resubscribe.
    Gap { expected: i64, got: i64 },
}

/// Lightweight `prevSeqId` continuity tracker for incremental OKX channels
/// that do not need `bbo-tbt` merging (`books50-l2-tbt`, `books-l2-tbt`).
#[derive(Default)]
pub(crate) struct IncrementalBookSeq {
    seeded: bool,
    last_seq: Option<i64>,
}

impl IncrementalBookSeq {
    pub(crate) fn is_seeded(&self) -> bool {
        self.seeded
    }

    pub(crate) fn on_snapshot(&mut self, seq_id: Option<i64>) {
        self.seeded = true;
        self.last_seq = seq_id;
    }

    pub(crate) fn on_update(&mut self, seq_id: Option<i64>, prev_seq_id: Option<i64>) -> SeqCheck {
        if !self.seeded {
            return SeqCheck::DropUnseeded;
        }
        if let (Some(last), Some(prev)) = (self.last_seq, prev_seq_id)
            && prev != -1
            && prev != last
        {
            self.seeded = false;
            self.last_seq = None;
            return SeqCheck::Gap {
                expected: last,
                got: prev,
            };
        }
        if let Some(seq) = seq_id {
            self.last_seq = Some(seq);
        }
        SeqCheck::Ok
    }
}

/// Pure, deterministic state machine that arbitrates OKX's 10 ms `bbo-tbt`
/// stream over its 100 ms `books` depth stream with zero drift.
#[derive(Default)]
pub(crate) struct OkxBookMerger {
    seeded: bool,
    full_bids: BTreeMap<PriceKey, f64>,
    full_asks: BTreeMap<PriceKey, f64>,
    merged_bids: BTreeMap<PriceKey, f64>,
    merged_asks: BTreeMap<PriceKey, f64>,
    /// Keys touched by `bbo-tbt` (tagged with that `bbo-tbt`'s freshness) or
    /// skipped on an older `books` update (tagged with `Freshness::MIN`).
    dirty_bids: HashMap<PriceKey, Freshness>,
    dirty_asks: HashMap<PriceKey, Freshness>,
    last_full_seq: Option<i64>,
    last_full_ts_ms: Option<i64>,
    last_bbo_seq: Option<i64>,
    last_bbo_ts_ms: Option<i64>,
    /// `(pre_reset_seq, reset_ts_ms)` recorded on an OKX maintenance `seqId`
    /// reset so in-flight pre-reset `bbo-tbt` frames (which still carry high
    /// pre-reset `seqId`s) cannot wedge the post-reset sequence space.
    reset_boundary: Option<(i64, i64)>,
}

impl OkxBookMerger {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn is_seeded(&self) -> bool {
        self.seeded
    }

    fn last_bbo_freshness(&self) -> Option<Freshness> {
        self.last_bbo_ts_ms.map(|ts_ms| Freshness {
            seq: self.last_bbo_seq,
            ts_ms,
        })
    }

    /// Apply a `"snapshot"` message from the 100 ms `books` channel.
    pub(crate) fn apply_books_snapshot(
        &mut self,
        seq_id: Option<i64>,
        ts_ms: i64,
        bids: &[Level],
        asks: &[Level],
    ) -> MergeOutcome {
        self.full_bids.clear();
        self.full_asks.clear();
        for lvl in bids {
            if let Some(key) = PriceKey::from_f64(lvl.price)
                && lvl.size.is_finite()
                && lvl.size > 0.0
            {
                self.full_bids.insert(key, lvl.size);
            }
        }
        for lvl in asks {
            if let Some(key) = PriceKey::from_f64(lvl.price)
                && lvl.size.is_finite()
                && lvl.size > 0.0
            {
                self.full_asks.insert(key, lvl.size);
            }
        }
        self.merged_bids = self.full_bids.clone();
        self.merged_asks = self.full_asks.clone();
        self.dirty_bids.clear();
        self.dirty_asks.clear();
        self.seeded = true;
        self.last_full_seq = seq_id;
        self.last_full_ts_ms = Some(ts_ms);
        self.last_bbo_seq = None;
        self.last_bbo_ts_ms = None;
        self.reset_boundary = None;

        let out_bids = self
            .merged_bids
            .iter()
            .rev()
            .map(|(k, &size)| Level {
                price: k.to_f64(),
                size,
            })
            .collect();
        let out_asks = self
            .merged_asks
            .iter()
            .map(|(k, &size)| Level {
                price: k.to_f64(),
                size,
            })
            .collect();
        MergeOutcome::Snapshot {
            bids: out_bids,
            asks: out_asks,
        }
    }

    /// Apply an `"update"` message from the 100 ms `books` channel.
    pub(crate) fn apply_books_update(
        &mut self,
        seq_id: Option<i64>,
        prev_seq_id: Option<i64>,
        ts_ms: i64,
        bids: &[Level],
        asks: &[Level],
    ) -> MergeOutcome {
        if !self.seeded {
            return MergeOutcome::None;
        }

        // Validate OKX `prevSeqId` continuity when present. `prevSeqId == -1`
        // is reserved for venue snapshots; `prevSeqId == last_full_seq` with
        // `seqId < prevSeqId` is an OKX maintenance sequence reset.
        let mut seq_reset = false;
        if let (Some(last), Some(prev)) = (self.last_full_seq, prev_seq_id)
            && prev != -1
        {
            if prev != last {
                self.reset();
                return MergeOutcome::SequenceGap {
                    expected: last,
                    got: prev,
                };
            }
            if seq_id.is_some_and(|seq| seq < prev) {
                seq_reset = true;
                self.last_bbo_seq = None;
                self.last_bbo_ts_ms = None;
                self.reset_boundary = Some((prev, ts_ms));
            }
        }
        // Clear any prior maintenance reset guard once `books` has moved
        // safely past the reset window or post-reset `seqId` has caught up.
        if !seq_reset
            && let Some((pre_reset_seq, reset_ts_ms)) = self.reset_boundary
            && (ts_ms > reset_ts_ms.saturating_add(60_000)
                || seq_id.is_some_and(|seq| seq >= pre_reset_seq))
        {
            self.reset_boundary = None;
        }

        if let Some(seq) = seq_id {
            self.last_full_seq = Some(seq);
        }
        self.last_full_ts_ms = Some(ts_ms);

        let mut touched_bids = Vec::with_capacity(bids.len() + self.dirty_bids.len());
        let mut touched_asks = Vec::with_capacity(asks.len() + self.dirty_asks.len());

        for lvl in bids {
            if let Some(key) = PriceKey::from_f64(lvl.price)
                && lvl.size.is_finite()
            {
                if lvl.size > 0.0 {
                    self.full_bids.insert(key, lvl.size);
                } else {
                    self.full_bids.remove(&key);
                }
                touched_bids.push(key);
            }
        }
        for lvl in asks {
            if let Some(key) = PriceKey::from_f64(lvl.price)
                && lvl.size.is_finite()
            {
                if lvl.size > 0.0 {
                    self.full_asks.insert(key, lvl.size);
                } else {
                    self.full_asks.remove(&key);
                }
                touched_asks.push(key);
            }
        }

        let full_fresh = Freshness { seq: seq_id, ts_ms };
        let full_is_fresh = seq_reset
            || self
                .last_bbo_freshness()
                .is_none_or(|bbo_fresh| full_fresh.is_at_least(bbo_fresh));

        let mut changes = Vec::new();

        if full_is_fresh {
            reconcile_side(
                Side::Buy,
                &self.full_bids,
                &mut self.merged_bids,
                &mut self.dirty_bids,
                touched_bids,
                &mut changes,
            );
            reconcile_side(
                Side::Sell,
                &self.full_asks,
                &mut self.merged_asks,
                &mut self.dirty_asks,
                touched_asks,
                &mut changes,
            );
        } else {
            // A newer `bbo-tbt` already updated top-of-book. Reconcile deeper
            // levels strictly behind the current BBO (requiring an existing
            // same-side BBO so an empty side cleared by `bbo-tbt` is never
            // resurrected) while never clobbering newer `bbo-tbt` levels or
            // crossing the opposite side.
            let best_bid = self.merged_bids.keys().next_back().copied();
            let best_ask = self.merged_asks.keys().next().copied();

            touched_bids.extend(
                self.dirty_bids
                    .iter()
                    .filter(|&(key, &dirty_fresh)| {
                        !dirty_fresh.is_newer_than(full_fresh)
                            && best_bid.is_some_and(|bb| *key < bb)
                            && best_ask.is_none_or(|ba| *key < ba)
                    })
                    .map(|(&k, _)| k),
            );
            touched_bids.sort_unstable_by(|a, b| b.cmp(a));
            touched_bids.dedup();
            for key in touched_bids {
                if self
                    .dirty_bids
                    .get(&key)
                    .is_some_and(|&dirty_fresh| dirty_fresh.is_newer_than(full_fresh))
                {
                    continue;
                }
                if best_bid.is_none_or(|bb| key >= bb) || best_ask.is_some_and(|ba| key >= ba) {
                    self.dirty_bids.entry(key).or_insert(Freshness::MIN);
                    continue;
                }
                self.dirty_bids.remove(&key);
                let target = self.full_bids.get(&key).copied().unwrap_or(0.0);
                let current = self.merged_bids.get(&key).copied().unwrap_or(0.0);
                if target != current {
                    if target > 0.0 {
                        self.merged_bids.insert(key, target);
                    } else {
                        self.merged_bids.remove(&key);
                    }
                    changes.push(LevelChange {
                        side: Side::Buy,
                        price: key.to_f64(),
                        size: target,
                    });
                }
            }

            touched_asks.extend(
                self.dirty_asks
                    .iter()
                    .filter(|&(key, &dirty_fresh)| {
                        !dirty_fresh.is_newer_than(full_fresh)
                            && best_ask.is_some_and(|ba| *key > ba)
                            && best_bid.is_none_or(|bb| *key > bb)
                    })
                    .map(|(&k, _)| k),
            );
            touched_asks.sort_unstable();
            touched_asks.dedup();
            for key in touched_asks {
                if self
                    .dirty_asks
                    .get(&key)
                    .is_some_and(|&dirty_fresh| dirty_fresh.is_newer_than(full_fresh))
                {
                    continue;
                }
                if best_ask.is_none_or(|ba| key <= ba) || best_bid.is_some_and(|bb| key <= bb) {
                    self.dirty_asks.entry(key).or_insert(Freshness::MIN);
                    continue;
                }
                self.dirty_asks.remove(&key);
                let target = self.full_asks.get(&key).copied().unwrap_or(0.0);
                let current = self.merged_asks.get(&key).copied().unwrap_or(0.0);
                if target != current {
                    if target > 0.0 {
                        self.merged_asks.insert(key, target);
                    } else {
                        self.merged_asks.remove(&key);
                    }
                    changes.push(LevelChange {
                        side: Side::Sell,
                        price: key.to_f64(),
                        size: target,
                    });
                }
            }
        }

        if changes.is_empty() {
            MergeOutcome::None
        } else {
            MergeOutcome::L2Update { changes }
        }
    }

    /// Apply a 1-level snapshot from the 10 ms `bbo-tbt` channel.
    ///
    /// `best_bid == None` means OKX reported `bids: []` (empty bid side), and
    /// `best_ask == None` means OKX reported `asks: []` (empty ask side).
    pub(crate) fn apply_bbo_tbt(
        &mut self,
        seq_id: Option<i64>,
        ts_ms: i64,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    ) -> MergeOutcome {
        if !self.seeded {
            return MergeOutcome::None;
        }
        // Reject frames timestamped before the latest `books` update (and
        // guard against in-flight pre-reset `bbo-tbt` frames carrying high
        // pre-reset `seqId`s after an OKX maintenance sequence reset).
        if self.last_full_ts_ms.is_some_and(|full_ts| ts_ms < full_ts) {
            return MergeOutcome::None;
        }
        if let Some((pre_reset_seq, reset_ts_ms)) = self.reset_boundary
            && (ts_ms <= reset_ts_ms || seq_id.is_some_and(|seq| seq >= pre_reset_seq))
        {
            return MergeOutcome::None;
        }
        // Ignore duplicate or out-of-order `bbo-tbt`.
        if let (Some(prev), Some(seq)) = (self.last_bbo_seq, seq_id) {
            if seq <= prev {
                return MergeOutcome::None;
            }
        } else if self.last_bbo_ts_ms.is_some_and(|prev_ts| ts_ms < prev_ts) {
            return MergeOutcome::None;
        }
        // Ignore `bbo-tbt` that is not strictly newer than `books` (when both
        // carry `seqId`, equal `seqId` means `books` already has this BBO).
        if let (Some(full), Some(seq)) = (self.last_full_seq, seq_id)
            && seq <= full
        {
            return MergeOutcome::None;
        }

        // Distinguish an explicit empty side (`None`) from a malformed `Some`
        // level (non-positive or non-finite price/size); reject malformed
        // frames before advancing freshness.
        let bid = match best_bid {
            None => None,
            Some(l) => {
                let Some(key) = PriceKey::from_f64(l.price) else {
                    return MergeOutcome::None;
                };
                if !l.size.is_finite() || l.size <= 0.0 {
                    return MergeOutcome::None;
                }
                Some((key, l.size))
            }
        };
        let ask = match best_ask {
            None => None,
            Some(l) => {
                let Some(key) = PriceKey::from_f64(l.price) else {
                    return MergeOutcome::None;
                };
                if !l.size.is_finite() || l.size <= 0.0 {
                    return MergeOutcome::None;
                }
                Some((key, l.size))
            }
        };
        // Never allow a crossed or locked BBO to corrupt the merged book.
        if let (Some((bp, _)), Some((ap, _))) = (bid, ask)
            && bp >= ap
        {
            return MergeOutcome::None;
        }

        if let Some(seq) = seq_id {
            self.last_bbo_seq = Some(seq);
        }
        self.last_bbo_ts_ms = Some(ts_ms);
        let bbo_fresh = Freshness { seq: seq_id, ts_ms };
        let mut changes = Vec::new();

        // Update bid side: prune resting bids strictly above `bp`, then set `bp`
        // (or clear the entire bid side if OKX reported `bids: []`).
        match bid {
            Some((bp, bq)) => {
                let stale_above: Vec<PriceKey> = self
                    .merged_bids
                    .range((std::ops::Bound::Excluded(bp), std::ops::Bound::Unbounded))
                    .map(|(&k, _)| k)
                    .collect();
                for key in stale_above {
                    self.merged_bids.remove(&key);
                    self.dirty_bids.insert(key, bbo_fresh);
                    changes.push(LevelChange {
                        side: Side::Buy,
                        price: key.to_f64(),
                        size: 0.0,
                    });
                }
                // Always record freshness at `bp` even when size is unchanged so
                // a delayed `books` update cannot later revert this confirmed level.
                self.dirty_bids.insert(bp, bbo_fresh);
                if self.merged_bids.get(&bp).copied() != Some(bq) {
                    self.merged_bids.insert(bp, bq);
                    changes.push(LevelChange {
                        side: Side::Buy,
                        price: bp.to_f64(),
                        size: bq,
                    });
                }
            }
            None => {
                let removed: Vec<PriceKey> = self.merged_bids.keys().rev().copied().collect();
                for key in removed {
                    self.merged_bids.remove(&key);
                    self.dirty_bids.insert(key, bbo_fresh);
                    changes.push(LevelChange {
                        side: Side::Buy,
                        price: key.to_f64(),
                        size: 0.0,
                    });
                }
            }
        }

        // Update ask side: prune resting asks strictly below `ap`, then set `ap`
        // (or clear the entire ask side if OKX reported `asks: []`).
        match ask {
            Some((ap, aq)) => {
                let stale_below: Vec<PriceKey> =
                    self.merged_asks.range(..ap).map(|(&k, _)| k).collect();
                for key in stale_below {
                    self.merged_asks.remove(&key);
                    self.dirty_asks.insert(key, bbo_fresh);
                    changes.push(LevelChange {
                        side: Side::Sell,
                        price: key.to_f64(),
                        size: 0.0,
                    });
                }
                self.dirty_asks.insert(ap, bbo_fresh);
                if self.merged_asks.get(&ap).copied() != Some(aq) {
                    self.merged_asks.insert(ap, aq);
                    changes.push(LevelChange {
                        side: Side::Sell,
                        price: ap.to_f64(),
                        size: aq,
                    });
                }
            }
            None => {
                let removed: Vec<PriceKey> = self.merged_asks.keys().copied().collect();
                for key in removed {
                    self.merged_asks.remove(&key);
                    self.dirty_asks.insert(key, bbo_fresh);
                    changes.push(LevelChange {
                        side: Side::Sell,
                        price: key.to_f64(),
                        size: 0.0,
                    });
                }
            }
        }

        if changes.is_empty() {
            MergeOutcome::None
        } else {
            MergeOutcome::L2Update { changes }
        }
    }

    fn reset(&mut self) {
        self.seeded = false;
        self.full_bids.clear();
        self.full_asks.clear();
        self.merged_bids.clear();
        self.merged_asks.clear();
        self.dirty_bids.clear();
        self.dirty_asks.clear();
        self.last_full_seq = None;
        self.last_full_ts_ms = None;
        self.last_bbo_seq = None;
        self.last_bbo_ts_ms = None;
        self.reset_boundary = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lvl(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    fn seeded_merger() -> OkxBookMerger {
        let mut m = OkxBookMerger::new();
        let snap = m.apply_books_snapshot(
            Some(100),
            1000,
            &[lvl(100.0, 2.0), lvl(99.0, 5.0), lvl(98.0, 10.0)],
            &[lvl(101.0, 3.0), lvl(102.0, 4.0), lvl(103.0, 8.0)],
        );
        assert!(matches!(snap, MergeOutcome::Snapshot { .. }));
        m
    }

    #[test]
    fn incremental_book_seq_handles_unseeded_keepalive_reset_and_gap() {
        let mut seq = IncrementalBookSeq::default();
        assert_eq!(seq.on_update(Some(10), Some(9)), SeqCheck::DropUnseeded);

        seq.on_snapshot(Some(100));
        assert_eq!(seq.on_update(Some(105), Some(100)), SeqCheck::Ok);
        // Empty keepalive: prevSeqId == seqId == last_seq
        assert_eq!(seq.on_update(Some(105), Some(105)), SeqCheck::Ok);
        // Maintenance reset: prevSeqId == last_seq, seqId < prevSeqId
        assert_eq!(seq.on_update(Some(5), Some(105)), SeqCheck::Ok);
        assert_eq!(seq.on_update(Some(9), Some(5)), SeqCheck::Ok);
        // prevSeqId == -1 is ignored as snapshot marker
        assert_eq!(seq.on_update(Some(10), Some(-1)), SeqCheck::Ok);
        // Actual gap: prevSeqId != last_seq
        assert_eq!(
            seq.on_update(Some(20), Some(15)),
            SeqCheck::Gap {
                expected: 10,
                got: 15,
            }
        );
        // Stray update after gap is dropped until fresh snapshot
        assert_eq!(seq.on_update(Some(21), Some(20)), SeqCheck::DropUnseeded);
        seq.on_snapshot(Some(30));
        assert_eq!(seq.on_update(Some(35), Some(30)), SeqCheck::Ok);
    }

    #[test]
    fn bbo_tbt_before_books_snapshot_is_ignored() {
        let mut m = OkxBookMerger::new();
        assert_eq!(
            m.apply_bbo_tbt(
                Some(101),
                1010,
                Some(lvl(100.0, 2.0)),
                Some(lvl(101.0, 3.0))
            ),
            MergeOutcome::None
        );
    }

    #[test]
    fn bbo_tbt_updates_touch_between_books_updates_and_reconciles_with_zero_drift() {
        let mut m = seeded_merger();

        // 10 ms bbo-tbt: best bid drops from 100 to 99 (size 4.0), best ask improves to 100.5 (size 1.5).
        let bbo = m.apply_bbo_tbt(Some(105), 1010, Some(lvl(99.0, 4.0)), Some(lvl(100.5, 1.5)));
        assert_eq!(
            bbo,
            MergeOutcome::L2Update {
                changes: vec![
                    LevelChange {
                        side: Side::Buy,
                        price: 100.0,
                        size: 0.0,
                    },
                    LevelChange {
                        side: Side::Buy,
                        price: 99.0,
                        size: 4.0,
                    },
                    LevelChange {
                        side: Side::Sell,
                        price: 100.5,
                        size: 1.5,
                    },
                ],
            }
        );

        // Stale bbo-tbt (seqId <= 105) is ignored.
        assert_eq!(
            m.apply_bbo_tbt(
                Some(105),
                1015,
                Some(lvl(100.0, 2.0)),
                Some(lvl(101.0, 3.0))
            ),
            MergeOutcome::None
        );
        assert_eq!(
            m.apply_bbo_tbt(
                Some(104),
                1020,
                Some(lvl(100.0, 2.0)),
                Some(lvl(101.0, 3.0))
            ),
            MergeOutcome::None
        );

        // 100 ms books update catches up (seqId = 110 >= 105): 100.0 is gone, 99.0 is 4.0,
        // 100.5 was removed again, and deeper bid 98.0 changed to 12.0.
        let update = m.apply_books_update(
            Some(110),
            Some(100),
            1100,
            &[lvl(100.0, 0.0), lvl(99.0, 4.0), lvl(98.0, 12.0)],
            &[],
        );
        assert_eq!(
            update,
            MergeOutcome::L2Update {
                changes: vec![
                    // 100.0 and 99.0 already match merged book, so only 98.0 and dirty 100.5 emit.
                    LevelChange {
                        side: Side::Buy,
                        price: 98.0,
                        size: 12.0,
                    },
                    LevelChange {
                        side: Side::Sell,
                        price: 100.5,
                        size: 0.0,
                    },
                ],
            }
        );
        assert_eq!(m.merged_bids, m.full_bids);
        assert_eq!(m.merged_asks, m.full_asks);
        assert!(m.dirty_bids.is_empty());
        assert!(m.dirty_asks.is_empty());
    }

    #[test]
    fn older_books_update_does_not_clobber_newer_bbo_tbt_but_updates_depth() {
        let mut m = seeded_merger();

        // bbo-tbt at seqId=115 updates bid 100.0 to 0.5 and ask 101.0 to 1.0.
        let _ = m.apply_bbo_tbt(
            Some(115),
            1050,
            Some(lvl(100.0, 0.5)),
            Some(lvl(101.0, 1.0)),
        );

        // Delayed books update at seqId=110 (< 115) touches both top-of-book and deeper levels.
        let delayed = m.apply_books_update(
            Some(110),
            Some(100),
            1040,
            &[lvl(100.0, 9.0), lvl(98.0, 7.0)],
            &[lvl(101.0, 8.0), lvl(103.0, 6.0)],
        );
        // Only deeper levels (98.0, 103.0) emit; top-of-book stays at bbo-tbt's seqId=115 values.
        assert_eq!(
            delayed,
            MergeOutcome::L2Update {
                changes: vec![
                    LevelChange {
                        side: Side::Buy,
                        price: 98.0,
                        size: 7.0,
                    },
                    LevelChange {
                        side: Side::Sell,
                        price: 103.0,
                        size: 6.0,
                    },
                ],
            }
        );
        assert_eq!(m.merged_bids[&PriceKey::from_f64(100.0).unwrap()], 0.5);
        assert_eq!(m.merged_asks[&PriceKey::from_f64(101.0).unwrap()], 1.0);

        // Next books update catches up (seqId=120 >= 115): full reconciliation!
        let catchup = m.apply_books_update(Some(120), Some(110), 1140, &[lvl(100.0, 2.5)], &[]);
        assert_eq!(
            catchup,
            MergeOutcome::L2Update {
                changes: vec![
                    LevelChange {
                        side: Side::Buy,
                        price: 100.0,
                        size: 2.5,
                    },
                    // 101.0 reconciles back to full_asks (8.0 from seqId=110).
                    LevelChange {
                        side: Side::Sell,
                        price: 101.0,
                        size: 8.0,
                    },
                ],
            }
        );
        assert_eq!(m.merged_bids, m.full_bids);
        assert_eq!(m.merged_asks, m.full_asks);
    }

    #[test]
    fn unchanged_touch_bbo_records_freshness_against_delayed_books() {
        let mut m = seeded_merger();

        // bbo-tbt #1 at seq=115 confirms bid 100.0 is still 2.0 (unchanged), ask moves to 101.0 @ 1.0.
        let _ = m.apply_bbo_tbt(
            Some(115),
            1050,
            Some(lvl(100.0, 2.0)),
            Some(lvl(101.0, 1.0)),
        );
        // Delayed books #1 at seq=110 tries to set 100.0 -> 9.0 (skipped).
        assert_eq!(
            m.apply_books_update(Some(110), Some(100), 1040, &[lvl(100.0, 9.0)], &[]),
            MergeOutcome::None
        );
        // bbo-tbt #2 at seq=120 moves best bid up to 100.5 @ 1.0.
        let _ = m.apply_bbo_tbt(
            Some(120),
            1060,
            Some(lvl(100.5, 1.0)),
            Some(lvl(101.0, 1.0)),
        );
        // Delayed books #2 at seq=112 (< 115) must NOT revert 100.0 to 9.0 because seq=115 confirmed 2.0.
        assert_eq!(
            m.apply_books_update(Some(112), Some(110), 1045, &[], &[]),
            MergeOutcome::None
        );
        assert_eq!(m.merged_bids[&PriceKey::from_f64(100.0).unwrap()], 2.0);
    }

    #[test]
    fn intermediate_books_reconciles_older_bbo_dirty_level_behind_newer_touch() {
        let mut m = seeded_merger();
        // bbo-tbt #1 (seq=105) changes 100.0 -> 1.0.
        let _ = m.apply_bbo_tbt(
            Some(105),
            1010,
            Some(lvl(100.0, 1.0)),
            Some(lvl(101.0, 3.0)),
        );
        // bbo-tbt #2 (seq=115) improves best bid to 100.5 -> 2.0.
        let _ = m.apply_bbo_tbt(
            Some(115),
            1050,
            Some(lvl(100.5, 2.0)),
            Some(lvl(101.0, 3.0)),
        );
        // books (seq=110) is newer than bbo #1 (105) but older than bbo #2 (115):
        // 100.0 (< 100.5) should reconcile back to full_bids (2.0) while 100.5 stays at 2.0.
        let res = m.apply_books_update(Some(110), Some(100), 1030, &[], &[]);
        assert_eq!(
            res,
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 2.0,
                }],
            }
        );
        assert_eq!(m.merged_bids[&PriceKey::from_f64(100.5).unwrap()], 2.0);
    }

    #[test]
    fn pre_reset_bbo_after_maintenance_seq_reset_cannot_wedge_merger() {
        let mut m = OkxBookMerger::new();
        let _ = m.apply_books_snapshot(Some(10_000), 1000, &[lvl(100.0, 2.0)], &[lvl(101.0, 3.0)]);
        let _ = m.apply_bbo_tbt(
            Some(10_005),
            1010,
            Some(lvl(100.0, 1.5)),
            Some(lvl(101.0, 3.0)),
        );
        // Maintenance reset on books: prevSeqId=10_000, seqId=5, ts=1100.
        let reset = m.apply_books_update(Some(5), Some(10_000), 1100, &[lvl(100.0, 6.0)], &[]);
        assert_eq!(
            reset,
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 6.0,
                }],
            }
        );

        // In-flight pre-reset bbo-tbt (seqId=10_006, ts=1020) must be rejected.
        assert_eq!(
            m.apply_bbo_tbt(
                Some(10_006),
                1020,
                Some(lvl(99.0, 1.0)),
                Some(lvl(101.0, 3.0))
            ),
            MergeOutcome::None
        );
        // Even with a newer timestamp, a pre-reset seqId >= 10_000 is rejected.
        assert_eq!(
            m.apply_bbo_tbt(
                Some(10_007),
                1110,
                Some(lvl(99.0, 1.0)),
                Some(lvl(101.0, 3.0))
            ),
            MergeOutcome::None
        );
        // Post-reset bbo-tbt (seqId=6, ts=1110) works normally!
        assert_eq!(
            m.apply_bbo_tbt(Some(6), 1110, Some(lvl(100.0, 5.5)), Some(lvl(101.0, 3.0))),
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 5.5,
                }],
            }
        );
        // Once books advances past the reset window (> 60s), reset_boundary clears
        // so post-reset seqIds >= pre_reset_seq (10_000) are not dropped.
        let _ = m.apply_books_update(Some(10_000), Some(5), 62_000, &[], &[]);
        assert_eq!(m.reset_boundary, None);
        assert_eq!(
            m.apply_bbo_tbt(
                Some(10_001),
                62_010,
                Some(lvl(100.0, 4.5)),
                Some(lvl(101.0, 3.0))
            ),
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 4.5,
                }],
            }
        );
    }

    #[test]
    fn empty_side_bbo_clears_side_and_invalid_bbo_does_not_advance_freshness() {
        let mut m = seeded_merger();

        // Invalid bbo (zero size) must be ignored without advancing last_bbo_seq.
        assert_eq!(
            m.apply_bbo_tbt(
                Some(105),
                1010,
                Some(lvl(100.0, 0.0)),
                Some(lvl(101.0, 3.0))
            ),
            MergeOutcome::None
        );
        assert_eq!(m.last_bbo_seq, None);

        // Explicit empty bid side (bids: []) clears all merged bids.
        let cleared = m.apply_bbo_tbt(Some(115), 1050, None, Some(lvl(101.0, 3.0)));
        assert_eq!(
            cleared,
            MergeOutcome::L2Update {
                changes: vec![
                    LevelChange {
                        side: Side::Buy,
                        price: 100.0,
                        size: 0.0,
                    },
                    LevelChange {
                        side: Side::Buy,
                        price: 99.0,
                        size: 0.0,
                    },
                    LevelChange {
                        side: Side::Buy,
                        price: 98.0,
                        size: 0.0,
                    },
                ],
            }
        );
        assert!(m.merged_bids.is_empty());

        // Delayed books update (seq=110 < 115) must NOT resurrect a bid on the cleared side.
        assert_eq!(
            m.apply_books_update(Some(110), Some(100), 1040, &[lvl(97.0, 5.0)], &[]),
            MergeOutcome::None
        );
        assert!(m.merged_bids.is_empty());

        // Subsequent books update (seq=120 >= 115) reconciles full bids back cleanly.
        let rec = m.apply_books_update(Some(120), Some(110), 1100, &[], &[]);
        assert!(matches!(rec, MergeOutcome::L2Update { changes } if changes.len() == 4));
        assert_eq!(m.merged_bids, m.full_bids);
    }

    #[test]
    fn timestamp_fallback_works_when_seq_id_is_absent() {
        let mut m = OkxBookMerger::new();
        let _ = m.apply_books_snapshot(None, 1000, &[lvl(100.0, 2.0)], &[lvl(101.0, 3.0)]);
        // Older ts ignored.
        assert_eq!(
            m.apply_bbo_tbt(None, 999, Some(lvl(100.0, 1.0)), Some(lvl(101.0, 3.0))),
            MergeOutcome::None
        );
        // Newer ts applied.
        assert_eq!(
            m.apply_bbo_tbt(None, 1010, Some(lvl(100.0, 1.0)), Some(lvl(101.0, 3.0))),
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 1.0,
                }],
            }
        );
        // Newer books reconciles.
        assert_eq!(
            m.apply_books_update(None, None, 1100, &[lvl(100.0, 4.0)], &[]),
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 4.0,
                }],
            }
        );
    }

    #[test]
    fn bbo_tbt_equal_or_older_than_books_seq_is_ignored() {
        let mut m = seeded_merger();
        assert_eq!(
            m.apply_bbo_tbt(
                Some(100),
                1000,
                Some(lvl(100.0, 9.0)),
                Some(lvl(101.0, 9.0))
            ),
            MergeOutcome::None
        );
        assert_eq!(
            m.apply_bbo_tbt(Some(99), 999, Some(lvl(100.0, 9.0)), Some(lvl(101.0, 9.0))),
            MergeOutcome::None
        );
    }

    #[test]
    fn crossed_bbo_tbt_is_ignored() {
        let mut m = seeded_merger();
        assert_eq!(
            m.apply_bbo_tbt(
                Some(105),
                1010,
                Some(lvl(101.0, 1.0)),
                Some(lvl(101.0, 1.0))
            ),
            MergeOutcome::None
        );
        assert_eq!(
            m.apply_bbo_tbt(
                Some(106),
                1020,
                Some(lvl(102.0, 1.0)),
                Some(lvl(101.0, 1.0))
            ),
            MergeOutcome::None
        );
    }

    #[test]
    fn books_sequence_gap_resets_and_maintenance_reset_succeeds() {
        let mut m = seeded_merger();
        // Maintenance reset: prevSeqId == last_full_seq (100), seqId (5) < prevSeqId.
        let _ = m.apply_bbo_tbt(
            Some(105),
            1010,
            Some(lvl(100.0, 1.0)),
            Some(lvl(101.0, 3.0)),
        );
        let reset = m.apply_books_update(Some(5), Some(100), 1100, &[lvl(100.0, 6.0)], &[]);
        assert_eq!(
            reset,
            MergeOutcome::L2Update {
                changes: vec![LevelChange {
                    side: Side::Buy,
                    price: 100.0,
                    size: 6.0,
                }],
            }
        );
        assert_eq!(m.last_full_seq, Some(5));

        // Actual gap: prevSeqId (9) != last_full_seq (5).
        assert_eq!(
            m.apply_books_update(Some(10), Some(9), 1200, &[lvl(100.0, 7.0)], &[]),
            MergeOutcome::SequenceGap {
                expected: 5,
                got: 9,
            }
        );
        // After gap, updates and bbo-tbt are ignored until a fresh snapshot.
        assert_eq!(
            m.apply_bbo_tbt(Some(11), 1210, Some(lvl(100.0, 1.0)), Some(lvl(101.0, 1.0))),
            MergeOutcome::None
        );
    }

    #[test]
    fn empty_keepalive_books_update_is_valid_and_no_op() {
        let mut m = seeded_merger();
        assert_eq!(
            m.apply_books_update(Some(100), Some(100), 1100, &[], &[]),
            MergeOutcome::None
        );
    }
}
