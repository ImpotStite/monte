//! Pure, deterministic 100 ms full-book + 10 ms BBO merger for Extended.

use crate::bbo_overlay::{PriceKey, reconcile_side};
use crate::level_events::{Level, LevelChange};
use monte_core::Side;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Outcome of feeding one full-book or BBO message into [`ExtendedBookMerger`].
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum MergeOutcome {
    /// No book update emitted (e.g., stale BBO or no-op delta).
    None,
    /// Full book snapshot (initial or periodic 1-minute refresh).
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    /// Incremental absolute level updates.
    L2Update { changes: Vec<LevelChange> },
    /// Full-book sequence gap: emit an empty snapshot unseed marker and drop
    /// the connection, so a new one brings a fresh snapshot.
    SequenceGap { expected: u64, got: u64 },
}

/// Pure, deterministic state machine that merges Extended's 10 ms BBO stream
/// into its 100 ms full-depth book stream with zero drift.
#[derive(Default)]
pub(crate) struct ExtendedBookMerger {
    seeded: bool,
    full_bids: BTreeMap<PriceKey, f64>,
    full_asks: BTreeMap<PriceKey, f64>,
    merged_bids: BTreeMap<PriceKey, f64>,
    merged_asks: BTreeMap<PriceKey, f64>,
    /// Keys touched by BBO updates (timestamped with BBO `ts_ms`) or skipped on
    /// out-of-order full deltas (`i64::MIN`). Keeps reconciliation O(delta + dirty)
    /// and allows reconciling ghost levels strictly behind BBO even when `!full_is_fresh`.
    dirty_bids: HashMap<PriceKey, i64>,
    dirty_asks: HashMap<PriceKey, i64>,
    last_full_seq: Option<u64>,
    last_full_ts_ms: Option<i64>,
    last_bbo_seq: Option<u64>,
    last_bbo_ts_ms: Option<i64>,
}

impl ExtendedBookMerger {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Return a full snapshot of the current canonical merged book (bids descending,
    /// asks ascending) for periodic 1-minute recorder snapshots, or `None` if unseeded.
    pub(crate) fn snapshot(&self) -> Option<(Vec<Level>, Vec<Level>)> {
        if !self.seeded {
            return None;
        }
        let bids = self
            .merged_bids
            .iter()
            .rev()
            .map(|(&k, &size)| Level {
                price: k.to_f64(),
                size,
            })
            .collect();
        let asks = self
            .merged_asks
            .iter()
            .map(|(&k, &size)| Level {
                price: k.to_f64(),
                size,
            })
            .collect();
        Some((bids, asks))
    }

    /// Apply a `SNAPSHOT` message from the 100 ms full-depth stream.
    pub(crate) fn apply_full_snapshot(
        &mut self,
        seq: u64,
        ts_ms: i64,
        bids: Vec<Level>,
        asks: Vec<Level>,
    ) -> MergeOutcome {
        self.full_bids.clear();
        self.full_asks.clear();
        for lvl in &bids {
            if let Some(key) = PriceKey::from_f64(lvl.price)
                && lvl.size.is_finite()
                && lvl.size > 0.0
            {
                self.full_bids.insert(key, lvl.size);
            }
        }
        for lvl in &asks {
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
        self.last_full_seq = Some(seq);
        self.last_full_ts_ms = Some(ts_ms);
        self.last_bbo_ts_ms = None;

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

    /// Apply a `DELTA` message from the 100 ms full-depth stream.
    /// Each delta entry is `(price, delta_q, absolute_c)`.
    pub(crate) fn apply_full_delta(
        &mut self,
        seq: u64,
        ts_ms: i64,
        bid_deltas: &[(f64, f64, Option<f64>)],
        ask_deltas: &[(f64, f64, Option<f64>)],
    ) -> MergeOutcome {
        if !self.seeded {
            return MergeOutcome::None;
        }
        if let Some(prev) = self.last_full_seq {
            let expected = prev + 1;
            if seq != expected {
                self.reset();
                return MergeOutcome::SequenceGap { expected, got: seq };
            }
        }
        self.last_full_seq = Some(seq);
        self.last_full_ts_ms = Some(ts_ms);

        let mut touched_bids = Vec::with_capacity(bid_deltas.len());
        let mut touched_asks = Vec::with_capacity(ask_deltas.len());

        for &(price, dq, abs_c) in bid_deltas {
            if let Some(key) = PriceKey::from_f64(price) {
                let new_size = match abs_c {
                    Some(c) if c.is_finite() => c.max(0.0),
                    _ if dq.is_finite() => {
                        let s = (self.full_bids.get(&key).copied().unwrap_or(0.0) + dq).max(0.0);
                        if s < 1e-12 { 0.0 } else { s }
                    }
                    _ => continue,
                };
                if new_size > 0.0 {
                    self.full_bids.insert(key, new_size);
                } else {
                    self.full_bids.remove(&key);
                }
                touched_bids.push(key);
            }
        }
        for &(price, dq, abs_c) in ask_deltas {
            if let Some(key) = PriceKey::from_f64(price) {
                let new_size = match abs_c {
                    Some(c) if c.is_finite() => c.max(0.0),
                    _ if dq.is_finite() => {
                        let s = (self.full_asks.get(&key).copied().unwrap_or(0.0) + dq).max(0.0);
                        if s < 1e-12 { 0.0 } else { s }
                    }
                    _ => continue,
                };
                if new_size > 0.0 {
                    self.full_asks.insert(key, new_size);
                } else {
                    self.full_asks.remove(&key);
                }
                touched_asks.push(key);
            }
        }

        let mut changes = Vec::new();
        let full_is_fresh = self.last_bbo_ts_ms.is_none_or(|bbo_ts| ts_ms >= bbo_ts);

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
            // A newer 10 ms BBO already updated top-of-book. Reconcile deeper levels
            // strictly behind the current BBO (including stale dirty keys whose dirty_ts <= ts_ms)
            // while never crossing the opposite side even if one side is empty.
            let best_bid = self.merged_bids.keys().next_back().copied();
            let best_ask = self.merged_asks.keys().next().copied();

            let mut bid_candidates: HashSet<PriceKey> = touched_bids.into_iter().collect();
            let stale_dirty_bids: Vec<PriceKey> = self
                .dirty_bids
                .iter()
                .filter(|&(key, &dirty_ts)| {
                    dirty_ts <= ts_ms
                        && best_bid.is_none_or(|bb| *key < bb)
                        && best_ask.is_none_or(|ba| *key < ba)
                })
                .map(|(&k, _)| k)
                .collect();
            bid_candidates.extend(stale_dirty_bids);
            let mut bid_keys: Vec<PriceKey> = bid_candidates.into_iter().collect();
            bid_keys.sort_unstable_by(|a, b| b.cmp(a));
            for key in bid_keys {
                if self.dirty_bids.get(&key).is_some_and(|&dirty_ts| dirty_ts > ts_ms) {
                    continue;
                }
                if best_bid.is_some_and(|bb| key >= bb) || best_ask.is_some_and(|ba| key >= ba) {
                    self.dirty_bids.entry(key).or_insert(i64::MIN);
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

            let mut ask_candidates: HashSet<PriceKey> = touched_asks.into_iter().collect();
            let stale_dirty_asks: Vec<PriceKey> = self
                .dirty_asks
                .iter()
                .filter(|&(key, &dirty_ts)| {
                    dirty_ts <= ts_ms
                        && best_ask.is_none_or(|ba| *key > ba)
                        && best_bid.is_none_or(|bb| *key > bb)
                })
                .map(|(&k, _)| k)
                .collect();
            ask_candidates.extend(stale_dirty_asks);
            let mut ask_keys: Vec<PriceKey> = ask_candidates.into_iter().collect();
            ask_keys.sort_unstable();
            for key in ask_keys {
                if self.dirty_asks.get(&key).is_some_and(|&dirty_ts| dirty_ts > ts_ms) {
                    continue;
                }
                if best_ask.is_some_and(|ba| key <= ba) || best_bid.is_some_and(|bb| key <= bb) {
                    self.dirty_asks.entry(key).or_insert(i64::MIN);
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

    /// Apply a `SNAPSHOT` message from the 10 ms BBO (`?depth=1`) stream.
    pub(crate) fn apply_bbo_snapshot(
        &mut self,
        seq: u64,
        ts_ms: i64,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    ) -> MergeOutcome {
        if !self.seeded {
            return MergeOutcome::None;
        }
        if self.last_bbo_seq.is_some_and(|prev| seq <= prev) {
            return MergeOutcome::None;
        }
        self.last_bbo_seq = Some(seq);
        if self.last_full_ts_ms.is_some_and(|full_ts| ts_ms < full_ts) {
            return MergeOutcome::None;
        }
        if self.last_bbo_ts_ms.is_some_and(|prev_ts| ts_ms < prev_ts) {
            return MergeOutcome::None;
        }

        let bid = best_bid.and_then(|l| {
            let key = PriceKey::from_f64(l.price)?;
            (l.size.is_finite() && l.size > 0.0).then_some((key, l.size))
        });
        let ask = best_ask.and_then(|l| {
            let key = PriceKey::from_f64(l.price)?;
            (l.size.is_finite() && l.size > 0.0).then_some((key, l.size))
        });
        // Never allow a crossed/locked BBO to corrupt the merged book.
        if let (Some((bp, _)), Some((ap, _))) = (bid, ask)
            && bp >= ap
        {
            return MergeOutcome::None;
        }

        self.last_bbo_ts_ms = Some(ts_ms);
        let mut changes = Vec::new();

        // Update bid side: prune any resting bid strictly above `bp`, then set `bp`.
        if let Some((bp, bq)) = bid {
            let stale_above: Vec<PriceKey> = self
                .merged_bids
                .range((std::ops::Bound::Excluded(bp), std::ops::Bound::Unbounded))
                .map(|(&k, _)| k)
                .collect();
            for key in stale_above {
                self.merged_bids.remove(&key);
                self.dirty_bids.insert(key, ts_ms);
                changes.push(LevelChange {
                    side: Side::Buy,
                    price: key.to_f64(),
                    size: 0.0,
                });
            }
            if self.merged_bids.get(&bp).copied() != Some(bq) {
                self.merged_bids.insert(bp, bq);
                self.dirty_bids.insert(bp, ts_ms);
                changes.push(LevelChange {
                    side: Side::Buy,
                    price: bp.to_f64(),
                    size: bq,
                });
            }
            // Guard against any resting ask at or below the new best bid (if ask was omitted).
            if ask.is_none() {
                let crossed_asks: Vec<PriceKey> = self
                    .merged_asks
                    .range(..=bp)
                    .map(|(&k, _)| k)
                    .collect();
                for key in crossed_asks {
                    self.merged_asks.remove(&key);
                    self.dirty_asks.insert(key, ts_ms);
                    changes.push(LevelChange {
                        side: Side::Sell,
                        price: key.to_f64(),
                        size: 0.0,
                    });
                }
            }
        }

        // Update ask side: prune any resting ask strictly below `ap`, then set `ap`.
        if let Some((ap, aq)) = ask {
            let stale_below: Vec<PriceKey> = self
                .merged_asks
                .range(..ap)
                .map(|(&k, _)| k)
                .collect();
            for key in stale_below {
                self.merged_asks.remove(&key);
                self.dirty_asks.insert(key, ts_ms);
                changes.push(LevelChange {
                    side: Side::Sell,
                    price: key.to_f64(),
                    size: 0.0,
                });
            }
            if self.merged_asks.get(&ap).copied() != Some(aq) {
                self.merged_asks.insert(ap, aq);
                self.dirty_asks.insert(ap, ts_ms);
                changes.push(LevelChange {
                    side: Side::Sell,
                    price: ap.to_f64(),
                    size: aq,
                });
            }
            if bid.is_none() {
                let crossed_bids: Vec<PriceKey> = self
                    .merged_bids
                    .range(ap..)
                    .map(|(&k, _)| k)
                    .collect();
                for key in crossed_bids {
                    self.merged_bids.remove(&key);
                    self.dirty_bids.insert(key, ts_ms);
                    changes.push(LevelChange {
                        side: Side::Buy,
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

    /// Forget everything, as on a lost connection. Returns whether there was a
    /// book to forget.
    pub(crate) fn reset(&mut self) -> bool {
        let had_book = std::mem::take(&mut self.seeded);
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
        had_book
    }
}
