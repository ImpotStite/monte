//! Bybit's book, merged from several depths of the same venue stream.
//!
//! Bybit sends a book at fixed depths, each on its own cadence, for spot and
//! linear alike: 1 level every 10 ms, 50 every 20 ms, 200 every 100 ms and
//! 1000 every 200 ms. No one depth is both deep and fresh: 50 levels of the
//! BTCUSDT perp reach about 1.5 bps, and 1000 levels change only five times a
//! second. The recorder subscribes to several and keeps each depth's book as
//! Bybit specifies it (a snapshot, then deltas), then merges them: each price
//! comes from the most recently generated book whose window reaches it.
//!
//! - A depth's window runs from its best bid down to its lowest bid, and from
//!   its best ask up to its highest ask, and includes everything better than
//!   its best price: a fresher book saying the best bid is 100 says nothing
//!   rests above it. A side holding fewer levels than the depth is the whole
//!   side, and reaches every price.
//! - "Most recently generated" is Bybit's cross sequence `seq`, which Bybit
//!   documents for comparing depths. Arrival order is not: a 1000-level
//!   message often arrives after a shallower one generated later.
//! - Each depth keeps its own book because a truncated book deletes a level
//!   that only left its window. Applied to one shared book, as
//!   hftbacktest's fused depth does, that delete removes a level that is
//!   still resting.
//!
//! Over five minutes of BTC, ETH and MON spot and perp on 2026-10-28, depths
//! reporting the same `seq` agreed on every level they shared, and the merged
//! book's top 50 levels matched the next 1000-level message 54-85% of the
//! time, against at most 11% for the 1000-level book alone.

use crate::level_events::Level;
pub(super) use crate::merged_book::MergedUpdate;
use crate::merged_book::{Levels, MergedBook as DepthMerger};
use anyhow::{Result, bail};

/// The depths Bybit serves for spot and linear books.
pub(super) const BYBIT_DEPTHS: [u16; 4] = [1, 50, 200, 1000];

/// One depth's `orderbook` message.
pub(super) struct DepthMessage {
    pub depth: u16,
    pub snapshot: bool,
    pub seq: Option<i64>,
    pub update_id: Option<i64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

/// The result of applying one message.
#[derive(Debug, PartialEq)]
pub(super) struct Applied {
    pub update: MergedUpdate,
    /// The message's depth skipped a delta, so its book is dropped until a
    /// new venue snapshot; the recorder resubscribes to get one.
    pub lost_delta: bool,
    /// Whether the message was applied to a synced depth book (false when
    /// dropped because the depth was unsynced or lost a delta).
    pub accepted: bool,
}

pub(super) struct MergedBook {
    inner: DepthMerger,
    // Update IDs are consecutive within a depth, unlike the cross-depth seq.
    update_ids: Vec<Option<i64>>,
}

impl MergedBook {
    pub(super) fn new(depths: &[u16]) -> Self {
        Self {
            inner: DepthMerger::all_windows(depths),
            update_ids: vec![None; depths.len()],
        }
    }

    pub(super) fn apply(&mut self, message: DepthMessage) -> Result<Applied> {
        let Some(index) = self
            .inner
            .books
            .iter()
            .position(|book| book.depth == message.depth)
        else {
            bail!("Bybit orderbook depth {} is not subscribed", message.depth);
        };
        let book = &mut self.inner.books[index];
        // The prices whose level in this book the message may change.
        let mut touched_bids: Vec<u64> = message.bids.iter().map(|l| l.price.to_bits()).collect();
        let mut touched_asks: Vec<u64> = message.asks.iter().map(|l| l.price.to_bits()).collect();
        let mut lost_delta = false;
        if message.snapshot {
            touched_bids.extend(book.bids.keys());
            touched_asks.extend(book.asks.keys());
            book.bids.clear();
            book.asks.clear();
            book.synced = true;
        } else if !book.synced {
            // Deltas still arriving for a book already dropped.
            return Ok(Applied {
                update: MergedUpdate::Changes(Vec::new()),
                lost_delta: false,
                accepted: false,
            });
        } else if let (Some(previous), Some(update_id)) =
            (self.update_ids[index], message.update_id)
            && update_id != previous + 1
        {
            // The book leaves the merge whole, so the change of owners
            // covers every price it supplied.
            book.bids.clear();
            book.asks.clear();
            book.synced = false;
            lost_delta = true;
        }
        let accepted = book.synced;
        if book.synced {
            for level in &message.bids {
                set_level(&mut book.bids, level.price, level.size);
            }
            for level in &message.asks {
                set_level(&mut book.asks, level.price, level.size);
            }
            book.seq = message.seq;
            self.update_ids[index] = message.update_id;
        }
        // A shallow book restarting says nothing new about the depth beyond
        // it, and depth 1 sends nothing but venue snapshots.
        let restarted = message.snapshot && message.depth > 1;
        Ok(Applied {
            update: self
                .inner
                .merge(restarted, index, [touched_bids, touched_asks]),
            lost_delta,
            accepted,
        })
    }

    /// Drop every depth, as on a lost connection: an empty `Snapshot` if the
    /// merged book had started, else no change.
    pub(super) fn invalidate_all(&mut self) -> MergedUpdate {
        self.update_ids.fill(None);
        self.inner.invalidate_all()
    }

    pub(super) fn is_started(&self) -> bool {
        self.inner.is_started()
    }

    pub(super) fn image(&self) -> Option<(Vec<Level>, Vec<Level>)> {
        self.inner.image()
    }

    pub(super) fn seq(&self) -> Option<i64> {
        self.inner.seq()
    }
}

fn set_level(side: &mut Levels, price: f64, size: f64) {
    if size > 0.0 {
        side.insert(price.to_bits(), size);
    } else {
        side.remove(&price.to_bits());
    }
}

#[cfg(test)]
#[path = "merged_book_tests.rs"]
mod tests;
