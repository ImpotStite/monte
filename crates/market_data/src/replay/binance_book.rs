//! Shared Binance order-book normalizer for live publishing and historical replay.
//!
//! Binance delivers full depth on `@depth@100ms` (or `@depth20@100ms` / Spot
//! SBE `@depth`), optional USD-M fast depth on `@depth@0ms`, and real-time
//! top-of-book updates on `@bookTicker` / Spot SBE `@bestBidAsk`. All three
//! share the same monotonic order-book `updateId` (`u`) sequence on Spot and
//! USD-M Futures (Spot JSON `@bookTicker` carries no venue timestamp at all).
//!
//! [`BinanceBookState`] maintains the canonical multi-level book strictly from
//! `Snapshot` and canonical `L2Update` events, overlays fresher `@depth@0ms`
//! fast diffs and `Bbo` updates (`u > latest`) as compact level deltas,
//! preserves fresher overlays when older depth frames or minute images arrive,
//! and reconciles every overlaid price back to the canonical raw book once
//! depth catches up.

use crate::level_events::{Level, LevelChange};
use crate::live_publish::{LiveBookLevel, LiveMarketDataUpdate, LiveSide};
use crate::local_book::LocalBook;
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate};
use std::collections::BTreeMap;

/// Map key for a `(side, price)` pair: `false` for `Buy`, `true` for `Sell`,
/// paired with IEEE 754 price bits (positive finite prices order identically).
type PriceKey = (bool, u64);

#[inline]
fn price_key(side: Side, price: f64) -> PriceKey {
    (matches!(side, Side::Sell), price.to_bits())
}

#[inline]
fn key_to_side_price((is_sell, bits): PriceKey) -> (Side, f64) {
    (
        if is_sell { Side::Sell } else { Side::Buy },
        f64::from_bits(bits),
    )
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct SavedBbo {
    update_id: i64,
    bid_price: f64,
    bid_size: f64,
    ask_price: f64,
    ask_size: f64,
}

/// One Binance market's book state shared between live publishing and replay.
#[derive(Default)]
pub(crate) struct BinanceBookState {
    /// Raw book maintained strictly from canonical `Snapshot` and `L2Update` events.
    raw_book: LocalBook,
    /// Whether `raw_book` has been seeded by a non-empty `Snapshot`.
    seeded: bool,
    /// Latest `source_sequence` (`u`) applied from canonical `Snapshot` or `L2Update`.
    last_depth_update_id: Option<i64>,
    /// Latest `source_sequence` (`u`) applied from a USD-M `@depth@0ms`
    /// fast-path diff ahead of `last_depth_update_id`, if any.
    last_fast_depth_update_id: Option<i64>,
    /// Freshest `Bbo` overlay ahead of depth, if any.
    last_bbo: Option<SavedBbo>,
    /// Prices where the consumer's overlaid view may differ from `raw_book`
    /// (due to either `@bookTicker` BBO or `@depth@0ms` fast depth).
    /// Cleared and reconciled whenever canonical depth catches up.
    overlaid: BTreeMap<PriceKey, f64>,
    /// Prices modified by the active `Bbo` overlay since the last depth update
    /// that cleared `last_bbo`, mapped to their pre-BBO consumer size.
    bbo_touched: BTreeMap<PriceKey, f64>,
}

impl BinanceBookState {
    /// The raw canonical `@depth` book image, untouched by `@bookTicker` or
    /// `@depth@0ms` overlays, for archiving periodic minute snapshots.
    pub(crate) fn raw_book_image(&self) -> (Vec<Level>, Vec<Level>) {
        self.raw_book.image()
    }

    /// Build a live minute-image `BookSnapshot` reflecting the current consumer
    /// book (`raw_book` overlaid with any active `@depth@0ms` / `@bookTicker`
    /// deltas) without mutating `raw_book` or clearing active overlays.
    /// Valid feeds skip tagged images unless reseeding. The book timestamp
    /// can predate a newer trade or BBO without triggering a venue snapshot warning.
    pub(crate) fn minute_image_live(
        &self,
        timestamp: Timestamp,
        instrument: InstrumentId,
    ) -> Vec<LiveMarketDataUpdate> {
        let (bids, asks) = self.merged_image();
        let snapshot = BookSnapshot::new(
            timestamp,
            instrument,
            feed_levels_slice(&bids),
            feed_levels_slice(&asks),
        );
        vec![LiveMarketDataUpdate::Update(Box::new(
            MarketDataUpdate::recorder_book_snapshot(snapshot),
        ))]
    }

    /// Whether any fast overlay (`@bookTicker` or `@depth@0ms`) is currently
    /// ahead of the canonical depth book.
    pub(crate) fn has_active_overlay(&self) -> bool {
        self.last_bbo.is_some()
            || self.last_fast_depth_update_id.is_some()
            || !self.overlaid.is_empty()
    }

    /// Whether a `@bookTicker` overlay is currently ahead of depth.
    #[cfg(test)]
    pub(crate) fn has_active_bbo(&self) -> bool {
        self.last_bbo.is_some()
    }

    /// Latest order-book `updateId` (`u`) reflected in the consumer book across
    /// canonical depth, fast depth, and BBO.
    pub(crate) fn latest_update_id(&self) -> Option<i64> {
        [
            self.last_depth_update_id,
            self.last_fast_depth_update_id,
            self.last_bbo.map(|b| b.update_id),
        ]
        .into_iter()
        .flatten()
        .max()
    }

    /// Apply a `Snapshot` event (REST seed, archived minute image, partial-depth
    /// image, or empty gap marker) and return the normalized `(bids, asks)` to emit.
    pub(crate) fn apply_snapshot(
        &mut self,
        source_sequence: Option<i64>,
        bids: &[Level],
        asks: &[Level],
    ) -> (Vec<Level>, Vec<Level>) {
        if bids.is_empty() && asks.is_empty() {
            self.raw_book.clear();
            self.seeded = false;
            self.last_depth_update_id = None;
            self.last_fast_depth_update_id = None;
            self.last_bbo = None;
            self.overlaid.clear();
            self.bbo_touched.clear();
            return (Vec::new(), Vec::new());
        }

        // If we are already seeded and a minute snapshot carries an older
        // canonical `u` than an active `@depth@0ms` fast overlay (e.g. during
        // replay of an archived minute image), keep the fast/BBO overlays intact
        // so consumers never revert backwards.
        if self.seeded
            && let (Some(snap_u), Some(fast_u)) = (source_sequence, self.last_fast_depth_update_id)
            && snap_u < fast_u
        {
            self.raw_book.reset(bids, asks);
            self.last_depth_update_id = Some(
                self.last_depth_update_id
                    .map_or(snap_u, |last| last.max(snap_u)),
            );
            return self.merged_image();
        }

        self.raw_book.reset(bids, asks);
        self.seeded = true;
        self.last_depth_update_id = source_sequence;
        self.last_fast_depth_update_id = None;

        if let (Some(snap_u), Some(saved)) = (source_sequence, self.last_bbo)
            && snap_u < saved.update_id
        {
            return self.overlaid_snapshot(saved);
        }

        self.last_bbo = None;
        self.overlaid.clear();
        self.bbo_touched.clear();
        (bids.to_vec(), asks.to_vec())
    }

    /// Apply a canonical `L2Update` diff (`@depth@100ms` or SBE `@depth`) to
    /// `raw_book` and return the normalized level changes to emit to consumers.
    pub(crate) fn apply_l2_update(
        &mut self,
        source_sequence: Option<i64>,
        changes: &[LevelChange],
    ) -> Vec<LevelChange> {
        // Fast path: no active BBO or fast-depth overlay.
        if self.last_bbo.is_none()
            && self.last_fast_depth_update_id.is_none()
            && self.overlaid.is_empty()
        {
            self.raw_book.apply(changes);
            if let Some(u) = source_sequence {
                self.last_depth_update_id =
                    Some(self.last_depth_update_id.map_or(u, |last| last.max(u)));
            }
            return changes.to_vec();
        }

        // If fast depth (`@depth@0ms`) is strictly ahead of this canonical
        // diff, consumers already have all changes through `fast_u`. Preserve
        // the `overlaid` invariant by recording the current consumer size for
        // any price `raw_book.apply(changes)` is about to mutate.
        if let (Some(u), Some(fast_u)) = (source_sequence, self.last_fast_depth_update_id)
            && u < fast_u
        {
            for change in changes {
                let csz = self.consumer_size(change.side, change.price);
                self.set_overlaid(change.side, change.price, csz);
            }
            self.raw_book.apply(changes);
            self.last_depth_update_id =
                Some(self.last_depth_update_id.map_or(u, |last| last.max(u)));
            return Vec::new();
        }

        let caught_up_exact_fast =
            source_sequence.is_some() && source_sequence == self.last_fast_depth_update_id;
        self.last_fast_depth_update_id = None;

        // If a BBO overlay is still strictly ahead of this canonical diff,
        // emit only deeper levels (unless exact-fast already emitted them) and
        // preserve `overlaid` + `bbo_touched` for every suppressed price before
        // mutating `raw_book`.
        if let Some(saved) = self.last_bbo
            && source_sequence.is_some_and(|u| u < saved.update_id)
        {
            let mut out = Vec::with_capacity(changes.len());
            for change in changes {
                let shadowed = match change.side {
                    Side::Buy => change.price >= saved.bid_price,
                    Side::Sell => change.price <= saved.ask_price,
                };
                if caught_up_exact_fast || shadowed {
                    let csz = self.consumer_size(change.side, change.price);
                    self.set_overlaid(change.side, change.price, csz);
                    if !caught_up_exact_fast {
                        self.upsert_bbo_touched(change.side, change.price, change.size);
                    }
                } else {
                    out.push(change.clone());
                    self.remove_overlaid(change.side, change.price);
                    self.remove_bbo_touched(change.side, change.price);
                }
            }
            self.raw_book.apply(changes);
            if let Some(u) = source_sequence {
                self.last_depth_update_id =
                    Some(self.last_depth_update_id.map_or(u, |last| last.max(u)));
            }
            return out;
        }

        // Canonical depth has caught up to (or passed) both fast depth and BBO:
        // apply `changes` to `raw_book` and reconcile every overlaid price back
        // to `raw_book` so no phantom level or reverted size can linger.
        self.raw_book.apply(changes);
        if let Some(u) = source_sequence {
            self.last_depth_update_id =
                Some(self.last_depth_update_id.map_or(u, |last| last.max(u)));
        }
        self.last_bbo = None;
        self.bbo_touched.clear();
        let mut overlaid = std::mem::take(&mut self.overlaid);
        let mut out = if caught_up_exact_fast {
            Vec::new()
        } else {
            for change in changes {
                overlaid.remove(&price_key(change.side, change.price));
            }
            changes.to_vec()
        };
        for (key, consumer_size) in overlaid {
            let (side, price) = key_to_side_price(key);
            let true_sz = self.raw_book.size_at(side, price);
            if true_sz != consumer_size {
                out.push(LevelChange {
                    side,
                    price,
                    size: true_sz,
                });
            }
        }
        out
    }

    /// Apply a USD-M `@depth@0ms` fast-path diff that continues or overlaps
    /// the depth held (`previous_final_update_id` is its `pu`), without mutating
    /// `raw_book`. Reconciled automatically when canonical `@depth@100ms`
    /// catches up, so any `@depth@0ms` gap or stall falls back seamlessly.
    ///
    /// A frame that starts after the last depth update held is dropped. The
    /// recorder never publishes one, but a replay can meet one: a minute image
    /// holds only the canonical book, so a replay seeded from it lacks the fast
    /// diffs the recorder had already applied. Accepting the next one would hide
    /// that hole when a canonical diff ends on the same id.
    pub(crate) fn apply_fast_l2_update(
        &mut self,
        source_sequence: i64,
        previous_final_update_id: Option<i64>,
        changes: &[LevelChange],
    ) -> Vec<LevelChange> {
        if !self.seeded {
            return Vec::new();
        }
        let latest_depth = match (self.last_depth_update_id, self.last_fast_depth_update_id) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        if latest_depth.is_some_and(|last| {
            source_sequence <= last || previous_final_update_id.is_none_or(|pu| pu > last)
        }) {
            return Vec::new();
        }
        self.last_fast_depth_update_id = Some(source_sequence);

        if let Some(saved) = self.last_bbo
            && source_sequence < saved.update_id
        {
            let mut out = Vec::new();
            for change in changes {
                let shadowed = match change.side {
                    Side::Buy => change.price >= saved.bid_price,
                    Side::Sell => change.price <= saved.ask_price,
                };
                if shadowed {
                    self.upsert_bbo_touched(change.side, change.price, change.size);
                } else {
                    self.remove_bbo_touched(change.side, change.price);
                    if self.consumer_size(change.side, change.price) != change.size {
                        out.push(change.clone());
                        self.set_overlaid(change.side, change.price, change.size);
                    }
                }
            }
            return out;
        }

        // Fast depth caught up to (or passed) `last_bbo`: clear `last_bbo` and
        // reconcile any transient BBO-only price not present in `changes` back
        // to its pre-BBO size so no phantom/crossed level lingers.
        self.last_bbo = None;
        let mut bbo_touched = std::mem::take(&mut self.bbo_touched);
        let mut out = Vec::with_capacity(changes.len() + bbo_touched.len());
        for change in changes {
            bbo_touched.remove(&price_key(change.side, change.price));
            if self.consumer_size(change.side, change.price) != change.size {
                out.push(change.clone());
                self.set_overlaid(change.side, change.price, change.size);
            }
        }
        for (key, pre_bbo_size) in bbo_touched {
            let (side, price) = key_to_side_price(key);
            if self.consumer_size(side, price) != pre_bbo_size {
                out.push(LevelChange {
                    side,
                    price,
                    size: pre_bbo_size,
                });
                self.set_overlaid(side, price, pre_bbo_size);
            }
        }
        out
    }

    /// Apply a `Bbo` (`@bookTicker` / SBE `@bestBidAsk`) update and return the
    /// minimal level deltas to emit. Returns an empty `Vec` when unseeded,
    /// invalid/crossed, stale (`u <= latest`), or a no-op repeating the top.
    pub(crate) fn apply_bbo(
        &mut self,
        source_sequence: Option<i64>,
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    ) -> Vec<LevelChange> {
        if !is_valid_bbo(bid_price, bid_size, ask_price, ask_size) || !self.seeded {
            return Vec::new();
        }
        if let (Some(u), Some(latest)) = (source_sequence, self.latest_update_id())
            && u <= latest
        {
            return Vec::new();
        }

        let mut deltas = Vec::new();
        self.apply_bbo_side(Side::Buy, bid_price, bid_size, &mut deltas);
        self.apply_bbo_side(Side::Sell, ask_price, ask_size, &mut deltas);
        if let Some(u) = source_sequence {
            self.last_bbo = Some(SavedBbo {
                update_id: u,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            });
        }
        deltas
    }

    /// Live-stream fast-depth (`@depth@0ms`) normalization.
    pub(crate) fn apply_fast_l2_update_live(
        &mut self,
        source_sequence: i64,
        previous_final_update_id: Option<i64>,
        changes: &[LevelChange],
    ) -> Vec<LiveMarketDataUpdate> {
        let changes = self.apply_fast_l2_update(source_sequence, previous_final_update_id, changes);
        live_deltas(&changes)
    }

    /// Live-stream `Snapshot` normalization.
    pub(crate) fn apply_snapshot_live(
        &mut self,
        source_sequence: Option<i64>,
        bids: &[Level],
        asks: &[Level],
    ) -> Vec<LiveMarketDataUpdate> {
        let (bids, asks) = self.apply_snapshot(source_sequence, bids, asks);
        vec![LiveMarketDataUpdate::BookSnapshot {
            bids: live_levels(&bids),
            asks: live_levels(&asks),
        }]
    }

    /// Live-stream `L2Update` normalization.
    pub(crate) fn apply_l2_update_live(
        &mut self,
        source_sequence: Option<i64>,
        changes: &[LevelChange],
    ) -> Vec<LiveMarketDataUpdate> {
        let changes = self.apply_l2_update(source_sequence, changes);
        live_deltas(&changes)
    }

    /// Live-stream `Bbo` normalization.
    pub(crate) fn apply_bbo_live(
        &mut self,
        source_sequence: Option<i64>,
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    ) -> Vec<LiveMarketDataUpdate> {
        let deltas = self.apply_bbo(source_sequence, bid_price, bid_size, ask_price, ask_size);
        live_deltas(&deltas)
    }

    /// Replay `Snapshot` normalization.
    pub(crate) fn apply_snapshot_replay(
        &mut self,
        timestamp: Timestamp,
        instrument: InstrumentId,
        source_sequence: Option<i64>,
        bids: &[Level],
        asks: &[Level],
    ) -> Vec<MarketDataUpdate> {
        if bids.is_empty() && asks.is_empty() {
            self.raw_book.clear();
            self.seeded = false;
            self.last_depth_update_id = None;
            self.last_fast_depth_update_id = None;
            self.last_bbo = None;
            self.overlaid.clear();
            self.bbo_touched.clear();
            return snapshot_replay_direct(timestamp, instrument, &[], &[]);
        }

        let preserves_fast = self.seeded
            && matches!(
                (source_sequence, self.last_fast_depth_update_id),
                (Some(snap_u), Some(fast_u)) if snap_u < fast_u
            );
        let preserves_bbo = matches!(
            (source_sequence, self.last_bbo),
            (Some(snap_u), Some(saved)) if snap_u < saved.update_id
        );

        if !preserves_fast && !preserves_bbo {
            self.raw_book.reset(bids, asks);
            self.seeded = true;
            self.last_depth_update_id = source_sequence;
            self.last_fast_depth_update_id = None;
            self.last_bbo = None;
            self.overlaid.clear();
            self.bbo_touched.clear();
            return snapshot_replay_direct(timestamp, instrument, bids, asks);
        }

        let (bids, asks) = self.apply_snapshot(source_sequence, bids, asks);
        snapshot_replay_direct(timestamp, instrument, &bids, &asks)
    }

    /// Replay canonical `L2Update` normalization.
    pub(crate) fn apply_l2_update_replay(
        &mut self,
        timestamp: Timestamp,
        instrument: InstrumentId,
        source_sequence: Option<i64>,
        changes: &[LevelChange],
    ) -> Vec<MarketDataUpdate> {
        if self.last_bbo.is_none()
            && self.last_fast_depth_update_id.is_none()
            && self.overlaid.is_empty()
        {
            self.raw_book.apply(changes);
            if let Some(u) = source_sequence {
                self.last_depth_update_id =
                    Some(self.last_depth_update_id.map_or(u, |last| last.max(u)));
            }
            return deltas_replay_direct(timestamp, instrument, changes);
        }
        let changes = self.apply_l2_update(source_sequence, changes);
        deltas_replay_direct(timestamp, instrument, &changes)
    }

    /// Replay fast-depth (`@depth@0ms`) `L2Update` normalization.
    pub(crate) fn apply_fast_l2_update_replay(
        &mut self,
        timestamp: Timestamp,
        instrument: InstrumentId,
        source_sequence: i64,
        previous_final_update_id: Option<i64>,
        changes: &[LevelChange],
    ) -> Vec<MarketDataUpdate> {
        let changes = self.apply_fast_l2_update(source_sequence, previous_final_update_id, changes);
        deltas_replay_direct(timestamp, instrument, &changes)
    }

    /// Replay `Bbo` normalization.
    pub(crate) fn apply_bbo_replay(
        &mut self,
        timestamp: Timestamp,
        instrument: InstrumentId,
        source_sequence: Option<i64>,
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    ) -> Vec<MarketDataUpdate> {
        let deltas = self.apply_bbo(source_sequence, bid_price, bid_size, ask_price, ask_size);
        deltas_replay_direct(timestamp, instrument, &deltas)
    }

    /// Build the current consumer book image (`raw_book` merged with `overlaid`)
    /// without mutating `self`.
    fn merged_image(&self) -> (Vec<Level>, Vec<Level>) {
        let (mut bids, mut asks) = self.raw_book.image();
        if self.overlaid.is_empty() {
            return (bids, asks);
        }
        for (&key, &consumer_size) in &self.overlaid {
            let (side, price) = key_to_side_price(key);
            let side_vec = match side {
                Side::Buy => &mut bids,
                Side::Sell => &mut asks,
            };
            if let Some(pos) = side_vec
                .iter()
                .position(|l| l.price.to_bits() == price.to_bits())
            {
                if consumer_size > 0.0 {
                    side_vec[pos].size = consumer_size;
                } else {
                    side_vec.remove(pos);
                }
            } else if consumer_size > 0.0 {
                side_vec.push(Level {
                    price,
                    size: consumer_size,
                });
            }
        }
        bids.sort_by(|a, b| b.price.total_cmp(&a.price));
        asks.sort_by(|a, b| a.price.total_cmp(&b.price));
        (bids, asks)
    }

    fn overlaid_snapshot(&mut self, saved: SavedBbo) -> (Vec<Level>, Vec<Level>) {
        let (raw_bids, raw_asks) = self.raw_book.image();
        self.overlaid.clear();
        self.bbo_touched.clear();

        let mut bids = Vec::with_capacity(raw_bids.len() + 1);
        bids.push(Level {
            price: saved.bid_price,
            size: saved.bid_size,
        });
        for level in raw_bids {
            if level.price > saved.bid_price {
                self.record_bbo_touched(Side::Buy, level.price, level.size);
                self.set_overlaid(Side::Buy, level.price, 0.0);
            } else if level.price < saved.bid_price {
                bids.push(level);
            }
        }
        let raw_bid_sz = self.raw_book.size_at(Side::Buy, saved.bid_price);
        if raw_bid_sz != saved.bid_size {
            self.record_bbo_touched(Side::Buy, saved.bid_price, raw_bid_sz);
            self.set_overlaid(Side::Buy, saved.bid_price, saved.bid_size);
        }

        let mut asks = Vec::with_capacity(raw_asks.len() + 1);
        asks.push(Level {
            price: saved.ask_price,
            size: saved.ask_size,
        });
        for level in raw_asks {
            if level.price < saved.ask_price {
                self.record_bbo_touched(Side::Sell, level.price, level.size);
                self.set_overlaid(Side::Sell, level.price, 0.0);
            } else if level.price > saved.ask_price {
                asks.push(level);
            }
        }
        let raw_ask_sz = self.raw_book.size_at(Side::Sell, saved.ask_price);
        if raw_ask_sz != saved.ask_size {
            self.record_bbo_touched(Side::Sell, saved.ask_price, raw_ask_sz);
            self.set_overlaid(Side::Sell, saved.ask_price, saved.ask_size);
        }

        (bids, asks)
    }

    fn apply_bbo_side(&mut self, side: Side, price: f64, size: f64, deltas: &mut Vec<LevelChange>) {
        use std::ops::Bound;
        let mut better = self.raw_book.levels_better_than(side, price);
        let bits = price.to_bits();
        let overlaid_range = match side {
            Side::Buy => self
                .overlaid
                .range((Bound::Excluded((false, bits)), Bound::Excluded((true, 0)))),
            Side::Sell => self
                .overlaid
                .range((Bound::Included((true, 0)), Bound::Excluded((true, bits)))),
        };
        for (&(_, entry_bits), &consumer_size) in overlaid_range {
            if consumer_size > 0.0 && !better.iter().any(|p| p.to_bits() == entry_bits) {
                better.push(f64::from_bits(entry_bits));
            }
        }
        for p in better {
            let cur = self.consumer_size(side, p);
            if cur > 0.0 {
                self.record_bbo_touched(side, p, cur);
                deltas.push(LevelChange {
                    side,
                    price: p,
                    size: 0.0,
                });
                self.set_overlaid(side, p, 0.0);
            }
        }
        let cur = self.consumer_size(side, price);
        if cur != size {
            self.record_bbo_touched(side, price, cur);
            deltas.push(LevelChange { side, price, size });
            self.set_overlaid(side, price, size);
        }
    }

    fn record_bbo_touched(&mut self, side: Side, price: f64, pre_bbo_size: f64) {
        self.bbo_touched
            .entry(price_key(side, price))
            .or_insert(pre_bbo_size);
    }

    fn upsert_bbo_touched(&mut self, side: Side, price: f64, depth_size: f64) {
        self.bbo_touched.insert(price_key(side, price), depth_size);
    }

    fn remove_bbo_touched(&mut self, side: Side, price: f64) {
        self.bbo_touched.remove(&price_key(side, price));
    }

    fn consumer_size(&self, side: Side, price: f64) -> f64 {
        if let Some(&consumer_size) = self.overlaid.get(&price_key(side, price)) {
            return consumer_size;
        }
        self.raw_book.size_at(side, price)
    }

    fn set_overlaid(&mut self, side: Side, price: f64, consumer_size: f64) {
        self.overlaid.insert(price_key(side, price), consumer_size);
    }

    fn remove_overlaid(&mut self, side: Side, price: f64) {
        self.overlaid.remove(&price_key(side, price));
    }
}

pub(crate) fn is_valid_bbo(bid_price: f64, bid_size: f64, ask_price: f64, ask_size: f64) -> bool {
    bid_price.is_finite()
        && bid_price > 0.0
        && bid_size.is_finite()
        && bid_size > 0.0
        && ask_price.is_finite()
        && ask_price > 0.0
        && ask_size.is_finite()
        && ask_size > 0.0
        && bid_price <= ask_price
}

fn live_levels(levels: &[Level]) -> Vec<LiveBookLevel> {
    levels
        .iter()
        .map(|level| LiveBookLevel::new(level.price, level.size))
        .collect()
}

fn live_deltas(changes: &[LevelChange]) -> Vec<LiveMarketDataUpdate> {
    changes
        .iter()
        .map(|change| LiveMarketDataUpdate::BookDelta {
            side: LiveSide::from(change.side),
            price: change.price,
            qty_before: None,
            qty_after: change.size,
            level: None,
        })
        .collect()
}

/// Emit a replay `BookSnapshot` directly from level slices without touching
/// `LocalBook` (used when no `@bookTicker` or `@depth@0ms` overlay is active).
pub(crate) fn snapshot_replay_direct(
    timestamp: Timestamp,
    instrument: InstrumentId,
    bids: &[Level],
    asks: &[Level],
) -> Vec<MarketDataUpdate> {
    vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
        timestamp,
        instrument,
        feed_levels_slice(bids),
        feed_levels_slice(asks),
    ))]
}

/// Emit a replay `MultiLevelBookUpdate` directly from level-change slices
/// without touching `LocalBook`.
pub(crate) fn deltas_replay_direct(
    timestamp: Timestamp,
    instrument: InstrumentId,
    changes: &[LevelChange],
) -> Vec<MarketDataUpdate> {
    if changes.is_empty() {
        return Vec::new();
    }
    let updates = changes
        .iter()
        .map(|change| BookUpdate::new(timestamp, change.side, change.price, 0.0, change.size))
        .collect();
    vec![MarketDataUpdate::multi_level_book_update(
        instrument,
        MultiLevelBookUpdate::new(timestamp, updates),
    )]
}

fn feed_levels_slice(levels: &[Level]) -> Vec<FeedBookLevel> {
    levels
        .iter()
        .map(|level| FeedBookLevel::aggregate(level.price, level.size))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lvl(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    fn chg(side: Side, price: f64, size: f64) -> LevelChange {
        LevelChange { side, price, size }
    }

    fn apply_to_consumer(book: &mut LocalBook, changes: &[LevelChange]) {
        book.apply(changes);
    }

    #[test]
    fn bbo_ignored_before_seed_and_when_stale_or_invalid() {
        let mut state = BinanceBookState::default();
        assert!(state.apply_bbo(Some(10), 100.0, 2.0, 101.0, 3.0).is_empty());

        state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(99.0, 4.0)],
            &[lvl(101.0, 6.0), lvl(102.0, 7.0)],
        );
        assert!(
            state
                .apply_bbo(Some(100), 100.5, 1.0, 101.0, 6.0)
                .is_empty()
        );
        assert!(state.apply_bbo(Some(99), 100.5, 1.0, 101.0, 6.0).is_empty());
        assert!(
            state
                .apply_bbo(Some(101), 102.0, 1.0, 101.0, 1.0)
                .is_empty()
        );
        assert!(state.apply_bbo(Some(101), 0.0, 1.0, 101.0, 1.0).is_empty());
        assert!(
            state
                .apply_bbo(Some(101), 100.0, 0.0, 101.0, 1.0)
                .is_empty()
        );
        assert!(
            state
                .apply_bbo(Some(101), f64::NAN, 1.0, 101.0, 1.0)
                .is_empty()
        );
        assert!(
            state
                .apply_bbo(Some(105), 100.0, 5.0, 101.0, 6.0)
                .is_empty()
        );
        assert!(
            state
                .apply_bbo(Some(104), 100.5, 1.0, 101.0, 6.0)
                .is_empty()
        );
    }

    #[test]
    fn bbo_drops_strictly_better_levels_and_updates_top() {
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(99.5, 3.0), lvl(99.0, 4.0)],
            &[lvl(101.0, 6.0), lvl(101.5, 2.0), lvl(102.0, 7.0)],
        );
        consumer.reset(&bids, &asks);

        let deltas = state.apply_bbo(Some(105), 99.0, 8.0, 102.0, 9.0);
        apply_to_consumer(&mut consumer, &deltas);
        assert_eq!(
            consumer.image(),
            (vec![lvl(99.0, 8.0)], vec![lvl(102.0, 9.0)])
        );
        assert_eq!(
            state.raw_book_image(),
            (
                vec![lvl(100.0, 5.0), lvl(99.5, 3.0), lvl(99.0, 4.0)],
                vec![lvl(101.0, 6.0), lvl(101.5, 2.0), lvl(102.0, 7.0)],
            )
        );
    }

    #[test]
    fn older_depth_diff_updates_l2_without_reverting_fresher_bbo() {
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(98.0, 2.0)],
            &[lvl(101.0, 6.0), lvl(103.0, 3.0)],
        );
        consumer.reset(&bids, &asks);

        let deltas = state.apply_bbo(Some(110), 99.0, 4.0, 102.0, 5.0);
        apply_to_consumer(&mut consumer, &deltas);
        assert_eq!(consumer.best_bid(), Some(99.0));
        assert_eq!(consumer.best_ask(), Some(102.0));

        let diff_out = state.apply_l2_update(
            Some(105),
            &[
                chg(Side::Buy, 100.5, 1.0),
                chg(Side::Buy, 99.0, 99.0),
                chg(Side::Buy, 98.0, 7.0),
                chg(Side::Sell, 101.5, 1.0),
                chg(Side::Sell, 103.0, 8.0),
            ],
        );
        apply_to_consumer(&mut consumer, &diff_out);

        assert_eq!(
            consumer.image(),
            (
                vec![lvl(99.0, 4.0), lvl(98.0, 7.0)],
                vec![lvl(102.0, 5.0), lvl(103.0, 8.0)],
            )
        );
    }

    #[test]
    fn caught_up_depth_diff_reconciles_phantom_bbo_levels_and_reverted_sizes() {
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(99.0, 4.0)],
            &[lvl(101.0, 6.0), lvl(102.0, 7.0)],
        );
        consumer.reset(&bids, &asks);

        let d1 = state.apply_bbo(Some(102), 100.5, 2.0, 101.0, 9.0);
        apply_to_consumer(&mut consumer, &d1);
        let d2 = state.apply_bbo(Some(104), 100.2, 1.0, 101.0, 9.0);
        apply_to_consumer(&mut consumer, &d2);
        let d3 = state.apply_bbo(Some(106), 100.3, 3.0, 101.0, 9.0);
        apply_to_consumer(&mut consumer, &d3);

        let diff_out = state.apply_l2_update(Some(110), &[chg(Side::Buy, 99.0, 10.0)]);
        apply_to_consumer(&mut consumer, &diff_out);

        assert!(!state.has_active_bbo());
        assert_eq!(
            consumer.image(),
            state.raw_book_image(),
            "consumer must be bit-for-bit identical to raw_book once depth catches up"
        );
    }

    #[test]
    fn older_snapshot_preserves_fresher_bbo_and_empty_snapshot_clears_overlay() {
        let mut state = BinanceBookState::default();
        state.apply_snapshot(Some(100), &[lvl(100.0, 5.0)], &[lvl(101.0, 6.0)]);
        let _ = state.apply_bbo(Some(110), 100.5, 2.0, 101.5, 3.0);

        let (bids, asks) = state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(99.0, 4.0)],
            &[lvl(101.0, 6.0), lvl(102.0, 7.0)],
        );
        assert_eq!(bids, vec![lvl(100.5, 2.0), lvl(100.0, 5.0), lvl(99.0, 4.0)]);
        assert_eq!(asks, vec![lvl(101.5, 3.0), lvl(102.0, 7.0)]);
        assert!(state.has_active_bbo());

        let (bids, asks) = state.apply_snapshot(None, &[], &[]);
        assert!(bids.is_empty() && asks.is_empty());
        assert!(!state.has_active_bbo());
        assert!(
            state
                .apply_bbo(Some(120), 100.5, 2.0, 101.5, 3.0)
                .is_empty()
        );
    }

    #[test]
    fn fast_depth_arbitrates_ahead_of_canonical_and_reconciles_on_catchup() {
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(99.0, 4.0)],
            &[lvl(101.0, 6.0), lvl(102.0, 7.0)],
        );
        consumer.reset(&bids, &asks);

        let fast1 = state.apply_fast_l2_update(
            103,
            Some(100),
            &[chg(Side::Buy, 100.5, 2.0), chg(Side::Buy, 99.0, 8.0)],
        );
        apply_to_consumer(&mut consumer, &fast1);
        assert_eq!(consumer.best_bid(), Some(100.5));
        assert_eq!(consumer.size_at(Side::Buy, 99.0), 8.0);
        assert_eq!(state.raw_book_image().0[0], lvl(100.0, 5.0));

        assert!(
            state
                .apply_bbo(Some(102), 100.6, 1.0, 101.0, 6.0)
                .is_empty()
        );
        let bbo = state.apply_bbo(Some(105), 100.6, 1.0, 101.0, 6.0);
        apply_to_consumer(&mut consumer, &bbo);
        assert_eq!(consumer.best_bid(), Some(100.6));

        let fast2 = state.apply_fast_l2_update(
            104,
            Some(103),
            &[chg(Side::Buy, 100.6, 99.0), chg(Side::Buy, 99.0, 9.0)],
        );
        apply_to_consumer(&mut consumer, &fast2);
        assert_eq!(consumer.size_at(Side::Buy, 100.6), 1.0);
        assert_eq!(consumer.size_at(Side::Buy, 99.0), 9.0);

        let canonical = state.apply_l2_update(Some(110), &[chg(Side::Buy, 99.0, 9.0)]);
        apply_to_consumer(&mut consumer, &canonical);
        assert!(!state.has_active_overlay());
        assert_eq!(
            consumer.image(),
            state.raw_book_image(),
            "canonical catch-up must remove phantom levels and match raw_book exactly"
        );
    }

    #[test]
    fn canonical_diff_matching_fast_depth_emits_no_redundant_updates() {
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(Some(100), &[lvl(100.0, 5.0)], &[lvl(101.0, 6.0)]);
        consumer.reset(&bids, &asks);

        let fast = state.apply_fast_l2_update(108, Some(100), &[chg(Side::Buy, 100.0, 9.0)]);
        apply_to_consumer(&mut consumer, &fast);

        let canonical = state.apply_l2_update(Some(108), &[chg(Side::Buy, 100.0, 9.0)]);
        assert!(
            canonical.is_empty(),
            "expected no redundant deltas, got {canonical:?}"
        );
        assert!(!state.has_active_overlay());
        assert_eq!(consumer.image(), state.raw_book_image());
    }

    #[test]
    fn minute_image_live_and_replay_preserve_active_fast_depth_and_bbo_overlays() {
        let mut state = BinanceBookState::default();
        state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(99.0, 4.0)],
            &[lvl(101.0, 6.0)],
        );
        let _ = state.apply_fast_l2_update(105, Some(100), &[chg(Side::Buy, 99.0, 8.0)]);
        let _ = state.apply_bbo(Some(108), 100.5, 2.0, 101.0, 6.0);

        // Live minute image must reflect fast depth (99.0 -> 8.0) + BBO (100.5 -> 2.0)
        // without clearing either overlay.
        let live_img = state.minute_image_live(42, InstrumentId::from("BINANCE.BTCUSDTP"));
        assert!(state.has_active_overlay());
        assert!(state.has_active_bbo());
        let bytes = crate::live_publish::encode_envelope(
            crate::live_publish::LiveEnvelopeMeta::new("BINANCE", "BTCUSDTP", 1, "session", 42, 42),
            live_img,
        );
        let packet = crate::live_consume::parse_market_data_envelope(&bytes)
            .unwrap()
            .unwrap()
            .packet
            .unwrap();
        assert_eq!(packet.timestamp(), 42);
        let update = &packet.updates()[0];
        assert!(update.is_recorder_book_snapshot());
        let bids = &update.as_book_snapshot().unwrap().bids;
        assert_eq!(bids[0].price, 100.5);
        assert_eq!(bids[0].quantity(), 2.0);
        assert_eq!(bids[2].price, 99.0);
        assert_eq!(bids[2].quantity(), 8.0);

        // Replaying an archived canonical minute snapshot (u=100 < fast_u=105)
        // must also preserve the active overlays rather than reverting.
        let (raw_bids, raw_asks) = state.raw_book_image();
        let (bids, _) = state.apply_snapshot(Some(100), &raw_bids, &raw_asks);
        assert_eq!(bids[0], lvl(100.5, 2.0));
        assert_eq!(bids[2], lvl(99.0, 8.0));
        assert!(state.has_active_overlay());
    }

    #[test]
    fn shadowed_fast_depth_and_canonical_under_bbo_reconcile_cleanly_on_catchup() {
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(Some(100), &[lvl(100.0, 5.0)], &[lvl(101.0, 6.0)]);
        consumer.reset(&bids, &asks);

        // No-op BBO at u=110 sets last_bbo without adding overlaid entries.
        assert!(
            state
                .apply_bbo(Some(110), 100.0, 5.0, 101.0, 6.0)
                .is_empty()
        );
        // Shadowed @depth@0ms at u=105 and canonical @depth@100ms at u=105 touch 100.0 -> 9.0.
        assert!(
            state
                .apply_fast_l2_update(105, Some(100), &[chg(Side::Buy, 100.0, 9.0)])
                .is_empty()
        );
        assert!(
            state
                .apply_l2_update(Some(105), &[chg(Side::Buy, 100.0, 9.0)])
                .is_empty()
        );
        assert_eq!(consumer.size_at(Side::Buy, 100.0), 5.0);

        // Canonical catch-up at u=115 omits 100.0; reconciliation must bring consumer to 9.0.
        let out = state.apply_l2_update(Some(115), &[chg(Side::Buy, 99.0, 1.0)]);
        apply_to_consumer(&mut consumer, &out);
        assert_eq!(consumer.image(), state.raw_book_image());
        assert_eq!(consumer.size_at(Side::Buy, 100.0), 9.0);
    }

    #[test]
    fn fast_depth_clearing_bbo_reconciles_transient_phantom_bbo_level() {
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(Some(100), &[lvl(100.0, 5.0)], &[lvl(101.0, 6.0)]);
        consumer.reset(&bids, &asks);

        // Transient BBO at u=103 posts Buy 100.5 @ 2.0.
        let bbo = state.apply_bbo(Some(103), 100.5, 2.0, 101.0, 6.0);
        apply_to_consumer(&mut consumer, &bbo);
        assert_eq!(consumer.best_bid(), Some(100.5));

        // Fast @depth@0ms at u=104 omits net-unchanged 100.5 (which cancelled) and updates ask.
        let fast = state.apply_fast_l2_update(104, Some(100), &[chg(Side::Sell, 101.0, 7.0)]);
        apply_to_consumer(&mut consumer, &fast);
        assert!(!state.has_active_bbo());
        assert_eq!(
            consumer.size_at(Side::Buy, 100.5),
            0.0,
            "transient BBO level must be removed when fast depth clears last_bbo"
        );
        assert_eq!(consumer.best_bid(), Some(100.0));
        assert_eq!(consumer.size_at(Side::Sell, 101.0), 7.0);
    }

    #[test]
    fn intermediate_fast_depth_under_bbo_does_not_resurrect_or_delete_bbo_levels() {
        // Case 1: BBO drops best bid 100 -> 99; intermediate @depth@0ms cancels 100;
        // catch-up @depth@0ms only updates 99 and must NOT resurrect cancelled 100.
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(
            Some(100),
            &[lvl(100.0, 5.0), lvl(99.0, 3.0)],
            &[lvl(101.0, 6.0)],
        );
        consumer.reset(&bids, &asks);

        let bbo = state.apply_bbo(Some(103), 99.0, 4.0, 101.0, 6.0);
        apply_to_consumer(&mut consumer, &bbo);
        assert!(
            state
                .apply_fast_l2_update(102, Some(100), &[chg(Side::Buy, 100.0, 0.0)])
                .is_empty()
        );
        let catchup = state.apply_fast_l2_update(103, Some(102), &[chg(Side::Buy, 99.0, 4.0)]);
        apply_to_consumer(&mut consumer, &catchup);
        assert_eq!(consumer.size_at(Side::Buy, 100.0), 0.0);
        assert_eq!(consumer.best_bid(), Some(99.0));

        // Case 2: BBO posts new best bid 100.5; intermediate @depth@0ms adds 100.5;
        // catch-up @depth@0ms updates ask only and must NOT delete live best bid 100.5.
        let mut state = BinanceBookState::default();
        let mut consumer = LocalBook::default();
        let (bids, asks) = state.apply_snapshot(Some(100), &[lvl(100.0, 5.0)], &[lvl(101.0, 6.0)]);
        consumer.reset(&bids, &asks);

        let bbo = state.apply_bbo(Some(103), 100.5, 2.0, 101.0, 6.0);
        apply_to_consumer(&mut consumer, &bbo);
        assert!(
            state
                .apply_fast_l2_update(102, Some(100), &[chg(Side::Buy, 100.5, 2.0)])
                .is_empty()
        );
        let catchup = state.apply_fast_l2_update(103, Some(102), &[chg(Side::Sell, 101.0, 7.0)]);
        apply_to_consumer(&mut consumer, &catchup);
        assert_eq!(consumer.best_bid(), Some(100.5));
        assert_eq!(consumer.size_at(Side::Buy, 100.5), 2.0);
        assert_eq!(consumer.size_at(Side::Sell, 101.0), 7.0);
    }
}
