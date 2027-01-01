//! The Engine's Feeds, held by index.
//!
//! An instrument ID is a string. Looking one up compares strings, and
//! instrument IDs share long prefixes (`BYBIT.ETHUSDT` / `BYBIT.ETHUSDTP`).
//! The Engine looks each update's instrument up once, then works by
//! [`FeedIndex`]. Whatever it needs about the feed's venue on every update is
//! decided once, when the feed is built, rather than parsed from the ID again.

use crate::feed_policy::ResolvedFeedPolicy;
use crate::market_data::{MarketUpdateHeader, SourceExchange};
use monte_core::{InstrumentId, Timestamp};
use monte_feed::Feed;

/// Where a feed sits in its Engine. Assigned when the feed is built and never
/// changed: a feed built later goes after every existing one, so an index a
/// holder keeps stays good for the Engine's life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FeedIndex(u32);

impl FeedIndex {
    pub fn get(self) -> usize {
        self.0 as usize
    }
}

#[derive(Debug, PartialEq)]
struct FeedSlot {
    feed: Feed,
    /// Marked when the feed's data arrives too old to price against (live
    /// only) or the feed goes silent (live and strategy simulation).
    stale: bool,
    /// Marked by the live runtime when the feed lost messages on the way
    /// here. Replay reads whole segments and never marks it.
    gapped: bool,
    /// Set once, when the instrument matures: its book is gone for good.
    matured: bool,
    /// Whether the venue sends orders rather than levels. An order-by-order
    /// feed removes the resting orders a trade or a new order proves stale
    /// (`Feed::remove_stale_orders`); a level feed instead drops a level left
    /// resting through a new one on the other side, a removal it missed.
    order_by_order: bool,
    /// See `SourceExchange::trades_lead_the_book`.
    trades_lead_the_book: bool,
    /// See `SourceExchange::trades_lead_the_book_by_sequence`.
    trades_lead_the_book_by_sequence: bool,
    /// Highest `source_sequence` seen on a book snapshot or level update for
    /// this feed (reset on an empty unseed snapshot).
    last_book_source_sequence: Option<u64>,
    /// Highest `venue_timestamp_ns` seen on a book snapshot or level update
    /// for this feed (reset on an empty unseed snapshot).
    last_book_venue_timestamp_ns: Option<Timestamp>,
}

/// One Feed per instrument. Iterating, `keys`, and `values` go in instrument
/// ID order, as the map this replaces did. Two are equal when they hold the
/// same feeds at the same indices with the same marks.
#[derive(Debug, Default, PartialEq)]
pub struct Feeds {
    slots: Vec<FeedSlot>,
    /// Every index, in instrument ID order.
    by_id: Vec<FeedIndex>,
    /// Every index, by instrument: what each update's lookup reads. Hashing
    /// an ID reads it once, where a binary search over `by_id` compared it
    /// against several IDs that share most of its prefix.
    by_instrument: rustc_hash::FxHashMap<InstrumentId, FeedIndex>,
}

impl Feeds {
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// The feed's index.
    pub fn index_of(&self, instrument: &InstrumentId) -> Option<FeedIndex> {
        self.by_instrument.get(instrument).copied()
    }

    pub fn contains_key(&self, instrument: &InstrumentId) -> bool {
        self.index_of(instrument).is_some()
    }

    pub fn get(&self, instrument: &InstrumentId) -> Option<&Feed> {
        self.index_of(instrument).map(|index| self.at(index))
    }

    pub fn at(&self, index: FeedIndex) -> &Feed {
        &self.slot(index).feed
    }

    /// Every index, in the order the feeds were built.
    pub fn indices(&self) -> impl Iterator<Item = FeedIndex> + '_ {
        (0..self.slots.len()).map(|index| FeedIndex(index as u32))
    }

    pub fn keys(&self) -> impl Iterator<Item = &InstrumentId> + '_ {
        self.values().map(Feed::instrument)
    }

    pub fn values(&self) -> impl Iterator<Item = &Feed> + '_ {
        self.by_id.iter().map(|index| self.at(*index))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&InstrumentId, &Feed)> + '_ {
        self.values().map(|feed| (feed.instrument(), feed))
    }

    /// Whether the feed can be priced against; see
    /// `MarketDataEngine::feed_is_valid`.
    pub fn is_valid_at(&self, index: FeedIndex) -> bool {
        self.is_valid_for_at(index, self.at(index).seed_on_scalar())
    }

    /// [`Self::is_valid_at`] with the reader's own `seed_on_scalar`; see
    /// [`Feed::is_valid_for`].
    pub fn is_valid_for_at(&self, index: FeedIndex, seed_on_scalar: bool) -> bool {
        let slot = self.slot(index);
        !slot.matured
            && !slot.stale
            && !slot.gapped
            && slot.feed.is_valid_for(seed_on_scalar)
            && !slot.feed.is_crossed()
    }

    pub fn is_stale_at(&self, index: FeedIndex) -> bool {
        self.slot(index).stale
    }

    pub fn is_gapped_at(&self, index: FeedIndex) -> bool {
        self.slot(index).gapped
    }

    pub fn is_matured_at(&self, index: FeedIndex) -> bool {
        self.slot(index).matured
    }

    pub(crate) fn order_by_order_at(&self, index: FeedIndex) -> bool {
        self.slot(index).order_by_order
    }

    /// Whether the feed is keyed by order and has been seeded.
    pub(crate) fn is_seeded_order_by_order_at(&self, index: FeedIndex) -> bool {
        let slot = self.slot(index);
        slot.order_by_order && slot.feed.is_valid()
    }

    /// Whether a public trade should be applied to the local book on arrival.
    pub(crate) fn should_apply_trade_impact_at(
        &self,
        index: FeedIndex,
        header: Option<&MarketUpdateHeader>,
    ) -> bool {
        let slot = self.slot(index);
        if slot.trades_lead_the_book {
            return true;
        }
        if !slot.trades_lead_the_book_by_sequence {
            return false;
        }
        let Some(header) = header else {
            return false;
        };
        let Some(trade_seq) = header.source_sequence else {
            return false;
        };
        if slot
            .last_book_source_sequence
            .is_some_and(|book_seq| trade_seq <= book_seq)
        {
            return false;
        }
        if let (Some(trade_ts), Some(book_ts)) =
            (header.venue_timestamp_ns, slot.last_book_venue_timestamp_ns)
            && trade_ts <= book_ts
        {
            return false;
        }
        true
    }

    /// Record the book's latest sequence and venue timestamp from a snapshot
    /// (resetting both when `seeded` is false, i.e. an empty unseed snapshot,
    /// or when the snapshot carries no header).
    pub(crate) fn note_book_snapshot_header_at(
        &mut self,
        index: FeedIndex,
        seeded: bool,
        header: Option<&MarketUpdateHeader>,
    ) {
        let slot = &mut self.slots[index.get()];
        if !seeded {
            slot.last_book_source_sequence = None;
            slot.last_book_venue_timestamp_ns = None;
            return;
        }
        match header {
            Some(header) => {
                slot.last_book_source_sequence = header.source_sequence;
                slot.last_book_venue_timestamp_ns = header.venue_timestamp_ns;
            }
            None => {
                slot.last_book_source_sequence = None;
                slot.last_book_venue_timestamp_ns = None;
            }
        }
    }

    /// Advance the book's latest sequence and venue timestamp from a level
    /// update.
    pub(crate) fn note_book_update_header_at(
        &mut self,
        index: FeedIndex,
        header: Option<&MarketUpdateHeader>,
    ) {
        let Some(header) = header else {
            return;
        };
        let slot = &mut self.slots[index.get()];
        if let Some(seq) = header.source_sequence {
            slot.last_book_source_sequence = Some(
                slot.last_book_source_sequence
                    .map_or(seq, |prev| prev.max(seq)),
            );
        }
        if let Some(ts) = header.venue_timestamp_ns {
            slot.last_book_venue_timestamp_ns = Some(
                slot.last_book_venue_timestamp_ns
                    .map_or(ts, |prev| prev.max(ts)),
            );
        }
    }

    pub(crate) fn set_trade_policy_at(&mut self, index: FeedIndex, policy: ResolvedFeedPolicy) {
        let slot = &mut self.slots[index.get()];
        slot.trades_lead_the_book = policy.trades_lead_the_book;
        slot.trades_lead_the_book_by_sequence = policy.trades_lead_the_book_by_sequence;
    }

    /// Whether the mark changed.
    pub(crate) fn set_stale_at(&mut self, index: FeedIndex, stale: bool) -> bool {
        let slot = &mut self.slots[index.get()];
        std::mem::replace(&mut slot.stale, stale) != stale
    }

    /// Whether the mark changed.
    pub(crate) fn set_gapped_at(&mut self, index: FeedIndex, gapped: bool) -> bool {
        let slot = &mut self.slots[index.get()];
        std::mem::replace(&mut slot.gapped, gapped) != gapped
    }

    pub(crate) fn set_matured_at(&mut self, index: FeedIndex) {
        self.slots[index.get()].matured = true;
    }

    pub(crate) fn at_mut(&mut self, index: FeedIndex) -> &mut Feed {
        &mut self.slots[index.get()].feed
    }

    /// Build a feed for a new instrument, after every existing one. The
    /// caller checks it has none yet.
    pub(crate) fn push(&mut self, feed: Feed, policy: ResolvedFeedPolicy) -> FeedIndex {
        let source = SourceExchange::from_instrument(feed.instrument());
        let index = FeedIndex(
            u32::try_from(self.slots.len()).expect("an engine holds fewer than 2^32 feeds"),
        );
        let instrument = feed.instrument().clone();
        let position = self
            .by_id
            .binary_search_by(|existing| {
                self.slot(*existing)
                    .feed
                    .instrument()
                    .cmp(feed.instrument())
            })
            .expect_err("a feed is built once per instrument");
        self.slots.push(FeedSlot {
            feed,
            stale: false,
            gapped: false,
            matured: false,
            order_by_order: source.is_order_by_order(),
            trades_lead_the_book: policy.trades_lead_the_book,
            trades_lead_the_book_by_sequence: policy.trades_lead_the_book_by_sequence,
            last_book_source_sequence: None,
            last_book_venue_timestamp_ns: None,
        });
        self.by_id.insert(position, index);
        self.by_instrument.insert(instrument, index);
        index
    }

    fn slot(&self, index: FeedIndex) -> &FeedSlot {
        &self.slots[index.get()]
    }
}

impl std::ops::Index<&InstrumentId> for Feeds {
    type Output = Feed;

    fn index(&self, instrument: &InstrumentId) -> &Feed {
        self.get(instrument)
            .unwrap_or_else(|| panic!("no market data feed for {instrument}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_data::{GenericSourceEventType, SourceEventType};

    fn header(
        instrument: &str,
        source_sequence: Option<u64>,
        venue_timestamp_ns: Option<Timestamp>,
    ) -> MarketUpdateHeader {
        let mut h = MarketUpdateHeader::new(
            1,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::PublicTrade),
        );
        h.source_sequence = source_sequence;
        h.venue_timestamp_ns = venue_timestamp_ns;
        h
    }

    #[test]
    fn atlas_sequence_gated_trade_cleaning_respects_sequence_venue_time_and_unseed_resets() {
        let mut feeds = Feeds::default();
        let instrument = InstrumentId::from("ATLAS.BTCUSDTP");
        let default = crate::FeedPolicyOverride::default().resolve_for(&instrument);
        let disabled = crate::FeedPolicyOverride {
            trades_lead_the_book: Some(false),
            ..Default::default()
        }
        .resolve_for(&instrument);
        assert_ne!(disabled, default);
        let idx = feeds.push(Feed::new(instrument), disabled);
        let trade = header("ATLAS.BTCUSDTP", Some(105), Some(1020));
        feeds.note_book_snapshot_header_at(
            idx,
            true,
            Some(&header("ATLAS.BTCUSDTP", Some(100), Some(1000))),
        );
        assert!(!feeds.should_apply_trade_impact_at(idx, Some(&trade)));
        feeds.set_trade_policy_at(idx, default);
        assert!(feeds.should_apply_trade_impact_at(idx, Some(&trade)));
        feeds.set_trade_policy_at(idx, disabled);
        assert!(!feeds.should_apply_trade_impact_at(idx, Some(&trade)));
        feeds.set_trade_policy_at(idx, default);

        // Missing header or missing source_sequence never cleans.
        assert!(!feeds.should_apply_trade_impact_at(idx, None));
        assert!(
            !feeds.should_apply_trade_impact_at(
                idx,
                Some(&header("ATLAS.BTCUSDTP", None, Some(200)))
            )
        );

        // Seeded order_book snapshot at seq=100, ts=1000.
        feeds.note_book_snapshot_header_at(
            idx,
            true,
            Some(&header("ATLAS.BTCUSDTP", Some(100), Some(1000))),
        );
        assert!(feeds.should_apply_trade_impact_at(
            idx,
            Some(&header("ATLAS.BTCUSDTP", Some(105), Some(1020)))
        ));
        assert!(!feeds.should_apply_trade_impact_at(
            idx,
            Some(&header("ATLAS.BTCUSDTP", Some(100), Some(1020)))
        ));
        assert!(!feeds.should_apply_trade_impact_at(
            idx,
            Some(&header("ATLAS.BTCUSDTP", Some(105), Some(1000)))
        ));

        // Real-time bbo update (seq=None, ts=1050) blocks trades with ts <= 1050.
        feeds.note_book_update_header_at(idx, Some(&header("ATLAS.BTCUSDTP", None, Some(1050))));
        assert!(!feeds.should_apply_trade_impact_at(
            idx,
            Some(&header("ATLAS.BTCUSDTP", Some(110), Some(1050)))
        ));
        assert!(feeds.should_apply_trade_impact_at(
            idx,
            Some(&header("ATLAS.BTCUSDTP", Some(110), Some(1051)))
        ));

        // Empty unseed snapshot resets both watermarks.
        feeds.note_book_snapshot_header_at(idx, false, None);
        assert!(
            feeds.should_apply_trade_impact_at(
                idx,
                Some(&header("ATLAS.BTCUSDTP", Some(1), Some(1)))
            )
        );

        // Seeded snapshot with header == None also clears prior watermarks.
        feeds.note_book_snapshot_header_at(
            idx,
            true,
            Some(&header("ATLAS.BTCUSDTP", Some(500), Some(5000))),
        );
        feeds.note_book_snapshot_header_at(idx, true, None);
        assert!(feeds.should_apply_trade_impact_at(
            idx,
            Some(&header("ATLAS.BTCUSDTP", Some(10), Some(10)))
        ));
    }
}
