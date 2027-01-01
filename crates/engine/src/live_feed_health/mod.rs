//! Shared live feed-health tracking used by `monte_bot`, `monte_signal_runner`,
//! and external in-process `MarketDataEngine` consumers.
//!
//! Covers arriving-data staleness and recovery hysteresis, silence timeouts,
//! strictly-older off-chain out-of-order packet guards, publisher-sequence gap
//! holds (including post-gap book-repair requirements), publisher-session
//! reseeding, and recorder snapshot filtering.
//!
//! See `docs/architecture/feed-validity.md`.

use crate::{MarketDataEngine, MarketDataPacket, SourceExchange};
use monte_config::DEFAULT_STALE_FEED_AGE_SECONDS;
use monte_core::InstrumentId;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

mod prepare;
pub use prepare::*;

/// Standard age threshold after which arriving data marks a feed stale (30 s).
pub const DEFAULT_STALE_FEED_AGE_NS: u64 = (DEFAULT_STALE_FEED_AGE_SECONDS as u64) * 1_000_000_000;

/// Age threshold under which a stale feed becomes fresh again (2 s), so a
/// recorder working through a backlog stays stale until it has caught up.
/// On-chain venues stamp whole-second block times and publish finalized blocks,
/// so their data arrives up to about 2 s old even when caught up.
pub const FRESH_FEED_AGE_NS: u64 = 2_000_000_000;

/// How long a feed stays held invalid after skipped publisher sequences (10 s).
pub const DEFAULT_FEED_GAP_HOLD_NS: u64 = 10_000_000_000;

/// On-chain recorder minute book snapshot cadence added to the silence limit.
pub const ONCHAIN_SNAPSHOT_INTERVAL_NS: u64 = 60_000_000_000;

/// Borrowed transport envelope metadata consumed by live feed-health tracking,
/// keeping `monte-engine` independent of NATS / market-data wire crates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedEnvelopeRef<'a> {
    pub instrument: &'a InstrumentId,
    pub publisher_sequence: Option<u64>,
    pub publisher_session_id: Option<&'a str>,
    pub event_ts_ns: Option<u64>,
}

impl<'a> FeedEnvelopeRef<'a> {
    /// Metadata for an unsequenced direct packet (no publisher session/sequence
    /// or separate wire event timestamp).
    pub const fn direct(instrument: &'a InstrumentId) -> Self {
        Self {
            instrument,
            publisher_sequence: None,
            publisher_session_id: None,
            event_ts_ns: None,
        }
    }
}

/// Per-feed arriving-data staleness policy and unified recovery hysteresis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedAgePolicy {
    default_stale_age_ns: u64,
    default_fresh_age_ns: u64,
    per_feed_stale_age_ns: BTreeMap<InstrumentId, u64>,
}

impl Default for FeedAgePolicy {
    fn default() -> Self {
        Self {
            default_stale_age_ns: DEFAULT_STALE_FEED_AGE_NS,
            default_fresh_age_ns: FRESH_FEED_AGE_NS,
            per_feed_stale_age_ns: BTreeMap::new(),
        }
    }
}

impl FeedAgePolicy {
    pub fn new(
        default_stale_age_ns: u64,
        per_feed_stale_age_ns: BTreeMap<InstrumentId, u64>,
    ) -> Self {
        Self::with_fresh_age_ns(
            default_stale_age_ns,
            FRESH_FEED_AGE_NS,
            per_feed_stale_age_ns,
        )
    }

    pub fn with_fresh_age_ns(
        default_stale_age_ns: u64,
        default_fresh_age_ns: u64,
        per_feed_stale_age_ns: BTreeMap<InstrumentId, u64>,
    ) -> Self {
        Self {
            default_stale_age_ns: default_stale_age_ns.max(1),
            default_fresh_age_ns: default_fresh_age_ns.max(1),
            per_feed_stale_age_ns: per_feed_stale_age_ns
                .into_iter()
                .map(|(instrument, limit_ns)| (instrument, limit_ns.max(1)))
                .collect(),
        }
    }

    pub fn from_seconds(
        default_stale_age_ns: u64,
        default_fresh_age_ns: u64,
        per_feed_stale_seconds: &BTreeMap<InstrumentId, f64>,
    ) -> Self {
        let per_feed_stale_age_ns = per_feed_stale_seconds
            .iter()
            .map(|(instrument, seconds)| {
                (instrument.clone(), ((seconds * 1e9).round() as u64).max(1))
            })
            .collect();
        Self::with_fresh_age_ns(
            default_stale_age_ns,
            default_fresh_age_ns,
            per_feed_stale_age_ns,
        )
    }

    pub fn stale_limit_ns(&self, instrument: &InstrumentId) -> u64 {
        self.per_feed_stale_age_ns
            .get(instrument)
            .copied()
            .unwrap_or(self.default_stale_age_ns)
    }

    /// Per-feed stale limit and unified recovery hysteresis
    /// `default_fresh_age_ns.min(stale_limit_ns / 2).max(1)`.
    pub fn stale_and_fresh_limits_ns(&self, instrument: &InstrumentId) -> (u64, u64) {
        let stale_ns = self.stale_limit_ns(instrument);
        let fresh_ns = self.default_fresh_age_ns.min(stale_ns / 2).max(1);
        (stale_ns, fresh_ns)
    }
}

/// A feed transitioning between stale and fresh on arriving data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedAgeChange {
    Stale {
        instrument: InstrumentId,
        age_ns: u64,
        stale_limit_ns: u64,
    },
    Fresh {
        instrument: InstrumentId,
        age_ns: u64,
        fresh_limit_ns: u64,
    },
}

/// These feeds publish trades independently of depth. Only depth establishes
/// book freshness, and only a full image repairs a missed level. Gum sends
/// nothing but full images, so any of its book messages does.
pub fn independent_depth(instrument: &InstrumentId) -> bool {
    matches!(
        SourceExchange::from_instrument(instrument),
        SourceExchange::Kalshi
            | SourceExchange::Arcus
            | SourceExchange::Aster
            | SourceExchange::Bullet
            | SourceExchange::Bulk
            | SourceExchange::Gum
    )
}

// External scalar-only channels can share a venue instrument ID. They
// establish freshness from scalar packets and never receive depth.
fn tracks_depth_freshness(market_data: &MarketDataEngine, instrument: &InstrumentId) -> bool {
    independent_depth(instrument)
        && !market_data
            .feeds
            .get(instrument)
            .is_some_and(monte_feed::Feed::seed_on_scalar)
}

/// Mark the packet's feed stale or fresh by how old its data is on arrival:
/// wall clock minus the time the data describes. That is the recorder's
/// receive time, the packet's timestamp, for off-chain venues, and the
/// envelope's block time (`event_ts_ns`) for on-chain venues.
pub fn update_feed_age(
    market_data: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    envelope: Option<FeedEnvelopeRef<'_>>,
    now_ns: u64,
    policy: &FeedAgePolicy,
) -> Option<FeedAgeChange> {
    let instrument = packet.instrument().clone();
    let block_ns = envelope
        .filter(|_| SourceExchange::from_instrument(&instrument).is_onchain())
        .and_then(|meta| meta.event_ts_ns);
    let age_ns = now_ns.saturating_sub(block_ns.unwrap_or(packet.timestamp()));
    let (stale_limit_ns, fresh_limit_ns) = policy.stale_and_fresh_limits_ns(&instrument);
    let stale = if market_data.feed_is_stale(&instrument) {
        // Overdue trades can make a feed stale, but only fresh depth
        // can establish that the book has caught up.
        if tracks_depth_freshness(market_data, &instrument) && !packet.updates_book_for(&instrument)
        {
            return None;
        }
        age_ns >= fresh_limit_ns
    } else {
        age_ns > stale_limit_ns
    };
    if !market_data.set_feed_stale(&instrument, stale) {
        return None;
    }
    Some(if stale {
        FeedAgeChange::Stale {
            instrument,
            age_ns,
            stale_limit_ns,
        }
    } else {
        FeedAgeChange::Fresh {
            instrument,
            age_ns,
            fresh_limit_ns,
        }
    })
}

/// Names a publisher session for gap log messages.
pub fn session_clause(session: Option<&str>) -> String {
    session.map_or(String::new(), |id| format!(" on publisher_session_id {id}"))
}

/// Event emitted when observing a publisher sequence on a tracked feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SequenceEvent {
    SessionChanged {
        instrument: InstrumentId,
        previous_session: Option<String>,
        session: Option<String>,
    },
    Gap {
        instrument: InstrumentId,
        missing: u64,
        from_sequence: Option<u64>,
        sequence: u64,
        session: Option<String>,
        hold_ns: u64,
        validity_changed: bool,
    },
}

/// A feed whose publisher-sequence gap hold expired.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GapHoldReleased {
    pub instrument: InstrumentId,
    pub hold_ns: u64,
}

/// Power-of-two report when a seeded order-by-order feed drops a non-recorder
/// venue book snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnexpectedSnapshotDrop {
    pub instrument: InstrumentId,
    pub count: u64,
}

/// Watches every feed's publisher sequence for messages lost between the
/// recorder and this process, tracks publisher-session reseeding, and counts
/// dropped unexpected venue snapshots on seeded order-by-order feeds.
#[derive(Debug, Default)]
pub struct FeedSequences {
    feeds: BTreeMap<InstrumentId, FeedSequence>,
    /// Feeds whose publisher session changed, until the new session's first
    /// recorder book snapshot (or non-empty level-venue snapshot) re-seeds them.
    reseeding: BTreeSet<InstrumentId>,
    /// How many book snapshots not from their recorder each order-by-order
    /// feed has dropped; reported on the 1st, 2nd, 4th, 8th, ...
    unexpected_snapshots: BTreeMap<InstrumentId, u64>,
}

#[derive(Debug)]
struct FeedSequence {
    session: Option<String>,
    last_sequence: u64,
    hold_until_ns: Option<u64>,
    /// Scalar-only feeds can release on the timer alone.
    awaiting_book: bool,
    /// What the most recently observed envelope may contribute to recovery.
    recovery: BookRecovery,
}

#[derive(Debug, Clone, Copy)]
enum BookRecovery {
    Ineligible,
    SnapshotOnly,
    AnyBookUpdate,
}

impl FeedSequence {
    fn awaiting_book_for(&self, instrument: &InstrumentId, meta: FeedEnvelopeRef<'_>) -> bool {
        self.awaiting_book
            && meta.instrument == instrument
            && meta.publisher_sequence == Some(self.last_sequence)
            && meta.publisher_session_id == self.session.as_deref()
    }
}

impl FeedSequences {
    /// Account for `envelope` on its own feed, holding it invalid for
    /// `gap_hold_ns` when its sequence skipped.
    pub fn observe(
        &mut self,
        market_data: &mut MarketDataEngine,
        envelope: FeedEnvelopeRef<'_>,
        now_ns: u64,
        gap_hold_ns: u64,
    ) -> Option<SequenceEvent> {
        let Some(sequence) = envelope.publisher_sequence else {
            if let Some(tracked) = self.feeds.get_mut(envelope.instrument) {
                tracked.recovery = BookRecovery::Ineligible;
            }
            return None;
        };
        let session = envelope.publisher_session_id;
        let instrument = envelope.instrument;
        let Some(tracked) = self.feeds.get_mut(instrument) else {
            self.feeds.insert(
                instrument.clone(),
                FeedSequence {
                    session: session.map(str::to_owned),
                    last_sequence: sequence,
                    hold_until_ns: None,
                    awaiting_book: false,
                    recovery: BookRecovery::Ineligible,
                },
            );
            return None;
        };
        let restarted = tracked.session.as_deref() != session;
        let last_sequence = tracked.last_sequence;
        let previous_session = restarted.then(|| tracked.session.clone()).flatten();
        if restarted {
            tracked.session = session.map(str::to_owned);
            self.reseeding.insert(instrument.clone());
        }
        tracked.recovery = BookRecovery::Ineligible;
        let (missing, from_sequence) = match restarted {
            true => (sequence, None),
            false if sequence <= last_sequence => return None,
            false => (sequence - last_sequence - 1, Some(last_sequence)),
        };
        tracked.last_sequence = sequence;
        let feed = market_data.feeds.get(instrument)?;
        if missing == 0 {
            // A missed deletion can be at any price. Once valid, the
            // feed skips minute images, so keep accepting them until a full
            // book has repaired the gap.
            tracked.recovery = if tracked.awaiting_book && independent_depth(instrument) {
                BookRecovery::SnapshotOnly
            } else {
                BookRecovery::AnyBookUpdate
            };
            if restarted {
                return Some(SequenceEvent::SessionChanged {
                    instrument: instrument.clone(),
                    previous_session,
                    session: session.map(str::to_owned),
                });
            }
            return None;
        }
        tracked.hold_until_ns = Some(now_ns.saturating_add(gap_hold_ns));
        tracked.awaiting_book = !feed.seed_on_scalar();
        tracked.recovery = BookRecovery::SnapshotOnly;
        let validity_changed = market_data.set_feed_gapped(instrument, true);
        Some(SequenceEvent::Gap {
            instrument: instrument.clone(),
            missing,
            from_sequence,
            sequence,
            session: session.map(str::to_owned),
            hold_ns: gap_hold_ns,
            validity_changed,
        })
    }

    /// Hold `instrument` as [`Self::observe`] does for a skipped sequence, for a
    /// message that was observed but could not be decoded.
    fn hold_lost_message(
        &mut self,
        market_data: &mut MarketDataEngine,
        instrument: &InstrumentId,
        now_ns: u64,
        gap_hold_ns: u64,
    ) -> bool {
        let (Some(tracked), Some(feed)) = (
            self.feeds.get_mut(instrument),
            market_data.feeds.get(instrument),
        ) else {
            return false;
        };
        tracked.hold_until_ns = Some(now_ns.saturating_add(gap_hold_ns));
        tracked.awaiting_book = !feed.seed_on_scalar();
        tracked.recovery = BookRecovery::Ineligible;
        market_data.set_feed_gapped(instrument, true)
    }

    // A Bitget minute image carries the last depth receive time. On the
    // gap envelope it can replace invalidated levels even if a more recent
    // trade advanced the packet clock. Never rewind the book itself.
    fn bitget_gap_image(
        &self,
        packet: &MarketDataPacket,
        envelope: Option<FeedEnvelopeRef<'_>>,
        feed: &monte_feed::Feed,
    ) -> bool {
        let instrument = packet.instrument();
        matches!(packet.updates(), [update] if update.as_book_snapshot().is_some())
            && SourceExchange::from_instrument(instrument) == SourceExchange::Bitget
            && feed
                .last_book_timestamp()
                .is_some_and(|ts| packet.timestamp() >= ts)
            && self.feeds.get(instrument).is_some_and(|tracked| {
                matches!(tracked.recovery, BookRecovery::SnapshotOnly)
                    && envelope.is_some_and(|meta| tracked.awaiting_book_for(instrument, meta))
            })
    }

    /// Only updates that survive packet filtering can satisfy a gap hold.
    pub fn note_packet(&mut self, packet: &MarketDataPacket, envelope: FeedEnvelopeRef<'_>) {
        let instrument = packet.instrument();
        let Some(tracked) = self.feeds.get_mut(instrument) else {
            return;
        };
        if !tracked.awaiting_book_for(instrument, envelope) {
            return;
        }
        if self.reseeding.contains(instrument)
            && SourceExchange::from_instrument(instrument) == SourceExchange::KrakenFutures
        {
            return;
        }
        let qualifies = match tracked.recovery {
            BookRecovery::Ineligible => false,
            BookRecovery::SnapshotOnly => packet.updates().iter().any(|update| {
                update.instrument() == instrument
                    && update
                        .as_book_snapshot()
                        .is_some_and(|s| !s.bids.is_empty() || !s.asks.is_empty())
            }),
            BookRecovery::AnyBookUpdate => packet.updates_book_for(instrument),
        };
        if qualifies {
            tracked.awaiting_book = false;
        }
    }

    /// Earliest deadline at which a gap hold whose book requirement has been
    /// satisfied runs out, so the loop wakes for it without spinning on quiet
    /// feeds that still await a book update.
    pub fn next_hold_expiry_ns(&self) -> Option<u64> {
        self.feeds
            .values()
            .filter(|tracked| !tracked.awaiting_book)
            .filter_map(|tracked| tracked.hold_until_ns)
            .min()
    }

    /// Release expired holds that no longer need a book update.
    pub fn release_expired(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
        gap_hold_ns: u64,
    ) -> Vec<GapHoldReleased> {
        let mut released = Vec::new();
        for (instrument, tracked) in &mut self.feeds {
            if tracked.awaiting_book || tracked.hold_until_ns.is_none_or(|until| now_ns < until) {
                continue;
            }
            tracked.hold_until_ns = None;
            if market_data.set_feed_gapped(instrument, false) {
                released.push(GapHoldReleased {
                    instrument: instrument.clone(),
                    hold_ns: gap_hold_ns,
                });
            }
        }
        released
    }

    /// Cancel any active timer hold for `instrument` (used during backlog
    /// recovery, which manages gap release directly).
    pub fn clear_hold(&mut self, instrument: &InstrumentId) {
        if let Some(tracked) = self.feeds.get_mut(instrument) {
            tracked.hold_until_ns = None;
            tracked.awaiting_book = false;
        }
    }

    /// Whether a skipped sequence still holds `instrument`.
    pub fn holds_for_gap(&self, instrument: &InstrumentId) -> bool {
        (self.feeds.get(instrument)).is_some_and(|tracked| tracked.hold_until_ns.is_some())
    }

    /// Forget sequence history for `instrument` so the next envelope starts a
    /// fresh sequence baseline (used on deliberate backlog resynchronization).
    pub fn reset_instrument(&mut self, instrument: &InstrumentId) {
        self.feeds.remove(instrument);
    }

    /// Feeds still waiting for their new publisher session's first snapshot.
    pub fn reseeding(&self) -> &BTreeSet<InstrumentId> {
        &self.reseeding
    }

    /// Mark `instrument` as expecting a re-seeding snapshot.
    pub fn mark_reseeding(&mut self, instrument: InstrumentId) {
        self.reseeding.insert(instrument);
    }
}

/// Temporal ordering of an off-chain envelope's packet timestamp relative to
/// the highest timestamp already observed in the current publisher session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacketTimeOrder {
    New,
    RepeatedTimestamp,
    StrictlyOlder,
}

/// Power-of-two report when a strictly older off-chain non-recorder packet is
/// dropped before mutating the order book.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutOfOrderDrop {
    pub instrument: InstrumentId,
    pub packet_ts_ns: u64,
    pub last_packet_ts_ns: u64,
    pub count: u64,
}

/// Decision for whether an incoming packet should proceed or be dropped as
/// strictly older out-of-order data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PacketOrderDecision {
    Keep,
    DropOutOfOrder(Option<OutOfOrderDrop>),
}

/// A feed newly marked stale after exceeding its silence limit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SilentFeedHold {
    pub instrument: InstrumentId,
    pub silence_ns: u64,
    pub limit_ns: u64,
}

/// Tracks when each live feed was last heard from and guards off-chain feeds
/// against repeated synthetic minute-image timestamps and strictly older
/// out-of-order packets within the same publisher session.
#[derive(Debug, Default)]
pub struct FeedSilence {
    age_policy: FeedAgePolicy,
    explicit_limits_ns: BTreeMap<InstrumentId, u64>,
    feeds: BTreeMap<InstrumentId, HeardFeed>,
    out_of_order_drops: BTreeMap<InstrumentId, u64>,
}

#[derive(Debug)]
struct HeardFeed {
    last_heard_ns: u64,
    /// Publisher session of the last envelope seen, so a recorder restart
    /// onto a host with an earlier clock resets `last_packet_ts_ns`.
    session: Option<String>,
    /// Highest `packet.timestamp()` seen on this feed in `session` (off-chain
    /// only), so a synthetic minute book image repeating the last venue book
    /// update's receive time does not reset `last_heard_ns` or clear `silent`,
    /// and strictly older packets are dropped before book mutation.
    last_packet_ts_ns: Option<u64>,
    last_packet_order: PacketTimeOrder,
    limit_ns: u64,
    silent: bool,
    /// When the instrument matures, unless that was before the feed was first
    /// heard: a feed that starts after it was never of use.
    maturity_ns: Option<u64>,
    matured: bool,
}

impl HeardFeed {
    fn ended_by(&self, now_ns: u64) -> bool {
        self.maturity_ns.is_some_and(|at| at <= now_ns)
    }
}

impl FeedSilence {
    pub fn new(age_policy: FeedAgePolicy, explicit_limits_ns: BTreeMap<InstrumentId, u64>) -> Self {
        Self {
            age_policy,
            explicit_limits_ns,
            feeds: BTreeMap::new(),
            out_of_order_drops: BTreeMap::new(),
        }
    }

    pub fn from_seconds(
        age_policy: FeedAgePolicy,
        explicit_limits_seconds: &BTreeMap<InstrumentId, f64>,
    ) -> Self {
        let explicit_limits_ns = explicit_limits_seconds
            .iter()
            .map(|(instrument, seconds)| {
                (instrument.clone(), ((seconds * 1e9).round() as u64).max(1))
            })
            .collect();
        Self::new(age_policy, explicit_limits_ns)
    }

    pub fn stale_limit_ns(&self, instrument: &InstrumentId) -> u64 {
        self.age_policy.stale_limit_ns(instrument)
    }

    /// Maximum time `instrument` may go without a fresh envelope before being
    /// marked stale. Off-chain defaults to `stale_limit_ns`; on-chain defaults
    /// to `60s + stale_limit_ns`; explicit overrides win for either.
    pub fn limit_ns(&self, instrument: &InstrumentId) -> u64 {
        self.explicit_limits_ns
            .get(instrument)
            .copied()
            .unwrap_or_else(|| {
                let stale_ns = self.age_policy.stale_limit_ns(instrument);
                if SourceExchange::from_instrument(instrument).is_onchain() {
                    ONCHAIN_SNAPSHOT_INTERVAL_NS.saturating_add(stale_ns)
                } else {
                    stale_ns
                }
            })
    }

    pub fn last_packet_order(&self, instrument: &InstrumentId) -> PacketTimeOrder {
        self.feeds
            .get(instrument)
            .map_or(PacketTimeOrder::New, |feed| feed.last_packet_order)
    }

    /// Whether the most recent envelope for `instrument` carried new data
    /// whose age should be checked by [`update_feed_age`]. Returns `true`
    /// before any envelope has been observed via [`Self::heard_envelope`].
    pub fn last_envelope_was_new(&self, instrument: &InstrumentId) -> bool {
        self.last_packet_order(instrument) == PacketTimeOrder::New
    }

    /// Whether the most recent envelope for `instrument` carried a strictly
    /// older off-chain packet timestamp within the same publisher session.
    pub fn last_envelope_was_strictly_older(&self, instrument: &InstrumentId) -> bool {
        self.last_packet_order(instrument) == PacketTimeOrder::StrictlyOlder
    }

    pub fn last_packet_ts_ns(&self, instrument: &InstrumentId) -> Option<u64> {
        self.feeds
            .get(instrument)
            .and_then(|feed| feed.last_packet_ts_ns)
    }

    /// Reset the per-session off-chain packet timestamp baseline for
    /// `instrument` (used on deliberate backlog full-snapshot resync).
    pub fn reset_packet_ts(&mut self, instrument: &InstrumentId) {
        if let Some(feed) = self.feeds.get_mut(instrument) {
            feed.last_packet_ts_ns = None;
            feed.last_packet_order = PacketTimeOrder::New;
        }
    }

    /// Account for an arriving direct (unsequenced) packet at `now_ns`.
    pub fn heard_direct(
        &mut self,
        market_data: &MarketDataEngine,
        instrument: &InstrumentId,
        packet: &MarketDataPacket,
        now_ns: u64,
    ) {
        self.heard_envelope(
            market_data,
            FeedEnvelopeRef::direct(instrument),
            Some(packet),
            now_ns,
        );
    }

    /// Account for an arriving envelope at `now_ns`. For off-chain envelopes
    /// carrying a packet, silence resets only when `packet.timestamp()`
    /// advances past the highest timestamp seen in the current publisher
    /// session; a publisher session change resets that watermark once.
    pub fn heard_envelope(
        &mut self,
        market_data: &MarketDataEngine,
        meta: FeedEnvelopeRef<'_>,
        packet: Option<&MarketDataPacket>,
        now_ns: u64,
    ) {
        let instrument = meta.instrument;
        // First contact starts the silence timer even for a trade-only
        // subscriber. Only depth may reset it or advance the watermark
        // used to check a delayed image's age.
        let tracks_depth = tracks_depth_freshness(market_data, instrument);
        let without_depth = tracks_depth && !packet.is_some_and(|p| p.updates_book_for(instrument));
        if packet.is_some_and(|packet| is_unexpected_snapshot(packet, market_data)) {
            if let Some(feed) = self.feeds.get_mut(instrument) {
                feed.last_packet_order = PacketTimeOrder::New;
            }
            return;
        }
        let session = meta.publisher_session_id;
        let packet_ts_ns = packet
            .filter(|_| !without_depth && !SourceExchange::from_instrument(instrument).is_onchain())
            .map(MarketDataPacket::timestamp);
        if let Some(feed) = self.feeds.get_mut(instrument) {
            // Empty Bitget rows count for sequence continuity, not freshness.
            let empty_bitget = packet.is_none()
                && SourceExchange::from_instrument(instrument) == SourceExchange::Bitget;
            if without_depth || empty_bitget {
                feed.last_packet_order = PacketTimeOrder::New;
                return;
            }
            if feed.session.as_deref() != session {
                feed.session = session.map(str::to_owned);
                feed.last_packet_ts_ns = None;
            }
            // A join or recovery image can arrive long after the depth it
            // describes. The Arcus, BULK and Bullet recorders leave their minute
            // images untagged so that a valid feed applies them, so any of
            // their snapshots may be one. Only the remaining silence interval is available.
            let use_depth_time = tracks_depth
                && (feed.last_packet_ts_ns.is_none()
                    || packet.is_some_and(|packet| {
                        packet.updates().iter().any(|update| {
                            update.is_recorder_book_snapshot()
                                || (update.as_book_snapshot().is_some()
                                    && matches!(
                                        SourceExchange::from_instrument(instrument),
                                        SourceExchange::Arcus
                                            | SourceExchange::Bulk
                                            | SourceExchange::Bullet
                                    ))
                        })
                    }));
            if let Some(ts) = packet_ts_ns {
                if let Some(prev) = feed.last_packet_ts_ns {
                    match ts.cmp(&prev) {
                        Ordering::Less => {
                            feed.last_packet_order = PacketTimeOrder::StrictlyOlder;
                            return;
                        }
                        Ordering::Equal => {
                            feed.last_packet_order = PacketTimeOrder::RepeatedTimestamp;
                            return;
                        }
                        Ordering::Greater => {}
                    }
                }
                feed.last_packet_ts_ns = Some(ts);
            }
            feed.last_packet_order = PacketTimeOrder::New;
            feed.last_heard_ns = if use_depth_time {
                now_ns.min(packet_ts_ns.unwrap_or(now_ns))
            } else {
                now_ns
            };
            feed.silent = false;
            return;
        }
        if !market_data.feeds.contains_key(instrument) {
            return;
        }
        let limit_ns = self.limit_ns(instrument);
        let initial_heard_ns = packet_ts_ns.map_or(now_ns, |ts| now_ns.min(ts));
        self.feeds.insert(
            instrument.clone(),
            HeardFeed {
                last_heard_ns: initial_heard_ns,
                session: session.map(str::to_owned),
                last_packet_ts_ns: packet_ts_ns,
                last_packet_order: PacketTimeOrder::New,
                limit_ns,
                silent: false,
                maturity_ns: monte_feed::maturity_ns(instrument).filter(|&at| at > now_ns),
                matured: false,
            },
        );
    }

    /// Reject strictly older non-empty, non-recorder `BookSnapshot`s on
    /// already-seeded off-chain feeds within the same publisher session before
    /// they can overwrite a newer book. Unseeded feeds, empty `BookSnapshot`
    /// unseed markers, incremental deltas, trades, and synthetic 1-minute
    /// recorder snapshots are preserved.
    pub fn check_packet_order(
        &mut self,
        packet: &MarketDataPacket,
        feed_is_seeded: bool,
    ) -> PacketOrderDecision {
        if !feed_is_seeded {
            return PacketOrderDecision::Keep;
        }
        let instrument = packet.instrument();
        let is_non_empty_non_recorder_snapshot = !packet.updates().is_empty()
            && packet.updates().iter().all(|u| {
                u.as_book_snapshot()
                    .is_some_and(|s| !s.bids.is_empty() || !s.asks.is_empty())
                    && !u.is_recorder_book_snapshot()
            });
        if self.last_envelope_was_strictly_older(instrument) && is_non_empty_non_recorder_snapshot {
            let count = self
                .out_of_order_drops
                .entry(instrument.clone())
                .or_default();
            *count += 1;
            let count = *count;
            let report = count.is_power_of_two().then(|| OutOfOrderDrop {
                instrument: instrument.clone(),
                packet_ts_ns: packet.timestamp(),
                last_packet_ts_ns: self.last_packet_ts_ns(instrument).unwrap_or(0),
                count,
            });
            return PacketOrderDecision::DropOutOfOrder(report);
        }
        PacketOrderDecision::Keep
    }

    /// Earliest timestamp at which a feed outlasts its silence limit or its
    /// instrument matures, so the live loop wakes to check.
    pub fn next_check_ns(&self) -> Option<u64> {
        self.feeds
            .values()
            .flat_map(|feed| {
                let silent_ns = (!feed.silent && !feed.matured).then(|| {
                    feed.last_heard_ns
                        .saturating_add(feed.limit_ns)
                        .saturating_add(1)
                });
                silent_ns
                    .into_iter()
                    .chain(feed.maturity_ns.filter(|_| !feed.matured))
            })
            .min()
    }

    /// The feeds [`Self::hold_silent`] would newly hold at `now_ns`.
    pub fn newly_silent(&self, now_ns: u64) -> impl Iterator<Item = &InstrumentId> {
        self.feeds
            .iter()
            .filter(move |(_, feed)| {
                !feed.silent
                    && !feed.ended_by(now_ns)
                    && now_ns.saturating_sub(feed.last_heard_ns) > feed.limit_ns
            })
            .map(|(instrument, _)| instrument)
    }

    /// The feeds [`Self::end_matured`] would end at `now_ns`.
    pub fn newly_matured(&self, now_ns: u64) -> impl Iterator<Item = &InstrumentId> {
        self.feeds
            .iter()
            .filter(move |(_, feed)| !feed.matured && feed.ended_by(now_ns))
            .map(|(instrument, _)| instrument)
    }

    /// Whether `instrument` was heard and had matured by `now_ns`.
    pub fn has_ended(&self, instrument: &InstrumentId, now_ns: u64) -> bool {
        self.feeds
            .get(instrument)
            .is_some_and(|feed| feed.ended_by(now_ns))
    }

    /// End every feed whose instrument has matured by `now_ns`, and return
    /// those. A matured market sends nothing more, which is no outage: its feed
    /// is never judged silent, and stops holding the strategies that read it.
    pub fn end_matured(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<InstrumentId> {
        let mut ended = Vec::new();
        for (instrument, feed) in &mut self.feeds {
            if feed.matured || !feed.ended_by(now_ns) {
                continue;
            }
            feed.matured = true;
            market_data.set_feed_matured(instrument);
            ended.push(instrument.clone());
        }
        ended
    }

    /// Mark stale every feed that has gone longer than its silence limit by
    /// `now_ns`, after ending those that have matured.
    pub fn hold_silent(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<SilentFeedHold> {
        self.end_matured(market_data, now_ns);
        let mut holds = Vec::new();
        for (instrument, feed) in &mut self.feeds {
            let silence_ns = now_ns.saturating_sub(feed.last_heard_ns);
            if feed.silent || feed.matured || silence_ns <= feed.limit_ns {
                continue;
            }
            feed.silent = true;
            if market_data.set_feed_stale(instrument, true) {
                holds.push(SilentFeedHold {
                    instrument: instrument.clone(),
                    silence_ns,
                    limit_ns: feed.limit_ns,
                });
            }
        }
        holds
    }

    /// Re-arm silence tracking at `now_ns` if an explicit staleness override
    /// cleared a feed's stale mark while `FeedSilence` still considered it held.
    fn rearm_if_silent(&mut self, instrument: &InstrumentId, now_ns: u64) {
        if let Some(feed) = self.feeds.get_mut(instrument)
            && feed.silent
        {
            feed.silent = false;
            feed.last_heard_ns = now_ns;
        }
    }
}

/// Combined live feed-health state machine bundling [`FeedAgePolicy`],
/// [`FeedSequences`], [`FeedSilence`], and gap-hold duration.
#[derive(Debug)]
pub struct LiveFeedHealth {
    gap_hold_ns: u64,
    sequences: FeedSequences,
    silence: FeedSilence,
}

impl LiveFeedHealth {
    pub fn new(
        age_policy: FeedAgePolicy,
        explicit_silence_limits_seconds: &BTreeMap<InstrumentId, f64>,
        gap_hold_ns: u64,
    ) -> Self {
        let silence = FeedSilence::from_seconds(age_policy, explicit_silence_limits_seconds);
        Self {
            gap_hold_ns,
            sequences: FeedSequences::default(),
            silence,
        }
    }

    pub fn set_gap_hold_ns(&mut self, gap_hold_ns: u64) {
        self.gap_hold_ns = gap_hold_ns;
    }

    pub fn gap_hold_ns(&self) -> u64 {
        self.gap_hold_ns
    }

    pub fn sequences(&self) -> &FeedSequences {
        &self.sequences
    }

    pub fn sequences_mut(&mut self) -> &mut FeedSequences {
        &mut self.sequences
    }

    pub fn silence(&self) -> &FeedSilence {
        &self.silence
    }

    pub fn silence_mut(&mut self) -> &mut FeedSilence {
        &mut self.silence
    }

    pub fn observe_envelope(
        &mut self,
        market_data: &mut MarketDataEngine,
        meta: FeedEnvelopeRef<'_>,
        packet: Option<&MarketDataPacket>,
        now_ns: u64,
    ) -> Option<SequenceEvent> {
        let event = self
            .sequences
            .observe(market_data, meta, now_ns, self.gap_hold_ns);
        self.silence
            .heard_envelope(market_data, meta, packet, now_ns);
        event
    }

    pub fn prepare_packet(
        &mut self,
        market_data: &mut MarketDataEngine,
        packet: MarketDataPacket,
        envelope: Option<FeedEnvelopeRef<'_>>,
        now_ns: u64,
    ) -> PreparePacketOutcome {
        prepare_packet(
            market_data,
            packet,
            envelope,
            now_ns,
            &mut self.sequences,
            &mut self.silence,
        )
    }

    pub fn prepare_packet_with_stale_override(
        &mut self,
        market_data: &mut MarketDataEngine,
        packet: MarketDataPacket,
        envelope: Option<FeedEnvelopeRef<'_>>,
        stale_override: Option<bool>,
        now_ns: u64,
    ) -> PreparePacketOutcome {
        prepare_packet_with_stale_override(
            market_data,
            packet,
            envelope,
            stale_override,
            now_ns,
            &mut self.sequences,
            &mut self.silence,
        )
    }

    pub fn prepare_deferred_preview(
        &mut self,
        market_data: &mut MarketDataEngine,
        preview: &MarketDataPacket,
        envelope: Option<FeedEnvelopeRef<'_>>,
        stale_override: Option<bool>,
        now_ns: u64,
    ) -> PrepareDeferredOutcome {
        prepare_deferred_preview(
            market_data,
            preview,
            envelope,
            stale_override,
            now_ns,
            &mut self.sequences,
            &mut self.silence,
        )
    }

    pub fn complete_deferred_packet(
        &mut self,
        market_data: &mut MarketDataEngine,
        packet: MarketDataPacket,
        envelope: Option<FeedEnvelopeRef<'_>>,
        token: DeferredPacketToken,
    ) -> CompletedDeferredPacket {
        complete_deferred_packet(
            market_data,
            packet,
            envelope,
            token,
            &mut self.sequences,
            &mut self.silence,
        )
    }

    /// Report that a deferred packet's full decode failed; see
    /// [`fail_deferred_packet`].
    pub fn fail_deferred_packet(
        &mut self,
        market_data: &mut MarketDataEngine,
        envelope: Option<FeedEnvelopeRef<'_>>,
        token: DeferredPacketToken,
        now_ns: u64,
    ) -> bool {
        fail_deferred_packet(
            market_data,
            envelope,
            token,
            now_ns,
            self.gap_hold_ns,
            &mut self.sequences,
        )
    }

    pub fn release_expired_holds(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<GapHoldReleased> {
        self.sequences
            .release_expired(market_data, now_ns, self.gap_hold_ns)
    }

    pub fn hold_silent_feeds(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<SilentFeedHold> {
        self.silence.hold_silent(market_data, now_ns)
    }

    pub fn next_hold_expiry_ns(&self) -> Option<u64> {
        self.sequences.next_hold_expiry_ns()
    }

    pub fn next_silence_check_ns(&self) -> Option<u64> {
        self.silence.next_check_ns()
    }
}
