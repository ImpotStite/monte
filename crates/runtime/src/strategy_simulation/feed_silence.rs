//! Holds a simulated strategy while one of its feeds is silent, on the same
//! timer, limits and recovery rules as the live loop. See "Silent feeds" in
//! `docs/architecture/feed-validity.md`.

use crate::live_feed_health::{
    FeedAgePolicy, FeedEnvelopeRef, FeedSilence, ONCHAIN_SNAPSHOT_INTERVAL_NS,
    is_unexpected_snapshot, update_feed_age,
};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataEngine, MarketDataPacket, SourceExchange};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// How often and how long a feed was held for silence within the run's
/// trading window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct SilentFeedStats {
    pub(crate) holds: usize,
    pub(crate) held_seconds: f64,
}

/// How often an on-chain recorder snapshots each book.
const SNAPSHOT_NS: u64 = ONCHAIN_SNAPSHOT_INTERVAL_NS;

/// A feed's silence limit: the strategy's, else the live default.
pub(crate) fn silence_limit_ns(instrument: &InstrumentId, seconds: Option<f64>) -> u64 {
    let limits = seconds.map(|seconds| (instrument.clone(), seconds));
    FeedSilence::from_seconds(FeedAgePolicy::default(), &limits.into_iter().collect())
        .limit_ns(instrument)
}

/// An on-chain feed with a limit short enough to pass between two of its
/// recorder's snapshots.
///
/// Live, each snapshot resets the timer and ends a hold: it shows the recorder
/// is still following the chain. Replay does not deliver them, but knows when
/// they came. A recorder takes one at every UTC minute of chain time, traded or
/// not, and one that was down fills in the minutes it missed, so the archive
/// has every minute. A limit of a minute or more therefore never runs out.
#[derive(Default)]
struct SnapshotFeed {
    limit_ns: u64,
    /// The later of its last packet and the last snapshot that reset its timer,
    /// which can be the coming one. `None` before its first packet.
    heard_ns: Option<Timestamp>,
}

pub(crate) struct ReplayFeedSilence {
    silence: FeedSilence,
    age_policy: FeedAgePolicy,
    /// Feeds replayed from an external archive. It has one row per live
    /// message, with the live receive time, so nothing about it is inferred
    /// from what Monte's recorders write.
    external_feeds: BTreeSet<InstrumentId>,
    /// Feeds whose book rows carry a venue time, so one without is a
    /// recorder's minute image. See [`Self::is_minute_image`].
    venue_timed_books: BTreeSet<InstrumentId>,
    snapshot_feeds: BTreeMap<InstrumentId, SnapshotFeed>,
    /// The latest packet or check, which a deadline never precedes: a feed can
    /// seed from a book recorded well before the replay starts.
    now_ns: Timestamp,
    start_ns: Timestamp,
    /// When each feed held now went silent.
    held_since: BTreeMap<InstrumentId, Timestamp>,
    stats: BTreeMap<InstrumentId, SilentFeedStats>,
}

impl ReplayFeedSilence {
    pub(crate) fn new(
        mut limits_ns: BTreeMap<InstrumentId, u64>,
        external_feeds: BTreeSet<InstrumentId>,
        start_ns: Timestamp,
    ) -> Self {
        let age_policy = FeedAgePolicy::default();
        let mut snapshot_feeds = BTreeMap::new();
        for (instrument, limit_ns) in &mut limits_ns {
            if !SourceExchange::from_instrument(instrument).is_onchain()
                || external_feeds.contains(instrument)
            {
                continue;
            }
            if *limit_ns >= SNAPSHOT_NS {
                *limit_ns = u64::MAX;
            } else {
                let feed = SnapshotFeed {
                    limit_ns: *limit_ns,
                    heard_ns: None,
                };
                snapshot_feeds.insert(instrument.clone(), feed);
            }
        }
        Self {
            silence: FeedSilence::new(age_policy.clone(), limits_ns),
            age_policy,
            external_feeds,
            venue_timed_books: BTreeSet::new(),
            snapshot_feeds,
            now_ns: 0,
            start_ns,
            held_since: BTreeMap::new(),
            stats: BTreeMap::new(),
        }
    }

    /// Whether `packet` comes from a market that has matured since its feed was
    /// first heard. Strategies take no more from it, such as the emptied book
    /// a `PENDLE` archive goes on recording.
    pub(crate) fn has_ended(&self, packet: &MarketDataPacket) -> bool {
        self.silence
            .has_ended(packet.instrument(), packet.timestamp())
    }

    /// Account for `packet` before the engine applies it. Returns whether it
    /// ended its feed's hold.
    pub(crate) fn heard(
        &mut self,
        market_data: &mut MarketDataEngine,
        packet: &MarketDataPacket,
    ) -> bool {
        let instrument = packet.instrument();
        let now_ns = packet.timestamp();
        self.now_ns = self.now_ns.max(now_ns);
        if self.is_minute_image(packet) {
            return false;
        }
        self.silence
            .heard_direct(market_data, instrument, packet, now_ns);
        if !self.snapshot_feeds.is_empty() {
            self.reset_until_snapshot(market_data, instrument, now_ns);
        }
        if self.held_since.is_empty()
            || !self.held_since.contains_key(instrument)
            || !self.silence.last_envelope_was_new(instrument)
            || is_unexpected_snapshot(packet, market_data)
            || update_feed_age(market_data, packet, None, now_ns, &self.age_policy).is_none()
        {
            return false;
        }
        self.end_hold(&instrument.clone(), now_ns);
        true
    }

    /// Whether `packet` is only an off-chain recorder's minute image, which
    /// repeats a book already heard. Live, an image keeps the receive time of
    /// the last depth it holds, so it neither resets the timer nor ends a
    /// hold. Its archived row has the time it was written instead, and no
    /// venue time.
    ///
    /// Some venues send no venue time on any book row, so a row without one is
    /// an image only once the feed's book has shown one. An empty snapshot
    /// drops the book, and the next snapshot is then news whoever wrote it.
    fn is_minute_image(&mut self, packet: &MarketDataPacket) -> bool {
        let instrument = packet.instrument();
        if self.external_feeds.contains(instrument) {
            return false;
        }
        let mut only_images = true;
        for update in packet.updates() {
            let snapshot = update.as_book_snapshot();
            if snapshot.is_some_and(|book| book.bids.is_empty() && book.asks.is_empty()) {
                self.venue_timed_books.remove(instrument);
                only_images = false;
            } else if update.header.venue_timestamp_ns.is_some() {
                if update.updates_book() && !self.venue_timed_books.contains(instrument) {
                    self.venue_timed_books.insert(instrument.clone());
                }
                only_images = false;
            } else if snapshot.is_none() {
                only_images = false;
            }
        }
        only_images && self.venue_timed_books.contains(instrument)
    }

    /// Reset an on-chain feed's timer at `at_ns`, when a packet or snapshot
    /// came, and again at the next snapshot if that comes within the limit.
    fn reset_until_snapshot(
        &mut self,
        market_data: &MarketDataEngine,
        instrument: &InstrumentId,
        at_ns: Timestamp,
    ) {
        let Some(feed) = self.snapshot_feeds.get_mut(instrument) else {
            return;
        };
        let snapshot_ns = next_snapshot_ns(at_ns);
        let heard_ns = match snapshot_ns - at_ns <= feed.limit_ns {
            true => snapshot_ns,
            false => at_ns,
        };
        feed.heard_ns = Some(heard_ns);
        self.silence.heard_envelope(
            market_data,
            FeedEnvelopeRef::direct(instrument),
            None,
            heard_ns,
        );
    }

    /// When the next snapshot ends a hold on an on-chain feed.
    fn next_release_ns(&self) -> Option<Timestamp> {
        self.held_since
            .iter()
            .filter(|(instrument, _)| self.snapshot_feeds.contains_key(*instrument))
            .map(|(_, &since_ns)| next_snapshot_ns(since_ns))
            .min()
    }

    /// End the hold on each on-chain feed that a snapshot has reached by
    /// `now_ns`, and return those feeds.
    pub(crate) fn release_on_snapshot(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: Timestamp,
    ) -> Vec<InstrumentId> {
        if self.next_release_ns().is_none_or(|due_ns| due_ns > now_ns) {
            return Vec::new();
        }
        let released: Vec<_> = self
            .held_since
            .iter()
            .filter(|&(instrument, &since_ns)| {
                self.snapshot_feeds.contains_key(instrument) && next_snapshot_ns(since_ns) <= now_ns
            })
            .map(|(instrument, _)| instrument.clone())
            .collect();
        for instrument in &released {
            market_data.set_feed_stale(instrument, false);
            self.reset_until_snapshot(market_data, instrument, now_ns);
            self.end_hold(instrument, now_ns);
        }
        released
    }

    /// When the next feed outlasts its limit or matures, or a snapshot ends a
    /// hold.
    pub(crate) fn next_check_ns(&self) -> Option<Timestamp> {
        self.silence
            .next_check_ns()
            .filter(|&check_ns| check_ns < Timestamp::MAX)
            .into_iter()
            .chain(self.next_release_ns())
            .min()
            .map(|check_ns| check_ns.max(self.now_ns))
    }

    /// Whether a check at `now_ns` would hold, release or end a feed that `reads`
    /// accepts.
    pub(crate) fn is_due(&self, now_ns: Timestamp, reads: impl Fn(&InstrumentId) -> bool) -> bool {
        self.silence.newly_silent(now_ns).any(&reads)
            || self.silence.newly_matured(now_ns).any(&reads)
            || self.held_since.iter().any(|(instrument, &since_ns)| {
                self.snapshot_feeds.contains_key(instrument)
                    && next_snapshot_ns(since_ns) <= now_ns
                    && reads(instrument)
            })
    }

    /// End each feed whose instrument has matured by `now_ns`, and the hold on
    /// it, and return those feeds.
    pub(crate) fn end_matured(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: Timestamp,
    ) -> Vec<InstrumentId> {
        let ended = self.silence.end_matured(market_data, now_ns);
        for instrument in &ended {
            self.snapshot_feeds.remove(instrument);
            self.end_hold(instrument, now_ns);
        }
        ended
    }

    /// Mark stale each feed that has outlasted its limit by `now_ns`, and
    /// return those that were not stale before.
    pub(crate) fn hold_silent(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: Timestamp,
    ) -> Vec<InstrumentId> {
        self.now_ns = self.now_ns.max(now_ns);
        // A feed seeded from a book recorded well before the replay starts has
        // had snapshots since.
        let snapshot_ns = now_ns - now_ns % SNAPSHOT_NS;
        let behind: Vec<_> = self
            .snapshot_feeds
            .iter()
            .filter(|(instrument, feed)| {
                feed.heard_ns.is_some_and(|heard_ns| heard_ns < snapshot_ns)
                    && !self.held_since.contains_key(*instrument)
            })
            .map(|(instrument, _)| instrument.clone())
            .collect();
        for instrument in &behind {
            self.reset_until_snapshot(market_data, instrument, snapshot_ns);
        }
        let held: Vec<_> = self
            .silence
            .hold_silent(market_data, now_ns)
            .into_iter()
            .map(|hold| hold.instrument)
            .collect();
        for instrument in &held {
            self.held_since.insert(instrument.clone(), now_ns);
        }
        held
    }

    fn end_hold(&mut self, instrument: &InstrumentId, now_ns: Timestamp) {
        let Some(since_ns) = self.held_since.remove(instrument) else {
            return;
        };
        let held_ns = now_ns.saturating_sub(since_ns.max(self.start_ns));
        if held_ns == 0 {
            return;
        }
        let stats = self.stats.entry(instrument.clone()).or_default();
        stats.holds += 1;
        stats.held_seconds += held_ns as f64 / 1e9;
    }

    /// Count the holds still open at `end_ns`.
    pub(crate) fn finish(&mut self, end_ns: Timestamp) {
        for instrument in self.held_since.keys().cloned().collect::<Vec<_>>() {
            self.end_hold(&instrument, end_ns);
        }
    }

    /// The feeds held in the trading window that `reads` accepts.
    pub(crate) fn stats(
        &self,
        reads: impl Fn(&InstrumentId) -> bool,
    ) -> BTreeMap<InstrumentId, SilentFeedStats> {
        self.stats
            .iter()
            .filter(|(instrument, _)| reads(instrument))
            .map(|(instrument, stats)| (instrument.clone(), *stats))
            .collect()
    }
}

/// The first snapshot after `at_ns`.
fn next_snapshot_ns(at_ns: Timestamp) -> Timestamp {
    at_ns - at_ns % SNAPSHOT_NS + SNAPSHOT_NS
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_engine::MarketDataUpdate;
    use monte_feed::{BookSnapshot, FeedBookLevel};
    use monte_signals::SignalRegistry;

    const SECOND: u64 = 1_000_000_000;
    const FAST: &str = "BINANCE.MONUSDTP";
    const SLOW: &str = "COINBASE.MONUSD";
    const ONCHAIN: &str = "KURU2.MONUSDC";

    fn setup(limits: &[(&str, f64)], start_ns: u64) -> (MarketDataEngine, ReplayFeedSilence) {
        setup_with_external(limits, &[], start_ns)
    }

    fn setup_with_external(
        limits: &[(&str, f64)],
        external: &[&str],
        start_ns: u64,
    ) -> (MarketDataEngine, ReplayFeedSilence) {
        let instruments = [FAST, SLOW, ONCHAIN, MATURING].map(InstrumentId::from);
        let limits: BTreeMap<_, _> = limits.iter().copied().collect();
        let limits_ns = instruments
            .iter()
            .map(|id| {
                (
                    id.clone(),
                    silence_limit_ns(id, limits.get(id.as_str()).copied()),
                )
            })
            .collect();
        let external = external.iter().copied().map(InstrumentId::from).collect();
        let silence = ReplayFeedSilence::new(limits_ns, external, start_ns);
        let engine = MarketDataEngine::from_signal_configs(
            &[],
            instruments.to_vec(),
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        (engine, silence)
    }

    fn book(instrument: &str, timestamp: u64) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            timestamp,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(1.0, 1.0)],
            vec![FeedBookLevel::aggregate(1.1, 1.0)],
        ))])
    }

    #[test]
    fn a_configured_limit_replaces_the_default() {
        let (mut engine, mut silence) = setup(&[(FAST, 2.0)], 0);
        for instrument in [FAST, SLOW, ONCHAIN] {
            silence.heard(&mut engine, &book(instrument, 100 * SECOND));
        }
        // Exactly at the limit is not yet silent.
        assert_eq!(silence.next_check_ns(), Some(102 * SECOND + 1));
        assert!(silence.hold_silent(&mut engine, 102 * SECOND).is_empty());
        assert!(silence.is_due(102 * SECOND + 1, |id| id.as_str() == FAST));
        assert!(!silence.is_due(102 * SECOND + 1, |id| id.as_str() == SLOW));
        assert_eq!(
            silence.hold_silent(&mut engine, 102 * SECOND + 1),
            [InstrumentId::from(FAST)]
        );
        // The off-chain default is 30 s. Snapshots keep the on-chain feed fresh.
        assert_eq!(silence.next_check_ns(), Some(130 * SECOND + 1));
        assert_eq!(
            silence.hold_silent(&mut engine, 130 * SECOND + 1),
            [InstrumentId::from(SLOW)]
        );
        assert_eq!(silence.next_check_ns(), None);
        assert!(!engine.feed_is_stale(&InstrumentId::from(ONCHAIN)));
    }

    #[test]
    fn an_update_ends_only_its_own_feeds_hold() {
        let (mut engine, mut silence) = setup(&[(FAST, 2.0), (SLOW, 2.0)], 101 * SECOND);
        silence.heard(&mut engine, &book(FAST, 98 * SECOND));
        silence.heard(&mut engine, &book(SLOW, 98 * SECOND));
        assert_eq!(silence.hold_silent(&mut engine, 100 * SECOND + 1).len(), 2);
        assert!(silence.hold_silent(&mut engine, 101 * SECOND).is_empty());

        assert!(silence.heard(&mut engine, &book(FAST, 104 * SECOND)));
        assert!(!silence.heard(&mut engine, &book(FAST, 105 * SECOND)));
        assert!(!engine.feed_is_stale(&InstrumentId::from(FAST)));
        assert!(engine.feed_is_stale(&InstrumentId::from(SLOW)));
        assert_eq!(silence.next_check_ns(), Some(107 * SECOND + 1));

        // Only time held inside the trading window counts.
        silence.finish(111 * SECOND);
        let stats = silence.stats(|_| true);
        let held = |id: &str| {
            (
                stats[&InstrumentId::from(id)].holds,
                stats[&InstrumentId::from(id)].held_seconds,
            )
        };
        assert_eq!(held(FAST), (1, 3.0));
        assert_eq!(held(SLOW), (1, 10.0));
        assert_eq!(silence.stats(|id| id.as_str() == FAST).len(), 1);
    }

    fn venue_timed(packet: MarketDataPacket) -> MarketDataPacket {
        let venue_ns = packet.timestamp() - 1;
        let mut updates = packet.updates().to_vec();
        for update in &mut updates {
            update.header.venue_timestamp_ns = Some(venue_ns);
        }
        MarketDataPacket::new(updates)
    }

    fn empty_book(instrument: &str, timestamp: u64) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            timestamp,
            InstrumentId::from(instrument),
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ))])
    }

    /// A recorder keeps writing its minute image after the venue's depth
    /// stops. It must neither delay the hold nor end it, as live.
    #[test]
    fn a_minute_image_neither_resets_the_timer_nor_ends_a_hold() {
        let (mut engine, mut silence) = setup(&[], 0);
        let fast = InstrumentId::from(FAST);
        silence.heard(&mut engine, &venue_timed(book(FAST, 100 * SECOND)));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(130 * SECOND + 1));
        assert_eq!(silence.hold_silent(&mut engine, 130 * SECOND + 1).len(), 1);
        for minute in [180, 240] {
            assert!(!silence.heard(&mut engine, &book(FAST, minute * SECOND)));
            assert!(engine.feed_is_stale(&fast));
        }
        assert!(silence.heard(&mut engine, &venue_timed(book(FAST, 250 * SECOND))));
        assert!(!engine.feed_is_stale(&fast));
    }

    /// Binance spot's partial depth is all snapshots without a venue time.
    #[test]
    fn a_book_that_never_has_a_venue_time_still_counts() {
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &book(FAST, 100 * SECOND));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(150 * SECOND + 1));
        assert_eq!(silence.hold_silent(&mut engine, 150 * SECOND + 1).len(), 1);
        assert!(silence.heard(&mut engine, &book(FAST, 160 * SECOND)));
    }

    /// Some venues reseed a lost book with a snapshot that has no venue time.
    #[test]
    fn a_snapshot_after_the_book_is_lost_counts() {
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &venue_timed(book(FAST, 100 * SECOND)));
        silence.heard(&mut engine, &empty_book(FAST, 110 * SECOND));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(150 * SECOND + 1));
    }

    /// An on-chain market goes quiet at 100 s. Its recorder's snapshots at 120 s
    /// and 180 s reset the timer and end a hold, as live, whether or not the
    /// limit had run out.
    #[test]
    fn a_snapshot_resets_an_onchain_timer_and_ends_its_hold() {
        let onchain = InstrumentId::from(ONCHAIN);
        let (mut engine, mut silence) = setup(&[(ONCHAIN, 25.0)], 0);
        silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
        // The snapshot at 120 s is within the limit.
        assert_eq!(silence.next_check_ns(), Some(145 * SECOND + 1));
        assert_eq!(
            silence.hold_silent(&mut engine, 145 * SECOND + 1),
            std::slice::from_ref(&onchain)
        );
        assert_eq!(silence.next_check_ns(), Some(180 * SECOND));
        assert!(!silence.is_due(180 * SECOND - 1, |_| true));
        assert!(silence.is_due(180 * SECOND, |id| *id == onchain));
        assert!(!silence.is_due(180 * SECOND, |id| id.as_str() == FAST));
        assert_eq!(
            silence.release_on_snapshot(&mut engine, 180 * SECOND),
            std::slice::from_ref(&onchain)
        );
        assert!(!engine.feed_is_stale(&onchain));
        // Quiet again after it, until an update.
        assert_eq!(silence.next_check_ns(), Some(205 * SECOND + 1));
        assert_eq!(silence.hold_silent(&mut engine, 205 * SECOND + 1).len(), 1);
        assert!(silence.heard(&mut engine, &book(ONCHAIN, 210 * SECOND)));
        assert!(!engine.feed_is_stale(&onchain));
        assert_eq!(silence.stats(|_| true)[&onchain].holds, 2);
    }

    #[test]
    fn snapshots_keep_an_onchain_feed_fresh_under_a_limit_of_a_minute_or_more() {
        for limit in [60.0, 90.0] {
            let (mut engine, mut silence) = setup(&[(ONCHAIN, limit)], 0);
            silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
            assert_eq!(silence.next_check_ns(), None);
        }
    }

    /// An external archive of an on-chain feed holds only what its publisher
    /// sent, so no snapshot is assumed under a long limit or a short one.
    #[test]
    fn an_external_onchain_feed_has_no_assumed_snapshots() {
        for (limits, silent_ns) in [
            (vec![], 190 * SECOND + 1),
            (vec![(ONCHAIN, 25.0)], 125 * SECOND + 1),
        ] {
            let (mut engine, mut silence) = setup_with_external(&limits, &[ONCHAIN], 0);
            silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
            assert_eq!(silence.next_check_ns(), Some(silent_ns));
            assert_eq!(silence.hold_silent(&mut engine, silent_ns).len(), 1);
            assert_eq!(silence.next_check_ns(), None);
            assert!(
                silence
                    .release_on_snapshot(&mut engine, 600 * SECOND)
                    .is_empty()
            );
            assert!(engine.feed_is_stale(&InstrumentId::from(ONCHAIN)));
        }
    }

    /// A publisher can send a venue time on some snapshots only. Each one
    /// counts, as live.
    #[test]
    fn an_external_snapshot_without_a_venue_time_counts() {
        let (mut engine, mut silence) = setup_with_external(&[], &[FAST], 0);
        silence.heard(&mut engine, &venue_timed(book(FAST, 100 * SECOND)));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(150 * SECOND + 1));
    }

    /// The seed is as of 100 s and the replay starts at 610 s, 10 s after a
    /// snapshot the timer must count from.
    #[test]
    fn an_old_onchain_seed_counts_the_snapshots_since() {
        let (mut engine, mut silence) = setup(&[(ONCHAIN, 25.0)], 0);
        silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
        silence.heard(&mut engine, &book(FAST, 610 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(610 * SECOND));
        assert!(silence.hold_silent(&mut engine, 610 * SECOND).is_empty());
        assert_eq!(silence.next_check_ns(), Some(625 * SECOND + 1));
    }

    /// A book recorded before the replay starts seeds a feed that is already
    /// past its limit. The check must not run in the past.
    #[test]
    fn a_check_never_runs_before_the_latest_packet() {
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &book(SLOW, 10 * SECOND));
        silence.heard(&mut engine, &book(FAST, 100 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(100 * SECOND));
    }

    const MATURING: &str = "PENDLELOB.143.PT_AAA_14JAN2027_AAAAAA";
    const MATURITY: u64 = 1_799_884_800 * SECOND;

    /// A matured market sends nothing more. That is not an outage.
    #[test]
    fn a_matured_feed_is_never_silent() {
        let lob = InstrumentId::from(MATURING);
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &book(MATURING, MATURITY - 5 * SECOND));
        silence.heard(&mut engine, &book(SLOW, MATURITY - 5 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(MATURITY));
        assert!(!silence.is_due(MATURITY - 1, |_| true));
        assert!(silence.is_due(MATURITY, |id| *id == lob));
        assert!(!silence.is_due(MATURITY, |id| id.as_str() == SLOW));
        assert_eq!(
            silence.end_matured(&mut engine, MATURITY),
            std::slice::from_ref(&lob)
        );
        assert!(engine.feed_is_matured(&lob) && !engine.feed_is_valid(&lob));
        // Only the other feed can still go silent.
        let silent = MATURITY + 25 * SECOND + 1;
        assert_eq!(silence.next_check_ns(), Some(silent));
        assert_eq!(
            silence.hold_silent(&mut engine, silent),
            [InstrumentId::from(SLOW)]
        );
        assert!(!engine.feed_is_stale(&lob));
        assert!(silence.has_ended(&book(MATURING, MATURITY)));
        assert!(!silence.has_ended(&book(MATURING, MATURITY - 1)));
        assert!(!silence.has_ended(&book(SLOW, silent)));
    }

    /// A feed that goes quiet before maturity is held, until maturity.
    #[test]
    fn maturity_ends_a_hold() {
        let lob = InstrumentId::from(MATURING);
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &book(MATURING, MATURITY - 40 * SECOND));
        let silent = MATURITY - 10 * SECOND + 1;
        assert_eq!(silence.hold_silent(&mut engine, silent).len(), 1);
        assert_eq!(silence.next_check_ns(), Some(MATURITY));
        assert_eq!(silence.end_matured(&mut engine, MATURITY).len(), 1);
        silence.finish(MATURITY + 100 * SECOND);
        let held = silence.stats(|_| true)[&lob];
        assert_eq!(held.holds, 1);
        assert!((held.held_seconds - 10.0).abs() < 1e-6, "{held:?}");
    }

    /// A feed first heard after its maturity was never of use: nothing says
    /// that its market is the one meant.
    #[test]
    fn a_feed_first_heard_after_maturity_is_not_ended() {
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &book(MATURING, MATURITY));
        assert!(!silence.has_ended(&book(MATURING, MATURITY + 1)));
        assert_eq!(silence.next_check_ns(), Some(MATURITY + 30 * SECOND + 1));
        assert!(silence.end_matured(&mut engine, MATURITY + 1).is_empty());
    }
}
