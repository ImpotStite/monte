//! Packet-preparation, snapshot-filtering, and deferred-preview recovery
//! pipelines for [`super::LiveFeedHealth`].

use super::{
    FeedAgeChange, FeedEnvelopeRef, FeedSequences, FeedSilence, OutOfOrderDrop,
    PacketOrderDecision, UnexpectedSnapshotDrop, update_feed_age,
};
use crate::{MarketDataEngine, MarketDataPacket, MarketDataUpdate, SourceExchange};
use monte_core::InstrumentId;

/// Whether `packet` opens with a venue book snapshot that
/// [`without_seeded_recorder_snapshots`] will drop as not from its recorder: a
/// venue snapshot of a seeded order-by-order feed.
pub fn is_unexpected_snapshot(packet: &MarketDataPacket, market_data: &MarketDataEngine) -> bool {
    let Some(first) = packet.updates().first() else {
        return false;
    };
    first.as_book_snapshot().is_some()
        && !first.is_recorder_book_snapshot()
        && SourceExchange::instrument_is_order_by_order(first.instrument())
        && market_data.feed_is_seeded_order_by_order(first.instrument())
}

/// Drop recorders' book snapshots for already-valid seeded feeds and drop
/// unexpected venue book snapshots on seeded order-by-order feeds.
///
/// Feeds in `sequences.reseeding` accept the new session's first recorder book
/// snapshot, or—for non-order-by-order (level) venues—the first non-empty
/// venue `BookSnapshot` / BBO, clearing `reseeding` so later periodic recorder
/// snapshots do not overwrite live state.
pub fn without_seeded_recorder_snapshots(
    packet: MarketDataPacket,
    market_data: &MarketDataEngine,
    sequences: &mut FeedSequences,
) -> (Option<MarketDataPacket>, Vec<UnexpectedSnapshotDrop>) {
    let needs_a_look = |update: &MarketDataUpdate| {
        update.is_recorder_book_snapshot()
            || (update.as_book_snapshot().is_some()
                && (SourceExchange::instrument_is_order_by_order(update.instrument())
                    || (!sequences.reseeding.is_empty()
                        && sequences.reseeding.contains(update.instrument()))))
    };
    if !packet.updates().iter().any(needs_a_look) {
        return (Some(packet), Vec::new());
    }
    let mut reseeded = Vec::new();
    let mut unexpected_drops = Vec::new();
    let packet = packet.retain_updates(|update| {
        if update.is_recorder_book_snapshot() {
            let instrument = update.instrument();
            if sequences.reseeding.contains(instrument) {
                reseeded.push(instrument.clone());
            } else if market_data.feed_is_valid(instrument) {
                return false;
            }
        } else if let Some(snapshot) = update.as_book_snapshot() {
            let instrument = update.instrument();
            if market_data.feed_is_seeded_order_by_order(instrument) {
                let count = sequences
                    .unexpected_snapshots
                    .entry(instrument.clone())
                    .or_default();
                *count += 1;
                let count = *count;
                if count.is_power_of_two() {
                    unexpected_drops.push(UnexpectedSnapshotDrop {
                        instrument: instrument.clone(),
                        count,
                    });
                }
                return false;
            }
            if !SourceExchange::instrument_is_order_by_order(instrument)
                && (!snapshot.bids.is_empty() || !snapshot.asks.is_empty())
                && sequences.reseeding.contains(instrument)
            {
                reseeded.push(instrument.clone());
            }
        }
        true
    });
    for instrument in reseeded {
        sequences.reseeding.remove(&instrument);
    }
    (packet, unexpected_drops)
}

/// Proof that a deferred preview passed out-of-order and age checks and awaits
/// full decoding and final commit via [`complete_deferred_packet`]. Carries the
/// recovery the preview earned but has not applied.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "pass to complete_deferred_packet, or to fail_deferred_packet if decoding failed"]
pub struct DeferredPacketToken {
    strictly_older: bool,
    /// The feed's stale mark clears, with this report, only on completion.
    fresh: Option<FeedAgeChange>,
    /// When a `Some(false)` stale override re-arms silence tracking.
    rearm_silence_at_ns: Option<u64>,
}

/// A fully decoded deferred packet after filtering and recovery.
#[derive(Debug)]
pub struct CompletedDeferredPacket {
    pub packet: Option<MarketDataPacket>,
    /// Set when completing the packet cleared the feed's stale mark.
    pub age_change: Option<FeedAgeChange>,
    pub unexpected_snapshots: Vec<UnexpectedSnapshotDrop>,
}

/// Result of pre-checking a deferred preview packet (such as a 1-level Binance
/// `recorder_image_preview`) before paying for a full payload decode.
#[derive(Debug)]
pub enum PrepareDeferredOutcome {
    /// Preview was dropped as strictly older out-of-order data; do not decode.
    DroppedOutOfOrder(Option<OutOfOrderDrop>),
    /// Preview would be filtered out completely (for example a periodic
    /// recorder image on an already-seeded valid feed); do not decode.
    Skip {
        age_change: Option<FeedAgeChange>,
        unexpected_snapshots: Vec<UnexpectedSnapshotDrop>,
    },
    /// Preview survived pre-filtering and requires full decoding. Nothing that
    /// could make the feed valid has been applied: stale, gap, reseeding, and
    /// book-repair holds all remain. Pass `(token, decoded_packet)` to
    /// [`complete_deferred_packet`] once decoded, or `token` to
    /// [`fail_deferred_packet`] if decoding fails.
    DecodeNeeded {
        token: DeferredPacketToken,
        /// Only ever [`FeedAgeChange::Stale`]; recovery is reported by
        /// [`CompletedDeferredPacket::age_change`].
        age_change: Option<FeedAgeChange>,
    },
}

/// Result of applying the shared live packet-preparation pipeline.
#[derive(Debug)]
pub enum PreparePacketOutcome {
    /// Packet dropped before age check and book mutation because its timestamp
    /// was strictly older than the highest timestamp already seen on this
    /// off-chain feed in the current publisher session.
    DroppedOutOfOrder(Option<OutOfOrderDrop>),
    /// Packet evaluated for staleness/recovery and filtered for seeded
    /// recorder / unexpected venue snapshots.
    Processed {
        packet: Option<MarketDataPacket>,
        age_change: Option<FeedAgeChange>,
        unexpected_snapshots: Vec<UnexpectedSnapshotDrop>,
    },
}

/// Drop a strictly older packet before it can touch feed health.
fn check_order(
    market_data: &MarketDataEngine,
    packet: &MarketDataPacket,
    silence: &mut FeedSilence,
    sequences: &FeedSequences,
    envelope: Option<FeedEnvelopeRef<'_>>,
) -> Result<(), Option<OutOfOrderDrop>> {
    let feed = market_data.feeds.get(packet.instrument());
    if feed.is_some_and(|feed| sequences.bitget_gap_image(packet, envelope, feed)) {
        return Ok(());
    }
    let feed_is_seeded = feed.is_some_and(monte_feed::Feed::is_valid);
    match silence.check_packet_order(packet, feed_is_seeded) {
        PacketOrderDecision::Keep => Ok(()),
        PacketOrderDecision::DropOutOfOrder(report) => Err(report),
    }
}

/// Mark the feed stale or fresh from `stale_override`, or else from the
/// packet's age.
fn apply_age(
    market_data: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    envelope: Option<FeedEnvelopeRef<'_>>,
    stale_override: Option<bool>,
    now_ns: u64,
    silence: &FeedSilence,
) -> Option<FeedAgeChange> {
    if let Some(forced_stale) = stale_override {
        let instrument = packet.instrument().clone();
        let changed = market_data.set_feed_stale(&instrument, forced_stale);
        if changed {
            let (stale_limit_ns, fresh_limit_ns) =
                silence.age_policy.stale_and_fresh_limits_ns(&instrument);
            let age_ns = now_ns.saturating_sub(packet.timestamp());
            Some(if forced_stale {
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
        } else {
            None
        }
    } else {
        let skip_age = !silence.last_envelope_was_new(packet.instrument())
            || is_unexpected_snapshot(packet, market_data);
        (!skip_age)
            .then(|| update_feed_age(market_data, packet, envelope, now_ns, &silence.age_policy))
            .flatten()
    }
}

/// Hold a restarted Kraken Futures feed until its new session's image, unless a
/// sequence-gap hold already covers it.
fn hold_restarted_futures(
    market_data: &mut MarketDataEngine,
    instrument: &InstrumentId,
    sequences: &FeedSequences,
) {
    if SourceExchange::from_instrument(instrument) == SourceExchange::KrakenFutures
        && sequences.reseeding.contains(instrument)
        && !has_timed_hold(sequences, instrument)
    {
        market_data.set_feed_gapped(instrument, true);
    }
}

fn has_timed_hold(sequences: &FeedSequences, instrument: &InstrumentId) -> bool {
    sequences
        .feeds
        .get(instrument)
        .is_some_and(|feed| feed.hold_until_ns.is_some())
}

fn commit_filtered_packet(
    market_data: &mut MarketDataEngine,
    packet: MarketDataPacket,
    envelope: Option<FeedEnvelopeRef<'_>>,
    strictly_older: bool,
    sequences: &mut FeedSequences,
) -> (Option<MarketDataPacket>, Vec<UnexpectedSnapshotDrop>) {
    // A trade can be the first packet of a restarted Futures publisher.
    // Keep the prior book unavailable even for publishers without a marker.
    let instrument = packet.instrument();
    let restarting = (!sequences.reseeding.is_empty()
        && sequences.reseeding.contains(instrument)
        && SourceExchange::from_instrument(instrument) == SourceExchange::KrakenFutures)
        .then(|| instrument.clone());
    let (packet, unexpected_snapshots) =
        without_seeded_recorder_snapshots(packet, market_data, sequences);
    if let Some(instrument) = restarting
        && !has_timed_hold(sequences, &instrument)
    {
        market_data.set_feed_gapped(&instrument, sequences.reseeding.contains(&instrument));
    }
    // Older deltas and Bitget recovery images can repair levels without
    // establishing post-gap book freshness.
    if !strictly_older && let (Some(kept), Some(meta)) = (&packet, envelope) {
        sequences.note_packet(kept, meta);
    }
    (packet, unexpected_snapshots)
}

/// Apply the shared live packet-preparation pipeline in order:
/// 1. Reject strictly older out-of-order off-chain non-recorder packets.
/// 2. Check arriving-data age/recovery unless skipped (repeated off-chain
///    timestamp or unexpected venue snapshot on a seeded order-by-order feed).
/// 3. Filter seeded recorder snapshots and unexpected venue snapshots.
/// 4. Check whether the remaining updates satisfy a gap hold.
pub fn prepare_packet(
    market_data: &mut MarketDataEngine,
    packet: MarketDataPacket,
    envelope: Option<FeedEnvelopeRef<'_>>,
    now_ns: u64,
    sequences: &mut FeedSequences,
    silence: &mut FeedSilence,
) -> PreparePacketOutcome {
    prepare_packet_with_stale_override(
        market_data,
        packet,
        envelope,
        None,
        now_ns,
        sequences,
        silence,
    )
}

/// Variant of [`prepare_packet`] supporting an explicit staleness override
/// (for deterministic direct replay). Clearing a stale mark with
/// `stale_override = Some(false)` atomically re-arms `FeedSilence` if the feed
/// was previously held silent so future silence checks continue firing.
#[allow(clippy::too_many_arguments)]
pub fn prepare_packet_with_stale_override(
    market_data: &mut MarketDataEngine,
    packet: MarketDataPacket,
    envelope: Option<FeedEnvelopeRef<'_>>,
    stale_override: Option<bool>,
    now_ns: u64,
    sequences: &mut FeedSequences,
    silence: &mut FeedSilence,
) -> PreparePacketOutcome {
    if let Err(report) = check_order(market_data, &packet, silence, sequences, envelope) {
        return PreparePacketOutcome::DroppedOutOfOrder(report);
    }
    let age_change = apply_age(
        market_data,
        &packet,
        envelope,
        stale_override,
        now_ns,
        silence,
    );
    if stale_override == Some(false) {
        silence.rearm_if_silent(packet.instrument(), now_ns);
    }
    let strictly_older = silence.last_envelope_was_strictly_older(packet.instrument());
    let (packet, unexpected_snapshots) =
        commit_filtered_packet(market_data, packet, envelope, strictly_older, sequences);
    PreparePacketOutcome::Processed {
        packet,
        age_change,
        unexpected_snapshots,
    }
}

/// Phase 1 of deferred snapshot decoding: runs out-of-order and age checks on
/// `preview` and determines whether any update would survive snapshot filtering.
/// It can add a hold (mark the feed stale, or hold a restarted Kraken Futures
/// feed), but when a decode is needed it **never** releases one.
///
/// When [`PrepareDeferredOutcome::DecodeNeeded`] is returned, decode the full
/// payload and commit it via [`complete_deferred_packet`], or report the
/// failure via [`fail_deferred_packet`]. Do either before handling another
/// envelope or timer check for this feed: the token describes the feed as of
/// this preview, so finishing it later could release a newer hold.
#[allow(clippy::too_many_arguments)]
pub fn prepare_deferred_preview(
    market_data: &mut MarketDataEngine,
    preview: &MarketDataPacket,
    envelope: Option<FeedEnvelopeRef<'_>>,
    stale_override: Option<bool>,
    now_ns: u64,
    sequences: &mut FeedSequences,
    silence: &mut FeedSilence,
) -> PrepareDeferredOutcome {
    if let Err(report) = check_order(market_data, preview, silence, sequences, envelope) {
        return PrepareDeferredOutcome::DroppedOutOfOrder(report);
    }
    // Applied first because the filter below depends on whether the feed would
    // be valid; undone if the packet still has to be decoded.
    let age_change = apply_age(
        market_data,
        preview,
        envelope,
        stale_override,
        now_ns,
        silence,
    );
    let rearm_silence_at_ns = (stale_override == Some(false)).then_some(now_ns);
    let would_keep_any = preview.updates().iter().any(|update| {
        if update.is_recorder_book_snapshot() {
            let instrument = update.instrument();
            sequences.reseeding.contains(instrument) || !market_data.feed_is_valid(instrument)
        } else if update.as_book_snapshot().is_some() {
            !market_data.feed_is_seeded_order_by_order(update.instrument())
        } else {
            true
        }
    });
    if !would_keep_any {
        // Nothing left to decode, so the preview's recovery is final.
        if let Some(at_ns) = rearm_silence_at_ns {
            silence.rearm_if_silent(preview.instrument(), at_ns);
        }
        let mut unexpected_snapshots = Vec::new();
        for update in preview.updates() {
            if !update.is_recorder_book_snapshot()
                && update.as_book_snapshot().is_some()
                && market_data.feed_is_seeded_order_by_order(update.instrument())
            {
                let instrument = update.instrument();
                let count = sequences
                    .unexpected_snapshots
                    .entry(instrument.clone())
                    .or_default();
                *count += 1;
                let count = *count;
                if count.is_power_of_two() {
                    unexpected_snapshots.push(UnexpectedSnapshotDrop {
                        instrument: instrument.clone(),
                        count,
                    });
                }
            }
        }
        return PrepareDeferredOutcome::Skip {
            age_change,
            unexpected_snapshots,
        };
    }
    hold_restarted_futures(market_data, preview.instrument(), sequences);
    let (fresh, age_change) = match age_change {
        Some(change @ FeedAgeChange::Fresh { .. }) => {
            market_data.set_feed_stale(preview.instrument(), true);
            (Some(change), None)
        }
        change => (None, change),
    };
    let token = DeferredPacketToken {
        strictly_older: silence.last_envelope_was_strictly_older(preview.instrument()),
        fresh,
        rearm_silence_at_ns,
    };
    PrepareDeferredOutcome::DecodeNeeded { token, age_change }
}

/// Phase 2 of deferred snapshot decoding when the full decode failed: treat the
/// message as lost. Its sequence was already observed, so without this the next
/// packet would look contiguous and could make the old book valid again.
///
/// Holds the feed gapped for `gap_hold_ns` and until a later book update, as
/// after any skipped sequence. Returns whether the feed was newly marked. An
/// unsequenced message has no gap tracking, so it only keeps existing holds.
pub fn fail_deferred_packet(
    market_data: &mut MarketDataEngine,
    envelope: Option<FeedEnvelopeRef<'_>>,
    _token: DeferredPacketToken,
    now_ns: u64,
    gap_hold_ns: u64,
    sequences: &mut FeedSequences,
) -> bool {
    envelope
        .filter(|meta| meta.publisher_sequence.is_some())
        .is_some_and(|meta| {
            sequences.hold_lost_message(market_data, meta.instrument, now_ns, gap_hold_ns)
        })
}

/// Phase 2 of deferred snapshot decoding: commits stale recovery, snapshot
/// filtering, publisher-restart reseeding/gap release, and strictly-older-guarded
/// post-gap book-repair accounting on the fully decoded packet.
pub fn complete_deferred_packet(
    market_data: &mut MarketDataEngine,
    packet: MarketDataPacket,
    envelope: Option<FeedEnvelopeRef<'_>>,
    token: DeferredPacketToken,
    sequences: &mut FeedSequences,
    silence: &mut FeedSilence,
) -> CompletedDeferredPacket {
    let DeferredPacketToken {
        strictly_older,
        fresh,
        rearm_silence_at_ns,
    } = token;
    // Before filtering, as in `prepare_packet`: the filter reads validity.
    if fresh.is_some() {
        market_data.set_feed_stale(packet.instrument(), false);
    }
    if let Some(at_ns) = rearm_silence_at_ns {
        silence.rearm_if_silent(packet.instrument(), at_ns);
    }
    let (packet, unexpected_snapshots) =
        commit_filtered_packet(market_data, packet, envelope, strictly_older, sequences);
    CompletedDeferredPacket {
        packet,
        age_change: fresh,
        unexpected_snapshots,
    }
}
