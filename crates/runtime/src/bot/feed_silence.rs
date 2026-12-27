//! Thin `monte_bot` adapter over [`crate::live_feed_health`], preserving bot's
//! [`FeedHold`] / [`ActionTriggerType`] reporting and log wording while sharing
//! all feed-age, silence, out-of-order, sequence-gap, and snapshot-filtering
//! logic with `monte_signal_runner`.
//!
//! See `docs/architecture/feed-validity.md`.

use super::*;
#[cfg(test)]
use crate::live_feed_health::{FRESH_FEED_AGE_NS, FeedAgePolicy};
use crate::live_feed_health::{
    self, DEFAULT_FEED_GAP_HOLD_NS, DEFAULT_STALE_FEED_AGE_NS, FeedAgeChange,
    OutOfOrderDrop, PreparePacketOutcome, SequenceEvent, UnexpectedSnapshotDrop, session_clause,
};

/// Data that arrives older than this marks its feed stale, and so invalid.
pub(super) const STALE_FEED_AGE_NS: u64 = DEFAULT_STALE_FEED_AGE_NS;

/// A stale feed is fresh again only once data arrives younger than this.
#[cfg(test)]
pub(super) const FRESH_FEED_AGE_NS_BOT: u64 = FRESH_FEED_AGE_NS;

/// How long a feed stays invalid after messages were lost on the way here.
pub(super) const FEED_GAP_HOLD_NS: u64 = DEFAULT_FEED_GAP_HOLD_NS;

/// Format a shared [`FeedAgeChange`] into `monte_bot`'s [`FeedHold`].
pub(super) fn feed_age_change_to_hold(change: FeedAgeChange) -> FeedHold {
    match change {
        FeedAgeChange::Stale {
            instrument,
            age_ns,
            stale_limit_ns,
        } => FeedHold {
            message: format!(
                "feed {instrument} stale: data arrived {:.1}s old (limit {}s); cancelling open orders and holding until it is fresh",
                age_ns as f64 / 1e9,
                stale_limit_ns as f64 / 1e9
            ),
            holds: true,
            trigger: ActionTriggerType::StaleFeed,
        },
        FeedAgeChange::Fresh {
            instrument,
            age_ns,
            fresh_limit_ns,
        } => FeedHold {
            message: format!(
                "feed {instrument} fresh again: data arrived {:.1}s old (under {}s)",
                age_ns as f64 / 1e9,
                fresh_limit_ns as f64 / 1e9
            ),
            holds: false,
            trigger: ActionTriggerType::StaleFeed,
        },
    }
}

/// Format an unexpected venue book snapshot drop on a seeded order-by-order feed.
pub(super) fn unexpected_snapshot_message(drop: &UnexpectedSnapshotDrop) -> String {
    format!(
        "feed {} dropped a venue book snapshot ({} so far): an \
         order-by-order feed takes book snapshots only from its recorder, so \
         this one came from elsewhere",
        drop.instrument, drop.count
    )
}

/// Format a strictly older out-of-order off-chain packet drop.
pub(super) fn out_of_order_drop_message(drop: &OutOfOrderDrop) -> String {
    format!(
        "feed {} dropped out-of-order packet (ts {} < last {}; {} so far)",
        drop.instrument, drop.packet_ts_ns, drop.last_packet_ts_ns, drop.count
    )
}

#[cfg(test)]
pub(super) fn update_feed_age(
    market_data: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    envelope: Option<&EnvelopeMeta>,
    now_ns: u64,
) -> Option<FeedHold> {
    live_feed_health::update_feed_age(
        market_data,
        packet,
        envelope.map(EnvelopeMeta::as_feed_health_ref),
        now_ns,
        &FeedAgePolicy::default(),
    )
    .map(feed_age_change_to_hold)
}

pub(super) fn is_unexpected_snapshot(
    packet: &MarketDataPacket,
    market_data: &MarketDataEngine,
) -> bool {
    live_feed_health::is_unexpected_snapshot(packet, market_data)
}

/// Thin bot adapter over [`live_feed_health::FeedSilence`].
#[derive(Debug, Default)]
pub(super) struct FeedSilence {
    inner: live_feed_health::FeedSilence,
}

impl FeedSilence {
    pub(super) fn from_config(config: &RuntimeConfig) -> Self {
        // The runtime config replaces the strategy's own limits.
        let mut limits =
            monte_config::max_feed_silence_from_settings(&config.strategy.feed_settings);
        limits.extend(config.feed_overrides.iter().filter_map(|(instrument, settings)| {
            Some((instrument.clone(), settings.max_feed_silence_seconds?))
        }));
        limits.extend(config.max_feed_silence_seconds.clone());
        Self {
            inner: live_feed_health::FeedSilence::from_seconds(feed_overrides::age_policy(config), &limits),
        }
    }

    #[cfg(test)]
    pub(super) fn limit_ns(&self, instrument: &InstrumentId) -> u64 {
        self.inner.limit_ns(instrument)
    }

    pub(super) fn stale_limit_ns(&self, instrument: &InstrumentId) -> u64 {
        self.inner.stale_limit_ns(instrument)
    }

    pub(super) fn heard_envelope(
        &mut self,
        market_data: &MarketDataEngine,
        envelope: &ParsedEnvelope,
        now_ns: u64,
    ) {
        self.inner.heard_envelope(
            market_data,
            envelope.as_feed_health_ref(),
            envelope.packet.as_ref(),
            now_ns,
        );
    }

    pub(super) fn reset_packet_ts(&mut self, instrument: &InstrumentId) {
        self.inner.reset_packet_ts(instrument);
    }

    pub(super) fn next_check_ns(&self) -> Option<u64> {
        self.inner.next_check_ns()
    }

    pub(super) fn hold_silent(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<FeedHold> {
        self.inner
            .hold_silent(market_data, now_ns)
            .into_iter()
            .map(|hold| FeedHold {
                message: format!(
                    "feed {} stale: nothing arrived for {:.1}s (limit {}s); cancelling open orders and holding until it is fresh",
                    hold.instrument,
                    hold.silence_ns as f64 / 1e9,
                    hold.limit_ns as f64 / 1e9,
                ),
                holds: true,
                trigger: ActionTriggerType::StaleFeed,
            })
            .collect()
    }

    pub(super) fn inner_mut(&mut self) -> &mut live_feed_health::FeedSilence {
        &mut self.inner
    }
}

/// Thin bot adapter over [`live_feed_health::FeedSequences`].
#[derive(Debug, Default)]
pub(super) struct FeedSequences {
    inner: live_feed_health::FeedSequences,
    /// Set when a hold is released or a dropped recorder snapshot makes a feed
    /// fresh again, until the loop runs the strategy cycle that prices against
    /// the feed again.
    pub(super) release_cycle_due: bool,
    /// Formatted snapshot drop messages (used by unit tests verifying
    /// `without_seeded_recorder_snapshots` directly).
    #[cfg(test)]
    pub(super) errors: Vec<String>,
}

impl FeedSequences {
    pub(super) fn observe(
        &mut self,
        market_data: &mut MarketDataEngine,
        envelope: &EnvelopeMeta,
        now_ns: u64,
    ) -> Option<FeedHold> {
        let event = self.inner.observe(
            market_data,
            envelope.as_feed_health_ref(),
            now_ns,
            FEED_GAP_HOLD_NS,
        )?;
        Some(match event {
            SequenceEvent::SessionChanged {
                instrument,
                previous_session,
                session,
            } => FeedHold {
                message: format!(
                    "feed {instrument} publisher session changed from {} to {} (a \
                     recorder restart or resync); the feed is not held",
                    previous_session.as_deref().unwrap_or("none"),
                    session.as_deref().unwrap_or("none"),
                ),
                holds: false,
                trigger: ActionTriggerType::FeedGap,
            },
            SequenceEvent::Gap {
                instrument,
                missing,
                from_sequence,
                sequence,
                session,
                hold_ns,
                ..
            } => FeedHold {
                message: format!(
                    "feed {instrument} lost {missing} message{}: publisher_sequence {} \
                     {sequence}{}; cancelling open orders and holding for {}s",
                    if missing == 1 { "" } else { "s" },
                    match from_sequence {
                        Some(last) => format!("went from {last} to"),
                        None => "began a new session at".to_owned(),
                    },
                    session_clause(session.as_deref()),
                    hold_ns / 1_000_000_000
                ),
                holds: true,
                trigger: ActionTriggerType::FeedGap,
            },
        })
    }

    pub(super) fn next_hold_expiry_ns(&self) -> Option<u64> {
        self.inner.next_hold_expiry_ns()
    }

    pub(super) fn release_expired(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<FeedHold> {
        let released = self
            .inner
            .release_expired(market_data, now_ns, FEED_GAP_HOLD_NS);
        if !released.is_empty() {
            self.release_cycle_due = true;
        }
        released
            .into_iter()
            .map(|entry| FeedHold {
                message: format!(
                    "feed {} valid again after its {}s hold for lost messages",
                    entry.instrument,
                    entry.hold_ns / 1_000_000_000
                ),
                holds: false,
                trigger: ActionTriggerType::FeedGap,
            })
            .collect()
    }

    pub(super) fn clear_hold(&mut self, instrument: &InstrumentId) {
        self.inner.clear_hold(instrument);
    }

    pub(super) fn reset_instrument(&mut self, instrument: &InstrumentId) {
        self.inner.reset_instrument(instrument);
    }

    pub(super) fn mark_reseeding(&mut self, instrument: InstrumentId) {
        self.inner.mark_reseeding(instrument);
    }

    #[cfg(test)]
    pub(super) fn reseeding(&self) -> &BTreeSet<InstrumentId> {
        self.inner.reseeding()
    }

    /// Run the shared live packet-preparation pipeline (strictly-older
    /// off-chain packet guard, feed-age staleness/recovery, and seeded
    /// recorder / unexpected venue snapshot filtering).
    pub(super) fn prepare_packet(
        &mut self,
        market_data: &mut MarketDataEngine,
        packet: MarketDataPacket,
        envelope: Option<&EnvelopeMeta>,
        now_ns: u64,
        silence: &mut FeedSilence,
    ) -> PreparePacketOutcome {
        live_feed_health::prepare_packet(
            market_data,
            packet,
            envelope.map(EnvelopeMeta::as_feed_health_ref),
            now_ns,
            &mut self.inner,
            silence.inner_mut(),
        )
    }
}

#[cfg(test)]
pub(super) fn without_seeded_recorder_snapshots(
    packet: MarketDataPacket,
    market_data: &MarketDataEngine,
    sequences: &mut FeedSequences,
) -> Option<MarketDataPacket> {
    let (packet, drops) = live_feed_health::without_seeded_recorder_snapshots(
        packet,
        market_data,
        &mut sequences.inner,
    );
    for drop in &drops {
        sequences.errors.push(unexpected_snapshot_message(drop));
    }
    packet
}
