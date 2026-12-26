//! Thin adapter over [`crate::live_feed_health`] formatting feed-validity
//! transitions and resolving subjects for `monte_signal_runner`.

use crate::live_feed_health::{
    DEFAULT_FEED_GAP_HOLD_NS, DEFAULT_STALE_FEED_AGE_NS, FeedAgeChange, FeedAgePolicy,
    FeedSubjectOverride, LiveFeedHealth, PreparePacketOutcome, ResolvedSubjects, SequenceEvent,
    SubjectCheckPolicy, session_clause,
};
use monte_config::{OnchainBlocks, SignalRunnerConfig, SignalRunnerFeedOverride};
use monte_core::InstrumentId;
use monte_engine::{MarketDataEngine, MarketDataPacket};
use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub(super) struct EnvelopeObservation {
    pub(super) validity_changed: bool,
    pub(super) logs: Vec<String>,
}

#[derive(Debug)]
pub(super) struct PreparedPacket {
    pub(super) packet: Option<MarketDataPacket>,
    pub(super) age_validity_changed: bool,
    pub(super) logs: Vec<String>,
}

#[derive(Debug)]
pub(super) struct FeedHealth {
    inner: LiveFeedHealth,
}

impl FeedHealth {
    pub(super) fn from_config(config: &SignalRunnerConfig) -> Self {
        let default_stale_age_ns = config
            .stale_feed_age_seconds
            .map(|seconds| (seconds * 1e9) as u64)
            .unwrap_or(DEFAULT_STALE_FEED_AGE_NS);
        let per_feed_stale_age_ns: BTreeMap<InstrumentId, u64> = config
            .feed_overrides
            .iter()
            .filter_map(|(instrument, override_cfg)| {
                override_cfg
                    .stale_age_seconds
                    .map(|seconds| (instrument.clone(), (seconds * 1e9) as u64))
            })
            .collect();
        let age_policy = FeedAgePolicy::new(default_stale_age_ns, per_feed_stale_age_ns);
        let silence_seconds = config.effective_max_feed_silence_seconds();
        Self {
            inner: LiveFeedHealth::new(age_policy, &silence_seconds, DEFAULT_FEED_GAP_HOLD_NS),
        }
    }

    #[cfg(test)]
    pub(super) fn set_gap_hold_ns(&mut self, gap_hold_ns: u64) {
        self.inner.set_gap_hold_ns(gap_hold_ns);
    }

    /// Account for one live envelope's sequence and silence heartbeat before
    /// its packet (if any) is applied.
    pub(super) fn observe_envelope(
        &mut self,
        market_data: &mut MarketDataEngine,
        envelope: &ParsedEnvelope,
        now_ns: u64,
    ) -> EnvelopeObservation {
        let mut observation = EnvelopeObservation::default();
        if let Some(event) = self.inner.observe_envelope(
            market_data,
            envelope.as_feed_health_ref(),
            envelope.packet.as_ref(),
            now_ns,
        ) {
            match event {
                SequenceEvent::SessionChanged {
                    instrument,
                    previous_session,
                    session,
                } => {
                    observation.logs.push(format!(
                        "feed {instrument} publisher session changed from {} to {} \
                         (recorder restart or resync)",
                        previous_session.as_deref().unwrap_or("none"),
                        session.as_deref().unwrap_or("none"),
                    ));
                }
                SequenceEvent::Gap {
                    instrument,
                    missing,
                    from_sequence,
                    sequence,
                    session,
                    hold_ns,
                    validity_changed,
                } => {
                    observation.validity_changed |= validity_changed;
                    let origin = match from_sequence {
                        Some(last) => format!("went from {last} to"),
                        None => "began a new session at".to_owned(),
                    };
                    observation.logs.push(format!(
                        "feed {instrument} lost {missing} message{}: publisher_sequence {origin} \
                         {sequence}{}; holding invalid for {:.1}s",
                        if missing == 1 { "" } else { "s" },
                        session_clause(session.as_deref()),
                        hold_ns as f64 / 1e9,
                    ));
                }
            }
        }
        observation
    }

    /// Apply feed-age staleness/recovery checks, reject strictly older
    /// out-of-order off-chain packets within the same publisher session, and
    /// drop redundant recorder snapshots for already-seeded feeds.
    pub(super) fn prepare_packet(
        &mut self,
        market_data: &mut MarketDataEngine,
        packet: MarketDataPacket,
        envelope: Option<&EnvelopeMeta>,
        now_ns: u64,
    ) -> PreparedPacket {
        let mut logs = Vec::new();
        match self.inner.prepare_packet(
            market_data,
            packet,
            envelope.map(EnvelopeMeta::as_feed_health_ref),
            now_ns,
        ) {
            PreparePacketOutcome::DroppedOutOfOrder(report) => {
                if let Some(drop) = report {
                    logs.push(format!(
                        "feed {} dropped out-of-order packet (ts {} < last {}; {} so far)",
                        drop.instrument, drop.packet_ts_ns, drop.last_packet_ts_ns, drop.count,
                    ));
                }
                PreparedPacket {
                    packet: None,
                    age_validity_changed: false,
                    logs,
                }
            }
            PreparePacketOutcome::Processed {
                packet,
                age_change,
                unexpected_snapshots,
            } => {
                let age_validity_changed = match age_change {
                    Some(FeedAgeChange::Stale {
                        instrument,
                        age_ns,
                        stale_limit_ns,
                    }) => {
                        logs.push(format!(
                            "feed {instrument} stale: data arrived {:.1}s old (limit {:.1}s)",
                            age_ns as f64 / 1e9,
                            stale_limit_ns as f64 / 1e9,
                        ));
                        true
                    }
                    Some(FeedAgeChange::Fresh {
                        instrument,
                        age_ns,
                        fresh_limit_ns,
                    }) => {
                        logs.push(format!(
                            "feed {instrument} fresh again: data arrived {:.1}s old (under {:.1}s)",
                            age_ns as f64 / 1e9,
                            fresh_limit_ns as f64 / 1e9,
                        ));
                        true
                    }
                    None => false,
                };
                for drop in unexpected_snapshots {
                    logs.push(format!(
                        "feed {} dropped unexpected venue book snapshot ({} so far)",
                        drop.instrument, drop.count,
                    ));
                }
                PreparedPacket {
                    packet,
                    age_validity_changed,
                    logs,
                }
            }
        }
    }

    pub(super) fn release_expired_holds(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<String> {
        self.inner
            .release_expired_holds(market_data, now_ns)
            .into_iter()
            .map(|released| {
                format!(
                    "feed {} valid again after {:.1}s hold for lost messages",
                    released.instrument,
                    released.hold_ns as f64 / 1e9,
                )
            })
            .collect()
    }

    pub(super) fn hold_silent_feeds(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: u64,
    ) -> Vec<String> {
        self.inner
            .hold_silent_feeds(market_data, now_ns)
            .into_iter()
            .map(|hold| {
                format!(
                    "feed {} stale: nothing arrived for {:.1}s (limit {:.1}s)",
                    hold.instrument,
                    hold.silence_ns as f64 / 1e9,
                    hold.limit_ns as f64 / 1e9,
                )
            })
            .collect()
    }

    pub(super) fn next_hold_expiry_ns(&self) -> Option<u64> {
        self.inner.next_hold_expiry_ns()
    }

    pub(super) fn next_silence_check_ns(&self) -> Option<u64> {
        self.inner.next_silence_check_ns()
    }
}

/// Derive NATS subscription subjects from `instruments`, `feed_overrides`, and
/// `onchain_blocks`, or validate explicit `configured_subjects` so every feed
/// matches exactly one concrete live stream subject and one pattern.
pub(super) fn resolve_subjects(
    instruments: &[InstrumentId],
    onchain_blocks: OnchainBlocks,
    feed_overrides: &BTreeMap<InstrumentId, SignalRunnerFeedOverride>,
    configured_subjects: &[String],
) -> Result<ResolvedSubjects, String> {
    let subject_overrides: BTreeMap<InstrumentId, FeedSubjectOverride> = feed_overrides
        .iter()
        .map(|(instrument, ov)| {
            (
                instrument.clone(),
                FeedSubjectOverride {
                    channel: ov.channel.clone(),
                    subject: ov.subject.clone(),
                },
            )
        })
        .collect();
    crate::live_feed_health::resolve_subjects(
        instruments,
        onchain_blocks,
        &subject_overrides,
        configured_subjects,
        SubjectCheckPolicy::signal_runner(),
        "signal runner requires at least one feed instrument or explicit NATS subject",
    )
}
