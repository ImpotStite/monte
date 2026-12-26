//! Shared NATS market-data subject derivation and configured-subject validation
//! used by `monte_bot`, `monte_signal_runner`, and external in-process consumers.

use crate::live_consume::{
    DEFAULT_CHANNEL, live_channels, market_data_subject_for_instrument, subject_matches,
};
use monte_config::{OnchainBlocks, is_valid_channel_name, is_valid_concrete_subject};
use monte_core::InstrumentId;
use monte_engine::SourceExchange;
use std::collections::{BTreeMap, BTreeSet};

const CHANNEL_PROBE_A: &str = "monte_channel_probe_a";
const CHANNEL_PROBE_B: &str = "monte_channel_probe_b";

/// Per-instrument stream override for subject derivation and validation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FeedSubjectOverride {
    pub channel: Option<String>,
    pub subject: Option<String>,
}

/// Resolved NATS subscription patterns and concrete expected subject per feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSubjects {
    pub subscribe: Vec<String>,
    pub expected_by_instrument: BTreeMap<InstrumentId, String>,
}

/// Validation policy for explicit `configured_subjects`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubjectCheckPolicy {
    /// Reject patterns that match multiple arbitrary channels for a feed (for
    /// example trailing `*` or `>`), even when `live_channels(instrument)` only
    /// lists `default`.
    pub reject_channel_wildcards: bool,
    /// Accept explicit 4-token subjects naming a concrete non-default channel
    /// (such as `md.binance.*.bbo`).
    pub allow_explicit_nondefault_channels: bool,
    /// CLI/config field label prefixed onto validation errors.
    pub subject_arg_label: &'static str,
}

impl SubjectCheckPolicy {
    /// Policy for `monte_bot` (`--subject`): checks each feed against
    /// `live_channels(instrument)` so off-chain wildcards such as
    /// `md.binance.*.*` and `md.okx.>` remain accepted while multi-channel
    /// on-chain wildcards (`md.>`, `md.*.*.*`) and overlapping patterns fail.
    pub const fn bot() -> Self {
        Self {
            reject_channel_wildcards: false,
            allow_explicit_nondefault_channels: false,
            subject_arg_label: "--subject",
        }
    }

    /// Policy for `monte_signal_runner` (`subjects` / `--subject`): allows
    /// explicit non-default channels (e.g. `md.binance.*.bbo`) and rejects any
    /// multi-channel wildcard pattern that could subscribe a feed to more than
    /// one channel.
    pub const fn signal_runner() -> Self {
        Self {
            reject_channel_wildcards: true,
            allow_explicit_nondefault_channels: true,
            subject_arg_label: "subjects",
        }
    }
}

/// Default market-data subject for `instrument` under `onchain_blocks`.
pub fn default_subject_for_instrument(
    instrument: &InstrumentId,
    onchain_blocks: OnchainBlocks,
) -> String {
    // Only an on-chain venue's recorder publishes proposed blocks.
    let channel = if SourceExchange::from_instrument(instrument).is_onchain() {
        onchain_blocks.channel()
    } else {
        DEFAULT_CHANNEL
    };
    market_data_subject_for_instrument(instrument, channel)
}

/// Validate per-instrument stream overrides at the public resolution boundary:
/// reject setting both `channel` and `subject`, malformed channel names, and
/// non-concrete or wildcard override subjects.
fn validate_subject_overrides(
    overrides: &BTreeMap<InstrumentId, FeedSubjectOverride>,
) -> Result<(), String> {
    for (instrument, override_cfg) in overrides {
        if override_cfg.channel.is_some() && override_cfg.subject.is_some() {
            return Err(format!(
                "feed override for {instrument} cannot set both channel and subject"
            ));
        }
        if let Some(channel) = &override_cfg.channel
            && !is_valid_channel_name(channel)
        {
            return Err(format!(
                "feed override for {instrument} has invalid channel {channel:?}: \
                 must be non-empty lowercase ASCII [a-z0-9_] without leading or trailing '_'"
            ));
        }
        if let Some(subject) = &override_cfg.subject
            && !is_valid_concrete_subject(subject)
        {
            return Err(format!(
                "feed override for {instrument} has invalid concrete subject {subject:?}: \
                 must be a non-empty concrete NATS subject without whitespace, empty tokens, '*' or '>'"
            ));
        }
    }
    Ok(())
}

/// Derive NATS subscription subjects from `instruments`, `overrides`, and
/// `onchain_blocks`, or validate explicit `configured_subjects` so every feed
/// matches exactly one concrete live stream subject and one pattern.
pub fn resolve_subjects(
    instruments: &[InstrumentId],
    onchain_blocks: OnchainBlocks,
    overrides: &BTreeMap<InstrumentId, FeedSubjectOverride>,
    configured_subjects: &[String],
    policy: SubjectCheckPolicy,
    empty_error: &str,
) -> Result<ResolvedSubjects, String> {
    validate_subject_overrides(overrides)?;
    if !configured_subjects.is_empty() {
        let expected_by_instrument =
            check_configured_subjects(instruments, overrides, configured_subjects, policy)?;
        return Ok(ResolvedSubjects {
            subscribe: configured_subjects.to_vec(),
            expected_by_instrument,
        });
    }

    let mut subscribe = Vec::with_capacity(instruments.len());
    let mut expected_by_instrument = BTreeMap::new();
    for instrument in instruments {
        let subject = if let Some(override_cfg) = overrides.get(instrument) {
            if let Some(subject) = &override_cfg.subject {
                subject.clone()
            } else if let Some(channel) = &override_cfg.channel {
                market_data_subject_for_instrument(instrument, channel)
            } else {
                default_subject_for_instrument(instrument, onchain_blocks)
            }
        } else {
            default_subject_for_instrument(instrument, onchain_blocks)
        };
        expected_by_instrument.insert(instrument.clone(), subject.clone());
        subscribe.push(subject);
    }
    subscribe.sort();
    subscribe.dedup();
    if subscribe.is_empty() {
        return Err(empty_error.to_owned());
    }
    Ok(ResolvedSubjects {
        subscribe,
        expected_by_instrument,
    })
}

/// Require `configured_subjects` to give every feed in `instruments` exactly
/// one subscription on one live stream channel, returning each feed's concrete
/// expected subject.
///
/// A feed reading two channels would apply each update twice and see the two
/// channels' publisher sessions alternate, which re-seeds and holds it invalid;
/// a feed reading none never becomes valid. NATS delivers a message once per
/// subscription it matches, so two patterns matching one channel would also
/// apply every message twice.
pub fn check_configured_subjects(
    instruments: &[InstrumentId],
    overrides: &BTreeMap<InstrumentId, FeedSubjectOverride>,
    configured_subjects: &[String],
    policy: SubjectCheckPolicy,
) -> Result<BTreeMap<InstrumentId, String>, String> {
    validate_subject_overrides(overrides)?;
    for pattern in configured_subjects {
        if pattern.is_empty()
            || pattern
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_ascii_control())
            || pattern.split('.').any(str::is_empty)
        {
            return Err(format!(
                "{} contains invalid NATS subject {pattern:?}: must be non-empty without whitespace or empty tokens",
                policy.subject_arg_label
            ));
        }
    }
    let label = policy.subject_arg_label;
    let mut expected_by_instrument = BTreeMap::new();
    for instrument in instruments {
        let default_subject = market_data_subject_for_instrument(instrument, DEFAULT_CHANNEL);
        let md_prefix = default_subject
            .strip_suffix(&format!(".{DEFAULT_CHANNEL}"))
            .expect("default market data subject ends with .default");

        if policy.reject_channel_wildcards {
            let probe_a = format!("{md_prefix}.{CHANNEL_PROBE_A}");
            let probe_b = format!("{md_prefix}.{CHANNEL_PROBE_B}");
            if let Some(wildcard) = configured_subjects.iter().find(|pattern| {
                subject_matches(pattern, &probe_a) && subject_matches(pattern, &probe_b)
            }) {
                return Err(format!(
                    "{label} match feed {instrument} on more than one channel \
                     (wildcard pattern {wildcard}); a feed reads one, so name its channel"
                ));
            }

            if let Some(override_subject) = overrides
                .get(instrument)
                .and_then(|ov| ov.subject.as_deref())
                && let Some(wildcard) = configured_subjects.iter().find(|pattern| {
                    subject_matches(pattern, override_subject)
                        && matches!(pattern.rsplit('.').next(), Some("*" | ">"))
                })
            {
                return Err(format!(
                    "{label} match feed {instrument} on more than one channel \
                     (wildcard pattern {wildcard}); a feed reads one, so name its channel"
                ));
            }
        }

        let mut candidates = BTreeSet::new();
        for channel in live_channels(instrument) {
            candidates.insert(market_data_subject_for_instrument(instrument, channel));
        }
        if let Some(override_cfg) = overrides.get(instrument) {
            if let Some(channel) = &override_cfg.channel {
                candidates.insert(market_data_subject_for_instrument(instrument, channel));
            }
            if let Some(subject) = &override_cfg.subject {
                candidates.insert(subject.clone());
            }
        }
        if policy.allow_explicit_nondefault_channels {
            for pattern in configured_subjects {
                let mut parts = pattern.split('.');
                if let (Some(_), Some(_), Some(_), Some(channel_tok), None) = (
                    parts.next(),
                    parts.next(),
                    parts.next(),
                    parts.next(),
                    parts.next(),
                ) && !channel_tok.is_empty()
                    && channel_tok != "*"
                    && channel_tok != ">"
                {
                    candidates.insert(format!("{md_prefix}.{channel_tok}"));
                }
            }
        }

        let mut matched_subjects = Vec::new();
        let mut matched_patterns = Vec::new();
        for subject in &candidates {
            let before = matched_patterns.len();
            for pattern in configured_subjects {
                if subject_matches(pattern, subject) {
                    matched_patterns.push(pattern.as_str());
                }
            }
            if matched_patterns.len() > before {
                matched_subjects.push(subject.clone());
            }
        }

        let verb_match = if label == "--subject" {
            "matches"
        } else {
            "match"
        };
        let verb_subscribe = if label == "--subject" {
            "subscribes"
        } else {
            "subscribe"
        };

        match (matched_subjects.len(), matched_patterns.len()) {
            (1, 1) => {
                expected_by_instrument.insert(instrument.clone(), matched_subjects.pop().unwrap());
            }
            (0, _) => {
                return Err(format!(
                    "{label} {verb_match} no live stream subject of feed {instrument}"
                ));
            }
            (1, _) => {
                return Err(format!(
                    "{label} {verb_subscribe} feed {instrument} to {} more than once ({}); \
                     NATS delivers each message once per subscription, so drop the overlap",
                    matched_subjects[0],
                    matched_patterns.join(", ")
                ));
            }
            _ => {
                return Err(format!(
                    "{label} {verb_match} feed {instrument} on more than one channel ({}); \
                     a feed reads one, so name its channel",
                    matched_subjects.join(", ")
                ));
            }
        }
    }
    Ok(expected_by_instrument)
}
