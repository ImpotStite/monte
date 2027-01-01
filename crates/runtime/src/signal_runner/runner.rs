//! Execution-free live signal evaluation engine driving a [`MarketDataEngine`],
//! [`VenueEventLoop`], feed-validity tracking, and per-output throttling,
//! deadband, and validity-transition emission.

use super::feed_health::{FeedHealth, resolve_subjects};
use super::sink::{SIGNAL_ENVELOPE_SCHEMA_VERSION, SignalEnvelope, SignalOutputValue, SignalSink};
use super::{SignalRunnerError, live_event_due, now_timestamp_ns};
use monte_config::{FeedSettings, SignalRunnerConfig};
use monte_core::{InstrumentId, SignalId, Timestamp};
use monte_engine::{
    ClockTick, EventLoopClockConfig, EventLoopHandler, FeedIndex, MarketDataEngine,
    MarketDataPacket, VenueEventLoop, max_book_depth_bps_from_settings,
};
use monte_market_data::live_consume::ParsedEnvelope;
use monte_market_data::live_publish::new_publisher_session_id;
use monte_signals::{SignalGraph, SignalNotification, SignalRegistry};
use std::collections::{BTreeMap, BTreeSet};

const REJECTED_EMIT_INITIAL_RETRY_NS: u64 = 50_000_000;
const REJECTED_EMIT_MAX_RETRY_NS: u64 = 1_000_000_000;

/// Execution-free live signal evaluation engine driving a [`MarketDataEngine`],
/// [`VenueEventLoop`], feed-validity tracking, and per-output throttling /
/// deadband / validity-transition emission.
pub struct SignalRunner {
    core: SignalRunnerCore,
    event_loop: VenueEventLoop,
    feed_health: FeedHealth,
    feed_instruments: Vec<InstrumentId>,
    expected_subjects: BTreeMap<InstrumentId, String>,
    feeds_seeded_logged: bool,
}

struct SignalRunnerCore {
    group: String,
    session_id: String,
    next_sequence: u64,
    market_data: MarketDataEngine,
    outputs: Vec<OutputBinding>,
    dirty_scratch: Vec<bool>,
}

struct OutputBinding {
    name: String,
    signal_id: SignalId,
    signal_index: usize,
    required_feeds: Vec<FeedIndex>,
    min_publish_interval_ns: Option<u64>,
    min_delta: Option<f64>,
    last_published: Option<PublishedOutput>,
    pending_publish_at_ns: Option<u64>,
    pending_event_ts_ns: Option<u64>,
    pending_valid: Option<bool>,
    pending_value: Option<SignalOutputValue>,
    retry_backoff_ns: u64,
}

#[derive(Clone, Debug, PartialEq)]
struct PublishedOutput {
    valid: bool,
    value: Option<SignalOutputValue>,
    clock_ns: u64,
}

impl SignalRunner {
    /// Assemble a [`SignalRunner`] from a validated [`SignalRunnerConfig`] and
    /// [`SignalRegistry`].
    pub fn new(
        config: &SignalRunnerConfig,
        registry: &SignalRegistry,
    ) -> Result<Self, SignalRunnerError> {
        Self::new_with_subjects(config, registry, &config.subjects)
    }

    pub(super) fn new_with_subjects(
        config: &SignalRunnerConfig,
        registry: &SignalRegistry,
        configured_subjects: &[String],
    ) -> Result<Self, SignalRunnerError> {
        let validation = registry.validation_registry();
        config.validate_with_registry(&validation)?;

        let signal_graph = SignalGraph::from_configs(&config.signals, registry)?;
        let subscribed = signal_graph.subscribed_instruments();
        let feed_instruments = if config.feeds.is_empty() {
            subscribed
        } else {
            let configured = config.configured_feed_instruments();
            let configured_set: BTreeSet<&InstrumentId> = configured.iter().collect();
            for instrument in &subscribed {
                if !configured_set.contains(instrument) {
                    return Err(SignalRunnerError::Usage(format!(
                        "feeds is missing instrument {instrument} subscribed by signals"
                    )));
                }
            }
            configured
        };

        let mut market_data = MarketDataEngine::new(signal_graph, feed_instruments.clone());
        market_data.set_feed_policy_overrides(monte_engine::feed_policy_overrides_from_settings(
            &config.feed_settings,
        ));
        market_data.set_max_book_depth_bps(resolve_book_depth_caps(
            &feed_instruments,
            config.max_book_depth_bps,
            &config.feed_settings,
        ));
        market_data
            .check_book_reach()
            .map_err(|error| SignalRunnerError::Usage(error.to_string()))?;
        market_data.record_stale_order_removals();

        let clock_config = EventLoopClockConfig::from_signal_configs(&config.signals)?;
        let event_loop = VenueEventLoop::live(clock_config);

        let mut outputs = Vec::with_capacity(config.outputs.len());
        for output in &config.outputs {
            let signal_index = market_data.signal_index(&output.signal_id).ok_or_else(|| {
                SignalRunnerError::Usage(format!(
                    "output {} references unknown signal {}",
                    output.name, output.signal_id
                ))
            })?;
            let required_feeds = market_data
                .signal_graph
                .required_instruments_for(&output.signal_id)
                .into_iter()
                .filter_map(|instrument| market_data.feeds.index_of(&instrument))
                .collect();
            outputs.push(OutputBinding {
                name: output.name.clone(),
                signal_id: output.signal_id.clone(),
                signal_index,
                required_feeds,
                min_publish_interval_ns: output
                    .min_publish_interval_ms
                    .map(|ms| ms.saturating_mul(1_000_000)),
                min_delta: output.min_delta,
                last_published: None,
                pending_publish_at_ns: None,
                pending_event_ts_ns: None,
                pending_valid: None,
                pending_value: None,
                retry_backoff_ns: 0,
            });
        }

        // `evaluate_outputs` looks up only the outputs' notifications.
        let mut filter = Some(
            market_data
                .signal_graph
                .notification_filter(outputs.iter().map(|output| &output.signal_id)),
        );
        market_data
            .signal_graph
            .swap_notification_filter(&mut filter);

        let expected_subjects = if feed_instruments.is_empty() {
            BTreeMap::new()
        } else {
            resolve_subjects(
                &feed_instruments,
                config.onchain_blocks,
                &config.feed_overrides,
                configured_subjects,
            )
            .map_err(SignalRunnerError::Usage)?
            .expected_by_instrument
        };

        let dirty_scratch = vec![false; outputs.len()];
        Ok(Self {
            core: SignalRunnerCore {
                group: config.group.clone(),
                session_id: new_publisher_session_id("signal-runner"),
                next_sequence: 1,
                market_data,
                outputs,
                dirty_scratch,
            },
            event_loop,
            feed_health: FeedHealth::from_config(config),
            feed_instruments,
            expected_subjects,
            feeds_seeded_logged: false,
        })
    }

    pub fn group(&self) -> &str {
        &self.core.group
    }

    pub fn session_id(&self) -> &str {
        &self.core.session_id
    }

    pub fn feed_instruments(&self) -> &[InstrumentId] {
        &self.feed_instruments
    }

    pub fn has_feed(&self, instrument: &InstrumentId) -> bool {
        self.core.market_data.feeds.contains_key(instrument)
    }

    pub fn expected_subjects(&self) -> &BTreeMap<InstrumentId, String> {
        &self.expected_subjects
    }

    /// Defense-in-depth subject filter: returns `false` if `instrument` is
    /// mapped to a concrete expected subject that differs from `subject`.
    pub fn accepts_subject(&self, instrument: &InstrumentId, subject: &str) -> bool {
        self.expected_subjects
            .get(instrument)
            .is_none_or(|expected| expected == subject)
    }

    pub fn market_data(&self) -> &MarketDataEngine {
        &self.core.market_data
    }

    pub fn market_data_mut(&mut self) -> &mut MarketDataEngine {
        &mut self.core.market_data
    }

    #[cfg(test)]
    pub(super) fn set_gap_hold_ns(&mut self, gap_hold_ns: u64) {
        self.feed_health.set_gap_hold_ns(gap_hold_ns);
    }

    /// Instruments whose feed is currently invalid (unseeded, stale, gapped, or crossed).
    pub fn invalid_feeds(&self) -> Vec<InstrumentId> {
        self.feed_instruments
            .iter()
            .filter(|instrument| !self.core.market_data.feed_is_valid(instrument))
            .cloned()
            .collect()
    }

    /// Earliest timestamp (ns) when feed health maintenance (gap-hold expiry,
    /// feed silence check, trailing throttled publish, or rejected-emit retry)
    /// next comes due.
    pub fn next_health_event_ns(&self) -> Option<Timestamp> {
        earliest_ns([
            self.feed_health.next_hold_expiry_ns(),
            self.feed_health.next_silence_check_ns(),
            self.core.next_trailing_publish_ns(),
        ])
    }

    /// Earliest timestamp (ns) when a scheduled `TimeClock` tick next comes due.
    pub fn next_clock_event_ns(&self) -> Option<Timestamp> {
        self.event_loop.next_live_clock_ns()
    }

    /// Earliest timestamp (ns) when a scheduled `TimeClock`, gap-hold release,
    /// feed-silence check, trailing throttled publish, or rejected-emit retry
    /// next comes due.
    pub fn next_timed_event_ns(&self) -> Option<Timestamp> {
        earliest_ns([self.next_health_event_ns(), self.next_clock_event_ns()])
    }

    /// Process one live NATS market-data envelope received at `received_ns`.
    /// Returns the number of signal envelopes emitted to `sink`.
    pub fn on_envelope(
        &mut self,
        envelope: ParsedEnvelope,
        received_ns: Timestamp,
        sink: &mut impl SignalSink,
    ) -> usize {
        // Fully encoded updates carry their own instrument. Do not let a
        // packet on one feed mutate a different feed or advance its health.
        if envelope.packet.as_ref().is_some_and(|packet| {
            packet
                .updates()
                .iter()
                .any(|u| u.instrument() != &envelope.meta.instrument)
        }) {
            return 0;
        }
        let now = self.core.market_data.set_live_now_ns(received_ns);
        if !self
            .core
            .market_data
            .feeds
            .contains_key(&envelope.meta.instrument)
        {
            return 0;
        }

        let observation =
            self.feed_health
                .observe_envelope(&mut self.core.market_data, &envelope, now);
        for line in &observation.logs {
            eprintln!("signal_runner {line}");
        }

        let Some(packet) = envelope.packet else {
            if observation.validity_changed {
                let event_ts_ns = envelope
                    .meta
                    .event_ts_ns
                    .or(envelope.meta.received_ts_ns)
                    .unwrap_or(now);
                return self.core.evaluate_outputs(
                    &[],
                    event_ts_ns,
                    now,
                    now_timestamp_ns().max(now),
                    sink,
                );
            }
            return 0;
        };

        let packet_ts = packet.timestamp();
        let event_ts_ns = envelope.meta.event_ts_ns.unwrap_or(packet_ts);
        let prepared = self.feed_health.prepare_packet(
            &mut self.core.market_data,
            packet,
            Some(&envelope.meta),
            now,
        );
        for line in &prepared.logs {
            eprintln!("signal_runner {line}");
        }

        let mut emitted = 0;
        if let Some(packet) = prepared.packet {
            let was_crossed = self.core.market_data.feed_is_crossed(packet.instrument());
            let packet_instrument = packet.instrument().clone();
            let mut handler = RunnerLoopHandler {
                core: &mut self.core,
                sink,
                event_ts_ns,
                received_ns: now,
                emitted: 0,
            };
            let _ = self
                .event_loop
                .process_live_packet(packet, now, &mut handler);
            emitted = handler.emitted;
            for removal in self.core.market_data.take_stale_order_removals() {
                eprintln!("signal_runner {}", removal.message());
            }
            let now_crossed = self.core.market_data.feed_is_crossed(&packet_instrument);
            if now_crossed && !was_crossed {
                eprintln!("signal_runner feed {packet_instrument} crossed");
            } else if !now_crossed && was_crossed {
                eprintln!("signal_runner feed {packet_instrument} uncrossed");
            }
        } else if observation.validity_changed || prepared.age_validity_changed {
            emitted = self.core.evaluate_outputs(
                &[],
                event_ts_ns,
                now,
                now_timestamp_ns().max(now),
                sink,
            );
        }

        if !self.feeds_seeded_logged
            && !self.feed_instruments.is_empty()
            && self
                .feed_instruments
                .iter()
                .all(|inst| self.core.market_data.feed_is_valid(inst))
        {
            self.feeds_seeded_logged = true;
            eprintln!("signal_runner all feeds valid");
        }
        emitted
    }

    /// Run timed health maintenance due by `now_ns`: expired gap-hold releases,
    /// feed-silence checks, and any due trailing throttled publishes.
    /// Both gap-hold releases and silence holds are applied before evaluating
    /// outputs once so simultaneously overdue holds never flap valid -> invalid.
    /// Returns the number of signal envelopes emitted to `sink`.
    pub fn on_health_maintenance(
        &mut self,
        now_ns: Timestamp,
        sink: &mut impl SignalSink,
    ) -> usize {
        let now = self.core.market_data.set_live_now_ns(now_ns);

        let released = self
            .feed_health
            .release_expired_holds(&mut self.core.market_data, now);
        for line in &released {
            eprintln!("signal_runner {line}");
        }

        let silent = self
            .feed_health
            .hold_silent_feeds(&mut self.core.market_data, now);
        for line in &silent {
            eprintln!("signal_runner {line}");
        }

        if !released.is_empty() || !silent.is_empty() || self.core.has_due_trailing_output(now) {
            self.core
                .evaluate_outputs(&[], now, now, now_timestamp_ns().max(now), sink)
        } else {
            0
        }
    }

    /// Run due `TimeClock` callbacks up to `now_ns`.
    /// Returns the number of signal envelopes emitted to `sink`.
    pub fn on_clock_event(&mut self, now_ns: Timestamp, sink: &mut impl SignalSink) -> usize {
        let now = self.core.market_data.set_live_now_ns(now_ns);
        if !live_event_due(self.event_loop.next_live_clock_ns(), now) {
            return 0;
        }
        let mut handler = RunnerLoopHandler {
            core: &mut self.core,
            sink,
            event_ts_ns: now,
            received_ns: now,
            emitted: 0,
        };
        let _ = self.event_loop.process_live_clock(now, &mut handler);
        handler.emitted
    }

    /// Run timed maintenance due by `now_ns`: expired gap-hold releases,
    /// feed-silence checks, trailing throttled publishes, and any due
    /// `TimeClock` callbacks.
    /// Returns the number of signal envelopes emitted to `sink`.
    pub fn on_timed_event(&mut self, now_ns: Timestamp, sink: &mut impl SignalSink) -> usize {
        let mut emitted = self.on_health_maintenance(now_ns, sink);
        emitted += self.on_clock_event(now_ns, sink);
        emitted
    }
}

struct RunnerLoopHandler<'a, S: SignalSink> {
    core: &'a mut SignalRunnerCore,
    sink: &'a mut S,
    event_ts_ns: Timestamp,
    received_ns: Timestamp,
    emitted: usize,
}

impl<S: SignalSink> EventLoopHandler for RunnerLoopHandler<'_, S> {
    type Error = std::convert::Infallible;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
        if !tick.has_time_clock() {
            return Ok(());
        }
        let mut notifications = self
            .core
            .market_data
            .on_time_clock(tick.timestamp_ns, &tick.time_clock_intervals_ns);
        notifications.extend(self.core.market_data.on_before_end_of_packet());
        self.emitted += self.core.evaluate_outputs(
            &notifications,
            tick.timestamp_ns,
            self.received_ns,
            now_timestamp_ns().max(self.received_ns),
            self.sink,
        );
        self.core.market_data.on_time_clock_cleanup();
        self.core.market_data.on_after_packet();
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
        let mut notifications = self.core.market_data.on_packet_signal_notifications(packet);
        notifications.extend(self.core.market_data.on_before_end_of_packet());
        self.emitted += self.core.evaluate_outputs(
            &notifications,
            self.event_ts_ns,
            self.received_ns,
            now_timestamp_ns().max(self.received_ns),
            self.sink,
        );
        self.core.market_data.on_after_packet();
        Ok(())
    }
}

impl SignalRunnerCore {
    fn next_trailing_publish_ns(&self) -> Option<u64> {
        self.outputs
            .iter()
            .filter_map(|output| output.pending_publish_at_ns)
            .min()
    }

    fn has_due_trailing_output(&self, now_ns: u64) -> bool {
        self.outputs.iter().any(|output| {
            output
                .pending_publish_at_ns
                .is_some_and(|due| due <= now_ns)
        })
    }

    fn evaluate_outputs(
        &mut self,
        notifications: &[SignalNotification],
        event_ts_ns: Timestamp,
        received_ts_ns: Timestamp,
        published_ts_ns: Timestamp,
        sink: &mut impl SignalSink,
    ) -> usize {
        self.dirty_scratch.fill(false);
        for notification in notifications {
            for (idx, output) in self.outputs.iter().enumerate() {
                if output.signal_id == notification.id {
                    self.dirty_scratch[idx] = true;
                }
            }
        }

        let mut emitted = 0;
        for (idx, output) in self.outputs.iter_mut().enumerate() {
            let Some(snapshot) = self
                .market_data
                .signal_snapshot_by_index(output.signal_index)
            else {
                output.pending_publish_at_ns = None;
                output.pending_event_ts_ns = None;
                output.pending_valid = None;
                output.pending_value = None;
                output.retry_backoff_ns = 0;
                continue;
            };
            let feeds_valid = output
                .required_feeds
                .iter()
                .all(|&feed_idx| self.market_data.feeds.is_valid_at(feed_idx));
            let converted_value = SignalOutputValue::from_signal_value(&snapshot.value);
            let effective_valid = snapshot.is_valid && feeds_valid && converted_value.is_some();
            let signal_dirty = self.dirty_scratch[idx];
            // Impulses reset during after_packet. Until another notification
            // arrives, retry the value captured before that reset.
            let pending = !signal_dirty && effective_valid && output.pending_value.is_some();
            let effective_value = if pending {
                output.pending_value.clone()
            } else {
                effective_valid.then_some(converted_value).flatten()
            };

            let (should_publish, throttled_due_ns) = match &output.last_published {
                None => (effective_valid, None),
                Some(prev) => {
                    if prev.valid != effective_valid {
                        // Validity flips ALWAYS emit immediately, bypassing
                        // min_publish_interval_ms and min_delta.
                        (true, None)
                    } else if !effective_valid {
                        (false, None)
                    } else {
                        let changed = signal_dirty || pending || prev.value != effective_value;
                        if !changed {
                            (false, None)
                        } else {
                            let passes_delta = match (
                                output.min_delta,
                                prev.value.as_ref().and_then(SignalOutputValue::as_f64),
                                effective_value.as_ref().and_then(SignalOutputValue::as_f64),
                            ) {
                                (Some(min_delta), Some(prev_num), Some(cur_num)) => {
                                    (cur_num - prev_num).abs() >= min_delta
                                }
                                _ => true,
                            };
                            if !passes_delta {
                                (false, None)
                            } else {
                                match output.min_publish_interval_ns {
                                    Some(min_interval_ns)
                                        if received_ts_ns.saturating_sub(prev.clock_ns)
                                            < min_interval_ns =>
                                    {
                                        (false, Some(prev.clock_ns.saturating_add(min_interval_ns)))
                                    }
                                    _ => (true, None),
                                }
                            }
                        }
                    }
                }
            };

            if !should_publish {
                if let Some(due_ns) = throttled_due_ns {
                    output.pending_publish_at_ns = Some(due_ns);
                    output.retry_backoff_ns = 0;
                    output.pending_valid = Some(effective_valid);
                    output.pending_value = effective_value;
                    if signal_dirty || output.pending_event_ts_ns.is_none() {
                        output.pending_event_ts_ns = Some(event_ts_ns);
                    }
                } else {
                    output.pending_publish_at_ns = None;
                    output.pending_event_ts_ns = None;
                    output.pending_valid = None;
                    output.pending_value = None;
                    output.retry_backoff_ns = 0;
                }
                continue;
            }

            if output.retry_backoff_ns > 0
                && output
                    .pending_publish_at_ns
                    .is_some_and(|due| received_ts_ns < due)
            {
                if signal_dirty || output.pending_valid != Some(effective_valid) {
                    output.pending_event_ts_ns = Some(event_ts_ns);
                }
                output.pending_valid = Some(effective_valid);
                output.pending_value = effective_value;
                continue;
            }

            let preserve_pending_event_ts = !signal_dirty
                && ((output.retry_backoff_ns > 0 && output.pending_valid == Some(effective_valid))
                    || (output
                        .pending_publish_at_ns
                        .is_some_and(|due| received_ts_ns >= due)
                        && output
                            .last_published
                            .as_ref()
                            .is_some_and(|prev| prev.valid == effective_valid)));
            let emitted_event_ts_ns = if preserve_pending_event_ts {
                output.pending_event_ts_ns.unwrap_or(event_ts_ns)
            } else {
                event_ts_ns
            };

            let envelope = SignalEnvelope {
                schema_version: SIGNAL_ENVELOPE_SCHEMA_VERSION,
                session_id: self.session_id.clone(),
                sequence: self.next_sequence,
                group: self.group.clone(),
                name: output.name.clone(),
                signal_id: output.signal_id.clone(),
                value: effective_value.clone(),
                valid: effective_valid,
                event_ts_ns: emitted_event_ts_ns,
                received_ts_ns,
                published_ts_ns,
            };
            if sink.emit(&envelope) {
                self.next_sequence = self.next_sequence.saturating_add(1);
                output.last_published = Some(PublishedOutput {
                    valid: effective_valid,
                    value: effective_value,
                    clock_ns: received_ts_ns,
                });
                output.pending_publish_at_ns = None;
                output.pending_event_ts_ns = None;
                output.pending_valid = None;
                output.pending_value = None;
                output.retry_backoff_ns = 0;
                emitted += 1;
            } else {
                let delay_ns = if output.retry_backoff_ns == 0 {
                    REJECTED_EMIT_INITIAL_RETRY_NS
                } else {
                    output
                        .retry_backoff_ns
                        .saturating_mul(2)
                        .min(REJECTED_EMIT_MAX_RETRY_NS)
                };
                output.retry_backoff_ns = delay_ns;
                output.pending_publish_at_ns = Some(received_ts_ns.saturating_add(delay_ns));
                output.pending_event_ts_ns = Some(emitted_event_ts_ns);
                output.pending_valid = Some(effective_valid);
                output.pending_value = effective_value;
            }
        }
        emitted
    }
}

fn resolve_book_depth_caps(
    instruments: &[InstrumentId],
    default_max_book_depth_bps: Option<f64>,
    feed_settings: &BTreeMap<InstrumentId, FeedSettings>,
) -> BTreeMap<InstrumentId, Option<f64>> {
    let mut caps = max_book_depth_bps_from_settings(feed_settings);
    if let Some(default_bps) = default_max_book_depth_bps {
        let default_limit = (default_bps > 0.0).then_some(default_bps);
        for instrument in instruments {
            caps.entry(instrument.clone()).or_insert(default_limit);
        }
    }
    caps
}

fn earliest_ns(times: impl IntoIterator<Item = Option<u64>>) -> Option<u64> {
    times.into_iter().flatten().min()
}
