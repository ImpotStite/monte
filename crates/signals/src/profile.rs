#[cfg(feature = "profiling")]
use monte_core::SignalId;
#[cfg(feature = "profiling")]
use std::collections::BTreeMap;
#[cfg(feature = "profiling")]
use std::fmt::Write as _;
#[cfg(feature = "profiling")]
use std::time::{Duration, Instant};

#[cfg(feature = "profiling")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimedCounter {
    pub count: u64,
    pub total: Duration,
}

#[cfg(feature = "profiling")]
impl TimedCounter {
    pub fn record(&mut self, elapsed: Duration) {
        self.count += 1;
        self.total += elapsed;
    }

    pub fn average_ns(&self) -> Option<u128> {
        if self.count == 0 {
            None
        } else {
            Some(self.total.as_nanos() / u128::from(self.count))
        }
    }
}

/// Starts timing a profiled section when profiling is enabled.
#[cfg(feature = "profiling")]
pub fn profile_start(enabled: bool) -> Option<Instant> {
    enabled.then(Instant::now)
}

/// Records the time since `start` into `counter`, if timing was started.
#[cfg(feature = "profiling")]
pub fn record_profile_counter(counter: &mut TimedCounter, start: Option<Instant>) {
    if let Some(start) = start {
        counter.record(start.elapsed());
    }
}

/// Writes `  label: count=.. total=.. avg=..` for a profile report.
#[cfg(feature = "profiling")]
pub fn write_profile_counter_line(output: &mut String, label: &str, counter: &TimedCounter) {
    write_indented_profile_counter_line(output, 2, label, counter);
}

/// [`write_profile_counter_line`] indented by `indent` spaces.
#[cfg(feature = "profiling")]
pub fn write_indented_profile_counter_line(
    output: &mut String,
    indent: usize,
    label: &str,
    counter: &TimedCounter,
) {
    writeln!(
        output,
        "{:indent$}{label}: count={} total={} avg={}",
        "",
        counter.count,
        format_profile_duration(counter.total),
        counter
            .average_ns()
            .map(format_profile_ns)
            .unwrap_or_else(|| "n/a".to_owned())
    )
    .expect("write to string");
}

#[cfg(feature = "profiling")]
pub fn format_profile_duration(duration: Duration) -> String {
    format!("{:.3}ms", duration.as_secs_f64() * 1_000.0)
}

#[cfg(feature = "profiling")]
pub fn format_profile_ns(ns: u128) -> String {
    if ns >= 1_000_000 {
        format!("{:.3}ms", ns as f64 / 1_000_000.0)
    } else if ns >= 1_000 {
        format!("{:.3}us", ns as f64 / 1_000.0)
    } else {
        format!("{ns}ns")
    }
}

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SignalProfile {
    pub feed_callbacks: TimedCounter,
    pub signal_updates: TimedCounter,
    pub signal_valid_updates: TimedCounter,
    pub after_packet_callbacks: TimedCounter,
    pub after_packet_signal_changes: TimedCounter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SignalEventKind {
    Book,
    Trade,
    Scalar,
    MarketDataUpdate,
}

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SignalEventPhaseProfile {
    pub subscriber_clone: TimedCounter,
    pub subscriber_set_build: TimedCounter,
    pub order_clone: TimedCounter,
    pub subscriber_scan: TimedCounter,
    pub context_build: TimedCounter,
    pub feed_callback: TimedCounter,
    pub feed_context_refresh: TimedCounter,
    pub feed_record_update: TimedCounter,
    pub dependency_total: TimedCounter,
    pub dependency_order_clone: TimedCounter,
    pub dependency_clone: TimedCounter,
    pub dependency_dirty_check: TimedCounter,
    pub dependency_value_context_build: TimedCounter,
    pub dependency_value_callback: TimedCounter,
    pub dependency_value_context_refresh: TimedCounter,
    pub dependency_value_record_update: TimedCounter,
    pub dependency_valid_context_build: TimedCounter,
    pub dependency_valid_callback: TimedCounter,
    pub dependency_valid_context_refresh: TimedCounter,
    pub dependency_valid_record_update: TimedCounter,
}

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SignalGraphProfile {
    enabled: bool,
    pub book_updates: TimedCounter,
    pub trade_updates: TimedCounter,
    pub scalar_updates: TimedCounter,
    pub market_data_updates: TimedCounter,
    pub after_packets: TimedCounter,
    pub feed_callbacks: TimedCounter,
    pub signal_updates: TimedCounter,
    pub signal_valid_updates: TimedCounter,
    pub after_packet_callbacks: TimedCounter,
    pub after_packet_signal_changes: TimedCounter,
    pub context_refresh: TimedCounter,
    pub context_refresh_skipped: u64,
    pub book_event: SignalEventPhaseProfile,
    pub trade_event: SignalEventPhaseProfile,
    pub scalar_event: SignalEventPhaseProfile,
    pub market_data_event: SignalEventPhaseProfile,
    pub signals: BTreeMap<SignalId, SignalProfile>,
}

#[cfg(feature = "profiling")]
impl SignalGraphProfile {
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    pub(crate) fn record_book_update(&mut self, elapsed: Duration) {
        self.book_updates.record(elapsed);
    }

    pub(crate) fn record_trade_update(&mut self, elapsed: Duration) {
        self.trade_updates.record(elapsed);
    }

    pub(crate) fn record_scalar_update(&mut self, elapsed: Duration) {
        self.scalar_updates.record(elapsed);
    }

    pub(crate) fn record_market_data_update(&mut self, elapsed: Duration) {
        self.market_data_updates.record(elapsed);
    }

    pub(crate) fn record_after_packet(&mut self, elapsed: Duration) {
        self.after_packets.record(elapsed);
    }

    pub(crate) fn record_feed_callback(&mut self, id: &SignalId, elapsed: Duration) {
        self.feed_callbacks.record(elapsed);
        self.signal_profile(id).feed_callbacks.record(elapsed);
    }

    pub(crate) fn record_signal_update(&mut self, id: &SignalId, elapsed: Duration) {
        self.signal_updates.record(elapsed);
        self.signal_profile(id).signal_updates.record(elapsed);
    }

    pub(crate) fn record_signal_valid_update(&mut self, id: &SignalId, elapsed: Duration) {
        self.signal_valid_updates.record(elapsed);
        self.signal_profile(id).signal_valid_updates.record(elapsed);
    }

    pub(crate) fn record_after_packet_callback(&mut self, id: &SignalId, elapsed: Duration) {
        self.after_packet_callbacks.record(elapsed);
        self.signal_profile(id)
            .after_packet_callbacks
            .record(elapsed);
    }

    pub(crate) fn record_after_packet_signal_change(&mut self, id: &SignalId, elapsed: Duration) {
        self.after_packet_signal_changes.record(elapsed);
        self.signal_profile(id)
            .after_packet_signal_changes
            .record(elapsed);
    }

    pub(crate) fn event_profile_mut(
        &mut self,
        event_kind: SignalEventKind,
    ) -> &mut SignalEventPhaseProfile {
        match event_kind {
            SignalEventKind::Book => &mut self.book_event,
            SignalEventKind::Trade => &mut self.trade_event,
            SignalEventKind::Scalar => &mut self.scalar_event,
            SignalEventKind::MarketDataUpdate => &mut self.market_data_event,
        }
    }

    fn signal_profile(&mut self, id: &SignalId) -> &mut SignalProfile {
        self.signals.entry(id.clone()).or_default()
    }
}
