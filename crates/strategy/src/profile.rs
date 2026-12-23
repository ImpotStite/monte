#[cfg(feature = "profiling")]
use monte_signals::TimedCounter;
#[cfg(feature = "profiling")]
use monte_signals::write_profile_counter_line;
#[cfg(feature = "profiling")]
pub(crate) use monte_signals::{profile_start, record_profile_counter};
#[cfg(feature = "profiling")]
use std::fmt::Write as _;

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StrategyEngineProfile {
    enabled: bool,
    pub collect_cycle: TimedCounter,
    pub collect_end_of_packet_cycle: TimedCounter,
    pub collect_time_clock_tail: TimedCounter,
    pub order_event_cycle: TimedCounter,
    pub signal_snapshots: TimedCounter,
    pub aggregate_books: TimedCounter,
    pub mark_to_fair_value: TimedCounter,
    pub sync_resting_orders: TimedCounter,
    pub actor_intents: TimedCounter,
    pub order_manager_apply_intents: TimedCounter,
    pub action_snapshot_capture: TimedCounter,
    /// Total construction time across both eager and deferred cycles.
    /// Eager calls include empty decisions. Deferred calls count nonempty
    /// batches and combine decisions from the packet and its tail.
    pub action_records: TimedCounter,
    /// Subset of action_records spent after venue dispatch.
    pub action_records_after_send: TimedCounter,
    pub fill_records: TimedCounter,
}

#[cfg(feature = "profiling")]
impl StrategyEngineProfile {
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    pub fn summary(&self) -> String {
        let mut output = String::new();
        writeln!(&mut output, "strategy_engine:").expect("write to string");
        write_profile_counter_line(&mut output, "collect_cycle", &self.collect_cycle);
        write_profile_counter_line(
            &mut output,
            "collect_end_of_packet_cycle",
            &self.collect_end_of_packet_cycle,
        );
        write_profile_counter_line(
            &mut output,
            "collect_time_clock_tail",
            &self.collect_time_clock_tail,
        );
        write_profile_counter_line(&mut output, "order_event_cycle", &self.order_event_cycle);
        write_profile_counter_line(&mut output, "signal_snapshots", &self.signal_snapshots);
        write_profile_counter_line(&mut output, "aggregate_books", &self.aggregate_books);
        write_profile_counter_line(&mut output, "mark_to_fair_value", &self.mark_to_fair_value);
        write_profile_counter_line(
            &mut output,
            "sync_resting_orders",
            &self.sync_resting_orders,
        );
        write_profile_counter_line(&mut output, "actor_intents", &self.actor_intents);
        write_profile_counter_line(
            &mut output,
            "order_manager_apply_intents",
            &self.order_manager_apply_intents,
        );
        write_profile_counter_line(
            &mut output,
            "action_snapshot_capture",
            &self.action_snapshot_capture,
        );
        write_profile_counter_line(&mut output, "action_records", &self.action_records);
        write_profile_counter_line(
            &mut output,
            "action_records_after_send",
            &self.action_records_after_send,
        );
        write_profile_counter_line(&mut output, "fill_records", &self.fill_records);
        output
    }
}
