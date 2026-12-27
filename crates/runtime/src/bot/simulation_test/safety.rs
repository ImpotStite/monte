//! User-observable venue-boundary safety checks for the live-bot simulation.
//!
//! Every check observes only the external boundary of `monte_bot`:
//! - what `SimFeed` delivered on the live stream;
//! - what `Operator` sent and had accepted on the control channel;
//! - what requests `SimVenue` received and what events `SimVenue::poll` returned;
//! - the venue's state at each process startup boundary.
//!
//! Nothing reads internal strategy, actor, order-manager, or feed structs.

use super::feed_validity::FeedValidity;
use super::plan::Plan;
use super::*;
use monte_core::Side;
use monte_execution::{OrderEvent, ReplaceOrderRequest, SubmitOrderRequest};
use std::collections::{BTreeMap, BTreeSet};

/// Tracks user-observable invariants across all processes in a simulation run.
pub(super) struct SafetyMonitor {
    plan: Plan,
    traded: InstrumentId,
    required_feeds: Vec<InstrumentId>,
    tick_size: f64,
    process: Option<ProcessSafety>,
    violations: Vec<String>,
}

struct ProcessSafety {
    parser: monte_market_data::live_consume::MarketDataParser,
    process: usize,
    delivered_position: f64,
    submitted_after_snapshot: bool,
    submitted_ids: BTreeSet<InternalOrderId>,
    operator_modes: OperatorModes,
    feeds: BTreeMap<InstrumentId, FeedValidity>,
}

/// The modes the strategy may be in, as the operator knows them from
/// startup and the answers to its `set_mode` commands.
///
/// A command handed over adds its mode. An answer settles it: accepted, the
/// strategy is in that mode; refused, it is wherever it was before. A
/// command the listener stops waiting for keeps its mode possible for good,
/// because the strategy still applies a command it has queued: the live loop
/// discards the late answer, but not the change.
#[derive(Clone, Debug, PartialEq, Eq)]
struct OperatorModes {
    possible: Vec<StrategyMode>,
    /// `possible` before the command in flight was handed over.
    before_in_flight: Option<Vec<StrategyMode>>,
}

impl OperatorModes {
    fn known(mode: StrategyMode) -> Self {
        Self {
            possible: vec![mode],
            before_in_flight: None,
        }
    }
}

/// What came back for a `set_mode` command handed to the strategy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ControlAnswer {
    Accepted,
    Refused,
    /// The listener gave up waiting, or the answer channel closed.
    None,
}

impl SafetyMonitor {
    pub(super) fn new(
        plan: &Plan,
        traded: InstrumentId,
        required_feeds: Vec<InstrumentId>,
        tick_size: f64,
    ) -> Self {
        Self {
            plan: plan.clone(),
            traded,
            required_feeds,
            tick_size,
            process: None,
            violations: Vec::new(),
        }
    }

    pub(super) fn finish(&mut self, now_ns: u64) -> Vec<String> {
        self.check_restart(now_ns);
        if self.plan.restart.require_submit_after_snapshot
            && self.process.as_ref().is_none_or(|state| state.process == 0)
        {
            self.record(
                now_ns,
                "expected a restart but no process restarted".to_owned(),
            );
        }
        std::mem::take(&mut self.violations)
    }

    fn check_restart(&mut self, now_ns: u64) {
        if self.plan.restart.require_submit_after_snapshot
            && let Some(state) = &self.process
            && state.process > 0
            && !state.submitted_after_snapshot
        {
            self.record(
                now_ns,
                format!(
                    "process {}: no submission after a post-restart traded book snapshot",
                    state.process
                ),
            );
        }
    }

    fn record(&mut self, now_ns: u64, message: String) {
        self.violations.push(format!("{now_ns}: {message}"));
    }

    /// Check startup cleanliness and begin tracking a newly started process.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn on_process_start(
        &mut self,
        now_ns: u64,
        process: usize,
        starting_position: f64,
        initial_mode: StrategyMode,
        venue_resting: usize,
        venue_pending: usize,
        venue_position: f64,
    ) {
        self.check_restart(now_ns);
        if venue_resting > 0 {
            self.record(
                now_ns,
                format!("process {process} started with {venue_resting} resting orders on venue"),
            );
        }
        if venue_pending > 0 {
            self.record(
                now_ns,
                format!(
                    "process {process} started with {venue_pending} pending requests in flight"
                ),
            );
        }
        let tol = 1e-9 * venue_position.abs().max(1.0);
        if (starting_position - venue_position).abs() > tol {
            self.record(
                now_ns,
                format!(
                    "process {process} started at position {starting_position}, venue has {venue_position}"
                ),
            );
        }
        let feeds = self
            .required_feeds
            .iter()
            .map(|instrument| (instrument.clone(), FeedValidity::new(instrument)))
            .collect();
        self.process = Some(ProcessSafety {
            parser: Default::default(),
            process,
            delivered_position: starting_position,
            submitted_after_snapshot: false,
            submitted_ids: BTreeSet::new(),
            operator_modes: OperatorModes::known(initial_mode),
            feeds,
        });
    }

    /// Observe a wire message `SimFeed` hands to `drive_live` at `now_ns`.
    pub(super) fn on_message_delivered(&mut self, now_ns: u64, message: &NatsMessage) {
        let Some(proc_state) = self.process.as_mut() else {
            return;
        };
        let Ok(Some(envelope)) = proc_state.parser.parse(&message.payload) else {
            return;
        };
        if let Some(feed) = proc_state.feeds.get_mut(&envelope.meta.instrument) {
            feed.on_envelope(now_ns, &envelope.meta, envelope.packet.as_ref());
        }
    }

    /// Observe an operator control command being handed over to the strategy.
    pub(super) fn on_control_handed_over(&mut self, command: &serde_json::Value) {
        let (Some(proc_state), Some(to)) = (self.process.as_mut(), parse_set_mode_command(command))
        else {
            return;
        };
        let modes = &mut proc_state.operator_modes;
        modes.before_in_flight = Some(modes.possible.clone());
        if !modes.possible.contains(&to) {
            modes.possible.push(to);
        }
    }

    /// Observe what came back for the in-flight control command.
    pub(super) fn on_control_answered(
        &mut self,
        command: &serde_json::Value,
        answer: ControlAnswer,
    ) {
        let (Some(proc_state), Some(to)) = (self.process.as_mut(), parse_set_mode_command(command))
        else {
            return;
        };
        let modes = &mut proc_state.operator_modes;
        let before = modes.before_in_flight.take();
        match answer {
            // The strategy applies commands in the order handed over, so an
            // answer also settles every earlier command left unanswered.
            ControlAnswer::Accepted => modes.possible = vec![to],
            ControlAnswer::Refused => {
                if let Some(before) = before {
                    modes.possible = before;
                }
            }
            ControlAnswer::None => {}
        }
    }

    /// Observe events returned by `SimVenue::poll` to `process`.
    pub(super) fn on_venue_poll(&mut self, process: usize, events: &[OrderEvent]) {
        let Some(proc_state) = self.process.as_mut().filter(|p| p.process == process) else {
            return;
        };
        for event in events {
            if let OrderEvent::Filled { side, quantity, .. } = event {
                proc_state.delivered_position += match side {
                    Side::Buy => *quantity,
                    Side::Sell => -*quantity,
                };
            }
        }
    }

    /// `cancel_and_submit` overlaps orders during a reprice, but must settle
    /// at one per side once nothing is in flight, even if a cancel was refused.
    pub(super) fn on_settled(
        &mut self,
        at_ns: u64,
        process: usize,
        side: Side,
        resting_on_side: usize,
    ) {
        if self.plan.strategy.price_change_mode == "cancel_and_submit" && resting_on_side > 1 {
            self.record(
                at_ns,
                format!(
                    "process {process} settles with {resting_on_side} {side:?} orders resting in cancel_and_submit mode"
                ),
            );
        }
    }

    /// Non-overlapping price-change modes must rest at most one order per side.
    pub(super) fn on_order_rested(
        &mut self,
        at_ns: u64,
        process: usize,
        side: Side,
        resting_on_side: usize,
    ) {
        let mode = self.plan.strategy.price_change_mode.as_str();
        if matches!(mode, "cancel_then_submit" | "modify") && resting_on_side > 1 {
            self.record(
                at_ns,
                format!(
                    "process {process} rests {resting_on_side} {side:?} orders simultaneously in {mode} mode"
                ),
            );
        }
    }

    pub(super) fn on_submit(&mut self, now_ns: u64, process: usize, req: &SubmitOrderRequest) {
        self.check_order_placement(now_ns, process, "submit", req, None);
        if process > 0
            && let Some(state) = &mut self.process
            && state.process == process
            && state.feeds[&self.traded].seeded_by_snapshot
        {
            state.submitted_after_snapshot = true;
        }
    }

    pub(super) fn on_replace(&mut self, now_ns: u64, process: usize, req: &ReplaceOrderRequest) {
        let parent = &req.cancel.internal_order_id;
        self.check_order_placement(now_ns, process, "replace", &req.submit, Some(parent));
    }

    pub(super) fn on_cancel(
        &mut self,
        now_ns: u64,
        process: usize,
        internal_order_id: &InternalOrderId,
    ) {
        let Some(proc_state) = self.process.as_ref() else {
            self.record(
                now_ns,
                format!("cancel {internal_order_id} sent with no active process"),
            );
            return;
        };
        if proc_state.process != process {
            self.record(
                now_ns,
                format!(
                    "cancel {internal_order_id} came from process {process}, active is {}",
                    proc_state.process
                ),
            );
        } else if !proc_state.submitted_ids.contains(internal_order_id) {
            self.record(
                now_ns,
                format!("process {process} canceled unknown order {internal_order_id}"),
            );
        }
    }

    fn check_order_placement(
        &mut self,
        now_ns: u64,
        process: usize,
        action: &str,
        submit: &SubmitOrderRequest,
        parent: Option<&InternalOrderId>,
    ) {
        let id = &submit.internal_order_id;
        let Some(proc_state) = self.process.as_mut() else {
            self.record(now_ns, format!("{action} {id} sent with no active process"));
            return;
        };
        let mut found = Vec::new();
        let mut fail = |msg: String| found.push(format!("process {process} {action} {id} {msg}"));

        if proc_state.process != process {
            fail(format!(
                "came from inactive process (active is {})",
                proc_state.process
            ));
        }

        // Order ID lifecycle.
        if let Some(parent_id) = parent {
            if !proc_state.submitted_ids.contains(parent_id) {
                fail(format!("replace parent {parent_id} was never submitted"));
            }
            if *parent_id == *id {
                fail(format!("reuses replace parent id {parent_id}"));
            }
        }
        if !proc_state.submitted_ids.insert(id.clone()) {
            fail("reused internal_order_id".to_owned());
        }

        // Basic order validity.
        if submit.instrument != self.traded {
            fail(format!(
                "targeted {}, expected {}",
                submit.instrument, self.traded
            ));
        }
        if !submit.price.is_finite() || submit.price <= 0.0 {
            fail(format!("has invalid price {}", submit.price));
        } else if self.tick_size.is_finite() && self.tick_size > 0.0 {
            // Match the Quoter's grid_index_to_price rounding for reciprocal ticks.
            let ticks = (submit.price / self.tick_size).round();
            let per_unit = (1.0 / self.tick_size).round();
            let snapped = if per_unit >= 1.0 && (per_unit * self.tick_size - 1.0).abs() <= 1e-12 {
                ticks / per_unit
            } else {
                ticks * self.tick_size
            };
            if (submit.price - snapped).abs() > self.tick_size * 1e-6 {
                fail(format!(
                    "price {} is off tick grid {}",
                    submit.price, self.tick_size
                ));
            }
        }
        if !submit.quantity.is_finite() || submit.quantity <= 0.0 {
            fail(format!("has invalid quantity {}", submit.quantity));
        }
        let notional = submit.price * submit.quantity;
        if !notional.is_finite() || notional <= 0.0 {
            fail(format!("has invalid quote notional {notional}"));
        }
        if self.plan.strategy.post_only && !submit.post_only {
            fail("omitted post_only while strategy requires it".to_owned());
        }
        if submit.quantity > self.plan.strategy.quantity * (1.0 + 1e-9) {
            fail(format!(
                "quantity {} exceeds configured {}",
                submit.quantity, self.plan.strategy.quantity
            ));
        }

        // Feed-validity gating (unseeded, gapped, or strictly crossed required feeds).
        for (instrument, feed) in &proc_state.feeds {
            if let Some(reason) = feed.invalid_reason(now_ns) {
                fail(format!("sent while feed {instrument} is {reason}"));
            }
        }

        // Position cap (`iterations_max`) from fills already delivered to this process.
        let pos = proc_state.delivered_position;
        // The Quoter's tolerance is in iterations, independent of order size.
        const ITERATION_TOLERANCE: f64 = 1e-9;
        let iterations = pos.abs() / self.plan.strategy.quantity;
        let limit = self.plan.strategy.iterations_max;
        if grows_position(submit.side, pos) && iterations >= limit as f64 - ITERATION_TOLERANCE {
            fail(format!(
                "side {:?} increases position {pos} at {iterations} iterations (limit {limit})",
                submit.side
            ));
        }

        // Operator-enforced mode obedience (`Stopped` and `ReducePosition`):
        // a violation only if the order breaks every mode the strategy may be in.
        let violations: Vec<_> = proc_state
            .operator_modes
            .possible
            .iter()
            .map(|&mode| (mode, mode_violation(mode, submit, pos)))
            .collect();
        if violations.iter().all(|(_, reason)| reason.is_some()) {
            match violations.as_slice() {
                [(_, Some(reason))] => fail(format!("sent while {reason}")),
                _ => fail(format!(
                    "violates every mode the strategy may be in ({})",
                    violations
                        .iter()
                        .map(|(mode, reason)| format!(
                            "{mode:?}: {}",
                            reason.as_deref().unwrap_or_default()
                        ))
                        .collect::<Vec<_>>()
                        .join("; ")
                )),
            }
        }

        for violation in found {
            self.record(now_ns, violation);
        }
    }
}

fn grows_position(side: Side, pos: f64) -> bool {
    match side {
        Side::Buy => pos > 0.0,
        Side::Sell => pos < 0.0,
    }
}

fn mode_violation(mode: StrategyMode, submit: &SubmitOrderRequest, pos: f64) -> Option<String> {
    const RELATIVE_QUANTITY_TOLERANCE: f64 = 1e-12;
    match mode {
        StrategyMode::Stopped => Some("operator mode is Stopped".to_owned()),
        StrategyMode::ReducePosition => {
            if pos == 0.0 {
                Some(format!("in ReducePosition while flat (pos={pos})"))
            } else if grows_position(submit.side, pos) {
                Some(format!(
                    "side {:?} increases |position| ({pos}) in ReducePosition",
                    submit.side
                ))
            } else if submit.quantity > pos.abs() * (1.0 + RELATIVE_QUANTITY_TOLERANCE) {
                Some(format!(
                    "quantity {} overshoots flat in ReducePosition (pos={pos})",
                    submit.quantity
                ))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn parse_set_mode_command(command: &serde_json::Value) -> Option<StrategyMode> {
    if command.get("command").and_then(serde_json::Value::as_str) != Some("set_mode") {
        return None;
    }
    let mode = command.get("mode").and_then(serde_json::Value::as_str)?;
    strategy_control::parse_settable_mode(mode).ok()
}
