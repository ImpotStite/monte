use crate::{MarketDataPacket, StrategyEngine, StrategyEngineCycle, StrategyEngineOrderEventCycle};
use monte_core::{
    ActionLifecycleTimestamps, BookEvent, InstrumentId, InternalOrderId, MarketDataTrigger,
    ResponseLifecycleTimestamps, SignalId, Timestamp, wall_timestamp_ns,
};
use monte_engine::MarketDataEngine;
use monte_execution::{
    ExecutionError, ExecutionVenue, FundingPayment, OrderEvent, OrderManagerError, OrderRequest,
    TimedOrderEvent,
};
use monte_feed::{BookUpdate, TradeUpdate};
use monte_post_trade::{ActionRecord, ActionTriggerType, BboRecord, PostTradeSink};
use monte_signals::{SignalNotification, SignalSnapshot};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// One replay packet drives all cases and their end-of-packet actions.
/// Native archives identify the feed but have no publisher envelope.
pub struct ReplayTrigger {
    instrument: InstrumentId,
    identity: std::cell::OnceCell<Arc<MarketDataTrigger>>,
}

impl ReplayTrigger {
    pub fn from_packet(packet: &MarketDataPacket) -> Self {
        Self {
            instrument: packet.instrument().clone(),
            identity: packet
                .archived_trigger
                .clone()
                .map(Into::into)
                .unwrap_or_default(),
        }
    }

    fn attach(&self, records: &mut [ActionRecord]) {
        if records.is_empty() {
            return;
        }
        let trigger = self.identity.get_or_init(|| {
            let exchange = self
                .instrument
                .as_str()
                .split_once('.')
                .map_or("", |(exchange, _)| exchange);
            Arc::new(MarketDataTrigger {
                exchange: exchange.to_owned(),
                instrument: self.instrument.clone(),
                channel: None,
                publisher_session_id: None,
                publisher_sequence: None,
                source_sequence: None,
            })
        });
        for record in records {
            record.market_data_trigger = Some(trigger.clone());
        }
    }
}

fn attach_envelope(
    records: &mut [ActionRecord],
    trigger: impl FnOnce() -> Option<MarketDataTrigger>,
) {
    if !records.is_empty()
        && let Some(trigger) = trigger()
    {
        let trigger = Arc::new(trigger);
        for record in records {
            record.market_data_trigger = Some(trigger.clone());
        }
    }
}

struct Dispatch {
    timing: Option<ActionLifecycleTimestamps>,
    sent: Result<(), monte_execution::BatchSendError>,
}

pub struct StrategyRunner<V, S> {
    pub engine: StrategyEngine,
    snapshots: Vec<crate::engine::ActionSnapshot>,
    pub venue: V,
    pub post_trade_sink: S,
    wall_clock_lifecycle_timestamps: bool,
    current_action_lifecycle_timestamps: ActionLifecycleTimestamps,
    latest_market_data_source_ts_seen: Option<Timestamp>,
    latest_market_data_receive_ts_seen: Option<Timestamp>,
    /// Action records waiting for their venue timing, oldest first per order:
    /// a cancel can wait beside the submit of the same order, and the venue
    /// times an order's requests in the order it sends them.
    pending_action_records: BTreeMap<InternalOrderId, VecDeque<ActionRecord>>,
    /// Accept records waiting for the venue time the venue sends after the
    /// accept itself (`TimedOrderEvent::venue_ts_follows`).
    pending_venue_time_responses: BTreeMap<InternalOrderId, PendingResponse>,
}

/// A response record waiting for its venue time.
struct PendingResponse {
    event: OrderEvent,
    bbo: Option<BboRecord>,
    timing: ResponseLifecycleTimestamps,
    since: Instant,
}

/// How long a response record waits for its venue time before it is
/// written without one. The venue sends each within a fraction of a second;
/// this only keeps a record from being lost if it never does.
const VENUE_TIME_WAIT_LIMIT: Duration = Duration::from_secs(2);

/// How a cycle's requests go to the venue.
#[derive(Clone, Copy)]
enum Send {
    /// [`ExecutionVenue::send_batch`].
    Batch,
    /// [`ExecutionVenue::send_shutdown_cancels`]: a graceful shutdown's
    /// cancels, as one cancel-all per instrument where the venue has one.
    Shutdown,
}

#[derive(Debug)]
pub enum StrategyRunnerError<SinkError> {
    Strategy(OrderManagerError),
    Venue(ExecutionError),
    PostTrade(SinkError),
}

/// Successfully processed events and errors from a single venue poll.
/// A cycle records accounting, not proof that its requests were sent.
#[derive(Debug)]
#[must_use]
pub struct VenuePoll<SinkError> {
    pub cycles: Vec<StrategyEngineOrderEventCycle>,
    /// Funding counted by this poll.
    pub funding: Vec<FundingPayment>,
    pub errors: Vec<StrategyRunnerError<SinkError>>,
}

impl<E> VenuePoll<E> {
    fn new() -> Self {
        Self {
            cycles: Vec::new(),
            funding: Vec::new(),
            errors: Vec::new(),
        }
    }

    fn record(&mut self, result: Result<(), StrategyRunnerError<E>>) {
        if let Err(error) = result {
            self.errors.push(error);
        }
    }

    fn into_result(self) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<E>> {
        match self.errors.into_iter().next() {
            Some(error) => Err(error),
            None => Ok(self.cycles),
        }
    }
}

impl<SinkError> From<OrderManagerError> for StrategyRunnerError<SinkError> {
    fn from(error: OrderManagerError) -> Self {
        Self::Strategy(error)
    }
}

impl<SinkError> From<ExecutionError> for StrategyRunnerError<SinkError> {
    fn from(error: ExecutionError) -> Self {
        Self::Venue(error)
    }
}

impl<V, S> StrategyRunner<V, S>
where
    V: ExecutionVenue,
    S: PostTradeSink,
{
    pub fn new(engine: StrategyEngine, venue: V, post_trade_sink: S) -> Self {
        Self {
            engine,
            venue,
            post_trade_sink,
            wall_clock_lifecycle_timestamps: false,
            current_action_lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            latest_market_data_source_ts_seen: None,
            latest_market_data_receive_ts_seen: None,
            snapshots: Vec::new(),
            pending_action_records: BTreeMap::new(),
            pending_venue_time_responses: BTreeMap::new(),
        }
    }

    pub fn enable_wall_clock_lifecycle_timestamps(&mut self) {
        self.wall_clock_lifecycle_timestamps = true;
    }

    pub fn on_book_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: BookUpdate,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.run_cycle(|engine| engine.on_book_update(instrument, update))
    }

    pub fn on_trade_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: TradeUpdate,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.run_cycle(|engine| engine.on_trade_update(instrument, update))
    }

    pub fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.run_cycle(|engine| engine.on_market_data_packet(packet))
    }

    pub fn on_market_data_packet_with_action_lifecycle(
        &mut self,
        packet: MarketDataPacket,
        lifecycle_timestamps: ActionLifecycleTimestamps,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.on_market_data_packet_with_trigger(packet, lifecycle_timestamps, || None)
    }

    /// Materialize the envelope identity only when a packet produces actions.
    pub fn on_market_data_packet_with_trigger(
        &mut self,
        packet: MarketDataPacket,
        lifecycle_timestamps: ActionLifecycleTimestamps,
        trigger: impl FnOnce() -> Option<monte_post_trade::MarketDataTrigger>,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.latest_market_data_source_ts_seen = lifecycle_timestamps
            .source_event_ts
            .or(self.latest_market_data_source_ts_seen);
        self.latest_market_data_receive_ts_seen = lifecycle_timestamps
            .packet_receive_ts
            .or(self.latest_market_data_receive_ts_seen);
        let mut cycle = self.capture_actions(|engine| engine.on_market_data_packet(packet))?;
        let previous = self.current_action_lifecycle_timestamps;
        self.current_action_lifecycle_timestamps = lifecycle_timestamps;
        let result =
            self.dispatch_captured(&cycle.order_requests, &mut cycle.action_records, trigger);
        self.current_action_lifecycle_timestamps = previous;
        result?;
        Ok(cycle)
    }

    pub fn on_market_data_packet_with_start_time(
        &mut self,
        packet: MarketDataPacket,
        start_ns: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let trigger = ReplayTrigger::from_packet(&packet);
        let mut cycle = self
            .engine
            .on_market_data_packet_with_start_time(packet, start_ns)?;
        trigger.attach(&mut cycle.action_records);
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_shared_market_data_cycle<'a>(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: impl Into<crate::SharedFeeds<'a>>,
        trigger: &ReplayTrigger,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let mut cycle = self.engine.on_shared_market_data_cycle(
            timestamp,
            start_ns,
            signal_notifications,
            fair_values,
            books,
            shared_market_data,
        )?;
        trigger.attach(&mut cycle.action_records);
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_time_clock(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.run_cycle(|engine| engine.on_time_clock(timestamp, intervals_ns))
    }

    /// A cycle for a deadline that came due with nothing else to run one;
    /// see `StrategyEngine::on_deadline`.
    pub fn on_deadline(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.run_cycle(|engine| engine.on_deadline(timestamp, trigger_type))
    }

    pub fn on_shared_deadline_cycle(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_shared_deadline_cycle(
            timestamp,
            trigger_type,
            signal_notifications,
            fair_values,
            books,
            shared_market_data,
        )?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_manual_control(
        &mut self,
        timestamp: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.run_cycle(|engine| engine.on_manual_control(timestamp))
    }

    pub fn on_time_clock_with_start_time(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
        start_ns: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self
            .engine
            .on_time_clock_with_start_time(timestamp, intervals_ns, start_ns)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_shared_time_clock_cycle<'a>(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: impl Into<crate::SharedFeeds<'a>>,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_shared_time_clock_cycle(
            timestamp,
            start_ns,
            signal_notifications,
            fair_values,
            books,
            shared_market_data,
        )?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_shared_signal_tail(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        cycle: &mut StrategyEngineCycle,
        signal_notifications: &[SignalNotification],
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
        trigger: Option<&ReplayTrigger>,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let prior_order_request_count = cycle.order_requests.len();
        let prior_action_record_count = cycle.action_records.len();
        self.engine.on_shared_signal_tail(
            timestamp,
            start_ns,
            cycle,
            signal_notifications,
            trigger_type,
            fair_values,
            books,
            shared_market_data,
        )?;
        if let Some(trigger) = trigger {
            trigger.attach(&mut cycle.action_records[prior_action_record_count..]);
        }
        self.send_requests_and_write_action_records(
            &cycle.order_requests[prior_order_request_count..],
            &cycle.action_records[prior_action_record_count..],
        )?;
        Ok(())
    }

    pub fn request_shutdown_cancels(
        &mut self,
        timestamp: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.request_shutdown_cancels(timestamp)?;
        self.send_and_write_action_records(
            &cycle.order_requests,
            &cycle.action_records,
            Send::Shutdown,
        )?;
        Ok(cycle)
    }

    pub fn cancel_all_for_invalid_feed(
        &mut self,
        timestamp: Timestamp,
        trigger: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        self.cancel_all_for_invalid_feed_with_trigger(timestamp, trigger, || None)
    }

    pub fn cancel_all_for_invalid_feed_with_trigger(
        &mut self,
        timestamp: Timestamp,
        trigger: ActionTriggerType,
        envelope: impl FnOnce() -> Option<MarketDataTrigger>,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let mut cycle =
            self.capture_actions(|engine| engine.cancel_all_for_invalid_feed(timestamp, trigger))?;
        self.dispatch_captured(&cycle.order_requests, &mut cycle.action_records, envelope)?;
        Ok(cycle)
    }

    /// [`StrategyEngine::cancel_all_for_invalid_feed_with_context`], sent and
    /// recorded.
    pub fn cancel_all_for_invalid_feed_with_context(
        &mut self,
        timestamp: Timestamp,
        trigger: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.cancel_all_for_invalid_feed_with_context(
            timestamp,
            trigger,
            fair_values,
            books,
        )?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_order_event(
        &mut self,
        event: OrderEvent,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let mut cycle = self.capture_actions(|engine| engine.on_order_event(event))?;
        self.handle_order_event_cycle_outputs(&mut cycle)?;
        Ok(cycle)
    }

    pub fn on_order_event_with_context(
        &mut self,
        event: OrderEvent,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let mut cycle = self.capture_actions(|engine| {
            engine.on_order_event_with_context(event, fair_values, books)
        })?;
        self.handle_order_event_cycle_outputs(&mut cycle)?;
        Ok(cycle)
    }

    /// [`StrategyEngine::on_order_events`] for each group of `events` the
    /// strategy sees at once: all of them from a live venue, those with the
    /// same timestamp from one whose events are seen at their timestamp.
    pub fn on_order_events(
        &mut self,
        events: Vec<OrderEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        let timed_events = events.into_iter().map(TimedOrderEvent::untimed).collect();
        let mut poll = VenuePoll::new();
        self.apply_timed_order_events(timed_events, None, &mut poll);
        poll.into_result()
    }

    pub fn on_order_events_with_context(
        &mut self,
        events: Vec<OrderEvent>,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        let timed_events = events.into_iter().map(TimedOrderEvent::untimed).collect();
        let mut poll = VenuePoll::new();
        self.apply_timed_order_events(timed_events, Some((fair_values, books)), &mut poll);
        poll.into_result()
    }

    /// Every event of a group is applied before the Actors run once; the
    /// responses are then written in order, each with its own timing.
    fn apply_timed_order_events(
        &mut self,
        timed_events: Vec<TimedOrderEvent>,
        context: Option<(
            &BTreeMap<SignalId, SignalSnapshot>,
            &BTreeMap<InstrumentId, BookEvent>,
        )>,
        poll: &mut VenuePoll<S::Error>,
    ) {
        poll.cycles.reserve(timed_events.len());
        for group in self.seen_together(timed_events) {
            let (events, timings): (Vec<_>, Vec<_>) = group
                .into_iter()
                .map(|timed_event| {
                    (
                        timed_event.event,
                        (timed_event.timing, timed_event.venue_ts_follows),
                    )
                })
                .unzip();
            // Once a group fails, the remaining events still belong to us,
            // but the position may be incomplete. Only account for them.
            let group_cycles = match self.capture_actions(|engine| {
                engine.process_order_group(events, context, poll.errors.is_empty())
            }) {
                Ok(cycles) => cycles,
                Err(failure) => {
                    poll.errors.push(failure.error.into());
                    failure.cycles
                }
            };
            for (mut cycle, (timing, follows)) in group_cycles.into_iter().zip(timings) {
                // Failed events occupy their timing slot, not a returned cycle.
                if cycle.response_order_event.is_none() {
                    continue;
                }
                let timing = self.complete_response_timing(timing);
                if poll.errors.is_empty() {
                    poll.record(
                        self.handle_order_event_cycle_outputs_with_timing(
                            &mut cycle, timing, follows,
                        ),
                    );
                } else {
                    // A previous response write may have failed before the
                    // group's final cycle, which owns all its requests.
                    self.revert_captured(&mut cycle);
                    poll.record(
                        self.write_order_event_cycle_post_trade_records(&cycle, timing, follows),
                    );
                }
                poll.cycles.push(cycle);
            }
        }
    }

    /// `events` split into the groups the strategy sees at once: one, from a
    /// live venue, or runs of one timestamp from a venue whose events are
    /// seen at their timestamp.
    fn seen_together(&self, events: Vec<TimedOrderEvent>) -> Vec<Vec<TimedOrderEvent>> {
        if !self.venue.events_seen_at_their_timestamp() {
            return vec![events];
        }
        let mut groups: Vec<Vec<TimedOrderEvent>> = Vec::new();
        for event in events {
            match groups.last_mut() {
                Some(group) if group[0].event.timestamp() == event.event.timestamp() => {
                    group.push(event);
                }
                _ => groups.push(vec![event]),
            }
        }
        groups
    }

    pub fn poll_venue(
        &mut self,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        self.poll_venue_inner(None).into_result()
    }

    /// Like `poll_venue`, but also expose applied cycles when a poll fails.
    /// A preflight failure leaves the queue for shutdown. After draining,
    /// account for every remaining event without trading after an error.
    pub fn poll_venue_all(&mut self) -> VenuePoll<S::Error> {
        let mut poll = self.poll_venue_inner(None);
        // The Result API preserves the engine's grouped error. Here callers
        // can inspect each failure individually, in venue order.
        if !poll.errors.is_empty() {
            let errors = std::mem::take(&mut poll.errors);
            for error in errors {
                match error {
                    StrategyRunnerError::Strategy(OrderManagerError::MultipleOrderErrors(
                        group,
                    )) => {
                        poll.errors
                            .extend(group.into_iter().map(StrategyRunnerError::Strategy));
                    }
                    other => poll.errors.push(other),
                }
            }
        }
        poll
    }

    pub fn poll_venue_with_context(
        &mut self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        self.poll_venue_inner(Some((fair_values, books)))
            .into_result()
    }

    fn poll_venue_inner(
        &mut self,
        context: Option<(
            &BTreeMap<SignalId, SignalSnapshot>,
            &BTreeMap<InstrumentId, BookEvent>,
        )>,
    ) -> VenuePoll<S::Error> {
        let mut poll = VenuePoll::new();
        // Before the health check: a venue that has failed can still have
        // timed requests whose records are waiting.
        let ready = self
            .write_ready_deferred_action_records()
            .and_then(|()| self.write_venue_timed_responses())
            .and_then(|()| self.venue.check_health().map_err(Into::into));
        if let Err(error) = ready {
            poll.errors.push(error);
            return poll;
        }
        poll.funding = self.count_funding();
        let timed_events = self.venue.poll_with_timing();
        // With no events there is nothing to write records ahead of and nothing
        // sent, so the read above covers this poll.
        if !timed_events.is_empty() {
            // A timing that arrived since that read can be for one of these
            // events, and its action record goes before the event's response.
            poll.record(self.write_ready_deferred_action_records());
            let health = self.venue.check_health();
            let healthy = health.is_ok();
            poll.record(health.map_err(Into::into));
            self.apply_timed_order_events(timed_events, context, &mut poll);
            poll.record(self.write_ready_deferred_action_records());
            poll.record(self.write_venue_timed_responses());
            if !healthy {
                return poll;
            }
        }
        poll.record(self.venue.check_health().map_err(Into::into));
        poll
    }

    /// Count the funding the venue settled. It reaches PnL at the next mark.
    fn count_funding(&mut self) -> Vec<FundingPayment> {
        let payments = self.venue.poll_funding();
        for payment in &payments {
            self.engine.strategy.state.apply_funding(payment.quote);
        }
        payments
    }

    /// Account for all delivered events, even after a worker latches failure.
    /// Shutdown may send explicit cancels but must never run Actors on a fill.
    pub fn drain_for_shutdown(
        &mut self,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        self.count_funding();
        let events = self.venue.poll_with_timing();
        // A broken sink or a bad event must not suppress later fills.
        let mut result = self.write_ready_deferred_action_records();
        result = result.and(self.write_venue_timed_responses());
        let mut cycles = Vec::with_capacity(events.len());
        for event in events {
            let cycle = match self.engine.account_shutdown_event(event.event) {
                Ok(cycle) => cycle,
                Err(error) => {
                    result = result.and(Err(error.into()));
                    continue;
                }
            };
            let timing = self.complete_response_timing(event.timing);
            result = result.and(self.write_order_event_cycle_post_trade_records(
                &cycle,
                timing,
                event.venue_ts_follows,
            ));
            cycles.push(cycle);
        }
        result.map(|()| cycles)
    }

    pub(crate) fn run_cycle(
        &mut self,
        run: impl FnOnce(&mut StrategyEngine) -> Result<StrategyEngineCycle, OrderManagerError>,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let mut cycle = self.capture_actions(run)?;
        self.dispatch_captured(&cycle.order_requests, &mut cycle.action_records, || None)?;
        Ok(cycle)
    }

    fn capture_actions<T>(&mut self, run: impl FnOnce(&mut StrategyEngine) -> T) -> T {
        self.snapshots.clear();
        self.engine.action_snapshots = Some(std::mem::take(&mut self.snapshots));
        let result = run(&mut self.engine);
        // Restore eager engine semantics even on a rejected packet.
        self.snapshots = self.engine.action_snapshots.take().unwrap();
        result
    }

    // VenuePoll returns applied cycles even when writing a response failed.
    // Preserve their decision records before rolling back unsent orders.
    fn revert_captured(&mut self, cycle: &mut StrategyEngineOrderEventCycle) {
        if !cycle.order_requests.is_empty() && !self.snapshots.is_empty() {
            cycle.action_records = self.engine.build_captured_actions(
                &cycle.order_requests,
                &self.snapshots,
                #[cfg(feature = "profiling")]
                false,
            );
        }
        self.engine.revert_unsent_requests(&cycle.order_requests);
    }

    fn dispatch_captured(
        &mut self,
        requests: &[OrderRequest],
        records: &mut Vec<ActionRecord>,
        envelope: impl FnOnce() -> Option<MarketDataTrigger>,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let dispatch = self.dispatch(requests, Send::Batch);
        // In a group only the final event has orders. Earlier cycles still
        // poll for timings, leaving the group's snapshots for the final one.
        if !requests.is_empty() {
            *records = self.engine.build_captured_actions(
                requests,
                &self.snapshots,
                #[cfg(feature = "profiling")]
                true,
            );
            attach_envelope(records, envelope);
        }
        self.finish_dispatch(requests, records, dispatch)
    }

    fn handle_market_data_cycle_outputs(
        &mut self,
        cycle: &StrategyEngineCycle,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        self.send_requests_and_write_action_records(&cycle.order_requests, &cycle.action_records)?;
        Ok(())
    }

    fn handle_order_event_cycle_outputs(
        &mut self,
        cycle: &mut StrategyEngineOrderEventCycle,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let timing = self.complete_response_timing(ResponseLifecycleTimestamps::default());
        self.handle_order_event_cycle_outputs_with_timing(cycle, timing, false)
    }

    fn handle_order_event_cycle_outputs_with_timing(
        &mut self,
        cycle: &mut StrategyEngineOrderEventCycle,
        response_timing: ResponseLifecycleTimestamps,
        venue_ts_follows: bool,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let pre_send_result = self.write_order_event_cycle_post_trade_records(
            cycle,
            response_timing,
            venue_ts_follows,
        );
        if let Err(error) = pre_send_result {
            self.revert_captured(cycle);
            return Err(error);
        }
        self.dispatch_captured(&cycle.order_requests, &mut cycle.action_records, || None)?;
        Ok(())
    }

    fn write_order_event_cycle_post_trade_records(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        response_timing: ResponseLifecycleTimestamps,
        venue_ts_follows: bool,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        // An order's records stay in order: one waiting for its venue time
        // is written before any later response of the same order, with the
        // time if it has come and without it if not.
        if let Some(event) = cycle.response_order_event.as_ref()
            && self
                .pending_venue_time_responses
                .contains_key(event.internal_order_id())
        {
            self.write_venue_timed_responses()?;
            if let Some(pending) = self
                .pending_venue_time_responses
                .remove(event.internal_order_id())
            {
                self.write_pending_response(pending)?;
            }
        }
        let timed_fill_record = cycle.fill_record.as_ref().map(|record| {
            let mut record = record.clone();
            record.response_lifecycle_timestamps = response_timing;
            record
        });
        if let Some(fill_record) = &timed_fill_record {
            self.post_trade_sink
                .write_fill(fill_record.clone())
                .map_err(StrategyRunnerError::PostTrade)?;
        }
        if let Some(event) = cycle.response_order_event.as_ref()
            && venue_ts_follows
            && matches!(event, OrderEvent::Accepted { .. })
        {
            self.pending_venue_time_responses.insert(
                event.internal_order_id().clone(),
                PendingResponse {
                    event: event.clone(),
                    bbo: cycle.response_bbo,
                    timing: response_timing,
                    since: Instant::now(),
                },
            );
        } else if let Some(event) = cycle.response_order_event.as_ref() {
            self.post_trade_sink
                .write_order_response_with_timing(
                    event,
                    timed_fill_record.as_ref(),
                    self.engine.prod_strategy_id,
                    cycle.response_bbo,
                    response_timing,
                )
                .map_err(StrategyRunnerError::PostTrade)?;
        }
        Ok(())
    }

    fn send_requests_and_write_action_records(
        &mut self,
        requests: &[OrderRequest],
        records: &[ActionRecord],
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        self.send_and_write_action_records(requests, records, Send::Batch)
    }

    fn send_and_write_action_records(
        &mut self,
        requests: &[OrderRequest],
        records: &[ActionRecord],
        send: Send,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let dispatch = self.dispatch(requests, send);
        self.finish_dispatch(requests, records, dispatch)
    }

    fn dispatch(&mut self, requests: &[OrderRequest], send: Send) -> Dispatch {
        let mut timing = self.current_action_lifecycle_timestamps;
        let timed = !requests.is_empty()
            && (self.wall_clock_lifecycle_timestamps
                || timing != ActionLifecycleTimestamps::default());
        if timed {
            timing.decision_ts = Some(wall_timestamp_ns());
        }
        if timed && self.wall_clock_lifecycle_timestamps {
            timing.action_enqueue_ts = Some(wall_timestamp_ns());
        }
        let sent = match send {
            Send::Batch => self.venue.send_batch(requests),
            Send::Shutdown => self.venue.send_shutdown_cancels(requests),
        };
        Dispatch {
            timing: timed.then_some(timing),
            sent,
        }
    }

    // Only this runner polls the venue. Register records before polling, even
    // on partial failure, so the rollback below removes only unsent actions.
    fn finish_dispatch(
        &mut self,
        requests: &[OrderRequest],
        records: &[ActionRecord],
        Dispatch { timing, sent }: Dispatch,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let batch_records = records;
        let mut records = records.to_vec();
        if let Some(timing) = timing {
            for record in &mut records {
                record.lifecycle_timestamps = timing;
            }
        }
        let defer_action_records = self.venue.defers_action_records_until_timing();
        if defer_action_records {
            for record in records.drain(..) {
                if let Some(id) = record.internal_order_id.clone() {
                    self.pending_action_records
                        .entry(id)
                        .or_default()
                        .push_back(record);
                }
            }
        }
        if let Err(error) = sent {
            #[expect(
                clippy::mutable_key_type,
                reason = "Only the immutable ID’s text rendering is cached"
            )]
            let mut sent_counts: BTreeMap<&InternalOrderId, usize> = BTreeMap::new();
            for id in &error.sent_internal_order_ids {
                *sent_counts.entry(id).or_default() += 1;
            }
            let mut unsent_requests = Vec::new();
            for request in requests {
                let id = request.internal_order_id();
                let was_sent = consume_sent_id(&mut sent_counts, id);
                if !was_sent {
                    match request {
                        OrderRequest::Replace(replace)
                            if consume_sent_id(
                                &mut sent_counts,
                                &replace.cancel.internal_order_id,
                            ) =>
                        {
                            // A venue that split the replace sent the cancel
                            // leg before failing on the submit leg: keep the
                            // parent PendingCancel and revert only the child.
                            unsent_requests.push(OrderRequest::Submit(replace.submit.clone()));
                        }
                        _ => unsent_requests.push(request.clone()),
                    }
                    // Only this request's record: an earlier one for the
                    // same order may still wait for its timing.
                    if defer_action_records
                        && batch_records
                            .iter()
                            .any(|r| r.internal_order_id.as_ref() == Some(id))
                        && let Some(queue) = self.pending_action_records.get_mut(id)
                    {
                        queue.pop_back();
                        if queue.is_empty() {
                            self.pending_action_records.remove(id);
                        }
                    }
                }
            }
            self.engine.revert_unsent_requests(&unsent_requests);
            return Err(error.error.into());
        }
        if defer_action_records {
            self.write_ready_deferred_action_records()?;
        } else {
            self.write_action_records(&records)?;
        }
        Ok(())
    }

    fn write_ready_deferred_action_records(&mut self) -> Result<(), StrategyRunnerError<S::Error>> {
        let mut ready_records = Vec::new();
        for timed_action in self.venue.poll_action_lifecycle_timestamps() {
            let Some(queue) = self
                .pending_action_records
                .get_mut(&timed_action.internal_order_id)
            else {
                continue;
            };
            let mut record = queue.pop_front().expect("queues are never empty");
            if queue.is_empty() {
                self.pending_action_records
                    .remove(&timed_action.internal_order_id);
            }
            merge_action_lifecycle_timestamps(
                &mut record.lifecycle_timestamps,
                timed_action.timing,
            );
            ready_records.push(record);
        }
        self.write_action_records(&ready_records)
    }

    /// Write each waiting response record whose venue time has come, and any
    /// that has waited past [`VENUE_TIME_WAIT_LIMIT`], without one.
    fn write_venue_timed_responses(&mut self) -> Result<(), StrategyRunnerError<S::Error>> {
        for time in self.venue.poll_venue_times() {
            if let Some(mut pending) = self
                .pending_venue_time_responses
                .remove(&time.internal_order_id)
            {
                pending.timing.venue_ts = time.venue_ts;
                self.write_pending_response(pending)?;
            }
        }
        if self.pending_venue_time_responses.is_empty() {
            return Ok(());
        }
        let expired: Vec<InternalOrderId> = self
            .pending_venue_time_responses
            .iter()
            .filter(|(_, pending)| pending.since.elapsed() >= VENUE_TIME_WAIT_LIMIT)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(pending) = self.pending_venue_time_responses.remove(&id) {
                self.write_pending_response(pending)?;
            }
        }
        Ok(())
    }

    fn write_pending_response(
        &mut self,
        pending: PendingResponse,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        self.post_trade_sink
            .write_order_response_with_timing(
                &pending.event,
                None,
                self.engine.prod_strategy_id,
                pending.bbo,
                pending.timing,
            )
            .map_err(StrategyRunnerError::PostTrade)
    }

    fn complete_response_timing(
        &self,
        mut timing: ResponseLifecycleTimestamps,
    ) -> ResponseLifecycleTimestamps {
        if self.wall_clock_lifecycle_timestamps {
            timing.response_apply_ts = Some(wall_timestamp_ns());
        }
        timing.latest_market_data_source_ts_seen = self.latest_market_data_source_ts_seen;
        timing.latest_market_data_receive_ts_seen = self.latest_market_data_receive_ts_seen;
        timing
    }

    fn write_action_records(
        &mut self,
        records: &[ActionRecord],
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        for record in records {
            self.post_trade_sink
                .write_action(record.clone())
                .map_err(StrategyRunnerError::PostTrade)?;
        }
        Ok(())
    }
}

#[expect(
    clippy::mutable_key_type,
    reason = "Only the immutable ID’s text rendering is cached"
)]
fn consume_sent_id(
    sent_counts: &mut BTreeMap<&InternalOrderId, usize>,
    id: &InternalOrderId,
) -> bool {
    match sent_counts.get_mut(id) {
        Some(count) if *count > 0 => {
            *count -= 1;
            true
        }
        _ => false,
    }
}

fn merge_action_lifecycle_timestamps(
    target: &mut ActionLifecycleTimestamps,
    source: ActionLifecycleTimestamps,
) {
    if source.source_event_ts.is_some() {
        target.source_event_ts = source.source_event_ts;
    }
    if source.feed_receive_ts.is_some() {
        target.feed_receive_ts = source.feed_receive_ts;
    }
    if source.packet_publish_ts.is_some() {
        target.packet_publish_ts = source.packet_publish_ts;
    }
    if source.packet_receive_ts.is_some() {
        target.packet_receive_ts = source.packet_receive_ts;
    }
    if source.decision_ts.is_some() {
        target.decision_ts = source.decision_ts;
    }
    if source.action_enqueue_ts.is_some() {
        target.action_enqueue_ts = source.action_enqueue_ts;
    }
    if source.send_start_ts.is_some() {
        target.send_start_ts = source.send_start_ts;
    }
    if source.send_done_ts.is_some() {
        target.send_done_ts = source.send_done_ts;
    }
    if source.receipt_poll_start_ts.is_some() {
        target.receipt_poll_start_ts = source.receipt_poll_start_ts;
    }
}

#[cfg(test)]
#[path = "runner_batch_tests.rs"]
mod batch_tests;
