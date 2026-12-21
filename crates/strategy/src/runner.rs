use crate::{MarketDataPacket, StrategyEngine, StrategyEngineCycle, StrategyEngineOrderEventCycle};
use monte_core::{
    ActionLifecycleTimestamps, BookEvent, InstrumentId, InternalOrderId,
    ResponseLifecycleTimestamps, SignalId, Timestamp, wall_timestamp_ns,
};
use monte_engine::MarketDataEngine;
use monte_execution::{
    ExecutionError, ExecutionVenue, OrderEvent, OrderManagerError, OrderRequest, TimedOrderEvent,
};
use monte_feed::{BookUpdate, TradeUpdate};
use monte_post_trade::{ActionRecord, ActionTriggerType, BboRecord, PostTradeSink};
use monte_signals::{SignalNotification, SignalSnapshot};
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

pub struct StrategyRunner<V, S> {
    pub engine: StrategyEngine,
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
        let cycle = self.engine.on_book_update(instrument, update)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_trade_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: TradeUpdate,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_trade_update(instrument, update)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_market_data_packet(packet)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_market_data_packet_with_action_lifecycle(
        &mut self,
        packet: MarketDataPacket,
        lifecycle_timestamps: ActionLifecycleTimestamps,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let previous = self.current_action_lifecycle_timestamps;
        self.current_action_lifecycle_timestamps = lifecycle_timestamps;
        self.latest_market_data_source_ts_seen = lifecycle_timestamps
            .source_event_ts
            .or(self.latest_market_data_source_ts_seen);
        self.latest_market_data_receive_ts_seen = lifecycle_timestamps
            .packet_receive_ts
            .or(self.latest_market_data_receive_ts_seen);
        let result = self.on_market_data_packet(packet);
        self.current_action_lifecycle_timestamps = previous;
        result
    }

    pub fn on_market_data_packet_with_start_time(
        &mut self,
        packet: MarketDataPacket,
        start_ns: Timestamp,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self
            .engine
            .on_market_data_packet_with_start_time(packet, start_ns)?;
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
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_shared_market_data_cycle(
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

    pub fn on_time_clock(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_time_clock(timestamp, intervals_ns)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    /// A cycle for a deadline that came due with nothing else to run one;
    /// see `StrategyEngine::on_deadline`.
    pub fn on_deadline(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_deadline(timestamp, trigger_type)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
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
        let cycle = self.engine.on_manual_control(timestamp)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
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
        let cycle = self
            .engine
            .cancel_all_for_invalid_feed(timestamp, trigger)?;
        self.handle_market_data_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_order_event(
        &mut self,
        event: OrderEvent,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let cycle = self.engine.on_order_event(event)?;
        self.handle_order_event_cycle_outputs(&cycle)?;
        Ok(cycle)
    }

    pub fn on_order_event_with_context(
        &mut self,
        event: OrderEvent,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineOrderEventCycle, StrategyRunnerError<S::Error>> {
        let cycle = self
            .engine
            .on_order_event_with_context(event, fair_values, books)?;
        self.handle_order_event_cycle_outputs(&cycle)?;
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
        self.on_timed_order_events(timed_events, None)
    }

    pub fn on_order_events_with_context(
        &mut self,
        events: Vec<OrderEvent>,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        let timed_events = events.into_iter().map(TimedOrderEvent::untimed).collect();
        self.on_timed_order_events(timed_events, Some((fair_values, books)))
    }

    /// Every event of a group is applied before the Actors run once; the
    /// responses are then written in order, each with its own timing.
    fn on_timed_order_events(
        &mut self,
        timed_events: Vec<TimedOrderEvent>,
        context: Option<(
            &BTreeMap<SignalId, SignalSnapshot>,
            &BTreeMap<InstrumentId, BookEvent>,
        )>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        let mut cycles = Vec::with_capacity(timed_events.len());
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
            let group_cycles = match self.engine.process_order_group(events, context) {
                Ok(cycles) => cycles,
                Err(failure) => {
                    // Preserve the other fills in a drained poll without sending orders.
                    for (cycle, (timing, follows)) in failure.cycles.iter().zip(timings) {
                        self.write_order_event_cycle_post_trade_records(
                            cycle,
                            self.complete_response_timing(timing),
                            follows,
                        )?;
                    }
                    return Err(failure.error.into());
                }
            };
            for (index, (cycle, (timing, venue_ts_follows))) in
                group_cycles.iter().zip(timings).enumerate()
            {
                let timing = self.complete_response_timing(timing);
                if let Err(error) = self.handle_order_event_cycle_outputs_with_timing(
                    cycle,
                    timing,
                    venue_ts_follows,
                ) {
                    for remaining in group_cycles[index + 1..].iter().rev() {
                        self.engine.revert_unsent_requests(&remaining.order_requests);
                    }
                    return Err(error);
                }
            }
            cycles.extend(group_cycles);
        }
        Ok(cycles)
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
        self.poll_venue_inner(None)
    }

    pub fn poll_venue_with_context(
        &mut self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        self.poll_venue_inner(Some((fair_values, books)))
    }

    fn poll_venue_inner(
        &mut self,
        context: Option<(
            &BTreeMap<SignalId, SignalSnapshot>,
            &BTreeMap<InstrumentId, BookEvent>,
        )>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
        // Before the health check: a venue that has failed can still have
        // timed requests whose records are waiting.
        self.write_ready_deferred_action_records()?;
        self.write_venue_timed_responses()?;
        self.venue.check_health()?;
        let mut cycles = Vec::new();
        let timed_events = self.venue.poll_with_timing();
        // With no events there is nothing to write records ahead of and nothing
        // sent, so the read above covers this poll.
        if !timed_events.is_empty() {
            // A timing that arrived since that read can be for one of these
            // events, and its action record goes before the event's response.
            self.write_ready_deferred_action_records()?;
            cycles = self.on_timed_order_events(timed_events, context)?;
            self.write_ready_deferred_action_records()?;
            self.write_venue_timed_responses()?;
        }
        self.venue.check_health()?;
        Ok(cycles)
    }

    /// Account for all delivered events, even after a worker latches failure.
    /// Shutdown may send explicit cancels but must never run Actors on a fill.
    pub fn drain_for_shutdown(
        &mut self,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>> {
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

    fn handle_market_data_cycle_outputs(
        &mut self,
        cycle: &StrategyEngineCycle,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        self.send_requests_and_write_action_records(&cycle.order_requests, &cycle.action_records)?;
        Ok(())
    }

    fn handle_order_event_cycle_outputs(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let timing = self.complete_response_timing(ResponseLifecycleTimestamps::default());
        self.handle_order_event_cycle_outputs_with_timing(cycle, timing, false)
    }

    fn handle_order_event_cycle_outputs_with_timing(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        response_timing: ResponseLifecycleTimestamps,
        venue_ts_follows: bool,
    ) -> Result<(), StrategyRunnerError<S::Error>> {
        let pre_send_result = self.write_order_event_cycle_post_trade_records(
            cycle,
            response_timing,
            venue_ts_follows,
        );
        if let Err(error) = pre_send_result {
            self.engine.revert_unsent_requests(&cycle.order_requests);
            return Err(error);
        }
        self.send_requests_and_write_action_records(&cycle.order_requests, &cycle.action_records)?;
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
        let mut records = records.to_vec();
        if self.wall_clock_lifecycle_timestamps
            || self.current_action_lifecycle_timestamps != ActionLifecycleTimestamps::default()
        {
            let decision_ts = wall_timestamp_ns();
            for record in &mut records {
                record.lifecycle_timestamps = self.current_action_lifecycle_timestamps;
                record.lifecycle_timestamps.decision_ts = Some(decision_ts);
            }
        }
        let defer_action_records = self.venue.defers_action_records_until_timing();
        for request in requests {
            if let Some(record) = records.iter_mut().find(|record| {
                record.internal_order_id.as_ref() == Some(request.internal_order_id())
            }) {
                if self.wall_clock_lifecycle_timestamps {
                    record.lifecycle_timestamps.action_enqueue_ts = Some(wall_timestamp_ns());
                }
                if defer_action_records {
                    if let Some(internal_order_id) = record.internal_order_id.clone() {
                        self.pending_action_records
                            .entry(internal_order_id)
                            .or_default()
                            .push_back(record.clone());
                    }
                }
            }
        }
        let sent = match send {
            Send::Batch => self.venue.send_batch(requests),
            Send::Shutdown => self.venue.send_shutdown_cancels(requests),
        };
        if let Err(error) = sent {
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
                    if let Some(queue) = self.pending_action_records.get_mut(id) {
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
