use super::feed_silence::ReplayFeedSilence;
use super::lookahead::LookaheadReplayHandler;
use super::output::SimulationPostTradeSink;
#[cfg(feature = "profiling")]
use super::profile::{SimulationHandlerProfile, profile_start, record_profile_counter};
use super::records::{SimulationStateRecord, record_latest_metrics_and_state};
use super::settlement::{Schedule, next_deadline, settle, trigger};
use crate::markouts::FillMarkouts;
use anyhow::{Result, anyhow};
use monte_core::{BookEvent, InstrumentId, SignalId, Timestamp};
use monte_engine::{ClockTick, EventLoopHandler, MarketDataEngine, MarketDataPacket};
use monte_execution::{ExecutionVenue, OrderEvent, OrderRequest};
use monte_post_trade::ActionTriggerType;
use monte_signals::{SignalNotification, SignalSnapshot};
use monte_simulator::{MultiInstrumentOrderBookExchangeSimulator, SimulatorTimeline};
use monte_strategy::{
    ReplayTrigger, SharedFeeds, StrategyEngineCycle, StrategyEngineOrderEventCycle,
    StrategyMetrics, StrategyRunner, TradedBookPrices, ValuationBatch,
};
use std::collections::{BTreeMap, BTreeSet};

type SimulationRunner =
    StrategyRunner<MultiInstrumentOrderBookExchangeSimulator, SimulationPostTradeSink>;

fn update_last_marks(
    last: &mut Option<BTreeMap<InstrumentId, f64>>,
    valuations: &BTreeMap<InstrumentId, f64>,
) {
    if let Some(previous) = last
        && previous.len() == 1
        && valuations.len() == 1
        && let Some(mut entry) = previous.first_entry()
        && let Some((instrument, value)) = valuations.first_key_value()
        && entry.key() == instrument
    {
        *entry.get_mut() = *value;
        return;
    }
    match last {
        Some(last) if last.keys().eq(valuations.keys()) => {
            for (last, value) in last.values_mut().zip(valuations.values()) {
                *last = *value;
            }
        }
        last => *last = Some(valuations.clone()),
    }
}

pub(crate) struct SimulationReplayHandler {
    pub(crate) runner: SimulationRunner,
    pub(crate) settlements: Schedule,
    pub(crate) markouts: Option<FillMarkouts>,
    pub(crate) start_ns: Timestamp,
    pub(crate) submitted_orders: usize,
    pub(crate) cancel_requests: usize,
    pub(crate) cancelled_orders: usize,
    pub(crate) filled_orders: usize,
    pub(crate) packets_in_window: usize,
    pub(crate) last_metrics: Option<StrategyMetrics>,
    pub(crate) max_drawdown: Option<f64>,
    pub(crate) last_pnl_marks: Option<BTreeMap<InstrumentId, f64>>,
    pub(crate) state_records: Vec<SimulationStateRecord>,
    pub(crate) feed_silence: ReplayFeedSilence,
    last_wakeup_ns: Timestamp,
    #[cfg(feature = "profiling")]
    pub(crate) profile: SimulationHandlerProfile,
}

impl SimulationReplayHandler {
    pub(crate) fn new(
        mut runner: SimulationRunner,
        start_ns: Timestamp,
        profile_enabled: bool,
        markouts: Option<FillMarkouts>,
    ) -> Self {
        #[cfg(not(feature = "profiling"))]
        let _ = profile_enabled;
        #[cfg(feature = "profiling")]
        let mut profile = SimulationHandlerProfile::default();
        #[cfg(feature = "profiling")]
        profile.set_enabled(profile_enabled);
        crate::configure_signal_graph(&mut runner.engine);
        Self {
            runner,
            settlements: Schedule::new(),
            markouts,
            start_ns,
            submitted_orders: 0,
            cancel_requests: 0,
            cancelled_orders: 0,
            filled_orders: 0,
            packets_in_window: 0,
            last_metrics: None,
            max_drawdown: None,
            last_pnl_marks: None,
            state_records: Vec::new(),
            feed_silence: ReplayFeedSilence::new(BTreeMap::new(), BTreeSet::new(), start_ns),
            last_wakeup_ns: 0,
            #[cfg(feature = "profiling")]
            profile,
        }
    }

    fn mark_markouts_before(&mut self, timestamp: Timestamp) {
        if let Some(markouts) = &mut self.markouts {
            markouts.mark_before(timestamp, &self.runner.engine.market_data);
        }
    }

    fn mark_markouts_overdue(&mut self, timestamp: Timestamp) {
        if let Some(markouts) = &mut self.markouts {
            markouts.mark_overdue_after_update(timestamp, &self.runner.engine.market_data);
        }
    }

    pub(crate) fn finish_markouts(&mut self, end_ns: Timestamp) {
        if let Some(markouts) = &mut self.markouts {
            markouts.finish_at(end_ns, &self.runner.engine.market_data);
        }
    }

    fn record_strategy_cycle(&mut self, timestamp: Timestamp, cycle: &StrategyEngineCycle) {
        #[cfg(feature = "profiling")]
        let record_start = profile_start(self.profile.enabled());
        record_latest_metrics_and_state(
            timestamp,
            cycle.metrics,
            &self.runner.engine.strategy,
            &mut self.last_metrics,
            &mut self.max_drawdown,
            &mut self.state_records,
        );
        self.record_latest_pnl_mark_signals(cycle.pnl_mark_values.as_ref());
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.record_strategy_cycle, record_start);
    }

    pub(crate) fn poll_venue_and_record(
        &mut self,
        context: &str,
        fallback_timestamp: Timestamp,
    ) -> Result<()> {
        #[cfg(feature = "profiling")]
        let poll_start = profile_start(self.profile.enabled());
        let cycles = self
            .runner
            .poll_venue()
            .map_err(|error| anyhow!("failed to poll simulator {context}: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_poll, poll_start);
        if cycles.is_empty() {
            return Ok(());
        }
        // Recording an order event reads a book only to resolve the order's
        // own BBO, so the reference feeds' books need not be built.
        #[cfg(feature = "profiling")]
        let books_start = profile_start(self.profile.enabled());
        let books = self.runner.engine.actor_books();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.order_event_books, books_start);
        for cycle in cycles {
            self.record_order_event_cycle(&cycle, fallback_timestamp, &books)?;
        }
        Ok(())
    }

    fn record_order_event_cycle(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        fallback_timestamp: Timestamp,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<()> {
        #[cfg(feature = "profiling")]
        let record_start = profile_start(self.profile.enabled());
        #[cfg(feature = "profiling")]
        {
            self.profile.order_event_cycles += 1;
        }
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
        count_order_event(
            cycle.applied_order_event.as_ref(),
            &mut self.cancelled_orders,
            &mut self.filled_orders,
        );
        self.runner.post_trade_sink.write_response_for_event(
            cycle.response_order_event.as_ref(),
            cycle.fill_record.as_ref(),
            self.runner.engine.prod_strategy_id,
            books,
        )?;
        let event_timestamp = cycle
            .response_order_event
            .as_ref()
            .or(cycle.applied_order_event.as_ref())
            .map(OrderEvent::timestamp)
            .unwrap_or(fallback_timestamp);
        if let Some(markouts) = &mut self.markouts
            && let Some(OrderEvent::Filled { timestamp, .. }) = &cycle.applied_order_event
        {
            markouts.mark_before(*timestamp, &self.runner.engine.market_data);
            markouts.record_cycle_with_marks(
                cycle,
                &self.runner.engine,
                &self.runner.engine.market_data,
                *timestamp,
            );
        }
        record_latest_metrics_and_state(
            event_timestamp,
            cycle.metrics,
            &self.runner.engine.strategy,
            &mut self.last_metrics,
            &mut self.max_drawdown,
            &mut self.state_records,
        );
        self.record_latest_pnl_marks_from_engine();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.record_order_event_cycle, record_start);
        Ok(())
    }

    /// The next settlement, strategy deadline, simulated order event or feed
    /// silence limit, whichever is first.
    fn next_wakeup_ns(&self) -> Option<Timestamp> {
        let venue_work = next_venue_work_ns(&self.runner, self.last_wakeup_ns);
        let deadline = next_deadline(&self.settlements, self.runner.engine.next_deadline_ns());
        deadline
            .into_iter()
            .chain(venue_work)
            .chain(self.feed_silence.next_check_ns())
            .min()
    }

    /// Hold the strategy and cancel its orders if a feed has gone silent, as
    /// the live loop does before its other timed events.
    fn hold_silent_feeds(&mut self, timestamp: Timestamp) -> Result<()> {
        let held = self
            .feed_silence
            .hold_silent(&mut self.runner.engine.market_data, timestamp);
        // Nothing can be resting before the strategy starts.
        if held.is_empty() || timestamp < self.start_ns {
            return Ok(());
        }
        let cycle = self
            .runner
            .cancel_all_for_invalid_feed(timestamp, ActionTriggerType::StaleFeed)
            .map_err(|error| anyhow!("failed to cancel for a silent feed: {error:?}"))?;
        self.record_strategy_cycle(timestamp, &cycle);
        Ok(())
    }

    /// Settlements and any coincident engine deadlines share one cycle.
    fn run_deadline_cycle(&mut self, timestamp: Timestamp) -> Result<()> {
        self.last_wakeup_ns = timestamp;
        self.mark_markouts_before(timestamp);
        // Nothing runs for a release before the strategy starts.
        let released = !self
            .feed_silence
            .release_on_snapshot(&mut self.runner.engine.market_data, timestamp)
            .is_empty()
            && timestamp >= self.start_ns;
        self.hold_silent_feeds(timestamp)?;
        let engine = &mut self.runner.engine;
        let trigger = if let Some(rows) = self.settlements.remove(&timestamp) {
            let marks = engine
                .market_data
                .signal_snapshots_for(engine.pnl_mark_signals.values());
            settle(engine, &self.runner.venue, &rows, &marks)?;
            trigger(&rows)
        } else if released {
            ActionTriggerType::FeedHoldReleased
        } else if deadline_due(engine.next_deadline_ns(), timestamp) {
            engine.deadline_trigger_at(timestamp)
        } else {
            return Ok(());
        };
        let cycle = self
            .runner
            .on_deadline(timestamp, trigger)
            .map_err(|error| anyhow!("failed to process deadline: {error:?}"))?;
        self.record_strategy_cycle(timestamp, &cycle);
        self.mark_markouts_overdue(timestamp);
        Ok(())
    }

    /// Runs for every strategy cycle, so the marks are copied into the map
    /// already held when it has the same instruments, which it always does
    /// once one cycle has marked, rather than cloned into a new one.
    fn record_latest_pnl_mark_signals(&mut self, valuations: Option<&BTreeMap<InstrumentId, f64>>) {
        let Some(valuations) = valuations else {
            return;
        };
        update_last_marks(&mut self.last_pnl_marks, valuations);
    }

    fn record_latest_pnl_marks_from_engine(&mut self) {
        if let Some(valuations) = self.runner.engine.pnl_mark_values() {
            self.last_pnl_marks = Some(valuations);
        }
    }
}

impl SimulationReplayHandler {
    /// Runs the strategy step of a time-clock tick, shared by lookahead and
    /// event-loop replay; callers wrap it with their venue steps.
    fn run_strategy_time_clock(&mut self, tick: &ClockTick) -> Result<()> {
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        self.mark_markouts_before(tick.timestamp_ns);
        let cycle = self
            .runner
            .on_time_clock_with_start_time(
                tick.timestamp_ns,
                &tick.time_clock_intervals_ns,
                self.start_ns,
            )
            .map_err(|error| anyhow!("failed to process time clock: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_time_clock, strategy_start);
        self.record_strategy_cycle(tick.timestamp_ns, &cycle);
        self.mark_markouts_overdue(tick.timestamp_ns);
        Ok(())
    }

    /// Runs the strategy step of a market-data packet, shared by lookahead
    /// and event-loop replay; callers wrap it with their venue steps.
    fn run_strategy_market_data(
        &mut self,
        packet: MarketDataPacket,
        timestamp: Timestamp,
    ) -> Result<()> {
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        self.mark_markouts_before(timestamp);
        self.feed_silence
            .heard(&mut self.runner.engine.market_data, &packet);
        let cycle = self
            .runner
            .on_market_data_packet_with_start_time(packet, self.start_ns)
            .map_err(|error| anyhow!("failed to process strategy packet: {error:?}"))?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_market_data, strategy_start);
        self.record_strategy_cycle(timestamp, &cycle);
        self.mark_markouts_overdue(timestamp);
        Ok(())
    }
}

impl LookaheadReplayHandler for SimulationReplayHandler {
    fn on_simulator_market_data_packet(
        &mut self,
        timeline: SimulatorTimeline,
        packet: &MarketDataPacket,
    ) {
        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        self.runner
            .venue
            .on_market_data_packet_for_timeline(timeline, packet);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
    }

    fn advance_simulator_to(&mut self, timeline: SimulatorTimeline, timestamp: Timestamp) {
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner.venue.advance_timeline_to(timeline, timestamp);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
    }

    fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
        #[cfg(feature = "profiling")]
        let poll_start = profile_start(self.profile.enabled());
        let events = self.runner.venue.poll_until(timestamp);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_poll, poll_start);
        if events.is_empty() {
            return Ok(());
        }
        // Recording an order event reads a book only to resolve the order's
        // own BBO, so the reference feeds' books need not be built.
        #[cfg(feature = "profiling")]
        let books_start = profile_start(self.profile.enabled());
        let books = self.runner.engine.actor_books();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.order_event_books, books_start);
        let cycles = self
            .runner
            .on_order_events(events)
            .map_err(|error| anyhow!("failed to poll simulator {context}: {error:?}"))?;
        for cycle in &cycles {
            self.record_order_event_cycle(cycle, timestamp, &books)?;
        }
        Ok(())
    }

    fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }
        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        self.run_strategy_time_clock(&tick)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }

        self.run_strategy_market_data(packet, timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_wakeup_ns()
    }

    fn on_public_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.run_deadline_cycle(timestamp)
    }
}

impl EventLoopHandler for SimulationReplayHandler {
    type Error = anyhow::Error;

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_wakeup_ns()
    }

    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.runner.venue.advance_to(timestamp);
        self.poll_venue_and_record("before deadline", timestamp)?;
        self.run_deadline_cycle(timestamp)?;
        self.runner.venue.advance_to(timestamp);
        self.poll_venue_and_record("after deadline", timestamp)
    }

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }
        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner.venue.advance_to(tick.timestamp_ns);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_venue_and_record("before time clock", tick.timestamp_ns)?;

        self.run_strategy_time_clock(&tick)?;

        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner.venue.advance_to(tick.timestamp_ns);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_venue_and_record("after time clock", tick.timestamp_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }
        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        self.runner.venue.on_market_data_packet(&packet);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
        self.poll_venue_and_record("before packet", timestamp)?;

        self.run_strategy_market_data(packet, timestamp)?;

        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        self.runner.venue.advance_to(timestamp);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_venue_and_record("after packet", timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }
}

pub(crate) struct SimulationStrategyCase {
    pub(crate) name: String,
    pub(crate) runner: SimulationRunner,
    pub(crate) markouts: Option<FillMarkouts>,
    pub(crate) submitted_orders: usize,
    pub(crate) cancel_requests: usize,
    pub(crate) cancelled_orders: usize,
    pub(crate) filled_orders: usize,
    pub(crate) last_metrics: Option<StrategyMetrics>,
    pub(crate) max_drawdown: Option<f64>,
    pub(crate) last_pnl_marks: Option<BTreeMap<InstrumentId, f64>>,
    pub(crate) state_records: Vec<SimulationStateRecord>,
    /// First peer deadline whose notifications this case has yet to see.
    pending_since: Option<Timestamp>,
    skip_peer_deadline: bool,
    /// The last wakeup this case ran at, which its peers' wakeups don't move.
    last_wakeup_ns: Timestamp,
}

impl SimulationStrategyCase {
    pub(crate) fn new(
        name: String,
        runner: SimulationRunner,
        markouts: Option<FillMarkouts>,
    ) -> Self {
        Self {
            name,
            runner,
            markouts,
            submitted_orders: 0,
            cancel_requests: 0,
            cancelled_orders: 0,
            filled_orders: 0,
            last_metrics: None,
            max_drawdown: None,
            last_pnl_marks: None,
            state_records: Vec::new(),
            pending_since: None,
            skip_peer_deadline: false,
            last_wakeup_ns: 0,
        }
    }

    /// The signals this case would read alone: `current`, unless a peer's
    /// deadline has moved the shared clock since the case last ran.
    pub(super) fn seen<'a>(
        &self,
        deferred: &'a BTreeMap<Timestamp, DeferredNotifications>,
        current: &'a BTreeMap<SignalId, SignalSnapshot>,
    ) -> &'a BTreeMap<SignalId, SignalSnapshot> {
        self.pending_since
            .map_or(current, |start| &deferred[&start].fair_values)
    }

    pub(crate) fn reads_feed(&self, instrument: &InstrumentId) -> bool {
        self.runner
            .engine
            .market_data
            .feeds
            .contains_key(instrument)
    }

    fn with_pending_notifications<'a, 'b>(
        &mut self,
        notifications: &'a [SignalNotification],
        pending: &'a BTreeMap<Timestamp, DeferredNotifications>,
        feeds: SharedFeeds<'b>,
    ) -> (&'a [SignalNotification], SharedFeeds<'b>) {
        let Some(start) = self.pending_since.take() else {
            return (notifications, feeds);
        };
        let all = &pending[&start].notifications;
        (
            all,
            feeds.with_actor_notifications(&self.runner.engine.strategy, all),
        )
    }

    fn record_strategy_cycle(
        &mut self,
        timestamp: Timestamp,
        cycle: &mut StrategyEngineCycle,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        shared_marks: Option<&BTreeMap<InstrumentId, f64>>,
    ) {
        record_latest_metrics_and_state(
            timestamp,
            cycle.metrics,
            &self.runner.engine.strategy,
            &mut self.last_metrics,
            &mut self.max_drawdown,
            &mut self.state_records,
        );
        // The engine has already resolved the marks, including any signal tail.
        // Warmup cycles can be empty even with valid snapshots.
        if let Some(marks) = cycle.pnl_mark_values.take() {
            self.last_pnl_marks = Some(marks);
        } else if let Some(marks) = shared_marks {
            update_last_marks(&mut self.last_pnl_marks, marks);
        } else {
            self.record_latest_pnl_marks_from(fair_values);
        }
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
    }

    pub(crate) fn poll_venue_and_record_with_context(
        &mut self,
        context: &str,
        fallback_timestamp: Timestamp,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<()> {
        let cycles = self.poll_venue_with_context(context, fair_values, books)?;
        for cycle in cycles {
            self.record_order_event_cycle(&cycle, fallback_timestamp, fair_values, books)?;
        }
        Ok(())
    }

    fn poll_venue_with_context(
        &mut self,
        context: &str,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>> {
        self.runner
            .poll_venue_with_context(fair_values, books)
            .map_err(|error| {
                anyhow!(
                    "failed to poll simulator {context} for strategy case {}: {error:?}",
                    self.name
                )
            })
    }

    fn process_order_events_with_context(
        &mut self,
        context: &str,
        events: Vec<OrderEvent>,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>> {
        self.runner
            .on_order_events_with_context(events, fair_values, books)
            .map_err(|error| {
                anyhow!(
                    "failed to process simulator {context} event for strategy case {}: {error:?}",
                    self.name
                )
            })
    }

    fn record_order_event_cycle(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        fallback_timestamp: Timestamp,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<()> {
        count_order_requests(
            &cycle.order_requests,
            &mut self.submitted_orders,
            &mut self.cancel_requests,
        );
        count_order_event(
            cycle.applied_order_event.as_ref(),
            &mut self.cancelled_orders,
            &mut self.filled_orders,
        );
        self.runner.post_trade_sink.write_response_for_event(
            cycle.response_order_event.as_ref(),
            cycle.fill_record.as_ref(),
            self.runner.engine.prod_strategy_id,
            books,
        )?;
        let event_timestamp = cycle
            .response_order_event
            .as_ref()
            .or(cycle.applied_order_event.as_ref())
            .map(OrderEvent::timestamp)
            .unwrap_or(fallback_timestamp);
        if let Some(markouts) = &mut self.markouts
            && let Some(OrderEvent::Filled { timestamp, .. }) = &cycle.applied_order_event
        {
            markouts.mark_before(*timestamp, fair_values);
            markouts.record_cycle_with_marks(cycle, &self.runner.engine, fair_values, *timestamp);
        }
        record_latest_metrics_and_state(
            event_timestamp,
            cycle.metrics,
            &self.runner.engine.strategy,
            &mut self.last_metrics,
            &mut self.max_drawdown,
            &mut self.state_records,
        );
        self.record_latest_pnl_marks_from(fair_values);
        Ok(())
    }

    fn record_latest_pnl_marks_from(&mut self, fair_values: &BTreeMap<SignalId, SignalSnapshot>) {
        if let Some(valuations) = self.runner.engine.pnl_mark_values_from(fair_values) {
            self.last_pnl_marks = Some(valuations);
        }
    }
}

fn idle_cycle(case: &SimulationStrategyCase) -> StrategyEngineCycle {
    StrategyEngineCycle {
        metrics: case.last_metrics,
        signal_notifications: Vec::new(),
        end_of_packet_signal_notifications: Vec::new(),
        pnl_mark_values: None,
        order_intents: Vec::new(),
        order_requests: Default::default(),
        action_records: Vec::new(),
    }
}

const GROUP_SIZE: usize = 8;

struct BatchHold {
    range: std::ops::RangeInclusive<f64>,
    prune_at: Option<Timestamp>,
}

impl BatchHold {
    fn intersect<'a>(
        ranges: impl Iterator<Item = Option<(&'a std::ops::RangeInclusive<f64>, Option<Timestamp>)>>,
    ) -> Option<Self> {
        let mut hold = Self {
            range: f64::NEG_INFINITY..=f64::INFINITY,
            prune_at: None,
        };
        for entry in ranges {
            let (range, prune) = entry?;
            if range.is_empty() {
                return None;
            }
            hold.range =
                hold.range.start().max(*range.start())..=hold.range.end().min(*range.end());
            if hold.range.is_empty() {
                return None;
            }
            if let Some(at) = prune {
                hold.prune_at = Some(hold.prune_at.map_or(at, |old| old.min(at)));
            }
        }
        Some(hold)
    }

    fn contains(&self, timestamp: Timestamp, fair: f64) -> bool {
        self.prune_at.is_none_or(|at| timestamp < at) && self.range.contains(&fair)
    }
}

/// Cases that first deferred the same deadline share the starting values
/// and all intervening notifications until their next evaluation.
pub(super) struct DeferredNotifications {
    before: ValuationBatch,
    /// The signals before that deadline, which these cases still read: alone,
    /// their clock would not have moved.
    fair_values: BTreeMap<SignalId, SignalSnapshot>,
    notifications: Vec<SignalNotification>,
    waiting: usize,
}

impl DeferredNotifications {
    fn finish(&mut self, data: &MarketDataEngine, current: &[SignalNotification]) {
        self.notifications.extend_from_slice(current);
        self.notifications = self
            .before
            .actor_notifications(data, std::mem::take(&mut self.notifications))
            .into_owned();
    }
}

pub(crate) struct MultiSimulationReplayHandler {
    pub(crate) market_data: MarketDataEngine,
    pub(crate) cases: Vec<SimulationStrategyCase>,
    /// Every signal any case reads, deduped once. Cases in a sweep mostly
    /// share ids, and `snapshots()` runs on every packet and venue poll.
    fair_value_signal_ids: Vec<SignalId>,
    /// Every instrument any case's Actors quote, deduped once, for the same
    /// reason: `books()` runs just as often, and a reference feed's book is
    /// never looked up.
    actor_instruments: Vec<InstrumentId>,
    // Case configuration stays fixed for the lifetime of a replay.
    share_pnl_marks: bool,
    share_actor_notifications: bool,
    valuation_batch: ValuationBatch,
    pub(super) deferred: BTreeMap<Timestamp, DeferredNotifications>,
    traded_prices: TradedBookPrices,
    packet_notifications: Vec<SignalNotification>,
    warmup_started: bool,
    pending_warmup_marks: Option<BTreeMap<InstrumentId, f64>>,
    // Only replays with one common cutoff can cache this. None disables skipping,
    // zero forces a scan, and MAX means idle until a packet or request arrives.
    next_venue_work: Option<Timestamp>,
    next_case_deadline: Option<Timestamp>,
    // Only valid after a full cycle with one shared mark and no signal tail.
    batch_hold: Option<BatchHold>,
    group_holds: Vec<Option<BatchHold>>,
    quiet_mark: Option<u64>,
    shared_mark_index: Option<usize>,
    shared_fair_index: Option<usize>,
    pub(crate) feed_silence: ReplayFeedSilence,
    last_wakeup_ns: Timestamp,
    pub(crate) settlements: Schedule,
    has_markouts: bool,
    pub(crate) start_ns: Timestamp,
    pub(crate) packets_in_window: usize,
    #[cfg(feature = "profiling")]
    pub(crate) profile: SimulationHandlerProfile,
}

impl MultiSimulationReplayHandler {
    pub(crate) fn new(
        mut market_data: MarketDataEngine,
        cases: Vec<SimulationStrategyCase>,
        start_ns: Timestamp,
        profile_enabled: bool,
        shares_cutoff: bool,
    ) -> Self {
        #[cfg(not(feature = "profiling"))]
        let _ = profile_enabled;
        #[cfg(feature = "profiling")]
        let mut profile = SimulationHandlerProfile::default();
        #[cfg(feature = "profiling")]
        profile.set_enabled(profile_enabled);
        let fair_value_signal_ids: Vec<SignalId> = cases
            .iter()
            .flat_map(|case| case.runner.engine.fair_value_signal_ids())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let actor_instruments: Vec<_> = cases
            .iter()
            .flat_map(|case| case.runner.engine.actor_instruments())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let share_pnl_marks = cases.len() > 1
            && cases.iter().skip(1).all(|case| {
                case.runner.engine.pnl_mark_signals == cases[0].runner.engine.pnl_mark_signals
            });
        // Compare exactly the IDs Actors check notifications for. A shared
        // PnL mark alone does not imply identical Actor valuations.
        fn valuations(case: &SimulationStrategyCase) -> impl Iterator<Item = &SignalId> {
            case.runner
                .engine
                .strategy
                .actors()
                .iter()
                .flat_map(|actor| actor.valuations())
        }
        let share_actor_notifications = cases.len() > 1
            && cases
                .iter()
                .skip(1)
                .all(|case| valuations(case).eq(valuations(&cases[0])));
        // Graph order and case configuration are fixed throughout replay.
        let shared_mark_index = cases
            .first()
            .filter(|case| share_pnl_marks && case.runner.engine.pnl_mark_signals.len() == 1)
            .and_then(|case| case.runner.engine.pnl_mark_signals.values().next())
            .and_then(|id| market_data.signal_index(id));
        let shared_fair_index = cases
            .first()
            .filter(|_| share_actor_notifications)
            .and_then(|case| valuations(case).next())
            .and_then(|id| market_data.signal_index(id));
        let traded_prices = TradedBookPrices::new(&market_data, actor_instruments.iter());
        let valuation_batch = ValuationBatch::for_actors(
            &market_data,
            cases.iter().flat_map(|case| case.runner.engine.strategy.actors()),
        );
        // Cases read notifications only for Actor valuations and PnL marks.
        // Without this, a change to any other signal at the packet's end
        // would run every case and end the quiet state that lets later
        // packets skip them.
        let mut filter = Some(
            market_data
                .signal_graph
                .notification_filter(fair_value_signal_ids.iter()),
        );
        market_data.signal_graph.swap_notification_filter(&mut filter);
        let has_markouts = cases.iter().any(|case| case.markouts.is_some());
        Self {
            market_data,
            next_case_deadline: Self::earliest_deadline(&cases),
            batch_hold: None,
            group_holds: Vec::new(),
            quiet_mark: None,
            shared_mark_index,
            shared_fair_index,
            cases,
            share_pnl_marks,
            share_actor_notifications,
            valuation_batch,
            deferred: BTreeMap::new(),
            traded_prices,
            packet_notifications: Vec::new(),
            warmup_started: false,
            pending_warmup_marks: None,
            next_venue_work: shares_cutoff.then_some(0),
            feed_silence: ReplayFeedSilence::new(BTreeMap::new(), BTreeSet::new(), start_ns),
            last_wakeup_ns: 0,
            has_markouts,
            fair_value_signal_ids,
            actor_instruments,
            settlements: Schedule::new(),
            start_ns,
            packets_in_window: 0,
            #[cfg(feature = "profiling")]
            profile,
        }
    }

    fn mark_markouts_before(&mut self, timestamp: Timestamp) {
        if !self.has_markouts {
            return;
        }
        for case in &mut self.cases {
            if let Some(markouts) = &mut case.markouts {
                match case.pending_since {
                    Some(start) => {
                        markouts.mark_before(timestamp, &self.deferred[&start].fair_values);
                    }
                    None => markouts.mark_before(timestamp, &self.market_data),
                }
            }
        }
    }

    fn mark_markouts_overdue(&mut self, timestamp: Timestamp) {
        if !self.has_markouts {
            return;
        }
        for case in &mut self.cases {
            // Alone, a waiting case would not have run at this time.
            if case.pending_since.is_none()
                && let Some(markouts) = &mut case.markouts
            {
                markouts.mark_overdue_after_update(timestamp, &self.market_data);
            }
        }
    }

    pub(crate) fn finish_markouts(&mut self, end_ns: Timestamp) {
        if !self.has_markouts {
            return;
        }
        let current = self.fair_value_snapshots();
        for case in &mut self.cases {
            let fair_values = case.seen(&self.deferred, &current);
            if let Some(markouts) = &mut case.markouts {
                markouts.finish_at(end_ns, fair_values);
            }
        }
    }

    /// Market packets and strategy orders can bring the next deadline forward.
    fn invalidate_venue_work(&mut self) {
        self.next_venue_work = self.next_venue_work.map(|_| 0);
    }

    /// Snapshots of the signals any case reads, not the whole graph.
    pub(crate) fn fair_value_snapshots(&self) -> BTreeMap<SignalId, SignalSnapshot> {
        self.market_data
            .signal_snapshots_for(&self.fair_value_signal_ids)
    }

    fn snapshots(&mut self) -> BTreeMap<SignalId, SignalSnapshot> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let snapshots = self.fair_value_snapshots();
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.shared_signal_snapshots, start);
        snapshots
    }

    /// The books of the instruments any case's Actors quote, which is every
    /// instrument a case looks a book up by. Crossed feeds are checked on the
    /// shared feeds, so a reference feed needs no book here.
    fn books(&mut self) -> BTreeMap<InstrumentId, BookEvent> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let books = self
            .market_data
            .aggregate_books_for(self.actor_instruments.iter());
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.shared_books, start);
        books
    }

    fn poll_cases_with(
        &mut self,
        context: &str,
        fallback_timestamp: Timestamp,
        until: Option<Timestamp>,
    ) -> Result<()> {
        // Collect before processing so orders produced by one cycle cannot
        // enter this poll. The usual empty batch needs no allocation.
        let mut events_by_case = Vec::new();
        for (index, case) in self.cases.iter_mut().enumerate() {
            if case.skip_peer_deadline {
                continue;
            }
            let venue = &mut case.runner.venue;
            if !venue.has_pollable_events(until) {
                continue;
            }
            #[cfg(feature = "profiling")]
            let poll_start = profile_start(self.profile.enabled());
            let events = match until {
                Some(timestamp) => venue.poll_until(timestamp),
                None => venue.poll(),
            };
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.venue_poll, poll_start);
            debug_assert!(!events.is_empty());
            events_by_case.push((index, events));
        }
        if events_by_case.is_empty() {
            return Ok(());
        }
        self.quiet_mark = None;
        self.flush_warmup_marks();

        let fair_values = self.snapshots();
        let books = self.books();
        for (index, events) in events_by_case {
            let case = &mut self.cases[index];
            let fair_values = case.seen(&self.deferred, &fair_values);
            let cycles =
                case.process_order_events_with_context(context, events, fair_values, &books)?;
            for cycle in &cycles {
                #[cfg(feature = "profiling")]
                let record_start = profile_start(self.profile.enabled());
                #[cfg(feature = "profiling")]
                {
                    self.profile.order_event_cycles += 1;
                }
                case.record_order_event_cycle(cycle, fallback_timestamp, fair_values, &books)?;
                #[cfg(feature = "profiling")]
                record_profile_counter(&mut self.profile.record_order_event_cycle, record_start);
            }
        }
        // Order events can start or clear backoff and submit-reject cooldowns.
        self.next_case_deadline = Self::earliest_deadline(&self.cases);
        Ok(())
    }

    fn poll_all_venues(&mut self, context: &str, fallback_timestamp: Timestamp) -> Result<()> {
        self.poll_cases_with(context, fallback_timestamp, None)
    }

    /// The earliest deadline of any case.
    fn earliest_deadline(cases: &[SimulationStrategyCase]) -> Option<Timestamp> {
        cases
            .iter()
            .filter_map(|case| case.runner.engine.next_deadline_ns())
            .min()
    }

    fn refresh_venue_work(&mut self) {
        if let Some(next) = &mut self.next_venue_work {
            *next = self
                .cases
                .iter()
                .filter_map(|case| case.runner.venue.next_work_timestamp())
                .min()
                .unwrap_or(Timestamp::MAX);
        }
    }

    fn run_venues_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
        if self.next_venue_work == Some(0) {
            self.refresh_venue_work();
        }
        if self.next_venue_work.is_some_and(|next| timestamp < next) {
            return Ok(());
        }
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            if case.skip_peer_deadline {
                continue;
            }
            case.runner.venue.advance_to(timestamp);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
        self.poll_all_venues(context, timestamp)?;
        // Refresh after polling because an order event can trigger another request.
        self.refresh_venue_work();
        Ok(())
    }

    /// The earliest settlement, deadline, order event or feed silence limit
    /// across cases.
    fn next_wakeup_ns(&self) -> Option<Timestamp> {
        let venue_work = match self.next_venue_work {
            Some(next) if next > self.last_wakeup_ns => Some(next),
            _ => self
                .cases
                .iter()
                .filter_map(|case| next_venue_work_ns(&case.runner, case.last_wakeup_ns))
                .min(),
        };
        next_deadline(&self.settlements, self.next_case_deadline)
            .into_iter()
            .chain(venue_work)
            .chain(self.feed_silence.next_check_ns())
            .min()
    }

    /// Hold each case that reads a feed gone silent, and cancel its orders,
    /// just as it would be held alone.
    fn hold_silent_feeds(&mut self, timestamp: Timestamp) -> Result<()> {
        let held = self
            .feed_silence
            .hold_silent(&mut self.market_data, timestamp);
        if held.is_empty() {
            return Ok(());
        }
        // A quiet batch would skip the cycle that sees the feed invalid.
        self.quiet_mark = None;
        // Nothing can be resting before the strategy starts.
        if timestamp < self.start_ns {
            return Ok(());
        }
        self.flush_warmup_marks();
        self.invalidate_venue_work();
        let fair_values = self.snapshots();
        let books = self.books();
        for case in &mut self.cases {
            if !held.iter().any(|instrument| case.reads_feed(instrument)) {
                continue;
            }
            let fair_values = case.seen(&self.deferred, &fair_values);
            let mut cycle = case
                .runner
                .cancel_all_for_invalid_feed_with_context(
                    timestamp,
                    ActionTriggerType::StaleFeed,
                    fair_values,
                    &books,
                )
                .map_err(|error| {
                    anyhow!(
                        "failed to cancel for a silent feed for strategy case {}: {error:?}",
                        case.name
                    )
                })?;
            case.record_strategy_cycle(timestamp, &mut cycle, fair_values, None);
        }
        self.next_case_deadline = Self::earliest_deadline(&self.cases);
        Ok(())
    }

    /// Settle all cases against the same pre-cycle marks, then run the
    /// shared deadline cycle just as each case would run alone.
    fn run_deadline_cycles(&mut self, timestamp: Timestamp) -> Result<()> {
        self.last_wakeup_ns = timestamp;
        for case in &mut self.cases {
            if !case.skip_peer_deadline {
                case.last_wakeup_ns = timestamp;
            }
        }
        self.mark_markouts_before(timestamp);
        let mut released = self
            .feed_silence
            .release_on_snapshot(&mut self.market_data, timestamp);
        if !released.is_empty() {
            // A quiet batch would skip the cycle that sees the feed valid.
            self.quiet_mark = None;
        }
        if timestamp < self.start_ns {
            // Nothing runs for a release before the strategy starts.
            released.clear();
        }
        let releases = |case: &SimulationStrategyCase| {
            released.iter().any(|instrument| case.reads_feed(instrument))
        };
        self.hold_silent_feeds(timestamp)?;
        let settled = self.settlements.remove(&timestamp);
        let due = self
            .cases
            .iter()
            .map(|case| {
                settled.is_some()
                    || releases(case)
                    || deadline_due(case.runner.engine.next_deadline_ns(), timestamp)
            })
            .collect::<Vec<_>>();
        if !due.contains(&true) {
            return Ok(());
        }
        self.quiet_mark = None;
        self.flush_warmup_marks();
        self.invalidate_venue_work();
        if let Some(rows) = &settled {
            let marks = self.fair_value_snapshots();
            for case in &mut self.cases {
                let marks = case.seen(&self.deferred, &marks);
                settle(&mut case.runner.engine, &case.runner.venue, rows, marks)?;
            }
        }
        self.valuation_batch.capture(&self.market_data);
        let before = due.contains(&false).then(|| self.fair_value_snapshots());
        let signal_notifications = self.market_data.set_now_ns(timestamp);
        let fair_values = self.snapshots();
        let books = self.books();
        for batch in self.deferred.values_mut() {
            batch.notifications.extend_from_slice(&signal_notifications);
        }
        // Cases due together can have different starting values. Resolve
        // each distinct history once, keeping raw updates for later cases.
        let mut resolved = BTreeMap::new();
        let current = self
            .valuation_batch
            .actor_notifications(&self.market_data, signal_notifications.as_slice());
        for (case, due) in self.cases.iter_mut().zip(due) {
            if !due {
                if case.pending_since.is_none() && !signal_notifications.is_empty() {
                    let batch =
                        self.deferred
                            .entry(timestamp)
                            .or_insert_with(|| DeferredNotifications {
                                before: self.valuation_batch.clone(),
                                fair_values: before.clone().unwrap_or_default(),
                                notifications: signal_notifications.clone(),
                                waiting: 0,
                            });
                    batch.waiting += 1;
                    case.pending_since = Some(timestamp);
                }
                continue;
            }
            let notifications = if let Some(start) = case.pending_since.take() {
                let batch = self.deferred.get_mut(&start).expect("deferred deadline");
                batch.waiting -= 1;
                resolved
                    .entry(start)
                    .or_insert_with(|| {
                        batch
                            .before
                            .actor_notifications(&self.market_data, batch.notifications.clone())
                            .into_owned()
                    })
                    .as_slice()
            } else {
                current.as_ref()
            };
            let trigger = if let Some(rows) = &settled {
                trigger(rows)
            } else if releases(case) {
                ActionTriggerType::FeedHoldReleased
            } else {
                case.runner.engine.deadline_trigger_at(timestamp)
            };
            let mut cycle = case
                .runner
                .on_shared_deadline_cycle(
                    timestamp,
                    trigger,
                    notifications,
                    &fair_values,
                    &books,
                    &self.market_data,
                )
                .map_err(|error| {
                    anyhow!(
                        "failed to process deadline for strategy case {}: {error:?}",
                        case.name
                    )
                })?;
            case.record_strategy_cycle(timestamp, &mut cycle, &fair_values, None);
        }
        self.deferred.retain(|_, batch| batch.waiting > 0);
        self.next_case_deadline = Self::earliest_deadline(&self.cases);
        self.mark_markouts_overdue(timestamp);
        Ok(())
    }

    fn record_strategy_cycles(
        &mut self,
        timestamp: Timestamp,
        cycles: &mut [StrategyEngineCycle],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        shared_marks: Option<&BTreeMap<InstrumentId, f64>>,
    ) {
        // A packet or clock tick may move an existing deadline (including
        // a boundary at this exact tick). With none pending, only trading
        // hours and a paused strategy's mark recovery can create one here.
        let mut refresh = self.next_case_deadline.is_some();
        let mut stable = shared_marks.is_some_and(|marks| marks.len() == 1);
        for (case, cycle) in self.cases.iter_mut().zip(cycles.iter_mut()) {
            let state = &case.runner.engine.strategy.state;
            stable = stable
                && cycle.metrics.is_some()
                && cycle.order_requests.is_empty()
                && case.runner.engine.stable_after_batch_cycle();
            refresh |= state.mode.is_paused() || state.trading_hours.is_some();
            #[cfg(feature = "profiling")]
            let record_start = profile_start(self.profile.enabled());
            if !cycle.order_requests.is_empty() {
                self.next_venue_work = self.next_venue_work.map(|_| 0);
            }
            case.record_strategy_cycle(timestamp, cycle, fair_values, shared_marks);
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.record_strategy_cycle, record_start);
        }
        if refresh {
            self.next_case_deadline = Self::earliest_deadline(&self.cases);
        }
        self.quiet_mark = shared_marks
            .filter(|_| stable && self.next_case_deadline.is_none())
            .and_then(|marks| marks.values().next())
            .map(|price| price.to_bits());
        // Same lifetime as quiet_mark. Only single-Actor cases with
        // identical valuation IDs can share the fair value lookup.
        self.group_holds.clear();
        self.batch_hold = if self.quiet_mark.is_some() && self.share_actor_notifications {
            self.group_holds
                .extend(self.cases.chunks(GROUP_SIZE).map(|cases| {
                    BatchHold::intersect(
                        cases
                            .iter()
                            .map(|case| case.runner.engine.batch_hold_range()),
                    )
                }));
            BatchHold::intersect(
                self.group_holds
                    .iter()
                    .map(|group| group.as_ref().map(|g| (&g.range, g.prune_at))),
            )
        } else {
            None
        };
    }

    fn finish_strategy_cycles(
        &mut self,
        timestamp: Timestamp,
        trigger: ActionTriggerType,
        tail_context: &str,
        packet_trigger: Option<&ReplayTrigger>,
        cycles: Option<Vec<StrategyEngineCycle>>,
        shared_marks: Option<&BTreeMap<InstrumentId, f64>>,
        fair_values: BTreeMap<SignalId, SignalSnapshot>,
    ) -> Result<()> {
        self.valuation_batch.capture(&self.market_data);
        let tail_notifications = self.market_data.on_before_end_of_packet();
        let tail_notifications = self
            .valuation_batch
            .actor_notifications(&self.market_data, tail_notifications);
        if !tail_notifications.iter().any(|n| n.update.has_changes()) {
            #[cfg(feature = "profiling")]
            {
                self.profile.empty_signal_tails += 1;
            }
            if let Some(mut cycles) = cycles {
                self.record_strategy_cycles(timestamp, &mut cycles, &fair_values, shared_marks);
            }
        } else {
            // Late signals still run for every case. A quiet main cycle would
            // have produced only the same metrics and no actions.
            let mut cycles = cycles.unwrap_or_else(|| self.cases.iter().map(idle_cycle).collect());
            let tail_fair_values = self.snapshots();
            let tail_books = self.books();
            for (case, cycle) in self.cases.iter_mut().zip(cycles.iter_mut()) {
                case.runner
                    .on_shared_signal_tail(
                        timestamp,
                        self.start_ns,
                        cycle,
                        &tail_notifications,
                        trigger,
                        &tail_fair_values,
                        &tail_books,
                        &self.market_data,
                        packet_trigger,
                    )
                    .map_err(|error| {
                        anyhow!(
                            "failed to process {tail_context} for strategy case {}: {error:?}",
                            case.name
                        )
                    })?;
            }
            // A tail can change or invalidate the mark. Never reuse the pre-tail value.
            self.record_strategy_cycles(timestamp, &mut cycles, &tail_fair_values, None);
        }
        self.valuation_batch.capture_edges(&self.market_data);
        Ok(())
    }
}

impl MultiSimulationReplayHandler {
    fn batch_feeds<'a>(
        data: &'a MarketDataEngine,
        cases: &[SimulationStrategyCase],
        share_actor_notifications: bool,
        notifications: &[SignalNotification],
        marks: Option<&'a BTreeMap<InstrumentId, f64>>,
    ) -> SharedFeeds<'a> {
        let mut feeds = SharedFeeds::for_batch(data);
        if share_actor_notifications {
            feeds = feeds.with_actor_notifications(&cases[0].runner.engine.strategy, notifications);
        }
        if let Some(marks) = marks {
            feeds = feeds.with_pnl_marks(marks);
        }
        feeds
    }

    // The same invariant that permits skipping the entire strategy cycle
    // also permits reusing just its mark when an Actor needs to run.
    fn unchanged_mark(&self, marks: Option<&BTreeMap<InstrumentId, f64>>) -> bool {
        self.quiet_mark.is_some_and(|bits| {
            marks
                .and_then(|m| m.values().next())
                .is_some_and(|v| v.to_bits() == bits)
        })
    }

    // Check the two relevant Signals directly before materializing maps.
    // A full cycle is still needed after events, deadlines and late Signals,
    // all of which invalidate quiet_mark.
    fn can_skip_batch(&self, timestamp: Timestamp, notifications: &[SignalNotification]) -> bool {
        let Some(bits) = self.quiet_mark else {
            return false;
        };
        let value = |index: Option<usize>| {
            self.market_data
                .signal_snapshot_by_index(index?)
                .filter(|snapshot| snapshot.is_valid)
                .and_then(|snapshot| snapshot.value.as_f64())
        };
        if value(self.shared_mark_index).map(f64::to_bits) != Some(bits) {
            return false;
        }
        let feeds = Self::batch_feeds(
            &self.market_data,
            &self.cases,
            self.share_actor_notifications,
            notifications,
            None,
        );
        feeds.quiet_inputs()
            || (feeds.shared_valuation_changed()
                && self.batch_hold.as_ref().is_some_and(|hold| {
                    value(self.shared_fair_index).is_some_and(|fair| hold.contains(timestamp, fair))
                }))
    }

    fn group_fair(&self, reuse: bool, feeds: SharedFeeds<'_>) -> Option<f64> {
        if !reuse || !feeds.shared_valuation_changed() || self.group_holds.is_empty() {
            return None;
        }
        self.market_data
            .signal_snapshot_by_index(self.shared_fair_index?)
            .filter(|s| s.is_valid)?
            .value
            .as_f64()
    }

    fn shared_marks(
        &self,
        snapshots: &BTreeMap<SignalId, SignalSnapshot>,
    ) -> Option<BTreeMap<InstrumentId, f64>> {
        if !self.share_pnl_marks {
            return None;
        }
        self.cases[0].runner.engine.pnl_mark_values_from(snapshots)
    }

    // Before start, engine cycles and signal tails produce no requests or metrics.
    // Run the first cycle normally to record any initial non-Normal modes. Later
    // mode changes are recorded by the deadline and order event paths themselves.
    fn finish_shared_warmup(&mut self, timestamp: Timestamp) -> bool {
        if !self.share_pnl_marks {
            return false;
        }
        if timestamp >= self.start_ns {
            self.flush_warmup_marks();
            return false;
        }
        if !self.warmup_started {
            self.warmup_started = true;
            return false;
        }

        let mut snapshots = self.snapshots();
        if !self.market_data.on_before_end_of_packet().is_empty() {
            snapshots = self.snapshots();
        } else {
            #[cfg(feature = "profiling")]
            {
                self.profile.empty_signal_tails += 1;
            }
        }
        // Invalid marks leave the last valid values intact.
        if let Some(marks) = self.shared_marks(&snapshots) {
            self.pending_warmup_marks = Some(marks);
        }
        true
    }

    // Publish before any case can record newer marks independently.
    fn flush_warmup_marks(&mut self) {
        if let Some(marks) = self.pending_warmup_marks.take() {
            for case in &mut self.cases {
                update_last_marks(&mut case.last_pnl_marks, &marks);
            }
        }
    }

    fn finish_packet_cleanup(&mut self) {
        self.market_data.on_after_packet();
        for (id, usability_changed) in self
            .valuation_batch
            .changed_order_references(&self.market_data)
        {
            // A quiet batch would skip the next decision before the cases
            // can consume their instrument wakeups.
            for case in &mut self.cases {
                if case
                    .runner
                    .engine
                    .strategy
                    .wake_order_reference(id, usability_changed)
                {
                    self.quiet_mark = None;
                }
            }
        }
        for id in self.valuation_batch.changed_edges(&self.market_data) {
            for case in &mut self.cases {
                if case.runner.engine.strategy.wake_edge(id) {
                    self.quiet_mark = None;
                }
            }
        }
    }

    /// Runs the strategy step of a time-clock tick, shared by lookahead and
    /// event-loop replay; callers wrap it with their venue steps.
    fn run_strategy_time_clock(&mut self, tick: &ClockTick) -> Result<()> {
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        self.mark_markouts_before(tick.timestamp_ns);
        self.valuation_batch.capture(&self.market_data);
        let signal_notifications = self
            .market_data
            .on_time_clock(tick.timestamp_ns, &tick.time_clock_intervals_ns);
        if self.finish_shared_warmup(tick.timestamp_ns) {
            self.market_data.on_time_clock_cleanup();
            self.market_data.on_after_packet();
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.strategy_time_clock, strategy_start);
            return Ok(());
        }
        let signal_notifications = self
            .valuation_batch
            .actor_notifications(&self.market_data, signal_notifications);
        if self.can_skip_batch(tick.timestamp_ns, &signal_notifications) {
            self.finish_strategy_cycles(
                tick.timestamp_ns,
                ActionTriggerType::TimeClock,
                "time clock tail",
                None,
                None,
                None,
                BTreeMap::new(),
            )?;
        } else {
            let fair_values = self.snapshots();
            let books = self.books();
            let marks = self.shared_marks(&fair_values);
            let reuse_metrics = self.unchanged_mark(marks.as_ref());
            let feeds = Self::batch_feeds(
                &self.market_data,
                &self.cases,
                self.share_actor_notifications,
                &signal_notifications,
                marks.as_ref(),
            );
            let mut cycles = Vec::with_capacity(self.cases.len());
            for batch in self.deferred.values_mut() {
                batch.finish(&self.market_data, &signal_notifications);
            }
            let group_fair = self.group_fair(reuse_metrics, feeds);
            for (i, cases) in self.cases.chunks_mut(GROUP_SIZE).enumerate() {
                if group_fair.is_some_and(|fair| {
                    self.group_holds[i]
                        .as_ref()
                        .is_some_and(|hold| hold.contains(tick.timestamp_ns, fair))
                }) {
                    cycles.extend(cases.iter().map(idle_cycle));
                    continue;
                }
                for case in cases {
                    let (notifications, feeds) = case.with_pending_notifications(
                        &signal_notifications,
                        &self.deferred,
                        feeds,
                    );
                    let feeds = if reuse_metrics {
                        feeds.with_cached_metrics(case.last_metrics.as_ref())
                    } else {
                        feeds
                    };
                    let cycle = case
                        .runner
                        .on_shared_time_clock_cycle(
                            tick.timestamp_ns,
                            self.start_ns,
                            notifications,
                            &fair_values,
                            &books,
                            feeds,
                        )
                        .map_err(|error| {
                            anyhow!(
                                "failed to process time clock for strategy case {}: {error:?}",
                                case.name
                            )
                        })?;
                    cycles.push(cycle);
                }
            }
            self.deferred.clear();
            self.finish_strategy_cycles(
                tick.timestamp_ns,
                ActionTriggerType::TimeClock,
                "time clock tail",
                None,
                Some(cycles),
                marks.as_ref(),
                fair_values,
            )?;
        }

        self.market_data.on_time_clock_cleanup();
        self.finish_packet_cleanup();
        self.mark_markouts_overdue(tick.timestamp_ns);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_time_clock, strategy_start);
        Ok(())
    }

    /// Runs the strategy step of a market-data packet, shared by lookahead
    /// and event-loop replay; callers wrap it with their venue steps.
    fn run_strategy_market_data(
        &mut self,
        packet: MarketDataPacket,
        timestamp: Timestamp,
    ) -> Result<()> {
        #[cfg(feature = "profiling")]
        let strategy_start = profile_start(self.profile.enabled());
        self.mark_markouts_before(timestamp);
        if self.feed_silence.heard(&mut self.market_data, &packet) {
            // A quiet batch would skip the cycle that releases the hold.
            self.quiet_mark = None;
        }
        let packet_trigger = ReplayTrigger::from_packet(&packet);
        // The engine appends updates. Retain capacity, but never carry
        // notifications into a later packet, including across warmup.
        self.valuation_batch.capture(&self.market_data);
        self.packet_notifications.clear();
        self.market_data
            .on_packet_signal_notifications_into(packet, &mut self.packet_notifications);
        // An active clock can establish a quiet mark before the next
        // packet. Compare that packet with the last book seen in warmup.
        let mut prices_changed = false;
        self.traded_prices
            .update(&self.market_data, |_| prices_changed = true);
        if self.finish_shared_warmup(timestamp) {
            self.market_data.on_after_packet();
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.strategy_market_data, strategy_start);
            return Ok(());
        }
        self.packet_notifications = self
            .valuation_batch
            .actor_notifications(
                &self.market_data,
                std::mem::take(&mut self.packet_notifications),
            )
            .into_owned();
        if !prices_changed && self.can_skip_batch(timestamp, &self.packet_notifications) {
            self.finish_strategy_cycles(
                timestamp,
                ActionTriggerType::EndOfPacket,
                "packet tail",
                Some(&packet_trigger),
                None,
                None,
                BTreeMap::new(),
            )?;
        } else {
            let fair_values = self.snapshots();
            let books = self.books();
            let marks = self.shared_marks(&fair_values);
            let reuse_metrics = self.unchanged_mark(marks.as_ref());
            let feeds = Self::batch_feeds(
                &self.market_data,
                &self.cases,
                self.share_actor_notifications,
                &self.packet_notifications,
                marks.as_ref(),
            );
            let mut cycles = Vec::with_capacity(self.cases.len());
            for batch in self.deferred.values_mut() {
                batch.finish(&self.market_data, &self.packet_notifications);
            }
            let group_fair = self.group_fair(reuse_metrics && !prices_changed, feeds);
            for (i, cases) in self.cases.chunks_mut(GROUP_SIZE).enumerate() {
                if group_fair.is_some_and(|fair| {
                    self.group_holds[i]
                        .as_ref()
                        .is_some_and(|hold| hold.contains(timestamp, fair))
                }) {
                    cycles.extend(cases.iter().map(idle_cycle));
                    continue;
                }
                for case in cases {
                    let (notifications, feeds) = case.with_pending_notifications(
                        &self.packet_notifications,
                        &self.deferred,
                        feeds,
                    );
                    let feeds = if reuse_metrics {
                        feeds.with_cached_metrics(case.last_metrics.as_ref())
                    } else {
                        feeds
                    };
                    let cycle = case
                        .runner
                        .on_shared_market_data_cycle(
                            timestamp,
                            self.start_ns,
                            notifications,
                            &fair_values,
                            &books,
                            feeds,
                            &packet_trigger,
                        )
                        .map_err(|error| {
                            anyhow!(
                                "failed to process strategy packet for strategy case {}: {error:?}",
                                case.name
                            )
                        })?;
                    cycles.push(cycle);
                }
            }
            self.deferred.clear();
            self.finish_strategy_cycles(
                timestamp,
                ActionTriggerType::EndOfPacket,
                "packet tail",
                Some(&packet_trigger),
                Some(cycles),
                marks.as_ref(),
                fair_values,
            )?;
        }

        self.finish_packet_cleanup();
        self.mark_markouts_overdue(timestamp);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.strategy_market_data, strategy_start);
        Ok(())
    }
}

impl LookaheadReplayHandler for MultiSimulationReplayHandler {
    fn set_case_deadline(&mut self, deadline: Option<Timestamp>) {
        // A settlement wakes every case, including those without a strategy deadline.
        let deadline = deadline.filter(|ts| !self.settlements.contains_key(ts));
        let silence = &self.feed_silence;
        // Decide once for both polls. A peer waking up must not retry this
        // case's zero-latency responses deferred at an earlier timestamp.
        for case in &mut self.cases {
            case.skip_peer_deadline = deadline.is_some_and(|timestamp| {
                !deadline_due(case.runner.engine.next_deadline_ns(), timestamp)
                    && !deadline_due(
                        next_venue_work_ns(&case.runner, case.last_wakeup_ns),
                        timestamp,
                    )
                    && !silence.is_due(timestamp, |instrument| case.reads_feed(instrument))
            });
        }
    }

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_wakeup_ns()
    }

    fn on_public_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.run_deadline_cycles(timestamp)
    }

    fn on_simulator_market_data_packet(
        &mut self,
        timeline: SimulatorTimeline,
        packet: &MarketDataPacket,
    ) {
        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        self.invalidate_venue_work();
        // A private packet wakes the cases that would replay it alone.
        for case in &mut self.cases {
            if case.skip_peer_deadline && case.runner.venue.follows_packet(timeline, packet) {
                case.skip_peer_deadline = false;
            }
        }
        MultiInstrumentOrderBookExchangeSimulator::replay_batch(
            &mut self.cases,
            |case| &mut case.runner.venue,
            Some(timeline),
            packet,
        );
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
    }

    fn advance_simulator_to(&mut self, timeline: SimulatorTimeline, timestamp: Timestamp) {
        if self.next_venue_work.is_some_and(|next| timestamp < next) {
            return;
        }
        #[cfg(feature = "profiling")]
        let advance_start = profile_start(self.profile.enabled());
        for case in &mut self.cases {
            if case.skip_peer_deadline {
                continue;
            }
            case.runner.venue.advance_timeline_to(timeline, timestamp);
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_advance, advance_start);
    }

    fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
        if self.next_venue_work.is_some_and(|next| timestamp < next) {
            return Ok(());
        }
        self.poll_cases_with(context, timestamp, Some(timestamp))?;
        self.refresh_venue_work();
        Ok(())
    }

    fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }

        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        self.run_strategy_time_clock(&tick)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }

        self.run_strategy_market_data(packet, timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }
}

impl EventLoopHandler for MultiSimulationReplayHandler {
    type Error = anyhow::Error;

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_wakeup_ns()
    }

    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.set_case_deadline(Some(timestamp));
        self.run_venues_until("before deadline", timestamp)?;
        self.run_deadline_cycles(timestamp)?;
        self.run_venues_until("after deadline", timestamp)?;
        self.set_case_deadline(None);
        Ok(())
    }

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return Ok(());
        }

        #[cfg(feature = "profiling")]
        let tick_start = profile_start(self.profile.enabled());
        self.run_venues_until("before time clock", tick.timestamp_ns)?;

        self.run_strategy_time_clock(&tick)?;
        self.run_venues_until("after time clock", tick.timestamp_ns)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.time_clock_ticks, tick_start);
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        #[cfg(feature = "profiling")]
        let packet_start = profile_start(self.profile.enabled());
        let timestamp = packet.timestamp();
        if timestamp >= self.start_ns {
            self.packets_in_window += 1;
        }

        #[cfg(feature = "profiling")]
        let venue_start = profile_start(self.profile.enabled());
        self.invalidate_venue_work();
        MultiInstrumentOrderBookExchangeSimulator::replay_batch(
            &mut self.cases,
            |case| &mut case.runner.venue,
            None,
            &packet,
        );
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.venue_on_market_data, venue_start);
        self.poll_all_venues("before packet", timestamp)?;

        self.run_strategy_market_data(packet, timestamp)?;
        self.run_venues_until("after packet", timestamp)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.market_data_packets, packet_start);
        Ok(())
    }
}

/// When the simulator next has a request or order event to run. One wakeup per
/// timestamp: zero-latency requests that keep answering each other would
/// otherwise loop.
fn next_venue_work_ns(runner: &SimulationRunner, last_wakeup_ns: Timestamp) -> Option<Timestamp> {
    runner
        .venue
        .next_work_timestamp()
        .filter(|&timestamp| timestamp > last_wakeup_ns)
}

/// Whether a strategy's deadline has come due by `timestamp`.
fn deadline_due(deadline_ns: Option<Timestamp>, timestamp: Timestamp) -> bool {
    deadline_ns.is_some_and(|deadline_ns| deadline_ns <= timestamp)
}

fn count_order_requests(
    requests: &[OrderRequest],
    submitted_orders: &mut usize,
    cancel_requests: &mut usize,
) {
    for request in requests {
        match request {
            OrderRequest::Submit(_) => *submitted_orders += 1,
            // A replace cancels its parent and submits a new order.
            OrderRequest::Replace(_) => {
                *submitted_orders += 1;
                *cancel_requests += 1;
            }
            OrderRequest::Cancel(_) => *cancel_requests += 1,
        }
    }
}

fn count_order_event(
    event: Option<&OrderEvent>,
    cancelled_orders: &mut usize,
    filled_orders: &mut usize,
) {
    match event {
        Some(OrderEvent::CancelAccepted { .. }) => *cancelled_orders += 1,
        Some(OrderEvent::Filled { .. }) => *filled_orders += 1,
        _ => {}
    }
}

#[cfg(test)]
mod batch_hold_tests {
    use super::BatchHold;

    #[test]
    fn all_cases_must_hold_until_first_cleanup() {
        let left = Some((&(1.0..=2.0), Some(12)));
        let right = Some((&(2.0..=3.0), Some(10)));
        let hold = BatchHold::intersect([left, right].into_iter()).unwrap();
        assert!(hold.contains(9, 2.0));
        assert!(!hold.contains(9, 1.9));
        assert!(!hold.contains(9, 2.1));
        assert!(!hold.contains(10, 2.0));
        assert!(!hold.contains(9, f64::NAN));
        assert!(BatchHold::intersect([left, None].into_iter()).is_none());
        assert!(BatchHold::intersect([left, Some((&(3.0..=4.0), None))].into_iter()).is_none());
    }
}
