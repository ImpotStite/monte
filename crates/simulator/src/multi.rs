use crate::{
    BookCrossFills, LatencyTrace, OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig,
    RewardRanges, RewardSample, SimulatedFillLogRecord, SimulatedOrderLogRecord, SimulatorClock,
    SimulatorTimeline, simulator::PendlePair, supports_venue_time,
};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate, SourceExchange};
use monte_execution::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, OrderRequest,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use std::{collections::BTreeMap, sync::Arc};

/// The gas limit of each transaction a venue sends for one instrument's
/// requests in one `send_batch`, for a venue whose transactions pay gas.
pub type GasLimits = Box<dyn Fn(&[OrderRequest]) -> Vec<u64> + Send + Sync>;

/// The transactions sent for one instrument and the gas their limits total.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimulatedGas {
    pub calls: u64,
    pub gas: u64,
}

pub struct MultiInstrumentOrderBookExchangeSimulator {
    simulators: BTreeMap<InstrumentId, OrderBookExchangeSimulator>,
    /// `PENDLELOB` markets simulated on both `PT` and `YT`, which share one book.
    pendle_pairs: Vec<PendlePair>,
    gas_limits: BTreeMap<InstrumentId, GasLimits>,
    gas: BTreeMap<InstrumentId, SimulatedGas>,
}

impl MultiInstrumentOrderBookExchangeSimulator {
    pub fn new(
        configs: impl IntoIterator<Item = (InstrumentId, OrderBookExchangeSimulatorConfig)>,
    ) -> Result<Self, ExecutionError> {
        let mut simulators = BTreeMap::new();
        for (instrument, config) in configs {
            config.validate().map_err(|error| {
                ExecutionError::new(format!(
                    "invalid simulator config for instrument {instrument}: {error}"
                ))
            })?;
            if config.clock() == SimulatorClock::Venue && !supports_venue_time(&instrument) {
                return Err(ExecutionError::new(format!(
                    "simulator for instrument {instrument} cannot run on venue time without a fill model and venue timestamps"
                )));
            }
            if (config.lighter_account_type.is_some() || config.split_maker_taker)
                && SourceExchange::from_instrument(&instrument) != SourceExchange::Lighter
            {
                return Err(ExecutionError::new(format!(
                    "simulator for instrument {instrument} cannot set account_type, which \
                     is only supported on Lighter"
                )));
            }
            if simulators
                .insert(
                    instrument.clone(),
                    OrderBookExchangeSimulator::new(instrument.clone(), config),
                )
                .is_some()
            {
                return Err(ExecutionError::new(format!(
                    "duplicate simulator instrument {instrument}"
                )));
            }
        }
        if simulators.is_empty() {
            return Err(ExecutionError::new(
                "multi-instrument simulator requires at least one instrument",
            ));
        }
        Ok(Self {
            pendle_pairs: PendlePair::find(&simulators)?,
            simulators,
            gas_limits: BTreeMap::new(),
            gas: BTreeMap::new(),
        })
    }

    /// Replay recorded latency for `instrument` in place of its config's fixed
    /// values. The instrument must match on venue time.
    pub fn with_latency_trace(
        mut self,
        instrument: &InstrumentId,
        trace: Arc<LatencyTrace>,
    ) -> Result<Self, ExecutionError> {
        let simulator = self.simulator_for_mut(instrument)?;
        if simulator.config().clock() != SimulatorClock::Venue {
            return Err(ExecutionError::new(format!(
                "recorded latency for instrument {instrument} requires venue time"
            )));
        }
        simulator.set_latency_trace(trace);
        Ok(self)
    }

    /// Meter the gas of `instrument`'s sends with `limits`.
    pub fn with_gas_limits(
        mut self,
        instrument: InstrumentId,
        limits: GasLimits,
    ) -> Result<Self, ExecutionError> {
        self.simulator_for_mut(&instrument)?;
        self.gas.insert(instrument.clone(), SimulatedGas::default());
        self.gas_limits.insert(instrument, limits);
        Ok(self)
    }

    /// The gas each metered instrument's sends have paid so far.
    pub fn gas(&self) -> &BTreeMap<InstrumentId, SimulatedGas> {
        &self.gas
    }

    /// Sample `instrument`'s orders at each of `ranges`, oldest first, to work
    /// out Pendle's maker rewards.
    pub fn with_reward_ranges(
        mut self,
        instrument: &InstrumentId,
        ranges: Arc<[RewardRanges]>,
    ) -> Result<Self, ExecutionError> {
        self.simulator_for_mut(instrument)?.meter_rewards(ranges);
        Ok(self)
    }

    /// `instrument`'s orders at each reward range reached so far.
    pub fn reward_samples(&self, instrument: &InstrumentId) -> &[RewardSample] {
        self.simulators
            .get(instrument)
            .map_or(&[], OrderBookExchangeSimulator::reward_samples)
    }

    /// Charge each metered instrument for its requests in one `send_batch`,
    /// as its venue would split them into transactions. A batch of one
    /// instrument's requests, the usual case, is metered without a copy.
    fn meter_gas(&mut self, requests: &[OrderRequest]) {
        for (instrument, limits) in &self.gas_limits {
            let filtered: Vec<OrderRequest>;
            let own = if requests
                .iter()
                .all(|request| request.instrument() == instrument)
            {
                requests
            } else {
                filtered = requests
                    .iter()
                    .filter(|request| request.instrument() == instrument)
                    .cloned()
                    .collect();
                &filtered
            };
            if own.is_empty() {
                continue;
            }
            let spent = self
                .gas
                .get_mut(instrument)
                .expect("every metered instrument has a total");
            for limit in limits(own) {
                spent.calls += 1;
                spent.gas += limit;
            }
        }
    }

    /// Keep each instrument's [`crate::VenueActivity`].
    pub fn with_activity(mut self) -> Self {
        let next_sequence = Arc::default();
        for simulator in self.simulators.values_mut() {
            simulator.log_activity(Arc::clone(&next_sequence));
        }
        self
    }

    /// What each instrument's requests and fills were at the venue so far, in
    /// the order the strategy sent and received them.
    pub fn activity(&self) -> impl Iterator<Item = (&InstrumentId, &[crate::VenueActivity])> {
        self.simulators
            .iter()
            .map(|(instrument, simulator)| (instrument, simulator.activity()))
    }

    /// First activation or response delivery across instruments on a common clock.
    pub fn next_work_timestamp(&self) -> Option<Timestamp> {
        self.simulators
            .values()
            .filter_map(OrderBookExchangeSimulator::next_work_timestamp)
            .min()
    }

    /// The first [`Self::next_work_timestamp`] past `after`.
    pub fn next_work_after(&self, after: Timestamp) -> Option<Timestamp> {
        self.simulators
            .values()
            .filter_map(|simulator| simulator.next_work_after(after))
            .min()
    }

    /// Earliest scheduled timestamp across all simulated instruments, or
    /// `Some(0)` if any instrument already has an event ready to poll.
    pub fn next_event_timestamp(&self) -> Option<Timestamp> {
        self.simulators
            .values()
            .filter_map(OrderBookExchangeSimulator::next_event_timestamp)
            .min()
    }

    pub fn advance_to(&mut self, timestamp: Timestamp) {
        self.advance_pendle_pairs(None, timestamp);
        for simulator in self.simulators.values_mut() {
            simulator.advance_to(timestamp);
        }
    }

    /// Advance every simulator to `timestamp` and apply any updates in `packet`
    /// targeting a simulated instrument, restamped onto `timestamp`. The receive
    /// time stays in the header, for the simulator to tell which trades a
    /// reconnect recovered.
    pub fn on_market_data_packet_at(&mut self, packet: &MarketDataPacket, timestamp: Timestamp) {
        self.advance_to(timestamp);
        for update in packet.updates() {
            if self.simulators.contains_key(update.instrument()) {
                let mut restamped = update.clone();
                restamped
                    .header
                    .source_received_timestamp_ns
                    .get_or_insert(update.timestamp());
                restamped.set_timestamp(timestamp);
                if !self.share_pendle_trade(None, &restamped) {
                    self.simulators
                        .get_mut(update.instrument())
                        .expect("checked above")
                        .on_market_data_update(&restamped);
                    self.share_pendle_depth(update);
                }
            }
        }
    }

    /// Whether a run with only these simulators would replay `packet` on
    /// `timeline`. Venue time replays only the instruments simulated on it;
    /// receive time replays every feed.
    pub fn follows_packet(&self, timeline: SimulatorTimeline, packet: &MarketDataPacket) -> bool {
        self.simulators.iter().any(|(instrument, simulator)| {
            simulator.config().timeline() == timeline
                && (timeline != SimulatorTimeline::Venue
                    || packet
                        .updates()
                        .iter()
                        .any(|update| update.instrument() == instrument))
        })
    }

    pub fn advance_timeline_to(&mut self, timeline: SimulatorTimeline, timestamp: Timestamp) {
        self.advance_pendle_pairs(Some(timeline), timestamp);
        for simulator in self.simulators.values_mut() {
            if simulator.config().timeline() == timeline {
                simulator.advance_to(timestamp);
            }
        }
    }

    /// Replay one packet across independent strategies. Only homogeneous
    /// single-instrument cases with compatible level feeds can share depth.
    /// Feed every case the same sequence of packets, including trade prints,
    /// from the initial snapshot onward.
    pub fn replay_batch<T>(
        cases: &mut [T],
        venue: fn(&mut T) -> &mut Self,
        timeline: Option<SimulatorTimeline>,
        packet: &MarketDataPacket,
    ) {
        if cases.len() > 1
            && venue(&mut cases[0])
                .simulators
                .get(packet.instrument())
                .is_some_and(OrderBookExchangeSimulator::can_share_depth)
        {
            let count = cases.len();
            let mut sims = Vec::with_capacity(count);
            for case in &mut *cases {
                let v = venue(case);
                if v.simulators.len() != 1 {
                    break;
                }
                let Some(sim) = v.simulators.get_mut(packet.instrument()) else {
                    break;
                };
                if timeline.is_some_and(|t| t != sim.config().timeline()) {
                    break;
                }
                sims.push(sim);
            }
            if sims.len() == count
                && sims
                    .iter()
                    .all(|s| s.config().timeline() == sims[0].config().timeline())
            {
                OrderBookExchangeSimulator::replay_level_batch(&mut sims, packet);
                return;
            }
        }
        for case in cases {
            match timeline {
                Some(t) => venue(case).on_market_data_packet_for_timeline(t, packet),
                None => venue(case).on_market_data_packet(packet),
            }
        }
    }

    pub fn on_market_data_packet(&mut self, packet: &MarketDataPacket) {
        for update in packet.updates() {
            self.on_market_data_update(None, update);
        }
    }

    pub fn on_market_data_packet_for_timeline(
        &mut self,
        timeline: SimulatorTimeline,
        packet: &MarketDataPacket,
    ) {
        for update in packet.updates() {
            self.on_market_data_update(Some(timeline), update);
        }
    }

    /// Apply `update` to the simulators on `timeline`, or to all.
    fn on_market_data_update(
        &mut self,
        timeline: Option<SimulatorTimeline>,
        update: &MarketDataUpdate,
    ) {
        self.advance_pendle_pairs(timeline, update.timestamp());
        let shared = self.share_pendle_trade(timeline, update);
        for simulator in self.simulators.values_mut() {
            if timeline.is_some_and(|timeline| simulator.config().timeline() != timeline) {
                continue;
            }
            if shared {
                simulator.advance_to(update.timestamp());
            } else {
                simulator.on_market_data_update(update);
            }
        }
        self.share_pendle_depth(update);
    }

    fn advance_pendle_pairs(&mut self, timeline: Option<SimulatorTimeline>, timestamp: Timestamp) {
        for pair in &self.pendle_pairs {
            if pair.runs_on(timeline) {
                pair.advance_to(&mut self.simulators, timestamp);
            }
        }
    }

    /// Whether `update` is a trade that a [`PendlePair`] took care of.
    fn share_pendle_trade(
        &mut self,
        timeline: Option<SimulatorTimeline>,
        update: &MarketDataUpdate,
    ) -> bool {
        self.pendle_pairs
            .iter_mut()
            .any(|pair| pair.runs_on(timeline) && pair.on_trade(&mut self.simulators, update))
    }

    fn share_pendle_depth(&mut self, update: &MarketDataUpdate) {
        for pair in &self.pendle_pairs {
            if pair.contains(update.instrument()) {
                pair.share_taken_depth(&mut self.simulators);
            }
        }
    }

    pub fn order_log(&self) -> Vec<&SimulatedOrderLogRecord> {
        self.simulators
            .values()
            .flat_map(OrderBookExchangeSimulator::order_log)
            .collect()
    }

    pub fn fill_log(&self) -> Vec<&SimulatedFillLogRecord> {
        self.simulators
            .values()
            .flat_map(OrderBookExchangeSimulator::fill_log)
            .collect()
    }

    pub fn set_log_retention(&mut self, retain_logs: bool) {
        for simulator in self.simulators.values_mut() {
            simulator.set_log_retention(retain_logs);
        }
    }

    pub fn submitted_order_count(&self) -> usize {
        self.simulators
            .values()
            .map(OrderBookExchangeSimulator::submitted_order_count)
            .sum()
    }

    pub fn fill_count(&self) -> usize {
        self.simulators
            .values()
            .map(OrderBookExchangeSimulator::fill_count)
            .sum()
    }

    /// `instrument`'s [`OrderBookExchangeSimulator::book_cross_fills`].
    pub fn book_cross_fills(&self, instrument: &InstrumentId) -> Option<BookCrossFills> {
        self.simulators
            .get(instrument)
            .and_then(OrderBookExchangeSimulator::book_cross_fills)
    }

    /// Check only emitted events. Scheduled actions become visible when
    /// the replay advances their simulator. No cutoff means a full poll.
    pub fn has_pollable_events(&self, until: Option<Timestamp>) -> bool {
        self.simulators.values().any(|simulator| match until {
            Some(timestamp) => simulator.has_events_until(timestamp),
            None => simulator.has_pending_events(),
        })
    }

    /// Position after matching through the last advance, before delivery latency.
    pub fn venue_position(&self, instrument: &InstrumentId, observed: f64) -> f64 {
        // Static inventory has no order simulator or pending fills.
        self.simulators
            .get(instrument)
            .map_or(observed, |sim| sim.venue_position(observed))
    }

    pub fn poll_until(&mut self, timestamp: Timestamp) -> Vec<OrderEvent> {
        let mut events = self
            .simulators
            .values_mut()
            .flat_map(|simulator| simulator.poll_events_until(timestamp))
            .collect::<Vec<_>>();
        events.sort_by_key(OrderEvent::timestamp);
        events
    }

    /// The simulator to send a request for `instrument` to.
    fn order_entry(
        &mut self,
        instrument: &InstrumentId,
    ) -> Result<&mut OrderBookExchangeSimulator, ExecutionError> {
        for pair in &self.pendle_pairs {
            if pair.contains(instrument) {
                pair.align_sequences(&mut self.simulators);
            }
        }
        self.simulator_for_mut(instrument)
    }

    fn simulator_for_mut(
        &mut self,
        instrument: &InstrumentId,
    ) -> Result<&mut OrderBookExchangeSimulator, ExecutionError> {
        self.simulators.get_mut(instrument).ok_or_else(|| {
            ExecutionError::new(format!(
                "no simulator configured for instrument {instrument}"
            ))
        })
    }
}

impl ExecutionVenue for MultiInstrumentOrderBookExchangeSimulator {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.order_entry(&request.instrument)?.submit(request)
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.order_entry(&request.submit.instrument)?
            .replace(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.order_entry(&request.instrument)?.cancel(request)
    }

    /// Every simulator's pending events, in time order. Polled on every
    /// packet and almost always empty, so a simulator with nothing pending is
    /// skipped rather than drained into a collection, and nothing is sorted
    /// unless there is something to sort.
    fn poll(&mut self) -> Vec<OrderEvent> {
        let mut events = Vec::new();
        for simulator in self.simulators.values_mut() {
            if simulator.has_pending_events() {
                events.extend(simulator.poll_events());
            }
        }
        if events.len() > 1 {
            events.sort_by_key(OrderEvent::timestamp);
        }
        events
    }

    fn events_seen_at_their_timestamp(&self) -> bool {
        true
    }

    /// Each request on its own, as the default does, then the gas the live
    /// venue's transactions for the requests sent would pay.
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut sent_internal_order_ids = Vec::new();
        let mut failed = None;
        for request in requests {
            if let Err(error) = self.send(request.clone()) {
                failed = Some(error);
                break;
            }
            sent_internal_order_ids.push(request.internal_order_id().clone());
        }
        if !self.gas_limits.is_empty() {
            self.meter_gas(&requests[..sent_internal_order_ids.len()]);
        }
        match failed {
            Some(error) => Err(BatchSendError {
                error,
                sent_internal_order_ids,
            }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::LevelQueueModel;
    use monte_core::{ActorId, InternalOrderId, OrderType, Side, TimeInForce};
    use monte_engine::BookSnapshot;
    use monte_feed::{FeedBookLevel, TradeUpdate};

    fn single_level_sim(model: LevelQueueModel) -> MultiInstrumentOrderBookExchangeSimulator {
        let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
        config.level_queue_model = model;
        MultiInstrumentOrderBookExchangeSimulator::new([(
            InstrumentId::from("BYBIT.BTCUSDTP"),
            config,
        )])
        .unwrap()
    }

    #[test]
    fn activity_is_numbered_across_instruments() {
        let [first, last] = ["BYBIT.BTCUSDTP", "BYBIT.ETHUSDTP"].map(InstrumentId::from);
        let config = OrderBookExchangeSimulatorConfig::new(0, 0);
        let mut simulator = MultiInstrumentOrderBookExchangeSimulator::new([
            (first.clone(), config),
            (last.clone(), config),
        ])
        .unwrap()
        .with_activity();
        for (id, instrument) in [("a", &last), ("b", &first), ("c", &last)] {
            let order = SubmitOrderRequest {
                timestamp: 20,
                internal_order_id: InternalOrderId::from(id),
                actor_id: ActorId::from("Actor:test"),
                instrument: instrument.clone(),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 100.0,
                quantity: 5.0,
                post_only: true,
                reference_price: None,
            };
            simulator.submit(order).unwrap();
        }
        let sequences: Vec<(&InstrumentId, Vec<u64>)> = simulator
            .activity()
            .map(|(id, activity)| {
                (
                    id,
                    activity.iter().map(|activity| activity.sequence).collect(),
                )
            })
            .collect();
        assert_eq!(sequences, [(&first, vec![1]), (&last, vec![0, 2])]);
    }

    #[test]
    fn replay_batch_keeps_mixed_level_queue_models_identical_to_separate_runs() {
        let instrument = InstrumentId::from("BYBIT.BTCUSDTP");
        let power = LevelQueueModel::default();
        let risk_averse = LevelQueueModel::RiskAverse;

        let mut batched = vec![single_level_sim(power), single_level_sim(risk_averse)];
        let mut separate = vec![single_level_sim(power), single_level_sim(risk_averse)];

        let packets = [
            MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                10,
                instrument.clone(),
                vec![FeedBookLevel::aggregate(100.0, 50.0)],
                vec![FeedBookLevel::aggregate(101.0, 50.0)],
            ))]),
            // Depth grows behind our resting bid after we join at t=20.
            MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                30,
                instrument.clone(),
                vec![FeedBookLevel::aggregate(100.0, 100.0)],
                vec![FeedBookLevel::aggregate(101.0, 50.0)],
            ))]),
            // Unexplained cancellation of 40 units: power(2) reduces ahead,
            // risk_averse keeps ahead at 50 because 60 >= 50.
            MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                40,
                instrument.clone(),
                vec![FeedBookLevel::aggregate(100.0, 60.0)],
                vec![FeedBookLevel::aggregate(101.0, 50.0)],
            ))]),
            // Aggressive sell of 45 units fills power(2) (ahead=40 < 45) but not risk_averse (ahead=50).
            MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
                instrument.clone(),
                TradeUpdate::new(50, Side::Sell, 100.0, 45.0),
            )]),
        ];

        let mut batched_events = [Vec::new(), Vec::new()];
        let mut separate_events = [Vec::new(), Vec::new()];

        for (step, packet) in packets.iter().enumerate() {
            MultiInstrumentOrderBookExchangeSimulator::replay_batch(
                &mut batched,
                |s| s,
                None,
                packet,
            );
            for sim in &mut separate {
                sim.on_market_data_packet(packet);
            }
            if step == 0 {
                let order = SubmitOrderRequest {
                    timestamp: 20,
                    internal_order_id: InternalOrderId::from("ord-1"),
                    actor_id: ActorId::from("Actor:test"),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    order_type: OrderType::Limit,
                    time_in_force: TimeInForce::Gtc,
                    price: 100.0,
                    quantity: 5.0,
                    post_only: true,
                    reference_price: None,
                };
                for sim in batched.iter_mut().chain(separate.iter_mut()) {
                    sim.submit(order.clone()).unwrap();
                }
            }
            for i in 0..2 {
                batched_events[i].extend(batched[i].poll());
                separate_events[i].extend(separate[i].poll());
            }
        }

        assert_eq!(batched_events[0], separate_events[0]);
        assert_eq!(batched_events[1], separate_events[1]);
        // Confirm the two queue models actually produced different fill outcomes.
        let fills = |events: &[OrderEvent]| {
            events
                .iter()
                .filter(|e| matches!(e, OrderEvent::Filled { .. }))
                .count()
        };
        assert_eq!(fills(&batched_events[0]), 1);
        assert_eq!(fills(&batched_events[1]), 0);
    }

    #[test]
    fn replay_batch_keeps_each_cases_fill_on_book_cross() {
        let instrument = InstrumentId::from("BYBIT.BTCUSDTP");
        let sim = |fill| {
            let config = OrderBookExchangeSimulatorConfig::new(0, 0).with_fill_on_book_cross(fill);
            MultiInstrumentOrderBookExchangeSimulator::new([(instrument.clone(), config)]).unwrap()
        };
        let image = |timestamp, bid, ask| {
            MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                timestamp,
                instrument.clone(),
                vec![FeedBookLevel::aggregate(bid, 50.0)],
                vec![FeedBookLevel::aggregate(ask, 50.0)],
            ))])
        };
        let mut batched = vec![sim(true), sim(false), sim(true)];
        let replay = |sims: &mut Vec<_>, packet: &MarketDataPacket| {
            MultiInstrumentOrderBookExchangeSimulator::replay_batch(sims, |s| s, None, packet);
        };
        replay(&mut batched, &image(10, 100.0, 101.0));
        for sim in &mut batched {
            sim.submit(SubmitOrderRequest {
                timestamp: 20,
                internal_order_id: InternalOrderId::from("bid"),
                actor_id: ActorId::from("Actor:test"),
                instrument: instrument.clone(),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 100.0,
                quantity: 5.0,
                post_only: true,
                reference_price: None,
            })
            .unwrap();
        }
        // The ask moves through our bid, with no trade printed.
        replay(&mut batched, &image(30, 99.0, 99.5));
        let fills: Vec<_> = batched
            .iter_mut()
            .map(|sim| {
                sim.poll();
                (
                    sim.fill_count(),
                    sim.book_cross_fills(&instrument).unwrap().count,
                )
            })
            .collect();
        assert_eq!(fills, [(1, 1), (0, 0), (1, 1)]);
    }
}
