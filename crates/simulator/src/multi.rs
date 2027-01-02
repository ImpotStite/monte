use crate::{
    BookCrossFills, LatencyTrace, OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig,
    RewardRanges, RewardSample, SimulatedFillLogRecord, SimulatedOrderLogRecord, SimulatorClock,
    SimulatorTimeline, supports_venue_time,
};
use monte_core::{InstrumentId, Timestamp, execution_book};
use monte_engine::{MarketDataPacket, SourceExchange};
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
    /// By the book each one matches orders against.
    simulators: BTreeMap<InstrumentId, OrderBookExchangeSimulator>,
    /// The book each traded instrument executes against.
    books: BTreeMap<InstrumentId, InstrumentId>,
    gas_limits: BTreeMap<InstrumentId, GasLimits>,
    gas: BTreeMap<InstrumentId, SimulatedGas>,
}

impl MultiInstrumentOrderBookExchangeSimulator {
    pub fn new(
        configs: impl IntoIterator<Item = (InstrumentId, OrderBookExchangeSimulatorConfig)>,
    ) -> Result<Self, ExecutionError> {
        Self::with_books(configs, execution_book)
    }

    /// One simulator per book that `book_of` names, so instruments with the
    /// same book share its liquidity. They must have the same config.
    fn with_books(
        configs: impl IntoIterator<Item = (InstrumentId, OrderBookExchangeSimulatorConfig)>,
        book_of: impl Fn(&InstrumentId) -> InstrumentId,
    ) -> Result<Self, ExecutionError> {
        let mut books = BTreeMap::new();
        let mut by_book = BTreeMap::<_, (OrderBookExchangeSimulatorConfig, Vec<_>)>::new();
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
            let book = book_of(&instrument);
            if books.insert(instrument.clone(), book.clone()).is_some() {
                return Err(ExecutionError::new(format!(
                    "duplicate simulator instrument {instrument}"
                )));
            }
            let (shared, instruments) = by_book.entry(book).or_insert_with(|| (config, Vec::new()));
            if *shared != config {
                return Err(ExecutionError::new(format!(
                    "{instrument} and {} execute against the same book, so they need the same \
                     simulator config",
                    instruments[0]
                )));
            }
            instruments.push(instrument);
        }
        if books.is_empty() {
            return Err(ExecutionError::new(
                "multi-instrument simulator requires at least one instrument",
            ));
        }
        let simulators = by_book
            .into_iter()
            .map(|(book, (config, instruments))| {
                let simulator =
                    OrderBookExchangeSimulator::for_book(book.clone(), instruments, config);
                (book, simulator)
            })
            .collect();
        Ok(Self {
            simulators,
            books,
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
        let simulator = self.sole_simulator_for_mut(instrument, "recorded latency")?;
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
        self.sole_simulator_for_mut(instrument, "maker rewards")?
            .meter_rewards(ranges);
        Ok(self)
    }

    /// `instrument`'s orders at each reward range reached so far.
    pub fn reward_samples(&self, instrument: &InstrumentId) -> &[RewardSample] {
        self.simulator_for(instrument)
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
        self.simulators.values().flat_map(|simulator| {
            simulator
                .traded_instruments()
                .into_iter()
                .map(|instrument| (instrument, simulator.activity(instrument)))
        })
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
            if let Some(simulator) = self.simulators.get_mut(update.instrument()) {
                let mut restamped = update.clone();
                restamped
                    .header
                    .source_received_timestamp_ns
                    .get_or_insert(update.timestamp());
                restamped.set_timestamp(timestamp);
                simulator.on_market_data_update(&restamped);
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
            for simulator in self.simulators.values_mut() {
                simulator.on_market_data_update(update);
            }
        }
    }

    pub fn on_market_data_packet_for_timeline(
        &mut self,
        timeline: SimulatorTimeline,
        packet: &MarketDataPacket,
    ) {
        for update in packet.updates() {
            for simulator in self.simulators.values_mut() {
                if simulator.config().timeline() == timeline {
                    simulator.on_market_data_update(update);
                }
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
        self.simulator_for(instrument)?
            .book_cross_fills_on(instrument)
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
        self.simulator_for(instrument)
            .map_or(observed, |sim| sim.venue_position(instrument, observed))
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

    fn simulator_for_mut(
        &mut self,
        instrument: &InstrumentId,
    ) -> Result<&mut OrderBookExchangeSimulator, ExecutionError> {
        self.books
            .get(instrument)
            .and_then(|book| self.simulators.get_mut(book))
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "no simulator configured for instrument {instrument}"
                ))
            })
    }

    fn simulator_for(&self, instrument: &InstrumentId) -> Option<&OrderBookExchangeSimulator> {
        self.simulators.get(self.books.get(instrument)?)
    }

    /// `instrument`'s simulator, for a `setting` that would apply to every
    /// instrument on its book. Refused if there are others.
    fn sole_simulator_for_mut(
        &mut self,
        instrument: &InstrumentId,
        setting: &str,
    ) -> Result<&mut OrderBookExchangeSimulator, ExecutionError> {
        let simulator = self.simulator_for_mut(instrument)?;
        if simulator.traded_instruments().len() > 1 {
            return Err(ExecutionError::new(format!(
                "{setting} for instrument {instrument} is not supported while other instruments \
                 execute against its book"
            )));
        }
        Ok(simulator)
    }
}

impl ExecutionVenue for MultiInstrumentOrderBookExchangeSimulator {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.simulator_for_mut(&request.instrument)?.submit(request)
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.simulator_for_mut(&request.submit.instrument)?
            .replace(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.simulator_for_mut(&request.instrument)?.cancel(request)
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
    use monte_engine::{BookSnapshot, MarketDataUpdate};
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

    const PT: &str = "BYBIT.PTUSDT";
    const YT: &str = "BYBIT.YTUSDT";
    const BOOK: &str = "BYBIT.MARKET";

    fn on_book(
        instruments: &[&str],
        config: OrderBookExchangeSimulatorConfig,
    ) -> MultiInstrumentOrderBookExchangeSimulator {
        let configs = instruments
            .iter()
            .map(|id| (InstrumentId::from(*id), config));
        MultiInstrumentOrderBookExchangeSimulator::with_books(configs, |_| BOOK.into())
            .unwrap()
            .with_activity()
    }

    fn image(at: Timestamp, book: &str, bid: f64, ask: f64, size: f64) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            at,
            InstrumentId::from(book),
            vec![FeedBookLevel::aggregate(bid, size)],
            vec![FeedBookLevel::aggregate(ask, size)],
        ))])
    }

    fn sell_print(at: Timestamp, book: &str, price: f64, size: f64) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
            InstrumentId::from(book),
            TradeUpdate::new(at, Side::Sell, price, size),
        )])
    }

    fn buy(at: Timestamp, id: &str, instrument: &str, price: f64, size: f64) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: at,
            internal_order_id: id.into(),
            actor_id: ActorId::from("Actor:test"),
            instrument: instrument.into(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price,
            quantity: size,
            post_only: true,
            reference_price: None,
        }
    }

    fn take(
        at: Timestamp,
        id: &str,
        instrument: &str,
        price: f64,
        size: f64,
    ) -> SubmitOrderRequest {
        SubmitOrderRequest {
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            post_only: false,
            ..buy(at, id, instrument, price, size)
        }
    }

    fn cancel(at: Timestamp, id: &str, instrument: &str) -> CancelOrderRequest {
        CancelOrderRequest {
            timestamp: at,
            internal_order_id: id.into(),
            venue_order_id: None,
            actor_id: ActorId::from("Actor:test"),
            instrument: instrument.into(),
            side: Side::Buy,
        }
    }

    /// The quantity each order filled.
    fn filled(events: &[OrderEvent]) -> BTreeMap<String, f64> {
        let mut filled = BTreeMap::new();
        for event in events {
            if let OrderEvent::Filled {
                internal_order_id,
                quantity,
                ..
            } = event
            {
                *filled.entry(internal_order_id.to_string()).or_default() += quantity;
            }
        }
        filled
    }

    #[test]
    fn instruments_on_one_book_take_its_depth_once() {
        let mut sim = on_book(&[PT, YT], OrderBookExchangeSimulatorConfig::new(0, 0));
        sim.on_market_data_packet(&image(10, BOOK, 99.0, 100.0, 50.0));
        sim.submit(take(20, "pt", PT, 100.0, 30.0)).unwrap();
        sim.submit(take(20, "yt", YT, 100.0, 30.0)).unwrap();
        sim.advance_to(30);
        let expected = [("pt".to_owned(), 30.0), ("yt".to_owned(), 20.0)];
        assert_eq!(filled(&sim.poll()), BTreeMap::from(expected));
    }

    #[test]
    fn instruments_on_one_book_share_its_queue_and_keep_their_own_results() {
        let config = OrderBookExchangeSimulatorConfig::new(0, 0);
        let mut sim = on_book(&[PT, YT], config);
        sim.on_market_data_packet(&image(10, BOOK, 99.0, 101.0, 50.0));
        sim.submit(buy(20, "pt", PT, 100.0, 10.0)).unwrap();
        sim.submit(buy(21, "yt", YT, 100.0, 10.0)).unwrap();
        // One print of 15 reaches the older order first.
        sim.on_market_data_packet(&sell_print(30, BOOK, 100.0, 15.0));
        let expected = [("pt".to_owned(), 10.0), ("yt".to_owned(), 5.0)];
        assert_eq!(filled(&sim.poll()), BTreeMap::from(expected));
        // The book then crosses what is left.
        sim.on_market_data_packet(&image(40, BOOK, 98.0, 99.5, 50.0));
        sim.poll();

        let crossed = |id: &str| sim.book_cross_fills(&id.into()).unwrap();
        assert_eq!(crossed(PT), BookCrossFills::default());
        assert_eq!((crossed(YT).count, crossed(YT).quantity), (1, 5.0));
        let activity: Vec<_> = sim
            .activity()
            .map(|(id, log)| (id.to_string(), log.iter().map(|a| a.sequence).collect()))
            .collect();
        // Requests 0 and 1, then the three fills.
        let expected: [(String, Vec<u64>); 2] =
            [(PT.to_owned(), vec![0, 2]), (YT.to_owned(), vec![1, 3, 4])];
        assert_eq!(activity, expected);
    }

    #[test]
    fn an_undelivered_fill_moves_only_its_own_instruments_position() {
        let config = OrderBookExchangeSimulatorConfig::with_latency_model(
            crate::LatencyModel::ConstantVenue {
                request: crate::RequestLatency {
                    alo_submit_ms: 0,
                    non_alo_submit_ms: 0,
                    cancel_ms: 0,
                },
                response_ms: 1,
            },
        );
        let mut sim = on_book(&[PT, YT], config);
        sim.on_market_data_packet(&image(10, BOOK, 99.0, 100.0, 50.0));
        sim.submit(take(20, "yt", YT, 100.0, 30.0)).unwrap();
        sim.advance_to(30);
        assert_eq!(sim.venue_position(&PT.into(), 1.0), 1.0);
        assert_eq!(sim.venue_position(&YT.into(), 1.0), 31.0);
    }

    #[test]
    fn a_lone_instrument_fills_the_same_on_a_book_with_another_name() {
        let config = OrderBookExchangeSimulatorConfig::new(5, 5);
        let run = |mut sim: MultiInstrumentOrderBookExchangeSimulator, book: &str| {
            let mut events = Vec::new();
            sim.on_market_data_packet(&image(10, book, 99.0, 101.0, 50.0));
            sim.submit(buy(20, "a", PT, 99.0, 10.0)).unwrap();
            sim.submit(take(20, "b", PT, 101.0, 60.0)).unwrap();
            for packet in [
                image(10_000_000, book, 99.0, 101.0, 20.0),
                sell_print(20_000_000, book, 99.0, 25.0),
            ] {
                sim.on_market_data_packet(&packet);
                events.extend(sim.poll());
            }
            sim.cancel(cancel(30_000_000, "a", PT)).unwrap();
            sim.on_market_data_packet(&image(40_000_000, book, 98.0, 98.5, 20.0));
            events.extend(sim.poll());
            let activity: Vec<_> = sim
                .activity()
                .map(|(id, log)| (id.clone(), log.to_vec()))
                .collect();
            (events, activity, sim.book_cross_fills(&PT.into()))
        };
        let own = MultiInstrumentOrderBookExchangeSimulator::new([(PT.into(), config)])
            .unwrap()
            .with_activity();
        let (own, linked) = (run(own, PT), run(on_book(&[PT], config), BOOK));
        assert!(!filled(&own.0).is_empty());
        assert_eq!(own, linked);
    }

    #[test]
    fn requests_must_name_an_orders_own_instrument() {
        let mut sim = on_book(&[PT, YT], OrderBookExchangeSimulatorConfig::new(0, 0));
        sim.submit(buy(20, "a", PT, 99.0, 10.0)).unwrap();
        let error = sim.cancel(cancel(30, "a", YT)).unwrap_err().to_string();
        assert!(
            error.contains(&format!("was sent on {PT}, not {YT}")),
            "{error}"
        );
        let replace = ReplaceOrderRequest {
            cancel: cancel(30, "a", YT),
            submit: buy(30, "b", YT, 98.0, 10.0),
        };
        assert!(sim.replace(replace).is_err());
        sim.cancel(cancel(30, "a", PT)).unwrap();
        // The book itself is market data, not something to trade.
        assert!(sim.submit(buy(40, "c", BOOK, 99.0, 10.0)).is_err());
    }

    #[test]
    fn settings_for_a_whole_book_are_refused_when_instruments_share_it() {
        let config = OrderBookExchangeSimulatorConfig::new(0, 0);
        let rewards = on_book(&[PT, YT], config).with_reward_ranges(&PT.into(), Arc::from([]));
        assert!(rewards.is_err());
        assert!(
            on_book(&[PT], config)
                .with_reward_ranges(&PT.into(), Arc::from([]))
                .is_ok()
        );

        let slower = OrderBookExchangeSimulatorConfig::new(1, 0);
        let mixed = MultiInstrumentOrderBookExchangeSimulator::with_books(
            [(PT.into(), config), (YT.into(), slower)],
            |_| BOOK.into(),
        );
        let error = mixed.err().unwrap().to_string();
        assert!(error.contains("execute against the same book"), "{error}");
    }
}
