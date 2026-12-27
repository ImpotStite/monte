use crate::{
    LatencyTrace, OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig, SimulatedFillLogRecord,
    SimulatedOrderLogRecord, SimulatorClock, SimulatorTimeline, supports_venue_time,
};
use monte_core::{InstrumentId, Timestamp};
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
    simulators: BTreeMap<InstrumentId, OrderBookExchangeSimulator>,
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

    /// First activation or response delivery across instruments on a common clock.
    pub fn next_work_timestamp(&self) -> Option<Timestamp> {
        self.simulators
            .values()
            .filter_map(OrderBookExchangeSimulator::next_work_timestamp)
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
    /// targeting a simulated instrument, restamped onto `timestamp`.
    pub fn on_market_data_packet_at(&mut self, packet: &MarketDataPacket, timestamp: Timestamp) {
        self.advance_to(timestamp);
        for update in packet.updates() {
            if let Some(simulator) = self.simulators.get_mut(update.instrument()) {
                let mut restamped = update.clone();
                restamped.set_timestamp(timestamp);
                simulator.on_market_data_update(&restamped);
            }
        }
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
