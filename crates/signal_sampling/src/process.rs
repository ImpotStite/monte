#[cfg(feature = "profiling")]
use crate::profile::SignalSamplingProfile;
use crate::{
    formatting::{CellCache, signal_column},
    lookaheads::{LookaheadInstance, LookaheadKind, LookaheadNode, signal_number},
    sample_output::{ColumnSlot, OutputFormat, TypedCells},
    samplers::SamplerNode,
};
use anyhow::{Result, anyhow, bail};
use monte_config::SignalSamplingConfig;
use monte_core::{InstrumentId, SignalId, Timestamp};
use monte_engine::{
    ClockTick, EventLoopClockConfig, EventLoopHandler, MarketDataEngine, MarketDataEngineCycle,
    MarketDataPacket,
};
use monte_feed::Feed;
use monte_signals::{SignalNotification, SignalSnapshot, ValueType};
#[cfg(feature = "profiling")]
use std::time::Instant;
use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque},
};

#[path = "output.rs"]
mod output;
pub(crate) use output::SampleSink;

pub(crate) struct SampleTableHandler<'a, 'w> {
    pub(crate) market_data: &'a mut MarketDataEngine,
    pub(crate) signal_sampling: &'a mut SignalSamplingProcess,
    pub(crate) writer: Option<&'w mut dyn SampleSink>,
}

impl EventLoopHandler for SampleTableHandler<'_, '_> {
    type Error = anyhow::Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        self.signal_sampling.on_clock_tick(tick, self.market_data);
        self.write_ready_rows()
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        let packet_timestamp = packet.timestamp();
        self.signal_sampling
            .fulfill_time_lookaheads_before(packet_timestamp, self.market_data);
        apply_packet_to_sampling(packet, self.market_data, self.signal_sampling);
        finish_packet_sampling(packet_timestamp, self.market_data, self.signal_sampling);
        self.write_ready_rows()
    }
}

pub(crate) fn sampling_event_loop_clock_config(
    config: &SignalSamplingConfig,
    start_ns: Timestamp,
) -> Result<EventLoopClockConfig> {
    let mut clock_config = EventLoopClockConfig::from_signal_configs(&config.signals)?;
    for (sampler_index, sampler_config) in config.samplers.iter().enumerate() {
        let sampler = SamplerNode::from_config(sampler_config)?;
        if let Some(interval_ns) = sampler.clock_interval_ns() {
            clock_config =
                clock_config.with_timer_clock(sampler_index, interval_ns, Some(start_ns))?;
        }
    }
    Ok(clock_config)
}
pub(crate) fn apply_packet_to_sampling(
    packet: MarketDataPacket,
    market_data: &mut MarketDataEngine,
    signal_sampling: &mut SignalSamplingProcess,
) {
    #[cfg(feature = "profiling")]
    let packet_start = signal_sampling.profile.enabled().then(Instant::now);
    let mut cycles = std::mem::take(&mut signal_sampling.cycles_buf);
    // The BBO each cycle left, read as the cycle is made: a later step of the
    // same update can change the book again.
    let mut cycle_bbos = std::mem::take(&mut signal_sampling.cycle_bbos_buf);
    for update in packet.into_updates() {
        market_data.recycle_cycles(&mut cycles);
        cycle_bbos.clear();
        #[cfg(feature = "profiling")]
        let market_data_start = signal_sampling.profile.enabled().then(Instant::now);
        market_data.on_update_observing(update, &mut cycles, &mut |feed| {
            cycle_bbos.push(SampleBbo::of(feed));
        });
        #[cfg(feature = "profiling")]
        {
            if let Some(market_data_start) = market_data_start {
                signal_sampling
                    .profile
                    .market_data_update
                    .record(market_data_start.elapsed());
            }
            signal_sampling.profile.cycles_seen += cycles.len() as u64;
        }
        #[cfg(feature = "profiling")]
        let sampling_start = signal_sampling.profile.enabled().then(Instant::now);
        signal_sampling.on_market_data_update(&cycles, &cycle_bbos, market_data);
        #[cfg(feature = "profiling")]
        if let Some(sampling_start) = sampling_start {
            signal_sampling
                .profile
                .sampling_update
                .record(sampling_start.elapsed());
        }
    }
    market_data.recycle_cycles(&mut cycles);
    cycle_bbos.clear();
    signal_sampling.cycles_buf = cycles;
    signal_sampling.cycle_bbos_buf = cycle_bbos;
    #[cfg(feature = "profiling")]
    if let Some(packet_start) = packet_start {
        signal_sampling
            .profile
            .packet_apply
            .record(packet_start.elapsed());
    }
}

pub(crate) fn finish_packet_sampling(
    packet_timestamp: Timestamp,
    market_data: &mut MarketDataEngine,
    signal_sampling: &mut SignalSamplingProcess,
) {
    run_before_end_of_packet_sampling(market_data, signal_sampling);

    #[cfg(feature = "profiling")]
    let end_start = signal_sampling.profile.enabled().then(Instant::now);
    signal_sampling.on_end_of_packet(packet_timestamp, market_data);
    #[cfg(feature = "profiling")]
    if let Some(end_start) = end_start {
        signal_sampling
            .profile
            .end_of_packet
            .record(end_start.elapsed());
    }

    run_after_packet_sampling(market_data, signal_sampling);
}

pub(crate) fn run_before_end_of_packet_sampling(
    market_data: &mut MarketDataEngine,
    signal_sampling: &mut SignalSamplingProcess,
) {
    let mut notifications = std::mem::take(&mut signal_sampling.notifications_buf);
    notifications.clear();
    #[cfg(feature = "profiling")]
    let before_start = signal_sampling.profile.enabled().then(Instant::now);
    market_data.on_before_end_of_packet_into(&mut notifications);
    #[cfg(feature = "profiling")]
    if let Some(before_start) = before_start {
        signal_sampling
            .profile
            .before_end_packet
            .record(before_start.elapsed());
    }

    #[cfg(feature = "profiling")]
    let sampling_before_start = signal_sampling.profile.enabled().then(Instant::now);
    signal_sampling.on_market_data_before_end_of_packet(&notifications, market_data);
    #[cfg(feature = "profiling")]
    if let Some(sampling_before_start) = sampling_before_start {
        signal_sampling
            .profile
            .sampling_before_end_packet
            .record(sampling_before_start.elapsed());
    }
    notifications.clear();
    signal_sampling.notifications_buf = notifications;
}

pub(crate) fn run_after_packet_sampling(
    market_data: &mut MarketDataEngine,
    signal_sampling: &mut SignalSamplingProcess,
) {
    let mut notifications = std::mem::take(&mut signal_sampling.notifications_buf);
    notifications.clear();
    #[cfg(feature = "profiling")]
    let after_start = signal_sampling.profile.enabled().then(Instant::now);
    market_data.on_after_packet_into(&mut notifications);
    #[cfg(feature = "profiling")]
    if let Some(after_start) = after_start {
        signal_sampling
            .profile
            .after_packet
            .record(after_start.elapsed());
    }

    #[cfg(feature = "profiling")]
    let sampling_after_start = signal_sampling.profile.enabled().then(Instant::now);
    signal_sampling.on_market_data_after_packet(&notifications, market_data);
    #[cfg(feature = "profiling")]
    if let Some(sampling_after_start) = sampling_after_start {
        signal_sampling
            .profile
            .sampling_after_packet
            .record(sampling_after_start.elapsed());
    }
    notifications.clear();
    signal_sampling.notifications_buf = notifications;
}

pub(crate) fn run_after_packet_sampling_with_notifications(
    market_data: &mut MarketDataEngine,
    signal_sampling: &mut SignalSamplingProcess,
    mut notifications: Vec<SignalNotification>,
) {
    #[cfg(feature = "profiling")]
    let after_start = signal_sampling.profile.enabled().then(Instant::now);
    market_data.on_after_packet_into(&mut notifications);
    #[cfg(feature = "profiling")]
    if let Some(after_start) = after_start {
        signal_sampling
            .profile
            .after_packet
            .record(after_start.elapsed());
    }

    #[cfg(feature = "profiling")]
    let sampling_after_start = signal_sampling.profile.enabled().then(Instant::now);
    signal_sampling.on_market_data_after_packet(&notifications, market_data);
    #[cfg(feature = "profiling")]
    if let Some(sampling_after_start) = sampling_after_start {
        signal_sampling
            .profile
            .sampling_after_packet
            .record(sampling_after_start.elapsed());
    }
}

struct PendingTimeLookahead {
    target_ns: Timestamp,
    row_index: usize,
}

pub(crate) struct SignalSamplingProcess {
    start_ns: Timestamp,
    end_ns: Timestamp,
    samplers: Vec<SamplerNode>,
    lookaheads: Vec<LookaheadNode>,
    /// One queue per time lookahead, ordered by target even when replay
    /// delivers packets with decreasing timestamps.
    time_lookahead_queues: Vec<VecDeque<PendingTimeLookahead>>,
    trade_count_lookaheads: EventClockLookaheadState,
    bbo_price_change_lookaheads: EventClockLookaheadState,
    bbo_quantity_change_lookaheads: EventClockLookaheadState,
    volume_lookaheads: VolumeLookaheadState,
    signal_lookaheads: SignalLookaheadState,
    has_time_lookaheads: bool,
    has_trade_count_lookaheads: bool,
    has_bbo_price_change_lookaheads: bool,
    has_bbo_quantity_change_lookaheads: bool,
    has_volume_lookaheads: bool,
    has_signal_lookaheads: bool,
    bbo_by_instrument: BTreeMap<InstrumentId, SampleBbo>,
    packet_bbo_price_change_instruments: BTreeSet<InstrumentId>,
    packet_bbo_quantity_change_instruments: BTreeSet<InstrumentId>,
    packet_dirty_signals: BTreeSet<SignalId>,
    signal_ids: Vec<SignalId>,
    signal_indices: Option<Vec<usize>>,
    /// The longest CSV row buffer so far, to size the next row's string.
    csv_row_capacity: usize,
    /// One per output Signal, in `signal_indices` order.
    cell_caches: Vec<CellCache>,
    cached_signals: String,
    cached_numbers: bool,
    /// Each lookahead's Signal index, `None` if the graph lacks it, and its
    /// cell cache, in `lookaheads` order.
    lookahead_signal_indices: Vec<Option<usize>>,
    lookahead_cell_caches: Vec<CellCache>,
    columns: Vec<String>,
    /// The type and `npy` slot of each of `columns`. Timestamps and sampler flags
    /// count as numbers.
    column_types: Vec<ValueType>,
    column_slots: Vec<ColumnSlot>,
    rows: VecDeque<SampleRow>,
    // A short burst can release several rows together. Bound the pool so a
    // long lookahead cannot keep the entire drained queue alive.
    spare_rows: Vec<SampleRow>,
    // Lookahead instances use absolute row indices even after the queue drains.
    first_row_index: usize,
    header_written: bool,
    output_format: OutputFormat,
    /// The first Signal value `npy` output cannot hold, which fails the run at
    /// its next write.
    cell_error: Option<String>,
    cycles_buf: Vec<MarketDataEngineCycle>,
    cycle_bbos_buf: Vec<SampleBbo>,
    notifications_buf: Vec<SignalNotification>,
    sampler_fired_buf: Vec<bool>,
    #[cfg(feature = "profiling")]
    pub(crate) profile: SignalSamplingProfile,
}

pub(crate) struct SampleRow {
    cells: RowCells,
    pending_lookaheads: usize,
}

/// A row's cells, in the form its [`OutputFormat`] writes.
enum RowCells {
    Csv(CsvCells),
    Typed(TypedCells),
}

struct CsvCells {
    /// Timestamp, sampler flags and output Signals are known at sample time.
    csv_buffer: String,
    // Resolved cells follow the prefix in the same buffer, in fulfillment
    // order. Ranges put them back in column order at write time.
    prefix_len: usize,
    lookahead_values: Vec<std::ops::Range<usize>>,
}

/// [`TypedCells::set`], keeping the first failure in `error`.
fn set_cell(
    cells: &mut TypedCells,
    slot: ColumnSlot,
    snapshot: Option<&SignalSnapshot>,
    column: &str,
    error: &mut Option<String>,
) {
    if let Err(reason) = cells.set(slot, snapshot) {
        error.get_or_insert_with(|| format!("npy output cannot hold column {column}: {reason}"));
    }
}

/// A book's best bid and ask, each as `(price, quantity)`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SampleBbo {
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
}

impl SampleBbo {
    pub(crate) fn of(feed: &Feed) -> Self {
        Self {
            bid: feed.best_bid().map(|level| (level.price, level.quantity)),
            ask: feed.best_ask().map(|level| (level.price, level.quantity)),
        }
    }

    pub(crate) fn same_prices(&self, other: &Self) -> bool {
        self.bid.map(|(price, _)| price) == other.bid.map(|(price, _)| price)
            && self.ask.map(|(price, _)| price) == other.ask.map(|(price, _)| price)
    }

    pub(crate) fn has_level(&self) -> bool {
        self.bid.is_some() || self.ask.is_some()
    }
}

/// Pending event-clock lookaheads, one FIFO queue per instrument and length.
///
/// An instance's target is the instrument's clock when it was pushed plus its
/// length, and the clock never goes back, so each queue's targets are already
/// in order: pushing appends and fulfilling pops from the front. A single
/// sorted queue per instrument would instead shift every pending instance on
/// each push and fulfillment, which dominated runs where a slow clock leaves
/// many instances pending.
#[derive(Default)]
struct EventClockLookaheadState {
    instruments: BTreeMap<InstrumentId, EventClockQueues>,
}

#[derive(Default)]
struct EventClockQueues {
    clock: u64,
    /// `(length, instances)`, one entry per distinct length.
    by_length: Vec<(u64, VecDeque<LookaheadInstance>)>,
}

impl EventClockLookaheadState {
    pub(crate) fn push(&mut self, instrument: InstrumentId, mut instance: LookaheadInstance) {
        let queues = self.instruments.entry(instrument).or_default();
        let length = instance
            .event_clock_target()
            .expect("event-clock lookahead instance has target");
        instance.activate_event_clock(queues.clock);
        let queue = match queues
            .by_length
            .iter()
            .position(|(existing, _)| *existing == length)
        {
            Some(index) => &mut queues.by_length[index].1,
            None => {
                queues.by_length.push((length, VecDeque::new()));
                &mut queues.by_length.last_mut().expect("just pushed").1
            }
        };
        debug_assert!(
            queue
                .back()
                .is_none_or(|last| { last.event_clock_target() <= instance.event_clock_target() })
        );
        queue.push_back(instance);
    }

    pub(crate) fn advance(&mut self, instrument: InstrumentId) -> Vec<LookaheadInstance> {
        let queues = self.instruments.entry(instrument).or_default();
        queues.clock = queues.clock.saturating_add(1);
        let current = queues.clock;
        let mut fulfilled = Vec::new();
        for (_, queue) in &mut queues.by_length {
            while queue.front().is_some_and(|instance| {
                instance
                    .event_clock_target()
                    .expect("event-clock queue contains event-clock instances")
                    <= current
            }) {
                fulfilled.push(queue.pop_front().expect("front exists"));
            }
        }
        fulfilled
    }
}

/// Pending volume lookaheads, one FIFO queue per instrument and threshold.
///
/// Trade sizes are non-negative so cumulative volume is monotonic; for a fixed
/// threshold `volume`, target cumulative volumes arrive in non-decreasing
/// order, so pushing appends and fulfilling pops from the front in O(1).
#[derive(Default)]
struct VolumeLookaheadState {
    instruments: BTreeMap<InstrumentId, VolumeQueues>,
}

#[derive(Default)]
struct VolumeQueues {
    cumulative_volume: f64,
    /// `(threshold_bits, (target_volume, instance) queue)`.
    by_threshold: Vec<(u64, VecDeque<(f64, LookaheadInstance)>)>,
}

impl VolumeLookaheadState {
    pub(crate) fn push(&mut self, instrument: InstrumentId, instance: LookaheadInstance) {
        let queues = self.instruments.entry(instrument).or_default();
        let threshold = instance
            .volume_threshold()
            .expect("volume lookahead instance has threshold");
        let target = queues.cumulative_volume + threshold;
        let threshold_bits = threshold.to_bits();
        let queue = match queues
            .by_threshold
            .iter()
            .position(|(existing, _)| *existing == threshold_bits)
        {
            Some(index) => &mut queues.by_threshold[index].1,
            None => {
                queues.by_threshold.push((threshold_bits, VecDeque::new()));
                &mut queues.by_threshold.last_mut().expect("just pushed").1
            }
        };
        queue.push_back((target, instance));
    }

    pub(crate) fn advance(
        &mut self,
        instrument: &InstrumentId,
        quantity: f64,
    ) -> Vec<LookaheadInstance> {
        let Some(queues) = self.instruments.get_mut(instrument) else {
            return Vec::new();
        };
        if !(quantity.is_finite() && quantity > 0.0) {
            return Vec::new();
        }
        if queues
            .by_threshold
            .iter()
            .all(|(_, queue)| queue.is_empty())
        {
            queues.cumulative_volume = 0.0;
            return Vec::new();
        }
        queues.cumulative_volume += quantity;
        let current = queues.cumulative_volume;
        let mut fulfilled = Vec::new();
        let mut any_pending = false;
        let mut min_threshold = f64::INFINITY;
        for (threshold_bits, queue) in &mut queues.by_threshold {
            while queue.front().is_some_and(|(target, _)| current >= *target) {
                fulfilled.push(queue.pop_front().expect("front exists").1);
            }
            any_pending |= !queue.is_empty();
            min_threshold = min_threshold.min(f64::from_bits(*threshold_bits));
        }
        if !any_pending {
            queues.cumulative_volume = 0.0;
        } else if queues.cumulative_volume.is_finite()
            && queues.cumulative_volume >= min_threshold * 1e6
        {
            let offset = queues.cumulative_volume;
            queues.cumulative_volume = 0.0;
            for (_, queue) in &mut queues.by_threshold {
                for (target, _) in queue.iter_mut() {
                    *target -= offset;
                }
            }
        }
        fulfilled
    }
}

struct PendingSignalLookahead {
    target: f64,
    instance: LookaheadInstance,
}

impl PartialEq for PendingSignalLookahead {
    fn eq(&self, other: &Self) -> bool {
        self.target.total_cmp(&other.target) == Ordering::Equal
            && self.instance.row_index == other.instance.row_index
            && self.instance.lookahead_index == other.instance.lookahead_index
    }
}

impl Eq for PendingSignalLookahead {}

impl PartialOrd for PendingSignalLookahead {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PendingSignalLookahead {
    fn cmp(&self, other: &Self) -> Ordering {
        self.target
            .total_cmp(&other.target)
            .then_with(|| self.instance.row_index.cmp(&other.instance.row_index))
            .then_with(|| {
                self.instance
                    .lookahead_index
                    .cmp(&other.instance.lookahead_index)
            })
    }
}

/// Pending signal lookaheads, one min-heap per clock signal ordered by target.
#[derive(Default)]
struct SignalLookaheadState {
    by_clock_signal: BTreeMap<SignalId, BinaryHeap<Reverse<PendingSignalLookahead>>>,
}

impl SignalLookaheadState {
    pub(crate) fn is_empty(&self) -> bool {
        self.by_clock_signal.is_empty()
    }

    pub(crate) fn push(&mut self, clock_signal: SignalId, instance: LookaheadInstance) {
        let target = instance
            .signal_target()
            .expect("signal lookahead instance has target");
        if target.is_nan() {
            return;
        }
        self.by_clock_signal
            .entry(clock_signal)
            .or_default()
            .push(Reverse(PendingSignalLookahead { target, instance }));
    }

    pub(crate) fn advance_with(
        &mut self,
        clock_signal: &SignalId,
        current_fn: impl FnOnce() -> Option<f64>,
    ) -> Vec<LookaheadInstance> {
        let Some(heap) = self.by_clock_signal.get_mut(clock_signal) else {
            return Vec::new();
        };
        let Some(current) = current_fn() else {
            return Vec::new();
        };
        let mut fulfilled = Vec::new();
        while heap.peek().is_some_and(|entry| current >= entry.0.target) {
            fulfilled.push(heap.pop().expect("peeked entry exists").0.instance);
        }
        if heap.is_empty() {
            self.by_clock_signal.remove(clock_signal);
        }
        fulfilled
    }
}

impl SignalSamplingProcess {
    pub(crate) fn new(
        config: &SignalSamplingConfig,
        start_ns: Timestamp,
        end_ns: Timestamp,
    ) -> Result<Self> {
        let samplers = config
            .samplers
            .iter()
            .map(SamplerNode::from_config)
            .collect::<Result<Vec<_>>>()?;
        if samplers.is_empty() {
            bail!("signal sampling requires at least one sampler");
        }

        let signals_by_id = config
            .signals
            .iter()
            .map(|signal| {
                let id = signal
                    .id
                    .clone()
                    .ok_or_else(|| anyhow!("validated signal missing id"))?;
                Ok((id, signal))
            })
            .collect::<Result<std::collections::BTreeMap<_, _>>>()?;
        let signal_ids = config.output_signals.clone();
        let lookaheads = config
            .lookaheads
            .iter()
            .map(LookaheadNode::from_config)
            .collect::<Result<Vec<_>>>()?;
        let time_lookahead_queues = (0..lookaheads.len()).map(|_| VecDeque::new()).collect();
        let has_time_lookaheads = lookaheads
            .iter()
            .any(|lookahead| lookahead.kind() == LookaheadKind::Time);
        let has_trade_count_lookaheads = lookaheads
            .iter()
            .any(|lookahead| lookahead.kind() == LookaheadKind::TradeCount);
        let has_bbo_price_change_lookaheads = lookaheads
            .iter()
            .any(|lookahead| lookahead.kind() == LookaheadKind::BboPriceChange);
        let has_bbo_quantity_change_lookaheads = lookaheads
            .iter()
            .any(|lookahead| lookahead.kind() == LookaheadKind::BboQuantityChange);
        let has_volume_lookaheads = lookaheads
            .iter()
            .any(|lookahead| lookahead.kind() == LookaheadKind::Volume);
        let has_signal_lookaheads = lookaheads
            .iter()
            .any(|lookahead| lookahead.kind() == LookaheadKind::Signal);
        let mut columns = vec!["timestamp".to_owned()];
        columns.extend(samplers.iter().map(|sampler| sampler.id.clone()));
        for id in &signal_ids {
            let signal = signals_by_id
                .get(id)
                .ok_or_else(|| anyhow!("output signal {id} is not defined"))?;
            columns.push(signal_column(signal));
        }
        columns.extend(lookaheads.iter().map(|lookahead| lookahead.id.clone()));

        let sampler_count = samplers.len();
        let output_format = OutputFormat::from_config(config)?;
        Ok(Self {
            start_ns,
            end_ns,
            samplers,
            lookaheads,
            time_lookahead_queues,
            trade_count_lookaheads: EventClockLookaheadState::default(),
            bbo_price_change_lookaheads: EventClockLookaheadState::default(),
            bbo_quantity_change_lookaheads: EventClockLookaheadState::default(),
            volume_lookaheads: VolumeLookaheadState::default(),
            signal_lookaheads: SignalLookaheadState::default(),
            has_time_lookaheads,
            has_trade_count_lookaheads,
            has_bbo_price_change_lookaheads,
            has_bbo_quantity_change_lookaheads,
            has_volume_lookaheads,
            has_signal_lookaheads,
            bbo_by_instrument: BTreeMap::new(),
            packet_bbo_price_change_instruments: BTreeSet::new(),
            packet_bbo_quantity_change_instruments: BTreeSet::new(),
            packet_dirty_signals: BTreeSet::new(),
            signal_ids,
            signal_indices: None,
            csv_row_capacity: 0,
            cached_signals: String::new(),
            cached_numbers: false,
            cell_caches: Vec::new(),
            lookahead_signal_indices: Vec::new(),
            lookahead_cell_caches: Vec::new(),
            column_types: vec![ValueType::Number; columns.len()],
            column_slots: Vec::new(),
            columns,
            rows: VecDeque::new(),
            spare_rows: Vec::new(),
            first_row_index: 0,
            header_written: false,
            output_format,
            cell_error: None,
            cycles_buf: Vec::with_capacity(2),
            cycle_bbos_buf: Vec::with_capacity(2),
            notifications_buf: Vec::new(),
            sampler_fired_buf: vec![false; sampler_count],
            #[cfg(feature = "profiling")]
            profile: SignalSamplingProfile::default(),
        })
    }

    #[cfg(feature = "profiling")]
    pub(crate) fn set_profiling_enabled(&mut self, enabled: bool) {
        self.profile.set_enabled(enabled);
    }

    /// The signals whose notifications sampling reads. Every other signal's
    /// value is read from its snapshot when a row is written.
    pub(crate) fn notification_signals(&self) -> impl Iterator<Item = &SignalId> {
        let clocks = self
            .lookaheads
            .iter()
            .filter_map(LookaheadNode::clock_signal);
        let impulses = self
            .samplers
            .iter()
            .filter_map(SamplerNode::notification_signal);
        clocks.chain(impulses)
    }

    pub(crate) fn resolve_signal_indices(&mut self, engine: &MarketDataEngine) -> Result<()> {
        let signal_indices = self
            .signal_ids
            .iter()
            .map(|id| {
                engine
                    .signal_index(id)
                    .ok_or_else(|| anyhow!("output signal {id} is not defined"))
            })
            .collect::<Result<Vec<_>>>()?;
        self.cell_caches = signal_indices
            .iter()
            .map(|_| CellCache::default())
            .collect();
        // A lookahead of a Signal the graph lacks writes blank cells.
        self.lookahead_signal_indices = self
            .lookaheads
            .iter()
            .map(|lookahead| engine.signal_index(lookahead.signal()))
            .collect();
        self.lookahead_cell_caches = self
            .lookaheads
            .iter()
            .map(|_| CellCache::default())
            .collect();
        let signals = signal_indices
            .iter()
            .copied()
            .map(Some)
            .chain(self.lookahead_signal_indices.iter().copied());
        let first_signal = 1 + self.samplers.len();
        for (column_type, index) in self.column_types[first_signal..].iter_mut().zip(signals) {
            *column_type = index
                .and_then(|index| engine.signal_value_type_by_index(index))
                .unwrap_or_default();
        }
        // The timestamp is not a cell.
        self.column_slots = ColumnSlot::assign(&self.column_types[1..]);
        self.signal_indices = Some(signal_indices);
        Ok(())
    }

    /// `cycle_bbos` holds the BBO each of `cycles` left, in the same order.
    pub(crate) fn on_market_data_update(
        &mut self,
        cycles: &[MarketDataEngineCycle],
        cycle_bbos: &[SampleBbo],
        engine: &MarketDataEngine,
    ) {
        debug_assert_eq!(cycles.len(), cycle_bbos.len());
        let Some(first_cycle) = cycles.first() else {
            return;
        };
        let timestamp_ns = first_cycle.timestamp();
        if self.has_signal_lookaheads {
            self.record_cycle_signal_notifications(cycles);
        }
        #[cfg(feature = "profiling")]
        let lookahead_start = self.profile.enabled().then(Instant::now);
        self.fulfill_event_clock_lookaheads(cycles, cycle_bbos, engine);
        #[cfg(feature = "profiling")]
        if let Some(lookahead_start) = lookahead_start {
            self.profile
                .event_clock_lookaheads
                .record(lookahead_start.elapsed());
        }
        if timestamp_ns < self.start_ns || timestamp_ns >= self.end_ns {
            #[cfg(feature = "profiling")]
            let sampler_start = self.profile.enabled().then(Instant::now);
            for (cycle, bbo) in cycles.iter().zip(cycle_bbos) {
                for sampler in &mut self.samplers {
                    sampler.on_market_data_cycle(cycle, bbo);
                }
            }
            #[cfg(feature = "profiling")]
            if let Some(sampler_start) = sampler_start {
                self.profile.sampler_cycle.record(sampler_start.elapsed());
            }
            return;
        }

        self.sampler_fired_buf.fill(false);
        let mut any_fired = false;
        #[cfg(feature = "profiling")]
        let sampler_start = self.profile.enabled().then(Instant::now);
        for (cycle, bbo) in cycles.iter().zip(cycle_bbos) {
            for (fired, sampler) in self.sampler_fired_buf.iter_mut().zip(&mut self.samplers) {
                let did_fire = sampler.on_market_data_cycle(cycle, bbo);
                *fired |= did_fire;
                any_fired |= did_fire;
            }
        }
        #[cfg(feature = "profiling")]
        if let Some(sampler_start) = sampler_start {
            self.profile.sampler_cycle.record(sampler_start.elapsed());
        }
        if any_fired {
            self.append_row(timestamp_ns, engine);
        }
    }

    pub(crate) fn on_end_of_packet(&mut self, timestamp_ns: Timestamp, engine: &MarketDataEngine) {
        let mut sampler_fired = std::mem::take(&mut self.sampler_fired_buf);
        sampler_fired.fill(false);
        self.update_end_of_packet_samplers(&mut sampler_fired, engine);
        let should_append = timestamp_ns >= self.start_ns
            && timestamp_ns < self.end_ns
            && sampler_fired.iter().any(|fired| *fired);
        self.sampler_fired_buf = sampler_fired;
        if should_append {
            self.append_row(timestamp_ns, engine);
        }
    }

    pub(crate) fn update_end_of_packet_samplers(
        &mut self,
        sampler_fired: &mut [bool],
        engine: &MarketDataEngine,
    ) {
        if self.has_signal_lookaheads {
            #[cfg(feature = "profiling")]
            let lookahead_start = self.profile.enabled().then(Instant::now);
            self.fulfill_signal_lookaheads(engine);
            #[cfg(feature = "profiling")]
            if let Some(lookahead_start) = lookahead_start {
                self.profile
                    .signal_lookaheads
                    .record(lookahead_start.elapsed());
            }
        }
        #[cfg(feature = "profiling")]
        let sampler_start = self.profile.enabled().then(Instant::now);
        for (fired, sampler) in sampler_fired.iter_mut().zip(&mut self.samplers) {
            *fired |= sampler.on_end_of_packet(engine);
        }
        #[cfg(feature = "profiling")]
        if let Some(sampler_start) = sampler_start {
            self.profile
                .sampler_end_of_packet
                .record(sampler_start.elapsed());
        }
    }

    pub(crate) fn on_market_data_before_end_of_packet(
        &mut self,
        notifications: &[SignalNotification],
        engine: &MarketDataEngine,
    ) {
        if !self.has_signal_lookaheads {
            return;
        }
        self.record_signal_notifications(notifications);
        #[cfg(feature = "profiling")]
        let lookahead_start = self.profile.enabled().then(Instant::now);
        self.fulfill_signal_lookaheads(engine);
        #[cfg(feature = "profiling")]
        if let Some(lookahead_start) = lookahead_start {
            self.profile
                .signal_lookaheads
                .record(lookahead_start.elapsed());
        }
    }

    pub(crate) fn on_market_data_after_packet(
        &mut self,
        notifications: &[SignalNotification],
        engine: &MarketDataEngine,
    ) {
        if self.has_signal_lookaheads {
            self.record_signal_notifications(notifications);
            #[cfg(feature = "profiling")]
            let lookahead_start = self.profile.enabled().then(Instant::now);
            self.fulfill_signal_lookaheads(engine);
            #[cfg(feature = "profiling")]
            if let Some(lookahead_start) = lookahead_start {
                self.profile
                    .signal_lookaheads
                    .record(lookahead_start.elapsed());
            }
        }
        self.packet_dirty_signals.clear();
        self.packet_bbo_price_change_instruments.clear();
        self.packet_bbo_quantity_change_instruments.clear();
    }

    pub(crate) fn on_clock_tick(&mut self, tick: ClockTick, engine: &mut MarketDataEngine) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);

        self.fulfill_time_lookaheads_before(tick.timestamp_ns, engine);

        let mut sampler_fired = std::mem::take(&mut self.sampler_fired_buf);
        sampler_fired.fill(false);
        for &sampler_index in &tick.timer_tokens {
            if let Some(fired) = sampler_fired.get_mut(sampler_index) {
                *fired = true;
            }
        }
        if tick.has_time_clock() {
            let notifications =
                engine.on_time_clock(tick.timestamp_ns, &tick.time_clock_intervals_ns);
            if self.has_signal_lookaheads {
                self.record_signal_notifications(&notifications);
            }
            run_before_end_of_packet_sampling(engine, self);
            self.update_end_of_packet_samplers(&mut sampler_fired, engine);
        } else {
            // A sampler-only tick advances `now_ns`, and the signals that
            // follow it update before the row is sampled, so the sampler sees
            // them last. It is not a packet: no end-of-packet or after-packet
            // phase runs, and its changes stay out of the packet dirty set.
            engine.set_now_ns(tick.timestamp_ns);
        }
        self.sampler_fired_buf = sampler_fired;
        if tick.timestamp_ns >= self.start_ns
            && tick.timestamp_ns < self.end_ns
            && self.sampler_fired_buf.iter().any(|fired| *fired)
        {
            self.append_sample(tick.timestamp_ns, engine, true);
        }
        if tick.has_time_clock() {
            let cleanup_notifications = engine.on_time_clock_cleanup();
            run_after_packet_sampling_with_notifications(engine, self, cleanup_notifications);
        }
        self.fulfill_time_lookaheads_at(tick.timestamp_ns, engine);

        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.clock_samples.record(start.elapsed());
        }
    }

    /// The `EndSampler` row: one row at `end_ts`, after every packet and
    /// clock tick before it. Like a sampler-only clock tick, it advances
    /// `now_ns` first, so signals that follow it read `end_ts`.
    pub(crate) fn sample_end(&mut self, engine: &mut MarketDataEngine) {
        for (fired, sampler) in self.sampler_fired_buf.iter_mut().zip(&self.samplers) {
            *fired = sampler.is_end();
        }
        if !self.sampler_fired_buf.iter().any(|fired| *fired) {
            return;
        }
        engine.set_now_ns(self.end_ns);
        self.append_row(self.end_ns, engine);
    }

    pub(crate) fn fulfill_time_lookaheads_before(
        &mut self,
        timestamp_ns: Timestamp,
        engine: &MarketDataEngine,
    ) {
        self.fulfill_time_lookaheads_until(timestamp_ns, false, engine);
    }

    pub(crate) fn fulfill_time_lookaheads_at(
        &mut self,
        timestamp_ns: Timestamp,
        engine: &MarketDataEngine,
    ) {
        self.fulfill_time_lookaheads_until(timestamp_ns, true, engine);
    }

    pub(crate) fn fulfill_remaining_time_lookaheads(&mut self, engine: &MarketDataEngine) {
        self.fulfill_time_lookaheads_until(self.end_ns, false, engine);
    }

    pub(crate) fn fulfill_time_lookaheads_until(
        &mut self,
        cutoff_ns: Timestamp,
        include_cutoff: bool,
        engine: &MarketDataEngine,
    ) {
        if !self.has_time_lookaheads {
            return;
        }
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        let is_due = |target_ns: Timestamp| {
            if include_cutoff {
                target_ns <= cutoff_ns
            } else {
                target_ns < cutoff_ns
            }
        };
        // Every instance fulfilled here reads the same engine state, so the
        // order across queues does not matter.
        for lookahead_index in 0..self.time_lookahead_queues.len() {
            while let Some(pending) = self.time_lookahead_queues[lookahead_index]
                .pop_front_if(|pending| is_due(pending.target_ns))
            {
                self.fulfill_lookahead(pending.row_index, lookahead_index, engine);
            }
        }
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.time_lookaheads.record(start.elapsed());
        }
    }

    pub(crate) fn fulfill_event_clock_lookaheads(
        &mut self,
        cycles: &[MarketDataEngineCycle],
        cycle_bbos: &[SampleBbo],
        engine: &MarketDataEngine,
    ) {
        if !self.has_trade_count_lookaheads
            && !self.has_bbo_price_change_lookaheads
            && !self.has_bbo_quantity_change_lookaheads
            && !self.has_volume_lookaheads
        {
            return;
        }
        for (cycle, bbo) in cycles.iter().zip(cycle_bbos) {
            self.fulfill_trade_count_lookaheads(cycle, engine);
            self.fulfill_bbo_change_lookaheads(cycle, bbo, engine);
            self.fulfill_volume_lookaheads(cycle, engine);
        }
    }

    pub(crate) fn fulfill_trade_count_lookaheads(
        &mut self,
        cycle: &MarketDataEngineCycle,
        engine: &MarketDataEngine,
    ) {
        if !self.has_trade_count_lookaheads {
            return;
        }
        let MarketDataEngineCycle::Trade { update, .. } = cycle else {
            return;
        };
        let fulfilled = self
            .trade_count_lookaheads
            .advance(update.instrument.clone());
        self.fulfill_lookaheads(fulfilled, engine);
    }

    pub(crate) fn fulfill_bbo_change_lookaheads(
        &mut self,
        cycle: &MarketDataEngineCycle,
        bbo: &SampleBbo,
        engine: &MarketDataEngine,
    ) {
        if !self.has_bbo_price_change_lookaheads && !self.has_bbo_quantity_change_lookaheads {
            return;
        }
        // A synthetic cycle, the book a trade has cleaned, counts like any
        // other: the BBO it leaves is this packet's BBO change.
        if !matches!(
            cycle,
            MarketDataEngineCycle::Book { .. } | MarketDataEngineCycle::MultiLevelBook { .. }
        ) {
            return;
        }
        let instrument = cycle.instrument().clone();
        let previous = self
            .bbo_by_instrument
            .insert(instrument.clone(), bbo.clone());
        let price_changed = previous
            .as_ref()
            .map(|last| !last.same_prices(bbo))
            .unwrap_or(true);
        // Read from the feed, as BookSampler's quantity mode is, so a book
        // snapshot counts as well as a level or order change.
        let quantity_changed = match &previous {
            Some(last) => last != bbo,
            None => bbo.has_level(),
        };

        if self.has_bbo_price_change_lookaheads
            && price_changed
            && self
                .packet_bbo_price_change_instruments
                .insert(instrument.clone())
        {
            let fulfilled = self.bbo_price_change_lookaheads.advance(instrument.clone());
            self.fulfill_lookaheads(fulfilled, engine);
        }
        if self.has_bbo_quantity_change_lookaheads
            && quantity_changed
            && self
                .packet_bbo_quantity_change_instruments
                .insert(instrument.clone())
        {
            let fulfilled = self.bbo_quantity_change_lookaheads.advance(instrument);
            self.fulfill_lookaheads(fulfilled, engine);
        }
    }

    pub(crate) fn fulfill_volume_lookaheads(
        &mut self,
        cycle: &MarketDataEngineCycle,
        engine: &MarketDataEngine,
    ) {
        if !self.has_volume_lookaheads {
            return;
        }
        let MarketDataEngineCycle::Trade { update, .. } = cycle else {
            return;
        };
        let fulfilled = self
            .volume_lookaheads
            .advance(&update.instrument, update.update.size);
        if !fulfilled.is_empty() {
            self.fulfill_lookaheads(fulfilled, engine);
        }
    }

    pub(crate) fn fulfill_signal_lookaheads(&mut self, engine: &MarketDataEngine) {
        if !self.has_signal_lookaheads || self.signal_lookaheads.is_empty() {
            return;
        }
        let dirty_signals = std::mem::take(&mut self.packet_dirty_signals);
        for clock_signal in &dirty_signals {
            let fulfilled = self
                .signal_lookaheads
                .advance_with(clock_signal, || signal_number(engine, clock_signal));
            if !fulfilled.is_empty() {
                self.fulfill_lookaheads(fulfilled, engine);
            }
        }
        self.packet_dirty_signals = dirty_signals;
    }

    pub(crate) fn fulfill_lookaheads(
        &mut self,
        instances: Vec<LookaheadInstance>,
        engine: &MarketDataEngine,
    ) {
        for instance in instances {
            self.fulfill_lookahead(instance.row_index, instance.lookahead_index, engine);
        }
    }

    fn fulfill_lookahead(
        &mut self,
        row_index: usize,
        lookahead_index: usize,
        engine: &MarketDataEngine,
    ) {
        let index = row_index
            .checked_sub(self.first_row_index)
            .expect("pending lookahead row has not been written");
        let row = self
            .rows
            .get_mut(index)
            .expect("pending lookahead row exists");
        let snapshot = self.lookahead_signal_indices[lookahead_index]
            .and_then(|index| engine.signal_snapshot_by_index(index));
        match &mut row.cells {
            RowCells::Csv(cells) => {
                let column = &mut cells.lookahead_values[lookahead_index];
                debug_assert_eq!(*column, 0..0);
                let start = cells.csv_buffer.len();
                self.lookahead_cell_caches[lookahead_index].write(&mut cells.csv_buffer, snapshot);
                *column = start..cells.csv_buffer.len();
                self.csv_row_capacity = self.csv_row_capacity.max(cells.csv_buffer.len());
            }
            RowCells::Typed(cells) => {
                let column = self.column_slots.len() - self.lookaheads.len() + lookahead_index;
                set_cell(
                    cells,
                    self.column_slots[column],
                    snapshot,
                    &self.columns[column + 1],
                    &mut self.cell_error,
                );
            }
        }
        row.pending_lookaheads -= 1;
    }

    pub(crate) fn record_cycle_signal_notifications(&mut self, cycles: &[MarketDataEngineCycle]) {
        for cycle in cycles {
            self.record_signal_notifications(cycle.signal_notifications());
        }
    }

    pub(crate) fn record_signal_notifications(&mut self, notifications: &[SignalNotification]) {
        for notification in notifications {
            if notification.update.value_dirty || notification.update.validity_changed {
                self.packet_dirty_signals.insert(notification.id.clone());
            }
        }
    }

    /// A CSV row's cells known at sample time, formatted.
    fn csv_cells(
        &mut self,
        timestamp_ns: Timestamp,
        engine: &MarketDataEngine,
        clock: bool,
    ) -> CsvCells {
        use std::fmt::Write as _;

        let (mut csv_prefix, lookahead_values) = match self.spare_rows.pop() {
            Some(SampleRow {
                cells: RowCells::Csv(mut cells),
                ..
            }) => {
                cells.csv_buffer.clear();
                (cells.csv_buffer, cells.lookahead_values)
            }
            _ => (
                String::with_capacity(self.csv_row_capacity),
                vec![0..0; self.lookaheads.len()],
            ),
        };
        write!(csv_prefix, "{timestamp_ns}").expect("writing to a String cannot fail");
        for fired in &self.sampler_fired_buf {
            csv_prefix.push_str(if *fired { ",1" } else { ",0" });
        }
        #[cfg(feature = "profiling")]
        let signal_start = self.profile.enabled().then(Instant::now);
        let signal_indices = self
            .signal_indices
            .as_ref()
            .expect("output signal indices are resolved");
        // Clock rows often repeat every numeric cell. Require an exact
        // match, including validity and the sign of zero. Event samples
        // change frequently, so write them once and invalidate the group.
        if !clock {
            self.cached_numbers = false;
            for (index, cache) in signal_indices.iter().zip(&mut self.cell_caches) {
                csv_prefix.push(',');
                cache.write(&mut csv_prefix, engine.signal_snapshot_by_index(*index));
            }
        } else if self.cached_numbers
            && signal_indices
                .iter()
                .zip(&self.cell_caches)
                .all(|(index, cache)| cache.matches_number(engine.signal_snapshot_by_index(*index)))
        {
            csv_prefix.push_str(&self.cached_signals);
        } else {
            self.cached_numbers = true;
            let start = csv_prefix.len();
            for (index, cache) in signal_indices.iter().zip(&mut self.cell_caches) {
                csv_prefix.push(',');
                let snapshot = engine.signal_snapshot_by_index(*index);
                cache.write(&mut csv_prefix, snapshot);
                self.cached_numbers &= cache.matches_number(snapshot);
            }
            if self.cached_numbers {
                self.cached_signals.clear();
                self.cached_signals.push_str(&csv_prefix[start..]);
            }
        }
        self.csv_row_capacity = self.csv_row_capacity.max(csv_prefix.len());
        #[cfg(feature = "profiling")]
        if let Some(signal_start) = signal_start {
            self.profile
                .row_signal_snapshots
                .record(signal_start.elapsed());
        }
        CsvCells {
            prefix_len: csv_prefix.len(),
            csv_buffer: csv_prefix,
            lookahead_values,
        }
    }

    /// An `npy` row's cells, with lookaheads blank until they are fulfilled.
    fn typed_cells(&mut self, timestamp_ns: Timestamp, engine: &MarketDataEngine) -> TypedCells {
        let mut cells = match self.spare_rows.pop() {
            Some(SampleRow {
                cells: RowCells::Typed(cells),
                ..
            }) => cells,
            _ => TypedCells::default(),
        };
        cells.reset(timestamp_ns, &self.column_slots);
        for (value, fired) in cells.values.iter_mut().zip(&self.sampler_fired_buf) {
            *value = f64::from(u8::from(*fired));
        }
        #[cfg(feature = "profiling")]
        let signal_start = self.profile.enabled().then(Instant::now);
        let signal_indices = self
            .signal_indices
            .as_ref()
            .expect("output signal indices are resolved");
        let first_signal = self.samplers.len();
        for (column, index) in (first_signal..).zip(signal_indices) {
            set_cell(
                &mut cells,
                self.column_slots[column],
                engine.signal_snapshot_by_index(*index),
                &self.columns[column + 1],
                &mut self.cell_error,
            );
        }
        #[cfg(feature = "profiling")]
        if let Some(signal_start) = signal_start {
            self.profile
                .row_signal_snapshots
                .record(signal_start.elapsed());
        }
        cells
    }

    fn append_row(&mut self, timestamp_ns: Timestamp, engine: &MarketDataEngine) {
        self.append_sample(timestamp_ns, engine, false);
    }

    fn append_sample(&mut self, timestamp_ns: Timestamp, engine: &MarketDataEngine, clock: bool) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        let row_index = self.first_row_index + self.rows.len();
        if self.signal_indices.is_none() {
            self.resolve_signal_indices(engine)
                .expect("output signals are validated at startup");
        }
        let cells = match self.output_format {
            OutputFormat::Csv => RowCells::Csv(self.csv_cells(timestamp_ns, engine, clock)),
            OutputFormat::Npy => RowCells::Typed(self.typed_cells(timestamp_ns, engine)),
        };
        self.rows.push_back(SampleRow {
            cells,
            pending_lookaheads: 0,
        });
        #[cfg(feature = "profiling")]
        let instantiate_start = self.profile.enabled().then(Instant::now);
        for (lookahead_index, lookahead) in self.lookaheads.iter().enumerate() {
            if let Some(instance) = lookahead.instantiate(
                row_index,
                lookahead_index,
                timestamp_ns,
                engine,
                self.end_ns,
            ) {
                #[cfg(feature = "profiling")]
                {
                    self.profile.lookahead_instances_created += 1;
                }
                self.rows
                    .back_mut()
                    .expect("just appended row")
                    .pending_lookaheads += 1;
                match instance.kind() {
                    LookaheadKind::Time => {
                        let queue = &mut self.time_lookahead_queues[lookahead_index];
                        let target_ns =
                            instance.time_target().expect("time lookahead has a target");
                        let pending = PendingTimeLookahead {
                            target_ns,
                            row_index,
                        };
                        // Fixed delays normally let us append. Replay preserves file
                        // order, so a late packet can have an earlier target.
                        if queue.back().is_some_and(|last| last.target_ns > target_ns) {
                            let index = queue.partition_point(|item| item.target_ns <= target_ns);
                            queue.insert(index, pending);
                        } else {
                            queue.push_back(pending);
                        }
                    }
                    LookaheadKind::TradeCount => {
                        let instrument = instance
                            .event_clock_instrument()
                            .expect("event-clock lookahead instance has instrument")
                            .clone();
                        self.trade_count_lookaheads.push(instrument, instance);
                    }
                    LookaheadKind::BboPriceChange => {
                        let instrument = instance
                            .event_clock_instrument()
                            .expect("event-clock lookahead instance has instrument")
                            .clone();
                        self.bbo_price_change_lookaheads.push(instrument, instance);
                    }
                    LookaheadKind::BboQuantityChange => {
                        let instrument = instance
                            .event_clock_instrument()
                            .expect("event-clock lookahead instance has instrument")
                            .clone();
                        self.bbo_quantity_change_lookaheads
                            .push(instrument, instance);
                    }
                    LookaheadKind::Volume => {
                        let instrument = instance
                            .volume_instrument()
                            .expect("volume lookahead instance has instrument")
                            .clone();
                        self.volume_lookaheads.push(instrument, instance);
                    }
                    LookaheadKind::Signal => {
                        let clock_signal = instance
                            .signal_clock_signal()
                            .expect("signal lookahead instance has clock signal")
                            .clone();
                        self.signal_lookaheads.push(clock_signal, instance);
                    }
                }
            }
        }
        #[cfg(feature = "profiling")]
        if let Some(instantiate_start) = instantiate_start {
            self.profile
                .lookahead_instantiate
                .record(instantiate_start.elapsed());
        }
        #[cfg(feature = "profiling")]
        {
            self.profile.rows_emitted += 1;
            if let Some(start) = start {
                self.profile.append_rows.record(start.elapsed());
            }
        }
    }
}
