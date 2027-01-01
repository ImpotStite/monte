use crate::ModeChangeCause;
use crate::ValuationBatch;
use crate::feed_indices::FeedIndices;
use crate::pnl_mark::{DefaultPnlMarkError, with_default_pnl_mark_signals};
#[cfg(feature = "profiling")]
use crate::profile::{StrategyEngineProfile, profile_start, record_profile_counter};
use crate::{
    ActorSlot, Fill, MarketDataEngine, MarketDataPacket, RuntimeBuildOptions, StrategyBuildError,
    StrategyMetrics, StrategyRuntime, rate_limit_backoff::RateLimitBackoff,
    submit_reject_policy::SubmitRejectPolicy,
};
use monte_actors::{ActorOrderEvent, ActorOrderEventKind, HoldRange, OrderIntent, StrategyMode};
use monte_config::{PnlMarkSignalConfig, StrategyConfig};
use monte_core::venue_capabilities::venue_capabilities_for_instrument;
use monte_core::{ActorId, BookEvent, InstrumentId, SignalId, Timestamp};
use monte_engine::BookReachError;
use monte_execution::{
    LiveOrder, OrderEvent, OrderManager, OrderManagerError, OrderRequest, actor_order_status,
};
use monte_feed::{BookUpdate, TradeUpdate};
use monte_post_trade::{
    ActionRecord, ActionTriggerType, BboRecord, DecisionContextRecord, FillRecord, SignalRecord,
};
use monte_signals::{
    BuildError as SignalGraphBuildError, OwnRestingOrders, SignalNotification, SignalRegistry,
    SignalSnapshot,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Feed checks shared by a batch for one immutable market snapshot.
/// A false flag leaves each case to check its own required and optional feeds.
#[derive(Clone, Copy)]
pub struct SharedFeeds<'a> {
    data: &'a MarketDataEngine,
    all_valid: bool,
    actor_valuation_changed: Option<bool>,
    marks: Option<&'a BTreeMap<InstrumentId, f64>>,
    cached_metrics: Option<&'a StrategyMetrics>,
}

impl<'a> SharedFeeds<'a> {
    /// Whether no feed is invalid or crossed.
    pub fn all_valid(&self) -> bool {
        self.all_valid
    }

    pub fn for_batch(data: &'a MarketDataEngine) -> Self {
        let all_valid = data.feeds.indices().all(|i| data.feeds.is_valid_at(i));
        Self {
            data,
            all_valid,
            marks: None,
            cached_metrics: None,
            actor_valuation_changed: None,
        }
    }

    /// Check once whether `notifications` wake `strategy`'s Actors.
    /// Individual Actors still receive the original notifications.
    pub fn with_actor_notifications(
        self,
        strategy: &StrategyRuntime,
        notifications: &[SignalNotification],
    ) -> Self {
        self.with_valuation_changed(strategy.actor_valuation_notifications_changed(notifications))
    }

    /// Reuse that check among cycles with the same notifications whose Actors
    /// read the same signals.
    pub fn with_valuation_changed(mut self, changed: bool) -> Self {
        self.actor_valuation_changed = Some(changed);
        self
    }

    /// Reuse only this case's previous metrics for an unchanged shared mark.
    /// The case must still be eligible for quiet-cycle reuse: no intervening
    /// orders, deadlines, mode changes, signal tail or accounting changes.
    pub fn with_cached_metrics(mut self, metrics: Option<&'a StrategyMetrics>) -> Self {
        self.cached_metrics = metrics;
        self
    }

    /// Borrow marks already resolved for this snapshot. Only use for cases
    /// with identical instrument-to-signal mappings. The caller retains the
    /// marks for recording instead of receiving them in each cycle.
    pub fn with_pnl_marks(mut self, marks: &'a BTreeMap<InstrumentId, f64>) -> Self {
        self.marks = Some(marks);
        self
    }
}

impl<'a> From<&'a MarketDataEngine> for SharedFeeds<'a> {
    fn from(data: &'a MarketDataEngine) -> Self {
        Self {
            data,
            all_valid: false,
            marks: None,
            cached_metrics: None,
            actor_valuation_changed: None,
        }
    }
}

impl<'a> From<&'a mut MarketDataEngine> for SharedFeeds<'a> {
    fn from(data: &'a mut MarketDataEngine) -> Self {
        Self::from(&*data)
    }
}

/// Coalesce changes until the next actor evaluation. A mixed batch or
/// rollback uses the same full refresh as startup.
#[derive(Default)]
pub(crate) enum RestingOrderSync {
    #[default]
    Clean,
    Full,
    One {
        actor: ActorId,
        instrument: InstrumentId,
        refresh_book: bool,
    },
}

impl RestingOrderSync {
    fn mark(
        &mut self,
        runtime: &StrategyRuntime,
        actor: &ActorId,
        instrument: &InstrumentId,
        refresh_book: bool,
    ) {
        // With one actor and no own-order book, tracking a key saves no work.
        if !runtime.feeds_show_own_orders && runtime.actors().len() <= 1 {
            *self = Self::Full;
            return;
        }
        match self {
            Self::Clean => {
                *self = Self::One {
                    actor: actor.clone(),
                    instrument: instrument.clone(),
                    refresh_book,
                };
            }
            Self::One {
                actor: prior,
                instrument: market,
                refresh_book: book,
            } if prior == actor && market == instrument => *book |= refresh_book,
            _ => *self = Self::Full,
        }
    }

    fn mark_requests(&mut self, runtime: &StrategyRuntime, requests: &[OrderRequest]) {
        // Submits are invisible until accepted. A pending cancel or modify
        // preserves the parent's prior visibility, even for pipelined modifies.
        for request in requests {
            if matches!(self, Self::Full) {
                break;
            }
            self.mark(runtime, request.actor_id(), request.instrument(), false);
        }
    }

    fn sync(&mut self, runtime: &mut StrategyRuntime, manager: &OrderManager) {
        match std::mem::take(self) {
            Self::Clean => {}
            Self::Full => runtime.sync_resting_orders(manager),
            Self::One {
                actor,
                instrument,
                refresh_book,
            } => runtime.sync_resting_orders_for(manager, &actor, &instrument, refresh_book),
        }
    }
}

/// Decision inputs that can change between the packet and its signal tail.
/// Actor configuration and order terms stay fixed until the next venue poll.
pub(crate) struct ActionSnapshot {
    actor: Option<usize>,
    mode: StrategyMode,
    position: f64,
    fair: SignalSnapshot,
    bbo: BboRecord,
    trigger: ActionTriggerType,
}

pub struct StrategyEngine {
    pub(crate) action_snapshots: Option<Vec<ActionSnapshot>>,
    pub market_data: MarketDataEngine,
    pub strategy: StrategyRuntime,
    pub(crate) valuation_batch: ValuationBatch,
    pub(crate) valuation_actor_count: usize,
    pub order_manager: OrderManager,
    pub prod_strategy_id: u64,
    pub pnl_mark_signals: BTreeMap<InstrumentId, SignalId>,
    /// What a matured instrument redeems for, in quote. It replaces the PnL
    /// mark signal, whose book is gone. Only simulations fill it in.
    pub redemption_prices: BTreeMap<InstrumentId, f64>,
    pub(crate) resting_order_sync: RestingOrderSync,
    /// Set while an unseeded feed holds the strategy back, so the cycle that
    /// releases it evaluates every Actor.
    pub(crate) held_for_unseeded_feeds: bool,
    /// This strategy's feeds as indices into the engine a cycle runs against.
    pub(crate) feed_indices: FeedIndices,
    /// Whether each of this strategy's feeds, in `feed_indices` order, was
    /// crossed at the last cycle, a book it does not need never. A feed newly
    /// crossed cancels every open order.
    pub(crate) feeds_crossed: Vec<bool>,
    /// The same feeds by instrument, rebuilt only when one changes.
    pub(crate) crossed_feeds: BTreeSet<InstrumentId>,
    /// Whether every feed has been valid at some cycle, and whether one has
    /// gone invalid since. While it is, an order event cancels instead of
    /// waking Actors; see docs/architecture/feed-validity.md.
    pub(crate) feeds_seen_valid: bool,
    pub(crate) feed_invalid_since_seen_valid: bool,
    pub(crate) submit_reject_policy: Option<SubmitRejectPolicy>,
    pub(crate) rate_limit_backoff: RateLimitBackoff,
    pub(crate) cancel_recovery: crate::cancel_recovery::CancelRecovery,
    /// The last deadline a deadline cycle ran for, which `next_deadline_ns`
    /// never reports again, so a cycle that did not clear it cannot be run
    /// for it over and over.
    pub(crate) last_deadline_ns: Option<Timestamp>,
    /// The fair values a market data cycle reads, refreshed in place each
    /// cycle by `with_fair_values` rather than collected into a new map. Its
    /// ids never change, so after the first cycle refreshing allocates
    /// nothing. Read only through `with_fair_values`, and by
    /// `take_order_minimum_notices`, which wants the last market data cycle's
    /// values and runs only after one (they are as old as that cycle).
    pub(crate) fair_values_scratch: BTreeMap<SignalId, SignalSnapshot>,
    /// Working copy for filters. The cycle retains the original intents.
    pub(crate) intent_scratch: Vec<OrderIntent>,
    /// The instruments a signal reads our own resting orders on, handed to
    /// the graph before each market data packet and clock tick. Empty unless
    /// the books show our orders (`RuntimeBuildOptions::feeds_show_own_orders`).
    pub(crate) own_resting_order_instruments: Vec<InstrumentId>,
    /// Set when our orders may have changed since they were last handed to
    /// the graph, so a packet that follows none skips the handoff.
    pub(crate) own_resting_orders_dirty: bool,
    #[cfg(feature = "profiling")]
    pub(crate) profile: StrategyEngineProfile,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StrategyEngineCycle {
    pub signal_notifications: Vec<SignalNotification>,
    pub end_of_packet_signal_notifications: Vec<SignalNotification>,
    pub metrics: Option<StrategyMetrics>,
    pub pnl_mark_values: Option<BTreeMap<InstrumentId, f64>>,
    pub order_intents: Vec<OrderIntent>,
    pub order_requests: monte_execution::OrderRequests,
    pub action_records: Vec<ActionRecord>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct StrategyEngineOrderEventCycle {
    pub response_order_event: Option<OrderEvent>,
    pub applied_order_event: Option<OrderEvent>,
    pub metrics: Option<StrategyMetrics>,
    pub response_bbo: Option<BboRecord>,
    pub order_intents: Vec<OrderIntent>,
    pub order_requests: monte_execution::OrderRequests,
    pub action_records: Vec<ActionRecord>,
    pub fill_record: Option<FillRecord>,
    /// Whether the fill reached us after we sent a cancel, or a modify, for its
    /// order. Kept here because a later event of the same poll can change the
    /// order before this cycle is recorded.
    pub filled_while_canceling: bool,
}

/// Responses already applied before a group failed. The runner can write
/// these records, but must not dispatch any requests for the group.
pub(crate) struct OrderEventGroupFailure {
    pub error: OrderManagerError,
    pub cycles: Vec<StrategyEngineOrderEventCycle>,
}

/// The order intents a cycle acted on, the requests they became, and their
/// action records.
#[derive(Default)]
struct CycleActions {
    order_intents: Vec<OrderIntent>,
    order_requests: monte_execution::OrderRequests,
    action_records: Vec<ActionRecord>,
}

enum CycleNotifications<'a> {
    Store(Vec<SignalNotification>),
    Omit(&'a [SignalNotification]),
}

/// Where a cycle gets its books. A batch run shares one `MarketDataEngine`
/// with the other strategies, and that engine, not this strategy's own, is the
/// one applying the updates the cycle is reacting to.
enum CycleBooks<'a> {
    Shared {
        books: &'a BTreeMap<InstrumentId, BookEvent>,
        feeds: SharedFeeds<'a>,
    },
    Deferred,
}

impl<'a> CycleNotifications<'a> {
    fn as_slice(&self) -> &[SignalNotification] {
        match self {
            Self::Store(notifications) => notifications,
            Self::Omit(notifications) => notifications,
        }
    }

    fn into_stored(self) -> Vec<SignalNotification> {
        match self {
            Self::Store(notifications) => notifications,
            Self::Omit(_) => Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum StrategyEngineBuildError {
    Strategy(StrategyBuildError),
    SignalGraph(SignalGraphBuildError),
    BookReach(BookReachError),
    MissingPnlMarkSignal,
    MissingPnlMarkSignalForInstrument(InstrumentId),
    DefaultPnlMark(DefaultPnlMarkError),
    UnknownPnlMarkSignal(SignalId),
}

impl fmt::Display for StrategyEngineBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Strategy(error) => error.fmt(f),
            Self::SignalGraph(error) => error.fmt(f),
            Self::BookReach(error) => error.fmt(f),
            Self::MissingPnlMarkSignal => write!(
                f,
                "missing PnL mark: set strategy.pnl_mark_signal or configure at least one Actor"
            ),
            Self::DefaultPnlMark(error) => error.fmt(f),
            Self::MissingPnlMarkSignalForInstrument(instrument) => {
                write!(f, "missing PnL mark for instrument {instrument}")
            }
            Self::UnknownPnlMarkSignal(signal) => {
                write!(f, "unknown PnL mark signal {signal}")
            }
        }
    }
}

impl std::error::Error for StrategyEngineBuildError {}

impl From<StrategyBuildError> for StrategyEngineBuildError {
    fn from(error: StrategyBuildError) -> Self {
        Self::Strategy(error)
    }
}

impl From<SignalGraphBuildError> for StrategyEngineBuildError {
    fn from(error: SignalGraphBuildError) -> Self {
        Self::SignalGraph(error)
    }
}

impl StrategyEngine {
    pub fn from_config(
        config: &StrategyConfig,
        options: &RuntimeBuildOptions,
        signal_registry: &SignalRegistry,
    ) -> Result<Self, StrategyEngineBuildError> {
        let config = &with_default_pnl_mark_signals(config, options.starting_positions.keys())
            .map_err(StrategyEngineBuildError::DefaultPnlMark)?;
        let mut market_data = MarketDataEngine::from_signal_configs_and_feeds(
            &config.signals,
            &config.feeds,
            signal_registry,
        )?;
        market_data.apply_feed_settings(&config.feed_settings);
        market_data
            .check_book_reach()
            .map_err(StrategyEngineBuildError::BookReach)?;
        let strategy = StrategyRuntime::from_config(config, options)?;
        for instrument in strategy.traded_instruments() {
            market_data.set_feed_seed_on_scalar(&instrument, false);
        }
        let pnl_mark_signals = pnl_mark_signals_for_config(config, options)?;
        if pnl_mark_signals.is_empty() {
            return Err(StrategyEngineBuildError::MissingPnlMarkSignal);
        }
        for signal_id in pnl_mark_signals.values() {
            if market_data.signal_snapshot(signal_id).is_none() {
                return Err(StrategyEngineBuildError::UnknownPnlMarkSignal(
                    signal_id.clone(),
                ));
            }
        }

        let feed_indices = FeedIndices::new(&market_data, |instrument| {
            config.feed_requires_book(instrument)
        });
        let feeds_crossed = vec![false; market_data.feeds.len()];
        let own_resting_order_instruments = if options.feeds_show_own_orders {
            market_data.own_resting_order_instruments()
        } else {
            Vec::new()
        };
        let mut engine = Self {
            market_data,
            strategy,
            order_manager: order_manager_from_options(options),
            prod_strategy_id: options.prod_strategy_id,
            pnl_mark_signals,
            redemption_prices: BTreeMap::new(),
            resting_order_sync: RestingOrderSync::Full,
            held_for_unseeded_feeds: false,
            feed_indices,
            feeds_crossed,
            crossed_feeds: BTreeSet::new(),
            feeds_seen_valid: false,
            feed_invalid_since_seen_valid: false,
            cancel_recovery: Default::default(),
            rate_limit_backoff: RateLimitBackoff::default(),
            last_deadline_ns: None,
            action_snapshots: None,
            valuation_batch: Default::default(),
            valuation_actor_count: 0,
            fair_values_scratch: BTreeMap::new(),
            intent_scratch: Vec::new(),
            own_resting_order_instruments,
            own_resting_orders_dirty: true,
            submit_reject_policy: options.submit_reject_policy.clone().map(|config| {
                SubmitRejectPolicy::new(
                    config,
                    options.default_tick_size,
                    options.tick_sizes.clone(),
                )
            }),
            #[cfg(feature = "profiling")]
            profile: StrategyEngineProfile::default(),
        };
        engine.note_actor_inputs();
        Ok(engine)
    }

    /// Only for stable batch cycles with unchanged metrics. A normal hold
    /// still synchronizes resting orders, retries cancels and prunes history.
    pub fn batch_hold_range(&self) -> Option<(&HoldRange, Option<Timestamp>)> {
        if !matches!(self.resting_order_sync, RestingOrderSync::Clean)
            || !self.cancel_recovery.is_empty()
        {
            return None;
        }
        Some((
            self.strategy.cached_hold_range()?,
            self.order_manager.next_unfilled_prune_ns(),
        ))
    }

    /// Whether a repeated valid mark can leave this case idle between events.
    pub fn stable_after_batch_cycle(&self) -> bool {
        let state = &self.strategy.state;
        self.strategy.effective_mode() == StrategyMode::Normal
            && state.launch_fair_value_initialized
            && state.trading_hours.is_none()
            && self.feed_indices.books_initialized()
            && !self.held_for_unseeded_feeds
            && self.crossed_feeds.is_empty()
            && self.rate_limit_backoff.is_idle()
            && self
                .submit_reject_policy
                .as_ref()
                .is_none_or(|policy| policy.next_deadline_ns().is_none())
    }

    /// Whether every feed in this strategy's config has been seeded by a
    /// snapshot. A book built from incremental updates alone is missing
    /// whatever was already resting when the consumer connected, which is the
    /// depth nearest the touch, so it is too thin and usually too wide. A
    /// book the strategy does not need asks only that the feed is neither
    /// stale nor gapped (`requires_book`).
    pub fn feeds_valid(&self) -> bool {
        self.feeds_valid_with(&self.market_data)
    }

    /// The same question against the engine actually applying the updates,
    /// which for a strategy in a batch run is the one it shares with the
    /// others. Only this strategy's own feeds are considered.
    fn feeds_valid_with(&self, market_data: &MarketDataEngine) -> bool {
        self.feed_indices.needs_met(market_data)
    }

    /// Map this strategy's feeds into the engine it shares with the others in
    /// a batch run, before a cycle against it, and note the books there.
    fn index_feeds_in(&mut self, shared_market_data: &MarketDataEngine) {
        self.feed_indices
            .index_in(&self.market_data, shared_market_data);
        self.feed_indices.note_book_data(shared_market_data);
    }

    /// The feeds still waiting for their first snapshot, which is what an
    /// operator sees when a strategy has not started. Each is listed while
    /// it holds the strategy, as `feeds_valid` judges it.
    pub fn unseeded_feeds(&self) -> Vec<&InstrumentId> {
        self.feed_indices
            .needs_unmet(&self.market_data, &self.market_data)
    }

    /// The feeds whose missing book has held the strategy since it started, as
    /// `market_data`, its own engine or one shared with other strategies, has
    /// them. None once every feed has been valid together: a book lost after
    /// that, such as in a recording gap, held the strategy only from then on.
    pub fn feeds_never_seeded_in(&self, market_data: &MarketDataEngine) -> Vec<&InstrumentId> {
        if self.feeds_seen_valid {
            return Vec::new();
        }
        self.feed_indices
            .needed_books_missing(&self.market_data, market_data)
    }

    /// The needed feeds whose book was missing or crossed at the last cycle,
    /// each with when it was lost. Only a loss after every feed had been valid
    /// together counts; [`Self::feeds_never_seeded_in`] covers one before.
    pub fn missing_books_since(&self) -> BTreeMap<InstrumentId, Timestamp> {
        self.feed_indices.missing_books_since(&self.market_data)
    }

    #[cfg(feature = "profiling")]
    pub fn set_profiling_enabled(&mut self, enabled: bool) {
        self.profile.set_enabled(enabled);
        self.market_data.set_profiling_enabled(enabled);
    }

    #[cfg(feature = "profiling")]
    pub fn profiling_summary(&self) -> String {
        self.profile.summary()
    }

    pub fn on_book_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: BookUpdate,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.on_market_data_packet(MarketDataPacket::book_update(instrument, update))
    }

    pub fn on_trade_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: TradeUpdate,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.on_market_data_packet(MarketDataPacket::trade_update(instrument, update))
    }

    fn note_actor_inputs(&mut self) {
        self.strategy.note_actor_inputs(|signal_id| {
            self.market_data
                .signal_graph
                .required_instruments_for(signal_id)
        });
    }

    fn capture_valuations(&mut self) {
        let actors = self.strategy.actors();
        if actors.len() != self.valuation_actor_count {
            self.valuation_batch = ValuationBatch::for_actors(&self.market_data, actors.iter());
            self.valuation_actor_count = actors.len();
            self.note_actor_inputs();
        }
        self.valuation_batch.capture(&self.market_data);
    }

    pub fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        let timestamp = self.market_data.cycle_timestamp(packet.timestamp());
        self.feed_indices
            .track_traded_books(&self.market_data, self.strategy.actors());
        self.capture_valuations();
        let own_order_notifications = self.sync_own_resting_orders_for_packet(&packet);
        let signal_notifications = with_own_order_notifications(
            own_order_notifications,
            self.market_data.on_packet_signal_notifications(packet),
        );
        let mut strategy_cycle = self.collect_cycle(
            signal_notifications,
            timestamp,
            false,
            ActionTriggerType::MarketData,
        )?;
        if let Err(error) = self.collect_end_of_packet_cycle(timestamp, &mut strategy_cycle) {
            self.revert_unsent_requests(&strategy_cycle.order_requests);
            return Err(error);
        }
        Ok(strategy_cycle)
    }

    pub fn warm_up_market_data_packet(&mut self, packet: MarketDataPacket) -> StrategyEngineCycle {
        let signal_notifications = self.market_data.on_packet_signal_notifications(packet);
        let end_of_packet_signal_notifications = self.market_data.on_before_end_of_packet();
        self.market_data.on_after_packet();
        StrategyEngineCycle {
            signal_notifications,
            end_of_packet_signal_notifications,
            metrics: None,
            pnl_mark_values: None,
            order_intents: Vec::new(),
            order_requests: Default::default(),
            action_records: Vec::new(),
        }
    }

    /// A tick at `timestamp` on which the `TimeClock`s with `intervals_ns`
    /// fire.
    pub fn on_time_clock(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        let force_actor_evaluation = !self.strategy.state.launch_fair_value_initialized;
        self.capture_valuations();
        let own_order_notifications = self.sync_own_resting_orders();
        let signal_notifications = with_own_order_notifications(
            own_order_notifications,
            self.market_data.on_time_clock(timestamp, intervals_ns),
        );
        // Live, the tick is stamped with when this process fired it, which
        // `on_time_clock` has just made `now_ns`.
        let timestamp = self.market_data.cycle_timestamp(timestamp);
        let mut strategy_cycle = self.collect_cycle(
            signal_notifications,
            timestamp,
            force_actor_evaluation,
            ActionTriggerType::TimeClock,
        )?;
        if let Err(error) = self.collect_time_clock_tail(timestamp, &mut strategy_cycle) {
            self.revert_unsent_requests(&strategy_cycle.order_requests);
            return Err(error);
        }
        Ok(strategy_cycle)
    }

    pub fn on_manual_control(
        &mut self,
        timestamp: Timestamp,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.collect_cycle(
            Vec::new(),
            timestamp,
            true,
            ActionTriggerType::ManualControl,
        )
    }

    pub fn warm_up_time_clock(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
    ) -> StrategyEngineCycle {
        let signal_notifications = self.market_data.on_time_clock(timestamp, intervals_ns);
        let end_of_packet_signal_notifications = self.market_data.on_before_end_of_packet();
        self.market_data.on_time_clock_cleanup();
        self.market_data.on_after_packet();
        StrategyEngineCycle {
            signal_notifications,
            end_of_packet_signal_notifications,
            metrics: None,
            pnl_mark_values: None,
            order_intents: Vec::new(),
            order_requests: Default::default(),
            action_records: Vec::new(),
        }
    }

    pub fn on_time_clock_with_start_time(
        &mut self,
        timestamp: Timestamp,
        intervals_ns: &[Timestamp],
        start_ns: Timestamp,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        if timestamp < start_ns {
            Ok(self.warm_up_time_clock(timestamp, intervals_ns))
        } else {
            self.on_time_clock(timestamp, intervals_ns)
        }
    }

    pub fn on_market_data_packet_with_start_time(
        &mut self,
        packet: MarketDataPacket,
        start_ns: Timestamp,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        if packet.timestamp() < start_ns {
            Ok(self.warm_up_market_data_packet(packet))
        } else {
            let timestamp = self.market_data.cycle_timestamp(packet.timestamp());
            let force_actor_evaluation = !self.strategy.state.launch_fair_value_initialized;
            self.feed_indices
                .track_traded_books(&self.market_data, self.strategy.actors());
            self.capture_valuations();
            let own_order_notifications = self.sync_own_resting_orders_for_packet(&packet);
            let signal_notifications = with_own_order_notifications(
                own_order_notifications,
                self.market_data.on_packet_signal_notifications(packet),
            );
            let mut strategy_cycle = self.collect_cycle(
                signal_notifications,
                timestamp,
                force_actor_evaluation,
                ActionTriggerType::MarketData,
            )?;
            if let Err(error) = self.collect_end_of_packet_cycle(timestamp, &mut strategy_cycle) {
                self.revert_unsent_requests(&strategy_cycle.order_requests);
                return Err(error);
            }
            Ok(strategy_cycle)
        }
    }

    pub fn on_shared_market_data_cycle<'a>(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: impl Into<SharedFeeds<'a>>,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        if timestamp < start_ns {
            return Ok(StrategyEngineCycle {
                signal_notifications: Vec::new(),
                end_of_packet_signal_notifications: Vec::new(),
                metrics: None,
                pnl_mark_values: None,
                order_intents: Vec::new(),
                order_requests: Default::default(),
                action_records: Vec::new(),
            });
        }

        self.collect_shared_cycle(
            timestamp,
            signal_notifications,
            ActionTriggerType::MarketData,
            fair_values,
            books,
            shared_market_data.into(),
        )
    }

    pub fn on_shared_time_clock_cycle<'a>(
        &mut self,
        timestamp: Timestamp,
        start_ns: Timestamp,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: impl Into<SharedFeeds<'a>>,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        if timestamp < start_ns {
            return Ok(StrategyEngineCycle {
                signal_notifications: Vec::new(),
                end_of_packet_signal_notifications: Vec::new(),
                metrics: None,
                pnl_mark_values: None,
                order_intents: Vec::new(),
                order_requests: Default::default(),
                action_records: Vec::new(),
            });
        }

        self.collect_shared_cycle(
            timestamp,
            signal_notifications,
            ActionTriggerType::TimeClock,
            fair_values,
            books,
            shared_market_data.into(),
        )
    }

    pub(crate) fn collect_shared_cycle(
        &mut self,
        timestamp: Timestamp,
        signal_notifications: &[SignalNotification],
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        feeds: SharedFeeds<'_>,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        let force_actor_evaluation = matches!(trigger_type, ActionTriggerType::ManualControl)
            || !self.strategy.state.launch_fair_value_initialized;
        self.index_feeds_in(feeds.data);
        let feeds_valid = (feeds.all_valid && self.feed_indices.shared_complete)
            || self.feeds_valid_with(feeds.data);
        let with_empty = self.with_empty_books(books);
        self.collect_cycle_from(
            CycleNotifications::Omit(signal_notifications),
            timestamp,
            force_actor_evaluation,
            trigger_type,
            fair_values,
            CycleBooks::Shared {
                books: &with_empty,
                feeds,
            },
            feeds_valid,
        )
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
    ) -> Result<(), OrderManagerError> {
        if timestamp < start_ns {
            cycle.end_of_packet_signal_notifications = Vec::new();
            return Ok(());
        }
        self.index_feeds_in(shared_market_data);
        let feeds_valid = self.feeds_valid_with(shared_market_data);
        let with_empty = self.with_empty_books(books);
        let books = &*with_empty;
        self.collect_signal_tail_from(
            timestamp,
            cycle,
            CycleNotifications::Omit(signal_notifications),
            trigger_type,
            fair_values,
            books,
            feeds_valid,
        )
    }

    pub fn on_order_event(
        &mut self,
        event: OrderEvent,
    ) -> Result<StrategyEngineOrderEventCycle, OrderManagerError> {
        let fair_values = self.signal_snapshots();
        let books = self.aggregate_books();
        self.on_order_event_with_context(event, &fair_values, &books)
    }

    /// The strategy's mode changes since the last call, oldest first, each
    /// with why it changed.
    pub fn take_mode_changes(&mut self) -> Vec<crate::ModeChange> {
        self.strategy.state.take_mode_changes()
    }

    /// Each Actor whose configured order became worth less than its venue's
    /// minimum order value, or worth it again, since the last call: such an
    /// Actor sends no order, which nothing else reports. Valued at the fair
    /// values of the last cycle, so it adds no signal reads.
    pub fn take_order_minimum_notices(&mut self) -> Vec<crate::OrderMinimumNotice> {
        crate::order_minimum::order_minimum_notices(
            self.strategy.actors_mut(),
            &self.fair_values_scratch,
        )
    }

    pub fn request_shutdown_cancels(
        &mut self,
        timestamp: Timestamp,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.strategy.state.set_mode(
            StrategyMode::Stopped,
            ModeChangeCause::Shutdown,
            "shutdown requested",
        );
        self.cancel_all_open_orders(timestamp, ActionTriggerType::Shutdown)
    }

    /// Cancel every open order and leave the mode alone, for a live feed held
    /// invalid by `trigger`: the strategy stays in its mode and requotes once
    /// the feed is valid again. See docs/architecture/feed-validity.md.
    ///
    /// The hold also counts as the feed going invalid for order events, which
    /// otherwise learn it only from the next market data cycle: a silent feed
    /// brings none, and a fill racing these cancels would wake the Actors.
    /// Likewise the first valid cycle evaluates every Actor, even if no cycle
    /// ran during the hold and the update that ends it moves nothing.
    pub fn cancel_all_for_invalid_feed(
        &mut self,
        timestamp: Timestamp,
        trigger: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.feed_invalid_since_seen_valid = self.feeds_seen_valid;
        self.held_for_unseeded_feeds = true;
        self.cancel_all_open_orders(timestamp, trigger)
    }

    /// [`Self::cancel_all_for_invalid_feed`] for a strategy in a batch run,
    /// against the signals and books it shares with the others.
    pub fn cancel_all_for_invalid_feed_with_context(
        &mut self,
        timestamp: Timestamp,
        trigger: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.feed_invalid_since_seen_valid = self.feeds_seen_valid;
        self.held_for_unseeded_feeds = true;
        let with_empty = self.with_empty_books(books).into_owned();
        self.cancel_all_open_orders_from(timestamp, trigger, fair_values, &with_empty)
    }

    fn cancel_all_open_orders(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        let fair_values = self.signal_snapshots();
        let books = self.aggregate_books();
        self.cancel_all_open_orders_from(timestamp, trigger_type, &fair_values, &books)
    }

    fn cancel_all_open_orders_from(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        let pnl_mark_values = self.pnl_mark_values_from(fair_values);
        let metrics = self.mark_to_pnl_mark_values(pnl_mark_values.as_ref(), timestamp);
        let CycleActions {
            order_intents,
            order_requests,
            action_records,
        } = self.cancel_all_open_orders_with(timestamp, trigger_type, fair_values, books)?;

        Ok(StrategyEngineCycle {
            signal_notifications: Vec::new(),
            end_of_packet_signal_notifications: Vec::new(),
            metrics,
            pnl_mark_values,
            order_intents,
            order_requests,
            action_records,
        })
    }

    /// Cancel every order the venue would accept a cancel for.
    fn cancel_all_open_orders_with(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<CycleActions, OrderManagerError> {
        self.sync_resting_orders_if_dirty();
        let order_intents = self.cancel_all_intents();
        let order_requests = self.apply_order_intents(order_intents.clone(), timestamp)?;
        let action_records = self.action_records_for_requests_from(
            &order_requests,
            fair_values,
            books,
            trigger_type,
        );
        self.sync_resting_orders_if_dirty();
        Ok(CycleActions {
            order_intents,
            order_requests,
            action_records,
        })
    }

    /// Cancel every cancelable open order without building `books` when none
    /// need cancelling, for paths that run on every cycle while a feed is
    /// invalid.
    fn cancel_all_open_orders_if_any(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &CycleBooks<'_>,
    ) -> Result<CycleActions, OrderManagerError> {
        let order_intents = self.cancel_all_intents();
        if order_intents.is_empty() {
            return Ok(CycleActions::default());
        }
        self.sync_resting_orders_if_dirty();
        let order_requests = self.apply_order_intents(order_intents.clone(), timestamp)?;
        let action_records = if order_requests.is_empty() {
            Vec::new()
        } else {
            let owned_books;
            let books = match books {
                CycleBooks::Shared { books, .. } => *books,
                CycleBooks::Deferred => {
                    owned_books = self.aggregate_books();
                    &owned_books
                }
            };
            self.action_records_for_requests_from(&order_requests, fair_values, books, trigger_type)
        };
        self.sync_resting_orders_if_dirty();
        Ok(CycleActions {
            order_intents,
            order_requests,
            action_records,
        })
    }

    fn cancel_all_intents(&self) -> Vec<OrderIntent> {
        self.order_manager
            .unordered_values()
            .filter(|order| {
                order
                    .is_cancelable_with(self.order_manager.cancel_identifier_for(&order.instrument))
            })
            .map(|order| (order.actor_id.clone(), order.instrument.clone()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|(actor_id, instrument)| OrderIntent::CancelAllForActor {
                actor_id,
                instrument,
            })
            .collect()
    }

    /// Track crossed books for diagnostics, including the transition back to normal.
    fn update_crossed_feeds(&mut self, books: &CycleBooks<'_>) {
        let market_data = match books {
            CycleBooks::Shared { feeds, .. }
                if feeds.all_valid && self.crossed_feeds.is_empty() =>
            {
                return;
            }
            CycleBooks::Shared { feeds, .. } => feeds.data,
            CycleBooks::Deferred => &self.market_data,
        };
        let mut changed = false;
        let crossed_now = self.feed_indices.needed_books_crossed(market_data);
        for (was_crossed, crossed) in self.feeds_crossed.iter_mut().zip(crossed_now) {
            if crossed != *was_crossed {
                changed = true;
                *was_crossed = crossed;
            }
        }
        if changed {
            self.crossed_feeds = self
                .market_data
                .feeds
                .indices()
                .zip(&self.feeds_crossed)
                .filter(|(_, crossed)| **crossed)
                .map(|(index, _)| self.market_data.feeds.at(index).instrument().clone())
                .collect();
        }
    }

    /// Feeds whose required book was crossed at the last cycle.
    pub fn crossed_feeds(&self) -> &BTreeSet<InstrumentId> {
        &self.crossed_feeds
    }

    pub fn on_order_event_with_context(
        &mut self,
        event: OrderEvent,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<StrategyEngineOrderEventCycle, OrderManagerError> {
        let mut cycles = self.on_order_events_with_context(vec![event], fair_values, books)?;
        Ok(cycles.pop().expect("one cycle per order event"))
    }

    pub fn on_order_events(
        &mut self,
        events: Vec<OrderEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, OrderManagerError> {
        self.process_order_group(events, None, true)
            .map_err(|failure| failure.error)
    }

    /// Applies every event, in order, then runs the Actors once on the state
    /// after all of them. The events are all known by now, as a venue that
    /// fills an order in the transaction that places it reports both at
    /// once: running the Actors after each would act on an order the next
    /// event already filled or ended.
    ///
    /// Returns a cycle per event. The Actors' intents, requests, and action
    /// records are on the last one, timed at the last applied event and
    /// triggered by the last fill, or else by the last applied event.
    pub fn on_order_events_with_context(
        &mut self,
        events: Vec<OrderEvent>,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, OrderManagerError> {
        self.process_order_group(events, Some((fair_values, books)), true)
            .map_err(|failure| failure.error)
    }

    pub(crate) fn process_order_group(
        &mut self,
        events: Vec<OrderEvent>,
        context: Option<(
            &BTreeMap<SignalId, SignalSnapshot>,
            &BTreeMap<InstrumentId, BookEvent>,
        )>,
        run_actors: bool,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, OrderEventGroupFailure> {
        let snapshots;
        let aggregate;
        let (fair_values, books) = match context {
            Some(context) => context,
            None => {
                snapshots = self.signal_snapshots();
                aggregate = self.aggregate_books();
                (&snapshots, &aggregate)
            }
        };
        let with_empty = self.with_empty_books(books);
        let books = &*with_empty;
        #[cfg(feature = "profiling")]
        let order_event_start = profile_start(self.profile.enabled());
        let prior_mode = self.strategy.state.mode;
        let mut cycles = Vec::with_capacity(events.len());
        let mut actor_order_events = Vec::new();
        let mut last_applied: Option<OrderEvent> = None;
        let mut last_fill: Option<OrderEvent> = None;
        let mut errors = Vec::new();
        if let Some(latest) = events.iter().map(OrderEvent::timestamp).max() {
            self.strategy.stop_matured_actors(latest);
        }
        for event in events {
            let (cycle, actor_order_event) = match self.apply_order_event(event, fair_values, books)
            {
                Ok(applied) => applied,
                Err(error) => {
                    errors.push(error);
                    // Keep subsequent responses aligned with their venue timings.
                    cycles.push(StrategyEngineOrderEventCycle::default());
                    continue;
                }
            };
            if let Some(applied_order_event) = &cycle.applied_order_event {
                if matches!(
                    applied_order_event,
                    OrderEvent::Filled { .. } | OrderEvent::FillReversed { .. }
                ) {
                    last_fill = Some(applied_order_event.clone());
                }
                last_applied = Some(applied_order_event.clone());
            }
            actor_order_events.extend(actor_order_event);
            cycles.push(cycle);
        }
        // Position may be incomplete. Do not run Actors or issue requests.
        if !errors.is_empty() {
            self.sync_resting_orders_if_dirty();
            let error = if errors.len() == 1 {
                errors.pop().expect("one error")
            } else {
                OrderManagerError::MultipleOrderErrors(errors)
            };
            return Err(OrderEventGroupFailure { error, cycles });
        }
        if !run_actors {
            self.sync_resting_orders_if_dirty();
            return Ok(cycles);
        }
        if let Some(last_applied) = last_applied {
            let timestamp = last_applied.timestamp();
            // A fill is what makes every Actor re-evaluate, so it is the
            // trigger of a group that has one.
            let trigger_event = last_fill.unwrap_or(last_applied);
            // Only the orders' Actors would otherwise run (every Actor on a
            // fill), and no later cycle forces the others to evaluate: it
            // would see no change of mode. So every Actor sees one now.
            let mode_changed = self.strategy.state.mode != prior_mode;
            self.sync_resting_orders_if_dirty();
            #[cfg(feature = "profiling")]
            let actor_start = profile_start(self.profile.enabled());
            // Keep Actor accounting current even when the engine owns cancellation.
            let mut order_intents = self.strategy.dispatch_order_events(
                fair_values,
                books,
                &actor_order_events,
                mode_changed,
                self.feed_invalid_since_seen_valid,
            );
            if self.feed_invalid_since_seen_valid || self.strategy.is_held() {
                order_intents = self.cancel_all_intents();
            }
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.actor_intents, actor_start);
            #[cfg(feature = "profiling")]
            let order_manager_start = profile_start(self.profile.enabled());
            let order_requests = match self.apply_intents_with_books(
                &order_intents,
                timestamp,
                books,
                fair_values,
            ) {
                Ok(requests) => requests,
                Err(error) => return Err(OrderEventGroupFailure { error, cycles }),
            };
            #[cfg(feature = "profiling")]
            record_profile_counter(
                &mut self.profile.order_manager_apply_intents,
                order_manager_start,
            );
            let action_records = self.action_records_for_requests_from(
                &order_requests,
                fair_values,
                books,
                ActionTriggerType::from_order_event(&trigger_event),
            );
            self.sync_resting_orders_if_dirty();
            let last = cycles.last_mut().expect("an applied event has a cycle");
            last.order_intents = order_intents;
            last.order_requests = order_requests;
            last.action_records = action_records;
        }
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.order_event_cycle, order_event_start);
        Ok(cycles)
    }

    pub(crate) fn account_shutdown_event(
        &mut self,
        event: OrderEvent,
    ) -> Result<StrategyEngineOrderEventCycle, OrderManagerError> {
        let fair_values = self.signal_snapshots();
        let books = self.aggregate_books();
        let books = self.with_empty_books(&books);
        self.apply_order_event(event, &fair_values, &books)
            .map(|(cycle, _)| cycle)
    }

    /// Applies `event` to the order manager, position, and stop rules, and
    /// returns its cycle, with no Actor output yet, and the event the order's
    /// Actor is to see.
    fn apply_order_event(
        &mut self,
        event: OrderEvent,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<(StrategyEngineOrderEventCycle, Option<ActorOrderEvent>), OrderManagerError> {
        let timestamp = event.timestamp();
        let response_order_event = event.clone();
        // Applying a cancel rejection clears replaced_by. A venue refusal
        // routed to a superseded version also identifies the surviving quote.
        let shared_cancel_refused = matches!(
            &event,
            OrderEvent::CancelRejected {
                reason: monte_execution::RejectReason::VenueError(_)
                    | monte_execution::RejectReason::RateLimited(_),
                ..
            }
        ) && self
            .order_manager
            .live_order(event.internal_order_id())
            .is_some_and(|order| {
                order.replaced_by.is_some()
                    && venue_capabilities_for_instrument(&order.instrument).pipelines_modifies()
            });
        let applied_order_event = self.order_manager.apply_order_event(event)?;
        let mut metrics = None;
        let mut fill_record = None;
        let mut filled_while_canceling = false;
        let mut actor_order_event = None;
        let response_bbo = self
            .order_manager
            .live_order(response_order_event.internal_order_id())
            .and_then(|order| books.get(&order.instrument).map(BboRecord::from_book));
        if let Some(applied_order_event) = &applied_order_event {
            self.cancel_recovery
                .record_event(applied_order_event, &self.order_manager);
            let internal_order_id = applied_order_event.internal_order_id();
            let Some(order) = self.order_manager.live_order(internal_order_id) else {
                return Err(OrderManagerError::UnknownOrder(internal_order_id.clone()));
            };
            let order = order.clone();
            self.resting_order_sync
                .mark(&self.strategy, &order.actor_id, &order.instrument, true);
            self.own_resting_orders_dirty = true;
            if let Some(policy) = &mut self.submit_reject_policy {
                match applied_order_event {
                    OrderEvent::Accepted { .. } => policy.record_accepted_order(&order),
                    OrderEvent::Rejected { reason, .. } => {
                        let action = policy.record_rejected_order(&order, reason, timestamp);
                        if let Some(stop_reason) = action.stop_reason {
                            self.strategy.state.set_mode(
                                StrategyMode::Stopped,
                                ModeChangeCause::SubmitRejects,
                                stop_reason,
                            );
                        }
                    }
                    _ => {}
                }
            }
            let already_stopped = self.strategy.state.mode == StrategyMode::Stopped;
            if let Some(stop_reason) = self.rate_limit_backoff.record_event(
                applied_order_event,
                &order,
                timestamp,
                already_stopped,
            ) {
                self.strategy.state.set_mode(
                    StrategyMode::Stopped,
                    ModeChangeCause::RateLimited,
                    stop_reason,
                );
            }
            self.rate_limit_backoff
                .release_after_order_event(timestamp, &self.order_manager);
            self.strategy.submit_muted_venues =
                self.rate_limit_backoff.submit_muted_venues(timestamp);
            self.strategy.submit_muted_sides = self
                .submit_reject_policy
                .as_ref()
                .map(|policy| policy.blocked_sides(timestamp))
                .unwrap_or_default();
            if let OrderEvent::Filled {
                side,
                price,
                quantity,
                fee_quote,
                ..
            } = applied_order_event
            {
                self.strategy.apply_fill(
                    &order.instrument,
                    Fill::new(*side, *price, *quantity, *fee_quote),
                );
                filled_while_canceling = order.filled_while_canceling;
            }
            if let OrderEvent::FillReversed {
                side,
                price,
                quantity,
                fee_quote,
                ..
            } = applied_order_event
            {
                // The opposite trade at the same price, with the fee returned.
                let opposite = match side {
                    monte_core::Side::Buy => monte_core::Side::Sell,
                    monte_core::Side::Sell => monte_core::Side::Buy,
                };
                self.strategy.apply_fill(
                    &order.instrument,
                    Fill::new(opposite, *price, *quantity, -*fee_quote),
                );
                // Before the marks, so a drawdown limit still stops it.
                self.strategy
                    .state
                    .resume_reducing_after_reversal(timestamp);
            }
            fill_record = self.fill_record_for(applied_order_event, &order, fair_values, books);
            debug_assert!(
                !matches!(applied_order_event, OrderEvent::Filled { .. }) || fill_record.is_some(),
                "every applied fill must produce a fill record"
            );
            // Marked before the Actors run, so a fill that takes drawdown past
            // a limit changes the mode they see.
            metrics = Some(self.mark_to_fair_value_from(fair_values, timestamp));
            let mut actor_event = actor_order_event_from_execution(applied_order_event, &order);
            if shared_cancel_refused {
                // Only the Actor needs the recheck. Keep the actual refusal
                // for rate-limit backoff, cancel policy and response records.
                actor_event.event = ActorOrderEventKind::ModifyOvertaken;
            }
            actor_order_event = Some(actor_event);
        }
        let metrics =
            metrics.unwrap_or_else(|| self.mark_to_fair_value_from(fair_values, timestamp));
        let cycle = StrategyEngineOrderEventCycle {
            response_order_event: Some(response_order_event),
            applied_order_event,
            metrics,
            response_bbo,
            order_intents: Vec::new(),
            order_requests: Default::default(),
            action_records: Vec::new(),
            fill_record,
            filled_while_canceling,
        };
        Ok((cycle, actor_order_event))
    }

    fn collect_cycle(
        &mut self,
        signal_notifications: Vec<SignalNotification>,
        timestamp: Timestamp,
        force_actor_evaluation: bool,
        trigger_type: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.feed_indices.note_book_data(&self.market_data);
        let feeds_valid = self.feeds_valid();
        self.with_fair_values(|engine, fair_values| {
            engine.collect_cycle_from(
                CycleNotifications::Store(signal_notifications),
                timestamp,
                force_actor_evaluation,
                trigger_type,
                fair_values,
                CycleBooks::Deferred,
                feeds_valid,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_cycle_from(
        &mut self,
        signal_notifications: CycleNotifications<'_>,
        timestamp: Timestamp,
        force_actor_evaluation: bool,
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: CycleBooks<'_>,
        feeds_valid: bool,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        #[cfg(feature = "profiling")]
        let cycle_start = profile_start(self.profile.enabled());
        let prior_mode = self.strategy.state.mode;
        let (shared_marks, actor_valuation_changed, cached) = match &books {
            CycleBooks::Shared { feeds, .. } => (
                feeds.marks,
                feeds.actor_valuation_changed,
                feeds.cached_metrics,
            ),
            CycleBooks::Deferred => (None, None, None),
        };
        let pnl_mark_values = if shared_marks.is_some() {
            None
        } else {
            self.pnl_mark_values_from(fair_values)
        };
        let marks = shared_marks.or(pnl_mark_values.as_ref());
        let metrics = cached
            .copied()
            .or_else(|| self.mark_to_pnl_mark_values(marks, timestamp));
        // After the marks, whose pause and resume it overrides, and before the
        // Actors, so they see the mode it sets. Only here: an order event's
        // cycle is for that order, and a boundary is not one of its events.
        self.strategy.state.apply_trading_hours(timestamp);
        self.strategy.stop_matured_actors(timestamp);
        let inputs_matured = self.strategy.take_inputs_just_matured();
        self.strategy.update_minimum_marks(marks);
        // After the marks too, which may have just entered `ReducePosition`.
        self.strategy
            .stop_reduce_position_when_flat(self.order_manager.has_open_orders(), marks);
        let metrics = metrics.map(|metrics| StrategyMetrics {
            mode: self.strategy.effective_mode(),
            ..metrics
        });
        let actor_notifications = match &signal_notifications {
            CycleNotifications::Store(raw) => self
                .valuation_batch
                .actor_notifications(&self.market_data, raw.as_slice()),
            CycleNotifications::Omit(shared) => std::borrow::Cow::Borrowed(*shared),
        };
        let notifications = actor_notifications.as_ref();
        // A rate-limit wait or submit-reject side block that ended evaluates
        // every Actor, which a quiet book need not prompt soon.
        let rate_limit_released = self
            .rate_limit_backoff
            .release(timestamp, &self.order_manager);
        let side_block_released = self
            .submit_reject_policy
            .as_mut()
            .is_some_and(|policy| policy.release_side_blocks(timestamp));
        self.strategy.submit_muted_venues = self.rate_limit_backoff.submit_muted_venues(timestamp);
        self.strategy.submit_muted_sides = self
            .submit_reject_policy
            .as_ref()
            .map(|policy| policy.blocked_sides(timestamp))
            .unwrap_or_default();
        self.update_crossed_feeds(&books);
        if feeds_valid {
            self.feeds_seen_valid = true;
        }
        self.feed_invalid_since_seen_valid = self.feeds_seen_valid && !feeds_valid;
        // PnL is still marked above so an operator sees a position carried in
        // from a previous run, but an unseeded book must not price an order.
        if !feeds_valid {
            self.held_for_unseeded_feeds = true;
        }
        // Releasing the hold evaluates every Actor rather than waiting for a
        // Signal to move, which a quiet reference feed need not do soon.
        let force_all = force_actor_evaluation
            || rate_limit_released
            || side_block_released
            || self.strategy.state.mode != prior_mode
            || inputs_matured
            || (feeds_valid && std::mem::take(&mut self.held_for_unseeded_feeds));
        // A first frame or a changed best price wakes only the Actors trading
        // that instrument, even when their valuations are unchanged.
        let data = match &books {
            CycleBooks::Deferred => &self.market_data,
            CycleBooks::Shared { feeds, .. } => feeds.data,
        };
        self.feed_indices
            .track_traded_books(data, self.strategy.actors());
        self.feed_indices.update_instrument_wakeups(data);
        if self.feeds_seen_valid {
            self.feed_indices
                .note_missing_books(data, timestamp, feeds_valid);
        }
        self.feed_indices
            .instrument_wakeups
            .append(&mut self.strategy.reference_wakeups);
        let mut single_update = None;
        if self.strategy.is_held()
            || !feeds_valid
            || (!force_all
                && self.feed_indices.instrument_wakeups.is_empty()
                && !actor_valuation_changed.unwrap_or_else(|| {
                    single_update = self.strategy.single_valuation_update(notifications);
                    match single_update {
                        Some(update) => update.has_changes(),
                        None => self
                            .strategy
                            .actor_valuation_notifications_changed(notifications),
                    }
                }))
        {
            // Retry refused cancels until recovery. Pending cancels are excluded
            // by cancel_all_intents and the usual rate-limit backoff still applies.
            let cancel_trigger = if self.strategy.is_held() {
                Some(trigger_type)
            } else if feeds_valid {
                None
            } else if !self.crossed_feeds.is_empty() {
                Some(ActionTriggerType::CrossedBook)
            } else if self.strategy.state.mode.allows_only_cancels()
                || self.strategy.state.mode == StrategyMode::ReducePosition
            {
                Some(trigger_type)
            } else if self.feeds_seen_valid && self.feed_indices.needed_book_unseeded(data) {
                Some(ActionTriggerType::UnseededFeed)
            } else {
                None
            };
            let mut cancels = match cancel_trigger {
                Some(trigger) => {
                    self.cancel_all_open_orders_if_any(timestamp, trigger, fair_values, &books)?
                }
                None => CycleActions::default(),
            };
            // Cancels the backoff held back are owed even when no Actor runs,
            // as while a feed is invalid.
            if self
                .rate_limit_backoff
                .has_owed_cancels_due(timestamp, &self.order_manager)
            {
                let owed_books;
                let owed_books = match &books {
                    CycleBooks::Shared { books, .. } => *books,
                    CycleBooks::Deferred => {
                        owed_books = self.aggregate_books();
                        &owed_books
                    }
                };
                let order_requests = self.apply_order_intents(Vec::new(), timestamp)?;
                cancels
                    .order_intents
                    .extend(order_requests.iter().filter_map(owed_cancel_intent));
                cancels
                    .action_records
                    .extend(self.action_records_for_requests_from(
                        &order_requests,
                        fair_values,
                        owed_books,
                        ActionTriggerType::RateLimitBackoff,
                    ));
                cancels.order_requests.extend(order_requests);
            }
            let cycle = StrategyEngineCycle {
                signal_notifications: signal_notifications.into_stored(),
                end_of_packet_signal_notifications: Vec::new(),
                metrics,
                pnl_mark_values,
                order_intents: cancels.order_intents,
                order_requests: cancels.order_requests,
                action_records: cancels.action_records,
            };
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.collect_cycle, cycle_start);
            return Ok(cycle);
        }
        let owned_books;
        let books = match books {
            CycleBooks::Shared { books, .. } => books,
            CycleBooks::Deferred => {
                owned_books = self.aggregate_books();
                &owned_books
            }
        };
        self.sync_resting_orders_if_dirty();
        let order_intents = if matches!(signal_notifications, CycleNotifications::Omit(_))
            && !force_all
            && self.feed_indices.instrument_wakeups.is_empty()
            && self.strategy.holds_quotes(fair_values)
        {
            Vec::new()
        } else {
            #[cfg(feature = "profiling")]
            let actor_start = profile_start(self.profile.enabled());
            let intents = self.strategy.collect_actor_intents_from_updates_and_books(
                fair_values,
                books,
                notifications,
                force_all,
                &self.feed_indices.instrument_wakeups,
                single_update,
            );
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.actor_intents, actor_start);
            intents
        };
        // An empty batch can still retry a rolled-back cancel or release a
        // deferred cancel. Backoff history alone needs no processing here.
        // Keep retention cleanup on the same timestamp as apply_intents.
        if order_intents.is_empty()
            && matches!(signal_notifications, CycleNotifications::Omit(_))
            && self.cancel_recovery.is_empty()
            && !self
                .rate_limit_backoff
                .has_owed_cancels_due(timestamp, &self.order_manager)
        {
            self.order_manager.prune_ended(timestamp);
            let cycle = StrategyEngineCycle {
                signal_notifications: signal_notifications.into_stored(),
                end_of_packet_signal_notifications: Vec::new(),
                metrics,
                pnl_mark_values,
                order_intents,
                order_requests: Default::default(),
                action_records: Vec::new(),
            };
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.collect_cycle, cycle_start);
            return Ok(cycle);
        }
        #[cfg(feature = "profiling")]
        let order_manager_start = profile_start(self.profile.enabled());
        let order_requests =
            self.apply_intents_with_books(&order_intents, timestamp, books, fair_values)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(
            &mut self.profile.order_manager_apply_intents,
            order_manager_start,
        );
        let action_records = self.action_records_for_requests_from(
            &order_requests,
            fair_values,
            books,
            trigger_type,
        );
        self.sync_resting_orders_if_dirty();

        let cycle = StrategyEngineCycle {
            signal_notifications: signal_notifications.into_stored(),
            end_of_packet_signal_notifications: Vec::new(),
            metrics,
            pnl_mark_values,
            order_intents,
            order_requests,
            action_records,
        };
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.collect_cycle, cycle_start);
        Ok(cycle)
    }

    fn finish_packet_cleanup(&mut self) {
        self.market_data.on_after_packet();
        for (id, usability_changed) in self
            .valuation_batch
            .changed_order_references(&self.market_data)
        {
            self.strategy.wake_order_reference(id, usability_changed);
        }
        for id in self.valuation_batch.changed_edges(&self.market_data) {
            self.strategy.wake_edge(id);
        }
    }

    fn collect_end_of_packet_cycle(
        &mut self,
        timestamp: Timestamp,
        cycle: &mut StrategyEngineCycle,
    ) -> Result<(), OrderManagerError> {
        self.capture_valuations();
        let signal_notifications = self.market_data.on_before_end_of_packet();
        self.collect_signal_tail(
            timestamp,
            cycle,
            CycleNotifications::Store(signal_notifications),
            ActionTriggerType::EndOfPacket,
        )?;
        self.valuation_batch.capture_edges(&self.market_data);
        self.finish_packet_cleanup();
        Ok(())
    }

    fn collect_time_clock_tail(
        &mut self,
        timestamp: Timestamp,
        cycle: &mut StrategyEngineCycle,
    ) -> Result<(), OrderManagerError> {
        self.capture_valuations();
        let signal_notifications = self.market_data.on_before_end_of_packet();
        self.collect_signal_tail(
            timestamp,
            cycle,
            CycleNotifications::Store(signal_notifications),
            ActionTriggerType::TimeClock,
        )?;
        self.valuation_batch.capture_edges(&self.market_data);
        self.market_data.on_time_clock_cleanup();
        self.finish_packet_cleanup();
        Ok(())
    }

    fn collect_signal_tail(
        &mut self,
        timestamp: Timestamp,
        cycle: &mut StrategyEngineCycle,
        signal_notifications: CycleNotifications<'_>,
        trigger_type: ActionTriggerType,
    ) -> Result<(), OrderManagerError> {
        #[cfg(feature = "profiling")]
        let cycle_start = profile_start(self.profile.enabled());
        let raw = signal_notifications.as_slice();
        let actor_notifications = self
            .valuation_batch
            .actor_notifications(&self.market_data, raw);
        let notifications = actor_notifications.as_ref();
        let actor_values_changed = self
            .strategy
            .actor_valuation_notifications_changed(notifications);
        let pnl_values_changed = self.pnl_mark_signal_notifications_changed(raw);
        if actor_values_changed || pnl_values_changed {
            let fair_values = self.signal_snapshots();
            if pnl_values_changed {
                cycle.pnl_mark_values = self.pnl_mark_values_from(&fair_values);
                self.strategy
                    .update_minimum_marks(cycle.pnl_mark_values.as_ref());
            }
            if actor_values_changed && self.feeds_valid() {
                let books = self.aggregate_books();
                self.collect_signal_tail_actions_from(
                    timestamp,
                    cycle,
                    notifications,
                    trigger_type,
                    &fair_values,
                    &books,
                )?;
            }
        }

        cycle.end_of_packet_signal_notifications = signal_notifications.into_stored();
        #[cfg(feature = "profiling")]
        match trigger_type {
            ActionTriggerType::TimeClock => {
                record_profile_counter(&mut self.profile.collect_time_clock_tail, cycle_start)
            }
            _ => record_profile_counter(&mut self.profile.collect_end_of_packet_cycle, cycle_start),
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_signal_tail_from(
        &mut self,
        timestamp: Timestamp,
        cycle: &mut StrategyEngineCycle,
        signal_notifications: CycleNotifications<'_>,
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        feeds_valid: bool,
    ) -> Result<(), OrderManagerError> {
        #[cfg(feature = "profiling")]
        let cycle_start = profile_start(self.profile.enabled());
        let notifications = signal_notifications.as_slice();
        cycle.pnl_mark_values = self.pnl_mark_values_from(fair_values);
        self.strategy
            .update_minimum_marks(cycle.pnl_mark_values.as_ref());
        if feeds_valid {
            self.collect_signal_tail_actions_from(
                timestamp,
                cycle,
                notifications,
                trigger_type,
                fair_values,
                books,
            )?;
        }

        cycle.end_of_packet_signal_notifications = signal_notifications.into_stored();
        #[cfg(feature = "profiling")]
        match trigger_type {
            ActionTriggerType::TimeClock => {
                record_profile_counter(&mut self.profile.collect_time_clock_tail, cycle_start)
            }
            _ => record_profile_counter(&mut self.profile.collect_end_of_packet_cycle, cycle_start),
        }
        Ok(())
    }

    fn collect_signal_tail_actions_from(
        &mut self,
        timestamp: Timestamp,
        cycle: &mut StrategyEngineCycle,
        notifications: &[SignalNotification],
        trigger_type: ActionTriggerType,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<(), OrderManagerError> {
        if notifications.is_empty() {
            return Ok(());
        }
        self.sync_resting_orders_if_dirty();
        #[cfg(feature = "profiling")]
        let actor_start = profile_start(self.profile.enabled());
        let order_intents = self
            .strategy
            .collect_actor_intents_from_end_of_packet_updates(fair_values, books, notifications);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.actor_intents, actor_start);
        #[cfg(feature = "profiling")]
        let order_manager_start = profile_start(self.profile.enabled());
        let order_requests =
            self.apply_intents_with_books(&order_intents, timestamp, books, fair_values)?;
        #[cfg(feature = "profiling")]
        record_profile_counter(
            &mut self.profile.order_manager_apply_intents,
            order_manager_start,
        );
        let action_records = self.action_records_for_requests_from(
            &order_requests,
            fair_values,
            books,
            trigger_type,
        );
        self.sync_resting_orders_if_dirty();

        cycle.order_intents.extend(order_intents);
        cycle.order_requests.extend(order_requests);
        cycle.action_records.extend(action_records);
        Ok(())
    }

    fn mark_to_fair_value_from(
        &mut self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        timestamp: Timestamp,
    ) -> Option<StrategyMetrics> {
        let pnl_mark_values = self.pnl_mark_values_from(fair_values);
        self.strategy.update_minimum_marks(pnl_mark_values.as_ref());
        self.mark_to_pnl_mark_values(pnl_mark_values.as_ref(), timestamp)
    }

    /// `mark_to_fair_value_from` for a caller that already built the PnL mark
    /// values, so a cycle that also reports them builds them once.
    fn mark_to_pnl_mark_values(
        &mut self,
        pnl_mark_values: Option<&BTreeMap<InstrumentId, f64>>,
        timestamp: Timestamp,
    ) -> Option<StrategyMetrics> {
        #[cfg(feature = "profiling")]
        let mark_start = profile_start(self.profile.enabled());
        // Resolve both inventories before marking so missing coverage follows
        // the same pause and resume rules as an unavailable PnL mark signal.
        let values = pnl_mark_values.and_then(|valuations| {
            let (instrument, &representative_fair_value) = valuations.first_key_value()?;
            let (position_value, starting_position_value) = if valuations.len() == 1 {
                let value = |positions: &BTreeMap<InstrumentId, f64>| {
                    match positions.first_key_value() {
                        None => Some(0.0),
                        Some((id, quantity)) if positions.len() == 1 && id == instrument => {
                            // Preserve the signed-zero behavior of the general sum.
                            Some(0.0 + quantity * representative_fair_value)
                        }
                        _ => None,
                    }
                };
                (
                    value(self.strategy.positions_by_instrument())?,
                    value(self.strategy.starting_positions_by_instrument())?,
                )
            } else {
                (
                    self.strategy.position_value(valuations)?,
                    self.strategy.starting_position_value(valuations)?,
                )
            };
            Some((
                representative_fair_value,
                position_value,
                starting_position_value,
            ))
        });
        let metrics = if let Some((mark, position_value, starting_position_value)) = values {
            self.strategy.state.mark_to_position_value_at(
                mark,
                position_value,
                starting_position_value,
                timestamp,
            )
        } else {
            self.strategy.state.mark_invalid_pnl_marks();
            None
        };
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.mark_to_fair_value, mark_start);
        metrics.map(|metrics| StrategyMetrics {
            mode: self.strategy.effective_mode(),
            ..metrics
        })
    }

    /// The signals a cycle reads from its fair values: every PnL mark and
    /// every Actor's valuation. May repeat an id.
    pub fn fair_value_signal_ids(&self) -> impl Iterator<Item = &SignalId> {
        self.pnl_mark_signals.values().chain(
            self.strategy
                .actors()
                .iter()
                .flat_map(ActorSlot::valuations),
        )
    }

    pub fn pnl_mark_values(&self) -> Option<BTreeMap<InstrumentId, f64>> {
        let snapshots = self
            .market_data
            .signal_snapshots_for(self.pnl_mark_signals.values());
        self.pnl_mark_values_from(&snapshots)
    }

    pub fn pnl_mark_values_from(
        &self,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
    ) -> Option<BTreeMap<InstrumentId, f64>> {
        let mut valuations = BTreeMap::new();
        for (instrument, signal_id) in &self.pnl_mark_signals {
            if let Some(price) = self.redemption_prices.get(instrument) {
                valuations.insert(instrument.clone(), *price);
                continue;
            }
            let snapshot = fair_values.get(signal_id)?;
            if !snapshot.is_valid {
                return None;
            }
            let value = snapshot.value.as_f64()?;
            if !value.is_finite() {
                return None;
            }
            valuations.insert(instrument.clone(), value);
        }
        Some(valuations)
    }

    fn signal_snapshots(&mut self) -> BTreeMap<SignalId, SignalSnapshot> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let snapshots = self
            .market_data
            .signal_snapshots_for(self.fair_value_signal_ids());
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.signal_snapshots, start);
        snapshots
    }

    /// Run `f` against this cycle's fair values, refreshed into the map the
    /// engine keeps between cycles instead of a newly collected one: a cycle
    /// runs for most replayed packets, and collecting the map was one of the
    /// largest allocators on that path.
    fn with_fair_values<R>(
        &mut self,
        f: impl FnOnce(&mut Self, &BTreeMap<SignalId, SignalSnapshot>) -> R,
    ) -> R {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let mut fair_values = std::mem::take(&mut self.fair_values_scratch);
        self.market_data
            .refresh_signal_snapshots(self.fair_value_signal_ids(), &mut fair_values);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.signal_snapshots, start);
        let result = f(self, &fair_values);
        self.fair_values_scratch = fair_values;
        result
    }

    fn pnl_mark_signal_notifications_changed(
        &self,
        signal_notifications: &[SignalNotification],
    ) -> bool {
        signal_notifications.iter().any(|notification| {
            notification.update.has_changes()
                && self
                    .pnl_mark_signals
                    .values()
                    .any(|signal_id| signal_id == &notification.id)
        })
    }

    /// The books of the instruments Actors quote. Every reader looks a book
    /// up by an Actor's instrument or by an order's, and orders are only
    /// placed by Actors; crossed feeds are checked on the feeds themselves.
    pub fn actor_books(&self) -> BTreeMap<InstrumentId, BookEvent> {
        self.market_data
            .aggregate_books_for(self.actor_instruments())
    }

    /// The instruments this strategy's Actors quote, which is every instrument
    /// a cycle's books are looked up by. A batch run collects these across its
    /// strategies to build the one book map they share.
    pub fn actor_instruments(&self) -> impl Iterator<Item = &InstrumentId> {
        self.strategy.actors().iter().map(|slot| &slot.instrument)
    }

    fn aggregate_books(&mut self) -> BTreeMap<InstrumentId, BookEvent> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        self.feed_indices.note_book_data(&self.market_data);
        let mut books = self.actor_books();
        let empty: Vec<_> = self.empty_books(&books).collect();
        books.extend(empty);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.aggregate_books, start);
        books
    }

    /// Hands the graph this strategy's orders the venue's book shows on each
    /// instrument a signal reads them on, before a market data packet or
    /// clock tick, when they may have changed since the last handoff. They
    /// change only when an order event or a request is applied, so most
    /// packets skip it. A signal that excludes them sees each change at the
    /// next packet or tick, together with the book that by then usually
    /// shows it. Handing them over within the order event's own cycle would
    /// not help: that cycle reads the fair values from before the event.
    fn sync_own_resting_orders(&mut self) -> Vec<SignalNotification> {
        // No signal excludes our orders: nothing to hand over, ever.
        if self.own_resting_order_instruments.is_empty()
            || !std::mem::take(&mut self.own_resting_orders_dirty)
        {
            return Vec::new();
        }
        let mut notifications = Vec::new();
        for instrument in &self.own_resting_order_instruments {
            let orders = OwnRestingOrders::from_orders(
                self.order_manager
                    .orders_on_venue_book(instrument)
                    .map(|order| (order.side, order.price, order.remaining_quantity)),
            );
            notifications.extend(self.market_data.set_own_resting_orders(instrument, orders));
        }
        notifications
    }

    /// Hands the graph this strategy's own resting orders right before
    /// applying `packet`. For any instrument whose book `packet` is about to
    /// update, writes the orders into the signal context without notifying
    /// subscribers so `Microprice` recomputes once against the updated book
    /// (matching simulation); for instruments `packet` does not update the
    /// book on, notifies immediately so their signals see the change now.
    fn sync_own_resting_orders_for_packet(
        &mut self,
        packet: &MarketDataPacket,
    ) -> Vec<SignalNotification> {
        if self.own_resting_order_instruments.is_empty()
            || !std::mem::take(&mut self.own_resting_orders_dirty)
        {
            return Vec::new();
        }
        let mut notifications = Vec::new();
        for instrument in &self.own_resting_order_instruments {
            let orders = OwnRestingOrders::from_orders(
                self.order_manager
                    .orders_on_venue_book(instrument)
                    .map(|order| (order.side, order.price, order.remaining_quantity)),
            );
            if packet.updates_book_for(instrument) {
                self.market_data
                    .set_own_resting_orders_without_notify(instrument, orders);
            } else {
                notifications.extend(self.market_data.set_own_resting_orders(instrument, orders));
            }
        }
        notifications
    }

    /// Roll back local order state for requests that were never sent to the
    /// venue (for example after a failed batch send) and mark resting orders
    /// dirty so actors and own-order signals refresh on the next cycle.
    pub fn revert_unsent_requests(&mut self, requests: &[OrderRequest]) {
        if requests.is_empty() {
            return;
        }
        self.order_manager.revert_unsent_requests(requests);
        self.resting_order_sync = RestingOrderSync::Full;
        self.own_resting_orders_dirty = true;
    }

    fn sync_resting_orders_if_dirty(&mut self) {
        if matches!(self.resting_order_sync, RestingOrderSync::Clean) {
            return;
        }
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        self.resting_order_sync
            .sync(&mut self.strategy, &self.order_manager);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.sync_resting_orders, start);
    }

    pub(crate) fn apply_order_intents(
        &mut self,
        order_intents: Vec<OrderIntent>,
        timestamp: Timestamp,
    ) -> Result<monte_execution::OrderRequests, OrderManagerError> {
        let order_intents = self
            .cancel_recovery
            .filter_intents(order_intents, &self.order_manager);
        let order_intents = self.filter_submit_reject_policy(order_intents, timestamp);
        let mut order_intents =
            self.rate_limit_backoff
                .filter_intents(order_intents, timestamp, &self.order_manager);
        // Engine-generated work also passes here, after recovery and backoff.
        if self.strategy.is_held() {
            order_intents.retain(|intent| {
                matches!(
                    intent,
                    OrderIntent::Cancel { .. }
                        | OrderIntent::CancelAllForSide { .. }
                        | OrderIntent::CancelOrder { .. }
                        | OrderIntent::CancelAllForActor { .. }
                )
            });
        }
        let result = self
            .order_manager
            .apply_intents_inline(order_intents.drain(..), timestamp);
        if order_intents.capacity() > self.intent_scratch.capacity() {
            self.intent_scratch = order_intents;
        }
        let order_requests = result?;
        if !order_requests.is_empty() {
            self.resting_order_sync
                .mark_requests(&self.strategy, &order_requests);
            self.own_resting_orders_dirty = true;
        }
        Ok(order_requests)
    }

    fn filter_submit_reject_policy(
        &mut self,
        order_intents: Vec<OrderIntent>,
        timestamp: Timestamp,
    ) -> Vec<OrderIntent> {
        let Some(policy) = &mut self.submit_reject_policy else {
            return order_intents;
        };
        if !policy.has_blocks() {
            return order_intents;
        }
        order_intents
            .into_iter()
            .filter_map(|intent| {
                if policy.allows_intent(&intent, timestamp) {
                    Some(intent)
                } else {
                    self.strategy.cancel_blocked_replacement(intent)
                }
            })
            .collect()
    }

    pub(crate) fn build_captured_actions(
        &mut self,
        requests: &[OrderRequest],
        snapshots: &[ActionSnapshot],
        #[cfg(feature = "profiling")] dispatched: bool,
    ) -> Vec<ActionRecord> {
        debug_assert_eq!(requests.len(), snapshots.len());
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let records = requests
            .iter()
            .zip(snapshots)
            .filter_map(|(request, snapshot)| {
                let slot = self.strategy.actors().get(snapshot.actor?)?;
                let mut context = DecisionContextRecord::new(
                    self.order_manager.strategy_id().clone(),
                    self.prod_strategy_id,
                    slot.actor_type.clone(),
                    snapshot.mode,
                    snapshot.position,
                    slot.valuation.clone(),
                    &snapshot.fair,
                    None,
                )
                .with_top_level_signals(vec![SignalRecord::from_snapshot(
                    slot.valuation.clone(),
                    &snapshot.fair,
                )]);
                context.bbo = snapshot.bbo;
                Some(
                    ActionRecord::from_order_request_with_live_order_and_trigger(
                        request,
                        context,
                        self.order_manager.live_order(request.internal_order_id()),
                        snapshot.trigger,
                    ),
                )
            })
            .collect();
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            let elapsed = start.elapsed();
            self.profile.action_records.record(elapsed);
            if dispatched {
                self.profile.action_records_after_send.record(elapsed);
            }
        }
        records
    }

    fn action_records_for_requests_from(
        &mut self,
        requests: &[OrderRequest],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        trigger_type: ActionTriggerType,
    ) -> Vec<ActionRecord> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        if let Some(snapshots) = &mut self.action_snapshots {
            for request in requests {
                let actor_id = match request {
                    OrderRequest::Submit(r) => &r.actor_id,
                    OrderRequest::Replace(r) => &r.submit.actor_id,
                    OrderRequest::Cancel(r) => &r.actor_id,
                };
                let instrument = request.instrument();
                let actor =
                    self.strategy.actors().iter().position(|slot| {
                        slot.actor.id() == actor_id && &slot.instrument == instrument
                    });
                // A protective cancel can be due even when a caller provides
                // no valuation. Keep its record and mark the value invalid.
                let fair = actor
                    .and_then(|index| fair_values.get(&self.strategy.actors()[index].valuation))
                    .cloned()
                    .unwrap_or(SignalSnapshot {
                        value: monte_signals::SignalValue::Number(0.0),
                        is_valid: false,
                    });
                snapshots.push(ActionSnapshot {
                    actor,
                    mode: self.strategy.effective_mode(),
                    position: self.strategy.position_for_instrument(instrument),
                    fair,
                    bbo: books
                        .get(instrument)
                        .map(BboRecord::from_book)
                        .unwrap_or_default(),
                    trigger: trigger_type,
                });
            }
            #[cfg(feature = "profiling")]
            record_profile_counter(&mut self.profile.action_snapshot_capture, start);
            return Vec::new();
        }
        let records = requests
            .iter()
            .filter_map(|request| {
                self.decision_context_for_request(request, fair_values, books)
                    .map(|context| {
                        ActionRecord::from_order_request_with_live_order_and_trigger(
                            request,
                            context,
                            self.order_manager.live_order(request.internal_order_id()),
                            trigger_type,
                        )
                    })
            })
            .collect::<Vec<_>>();
        debug_assert_eq!(
            records.len(),
            requests.len(),
            "every order request must produce an action record"
        );
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.action_records, start);
        records
    }

    fn fill_record_for(
        &mut self,
        event: &OrderEvent,
        order: &LiveOrder,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Option<FillRecord> {
        #[cfg(feature = "profiling")]
        let start = profile_start(self.profile.enabled());
        let context = self.decision_context_for_order(order, fair_values, books)?;
        let record = FillRecord::from_order_event(event, order, context);
        #[cfg(feature = "profiling")]
        record_profile_counter(&mut self.profile.fill_records, start);
        record
    }

    fn decision_context_for_request(
        &self,
        request: &OrderRequest,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Option<DecisionContextRecord> {
        self.decision_context_for_actor(
            request.actor_id(),
            request.instrument(),
            fair_values,
            books,
        )
    }

    fn decision_context_for_order(
        &self,
        order: &LiveOrder,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Option<DecisionContextRecord> {
        self.decision_context_for_actor(&order.actor_id, &order.instrument, fair_values, books)
    }

    fn decision_context_for_actor(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Option<DecisionContextRecord> {
        let slot = self.strategy.actor_slot(actor_id, instrument)?;
        let fair_value = fair_values.get(&slot.valuation)?;
        let book = books.get(instrument);
        Some(
            DecisionContextRecord::new(
                self.order_manager.strategy_id().clone(),
                self.prod_strategy_id,
                slot.actor_type.clone(),
                self.strategy.effective_mode(),
                self.strategy.position_for_instrument(instrument),
                slot.valuation.clone(),
                fair_value,
                book,
            )
            .with_top_level_signals(vec![SignalRecord::from_snapshot(
                slot.valuation.clone(),
                fair_value,
            )]),
        )
    }
}

/// The event's notifications, led by those our orders' handoff made. Almost
/// always there are none, and the event's are returned as they are.
fn with_own_order_notifications(
    own_order_notifications: Vec<SignalNotification>,
    mut event_notifications: Vec<SignalNotification>,
) -> Vec<SignalNotification> {
    if !own_order_notifications.is_empty() {
        event_notifications.splice(0..0, own_order_notifications);
    }
    event_notifications
}

fn pnl_mark_signals_for_config(
    config: &StrategyConfig,
    options: &RuntimeBuildOptions,
) -> Result<BTreeMap<InstrumentId, SignalId>, StrategyEngineBuildError> {
    // `with_default_pnl_mark_signals` has filled in an unset one.
    let pnl_mark_signal = config
        .pnl_mark_signal
        .as_ref()
        .ok_or(StrategyEngineBuildError::MissingPnlMarkSignal)?;
    normalize_pnl_mark_signal(pnl_mark_signal, config, options)
}

fn normalize_pnl_mark_signal(
    pnl_mark_signal: &PnlMarkSignalConfig,
    config: &StrategyConfig,
    options: &RuntimeBuildOptions,
) -> Result<BTreeMap<InstrumentId, SignalId>, StrategyEngineBuildError> {
    match pnl_mark_signal {
        PnlMarkSignalConfig::Single(signal_id) => {
            let instruments = pnl_mark_instruments(config, options);
            if instruments.is_empty() {
                return Err(StrategyEngineBuildError::MissingPnlMarkSignal);
            }
            Ok(instruments
                .into_iter()
                .map(|instrument| (instrument, signal_id.clone()))
                .collect())
        }
        PnlMarkSignalConfig::ByInstrument(valuations) => {
            if valuations.is_empty() {
                return Err(StrategyEngineBuildError::MissingPnlMarkSignal);
            }
            for instrument in pnl_mark_instruments(config, options) {
                if !valuations.contains_key(&instrument) {
                    return Err(StrategyEngineBuildError::MissingPnlMarkSignalForInstrument(
                        instrument,
                    ));
                }
            }
            Ok(valuations.clone())
        }
    }
}

fn pnl_mark_instruments(
    config: &StrategyConfig,
    options: &RuntimeBuildOptions,
) -> BTreeSet<InstrumentId> {
    config
        .actors
        .iter()
        .map(|actor| actor.instrument().clone())
        .chain(options.starting_positions.keys().cloned())
        .collect()
}

fn actor_order_event_from_execution(event: &OrderEvent, order: &LiveOrder) -> ActorOrderEvent {
    ActorOrderEvent {
        timestamp: event.timestamp(),
        internal_order_id: event.internal_order_id().clone(),
        actor_id: order.actor_id.clone(),
        instrument: order.instrument.clone(),
        side: order.side,
        status: actor_order_status(order.status),
        remaining_quantity: order.remaining_quantity,
        filled_quantity: order.filled_quantity,
        event: actor_order_event_kind(event),
    }
}

fn order_manager_from_options(options: &RuntimeBuildOptions) -> OrderManager {
    let mut manager = OrderManager::new(options.strategy_id.clone())
        .with_modify_total_fixed_at_intent(options.modify_total_fixed_at_intent)
        .with_filled_order_pruning(options.prunes_filled_orders)
        .with_cancel_identifier(options.default_cancel_identifier);
    for (instrument, cancel_identifier) in &options.cancel_identifiers {
        manager =
            manager.with_cancel_identifier_for_instrument(instrument.clone(), *cancel_identifier);
    }
    manager
}

fn actor_order_event_kind(event: &OrderEvent) -> ActorOrderEventKind {
    match event {
        OrderEvent::Accepted { .. } => ActorOrderEventKind::Accepted,
        OrderEvent::Rejected {
            reason: monte_execution::RejectReason::OrderNotLive(_),
            ..
        } => ActorOrderEventKind::ModifyParentNotLive,
        OrderEvent::Rejected { reason, .. } => ActorOrderEventKind::Rejected {
            reason: reason.to_string(),
        },
        OrderEvent::CancelAccepted { .. } => ActorOrderEventKind::CancelAccepted,
        OrderEvent::CancelRejected {
            reason: monte_execution::RejectReason::ModifyOvertaken,
            ..
        } => ActorOrderEventKind::ModifyOvertaken,
        OrderEvent::CancelRejected { reason, .. } => ActorOrderEventKind::CancelRejected {
            reason: reason.to_string(),
        },
        OrderEvent::Filled {
            fill_id,
            price,
            quantity,
            fee_quote,
            ..
        } => ActorOrderEventKind::Filled {
            fill_id: fill_id.clone(),
            price: *price,
            quantity: *quantity,
            fee_quote: *fee_quote,
        },
        OrderEvent::FillReversed { fill_id, .. } => ActorOrderEventKind::FillReversed {
            fill_id: fill_id.clone(),
        },
        OrderEvent::GroupFill { .. } => unreachable!("manager normalizes group fills"),
        OrderEvent::Expired { .. } => ActorOrderEventKind::Expired,
    }
}

/// The intent behind a cancel the rate-limit backoff sent when it owed one,
/// for the cycle's record.
fn owed_cancel_intent(request: &OrderRequest) -> Option<OrderIntent> {
    match request {
        OrderRequest::Cancel(cancel) => Some(OrderIntent::CancelOrder {
            actor_id: cancel.actor_id.clone(),
            instrument: cancel.instrument.clone(),
            internal_order_id: cancel.internal_order_id.clone(),
        }),
        _ => None,
    }
}

#[cfg(test)]
#[path = "cancel_recovery_tests.rs"]
mod cancel_recovery_tests;

#[cfg(test)]
#[path = "engine_rate_limit_tests.rs"]
mod rate_limit_tests;

#[path = "engine_deadline.rs"]
mod deadline;

#[cfg(test)]
#[path = "engine_own_orders_tests.rs"]
mod own_orders_tests;
