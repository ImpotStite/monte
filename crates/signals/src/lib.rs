//! Runtime support for signal dependency graphs.
//!
//! Signals can subscribe to feed-level book/trade updates and can also depend
//! on other signals. The runtime invokes callbacks in topological order so
//! downstream signals observe upstream changes in the same packet.
//!
//! An impulse is a signal whose value is meaningful only within the market data
//! packet that produced it. Impulse signals typically set a non-zero value from
//! a feed callback, allow downstream readers to observe it, then subscribe to
//! `on_after_packet` and reset themselves before the next packet.
//! Signals that need final packet values before after-packet cleanup subscribe
//! to `on_before_end_of_packet`, which runs after packet feed callbacks and
//! before `on_after_packet`.

use dependents::Dependents;
use monte_config::{SignalConfig, ValidationRegistry};
use monte_core::{Candle, InstrumentId, SignalId};
use monte_feed::{
    Feed, FeedBookUpdate, FeedMultiLevelBookUpdate, FeedScalarUpdate, FeedSubscriptions,
    FeedTradeUpdate, MarketDataUpdate,
};
use pending::PendingSignals;
use rustc_hash::FxHashMap;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "profiling")]
use std::time::Instant;

mod book_pricing;
mod candles;
mod context;
mod dependents;
mod event_scope;
mod own_orders;
mod packet;
pub use packet::PacketFormula;
mod pending;
mod profile;
mod signals;

use context::SignalIndices;
pub use context::{
    Dependency, SignalContext, SignalSnapshot, SignalUpdate, SignalValue, ValueType,
};
pub use own_orders::{OwnLevel, OwnRestingOrders};
use profile::SignalEventKind;
#[cfg(feature = "profiling")]
pub use profile::{SignalEventPhaseProfile, SignalGraphProfile, SignalProfile, TimedCounter};
#[cfg(feature = "profiling")]
pub use profile::{
    format_profile_duration, format_profile_ns, profile_start, record_profile_counter,
    write_indented_profile_counter_line, write_profile_counter_line,
};
use signals::{
    AggressorTradeFactory, BollingerBandFactory, PassiveOfiFactory, TradePacketFactory,
    build_accumulator_signal, build_aggregate_signal, build_blockchain_attr_signal,
    build_book_field_signal, build_candle_field_signal, build_cond_signal, build_constant_signal,
    build_ema_signal, build_expression_signal, build_external_scalar_signal, build_hold_signal,
    build_implied_apy_signal, build_invalid_signal, build_linear_combination_signal,
    build_market_data_counter_signal, build_microprice_signal, build_midpoint_signal,
    build_now_signal, build_previous_packet_signal, build_price_for_notional_signal,
    build_price_for_resting_quantity_signal, build_price_for_size_signal,
    build_realized_apy_signal, build_time_clock_signal, build_time_lag_signal,
    build_time_to_expiry_signal, build_trade_attr_impulse_signal,
    build_trade_impact_impulse_signal, build_tree_ensemble_signal, build_volume_clocked_ema_signal,
    build_weighted_ema_signal,
};
pub use signals::{PropagationGate, time_clock_interval_ns};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ContextRefreshPhase {
    Feed,
    DependencyValue,
    DependencyValid,
}

/// Bitmask of [`monte_feed::MarketDataUpdatePayload`] kinds a signal wants
/// delivered via [`Signal::on_market_data_update`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarketDataUpdateFilter(u8);

impl MarketDataUpdateFilter {
    pub const SNAPSHOT: Self = Self(1 << 0);
    pub const LEVEL: Self = Self(1 << 1);
    pub const ORDER: Self = Self(1 << 2);
    pub const TRADE_ORDER: Self = Self(1 << 3);
    pub const PUBLIC_TRADE: Self = Self(1 << 4);
    pub const ACCOUNT_TRADE: Self = Self(1 << 5);
    pub const ORDER_LIFECYCLE: Self = Self(1 << 6);
    pub const SCALAR: Self = Self(1 << 7);
    pub const TRADES: Self = Self(Self::PUBLIC_TRADE.0 | Self::TRADE_ORDER.0);
    pub const ALL: Self = Self(0xff);

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn bits(self) -> u8 {
        self.0
    }

    pub(crate) fn payload_kind_index(payload: &monte_feed::MarketDataUpdatePayload) -> usize {
        use monte_feed::MarketDataUpdatePayload as P;
        match payload {
            P::Snapshot(_) => 0,
            P::Level(_) => 1,
            P::Order(_) => 2,
            P::TradeOrder(_) => 3,
            P::PublicTrade(_) => 4,
            P::AccountTrade(_) => 5,
            P::OrderLifecycle(_) => 6,
            P::Scalar(_) => 7,
        }
    }

    pub(crate) const fn contains_kind_index(self, kind_index: usize) -> bool {
        (self.0 & (1u8 << kind_index)) != 0
    }
}

/// How deep a signal reads each book it subscribes to, on either side.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BookReach {
    /// Levels from the best price, so `1` reads the best level only.
    pub levels: usize,
    /// How many of `levels` are there only to replace levels that hold
    /// nothing but our own orders.
    pub own_levels: usize,
    /// Distance from the best price, in basis points. Infinite for a signal
    /// that walks the book until it fills its target.
    pub bps: f64,
}

impl BookReach {
    pub const BEST: Self = Self {
        levels: 1,
        own_levels: 0,
        bps: 0.0,
    };

    pub fn levels(levels: usize) -> Self {
        Self {
            levels,
            ..Self::BEST
        }
    }

    /// `None` is no limit.
    pub fn bps(limit: Option<f64>) -> Self {
        Self {
            bps: limit.unwrap_or(f64::INFINITY),
            ..Self::BEST
        }
    }
}

pub trait Signal {
    /// Opt in only when the full PacketFormula contract holds.
    fn packet_formula(&mut self) -> Option<&mut dyn PacketFormula> {
        None
    }

    fn id(&self) -> &SignalId;
    fn dependencies(&self) -> &[SignalId];

    /// The dependency, if any, that must be active (valid, finite, and nonzero)
    /// for this signal to do anything when a dependency changes, as `clock` is
    /// for `EMA`. The graph then does not call the signal for a change that
    /// happens while the clock is idle, including the clock turning off.
    ///
    /// Return it only if [`Self::on_signal_update`],
    /// [`Self::on_signal_valid_update`], and
    /// [`Self::on_after_packet_signal_changed`] all return no changes and leave
    /// the signal's state alone while the clock is idle. A signal that rearms
    /// when its clock turns off (`Aggregate`), or that applies another
    /// dependency right away (`BollingerBand` with `num_std`), must not.
    ///
    /// It must be one of [`Self::dependencies`], and the graph reads it once,
    /// when it is built.
    fn gating_clock(&self) -> Option<&SignalId> {
        None
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &[]
    }

    /// How deep this signal reads the books in `book_update_subscriptions`.
    /// Override it when that is past the best level: a feed can drop deeper
    /// levels (`max_book_depth_bps`), and the engine refuses to run a signal
    /// that reads past what its feed keeps.
    fn book_reach(&self) -> BookReach {
        BookReach::BEST
    }

    fn trade_update_subscriptions(&self) -> &[InstrumentId] {
        &[]
    }

    fn scalar_update_subscriptions(&self) -> &[InstrumentId] {
        &[]
    }

    fn candle_instrument(&self) -> Option<&InstrumentId> {
        None
    }

    /// Instruments whose raw, venue-specific [`MarketDataUpdate`]s this signal
    /// subscribes to directly (bypassing `Feed` normalization).
    fn market_data_update_subscriptions(&self) -> &[InstrumentId] {
        &[]
    }

    /// Payload kinds delivered to [`Self::on_market_data_update`]. Defaults to
    /// [`MarketDataUpdateFilter::ALL`].
    fn market_data_update_filter(&self) -> MarketDataUpdateFilter {
        MarketDataUpdateFilter::ALL
    }

    fn after_packet_subscribed(&self) -> bool {
        false
    }

    /// When `true` (and [`Self::after_packet_subscribed`] is `true`), the graph
    /// only invokes [`Self::on_after_packet`] for packets in which this signal
    /// reported a value or validity change or explicitly requested cleanup
    /// via [`Self::needs_after_packet_cleanup`].
    fn after_packet_only_when_updated(&self) -> bool {
        false
    }

    /// Called after a feed callback returns no changes, only for subscribers
    /// that opt into [`Self::after_packet_only_when_updated`]. Return true to
    /// schedule [`Self::on_after_packet`] without notifying dependents now.
    /// Multiple requests in the same packet schedule just one callback.
    fn needs_after_packet_cleanup(&self) -> bool {
        false
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        false
    }

    /// Whether an event that changes none of this signal's inputs can still
    /// change what it publishes, then or later, as `TimeLag` samples its input
    /// whenever `now_ns` advances. Strategies simulated in one batch share a
    /// signal only when it cannot, or when they take exactly the same events.
    ///
    /// The default says it can for every signal called on such events. Override
    /// it only when those calls do nothing, such as a reset of a value already
    /// reset.
    fn sees_every_event(&self) -> bool {
        self.now_subscribed()
            || self.before_end_of_packet_subscribed()
            || (self.after_packet_subscribed() && !self.after_packet_only_when_updated())
    }

    /// The interval, in nanoseconds, of the time clock this signal pulses
    /// on, if any. The graph calls `on_time_clock` only on ticks where a clock
    /// with exactly this interval fires.
    fn time_clock_interval_ns(&self) -> Option<u64> {
        None
    }

    /// Whether to call `on_now_changed` when the graph's `now_ns` advances to
    /// a new value, before the event that advanced it is applied.
    fn now_subscribed(&self) -> bool {
        false
    }

    /// Instruments whose own resting orders this signal reads, through
    /// `SignalContext::own_resting_orders`. The graph calls
    /// `on_own_resting_orders_update` when they change on one of them.
    fn own_resting_order_subscriptions(&self) -> &[InstrumentId] {
        &[]
    }

    /// Number of external levels the graph keeps for this signal on each
    /// own-order subscription, in [bid, ask] order. Zero for a signal that
    /// walks the feed itself, through
    /// [`Self::on_own_resting_orders_update_with_feed`].
    fn adjusted_depth(&self) -> [usize; 2] {
        [0, 0]
    }

    /// Resolves each `Dependency` the signal reads through. The graph calls this
    /// once, after building its context and before any callback.
    ///
    /// Resolved indices hold for the graph's lifetime because the graph never
    /// adds, removes, or reorders signals. Any change that rebuilds the
    /// context's index map must call this again on every signal: indices
    /// follow topological order, so one insertion can shift the rest, and a
    /// stale index reads the wrong signal rather than panicking.
    fn resolve_dependencies(&mut self, _ctx: &SignalContext) {}

    /// The type of every valid value this signal publishes. Override it for a
    /// signal that publishes integers or text, or passes an input's value
    /// through ([`SignalContext::dependency_value_type`]).
    ///
    /// The graph calls this once, after [`Self::resolve_dependencies`], so the
    /// type cannot change during a run. Signal sampling's `npy` output fails on
    /// a value of another type.
    fn value_type(&self, _ctx: &SignalContext) -> ValueType {
        ValueType::Number
    }

    fn on_book_update(&mut self, _ctx: &SignalContext, _event: &FeedBookUpdate) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_multi_level_book_update(
        &mut self,
        ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.on_book_update(ctx, &event.as_book_update())
    }

    fn on_trade_update(&mut self, _ctx: &SignalContext, _event: &FeedTradeUpdate) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_scalar_update(
        &mut self,
        _ctx: &SignalContext,
        _event: &FeedScalarUpdate,
    ) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_candle(&mut self, _ctx: &SignalContext, _candle: &Candle) -> SignalUpdate {
        SignalUpdate::none()
    }

    /// Invoked when a raw [`MarketDataUpdate`] arrives for an instrument in
    /// [`Self::market_data_update_subscriptions`], before `Feed` applies it.
    fn on_market_data_update(
        &mut self,
        _ctx: &SignalContext,
        _event: &MarketDataUpdate,
    ) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_signal_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_signal_valid_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_before_end_of_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_after_packet_signal_changed(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_time_clock(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_time_clock_cleanup(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_now_changed(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn on_own_resting_orders_update(
        &mut self,
        _ctx: &SignalContext,
        _instrument: &InstrumentId,
    ) -> SignalUpdate {
        SignalUpdate::none()
    }

    /// What the graph calls when our orders on `instrument` change. Override
    /// it instead of [`Self::on_own_resting_orders_update`] to read the book
    /// as it stands; `feed` is `None` before the instrument has one.
    fn on_own_resting_orders_update_with_feed(
        &mut self,
        ctx: &SignalContext,
        instrument: &InstrumentId,
        _feed: Option<&Feed>,
    ) -> SignalUpdate {
        self.on_own_resting_orders_update(ctx, instrument)
    }

    fn value(&self) -> SignalValue;
    fn is_valid(&self) -> bool;
}

pub type SignalConstructor = fn(&SignalConfig) -> Result<Box<dyn Signal>, BuildError>;

/// One factory per registered type per graph. Implementations group outputs by
/// their computation parameters and retain shared state through the outputs.
pub trait SignalFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError>;
}

#[derive(Clone)]
enum Constructor {
    Single(SignalConstructor),
    Factory(fn() -> Box<dyn SignalFactory>),
}

#[derive(Clone, Default)]
pub struct SignalRegistry {
    constructors: BTreeMap<String, Constructor>,
}

impl SignalRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry.register("Midpoint", build_midpoint_signal);
        registry.register("Microprice", build_microprice_signal);
        registry.register("PriceForSize", build_price_for_size_signal);
        registry.register("PriceForNotional", build_price_for_notional_signal);
        registry.register(
            "PriceForRestingQuantity",
            build_price_for_resting_quantity_signal,
        );
        registry.register("LinearCombination", build_linear_combination_signal);
        registry.register("Constant", build_constant_signal);
        registry.register("Invalid", build_invalid_signal);
        registry.register("Cond", build_cond_signal);
        registry.register("TimeClock", build_time_clock_signal);
        registry.register("EMA", build_ema_signal);
        registry.register("WeightedEMA", build_weighted_ema_signal);
        registry.register_factory::<signals::EwCovarianceFactory>("EWCovariance");
        registry.register_factory::<BollingerBandFactory>("BollingerBand");
        registry.register_factory::<signals::RollingRankFactory>("RollingRank");
        registry.register("VolumeClockedEMA", build_volume_clocked_ema_signal);
        registry.register("Expression", build_expression_signal);
        registry.register("Accumulator", build_accumulator_signal);
        registry.register("Aggregate", build_aggregate_signal);
        registry.register("Hold", build_hold_signal);
        registry.register("PreviousPacket", build_previous_packet_signal);
        registry.register("BookField", build_book_field_signal);
        registry.register("CandleField", build_candle_field_signal);
        registry.register_factory::<signals::BookActivityFactory>("BookActivityImpulse");
        registry.register_factory::<PassiveOfiFactory>("PassiveOFIImpulse");
        registry.register("BlockchainAttr", build_blockchain_attr_signal);
        registry.register("ExternalScalar", build_external_scalar_signal);
        registry.register("TradeAttrImpulse", build_trade_attr_impulse_signal);
        registry.register_factory::<TradePacketFactory>("TradePacketAccumulatorImpulse");
        registry.register_factory::<AggressorTradeFactory>("AggressorTradeImpulse");
        registry.register("MarketDataCounter", build_market_data_counter_signal);
        registry.register("Now", build_now_signal);
        registry.register("TimeToExpiry", build_time_to_expiry_signal);
        registry.register("ImpliedApy", build_implied_apy_signal);
        registry.register("RealizedApy", build_realized_apy_signal);
        registry.register("TreeEnsemble", build_tree_ensemble_signal);
        registry.register("TimeLag", build_time_lag_signal);
        registry.register("TradeImpactImpulse", build_trade_impact_impulse_signal);
        registry
    }

    pub fn register(&mut self, signal_type: impl Into<String>, constructor: SignalConstructor) {
        self.constructors
            .insert(signal_type.into(), Constructor::Single(constructor));
    }

    /// Register a factory that is created lazily for each graph and signal type.
    /// The factory is dropped after construction. Returned signals must retain
    /// any state they share at runtime.
    pub fn register_factory<F: SignalFactory + Default + 'static>(&mut self, signal_type: &str) {
        self.constructors.insert(
            signal_type.into(),
            Constructor::Factory(|| Box::<F>::default()),
        );
    }

    pub fn signal_types(&self) -> impl Iterator<Item = &str> {
        self.constructors.keys().map(String::as_str)
    }

    /// Build a [`ValidationRegistry`] that accepts exactly the signal types
    /// registered in `self` alongside the built-in sampler types.
    pub fn validation_registry(&self) -> ValidationRegistry {
        ValidationRegistry::with_default_samplers(self.signal_types())
    }

    fn build<'a>(
        &self,
        config: &'a SignalConfig,
        factories: &mut BTreeMap<&'a str, Box<dyn SignalFactory>>,
    ) -> Result<Box<dyn Signal>, BuildError> {
        let signal_type = required_signal_type(config)?;
        let Some(constructor) = self.constructors.get(signal_type) else {
            return Err(BuildError::UnknownSignalType(signal_type.to_owned()));
        };
        match constructor {
            Constructor::Single(build) => build(config),
            Constructor::Factory(create) => factories
                .entry(signal_type)
                .or_insert_with(create)
                .build(config),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalNotification {
    pub id: SignalId,
    pub update: SignalUpdate,
}

/// Per-instrument direct [`MarketDataUpdate`] subscribers partitioned by
/// [`monte_feed::MarketDataUpdatePayload`] kind index (`0..8`), storing
/// pre-resolved topological signal indices.
#[derive(Clone, Debug, Default)]
struct MarketDataInstrumentSubscribers {
    mask: u8,
    by_kind: [Arc<[usize]>; 8],
}

static NEXT_GRAPH_ID: AtomicU64 = AtomicU64::new(1);

/// Output selection for one graph. Signal propagation always visits all
/// dependents, even when their notifications are not requested.
pub struct NotificationFilter {
    graph_id: u64,
    selected: Vec<bool>,
}

pub struct SignalGraph {
    packet_plan: Option<Box<packet::PacketPlan>>,
    batching: bool,
    notification_filter: Option<NotificationFilter>,
    id: u64,
    signals: Vec<Box<dyn Signal>>,
    context: SignalContext,
    order: Vec<SignalId>,
    signal_indices: SignalIndices,
    dependents_by_index: Vec<Dependents>,
    /// Signals that run `on_after_packet` on every packet (e.g. `PreviousPacket`).
    always_after_packet_subscribers: Vec<usize>,
    /// Indexed by signal index: true when a signal is `after_packet_subscribed()`
    /// and opted into `after_packet_only_when_updated()`.
    after_packet_on_update: Vec<bool>,
    /// Update-only subscribers that published a change or requested cleanup.
    dirty_after_packet: PendingSignals,
    before_end_of_packet_subscribers: Vec<usize>,
    time_clock_subscribers: Vec<usize>,
    now_subscribers: Vec<usize>,
    /// Set only when strategies that take different events share this graph.
    event_scopes: Option<event_scope::EventScopes>,
    candle_subscribers: Vec<usize>,
    own_resting_order_subscribers: Vec<usize>,
    feed_subscriptions: BTreeMap<InstrumentId, FeedSubscriptions>,
    /// Union of [`MarketDataUpdateFilter`] bits across all subscribers in the
    /// graph, enabling an O(1) bitmask skip before any map lookup.
    market_data_update_mask: u8,
    /// Pre-sorted (topological order) per-instrument subscribers for direct
    /// [`MarketDataUpdate`] callbacks, partitioned by payload kind, built once
    /// at startup.
    market_data_update_subscribers: FxHashMap<InstrumentId, MarketDataInstrumentSubscribers>,
    /// Dense feed-index-keyed mirror of `market_data_update_subscribers`
    /// populated via [`Self::register_feed_index`] so `MarketDataEngine` avoids
    /// hashing `InstrumentId` a second time on every update.
    market_data_update_subscribers_by_feed: Vec<MarketDataInstrumentSubscribers>,
    /// The sets every propagation schedules into, kept between events so it
    /// does not allocate them again; see `take_pending`.
    value_pending: PendingSignals,
    validity_pending: PendingSignals,
    #[cfg(feature = "profiling")]
    profile: SignalGraphProfile,
}

impl fmt::Debug for SignalGraph {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignalGraph")
            .field("order", &self.order)
            .field("feed_subscriptions", &self.feed_subscriptions)
            .finish_non_exhaustive()
    }
}

impl SignalGraph {
    /// Every signal, in evaluation order.
    pub fn signals(&self) -> impl Iterator<Item = &dyn Signal> + '_ {
        self.signals.iter().map(|signal| signal.as_ref())
    }

    pub fn from_configs(
        configs: &[SignalConfig],
        registry: &SignalRegistry,
    ) -> Result<Self, BuildError> {
        let graph_id = NEXT_GRAPH_ID.fetch_add(1, Ordering::Relaxed);
        let mut signals = BTreeMap::new();

        let mut factories = BTreeMap::new();
        for config in configs {
            let signal = registry.build(config, &mut factories)?;
            let id = signal.id().clone();
            if signals.insert(id.clone(), signal).is_some() {
                return Err(BuildError::DuplicateSignal(id));
            }
        }

        let dependencies = signals
            .iter()
            .map(|(id, signal)| (id.clone(), signal.dependencies().to_vec()))
            .collect::<BTreeMap<_, _>>();

        for (id, deps) in &dependencies {
            for dependency in deps {
                if !signals.contains_key(dependency) {
                    return Err(BuildError::UnknownDependency {
                        signal: id.clone(),
                        dependency: dependency.clone(),
                    });
                }
            }
        }

        let order = topological_order(&dependencies)?;
        let signal_indices = Self::build_signal_indices(&order);
        let dependents_by_index =
            Self::build_dependents_by_index(&signals, &signal_indices, &order);
        let (always_after_packet_subscribers, after_packet_on_update) =
            Self::build_after_packet_subscribers(&signals, &order);
        let before_end_of_packet_subscribers =
            Self::build_before_end_of_packet_subscribers(&signals, &order);
        let time_clock_subscribers = Self::build_time_clock_subscribers(&signals, &order);
        let now_subscribers = Self::build_now_subscribers(&signals, &order);
        let own_resting_order_subscribers =
            Self::build_own_resting_order_subscribers(&signals, &order);
        let feed_subscriptions = Self::build_feed_subscriptions(graph_id, &signals, &order);
        let (market_data_update_mask, market_data_update_subscribers) =
            Self::build_market_data_update_subscribers(&signals, &order);
        let mut context = Self::build_context(&signals, &order, &signal_indices);
        let mut signals = Self::build_ordered_signals(signals, &order);
        for signal in &mut signals {
            signal.resolve_dependencies(&context);
            // Topological order: every input's type is already known.
            context.push_value_type(signal.value_type(&context));
            if signal.adjusted_depth() == [0, 0] {
                continue;
            }
            for instrument in signal.own_resting_order_subscriptions() {
                context
                    .adjusted_books
                    .entry(instrument.clone())
                    .or_default()
                    .request(signal.adjusted_depth());
            }
        }
        let candle_subscribers = signals
            .iter()
            .enumerate()
            .filter_map(|(index, signal)| signal.candle_instrument().map(|_| index))
            .collect();
        let mut runtime = Self {
            packet_plan: None,
            batching: false,
            id: graph_id,
            notification_filter: None,
            signals,
            context,
            order,
            signal_indices,
            dependents_by_index,
            always_after_packet_subscribers,
            after_packet_on_update,
            dirty_after_packet: PendingSignals::default(),
            before_end_of_packet_subscribers,
            time_clock_subscribers,
            now_subscribers,
            event_scopes: None,
            candle_subscribers,
            own_resting_order_subscribers,
            feed_subscriptions,
            market_data_update_mask,
            market_data_update_subscribers,
            market_data_update_subscribers_by_feed: Vec::new(),
            value_pending: PendingSignals::default(),
            validity_pending: PendingSignals::default(),
            #[cfg(feature = "profiling")]
            profile: SignalGraphProfile::default(),
        };
        runtime.initialize_dependency_signals();
        Ok(runtime)
    }

    #[cfg(feature = "profiling")]
    pub fn set_profiling_enabled(&mut self, enabled: bool) {
        self.profile.set_enabled(enabled);
    }

    #[cfg(feature = "profiling")]
    pub fn profile(&self) -> &SignalGraphProfile {
        &self.profile
    }

    #[cfg(feature = "profiling")]
    pub fn reset_profile(&mut self) {
        let enabled = self.profile.enabled();
        self.profile = SignalGraphProfile::default();
        self.profile.set_enabled(enabled);
    }

    pub fn signal_snapshot(&self, id: &SignalId) -> Option<SignalSnapshot> {
        self.context.snapshot(id).cloned()
    }

    pub fn signal_index(&self, id: &SignalId) -> Option<usize> {
        self.context.signal_index(id)
    }

    pub fn signal_snapshot_by_index(&self, index: usize) -> Option<&SignalSnapshot> {
        self.context.snapshot_by_index(index)
    }

    pub fn signal_value_type_by_index(&self, index: usize) -> Option<ValueType> {
        self.context.value_type_by_index(index)
    }

    pub fn signal_value(&self, id: &SignalId) -> Option<SignalValue> {
        self.signal_snapshot(id).map(|snapshot| snapshot.value)
    }

    pub fn is_valid(&self, id: &SignalId) -> bool {
        self.signal_snapshot(id)
            .map(|snapshot| snapshot.is_valid)
            .unwrap_or(false)
    }

    pub fn notification_filter<'a>(
        &self,
        ids: impl Iterator<Item = &'a SignalId>,
    ) -> NotificationFilter {
        let mut selected = vec![false; self.order.len()];
        for id in ids {
            if let Some(index) = self.signal_index(id) {
                selected[index] = true;
            }
        }
        NotificationFilter {
            graph_id: self.id,
            selected,
        }
    }

    /// Swap in the signals to emit notifications for, leaving the previous
    /// selection in `filter`. None emits every notification. Install one for a
    /// whole replay when the caller reads only some signals' notifications, or
    /// swap it back to restore full output.
    pub fn swap_notification_filter(&mut self, filter: &mut Option<NotificationFilter>) {
        assert!(filter.as_ref().is_none_or(|f| f.graph_id == self.id));
        std::mem::swap(&mut self.notification_filter, filter);
    }

    pub fn topological_order(&self) -> &[SignalId] {
        &self.order
    }

    pub fn feed_subscriptions(&self, instrument: &InstrumentId) -> FeedSubscriptions {
        self.feed_subscriptions
            .get(instrument)
            .cloned()
            .unwrap_or_default()
    }

    /// All instruments subscribed to book, trade, or raw market data updates by at least one
    /// signal in the graph, in sorted instrument ID order.
    pub fn subscribed_instruments(&self) -> Vec<InstrumentId> {
        self.feed_subscriptions
            .keys()
            .chain(self.market_data_update_subscribers.keys())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Instruments that `id` or any of its transitive signal dependencies
    /// subscribe to for feed updates.
    pub fn required_instruments_for(&self, id: &SignalId) -> BTreeSet<InstrumentId> {
        let mut instruments = BTreeSet::new();
        let Some(root_index) = self.signal_indices.get(id).copied() else {
            return instruments;
        };
        let mut visited = vec![false; self.signals.len()];
        let mut stack = vec![root_index];
        visited[root_index] = true;
        while let Some(index) = stack.pop() {
            let signal_id = &self.order[index];
            instruments.extend(
                self.signals[index]
                    .market_data_update_subscriptions()
                    .iter()
                    .cloned(),
            );
            for (instrument, subs) in &self.feed_subscriptions {
                if subs.contains_subscriber(signal_id) {
                    instruments.insert(instrument.clone());
                }
            }
            for dependency in self.signals[index].dependencies() {
                if let Some(&dep_index) = self.signal_indices.get(dependency)
                    && !visited[dep_index]
                {
                    visited[dep_index] = true;
                    stack.push(dep_index);
                }
            }
        }
        instruments
    }

    pub fn apply_feed_subscriptions(&self, feed: &mut Feed) {
        let subscriptions = self.feed_subscriptions(feed.instrument());
        *feed.subscriptions_mut() = subscriptions;
    }

    pub fn on_book_update(&mut self, event: &FeedBookUpdate) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_book_update_into(event, &mut notifications);
        notifications
    }

    pub fn on_book_update_into(
        &mut self,
        event: &FeedBookUpdate,
        notifications: &mut Vec<SignalNotification>,
    ) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        self.context.prepare_book_update(event.feed);
        let subs = event.feed.subscriptions();
        if let Some(indices) = subs.book_update_subscriber_indices_for_graph(self.id) {
            self.process_event_for_indices_into(
                indices,
                SignalEventKind::Book,
                notifications,
                |signal, ctx| signal.on_book_update(ctx, event),
            );
        } else {
            self.process_event_for_into(
                subs.book_update_subscribers(),
                SignalEventKind::Book,
                notifications,
                |signal, ctx| signal.on_book_update(ctx, event),
            );
        }
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_book_update(start.elapsed());
        }
    }

    pub fn on_multi_level_book_update(
        &mut self,
        event: &FeedMultiLevelBookUpdate,
    ) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_multi_level_book_update_into(event, &mut notifications);
        notifications
    }

    pub fn on_multi_level_book_update_into(
        &mut self,
        event: &FeedMultiLevelBookUpdate,
        notifications: &mut Vec<SignalNotification>,
    ) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        self.context.prepare_book_update(event.feed);
        let subs = event.feed.subscriptions();
        if let Some(indices) = subs.book_update_subscriber_indices_for_graph(self.id) {
            self.process_event_for_indices_into(
                indices,
                SignalEventKind::Book,
                notifications,
                |signal, ctx| signal.on_multi_level_book_update(ctx, event),
            );
        } else {
            self.process_event_for_into(
                subs.book_update_subscribers(),
                SignalEventKind::Book,
                notifications,
                |signal, ctx| signal.on_multi_level_book_update(ctx, event),
            );
        }
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_book_update(start.elapsed());
        }
    }

    pub fn on_trade_update(&mut self, event: &FeedTradeUpdate) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_trade_update_into(event, &mut notifications);
        notifications
    }

    pub fn on_trade_update_into(
        &mut self,
        event: &FeedTradeUpdate,
        notifications: &mut Vec<SignalNotification>,
    ) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        let subs = event.feed.subscriptions();
        if let Some(indices) = subs.trade_update_subscriber_indices_for_graph(self.id) {
            self.process_event_for_indices_into(
                indices,
                SignalEventKind::Trade,
                notifications,
                |signal, ctx| signal.on_trade_update(ctx, event),
            );
        } else {
            self.process_event_for_into(
                subs.trade_update_subscribers(),
                SignalEventKind::Trade,
                notifications,
                |signal, ctx| signal.on_trade_update(ctx, event),
            );
        }
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_trade_update(start.elapsed());
        }
    }

    pub fn has_market_data_update_subscribers(&self, instrument: &InstrumentId) -> bool {
        self.market_data_update_mask != 0
            && self.market_data_update_subscribers.contains_key(instrument)
    }

    pub fn register_feed_index(&mut self, feed_index: usize, instrument: &InstrumentId) {
        if self.market_data_update_subscribers_by_feed.len() <= feed_index {
            self.market_data_update_subscribers_by_feed
                .resize_with(feed_index + 1, MarketDataInstrumentSubscribers::default);
        }
        self.market_data_update_subscribers_by_feed[feed_index] = self
            .market_data_update_subscribers
            .get(instrument)
            .cloned()
            .unwrap_or_default();
    }

    pub fn has_market_data_update_subscribers_for(&self, event: &MarketDataUpdate) -> bool {
        let kind = MarketDataUpdateFilter::payload_kind_index(&event.payload);
        if (self.market_data_update_mask & (1u8 << kind)) == 0 {
            return false;
        }
        self.market_data_update_subscribers
            .get(&event.header.instrument)
            .is_some_and(|subs| (subs.mask & (1u8 << kind)) != 0)
    }

    pub fn has_market_data_update_subscribers_for_feed(
        &self,
        feed_index: usize,
        event: &MarketDataUpdate,
    ) -> bool {
        let kind = MarketDataUpdateFilter::payload_kind_index(&event.payload);
        if (self.market_data_update_mask & (1u8 << kind)) == 0 {
            return false;
        }
        self.market_data_update_subscribers_by_feed
            .get(feed_index)
            .is_some_and(|subs| (subs.mask & (1u8 << kind)) != 0)
    }

    pub fn on_market_data_update(&mut self, event: &MarketDataUpdate) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_market_data_update_into(event, &mut notifications);
        notifications
    }

    pub fn on_scalar_update(&mut self, event: &FeedScalarUpdate) -> Vec<SignalNotification> {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        let subscribers = event.feed.subscriptions().scalar_update_subscribers();
        let mut notifications = Vec::new();
        self.process_event_for_into(
            subscribers,
            SignalEventKind::Scalar,
            &mut notifications,
            |signal, ctx| signal.on_scalar_update(ctx, event),
        );
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_scalar_update(start.elapsed());
        }
        notifications
    }

    pub fn on_market_data_update_into(
        &mut self,
        event: &MarketDataUpdate,
        notifications: &mut Vec<SignalNotification>,
    ) {
        let kind = MarketDataUpdateFilter::payload_kind_index(&event.payload);
        if (self.market_data_update_mask & (1u8 << kind)) == 0 {
            return;
        }
        let Some(subscribers) = self
            .market_data_update_subscribers
            .get(&event.header.instrument)
            .and_then(|subs| {
                let slice = &subs.by_kind[kind];
                (!slice.is_empty()).then(|| Arc::clone(slice))
            })
        else {
            return;
        };
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        self.process_event_for_indices_into(
            &subscribers,
            SignalEventKind::MarketDataUpdate,
            notifications,
            |signal, ctx| signal.on_market_data_update(ctx, event),
        );
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_market_data_update(start.elapsed());
        }
    }

    pub fn on_market_data_update_for_feed_into(
        &mut self,
        feed_index: usize,
        event: &MarketDataUpdate,
        notifications: &mut Vec<SignalNotification>,
    ) {
        let kind = MarketDataUpdateFilter::payload_kind_index(&event.payload);
        if (self.market_data_update_mask & (1u8 << kind)) == 0 {
            return;
        }
        let Some(subscribers) = self
            .market_data_update_subscribers_by_feed
            .get(feed_index)
            .and_then(|subs| {
                let slice = &subs.by_kind[kind];
                (!slice.is_empty()).then(|| Arc::clone(slice))
            })
        else {
            return;
        };
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        self.process_event_for_indices_into(
            &subscribers,
            SignalEventKind::MarketDataUpdate,
            notifications,
            |signal, ctx| signal.on_market_data_update(ctx, event),
        );
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_market_data_update(start.elapsed());
        }
    }

    pub fn on_after_packet(&mut self) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_after_packet_into(&mut notifications);
        notifications
    }

    pub fn on_after_packet_into(&mut self, notifications: &mut Vec<SignalNotification>) {
        if self.always_after_packet_subscribers.is_empty() && self.dirty_after_packet.is_empty() {
            #[cfg(feature = "profiling")]
            self.profile.end_packet();
            return;
        }
        self.finish_packet(false, notifications);
    }

    fn finish_packet(&mut self, reset_clocks: bool, notifications: &mut Vec<SignalNotification>) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        let (mut value_pending, mut validity_pending) = self.take_pending();
        let mut dirty_after_packet = std::mem::take(&mut self.dirty_after_packet);

        let mut always_pos = 0usize;
        let always_len = self.always_after_packet_subscribers.len();
        loop {
            while always_pos < always_len
                && !self.event_reaches(self.always_after_packet_subscribers[always_pos])
            {
                always_pos += 1;
            }
            let next_always =
                (always_pos < always_len).then(|| self.always_after_packet_subscribers[always_pos]);
            let next_dirty = dirty_after_packet.first();
            let index = match (next_always, next_dirty) {
                (Some(a), Some(d)) if a < d => {
                    always_pos += 1;
                    a
                }
                (Some(a), Some(d)) if a == d => {
                    always_pos += 1;
                    dirty_after_packet.remove(d);
                    a
                }
                (_, Some(d)) => {
                    dirty_after_packet.remove(d);
                    d
                }
                (Some(a), None) => {
                    always_pos += 1;
                    a
                }
                (None, None) => break,
            };
            #[cfg(feature = "profiling")]
            let callback_start = self.profile.enabled().then(Instant::now);
            let update = {
                let signal = self.signals[index].as_mut();
                signal.on_after_packet(&self.context)
            };
            #[cfg(feature = "profiling")]
            if let Some(callback_start) = callback_start {
                self.profile
                    .record_after_packet_callback(&self.order[index], callback_start.elapsed());
            }
            if update.value_dirty || update.validity_changed {
                self.refresh_context_snapshot_for_update(index, update, None, None);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(
                    index,
                    update,
                    &mut value_pending,
                    &mut validity_pending,
                );
            }
        }
        self.dirty_after_packet = dirty_after_packet;

        if reset_clocks {
            for subscriber in 0..self.time_clock_subscribers.len() {
                let index = self.time_clock_subscribers[subscriber];
                let update = self.signals[index].on_time_clock_cleanup(&self.context);
                self.refresh_context_snapshot_for_update(index, update, None, None);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(
                    index,
                    update,
                    &mut value_pending,
                    &mut validity_pending,
                );
            }
        }

        if !value_pending.is_empty() || !validity_pending.is_empty() {
            self.process_after_packet_signal_changes(
                &mut value_pending,
                &mut validity_pending,
                notifications,
            );
        }
        self.restore_pending(value_pending, validity_pending);
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_after_packet(start.elapsed());
        }
        #[cfg(feature = "profiling")]
        self.profile.end_packet();
    }

    pub fn on_before_end_of_packet(&mut self) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_before_end_of_packet_into(&mut notifications);
        notifications
    }

    pub fn on_before_end_of_packet_into(&mut self, notifications: &mut Vec<SignalNotification>) {
        if self.before_end_of_packet_subscribers.is_empty() {
            return;
        }
        let (mut value_pending, mut validity_pending) = self.take_pending();
        let mut propagation_started = false;

        for subscriber_index in 0..self.before_end_of_packet_subscribers.len() {
            let index = self.before_end_of_packet_subscribers[subscriber_index];
            if !self.event_reaches(index) {
                continue;
            }
            // Flush pending dependency updates up through this subscriber's
            // topological index so it sees settled inputs from earlier EOP
            // callbacks and their non-EOP dependents, without eagerly running
            // downstream nodes whose other EOP parents have not fired yet.
            self.process_signal_dependency_changes_up_to(
                index,
                &mut propagation_started,
                &mut value_pending,
                &mut validity_pending,
                notifications,
                None,
            );
            let update = {
                let signal = self.signals[index].as_mut();
                signal.on_before_end_of_packet(&self.context)
            };
            if update.value_dirty || update.validity_changed {
                self.mark_after_packet_dirty(index);
                self.refresh_context_snapshot_for_update(index, update, None, None);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(
                    index,
                    update,
                    &mut value_pending,
                    &mut validity_pending,
                );
            }
        }

        self.process_signal_dependency_changes_up_to(
            usize::MAX,
            &mut propagation_started,
            &mut value_pending,
            &mut validity_pending,
            notifications,
            None,
        );
        self.restore_pending(value_pending, validity_pending);
    }

    pub fn now_ns(&self) -> u64 {
        self.context.now_ns()
    }

    /// Advances `now_ns` to the timestamp of the event about to be applied.
    /// Callers set it before the event's callbacks and leave it alone through
    /// the event's tail, so every callback for one packet sees one value.
    pub fn set_now_ns(&mut self, now_ns: u64) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.set_now_ns_into(now_ns, &mut notifications);
        notifications
    }

    pub fn set_now_ns_into(&mut self, now_ns: u64, notifications: &mut Vec<SignalNotification>) {
        let advances = match &mut self.event_scopes {
            Some(scopes) => scopes.advance(now_ns),
            None => now_ns != self.context.now_ns(),
        };
        self.context.set_now_ns(now_ns);
        if !advances || self.now_subscribers.is_empty() {
            return;
        }
        self.process_subscriber_callbacks_into(
            |graph| &graph.now_subscribers,
            Self::now_advances,
            notifications,
            |signal, ctx| signal.on_now_changed(ctx),
        );
    }

    /// The instruments some signal reads our own resting orders on. A live
    /// strategy hands the graph its orders on each of them.
    pub fn own_resting_order_instruments(&self) -> Vec<InstrumentId> {
        let mut instruments = self
            .own_resting_order_subscribers
            .iter()
            .flat_map(|index| self.signals[*index].own_resting_order_subscriptions())
            .cloned()
            .collect::<Vec<_>>();
        instruments.sort();
        instruments.dedup();
        instruments
    }

    /// Updates this strategy's orders the venue's book shows on `instrument`
    /// in the signal context without notifying subscribers. Used right before
    /// applying a market data packet that updates `instrument`'s book so book
    /// signals recompute once against the new book instead of propagating
    /// against the stale book and then a second time on the packet.
    ///
    /// Callers must only use this when a book update for `instrument` is about
    /// to run; every signal subscribed to `instrument`'s own resting orders
    /// must also subscribe to `instrument`'s book updates so it observes the
    /// staged orders on that book update.
    pub fn set_own_resting_orders_without_notify(
        &mut self,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
    ) -> bool {
        debug_assert!(
            self.own_resting_order_subscribers.iter().all(|index| {
                let signal = &self.signals[*index];
                !signal
                    .own_resting_order_subscriptions()
                    .contains(instrument)
                    || signal.book_update_subscriptions().contains(instrument)
            }),
            "set_own_resting_orders_without_notify requires every own_resting_order_subscriptions subscriber for {instrument} to also subscribe to book_update_subscriptions"
        );
        self.context.set_own_resting_orders(instrument, orders)
    }

    /// Sets this strategy's orders the venue's book shows on `instrument`,
    /// and when they changed, calls the signals that read them. Only a live
    /// strategy calls this: the books signal sampling and simulation replay
    /// were recorded without its orders, so there is nothing to take off.
    /// `feed` is `instrument`'s, if it has one yet: a depth price walks it.
    pub fn set_own_resting_orders(
        &mut self,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
        feed: Option<&Feed>,
    ) -> Vec<SignalNotification> {
        if !self.context.set_own_resting_orders(instrument, orders) {
            return Vec::new();
        }
        self.process_subscriber_callbacks(
            |graph| &graph.own_resting_order_subscribers,
            |signal, ctx| {
                if signal
                    .own_resting_order_subscriptions()
                    .contains(instrument)
                {
                    signal.on_own_resting_orders_update_with_feed(ctx, instrument, feed)
                } else {
                    SignalUpdate::none()
                }
            },
        )
    }

    /// A time-clock tick at `now_ns` on which the clocks with
    /// `intervals_ns` fire. Only the subscribers to one of those intervals
    /// get `on_time_clock`; the rest are not called.
    pub fn on_time_clock(&mut self, now_ns: u64, intervals_ns: &[u64]) -> Vec<SignalNotification> {
        #[cfg(feature = "profiling")]
        self.profile.begin_time_clock();
        let mut notifications = Vec::new();
        self.set_now_ns_into(now_ns, &mut notifications);
        let (mut value_pending, mut validity_pending) = self.take_pending();
        #[cfg(feature = "profiling")]
        let profile_enabled = self.profile.enabled();

        for subscriber_index in 0..self.time_clock_subscribers.len() {
            let index = self.time_clock_subscribers[subscriber_index];
            let interval_matches = self.signals[index]
                .time_clock_interval_ns()
                .is_some_and(|interval_ns| intervals_ns.contains(&interval_ns));
            if !interval_matches {
                continue;
            }
            #[cfg(feature = "profiling")]
            let started = profile_start(profile_enabled);
            let update = {
                let signal = self.signals[index].as_mut();
                signal.on_time_clock(&self.context)
            };
            #[cfg(feature = "profiling")]
            if let Some(started) = started {
                self.profile
                    .record_time_clock_callback(&self.order[index], started.elapsed());
            }
            if update.value_dirty || update.validity_changed {
                self.mark_after_packet_dirty(index);
                self.refresh_context_snapshot_for_update(index, update, None, None);
                self.record_update(&mut notifications, index, update);
                self.schedule_dependents_for_update(
                    index,
                    update,
                    &mut value_pending,
                    &mut validity_pending,
                );
            }
        }

        self.process_signal_dependency_changes(
            &mut value_pending,
            &mut validity_pending,
            &mut notifications,
            None,
        );
        self.restore_pending(value_pending, validity_pending);
        notifications
    }

    pub fn on_time_clock_cleanup(&mut self) -> Vec<SignalNotification> {
        self.process_subscriber_callbacks(
            |graph| &graph.time_clock_subscribers,
            |signal, ctx| signal.on_time_clock_cleanup(ctx),
        )
    }

    fn process_subscriber_callbacks(
        &mut self,
        subscribers: fn(&Self) -> &Vec<usize>,
        callback: impl FnMut(&mut dyn Signal, &SignalContext) -> SignalUpdate,
    ) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.process_subscriber_callbacks_into(
            subscribers,
            Self::event_reaches,
            &mut notifications,
            callback,
        );
        notifications
    }

    fn process_subscriber_callbacks_into(
        &mut self,
        subscribers: fn(&Self) -> &Vec<usize>,
        reaches: fn(&Self, usize) -> bool,
        notifications: &mut Vec<SignalNotification>,
        mut callback: impl FnMut(&mut dyn Signal, &SignalContext) -> SignalUpdate,
    ) {
        let (mut value_pending, mut validity_pending) = self.take_pending();

        for subscriber_index in 0..subscribers(self).len() {
            let index = subscribers(self)[subscriber_index];
            if !reaches(self, index) {
                continue;
            }
            let update = {
                let signal = self.signals[index].as_mut();
                callback(signal, &self.context)
            };
            if update.value_dirty || update.validity_changed {
                self.mark_after_packet_dirty(index);
                self.refresh_context_snapshot_for_update(index, update, None, None);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(
                    index,
                    update,
                    &mut value_pending,
                    &mut validity_pending,
                );
            }
        }

        self.process_signal_dependency_changes(
            &mut value_pending,
            &mut validity_pending,
            notifications,
            None,
        );
        self.restore_pending(value_pending, validity_pending);
    }

    #[inline]
    fn mark_after_packet_dirty(&mut self, index: usize) {
        if self.after_packet_on_update[index] {
            self.dirty_after_packet.insert(index);
        }
    }

    fn process_event_for_indices_into(
        &mut self,
        subscribers: &[usize],
        event_kind: SignalEventKind,
        notifications: &mut Vec<SignalNotification>,
        mut callback: impl FnMut(&mut dyn Signal, &SignalContext) -> SignalUpdate,
    ) {
        if subscribers.is_empty() {
            return;
        }
        self.context.advance_feed_event_id();
        let (mut value_pending, mut validity_pending) = self.take_pending();

        for &index in subscribers {
            #[cfg(feature = "profiling")]
            let callback_start = self.profile.enabled().then(Instant::now);
            let update = {
                let signal = self.signals[index].as_mut();
                callback(signal, &self.context)
            };
            #[cfg(feature = "profiling")]
            if let Some(callback_start) = callback_start {
                let elapsed = callback_start.elapsed();
                self.profile
                    .record_feed_callback(&self.order[index], elapsed);
                self.profile
                    .event_profile_mut(event_kind)
                    .feed_callback
                    .record(elapsed);
            }
            if update.value_dirty || update.validity_changed {
                self.mark_after_packet_dirty(index);
                self.refresh_context_snapshot_for_update(
                    index,
                    update,
                    Some(event_kind),
                    Some(ContextRefreshPhase::Feed),
                );
                #[cfg(feature = "profiling")]
                let phase_start = self.profile.enabled().then(Instant::now);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(
                    index,
                    update,
                    &mut value_pending,
                    &mut validity_pending,
                );
                #[cfg(feature = "profiling")]
                if let Some(phase_start) = phase_start {
                    self.profile
                        .event_profile_mut(event_kind)
                        .feed_record_update
                        .record(phase_start.elapsed());
                }
            } else if self.after_packet_on_update[index]
                && self.signals[index].needs_after_packet_cleanup()
            {
                self.dirty_after_packet.insert(index);
            }
        }

        if !value_pending.is_empty() || !validity_pending.is_empty() {
            #[cfg(feature = "profiling")]
            let phase_start = self.profile.enabled().then(Instant::now);
            self.process_signal_dependency_changes(
                &mut value_pending,
                &mut validity_pending,
                notifications,
                Some(event_kind),
            );
            #[cfg(feature = "profiling")]
            if let Some(phase_start) = phase_start {
                self.profile
                    .event_profile_mut(event_kind)
                    .dependency_total
                    .record(phase_start.elapsed());
            }
        }
        self.restore_pending(value_pending, validity_pending);
    }

    fn process_event_for_into(
        &mut self,
        subscribers: &[SignalId],
        event_kind: SignalEventKind,
        notifications: &mut Vec<SignalNotification>,
        mut callback: impl FnMut(&mut dyn Signal, &SignalContext) -> SignalUpdate,
    ) {
        if subscribers.is_empty() {
            return;
        }
        self.context.advance_feed_event_id();
        let (mut value_pending, mut validity_pending) = self.take_pending();

        // Feed callback phase.
        for id in subscribers {
            let Some(index) = self.signal_indices.get(id).copied() else {
                continue;
            };
            #[cfg(feature = "profiling")]
            let callback_start = self.profile.enabled().then(Instant::now);
            let update = {
                let signal = self.signals[index].as_mut();
                callback(signal, &self.context)
            };
            #[cfg(feature = "profiling")]
            if let Some(callback_start) = callback_start {
                let elapsed = callback_start.elapsed();
                self.profile.record_feed_callback(&id, elapsed);
                self.profile
                    .event_profile_mut(event_kind)
                    .feed_callback
                    .record(elapsed);
            }
            if update.value_dirty || update.validity_changed {
                self.mark_after_packet_dirty(index);
                self.refresh_context_snapshot_for_update(
                    index,
                    update,
                    Some(event_kind),
                    Some(ContextRefreshPhase::Feed),
                );
                #[cfg(feature = "profiling")]
                let phase_start = self.profile.enabled().then(Instant::now);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(
                    index,
                    update,
                    &mut value_pending,
                    &mut validity_pending,
                );
                #[cfg(feature = "profiling")]
                if let Some(phase_start) = phase_start {
                    self.profile
                        .event_profile_mut(event_kind)
                        .feed_record_update
                        .record(phase_start.elapsed());
                }
            } else if self.after_packet_on_update[index]
                && self.signals[index].needs_after_packet_cleanup()
            {
                self.dirty_after_packet.insert(index);
            }
        }

        if !value_pending.is_empty() || !validity_pending.is_empty() {
            #[cfg(feature = "profiling")]
            let phase_start = self.profile.enabled().then(Instant::now);
            self.process_signal_dependency_changes(
                &mut value_pending,
                &mut validity_pending,
                notifications,
                Some(event_kind),
            );
            #[cfg(feature = "profiling")]
            if let Some(phase_start) = phase_start {
                self.profile
                    .event_profile_mut(event_kind)
                    .dependency_total
                    .record(phase_start.elapsed());
            }
        }
        self.restore_pending(value_pending, validity_pending);
    }

    fn initialize_dependency_signals(&mut self) {
        let (mut value_pending, mut validity_pending) = self.take_pending();
        for (index, signal) in self.signals.iter().enumerate() {
            if signal.is_valid() {
                self.schedule_dependents_for_index(index, &mut value_pending);
                self.schedule_dependents_for_index(index, &mut validity_pending);
            }
        }
        let mut notifications = Vec::new();

        self.process_signal_dependency_changes(
            &mut value_pending,
            &mut validity_pending,
            &mut notifications,
            None,
        );
        self.restore_pending(value_pending, validity_pending);
    }

    fn process_signal_dependency_changes(
        &mut self,
        value_pending: &mut PendingSignals,
        validity_pending: &mut PendingSignals,
        notifications: &mut Vec<SignalNotification>,
        event_kind: Option<SignalEventKind>,
    ) {
        let mut propagation_started = false;
        self.process_signal_dependency_changes_up_to(
            usize::MAX,
            &mut propagation_started,
            value_pending,
            validity_pending,
            notifications,
            event_kind,
        );
        if self.batching {
            self.packet_plan.as_mut().unwrap().end_step();
        }
    }

    fn process_signal_dependency_changes_up_to(
        &mut self,
        max_index: usize,
        propagation_started: &mut bool,
        value_pending: &mut PendingSignals,
        validity_pending: &mut PendingSignals,
        notifications: &mut Vec<SignalNotification>,
        _event_kind: Option<SignalEventKind>,
    ) {
        // Signal dependency phase. For each node, value callbacks run before
        // validity callbacks, and any mutation marks that node dirty immediately
        // for downstream nodes later in this same topological propagation.
        #[allow(clippy::while_let_loop)]
        loop {
            #[cfg(feature = "profiling")]
            let phase_start = self.profile.enabled().then(Instant::now);
            let Some((index, dependency_value_dirty, dependency_validity_changed)) =
                Self::pop_next_dependency_up_to(value_pending, validity_pending, max_index)
            else {
                break;
            };
            #[cfg(feature = "profiling")]
            if let (Some(event_kind), Some(phase_start)) = (_event_kind, phase_start) {
                self.profile
                    .event_profile_mut(event_kind)
                    .dependency_dirty_check
                    .record(phase_start.elapsed());
            }
            if !*propagation_started {
                self.context.advance_propagation_id();
                *propagation_started = true;
            }

            if self.batching && self.packet_plan.as_mut().unwrap().defer(index) {
                continue;
            }
            if dependency_value_dirty {
                #[cfg(feature = "profiling")]
                let callback_start = self.profile.enabled().then(Instant::now);
                let update = {
                    let signal = self.signals[index].as_mut();
                    signal.on_signal_update(&self.context)
                };
                #[cfg(feature = "profiling")]
                if let Some(callback_start) = callback_start {
                    let elapsed = callback_start.elapsed();
                    self.profile
                        .record_signal_update(&self.order[index], elapsed);
                    if let Some(event_kind) = _event_kind {
                        self.profile
                            .event_profile_mut(event_kind)
                            .dependency_value_callback
                            .record(elapsed);
                    }
                }
                if update.value_dirty || update.validity_changed {
                    self.mark_after_packet_dirty(index);
                }
                self.refresh_context_snapshot_for_update(
                    index,
                    update,
                    _event_kind,
                    Some(ContextRefreshPhase::DependencyValue),
                );
                #[cfg(feature = "profiling")]
                let phase_start = self.profile.enabled().then(Instant::now);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(index, update, value_pending, validity_pending);
                #[cfg(feature = "profiling")]
                if let (Some(event_kind), Some(phase_start)) = (_event_kind, phase_start) {
                    self.profile
                        .event_profile_mut(event_kind)
                        .dependency_value_record_update
                        .record(phase_start.elapsed());
                }
            }

            if dependency_validity_changed {
                #[cfg(feature = "profiling")]
                let callback_start = self.profile.enabled().then(Instant::now);
                let update = {
                    let signal = self.signals[index].as_mut();
                    signal.on_signal_valid_update(&self.context)
                };
                #[cfg(feature = "profiling")]
                if let Some(callback_start) = callback_start {
                    let elapsed = callback_start.elapsed();
                    self.profile
                        .record_signal_valid_update(&self.order[index], elapsed);
                    if let Some(event_kind) = _event_kind {
                        self.profile
                            .event_profile_mut(event_kind)
                            .dependency_valid_callback
                            .record(elapsed);
                    }
                }
                if update.value_dirty || update.validity_changed {
                    self.mark_after_packet_dirty(index);
                }
                self.refresh_context_snapshot_for_update(
                    index,
                    update,
                    _event_kind,
                    Some(ContextRefreshPhase::DependencyValid),
                );
                #[cfg(feature = "profiling")]
                let phase_start = self.profile.enabled().then(Instant::now);
                self.record_update(notifications, index, update);
                self.schedule_dependents_for_update(index, update, value_pending, validity_pending);
                #[cfg(feature = "profiling")]
                if let (Some(event_kind), Some(phase_start)) = (_event_kind, phase_start) {
                    self.profile
                        .event_profile_mut(event_kind)
                        .dependency_valid_record_update
                        .record(phase_start.elapsed());
                }
            }
        }
    }

    fn process_after_packet_signal_changes(
        &mut self,
        value_pending: &mut PendingSignals,
        validity_pending: &mut PendingSignals,
        notifications: &mut Vec<SignalNotification>,
    ) {
        // One set for both kinds of change, run in place in the value set so
        // it keeps its capacity for the next propagation.
        value_pending.append(validity_pending);
        let pending = value_pending;

        while let Some(index) = Self::pop_next_pending(pending) {
            let signal = self.signals[index].as_mut();
            #[cfg(feature = "profiling")]
            let callback_start = self.profile.enabled().then(Instant::now);
            let update = signal.on_after_packet_signal_changed(&self.context);
            #[cfg(feature = "profiling")]
            if let Some(callback_start) = callback_start {
                self.profile.record_after_packet_signal_change(
                    &self.order[index],
                    callback_start.elapsed(),
                );
            }
            self.refresh_context_snapshot_for_update(index, update, None, None);
            self.record_update(notifications, index, update);
            if update.value_dirty || update.validity_changed {
                self.schedule_dependents_for_index(index, pending);
            }
        }
    }

    fn build_signal_indices(order: &[SignalId]) -> SignalIndices {
        order
            .iter()
            .enumerate()
            .map(|(index, id)| (id.clone(), index))
            .collect()
    }

    fn build_dependents_by_index(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        signal_indices: &SignalIndices,
        order: &[SignalId],
    ) -> Vec<Dependents> {
        let mut dependents_by_index: Vec<Dependents> = Vec::new();
        dependents_by_index.resize_with(order.len(), Dependents::default);
        for (index, id) in order.iter().enumerate() {
            let signal = &signals[id];
            let gating_clock = signal.gating_clock().map(|clock| {
                assert!(
                    signal.dependencies().contains(clock),
                    "{id}: gating clock {clock} is not one of its dependencies"
                );
                signal_indices[clock]
            });
            for dependency in signal.dependencies() {
                dependents_by_index[signal_indices[dependency]].insert(index, gating_clock);
            }
        }
        dependents_by_index
    }

    fn build_after_packet_subscribers(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> (Vec<usize>, Vec<bool>) {
        let mut always = Vec::new();
        let mut on_update = vec![false; order.len()];
        for (index, id) in order.iter().enumerate() {
            if let Some(signal) = signals.get(id)
                && signal.after_packet_subscribed()
            {
                if signal.after_packet_only_when_updated() {
                    on_update[index] = true;
                } else {
                    always.push(index);
                }
            }
        }
        (always, on_update)
    }

    fn build_before_end_of_packet_subscribers(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> Vec<usize> {
        order
            .iter()
            .enumerate()
            .filter_map(|(index, id)| {
                signals
                    .get(id)
                    .is_some_and(|signal| signal.before_end_of_packet_subscribed())
                    .then_some(index)
            })
            .collect()
    }

    fn build_time_clock_subscribers(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> Vec<usize> {
        order
            .iter()
            .enumerate()
            .filter_map(|(index, id)| {
                signals
                    .get(id)
                    .is_some_and(|signal| signal.time_clock_interval_ns().is_some())
                    .then_some(index)
            })
            .collect()
    }
    fn build_now_subscribers(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> Vec<usize> {
        order
            .iter()
            .enumerate()
            .filter_map(|(index, id)| {
                signals
                    .get(id)
                    .is_some_and(|signal| signal.now_subscribed())
                    .then_some(index)
            })
            .collect()
    }

    fn build_own_resting_order_subscribers(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> Vec<usize> {
        order
            .iter()
            .enumerate()
            .filter_map(|(index, id)| {
                signals
                    .get(id)
                    .is_some_and(|signal| !signal.own_resting_order_subscriptions().is_empty())
                    .then_some(index)
            })
            .collect()
    }

    /// The graph's pending sets, empty, for one propagation to schedule into.
    /// The propagation runs until both are empty again and then hands them
    /// back with `restore_pending`.
    fn take_pending(&mut self) -> (PendingSignals, PendingSignals) {
        (
            std::mem::take(&mut self.value_pending),
            std::mem::take(&mut self.validity_pending),
        )
    }

    fn restore_pending(&mut self, value_pending: PendingSignals, validity_pending: PendingSignals) {
        debug_assert!(value_pending.is_empty() && validity_pending.is_empty());
        self.value_pending = value_pending;
        self.validity_pending = validity_pending;
    }

    fn schedule_dependents_for_update(
        &self,
        index: usize,
        update: SignalUpdate,
        value_pending: &mut PendingSignals,
        validity_pending: &mut PendingSignals,
    ) {
        if update.value_dirty {
            self.schedule_dependents_for_index(index, value_pending);
        }
        if update.validity_changed {
            self.schedule_dependents_for_index(index, validity_pending);
        }
    }

    fn schedule_dependents_for_index(&self, index: usize, pending: &mut PendingSignals) {
        self.dependents_by_index[index].schedule(&self.context.numeric, pending);
    }

    fn pop_next_dependency_up_to(
        value_pending: &mut PendingSignals,
        validity_pending: &mut PendingSignals,
        max_index: usize,
    ) -> Option<(usize, bool, bool)> {
        let next = match (value_pending.first(), validity_pending.first()) {
            (Some(value), Some(validity)) => Some(value.min(validity)),
            (Some(value), None) => Some(value),
            (None, Some(validity)) => Some(validity),
            (None, None) => None,
        }?;
        if next > max_index {
            return None;
        }
        let value_dirty = value_pending.remove(next);
        let validity_changed = validity_pending.remove(next);
        Some((next, value_dirty, validity_changed))
    }

    fn pop_next_pending(pending: &mut PendingSignals) -> Option<usize> {
        let next = pending.first()?;
        pending.remove(next);
        Some(next)
    }

    fn build_feed_subscriptions(
        graph_id: u64,
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> BTreeMap<InstrumentId, FeedSubscriptions> {
        let mut subscriptions = BTreeMap::new();
        for (index, id) in order.iter().enumerate() {
            let signal = signals.get(id).expect("topological id exists");
            for instrument in signal.book_update_subscriptions() {
                subscriptions
                    .entry(instrument.clone())
                    .or_insert_with(FeedSubscriptions::new)
                    .subscribe_book_updates_with_index(graph_id, id.clone(), index);
            }
            for instrument in signal.trade_update_subscriptions() {
                subscriptions
                    .entry(instrument.clone())
                    .or_insert_with(FeedSubscriptions::new)
                    .subscribe_trade_updates_with_index(graph_id, id.clone(), index);
            }
            for instrument in signal.scalar_update_subscriptions() {
                subscriptions
                    .entry(instrument.clone())
                    .or_insert_with(FeedSubscriptions::new)
                    .subscribe_scalar_updates(id.clone());
            }
        }
        subscriptions
    }

    fn build_market_data_update_subscribers(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> (u8, FxHashMap<InstrumentId, MarketDataInstrumentSubscribers>) {
        let mut global_mask = 0u8;
        let mut grouped: FxHashMap<InstrumentId, (u8, [Vec<usize>; 8])> = FxHashMap::default();
        for (index, id) in order.iter().enumerate() {
            let signal = signals.get(id).expect("topological id exists");
            let subs = signal.market_data_update_subscriptions();
            if subs.is_empty() {
                continue;
            }
            let filter = signal.market_data_update_filter();
            if filter.bits() == 0 {
                continue;
            }
            global_mask |= filter.bits();
            for instrument in subs {
                let (inst_mask, by_kind) = grouped
                    .entry(instrument.clone())
                    .or_insert_with(|| (0, std::array::from_fn(|_| Vec::new())));
                *inst_mask |= filter.bits();
                for (kind, list) in by_kind.iter_mut().enumerate() {
                    if filter.contains_kind_index(kind) && !list.contains(&index) {
                        list.push(index);
                    }
                }
            }
        }
        let map = grouped
            .into_iter()
            .map(|(instrument, (mask, by_kind))| {
                let by_kind = by_kind.map(Arc::<[usize]>::from);
                (
                    instrument,
                    MarketDataInstrumentSubscribers { mask, by_kind },
                )
            })
            .collect();
        (global_mask, map)
    }

    fn record_update(
        &self,
        notifications: &mut Vec<SignalNotification>,
        index: usize,
        update: SignalUpdate,
    ) {
        if (update.value_dirty || update.validity_changed)
            && self
                .notification_filter
                .as_ref()
                .is_none_or(|filter| filter.selected[index])
        {
            notifications.push(SignalNotification {
                id: self.order[index].clone(),
                update,
            });
        }
    }

    fn build_context(
        signals: &BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
        signal_indices: &SignalIndices,
    ) -> SignalContext {
        let snapshots = order
            .iter()
            .map(|id| {
                let signal = signals.get(id).expect("topological id exists");
                SignalSnapshot {
                    value: signal.value(),
                    is_valid: signal.is_valid(),
                }
            })
            .collect();
        SignalContext::new(signal_indices.clone(), snapshots)
    }

    fn build_ordered_signals(
        mut signals: BTreeMap<SignalId, Box<dyn Signal>>,
        order: &[SignalId],
    ) -> Vec<Box<dyn Signal>> {
        order
            .iter()
            .map(|id| signals.remove(id).expect("topological id exists"))
            .collect()
    }

    fn refresh_context_snapshot(&mut self, index: usize) {
        let snapshot = {
            let signal = &self.signals[index];
            SignalSnapshot {
                value: signal.value(),
                is_valid: signal.is_valid(),
            }
        };
        self.context.update_snapshot(index, snapshot);
    }

    fn refresh_context_snapshot_for_update(
        &mut self,
        index: usize,
        update: SignalUpdate,
        event_kind: Option<SignalEventKind>,
        phase: Option<ContextRefreshPhase>,
    ) {
        #[cfg(not(feature = "profiling"))]
        let _ = (event_kind, phase);
        if !update.has_changes() {
            #[cfg(feature = "profiling")]
            {
                if self.profile.enabled() {
                    self.profile.context_refresh_skipped += 1;
                }
            }
            return;
        }
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        if self.batching {
            self.packet_plan
                .as_mut()
                .unwrap()
                .remember(index, &self.context);
        }
        self.refresh_context_snapshot(index);
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            let elapsed = start.elapsed();
            self.profile.context_refresh.record(elapsed);
            if let (Some(event_kind), Some(phase)) = (event_kind, phase) {
                let event_profile = self.profile.event_profile_mut(event_kind);
                match phase {
                    ContextRefreshPhase::Feed => {
                        event_profile.feed_context_refresh.record(elapsed);
                    }
                    ContextRefreshPhase::DependencyValue => {
                        event_profile
                            .dependency_value_context_refresh
                            .record(elapsed);
                    }
                    ContextRefreshPhase::DependencyValid => {
                        event_profile
                            .dependency_valid_context_refresh
                            .record(elapsed);
                    }
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum BuildError {
    MissingField {
        signal: Option<SignalId>,
        field: String,
    },
    InvalidField {
        signal: Option<SignalId>,
        field: String,
        message: String,
    },
    UnknownSignalType(String),
    DuplicateSignal(SignalId),
    UnknownDependency {
        signal: SignalId,
        dependency: SignalId,
    },
    DependencyCycle(Vec<SignalId>),
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingField { signal, field } => {
                write!(f, "{} missing field {field}", display_signal(signal))
            }
            Self::InvalidField {
                signal,
                field,
                message,
            } => {
                write!(
                    f,
                    "{} invalid field {field}: {message}",
                    display_signal(signal)
                )
            }
            Self::UnknownSignalType(signal_type) => {
                write!(f, "unknown signal type {signal_type}")
            }
            Self::DuplicateSignal(id) => write!(f, "duplicate signal {id}"),
            Self::UnknownDependency { signal, dependency } => {
                write!(f, "signal {signal} depends on unknown signal {dependency}")
            }
            Self::DependencyCycle(cycle) => {
                let cycle = cycle
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" -> ");
                write!(f, "signal dependency cycle detected: {cycle}")
            }
        }
    }
}

impl std::error::Error for BuildError {}

pub trait MutableSignalState {
    fn value_mut(&mut self) -> &mut SignalValue;
    fn valid_mut(&mut self) -> &mut bool;

    fn set_number_and_validity(&mut self, next: Option<f64>) -> SignalUpdate {
        self.set_value_and_validity(next.map(SignalValue::Number))
    }

    fn set_value_and_validity(&mut self, next: Option<SignalValue>) -> SignalUpdate {
        let old_value = self.value_mut().clone();
        let old_validity = *self.valid_mut();
        let (new_value, new_validity) = match next {
            Some(value) => (value, true),
            None => (old_value.clone(), false),
        };

        *self.value_mut() = new_value.clone();
        *self.valid_mut() = new_validity;

        SignalUpdate {
            value_dirty: old_value != new_value,
            validity_changed: old_validity != new_validity,
        }
    }
}

pub fn required_id(config: &SignalConfig) -> Result<SignalId, BuildError> {
    config.id.clone().ok_or_else(|| BuildError::MissingField {
        signal: None,
        field: "id".to_owned(),
    })
}

fn required_signal_type(config: &SignalConfig) -> Result<&str, BuildError> {
    config
        .signal_type
        .as_deref()
        .ok_or_else(|| BuildError::MissingField {
            signal: config.id.clone(),
            field: "type".to_owned(),
        })
}

pub fn required_string_param(config: &SignalConfig, field: &str) -> Result<String, BuildError> {
    match config.params.get(field) {
        Some(Value::String(value)) => Ok(value.clone()),
        Some(_) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a string".to_owned(),
        }),
        None => Err(BuildError::MissingField {
            signal: config.id.clone(),
            field: field.to_owned(),
        }),
    }
}

pub fn required_f64_param(config: &SignalConfig, field: &str) -> Result<f64, BuildError> {
    match config.params.get(field).and_then(Value::as_f64) {
        Some(value) => Ok(value),
        None if config.params.contains_key(field) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a number".to_owned(),
        }),
        None => Err(BuildError::MissingField {
            signal: config.id.clone(),
            field: field.to_owned(),
        }),
    }
}

pub fn optional_f64_param(config: &SignalConfig, field: &str) -> Result<Option<f64>, BuildError> {
    match config.params.get(field).and_then(Value::as_f64) {
        Some(value) => Ok(Some(value)),
        None if config.params.contains_key(field) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a number".to_owned(),
        }),
        None => Ok(None),
    }
}

pub fn optional_bool_param(
    config: &SignalConfig,
    field: &str,
    default: bool,
) -> Result<bool, BuildError> {
    match config.params.get(field).and_then(Value::as_bool) {
        Some(value) => Ok(value),
        None if config.params.contains_key(field) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a boolean".to_owned(),
        }),
        None => Ok(default),
    }
}

pub fn optional_usize_param(
    config: &SignalConfig,
    field: &str,
    default: usize,
) -> Result<usize, BuildError> {
    match config.params.get(field).and_then(Value::as_u64) {
        Some(value) => usize::try_from(value).map_err(|_| BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must fit in usize".to_owned(),
        }),
        None if config.params.contains_key(field) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a non-negative integer".to_owned(),
        }),
        None => Ok(default),
    }
}

pub fn required_usize_param(config: &SignalConfig, field: &str) -> Result<usize, BuildError> {
    match config.params.get(field).and_then(Value::as_u64) {
        Some(value) => usize::try_from(value).map_err(|_| BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must fit in usize".to_owned(),
        }),
        None if config.params.contains_key(field) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a non-negative integer".to_owned(),
        }),
        None => Err(BuildError::MissingField {
            signal: config.id.clone(),
            field: field.to_owned(),
        }),
    }
}

pub fn required_f64_array_param(
    config: &SignalConfig,
    field: &str,
) -> Result<Vec<f64>, BuildError> {
    let Some(Value::Array(values)) = config.params.get(field) else {
        return if config.params.contains_key(field) {
            Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: field.to_owned(),
                message: "must be an array".to_owned(),
            })
        } else {
            Err(BuildError::MissingField {
                signal: config.id.clone(),
                field: field.to_owned(),
            })
        };
    };

    values
        .iter()
        .map(|value| {
            value.as_f64().ok_or_else(|| BuildError::InvalidField {
                signal: config.id.clone(),
                field: field.to_owned(),
                message: "array values must be numbers".to_owned(),
            })
        })
        .collect()
}

pub fn required_signal_id_array_param(
    config: &SignalConfig,
    field: &str,
) -> Result<Vec<SignalId>, BuildError> {
    let Some(Value::Array(values)) = config.params.get(field) else {
        return if config.params.contains_key(field) {
            Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: field.to_owned(),
                message: "must be an array".to_owned(),
            })
        } else {
            Err(BuildError::MissingField {
                signal: config.id.clone(),
                field: field.to_owned(),
            })
        };
    };

    values
        .iter()
        .map(|value| match value {
            Value::String(value) => Ok(SignalId::from(value.as_str())),
            _ => Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: field.to_owned(),
                message: "array values must be signal id strings".to_owned(),
            }),
        })
        .collect()
}

pub fn required_signal_id_param(
    config: &SignalConfig,
    field: &str,
) -> Result<SignalId, BuildError> {
    match config.params.get(field) {
        Some(Value::String(value)) => Ok(SignalId::from(value.as_str())),
        Some(_) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a signal id string".to_owned(),
        }),
        None => Err(BuildError::MissingField {
            signal: config.id.clone(),
            field: field.to_owned(),
        }),
    }
}

pub fn optional_signal_id_param(
    config: &SignalConfig,
    field: &str,
) -> Result<Option<SignalId>, BuildError> {
    match config.params.get(field) {
        Some(Value::String(value)) => Ok(Some(SignalId::from(value.as_str()))),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a signal id string or null".to_owned(),
        }),
    }
}

fn topological_order(
    dependencies: &BTreeMap<SignalId, Vec<SignalId>>,
) -> Result<Vec<SignalId>, BuildError> {
    let mut states = BTreeMap::new();
    let mut stack = Vec::new();
    let mut order = Vec::new();

    for id in dependencies.keys() {
        visit(id, dependencies, &mut states, &mut stack, &mut order)?;
    }

    Ok(order)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VisitState {
    Visiting,
    Visited,
}

fn visit(
    id: &SignalId,
    dependencies: &BTreeMap<SignalId, Vec<SignalId>>,
    states: &mut BTreeMap<SignalId, VisitState>,
    stack: &mut Vec<SignalId>,
    order: &mut Vec<SignalId>,
) -> Result<(), BuildError> {
    match states.get(id) {
        Some(VisitState::Visited) => return Ok(()),
        Some(VisitState::Visiting) => {
            let start = stack
                .iter()
                .position(|stacked_id| stacked_id == id)
                .unwrap_or(0);
            let mut cycle = stack[start..].to_vec();
            cycle.push(id.clone());
            return Err(BuildError::DependencyCycle(cycle));
        }
        None => {}
    }

    states.insert(id.clone(), VisitState::Visiting);
    stack.push(id.clone());

    if let Some(deps) = dependencies.get(id) {
        for dependency in deps {
            visit(dependency, dependencies, states, stack, order)?;
        }
    }

    stack.pop();
    states.insert(id.clone(), VisitState::Visited);
    order.push(id.clone());
    Ok(())
}

fn display_signal(signal: &Option<SignalId>) -> String {
    signal
        .as_ref()
        .map(|id| format!("signal {id}"))
        .unwrap_or_else(|| "signal".to_owned())
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use monte_core::Side;
    use monte_feed::{BookUpdate, Feed, FeedBookLevel, FeedBookUpdate};

    // Each trade makes the clock valid again with the same value of one.
    pub(crate) fn validity_clock_inputs() -> Vec<SignalConfig> {
        vec![
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", Value::String("EX.B".to_owned()))],
            ),
            signal_config(
                "TradeAttrImpulse:qty",
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("quantity".to_owned())),
                ],
            ),
            signal_config(
                "Constant:one",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
            signal_config("Invalid:off", "Invalid", vec![]),
            signal_config(
                "Cond:clock",
                "Cond",
                vec![
                    (
                        "condition",
                        Value::String("TradeAttrImpulse:qty".to_owned()),
                    ),
                    ("signal_if_true", Value::String("Constant:one".to_owned())),
                    ("signal_if_false", Value::String("Invalid:off".to_owned())),
                ],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(3.0))],
            ),
        ]
    }

    pub(crate) fn trade_attr_input(attr: &str) -> SignalConfig {
        signal_config(
            &format!("TradeAttrImpulse:{attr}"),
            "TradeAttrImpulse",
            vec![
                ("instrument", Value::String("EX.A".to_owned())),
                ("attr", Value::String(attr.to_owned())),
            ],
        )
    }

    pub(crate) fn signal_config(
        id: &str,
        signal_type: &str,
        params: Vec<(&str, Value)>,
    ) -> SignalConfig {
        SignalConfig {
            id: Some(SignalId::from(id)),
            signal_type: Some(signal_type.to_owned()),
            params: params
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect(),
        }
    }

    pub(crate) fn apply_book(
        runtime: &mut SignalGraph,
        instrument: &str,
        bid: f64,
        ask: f64,
    ) -> Vec<SignalNotification> {
        apply_book_from_levels(runtime, instrument, vec![(bid, 1.0)], vec![(ask, 1.0)])
    }

    pub(crate) fn apply_book_from_levels(
        runtime: &mut SignalGraph,
        instrument: &str,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    ) -> Vec<SignalNotification> {
        let mut feed = Feed::from_levels(
            instrument,
            bids.into_iter()
                .map(|(price, quantity)| FeedBookLevel::aggregate(price, quantity))
                .collect::<Vec<_>>(),
            asks.into_iter()
                .map(|(price, quantity)| FeedBookLevel::aggregate(price, quantity))
                .collect::<Vec<_>>(),
        );
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_book_update(&FeedBookUpdate::new(
            &feed,
            BookUpdate::new(1, Side::Buy, 0.0, 0.0, 0.0),
        ))
    }

    pub(crate) fn assert_notification(
        notifications: &[SignalNotification],
        id: &str,
        value_dirty: bool,
        validity_changed: bool,
    ) {
        assert!(
            notifications.iter().any(|notification| {
                notification.id == SignalId::from(id)
                    && notification.update
                        == SignalUpdate {
                            value_dirty,
                            validity_changed,
                        }
            }),
            "missing notification {id} value_dirty={value_dirty} validity_changed={validity_changed}; got {notifications:?}"
        );
    }

    pub(crate) fn assert_signal_number_close(runtime: &SignalGraph, id: &str, expected: f64) {
        let actual = match runtime.signal_value(&SignalId::from(id)) {
            Some(SignalValue::Number(value)) => value,
            value => panic!("expected numeric signal value for {id}, got {value:?}"),
        };
        assert!(
            (actual - expected).abs() < 1e-12,
            "expected {id} to be {expected}, got {actual}"
        );
    }
}

#[cfg(test)]
mod tests;
