use crate::feed_policy::FeedPolicyOverride;
use crate::feeds::{FeedIndex, Feeds};
use crate::market_data::*;
use monte_config::{FeedConfig, FeedSettings, SignalConfig};
use monte_core::{BookEvent, InstrumentId, SignalId, Timestamp};
use monte_feed::{
    BookUpdate, CrossingEvidence, DEFAULT_MAX_BOOK_DEPTH_BPS, Feed, FeedBookUpdate,
    FeedMultiLevelBookUpdate, FeedScalarUpdate, FeedTradeUpdate, MultiLevelBookUpdate,
    OrderBookUpdate, ScalarUpdate, StaleOrderRemoval, TradeUpdate,
};
use monte_signals::{
    BuildError as SignalGraphBuildError, OwnRestingOrders, SignalGraph, SignalNotification,
    SignalRegistry, SignalSnapshot,
};
#[cfg(feature = "profiling")]
use monte_signals::{SignalEventPhaseProfile, SignalGraphProfile, TimedCounter};
#[cfg(feature = "profiling")]
use monte_signals::{
    format_profile_duration as format_duration, format_profile_ns as format_ns,
    write_indented_profile_counter_line, write_profile_counter_line as write_counter_line,
};
use serde_json::Value;
use std::collections::BTreeMap;
#[cfg(feature = "profiling")]
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "profiling")]
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub enum MarketDataEngineCycle {
    Book {
        update: BookCycleUpdate,
        signal_notifications: Vec<SignalNotification>,
    },
    MultiLevelBook {
        update: MultiLevelBookCycleUpdate,
        signal_notifications: Vec<SignalNotification>,
    },
    Trade {
        update: TradeCycleUpdate,
        signal_notifications: Vec<SignalNotification>,
    },
    Scalar {
        update: ScalarCycleUpdate,
        signal_notifications: Vec<SignalNotification>,
    },
}

/// The book update a cycle applied, without the feed it left.
///
/// An update's steps change the engine's feed in place, and signals read it
/// at each step, so a cycle kept past its step has no feed to show. A caller
/// that needs the feed as a cycle left it reads it as the cycle is made,
/// through [`MarketDataEngine::on_update_observing`].
#[derive(Clone, Debug)]
pub struct BookCycleUpdate {
    pub instrument: InstrumentId,
    /// Source book update when the exchange emitted one; `None` for a
    /// synthetic cycle, where only the feed state changed locally.
    pub update: Option<BookUpdate>,
    pub is_synthetic: bool,
    pub timestamp: Timestamp,
}

impl From<FeedBookUpdate<'_>> for BookCycleUpdate {
    fn from(update: FeedBookUpdate<'_>) -> Self {
        Self {
            instrument: update.feed.instrument().clone(),
            update: update.update,
            is_synthetic: update.is_synthetic,
            timestamp: update.timestamp,
        }
    }
}

/// The multi-level book update or snapshot a cycle applied, without the feed
/// it left, as for [`BookCycleUpdate`].
#[derive(Clone, Debug)]
pub struct MultiLevelBookCycleUpdate {
    pub instrument: InstrumentId,
    pub updates: Vec<BookUpdate>,
    pub is_snapshot: bool,
    pub timestamp: Timestamp,
}

impl From<FeedMultiLevelBookUpdate<'_>> for MultiLevelBookCycleUpdate {
    fn from(update: FeedMultiLevelBookUpdate<'_>) -> Self {
        Self {
            instrument: update.feed.instrument().clone(),
            updates: update.updates,
            is_snapshot: update.is_snapshot,
            timestamp: update.timestamp,
        }
    }
}

/// The trade a cycle applied, without the feed it left, as for
/// [`BookCycleUpdate`].
#[derive(Clone, Debug)]
pub struct TradeCycleUpdate {
    pub instrument: InstrumentId,
    pub update: TradeUpdate,
}

impl From<FeedTradeUpdate<'_>> for TradeCycleUpdate {
    fn from(update: FeedTradeUpdate<'_>) -> Self {
        Self {
            instrument: update.feed.instrument().clone(),
            update: update.update,
        }
    }
}

/// The scalar update a cycle applied, without the feed it left, as for
/// [`TradeCycleUpdate`].
#[derive(Clone, Debug)]
pub struct ScalarCycleUpdate {
    pub instrument: InstrumentId,
    pub update: ScalarUpdate,
}

impl From<FeedScalarUpdate<'_>> for ScalarCycleUpdate {
    fn from(update: FeedScalarUpdate<'_>) -> Self {
        Self {
            instrument: update.feed.instrument().clone(),
            update: update.update,
        }
    }
}

/// Where an applied update's results go.
///
/// Signals always read the engine's own feed at each step. A caller that
/// keeps cycles gets each without a feed, and may observe the feed as each
/// cycle is made; one that reads only the notifications, as replay does for
/// every update, gets no cycle at all.
enum CycleSink<'a> {
    Cycles {
        cycles: &'a mut Vec<MarketDataEngineCycle>,
        observe: Option<&'a mut dyn FnMut(&Feed)>,
        lead_notifications: Option<Vec<SignalNotification>>,
    },
    Notifications(&'a mut Vec<SignalNotification>),
}

impl CycleSink<'_> {
    fn cycles(cycles: &mut Vec<MarketDataEngineCycle>) -> CycleSink<'_> {
        CycleSink::Cycles {
            cycles,
            observe: None,
            lead_notifications: None,
        }
    }

    fn take_lead_notifications(&mut self) -> Option<Vec<SignalNotification>> {
        match self {
            Self::Cycles {
                lead_notifications, ..
            } => lead_notifications.take(),
            Self::Notifications(_) => None,
        }
    }

    fn keep(&mut self, feed: &Feed, cycle: impl FnOnce() -> MarketDataEngineCycle) {
        let Self::Cycles {
            cycles, observe, ..
        } = self
        else {
            unreachable!("notifications keep no cycle");
        };
        if let Some(observe) = observe {
            observe(feed);
        }
        cycles.push(cycle());
    }

    fn push_book(
        &mut self,
        update: FeedBookUpdate<'_>,
        signal_notifications: Vec<SignalNotification>,
    ) {
        self.keep(update.feed, || MarketDataEngineCycle::Book {
            update: update.into(),
            signal_notifications,
        });
    }

    fn push_multi_level_book(
        &mut self,
        update: FeedMultiLevelBookUpdate<'_>,
        signal_notifications: Vec<SignalNotification>,
    ) {
        self.keep(update.feed, || MarketDataEngineCycle::MultiLevelBook {
            update: update.into(),
            signal_notifications,
        });
    }

    fn push_trade(
        &mut self,
        update: FeedTradeUpdate<'_>,
        signal_notifications: Vec<SignalNotification>,
    ) {
        self.keep(update.feed, || MarketDataEngineCycle::Trade {
            update: update.into(),
            signal_notifications,
        });
    }

    fn scalar(
        &mut self,
        update: FeedScalarUpdate<'_>,
        signal_notifications: Vec<SignalNotification>,
    ) {
        match self {
            Self::Notifications(all) => append_notifications(all, signal_notifications),
            _ => self.keep(update.feed, || MarketDataEngineCycle::Scalar {
                update: update.into(),
                signal_notifications,
            }),
        }
    }
}

/// Append `notifications` to `all`, taking the `Vec` when `all` is empty.
fn append_notifications(all: &mut Vec<SignalNotification>, notifications: Vec<SignalNotification>) {
    if all.is_empty() {
        *all = notifications;
    } else {
        all.extend(notifications);
    }
}

impl MarketDataEngineCycle {
    pub fn timestamp(&self) -> Timestamp {
        match self {
            Self::Book { update, .. } => update.timestamp,
            Self::MultiLevelBook { update, .. } => update.timestamp,
            Self::Trade { update, .. } => update.update.timestamp,
            Self::Scalar { update, .. } => update.update.timestamp,
        }
    }

    pub fn instrument(&self) -> &InstrumentId {
        match self {
            Self::Book { update, .. } => &update.instrument,
            Self::MultiLevelBook { update, .. } => &update.instrument,
            Self::Trade { update, .. } => &update.instrument,
            Self::Scalar { update, .. } => &update.instrument,
        }
    }

    pub fn into_signal_notifications(self) -> Vec<SignalNotification> {
        match self {
            Self::Book {
                signal_notifications,
                ..
            }
            | Self::MultiLevelBook {
                signal_notifications,
                ..
            }
            | Self::Trade {
                signal_notifications,
                ..
            }
            | Self::Scalar {
                signal_notifications,
                ..
            } => signal_notifications,
        }
    }

    pub fn signal_notifications(&self) -> &[SignalNotification] {
        match self {
            Self::Book {
                signal_notifications,
                ..
            }
            | Self::MultiLevelBook {
                signal_notifications,
                ..
            }
            | Self::Trade {
                signal_notifications,
                ..
            }
            | Self::Scalar {
                signal_notifications,
                ..
            } => signal_notifications,
        }
    }
}

/// Concatenates the signal notifications of a packet's cycles, in cycle order.
pub fn flatten_signal_notifications(cycles: Vec<MarketDataEngineCycle>) -> Vec<SignalNotification> {
    let mut cycles = cycles.into_iter();
    let Some(first_cycle) = cycles.next() else {
        return Vec::new();
    };
    let mut notifications = first_cycle.into_signal_notifications();
    for cycle in cycles {
        notifications.extend(cycle.into_signal_notifications());
    }
    notifications
}

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MarketDataEngineProfile {
    enabled: bool,
    pub packets: TimedCounter,
    pub packet_updates: u64,
    pub book_snapshots: TimedCounter,
    pub book_updates: TimedCounter,
    pub order_book_updates: TimedCounter,
    pub trade_updates: TimedCounter,
    pub scalar_updates: TimedCounter,
    pub after_packets: TimedCounter,
    pub feed_apply: TimedCounter,
    pub feed_mutate: TimedCounter,
    pub signal_graph_book: TimedCounter,
    pub signal_graph_trade: TimedCounter,
    pub signal_graph_scalar: TimedCounter,
    pub signal_graph_market_data: TimedCounter,
    pub signal_graph_after_packet: TimedCounter,
}

#[cfg(feature = "profiling")]
impl MarketDataEngineProfile {
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    fn record_packet(&mut self, update_count: usize, elapsed: Duration) {
        self.packets.record(elapsed);
        self.packet_updates += update_count as u64;
    }

    pub fn summary(&self, signal_graph: &SignalGraphProfile) -> String {
        let mut output = String::new();
        writeln!(&mut output, "profile:").expect("write to string");
        write_counter_line(&mut output, "packets", &self.packets);
        writeln!(&mut output, "  packet_updates: {}", self.packet_updates)
            .expect("write to string");
        write_counter_line(&mut output, "book_snapshots", &self.book_snapshots);
        write_counter_line(&mut output, "book_updates", &self.book_updates);
        write_counter_line(&mut output, "order_book_updates", &self.order_book_updates);
        write_counter_line(&mut output, "trade_updates", &self.trade_updates);
        write_counter_line(&mut output, "scalar_updates", &self.scalar_updates);
        write_counter_line(&mut output, "after_packets", &self.after_packets);
        write_counter_line(&mut output, "feed_apply", &self.feed_apply);
        write_counter_line(&mut output, "feed_mutate", &self.feed_mutate);
        write_counter_line(&mut output, "signal_graph_book", &self.signal_graph_book);
        write_counter_line(&mut output, "signal_graph_trade", &self.signal_graph_trade);
        write_counter_line(
            &mut output,
            "signal_graph_scalar",
            &self.signal_graph_scalar,
        );
        write_counter_line(
            &mut output,
            "signal_graph_market_data",
            &self.signal_graph_market_data,
        );
        write_counter_line(
            &mut output,
            "signal_graph_after_packet",
            &self.signal_graph_after_packet,
        );
        writeln!(&mut output, "signal_graph:").expect("write to string");
        write_counter_line(&mut output, "book_updates", &signal_graph.book_updates);
        write_counter_line(&mut output, "trade_updates", &signal_graph.trade_updates);
        write_counter_line(&mut output, "scalar_updates", &signal_graph.scalar_updates);
        write_counter_line(
            &mut output,
            "market_data_updates",
            &signal_graph.market_data_updates,
        );
        write_counter_line(&mut output, "after_packets", &signal_graph.after_packets);
        write_counter_line(&mut output, "feed_callbacks", &signal_graph.feed_callbacks);
        write_counter_line(&mut output, "signal_updates", &signal_graph.signal_updates);
        write_counter_line(
            &mut output,
            "signal_valid_updates",
            &signal_graph.signal_valid_updates,
        );
        write_counter_line(
            &mut output,
            "context_refresh",
            &signal_graph.context_refresh,
        );
        writeln!(
            &mut output,
            "  context_refresh_skipped: {}",
            signal_graph.context_refresh_skipped
        )
        .expect("write to string");
        write_counter_line(
            &mut output,
            "after_packet_callbacks",
            &signal_graph.after_packet_callbacks,
        );
        write_counter_line(
            &mut output,
            "after_packet_signal_changes",
            &signal_graph.after_packet_signal_changes,
        );
        write_counter_line(
            &mut output,
            "time_clock_callbacks",
            &signal_graph.time_clock_callbacks,
        );
        write_event_phase_profile(
            &mut output,
            "signal_graph_book_phases",
            &signal_graph.book_event,
        );
        write_event_phase_profile(
            &mut output,
            "signal_graph_trade_phases",
            &signal_graph.trade_event,
        );
        write_event_phase_profile(
            &mut output,
            "signal_graph_market_data_phases",
            &signal_graph.market_data_event,
        );

        let mut signal_rows = signal_graph
            .signals
            .iter()
            .filter_map(|(id, profile)| {
                let count = profile.feed_callbacks.count
                    + profile.signal_updates.count
                    + profile.signal_valid_updates.count
                    + profile.after_packet_callbacks.count
                    + profile.after_packet_signal_changes.count
                    + profile.time_clock_callbacks.count;
                let total = profile.feed_callbacks.total
                    + profile.signal_updates.total
                    + profile.signal_valid_updates.total
                    + profile.after_packet_callbacks.total
                    + profile.after_packet_signal_changes.total
                    + profile.time_clock_callbacks.total;
                (count > 0).then_some((id, profile, count, total))
            })
            .collect::<Vec<_>>();
        signal_rows.sort_by(|left, right| {
            right
                .3
                .cmp(&left.3)
                .then_with(|| left.0.as_str().cmp(right.0.as_str()))
        });

        if !signal_rows.is_empty() {
            writeln!(&mut output, "signals:").expect("write to string");
            for (id, profile, count, total) in signal_rows {
                writeln!(
                    &mut output,
                    "  {id}: count={count} packets={} total={} avg={}",
                    profile.called_packets,
                    format_duration(total),
                    format_average(total, count),
                )
                .expect("write to string");
                write_indented_profile_counter_line(
                    &mut output,
                    4,
                    "feed_callbacks",
                    &profile.feed_callbacks,
                );
                write_indented_profile_counter_line(
                    &mut output,
                    4,
                    "signal_updates",
                    &profile.signal_updates,
                );
                write_indented_profile_counter_line(
                    &mut output,
                    4,
                    "signal_valid_updates",
                    &profile.signal_valid_updates,
                );
                write_indented_profile_counter_line(
                    &mut output,
                    4,
                    "after_packet_callbacks",
                    &profile.after_packet_callbacks,
                );
                write_indented_profile_counter_line(
                    &mut output,
                    4,
                    "after_packet_signal_changes",
                    &profile.after_packet_signal_changes,
                );
                write_indented_profile_counter_line(
                    &mut output,
                    4,
                    "time_clock_callbacks",
                    &profile.time_clock_callbacks,
                );
            }
        }
        output
    }
}

#[cfg(feature = "profiling")]
fn write_event_phase_profile(output: &mut String, label: &str, profile: &SignalEventPhaseProfile) {
    writeln!(output, "{label}:").expect("write to string");
    write_counter_line(output, "subscriber_clone", &profile.subscriber_clone);
    write_counter_line(
        output,
        "subscriber_set_build",
        &profile.subscriber_set_build,
    );
    write_counter_line(output, "order_clone", &profile.order_clone);
    write_counter_line(output, "subscriber_scan", &profile.subscriber_scan);
    write_counter_line(output, "context_build", &profile.context_build);
    write_counter_line(output, "feed_callback", &profile.feed_callback);
    write_counter_line(
        output,
        "feed_context_refresh",
        &profile.feed_context_refresh,
    );
    write_counter_line(output, "feed_record_update", &profile.feed_record_update);
    write_counter_line(output, "dependency_total", &profile.dependency_total);
    write_counter_line(
        output,
        "dependency_order_clone",
        &profile.dependency_order_clone,
    );
    write_counter_line(output, "dependency_clone", &profile.dependency_clone);
    write_counter_line(
        output,
        "dependency_dirty_check",
        &profile.dependency_dirty_check,
    );
    write_counter_line(
        output,
        "dependency_value_context_build",
        &profile.dependency_value_context_build,
    );
    write_counter_line(
        output,
        "dependency_value_callback",
        &profile.dependency_value_callback,
    );
    write_counter_line(
        output,
        "dependency_value_context_refresh",
        &profile.dependency_value_context_refresh,
    );
    write_counter_line(
        output,
        "dependency_value_record_update",
        &profile.dependency_value_record_update,
    );
    write_counter_line(
        output,
        "dependency_valid_context_build",
        &profile.dependency_valid_context_build,
    );
    write_counter_line(
        output,
        "dependency_valid_callback",
        &profile.dependency_valid_callback,
    );
    write_counter_line(
        output,
        "dependency_valid_context_refresh",
        &profile.dependency_valid_context_refresh,
    );
    write_counter_line(
        output,
        "dependency_valid_record_update",
        &profile.dependency_valid_record_update,
    );
}

#[cfg(feature = "profiling")]
fn format_average(total: Duration, count: u64) -> String {
    if count == 0 {
        "n/a".to_owned()
    } else {
        format_ns(total.as_nanos() / u128::from(count))
    }
}

/// Owns feed state and the signal graph for normalized market-data packets.
///
/// Historical and live readers sit outside this type. They parse exchange-specific input and emit
/// `MarketDataPacket`s; `MarketDataEngine` applies every `MarketDataUpdate` in a packet to the
/// relevant `Feed`, dispatches feed callbacks to subscribed signals, and exposes the resulting
/// signal notifications to the mode-specific consumer such as a strategy runner or signal sampling.
pub struct MarketDataEngine {
    pub signal_graph: SignalGraph,
    pub feeds: Feeds,
    /// Tells this engine apart from every other in the process, so a holder
    /// of its `FeedIndex`es knows which engine they index.
    id: u64,
    /// Stale orders removed from order-by-order feeds since the last
    /// `take_stale_order_removals`, kept only once a consumer asks to log
    /// them so a long replay does not accumulate them.
    stale_order_removals: Option<Vec<StaleOrderRemoval>>,
    /// What each level venue's feed keeps, from the strategy's feed configs.
    /// An instrument absent here takes `DEFAULT_MAX_BOOK_DEPTH_BPS`.
    max_book_depth_bps: BTreeMap<InstrumentId, Option<f64>>,
    /// Per-instrument feed policy overrides from `feed_settings` and/or `runtime.json`.
    pub(crate) feed_policy_overrides: BTreeMap<InstrumentId, FeedPolicyOverride>,
    /// This process's clock for the live event being applied: when it
    /// received the packet, or when it fired the clock tick. `now_ns` reads it
    /// in place of the event's own timestamp. Only the live runtime sets it;
    /// replay leaves it unset and runs `now_ns` on the events' own clock.
    live_now_ns: Option<Timestamp>,
    /// Recycled `Vec<SignalNotification>` buffers reused across updates to avoid
    /// per-update heap allocation and deallocation.
    notification_buf_pool: Vec<Vec<SignalNotification>>,
    #[cfg(feature = "profiling")]
    profile: MarketDataEngineProfile,
}

impl MarketDataEngine {
    pub fn new(
        signal_graph: SignalGraph,
        feed_instruments: impl IntoIterator<Item = InstrumentId>,
    ) -> Self {
        let mut engine = Self {
            signal_graph,
            feeds: Feeds::default(),
            id: NEXT_ENGINE_ID.fetch_add(1, Ordering::Relaxed),
            stale_order_removals: None,
            max_book_depth_bps: BTreeMap::new(),
            feed_policy_overrides: BTreeMap::new(),
            live_now_ns: None,
            notification_buf_pool: Vec::new(),
            #[cfg(feature = "profiling")]
            profile: MarketDataEngineProfile::default(),
        };
        for instrument in feed_instruments {
            engine.insert_empty_feed(instrument);
        }
        engine
    }

    fn take_notification_buf(&mut self) -> Vec<SignalNotification> {
        self.notification_buf_pool.pop().unwrap_or_default()
    }

    fn recycle_notification_buf(&mut self, mut buf: Vec<SignalNotification>) {
        if buf.capacity() > 0 && self.notification_buf_pool.len() < 4 {
            buf.clear();
            self.notification_buf_pool.push(buf);
        }
    }

    /// Drains `cycles` and returns their notification buffers to this engine's
    /// scratch pool so subsequent updates reuse their heap capacity.
    pub fn recycle_cycles(&mut self, cycles: &mut Vec<MarketDataEngineCycle>) {
        for cycle in cycles.drain(..) {
            self.recycle_notification_buf(cycle.into_signal_notifications());
        }
    }

    #[cfg(feature = "profiling")]
    pub fn set_profiling_enabled(&mut self, enabled: bool) {
        self.profile.set_enabled(enabled);
        self.signal_graph.set_profiling_enabled(enabled);
    }

    #[cfg(feature = "profiling")]
    pub fn profiling_enabled(&self) -> bool {
        self.profile.enabled()
    }

    #[cfg(feature = "profiling")]
    pub fn reset_profile(&mut self) {
        let enabled = self.profile.enabled();
        self.profile = MarketDataEngineProfile::default();
        self.profile.set_enabled(enabled);
        self.signal_graph.reset_profile();
    }

    #[cfg(feature = "profiling")]
    pub fn profile(&self) -> &MarketDataEngineProfile {
        &self.profile
    }

    #[cfg(feature = "profiling")]
    pub fn profiling_summary(&self) -> String {
        self.profile.summary(self.signal_graph.profile())
    }

    pub fn from_signal_configs(
        configs: &[SignalConfig],
        feed_instruments: impl IntoIterator<Item = InstrumentId>,
        signal_registry: &SignalRegistry,
    ) -> Result<Self, SignalGraphBuildError> {
        let graph = SignalGraph::from_configs(configs, signal_registry)?;
        graph.validate_tick_inputs()?;
        Ok(Self::new(graph, feed_instruments))
    }

    fn insert_empty_feed(&mut self, instrument: InstrumentId) {
        let (level_updates_seed, level_updates_to_seed) = self.seeding_for(&instrument);
        let mut feed = Feed::new(instrument.clone())
            .with_max_book_depth_bps(self.max_book_depth_bps_for(&instrument))
            .with_level_updates_seed(level_updates_seed)
            .with_level_updates_to_seed(level_updates_to_seed);
        self.signal_graph.apply_feed_subscriptions(&mut feed);
        let subs = feed.subscriptions();
        let scalar_only = !subs.scalar_update_subscribers().is_empty()
            && subs.book_update_subscribers().is_empty()
            && subs.trade_update_subscribers().is_empty();
        feed.set_seed_on_scalar(scalar_only);
        let policy = self.resolved_policy_for(&instrument);
        let feed_index = self.feeds.push(feed, policy);
        self.signal_graph
            .register_feed_index(feed_index.get(), self.feeds.at(feed_index).instrument());
    }

    /// Override whether `instrument`'s feed may seed from a finite scalar
    /// update when no book updates have arrived. Strategies disable this on
    /// instruments whose order book an actor reads directly.
    pub fn set_feed_seed_on_scalar(&mut self, instrument: &InstrumentId, seed_on_scalar: bool) {
        if let Some(index) = self.feeds.index_of(instrument) {
            self.feeds.at_mut(index).set_seed_on_scalar(seed_on_scalar);
        }
    }

    /// Tells this engine apart from every other in the process.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// What a capped venue's feed keeps: the strategy's depth for that
    /// instrument, else `DEFAULT_MAX_BOOK_DEPTH_BPS`. Every other venue keeps
    /// every level; see `SourceExchange::caps_book_depth`.
    ///
    /// A strategy reading deeper than the default, which a `PriceForNotional`
    /// with a large `target_notional` and no `max_depth_bps` can, says so with
    /// its own depth or with `0` for every level.
    pub(crate) fn max_book_depth_bps_for(&self, instrument: &InstrumentId) -> Option<f64> {
        if !self.caps_book_depth_for(instrument) {
            return None;
        }
        match self.max_book_depth_bps.get(instrument) {
            Some(configured) => *configured,
            None => Some(DEFAULT_MAX_BOOK_DEPTH_BPS),
        }
    }

    /// Set before the feeds are built, from the strategy's feed configs.
    pub fn set_max_book_depth_bps(
        &mut self,
        max_book_depth_bps: BTreeMap<InstrumentId, Option<f64>>,
    ) {
        self.max_book_depth_bps = max_book_depth_bps;
        let indices: Vec<FeedIndex> = self.feeds.indices().collect();
        for index in indices {
            let limit = self.max_book_depth_bps_for(self.feeds.at(index).instrument());
            self.feeds.at_mut(index).set_max_book_depth_bps(limit);
        }
    }

    pub fn ensure_feed(&mut self, instrument: impl Into<InstrumentId>) {
        let instrument = instrument.into();
        if !self.feeds.contains_key(&instrument) {
            self.insert_empty_feed(instrument);
        }
    }

    pub fn from_signal_configs_and_feeds(
        configs: &[SignalConfig],
        feeds: &[FeedConfig],
        signal_registry: &SignalRegistry,
    ) -> Result<Self, SignalGraphBuildError> {
        Self::from_signal_configs(
            configs,
            feed_instruments_from_config(feeds),
            signal_registry,
        )
    }

    /// Apply every update in `packet` in order and return the emitted cycles.
    ///
    /// The caller is responsible for running the packet tail after the returned
    /// cycles have been consumed: [`Self::on_before_end_of_packet`] first so
    /// pre-reset Signals can observe packet-final impulse values, then
    /// [`Self::on_after_packet`] for after-packet impulse cleanup.
    pub fn on_packet(&mut self, packet: MarketDataPacket) -> Vec<MarketDataEngineCycle> {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        let updates = packet.into_updates();
        #[cfg(feature = "profiling")]
        let update_count = updates.len();
        let mut cycles = Vec::with_capacity(updates.len());
        for update in updates {
            self.on_update_into(update, &mut cycles);
        }
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_packet(update_count, start.elapsed());
        }
        cycles
    }

    /// [`Self::on_packet`] for a caller that reads only the signal
    /// notifications. By default their order matches `flatten_signal_notifications`.
    /// An explicitly configured private valuation replay can instead coalesce
    /// selected formulas at the end of the packet. Each update's cycles are
    /// dropped before the next update applies, so their feed copies do not
    /// force a copy of a shared book side. The caller runs the packet tail
    /// as for `on_packet`.
    pub fn on_packet_signal_notifications(
        &mut self,
        packet: MarketDataPacket,
    ) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_packet_signal_notifications_into(packet, &mut notifications);
        notifications
    }

    pub fn on_packet_signal_notifications_into(
        &mut self,
        packet: MarketDataPacket,
        notifications: &mut Vec<SignalNotification>,
    ) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        let updates = packet.into_updates();
        #[cfg(feature = "profiling")]
        let update_count = updates.len();
        let multi = updates.len() > 1;
        if multi {
            self.signal_graph.begin_packet_valuations();
        }
        for update in updates {
            self.apply_update(update, &mut CycleSink::Notifications(notifications));
        }
        if multi {
            self.signal_graph.finish_packet_valuations(notifications);
        }
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            self.profile.record_packet(update_count, start.elapsed());
        }
    }

    /// Run `apply`, which applies one update that yields exactly one cycle,
    /// and return that cycle.
    fn one_cycle(
        &mut self,
        apply: impl FnOnce(&mut Self, &mut CycleSink<'_>),
    ) -> MarketDataEngineCycle {
        let mut cycles = Vec::with_capacity(1);
        apply(self, &mut CycleSink::cycles(&mut cycles));
        debug_assert_eq!(cycles.len(), 1, "the update yields one cycle");
        cycles.pop().expect("the update yields a cycle")
    }

    pub fn on_update(&mut self, update: MarketDataUpdate) -> Vec<MarketDataEngineCycle> {
        let mut cycles = Vec::with_capacity(2);
        self.on_update_into(update, &mut cycles);
        cycles
    }

    pub fn on_update_into(
        &mut self,
        update: MarketDataUpdate,
        cycles: &mut Vec<MarketDataEngineCycle>,
    ) {
        self.apply_update(update, &mut CycleSink::cycles(cycles));
    }

    /// [`Self::on_update_into`] for a caller that needs the feed as each
    /// cycle left it. An update can take several steps, such as a fill's book
    /// change and then its trade, each changing the feed in place, so a kept
    /// cycle cannot show it afterwards. `observe` is called once for each
    /// cycle, in order, as that cycle is made, with the feed as it then
    /// stands.
    pub fn on_update_observing(
        &mut self,
        update: MarketDataUpdate,
        cycles: &mut Vec<MarketDataEngineCycle>,
        observe: &mut dyn FnMut(&Feed),
    ) {
        self.apply_update(
            update,
            &mut CycleSink::Cycles {
                cycles,
                observe: Some(observe),
                lead_notifications: None,
            },
        );
    }

    fn apply_update(&mut self, update: MarketDataUpdate, out: &mut CycleSink<'_>) {
        // Advanced before the update is applied, so its callbacks and the
        // packet's tail all read this update's timestamp, or live, the time
        // this process received its packet.
        let instrument = self.feed_index(&update.header.instrument);
        let feed_idx = instrument.get();
        let now_ns = self.live_now_ns.unwrap_or_else(|| update.timestamp());
        match out {
            CycleSink::Notifications(all) => {
                self.signal_graph.set_now_ns_into(now_ns, all);
                #[cfg(feature = "profiling")]
                let md_start = (self.profile.enabled()
                    && self
                        .signal_graph
                        .has_market_data_update_subscribers_for_feed(feed_idx, &update))
                .then(Instant::now);
                self.signal_graph
                    .on_market_data_update_for_feed_into(feed_idx, &update, all);
                #[cfg(feature = "profiling")]
                if let Some(md_start) = md_start {
                    self.profile
                        .signal_graph_market_data
                        .record(md_start.elapsed());
                }
            }
            CycleSink::Cycles {
                lead_notifications, ..
            } => {
                let mut lead = self.take_notification_buf();
                self.signal_graph.set_now_ns_into(now_ns, &mut lead);
                #[cfg(feature = "profiling")]
                let md_start = (self.profile.enabled()
                    && self
                        .signal_graph
                        .has_market_data_update_subscribers_for_feed(feed_idx, &update))
                .then(Instant::now);
                self.signal_graph
                    .on_market_data_update_for_feed_into(feed_idx, &update, &mut lead);
                #[cfg(feature = "profiling")]
                if let Some(md_start) = md_start {
                    self.profile
                        .signal_graph_market_data
                        .record(md_start.elapsed());
                }
                *lead_notifications = Some(lead);
            }
        }
        // Applied with the update's first book change, so signals at that
        // step already see the book the update leaves.
        let evidence = match self.feeds.order_by_order_at(instrument) {
            true => update.crossing_evidence(),
            false => NO_EVIDENCE,
        };
        match update.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
                self.apply_book_snapshot(instrument, snapshot, Some(&update.header), out);
            }
            MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(book_update)) => {
                self.feeds
                    .note_book_update_header_at(instrument, Some(&update.header));
                self.apply_book_update(instrument, book_update, out);
            }
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(book_update)) => {
                self.feeds
                    .note_book_update_header_at(instrument, Some(&update.header));
                self.apply_multi_level_book_update(instrument, book_update, out);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(update))) => {
                self.apply_order_book_update(instrument, update.order_book_update, evidence, out);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(
                update,
            ))) => {
                self.apply_order_book_update(instrument, update, evidence, out);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(
                update,
            ))) => {
                self.apply_order_book_update(instrument, update, evidence, out);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(
                update,
            ))) => {
                self.apply_order_book_update(instrument, update.order_book_update, evidence, out);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::BookUpdate(
                update,
            ))) => {
                self.apply_order_book_update(instrument, update, evidence, out);
            }
            MarketDataUpdatePayload::Order(OrderUpdate::Cancel(
                CancelOrderUpdate::AftermathPerps(update),
            )) => {
                self.apply_order_book_update(instrument, update.order_book_update, evidence, out);
            }
            MarketDataUpdatePayload::TradeOrder(update) => {
                let (order, trade) = match update {
                    TradeOrderUpdate::AftermathPerps(u) => (u.order_book_update, u.trade_update),
                    TradeOrderUpdate::Kuru(u) => (u.order_book_update, u.trade_update),
                    TradeOrderUpdate::Kuru2(u) => (u.order_book_update, u.trade_update),
                    TradeOrderUpdate::Crystal(u) => (u.order_book_update, u.trade_update),
                };
                self.apply_order_book_update_inner(instrument, order, evidence, true, out);
                self.apply_trade_update(instrument, trade, true, None, NO_EVIDENCE, out);
            }
            MarketDataUpdatePayload::PublicTrade(trade) => {
                let book_trade = trade.is_book_trade();
                self.apply_trade_update(
                    instrument,
                    trade.into_trade_update(),
                    book_trade,
                    Some(&update.header),
                    evidence,
                    out,
                );
            }
            MarketDataUpdatePayload::AccountTrade(AccountTradeUpdate::TradeUpdate(trade)) => {
                self.apply_trade_update(
                    instrument,
                    trade,
                    true,
                    Some(&update.header),
                    evidence,
                    out,
                );
            }
            MarketDataUpdatePayload::Scalar(update) => {
                self.apply_scalar_update(instrument, update, out);
            }
            MarketDataUpdatePayload::OrderLifecycle(update) => match update {},
        }
        if let Some(unused_lead) = out.take_lead_notifications() {
            debug_assert!(
                unused_lead.is_empty(),
                "every update yields a cycle to receive lead notifications"
            );
            self.recycle_notification_buf(unused_lead);
        }
    }

    pub fn on_trade_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: TradeUpdate,
    ) -> Vec<MarketDataEngineCycle> {
        let mut cycles = Vec::with_capacity(2);
        self.on_trade_update_into(instrument, update, &mut cycles);
        cycles
    }

    pub fn on_trade_update_into(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: TradeUpdate,
        cycles: &mut Vec<MarketDataEngineCycle>,
    ) {
        let instrument = self.feed_index(&instrument.into());
        let evidence = match self.feeds.order_by_order_at(instrument) {
            true => [
                Some(CrossingEvidence::Trade {
                    price: update.price,
                }),
                None,
            ],
            false => NO_EVIDENCE,
        };
        self.apply_trade_update(
            instrument,
            update,
            true,
            None,
            evidence,
            &mut CycleSink::cycles(cycles),
        );
    }

    fn apply_trade_update(
        &mut self,
        instrument: FeedIndex,
        update: TradeUpdate,
        book_trade: bool,
        header: Option<&crate::market_data::MarketUpdateHeader>,
        evidence: [Option<CrossingEvidence>; 2],
        out: &mut CycleSink<'_>,
    ) {
        #[cfg(feature = "profiling")]
        let profiling_enabled = self.profile.enabled();
        #[cfg(feature = "profiling")]
        let update_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let feed_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let mut feed_mutate_elapsed: Option<Duration> = None;
        let (book_cleaned, book_reduction, removals) = {
            let clean_book =
                book_trade && self.feeds.should_apply_trade_impact_at(instrument, header);
            let feed = self.feeds.at_mut(instrument);
            #[cfg(feature = "profiling")]
            let mutate_start = profiling_enabled.then(Instant::now);
            let mut book_cleaned = false;
            let mut book_reduction = 0.0;
            if clean_book {
                let resting = match update.side {
                    monte_core::Side::Buy => monte_core::Side::Sell,
                    monte_core::Side::Sell => monte_core::Side::Buy,
                };
                let before = feed.quantity_at(resting, update.price);
                book_cleaned = feed.apply_trade_impact(&update);
                book_reduction = before - feed.quantity_at(resting, update.price);
            }
            let removals = remove_stale_orders(
                feed,
                update.timestamp,
                if book_trade { evidence } else { NO_EVIDENCE },
            );
            book_cleaned |= !removals.is_empty();
            #[cfg(feature = "profiling")]
            if let Some(mutate_start) = mutate_start {
                feed_mutate_elapsed = Some(mutate_start.elapsed());
            }
            (book_cleaned, book_reduction, removals)
        };
        self.keep_stale_order_removals(removals);
        #[cfg(feature = "profiling")]
        if let Some(elapsed) = feed_mutate_elapsed {
            self.profile.feed_mutate.record(elapsed);
        }
        #[cfg(feature = "profiling")]
        if let Some(feed_start) = feed_start {
            let elapsed = feed_start.elapsed();
            self.profile.feed_apply.record(elapsed);
        }
        let timestamp = update.timestamp;
        let mut feed_update = FeedTradeUpdate::new(self.feeds.at(instrument), update);
        feed_update.book_reduction = book_reduction;
        feed_update.book_trade = book_trade;
        #[cfg(feature = "profiling")]
        let signal_graph_start = self.profile.enabled().then(Instant::now);
        match out {
            CycleSink::Notifications(all) => {
                self.signal_graph.on_trade_update_into(&feed_update, all);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_trade
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.trade_updates.record(update_start.elapsed());
                }
            }
            CycleSink::Cycles { .. } => {
                let mut signal_notifications = out
                    .take_lead_notifications()
                    .unwrap_or_else(|| self.notification_buf_pool.pop().unwrap_or_default());
                self.signal_graph
                    .on_trade_update_into(&feed_update, &mut signal_notifications);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_trade
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.trade_updates.record(update_start.elapsed());
                }
                out.push_trade(feed_update, signal_notifications);
            }
        }

        if book_cleaned {
            let synthetic_update = FeedBookUpdate::synthetic(self.feeds.at(instrument), timestamp);
            #[cfg(feature = "profiling")]
            let signal_graph_start = self.profile.enabled().then(Instant::now);
            match out {
                CycleSink::Notifications(all) => {
                    self.signal_graph
                        .on_book_update_into(&synthetic_update, all);
                    #[cfg(feature = "profiling")]
                    if let Some(signal_graph_start) = signal_graph_start {
                        self.profile
                            .signal_graph_book
                            .record(signal_graph_start.elapsed());
                    }
                }
                CycleSink::Cycles { .. } => {
                    let mut signal_notifications = out
                        .take_lead_notifications()
                        .unwrap_or_else(|| self.notification_buf_pool.pop().unwrap_or_default());
                    self.signal_graph
                        .on_book_update_into(&synthetic_update, &mut signal_notifications);
                    #[cfg(feature = "profiling")]
                    if let Some(signal_graph_start) = signal_graph_start {
                        self.profile
                            .signal_graph_book
                            .record(signal_graph_start.elapsed());
                    }
                    out.push_book(synthetic_update, signal_notifications);
                }
            }
        }
    }

    pub fn on_book_snapshot(&mut self, snapshot: BookSnapshot) -> MarketDataEngineCycle {
        let instrument = self.feed_index(&snapshot.instrument);
        self.one_cycle(|engine, out| engine.apply_book_snapshot(instrument, snapshot, None, out))
    }

    fn apply_book_snapshot(
        &mut self,
        index: FeedIndex,
        snapshot: BookSnapshot,
        header: Option<&crate::market_data::MarketUpdateHeader>,
        out: &mut CycleSink<'_>,
    ) {
        #[cfg(feature = "profiling")]
        let update_start = self.profile.enabled().then(Instant::now);
        #[cfg(feature = "profiling")]
        let feed_start = self.profile.enabled().then(Instant::now);
        let timestamp = snapshot.timestamp;
        let instrument = snapshot.instrument.clone();
        #[cfg(feature = "profiling")]
        let mutate_start = self.profile.enabled().then(Instant::now);
        // A snapshot replaces the book, so the feed's own settings and scalars
        // have to be carried over rather than reset.
        let existing = self.feeds.at_mut(index);
        let max_book_depth_bps = existing.max_book_depth_bps();
        let level_updates_seed = existing.level_updates_seed();
        let level_updates_to_seed = existing.level_updates_to_seed();
        let seed_on_scalar = existing.seed_on_scalar();
        let scalars = std::mem::take(existing.scalars_mut());
        let mut feed = Feed::from_levels(instrument.clone(), snapshot.bids, snapshot.asks)
            .with_curves(snapshot.curves.as_deref())
            .with_scalars(scalars)
            .with_max_book_depth_bps(max_book_depth_bps)
            .with_level_updates_seed(level_updates_seed)
            .with_level_updates_to_seed(level_updates_to_seed)
            .with_seed_on_scalar(seed_on_scalar);
        let seeded = feed.is_valid();
        if seeded {
            feed = feed.with_last_book_timestamp(Some(timestamp));
        }
        self.signal_graph.apply_feed_subscriptions(&mut feed);
        #[cfg(feature = "profiling")]
        if let Some(mutate_start) = mutate_start {
            self.profile.feed_mutate.record(mutate_start.elapsed());
        }
        *self.feeds.at_mut(index) = feed;
        self.feeds
            .note_book_snapshot_header_at(index, seeded, header);
        #[cfg(feature = "profiling")]
        if let Some(feed_start) = feed_start {
            let elapsed = feed_start.elapsed();
            self.profile.feed_apply.record(elapsed);
        }
        #[cfg(feature = "profiling")]
        let signal_graph_start = self.profile.enabled().then(Instant::now);
        let feed_update = FeedMultiLevelBookUpdate::snapshot(self.feeds.at(index), timestamp);
        match out {
            CycleSink::Notifications(all) => {
                self.signal_graph
                    .on_multi_level_book_update_into(&feed_update, all);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.book_snapshots.record(update_start.elapsed());
                }
            }
            CycleSink::Cycles { .. } => {
                let mut signal_notifications = out
                    .take_lead_notifications()
                    .unwrap_or_else(|| self.notification_buf_pool.pop().unwrap_or_default());
                self.signal_graph
                    .on_multi_level_book_update_into(&feed_update, &mut signal_notifications);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.book_snapshots.record(update_start.elapsed());
                }
                out.push_multi_level_book(feed_update, signal_notifications);
            }
        }
    }

    pub fn on_multi_level_book_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: MultiLevelBookUpdate,
    ) -> MarketDataEngineCycle {
        let instrument = self.feed_index(&instrument.into());
        self.one_cycle(|engine, out| engine.apply_multi_level_book_update(instrument, update, out))
    }

    fn apply_multi_level_book_update(
        &mut self,
        instrument: FeedIndex,
        mut update: MultiLevelBookUpdate,
        out: &mut CycleSink<'_>,
    ) {
        #[cfg(feature = "profiling")]
        let profiling_enabled = self.profile.enabled();
        #[cfg(feature = "profiling")]
        let update_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let feed_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let mut feed_mutate_elapsed: Option<Duration> = None;
        let uncrosses = !self.feeds.order_by_order_at(instrument);
        let removals = {
            let feed = self.feeds.at_mut(instrument);
            #[cfg(feature = "profiling")]
            let mutate_start = profiling_enabled.then(Instant::now);
            // Uncrossed before the clone, so the cycle shows the book the
            // update leaves rather than a crossed one nothing will correct.
            let removals = match uncrosses {
                true => feed.apply_multi_level_book_update_uncrossed(&mut update),
                false => {
                    feed.apply_multi_level_book_update(&mut update);
                    Vec::new()
                }
            };
            #[cfg(feature = "profiling")]
            if let Some(mutate_start) = mutate_start {
                feed_mutate_elapsed = Some(mutate_start.elapsed());
            }
            removals
        };
        self.keep_stale_order_removals(removals);
        #[cfg(feature = "profiling")]
        if let Some(elapsed) = feed_mutate_elapsed {
            self.profile.feed_mutate.record(elapsed);
        }
        #[cfg(feature = "profiling")]
        if let Some(feed_start) = feed_start {
            let elapsed = feed_start.elapsed();
            self.profile.feed_apply.record(elapsed);
        }
        let feed_update = FeedMultiLevelBookUpdate::new(self.feeds.at(instrument), update);
        #[cfg(feature = "profiling")]
        let signal_graph_start = self.profile.enabled().then(Instant::now);
        match out {
            CycleSink::Notifications(all) => {
                self.signal_graph
                    .on_multi_level_book_update_into(&feed_update, all);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.book_updates.record(update_start.elapsed());
                }
            }
            CycleSink::Cycles { .. } => {
                let mut signal_notifications = out
                    .take_lead_notifications()
                    .unwrap_or_else(|| self.notification_buf_pool.pop().unwrap_or_default());
                self.signal_graph
                    .on_multi_level_book_update_into(&feed_update, &mut signal_notifications);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.book_updates.record(update_start.elapsed());
                }
                out.push_multi_level_book(feed_update, signal_notifications);
            }
        }
    }

    pub fn on_book_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: BookUpdate,
    ) -> MarketDataEngineCycle {
        let instrument = self.feed_index(&instrument.into());
        self.one_cycle(|engine, out| engine.apply_book_update(instrument, update, out))
    }

    fn apply_book_update(
        &mut self,
        instrument: FeedIndex,
        update: BookUpdate,
        out: &mut CycleSink<'_>,
    ) {
        #[cfg(feature = "profiling")]
        let profiling_enabled = self.profile.enabled();
        #[cfg(feature = "profiling")]
        let update_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let feed_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let mut feed_mutate_elapsed: Option<Duration> = None;
        let uncrosses = !self.feeds.order_by_order_at(instrument);
        let removals = {
            let feed = self.feeds.at_mut(instrument);
            #[cfg(feature = "profiling")]
            let mutate_start = profiling_enabled.then(Instant::now);
            // Uncrossed before the clone, so the cycle shows the book the
            // update leaves rather than a crossed one nothing will correct.
            let removals = match uncrosses {
                true => feed.apply_book_update_uncrossed(&update),
                false => {
                    feed.apply_book_update(&update);
                    None
                }
            };
            #[cfg(feature = "profiling")]
            if let Some(mutate_start) = mutate_start {
                feed_mutate_elapsed = Some(mutate_start.elapsed());
            }
            removals
        };
        let changed_other_levels = removals.is_some();
        self.keep_stale_order_removals(removals.into_iter().collect());
        #[cfg(feature = "profiling")]
        if let Some(elapsed) = feed_mutate_elapsed {
            self.profile.feed_mutate.record(elapsed);
        }
        #[cfg(feature = "profiling")]
        if let Some(feed_start) = feed_start {
            let elapsed = feed_start.elapsed();
            self.profile.feed_apply.record(elapsed);
        }
        let mut feed_update = FeedBookUpdate::new(self.feeds.at(instrument), update);
        feed_update.changed_other_levels = changed_other_levels;
        #[cfg(feature = "profiling")]
        let signal_graph_start = self.profile.enabled().then(Instant::now);
        match out {
            CycleSink::Notifications(all) => {
                self.signal_graph.on_book_update_into(&feed_update, all);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.book_updates.record(update_start.elapsed());
                }
            }
            CycleSink::Cycles { .. } => {
                let mut signal_notifications = out
                    .take_lead_notifications()
                    .unwrap_or_else(|| self.notification_buf_pool.pop().unwrap_or_default());
                self.signal_graph
                    .on_book_update_into(&feed_update, &mut signal_notifications);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile.book_updates.record(update_start.elapsed());
                }
                out.push_book(feed_update, signal_notifications);
            }
        }
    }

    pub fn on_order_book_update(
        &mut self,
        instrument: impl Into<InstrumentId>,
        update: OrderBookUpdate,
    ) -> MarketDataEngineCycle {
        let instrument = self.feed_index(&instrument.into());
        let evidence = match self.feeds.order_by_order_at(instrument) {
            true => [None, CrossingEvidence::of_order_update(&update)],
            false => NO_EVIDENCE,
        };
        self.one_cycle(|engine, out| {
            engine.apply_order_book_update(instrument, update, evidence, out)
        })
    }

    fn apply_order_book_update(
        &mut self,
        instrument: FeedIndex,
        update: OrderBookUpdate,
        evidence: [Option<CrossingEvidence>; 2],
        out: &mut CycleSink<'_>,
    ) {
        self.apply_order_book_update_inner(instrument, update, evidence, false, out);
    }

    fn apply_order_book_update_inner(
        &mut self,
        instrument: FeedIndex,
        update: OrderBookUpdate,
        evidence: [Option<CrossingEvidence>; 2],
        is_trade_order: bool,
        out: &mut CycleSink<'_>,
    ) {
        let book_update = update.book_update.clone();
        #[cfg(feature = "profiling")]
        let profiling_enabled = self.profile.enabled();
        #[cfg(feature = "profiling")]
        let update_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let feed_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let mut feed_mutate_elapsed: Option<Duration> = None;
        let (removals, order_move) = {
            let feed = self.feeds.at_mut(instrument);
            #[cfg(feature = "profiling")]
            let mutate_start = profiling_enabled.then(Instant::now);
            let mut order_move = order_move_levels(feed, &update);
            feed.apply_order_book_update(&update);
            let removals = remove_stale_orders(feed, update.book_update.timestamp, evidence);
            for level in order_move.iter_mut().flatten() {
                level.qty_after = feed.quantity_at(level.side, level.price);
            }
            #[cfg(feature = "profiling")]
            if let Some(mutate_start) = mutate_start {
                feed_mutate_elapsed = Some(mutate_start.elapsed());
            }
            (removals, order_move)
        };
        let changed_other_levels = update.previous_order_price.is_some() || !removals.is_empty();
        self.keep_stale_order_removals(removals);
        #[cfg(feature = "profiling")]
        if let Some(elapsed) = feed_mutate_elapsed {
            self.profile.feed_mutate.record(elapsed);
        }
        #[cfg(feature = "profiling")]
        if let Some(feed_start) = feed_start {
            let elapsed = feed_start.elapsed();
            self.profile.feed_apply.record(elapsed);
        }
        let mut feed_update = FeedBookUpdate::new(self.feeds.at(instrument), book_update);
        feed_update.changed_other_levels = changed_other_levels;
        feed_update.order_move = order_move;
        feed_update.is_trade_order = is_trade_order;
        #[cfg(feature = "profiling")]
        let signal_graph_start = self.profile.enabled().then(Instant::now);
        match out {
            CycleSink::Notifications(all) => {
                self.signal_graph.on_book_update_into(&feed_update, all);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile
                        .order_book_updates
                        .record(update_start.elapsed());
                }
            }
            CycleSink::Cycles { .. } => {
                let mut signal_notifications = out
                    .take_lead_notifications()
                    .unwrap_or_else(|| self.notification_buf_pool.pop().unwrap_or_default());
                self.signal_graph
                    .on_book_update_into(&feed_update, &mut signal_notifications);
                #[cfg(feature = "profiling")]
                if let Some(signal_graph_start) = signal_graph_start {
                    self.profile
                        .signal_graph_book
                        .record(signal_graph_start.elapsed());
                }
                #[cfg(feature = "profiling")]
                if let Some(update_start) = update_start {
                    self.profile
                        .order_book_updates
                        .record(update_start.elapsed());
                }
                out.push_book(feed_update, signal_notifications);
            }
        }
    }

    pub fn on_scalar_update(&mut self, update: ScalarUpdate) -> MarketDataEngineCycle {
        let instrument = self.feed_index(&update.instrument);
        self.one_cycle(|engine, out| engine.apply_scalar_update(instrument, update, out))
    }

    fn apply_scalar_update(
        &mut self,
        instrument: FeedIndex,
        update: ScalarUpdate,
        out: &mut CycleSink<'_>,
    ) {
        #[cfg(feature = "profiling")]
        let profiling_enabled = self.profile.enabled();
        #[cfg(feature = "profiling")]
        let update_start = profiling_enabled.then(Instant::now);
        #[cfg(feature = "profiling")]
        let feed_start = profiling_enabled.then(Instant::now);
        {
            let feed = self.feeds.at_mut(instrument);
            #[cfg(feature = "profiling")]
            let mutate_start = profiling_enabled.then(Instant::now);
            feed.apply_scalar_update(&update);
            #[cfg(feature = "profiling")]
            if let Some(mutate_start) = mutate_start {
                self.profile.feed_mutate.record(mutate_start.elapsed());
            }
        }
        #[cfg(feature = "profiling")]
        if let Some(feed_start) = feed_start {
            self.profile.feed_apply.record(feed_start.elapsed());
        }
        let feed_update = FeedScalarUpdate::new(self.feeds.at(instrument), update);
        #[cfg(feature = "profiling")]
        let signal_graph_start = self.profile.enabled().then(Instant::now);
        let mut signal_notifications = out.take_lead_notifications().unwrap_or_default();
        signal_notifications.extend(self.signal_graph.on_scalar_update(&feed_update));
        #[cfg(feature = "profiling")]
        if let Some(signal_graph_start) = signal_graph_start {
            self.profile
                .signal_graph_scalar
                .record(signal_graph_start.elapsed());
        }
        #[cfg(feature = "profiling")]
        if let Some(update_start) = update_start {
            self.profile.scalar_updates.record(update_start.elapsed());
        }
        out.scalar(feed_update, signal_notifications);
    }

    pub fn on_after_packet(&mut self) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_after_packet_into(&mut notifications);
        notifications
    }

    pub fn on_after_packet_into(&mut self, notifications: &mut Vec<SignalNotification>) {
        #[cfg(feature = "profiling")]
        let start = self.profile.enabled().then(Instant::now);
        self.signal_graph.on_after_packet_into(notifications);
        #[cfg(feature = "profiling")]
        if let Some(start) = start {
            let elapsed = start.elapsed();
            self.profile.after_packets.record(elapsed);
            self.profile.signal_graph_after_packet.record(elapsed);
        }
    }

    pub fn on_before_end_of_packet(&mut self) -> Vec<SignalNotification> {
        let mut notifications = Vec::new();
        self.on_before_end_of_packet_into(&mut notifications);
        notifications
    }

    pub fn on_before_end_of_packet_into(&mut self, notifications: &mut Vec<SignalNotification>) {
        self.signal_graph
            .on_before_end_of_packet_into(notifications);
    }

    /// Timestamp of the event being applied. See `SignalContext::now_ns`.
    pub fn now_ns(&self) -> Timestamp {
        self.signal_graph.now_ns()
    }

    /// Live only: the events applied from here on take `now_ns` from
    /// `live_ns`, this process's clock when it received the packet or fired
    /// the clock tick, rather than from the event, which carries the
    /// recorder's clock or the tick's scheduled time. Held at or after the
    /// current `now_ns`, so a wall clock stepped back never moves it back;
    /// returns the time held.
    pub fn set_live_now_ns(&mut self, live_ns: Timestamp) -> Timestamp {
        let live_ns = live_ns.max(self.now_ns());
        self.live_now_ns = Some(live_ns);
        live_ns
    }

    /// The time cycles for an event at `event_ns`, a packet's timestamp or a
    /// clock tick's scheduled time, are stamped with: live, this process's
    /// clock when it took the event, or `event_ns` otherwise.
    pub fn cycle_timestamp(&self, event_ns: Timestamp) -> Timestamp {
        self.live_now_ns.unwrap_or(event_ns)
    }

    /// Advances `now_ns` for a clock event that carries no packet, such as a
    /// signal sampling `ClockSampler` tick, and propagates the change.
    pub fn set_now_ns(&mut self, now_ns: Timestamp) -> Vec<SignalNotification> {
        self.signal_graph.set_now_ns(now_ns)
    }

    /// The instruments some signal reads our own resting orders on.
    pub fn own_resting_order_instruments(&self) -> Vec<InstrumentId> {
        self.signal_graph.own_resting_order_instruments()
    }

    /// Sets this strategy's orders the venue's book shows on `instrument`;
    /// see `SignalGraph::set_own_resting_orders`.
    pub fn set_own_resting_orders(
        &mut self,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
    ) -> Vec<SignalNotification> {
        let feed = self.feeds.get(instrument);
        self.signal_graph
            .set_own_resting_orders(instrument, orders, feed)
    }

    /// Updates this strategy's orders the venue's book shows on `instrument`
    /// without notifying subscribers; see
    /// `SignalGraph::set_own_resting_orders_without_notify`.
    pub fn set_own_resting_orders_without_notify(
        &mut self,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
    ) -> bool {
        self.signal_graph
            .set_own_resting_orders_without_notify(instrument, orders)
    }

    /// A tick scheduled at `timestamp_ns` on which the `TimeClock`s with
    /// `intervals_ns` fire; only those signals pulse. Live, `now_ns` reads
    /// when this process fired it, set through `set_live_now_ns`.
    pub fn on_time_clock(
        &mut self,
        timestamp_ns: Timestamp,
        intervals_ns: &[Timestamp],
    ) -> Vec<SignalNotification> {
        let now_ns = self.cycle_timestamp(timestamp_ns);
        self.signal_graph.on_time_clock(now_ns, intervals_ns)
    }

    pub fn on_time_clock_cleanup(&mut self) -> Vec<SignalNotification> {
        self.signal_graph.on_time_clock_cleanup()
    }

    pub fn signal_snapshot(&self, id: &SignalId) -> Option<SignalSnapshot> {
        self.signal_graph.signal_snapshot(id)
    }

    pub fn signal_index(&self, id: &SignalId) -> Option<usize> {
        self.signal_graph.signal_index(id)
    }

    pub fn signal_snapshot_by_index(&self, index: usize) -> Option<&SignalSnapshot> {
        self.signal_graph.signal_snapshot_by_index(index)
    }

    pub fn signal_value_type_by_index(&self, index: usize) -> Option<monte_signals::ValueType> {
        self.signal_graph.signal_value_type_by_index(index)
    }

    /// Snapshots of just `ids`, skipping any the graph does not have. Callers
    /// pass the signals they read rather than copying the whole graph, which
    /// on every update cost more than the reads themselves.
    pub fn signal_snapshots_for<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a SignalId>,
    ) -> BTreeMap<SignalId, SignalSnapshot> {
        ids.into_iter()
            .filter_map(|id| {
                self.signal_graph
                    .signal_snapshot(id)
                    .map(|snapshot| (id.clone(), snapshot))
            })
            .collect()
    }

    /// `signal_snapshots_for`, written into `snapshots` in place: each id's
    /// entry is overwritten, inserted, or removed as `signal_snapshots_for`
    /// would leave it. A caller that reads the same ids every cycle keeps one
    /// map and, once every id is in it, allocates nothing. Entries for ids not
    /// passed are left alone, so `snapshots` is only for looking ids up.
    pub fn refresh_signal_snapshots<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a SignalId>,
        snapshots: &mut BTreeMap<SignalId, SignalSnapshot>,
    ) {
        for id in ids {
            match self.signal_graph.signal_snapshot(id) {
                Some(snapshot) => match snapshots.get_mut(id) {
                    Some(entry) => *entry = snapshot,
                    None => {
                        snapshots.insert(id.clone(), snapshot);
                    }
                },
                None => {
                    snapshots.remove(id);
                }
            }
        }
    }

    pub fn aggregate_books(&self) -> BTreeMap<InstrumentId, BookEvent> {
        self.feeds
            .iter()
            .filter(|(_, feed)| feed.has_book_data())
            .map(|(instrument, feed)| (instrument.clone(), feed.to_book_event()))
            .collect()
    }

    pub fn book_quantity_at(
        &self,
        instrument: &InstrumentId,
        side: monte_core::Side,
        price: f64,
    ) -> f64 {
        self.feeds
            .get(instrument)
            .map(|feed| match side {
                monte_core::Side::Buy => feed.buy_book().quantity_at(price),
                monte_core::Side::Sell => feed.sell_book().quantity_at(price),
            })
            .unwrap_or(0.0)
    }

    /// `aggregate_books` for only the named instruments. A side's levels are
    /// rebuilt whenever it changes, so building a deep book nobody reads costs
    /// more than the reads themselves.
    pub fn aggregate_books_for<'a>(
        &self,
        instruments: impl IntoIterator<Item = &'a InstrumentId>,
    ) -> BTreeMap<InstrumentId, BookEvent> {
        let mut books = BTreeMap::new();
        for instrument in instruments {
            if books.contains_key(instrument) {
                continue;
            }
            if let Some(feed) = self
                .feeds
                .get(instrument)
                .filter(|feed| feed.has_book_data())
            {
                books.insert(instrument.clone(), feed.to_book_event());
            }
        }
        books
    }

    /// Whether `instrument`'s feed can be priced against: seeded, not marked
    /// stale, not marked gapped, not matured, and not crossed. An unknown instrument has no
    /// feed, so it is not valid. docs/architecture/feed-validity.md lists every
    /// way a feed is invalid.
    pub fn feed_is_valid(&self, instrument: &InstrumentId) -> bool {
        self.feeds
            .index_of(instrument)
            .is_some_and(|index| self.feeds.is_valid_at(index))
    }

    /// Whether `instrument`'s feed is keyed by order, as an order-by-order
    /// venue's is, and has been seeded. False for an instrument with no feed.
    pub fn feed_is_seeded_order_by_order(&self, instrument: &InstrumentId) -> bool {
        self.feeds
            .index_of(instrument)
            .is_some_and(|index| self.feeds.is_seeded_order_by_order_at(index))
    }

    /// Whether `instrument`'s book has its best bid above its best ask.
    pub fn feed_is_crossed(&self, instrument: &InstrumentId) -> bool {
        self.feeds
            .get(instrument)
            .is_some_and(|feed| feed.is_crossed())
    }

    pub fn feed_is_stale(&self, instrument: &InstrumentId) -> bool {
        self.feeds
            .index_of(instrument)
            .is_some_and(|index| self.feeds.is_stale_at(index))
    }

    /// Mark `instrument`'s feed stale or fresh. Returns whether that changed
    /// anything; an instrument with no feed is never marked.
    pub fn set_feed_stale(&mut self, instrument: &InstrumentId, stale: bool) -> bool {
        self.feeds
            .index_of(instrument)
            .is_some_and(|index| self.feeds.set_stale_at(index, stale))
    }

    /// Whether `instrument` has matured, so its feed has ended.
    pub fn feed_is_matured(&self, instrument: &InstrumentId) -> bool {
        self.feeds
            .index_of(instrument)
            .is_some_and(|index| self.feeds.is_matured_at(index))
    }

    /// Note that `instrument` has matured. Its feed never becomes valid again,
    /// and no longer holds the strategies that read it. Signals keep reading
    /// the book as the feed left it.
    pub(crate) fn set_feed_matured(&mut self, instrument: &InstrumentId) {
        if let Some(index) = self.feeds.index_of(instrument) {
            self.feeds.set_matured_at(index);
        }
    }

    /// Whether `instrument`'s feed is held invalid for messages lost on the
    /// way here.
    pub fn feed_is_gapped(&self, instrument: &InstrumentId) -> bool {
        self.feeds
            .index_of(instrument)
            .is_some_and(|index| self.feeds.is_gapped_at(index))
    }

    /// Hold `instrument`'s feed invalid for lost messages, or release it.
    /// Returns whether that changed anything; an instrument with no feed is
    /// never marked.
    pub fn set_feed_gapped(&mut self, instrument: &InstrumentId, gapped: bool) -> bool {
        self.feeds
            .index_of(instrument)
            .is_some_and(|index| self.feeds.set_gapped_at(index, gapped))
    }

    /// Keep every stale order removal from now on, for
    /// `take_stale_order_removals`. The live runtime logs them; replay applies
    /// the same removals without keeping a record.
    pub fn record_stale_order_removals(&mut self) {
        self.stale_order_removals.get_or_insert_with(Vec::new);
    }

    /// The stale orders removed since the last call, oldest first. Empty
    /// unless `record_stale_order_removals` was called.
    pub fn take_stale_order_removals(&mut self) -> Vec<StaleOrderRemoval> {
        self.stale_order_removals
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    fn keep_stale_order_removals(&mut self, removals: Vec<StaleOrderRemoval>) {
        if let Some(recorded) = self.stale_order_removals.as_mut() {
            recorded.extend(removals);
        }
    }

    fn feed_index(&self, instrument: &InstrumentId) -> FeedIndex {
        self.feeds.index_of(instrument).unwrap_or_else(|| {
            panic!("market data feed {instrument} must be constructed at startup")
        })
    }
}

fn feed_instruments_from_config(feeds: &[FeedConfig]) -> Vec<InstrumentId> {
    feeds
        .iter()
        .filter_map(|feed| {
            feed.params
                .get("instrument")
                .and_then(Value::as_str)
                .map(InstrumentId::from)
        })
        .collect()
}

/// Each instrument's `max_book_depth_bps`, where `0` means keep every level.
pub fn max_book_depth_bps_from_settings(
    feed_settings: &BTreeMap<InstrumentId, FeedSettings>,
) -> BTreeMap<InstrumentId, Option<f64>> {
    feed_settings
        .iter()
        .filter_map(|(instrument, settings)| {
            let configured = settings.max_book_depth_bps?;
            Some((instrument.clone(), (configured > 0.0).then_some(configured)))
        })
        .collect()
}

const NO_EVIDENCE: [Option<CrossingEvidence>; 2] = [None, None];

static NEXT_ENGINE_ID: AtomicU64 = AtomicU64::new(0);

fn remove_stale_orders(
    feed: &mut Feed,
    timestamp: Timestamp,
    evidence: [Option<CrossingEvidence>; 2],
) -> Vec<StaleOrderRemoval> {
    evidence
        .into_iter()
        .flatten()
        .filter_map(|evidence| feed.remove_stale_orders(timestamp, evidence))
        .collect()
}

/// The levels an order is about to leave and join, with the quantity `feed`
/// holds at each before the move. Venue updates describe only the new price.
fn order_move_levels(feed: &Feed, update: &OrderBookUpdate) -> Option<[BookUpdate; 2]> {
    let new = &update.book_update;
    let old = (update.previous_order_side?, update.previous_order_price?);
    if old == (new.side, new.price) {
        return None;
    }
    Some([old, (new.side, new.price)].map(|(side, price)| {
        let quantity = feed.quantity_at(side, price);
        BookUpdate::new(new.timestamp, side, price, quantity, quantity)
    }))
}

#[cfg(test)]
mod depth_cap_tests {
    use super::*;
    use monte_config::FeedConfig;
    use serde_json::json;

    fn engine(instrument: &str, settings: Option<f64>) -> MarketDataEngine {
        let feeds: Vec<FeedConfig> =
            vec![serde_json::from_value(json!({"instrument": instrument})).expect("feed")];
        let mut engine = MarketDataEngine::from_signal_configs_and_feeds(
            &[],
            &feeds,
            &SignalRegistry::with_builtins(),
        )
        .expect("engine");
        if let Some(bps) = settings {
            engine.set_max_book_depth_bps(max_book_depth_bps_from_settings(&BTreeMap::from([(
                InstrumentId::from(instrument),
                FeedSettings {
                    max_book_depth_bps: Some(bps),
                    ..FeedSettings::default()
                },
            )])));
        }
        engine
    }

    #[test]
    fn a_feed_takes_its_configured_depth_cap() {
        for (instrument, setting, expected, why) in [
            (
                "COINBASE.ETHUSD",
                None,
                Some(DEFAULT_MAX_BOOK_DEPTH_BPS),
                "a capped venue a strategy says nothing about takes the default",
            ),
            (
                "KURU2.WETHUSDC",
                Some(50.0),
                None,
                "an uncapped venue keeps every level, asked or not",
            ),
            (
                "COINBASE.ETHUSD",
                Some(500.0),
                Some(500.0),
                "a setting reaches the feed it names",
            ),
            (
                "COINBASE.ETHUSD",
                Some(0.0),
                None,
                "0 asks for every level, overriding the default",
            ),
        ] {
            assert_eq!(
                engine(instrument, setting).max_book_depth_bps_for(&InstrumentId::from(instrument)),
                expected,
                "{why}"
            );
        }
    }
}

#[cfg(test)]
mod aggregate_books_for_tests {
    use super::*;
    use crate::BookSnapshot;
    use monte_config::FeedConfig;
    use monte_feed::FeedBookLevel;
    use serde_json::json;

    fn engine(instruments: &[&str]) -> MarketDataEngine {
        let feeds: Vec<FeedConfig> = instruments
            .iter()
            .map(|instrument| {
                serde_json::from_value(json!({"instrument": instrument})).expect("feed")
            })
            .collect();
        MarketDataEngine::from_signal_configs_and_feeds(
            &[],
            &feeds,
            &SignalRegistry::with_builtins(),
        )
        .expect("engine")
    }

    fn seed(engine: &mut MarketDataEngine, instrument: &str) {
        engine.on_book_snapshot(BookSnapshot {
            timestamp: 1,
            instrument: InstrumentId::from(instrument),
            bids: vec![FeedBookLevel::aggregate(100.0, 1.0)],
            asks: vec![FeedBookLevel::aggregate(101.0, 2.0)],
            curves: None,
        });
    }

    fn activity_engine(instrument: &str) -> MarketDataEngine {
        let signals: Vec<SignalConfig> = serde_json::from_value(json!([
            {"id":"cancel", "type":"BookActivityImpulse", "instrument":instrument,
             "levels":1, "unit":"base"},
            {"id":"add", "type":"BookActivityImpulse", "instrument":instrument,
             "metric":"gross_add", "levels":1, "unit":"base"},
            {"id":"normalized", "type":"BookActivityImpulse", "instrument":instrument,
             "levels":1, "unit":"normalized"},
            {"id":"ofi", "type":"PassiveOFIImpulse", "instrument":instrument,
             "levels":1, "unit":"base"}
        ]))
        .unwrap();
        let feeds: Vec<FeedConfig> =
            serde_json::from_value(json!([{"instrument":instrument}])).unwrap();
        let mut engine = MarketDataEngine::from_signal_configs_and_feeds(
            &signals,
            &feeds,
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        engine.on_book_snapshot(BookSnapshot::new(
            1,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(100., 10.)],
            vec![
                FeedBookLevel::aggregate(101., 10.),
                FeedBookLevel::aggregate(102., 10.),
            ],
        ));
        engine
    }

    fn activity(engine: &MarketDataEngine, id: &str) -> f64 {
        let snapshot = engine.signal_snapshot(&SignalId::from(id)).unwrap();
        assert!(snapshot.is_valid);
        let monte_signals::SignalValue::Number(value) = snapshot.value else {
            panic!()
        };
        value
    }

    #[test]
    fn uncrossing_refreshes_the_opposite_window() {
        use monte_core::Side;
        let instrument = "COINBASE.ETHUSD";
        let mut engine = activity_engine(instrument);
        engine.on_book_update(instrument, BookUpdate::new(2, Side::Buy, 101.5, 0., 10.));
        assert_eq!(activity(&engine, "cancel"), 10.);
        assert!((activity(&engine, "normalized") - 1010. / 2035.).abs() < 1e-12);
        engine.on_after_packet();
        engine.on_book_update(instrument, BookUpdate::new(3, Side::Sell, 102., 10., 6.));
        assert_eq!(activity(&engine, "cancel"), 4.);
    }

    #[test]
    fn moving_order_beyond_window_still_removes_old_best() {
        use monte_core::Side;
        let instrument = "KURU2.MONUSDC";
        let mut engine = activity_engine(instrument);
        engine.on_order_book_update(
            instrument,
            OrderBookUpdate::new(BookUpdate::new(2, Side::Buy, 100.5, 0., 5.), "id", 5.),
        );
        engine.on_after_packet();
        engine.on_order_book_update(
            instrument,
            OrderBookUpdate::new(BookUpdate::new(3, Side::Buy, 98., 0., 5.), "id", 5.)
                .with_previous_order_location(Side::Buy, 100.5),
        );
        assert_eq!(activity(&engine, "cancel"), 5.);
        engine.on_after_packet();
        engine.on_book_update(instrument, BookUpdate::new(4, Side::Buy, 100., 10., 8.));
        assert_eq!(activity(&engine, "cancel"), 2.);
    }

    #[test]
    fn moving_order_across_the_window_edge_counts_both_prices() {
        use monte_core::Side;
        let instrument = "XNAS.DBMBO.SPY";
        // (new price, quantity already there, other orders left at the old price)
        for (price, resting, left) in [(100.7, 0., 0.), (100.7, 0., 3.), (100.2, 10., 0.)] {
            let mut engine = activity_engine(instrument);
            let mut place = |id: &str, price, qty| {
                if qty > 0. {
                    engine.on_order_book_update(
                        instrument,
                        OrderBookUpdate::new(
                            BookUpdate::new(2, Side::Buy, price, 0., qty),
                            id,
                            qty,
                        ),
                    );
                }
            };
            place("resting", price, resting);
            place("left", 100.5, left);
            place("moved", 100.5, 5.);
            engine.on_after_packet();
            engine.on_order_book_update(
                instrument,
                OrderBookUpdate::new(
                    BookUpdate::new(3, Side::Buy, price, resting, resting + 5.),
                    "moved",
                    5.,
                )
                .with_previous_order_location(Side::Buy, 100.5),
            );
            assert_eq!(activity(&engine, "cancel"), 5., "{price} {left}");
            assert_eq!(activity(&engine, "add"), 5., "{price} {left}");
        }
    }

    #[test]
    fn print_beyond_window_does_not_absorb_a_later_cancel() {
        use monte_core::Side;
        let instrument = "BYBIT.MONUSDTP";
        let mut engine = activity_engine(instrument);
        // Clears 10 at 101 and takes 3 of the 10 at 102, outside the window.
        engine.on_trade_update(instrument, TradeUpdate::new(2, Side::Buy, 102., 3.));
        assert_eq!(activity(&engine, "cancel"), 10.);
        engine.on_book_update(instrument, BookUpdate::new(2, Side::Sell, 102., 7., 5.));
        assert_eq!(activity(&engine, "cancel"), 12.);
    }

    #[test]
    fn bybit_off_book_prints_leave_depth_for_the_next_book_trade() {
        use monte_core::Side;
        use monte_feed::{BybitTradeUpdate, PublicTradeUpdate};
        let instrument = "BYBIT.BTCUSDTP";
        let mut engine = engine(&[instrument]);
        seed(&mut engine, instrument);
        for (ts, price, block_trade, rpi, remaining) in [
            (2, 102.0, Some(true), None, 2.0),
            (3, 101.0, Some(false), Some(true), 2.0),
            (4, 101.0, None, None, 1.5),
            (5, 101.0, Some(false), Some(false), 1.0),
        ] {
            let cycles = engine.on_update(MarketDataUpdate::public_trade_update(
                instrument,
                PublicTradeUpdate::Bybit(BybitTradeUpdate {
                    trade_update: TradeUpdate::new(ts, Side::Buy, price, 0.5),
                    block_trade,
                    rpi,
                }),
            ));
            assert!(!cycles.is_empty());
            assert_eq!(
                engine.book_quantity_at(&instrument.into(), Side::Sell, 101.0),
                remaining
            );
        }
    }

    #[test]
    fn off_book_trades_leave_passive_flow_to_the_book() {
        use monte_core::Side;
        use monte_feed::{BybitTradeUpdate, OkxTradeUpdate, PublicTradeUpdate};
        let trade = |price| TradeUpdate::new(2, Side::Buy, price, 5.);
        let okx = |price, rpi| {
            PublicTradeUpdate::Okx(OkxTradeUpdate {
                trade_update: trade(price),
                count: None,
                rpi,
            })
        };
        let bybit = |price, block_trade, rpi| {
            PublicTradeUpdate::Bybit(BybitTradeUpdate {
                trade_update: trade(price),
                block_trade,
                rpi,
            })
        };
        // At the best ask, inside the spread, and through the best bid.
        for price in [101., 100.5, 99.5] {
            for (instrument, print) in [
                ("OKX.BTCUSDT", okx(price, Some(true))),
                ("BYBIT.BTCUSDTP", bybit(price, None, Some(true))),
                ("BYBIT.BTCUSDTP", bybit(price, Some(true), None)),
                ("BINANCE.BTCUSDTP", PublicTradeUpdate::Rpi(trade(price))),
                ("BITGET.BTCUSDTP", PublicTradeUpdate::Rpi(trade(price))),
                (
                    "KALSHI.KXTEST",
                    PublicTradeUpdate::KalshiBlock(trade(price)),
                ),
                ("KUCOIN.BTCUSDTP", PublicTradeUpdate::Rpi(trade(price))),
            ] {
                for print_first in [true, false] {
                    let mut engine = activity_engine(instrument);
                    let print = MarketDataUpdate::public_trade_update(instrument, print.clone());
                    let cancel = BookUpdate::new(3, Side::Sell, 101., 10., 5.);
                    if print_first {
                        engine.on_update(print);
                        assert_eq!(activity(&engine, "ofi"), 0., "{instrument} {price}");
                        assert_eq!(activity(&engine, "cancel"), 0., "{instrument} {price}");
                        engine.on_book_update(instrument, cancel);
                    } else {
                        engine.on_book_update(instrument, cancel);
                        engine.on_update(print);
                    }
                    assert_eq!(activity(&engine, "ofi"), 5., "{instrument} {price}");
                    assert_eq!(activity(&engine, "cancel"), 5., "{instrument} {price}");
                }
            }
        }
        // An unflagged trade still accounts for the reduction it caused.
        let mut engine = activity_engine("OKX.BTCUSDT");
        engine.on_update(MarketDataUpdate::public_trade_update(
            "OKX.BTCUSDT",
            okx(101., Some(false)),
        ));
        assert_eq!(activity(&engine, "ofi"), 0.);
        assert_eq!(activity(&engine, "cancel"), 0.);
    }

    /// Only the named instruments with book data, each once, matching what
    /// `aggregate_books` holds for them.
    #[test]
    fn builds_only_the_named_books() {
        let mut engine = engine(&["KURU1.MONUSDC", "COINBASE.MONUSD", "KURU2.WETHUSDC"]);
        seed(&mut engine, "KURU1.MONUSDC");
        seed(&mut engine, "COINBASE.MONUSD");
        let named = [
            InstrumentId::from("KURU1.MONUSDC"),
            InstrumentId::from("KURU1.MONUSDC"),
            InstrumentId::from("KURU2.WETHUSDC"),
            InstrumentId::from("UNKNOWN.FEED"),
        ];

        let books = engine.aggregate_books_for(&named);

        assert_eq!(
            books.keys().collect::<Vec<_>>(),
            vec![&InstrumentId::from("KURU1.MONUSDC")]
        );
        assert_eq!(
            books.get(&InstrumentId::from("KURU1.MONUSDC")),
            engine
                .aggregate_books()
                .get(&InstrumentId::from("KURU1.MONUSDC"))
        );
    }

    #[test]
    fn book_event_timestamp_tracks_each_feed_independently_of_other_feeds_and_trades() {
        use monte_core::Side;
        let mut engine = engine(&["KURU2.WETHUSDC", "BINANCE.ETHUSDT"]);
        engine.on_book_snapshot(BookSnapshot {
            timestamp: 100,
            instrument: InstrumentId::from("KURU2.WETHUSDC"),
            bids: vec![FeedBookLevel::aggregate(3000.0, 1.0)],
            asks: vec![FeedBookLevel::aggregate(3001.0, 1.0)],
            curves: None,
        });
        engine.on_book_snapshot(BookSnapshot {
            timestamp: 100,
            instrument: InstrumentId::from("BINANCE.ETHUSDT"),
            bids: vec![FeedBookLevel::aggregate(3000.0, 5.0)],
            asks: vec![FeedBookLevel::aggregate(3000.5, 5.0)],
            curves: None,
        });

        // A later update on the reference feed and a trade on the venue feed
        // must not advance the stalled venue book's timestamp.
        engine.on_book_update(
            "BINANCE.ETHUSDT",
            BookUpdate::new(500, Side::Buy, 3000.2, 0.0, 4.0),
        );
        engine.on_trade_update(
            "KURU2.WETHUSDC",
            TradeUpdate::new(600, Side::Buy, 3001.0, 0.2),
        );

        let books = engine.aggregate_books();
        assert_eq!(
            books
                .get(&InstrumentId::from("BINANCE.ETHUSDT"))
                .and_then(|book| book.timestamp),
            Some(500)
        );
        assert_eq!(
            books
                .get(&InstrumentId::from("KURU2.WETHUSDC"))
                .and_then(|book| book.timestamp),
            Some(100)
        );

        // An empty unseed snapshot clears the book timestamp.
        engine.on_book_snapshot(BookSnapshot {
            timestamp: 700,
            instrument: InstrumentId::from("KURU2.WETHUSDC"),
            bids: Vec::new(),
            asks: Vec::new(),
            curves: None,
        });
        assert_eq!(
            engine
                .feeds
                .get(&InstrumentId::from("KURU2.WETHUSDC"))
                .and_then(Feed::last_book_timestamp),
            None
        );
    }
}

#[cfg(test)]
mod now_ns_tests {
    use super::*;
    use monte_core::Side;
    use serde_json::json;

    fn engine() -> MarketDataEngine {
        let signals: Vec<SignalConfig> =
            vec![serde_json::from_value(json!({"id": "Now", "type": "Now"})).expect("signal")];
        let feeds: Vec<FeedConfig> =
            vec![serde_json::from_value(json!({"instrument": "COINBASE.MONUSD"})).expect("feed")];
        MarketDataEngine::from_signal_configs_and_feeds(
            &signals,
            &feeds,
            &SignalRegistry::with_builtins(),
        )
        .expect("engine")
    }

    fn now_signal(engine: &MarketDataEngine) -> Option<i128> {
        match engine.signal_snapshot(&SignalId::from("Now"))?.value {
            monte_signals::SignalValue::Integer(value) => Some(value),
            _ => None,
        }
    }

    /// One packet, its tail, and a clock event at the packet's own timestamp
    /// all read the packet's timestamp; a later clock event advances it.
    #[test]
    fn now_ns_holds_one_value_per_packet() {
        let mut engine = engine();
        assert_eq!(engine.now_ns(), 0);

        let packet = MarketDataPacket::new(vec![
            MarketDataUpdate::book_update(
                "COINBASE.MONUSD",
                BookUpdate::new(1_000, Side::Buy, 10.0, 0.0, 1.0),
            ),
            MarketDataUpdate::book_update(
                "COINBASE.MONUSD",
                BookUpdate::new(1_000, Side::Sell, 11.0, 0.0, 1.0),
            ),
            MarketDataUpdate::trade_update(
                "COINBASE.MONUSD",
                TradeUpdate::new(1_000, Side::Buy, 11.0, 0.5),
            ),
        ]);
        let cycles = engine.on_packet(packet);

        // The change leads the packet's first cycle, and only that cycle.
        let now_id = SignalId::from("Now");
        let now_notifications = |cycle: &MarketDataEngineCycle| {
            let notifications = match cycle {
                MarketDataEngineCycle::Book {
                    signal_notifications,
                    ..
                }
                | MarketDataEngineCycle::MultiLevelBook {
                    signal_notifications,
                    ..
                }
                | MarketDataEngineCycle::Trade {
                    signal_notifications,
                    ..
                }
                | MarketDataEngineCycle::Scalar {
                    signal_notifications,
                    ..
                } => signal_notifications,
            };
            notifications
                .iter()
                .filter(|notification| notification.id == now_id)
                .count()
        };
        assert_eq!(
            cycles.iter().map(now_notifications).collect::<Vec<_>>(),
            vec![1, 0, 0]
        );
        assert_eq!(engine.now_ns(), 1_000);
        assert_eq!(now_signal(&engine), Some(1_000));

        engine.on_before_end_of_packet();
        engine.on_after_packet();
        assert_eq!(engine.now_ns(), 1_000);

        assert!(engine.on_time_clock(1_000, &[]).is_empty());
        engine.on_time_clock_cleanup();
        assert_eq!(engine.now_ns(), 1_000);

        engine.on_time_clock(2_000, &[]);
        assert_eq!(engine.now_ns(), 2_000);
        assert_eq!(now_signal(&engine), Some(2_000));
    }

    /// Live, every packet reads the time this process received it, not its
    /// updates' timestamps, and a receive time behind `now_ns` holds it.
    #[test]
    fn live_now_ns_is_the_receive_time_and_never_steps_back() {
        let mut engine = engine();
        let trade = |timestamp_ns| {
            MarketDataPacket::trade_update(
                "COINBASE.MONUSD",
                TradeUpdate::new(timestamp_ns, Side::Buy, 11.0, 0.5),
            )
        };

        assert_eq!(engine.set_live_now_ns(5_000), 5_000);
        engine.on_packet(trade(1_000));
        assert_eq!(engine.now_ns(), 5_000);
        assert_eq!(now_signal(&engine), Some(5_000));

        // Wall clock stepped back: held at 5_000.
        assert_eq!(engine.set_live_now_ns(4_000), 5_000);
        engine.on_packet(trade(9_000));
        assert_eq!(engine.now_ns(), 5_000);

        assert_eq!(engine.set_live_now_ns(6_000), 6_000);
        engine.on_packet(trade(2_000));
        assert_eq!(engine.now_ns(), 6_000);
        assert_eq!(now_signal(&engine), Some(6_000));
    }

    /// Live, a tick runs at the time this process fired it, off the grid, and
    /// the `TimeClock` whose interval fired still pulses.
    #[test]
    fn live_time_clock_pulses_at_the_live_time() {
        let signals: Vec<SignalConfig> = vec![
            serde_json::from_value(json!({"id": "Now", "type": "Now"})).expect("signal"),
            serde_json::from_value(json!({
                "id": "TimeClock:100ms",
                "type": "TimeClock",
                "interval_seconds": 0.1
            }))
            .expect("signal"),
        ];
        let feeds: Vec<FeedConfig> =
            vec![serde_json::from_value(json!({"instrument": "COINBASE.MONUSD"})).expect("feed")];
        let mut engine = MarketDataEngine::from_signal_configs_and_feeds(
            &signals,
            &feeds,
            &SignalRegistry::with_builtins(),
        )
        .expect("engine");

        engine.set_live_now_ns(1_130_000_123);
        let notifications = engine.on_time_clock(1_100_000_000, &[100_000_000]);
        assert!(
            notifications
                .iter()
                .any(|notification| notification.id == SignalId::from("TimeClock:100ms"))
        );
        assert_eq!(
            engine
                .signal_snapshot(&SignalId::from("TimeClock:100ms"))
                .map(|snapshot| snapshot.value),
            Some(monte_signals::SignalValue::Number(1.0))
        );
        assert_eq!(engine.now_ns(), 1_130_000_123);
        assert_eq!(now_signal(&engine), Some(1_130_000_123));
        assert_eq!(engine.cycle_timestamp(1_100_000_000), 1_130_000_123);
    }
}

#[cfg(test)]
mod feed_index_tests {
    use super::*;
    use monte_feed::FeedBookLevel;
    use serde_json::json;

    const COINBASE: &str = "COINBASE.ETHUSD";
    const OKX: &str = "OKX.ETHUSDT";
    const BYBIT: &str = "BYBIT.ETHUSDT";

    fn engine() -> MarketDataEngine {
        let signals: Vec<SignalConfig> = serde_json::from_value(json!([
            {"id": "A", "type": "Midpoint", "instrument": COINBASE},
            {"id": "B", "type": "Midpoint", "instrument": OKX},
        ]))
        .expect("signals");
        // Configured out of ID order, so build order and ID order differ.
        let feeds: Vec<FeedConfig> =
            serde_json::from_value(json!([{"instrument": OKX}, {"instrument": COINBASE}]))
                .expect("feeds");
        MarketDataEngine::from_signal_configs_and_feeds(
            &signals,
            &feeds,
            &SignalRegistry::with_builtins(),
        )
        .expect("engine")
    }

    fn snapshot(instrument: &str, timestamp: u64, bid: f64, ask: f64) -> MarketDataUpdate {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            timestamp,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(bid, 1.0)],
            vec![FeedBookLevel::aggregate(ask, 1.0)],
        ))
    }

    fn index(engine: &MarketDataEngine, instrument: &str) -> FeedIndex {
        engine
            .feeds
            .index_of(&InstrumentId::from(instrument))
            .expect("feed")
    }

    #[test]
    fn a_feed_built_later_keeps_every_index_and_the_id_order() {
        let mut engine = engine();
        let okx = index(&engine, OKX);
        let coinbase = index(&engine, COINBASE);

        engine.ensure_feed(BYBIT);

        assert_eq!(index(&engine, OKX), okx);
        assert_eq!(index(&engine, COINBASE), coinbase);
        assert_eq!(index(&engine, BYBIT).get(), 2);
        assert_eq!(
            engine
                .feeds
                .keys()
                .map(InstrumentId::as_str)
                .collect::<Vec<_>>(),
            vec![BYBIT, COINBASE, OKX]
        );
        for index in engine.feeds.indices() {
            let instrument = engine.feeds.at(index).instrument();
            assert_eq!(engine.feeds.index_of(instrument), Some(index));
        }
        assert_eq!(
            engine.feeds.index_of(&InstrumentId::from("OKX.ETHUSDTP")),
            None
        );
    }

    #[test]
    fn a_snapshot_replaces_the_book_but_keeps_the_feed_marks() {
        let mut engine = engine();
        let okx = InstrumentId::from(OKX);
        engine.on_update(snapshot(COINBASE, 1, 100.0, 101.0));
        engine.on_update(snapshot(OKX, 2, 100.0, 101.0));
        assert!(engine.feed_is_valid(&okx));
        assert!(engine.feeds.is_valid_at(index(&engine, OKX)));

        assert!(engine.set_feed_stale(&okx, true));
        assert!(!engine.set_feed_stale(&okx, true));
        assert!(engine.set_feed_gapped(&okx, true));
        engine.on_update(snapshot(OKX, 3, 100.0, 101.0));
        assert!(engine.feed_is_stale(&okx) && engine.feed_is_gapped(&okx));
        assert!(!engine.feed_is_valid(&okx));
        assert!(!engine.feeds.is_valid_at(index(&engine, OKX)));

        assert!(engine.set_feed_stale(&okx, false));
        assert!(engine.set_feed_gapped(&okx, false));
        assert!(engine.feed_is_valid(&okx));

        engine.on_update(snapshot(OKX, 4, 102.0, 101.0));
        assert!(engine.feed_is_crossed(&okx));
        assert!(!engine.feeds.is_valid_at(index(&engine, OKX)));
        assert!(engine.feeds.is_valid_at(index(&engine, COINBASE)));

        let unknown = InstrumentId::from(BYBIT);
        assert!(!engine.set_feed_stale(&unknown, true));
        assert!(!engine.feed_is_stale(&unknown) && !engine.feed_is_valid(&unknown));
    }
}

#[cfg(test)]
mod packet_signal_notifications_tests {
    use super::*;
    use monte_core::Side;
    use serde_json::json;

    const BYBIT: &str = "BYBIT.ETHUSDT";

    fn engine() -> MarketDataEngine {
        let signals: Vec<SignalConfig> = serde_json::from_value(json!([
            {"id": "Bid", "type": "BookField", "instrument": BYBIT,
             "side": "bid", "field": "price", "level": 0},
            {"id": "AskQty", "type": "BookField", "instrument": BYBIT,
             "side": "ask", "field": "quantity", "level": 0},
            {"id": "Pfn", "type": "PriceForNotional", "instrument": BYBIT,
             "target_notional": 50, "metric": "mean", "invalid_if_out_of_size": false},
        ]))
        .expect("signals");
        let feeds: Vec<FeedConfig> =
            serde_json::from_value(json!([{"instrument": BYBIT}])).expect("feeds");
        MarketDataEngine::from_signal_configs_and_feeds(
            &signals,
            &feeds,
            &SignalRegistry::with_builtins(),
        )
        .expect("engine")
    }

    fn book(timestamp: u64) -> MarketDataPacket {
        let changes = (0..5)
            .flat_map(|i| {
                [
                    BookUpdate::new(timestamp, Side::Buy, 100.0 - i as f64, 0.0, 2.0),
                    BookUpdate::new(timestamp, Side::Sell, 101.0 + i as f64, 0.0, 2.0),
                ]
            })
            .collect::<Vec<_>>();
        MarketDataPacket::new(vec![MarketDataUpdate::multi_level_book_update(
            BYBIT,
            MultiLevelBookUpdate::new(timestamp, changes),
        )])
    }

    /// Several trades in one packet, each taking from the book a trade on a
    /// venue whose trades lead it changes, then a level change.
    fn trades(timestamp: u64) -> MarketDataPacket {
        MarketDataPacket::new(vec![
            MarketDataUpdate::trade_update(
                BYBIT,
                TradeUpdate::new(timestamp, Side::Buy, 101.0, 0.5),
            ),
            MarketDataUpdate::trade_update(
                BYBIT,
                TradeUpdate::new(timestamp, Side::Buy, 101.0, 2.0),
            ),
            MarketDataUpdate::trade_update(
                BYBIT,
                TradeUpdate::new(timestamp, Side::Sell, 99.0, 1.0),
            ),
            MarketDataUpdate::book_update(
                BYBIT,
                BookUpdate::new(timestamp, Side::Sell, 101.5, 0.0, 3.0),
            ),
        ])
    }

    #[test]
    fn notifications_match_the_flattened_cycles() {
        let mut by_cycles = engine();
        let mut direct = engine();
        for packet in [book(1_000), trades(2_000), book(3_000), trades(4_000)] {
            let expected = flatten_signal_notifications(by_cycles.on_packet(packet.clone()));
            let notifications = direct.on_packet_signal_notifications(packet);
            assert!(!notifications.is_empty());
            assert_eq!(notifications, expected);
            for engine in [&mut by_cycles, &mut direct] {
                engine.on_before_end_of_packet();
                engine.on_after_packet();
            }
            assert_eq!(direct.feeds, by_cycles.feeds);
        }
    }
}

#[cfg(test)]
mod scalar_feed_tests {
    use super::*;
    use monte_feed::{FeedBookLevel, ScalarUpdate};
    use monte_signals::SignalValue;
    use serde_json::json;

    #[test]
    fn scalar_only_feed_seeds_on_finite_value_and_feed_health_gates_feed_is_valid() {
        let instrument = InstrumentId::from("EXT_MODEL.MONUSDC");
        let signal_id = SignalId::from("ExternalScalar:fair");
        let configs: Vec<SignalConfig> = vec![
            serde_json::from_value(json!({
                "id": "ExternalScalar:fair",
                "type": "ExternalScalar",
                "instrument": "EXT_MODEL.MONUSDC",
                "key": "fair"
            }))
            .unwrap(),
        ];
        let mut engine = MarketDataEngine::from_signal_configs(
            &configs,
            vec![instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(engine.feeds[&instrument].seed_on_scalar());
        assert!(!engine.feed_is_valid(&instrument));
        assert!(!engine.signal_snapshot(&signal_id).unwrap().is_valid);

        // Leading None invalidation must NOT seed the feed.
        engine.on_packet(MarketDataPacket::scalar_update(ScalarUpdate::new(
            900,
            instrument.clone(),
            "fair",
            None,
        )));
        assert!(!engine.feed_is_valid(&instrument));
        assert!(!engine.signal_snapshot(&signal_id).unwrap().is_valid);

        // First finite scalar seeds both the feed and ExternalScalar.
        let cycles = engine.on_packet(MarketDataPacket::scalar_update(ScalarUpdate::new(
            1_000,
            instrument.clone(),
            "fair",
            Some(0.025),
        )));
        assert_eq!(cycles.len(), 1);
        assert!(matches!(cycles[0], MarketDataEngineCycle::Scalar { .. }));
        assert!(engine.feed_is_valid(&instrument));
        let snap = engine.signal_snapshot(&signal_id).unwrap();
        assert!(snap.is_valid);
        assert_eq!(snap.value, SignalValue::Number(0.025));

        // Feed-level stale/gapped marks gate `feed_is_valid` uniformly (without
        // mutating signal validity directly), matching book and trade signals.
        assert!(engine.set_feed_stale(&instrument, true));
        assert!(!engine.feed_is_valid(&instrument));
        assert!(engine.signal_snapshot(&signal_id).unwrap().is_valid);

        assert!(engine.set_feed_stale(&instrument, false));
        assert!(engine.feed_is_valid(&instrument));

        assert!(engine.set_feed_gapped(&instrument, true));
        assert!(!engine.feed_is_valid(&instrument));
        assert!(engine.signal_snapshot(&signal_id).unwrap().is_valid);

        assert!(engine.set_feed_gapped(&instrument, false));
        assert!(engine.feed_is_valid(&instrument));

        // Explicit None invalidates the ExternalScalar key while keeping the
        // feed seeded for other keys.
        engine.on_packet(MarketDataPacket::scalar_update(ScalarUpdate::new(
            1_100,
            instrument.clone(),
            "fair",
            None,
        )));
        assert!(engine.feed_is_valid(&instrument));
        assert!(!engine.signal_snapshot(&signal_id).unwrap().is_valid);
    }

    /// A scalar update's cycle leads with what the new time changed, as a
    /// book or trade update's does.
    #[test]
    fn a_scalar_cycle_carries_the_lead_notifications() {
        let instrument = InstrumentId::from("EXT_MODEL.MONUSDC");
        let configs: Vec<SignalConfig> = serde_json::from_value(json!([
            {"id": "Now", "type": "Now"},
            {"id": "ExternalScalar:fair", "type": "ExternalScalar",
             "instrument": "EXT_MODEL.MONUSDC", "key": "fair"},
        ]))
        .unwrap();
        let engine = || {
            MarketDataEngine::from_signal_configs(
                &configs,
                vec![instrument.clone()],
                &SignalRegistry::with_builtins(),
            )
            .unwrap()
        };
        let packet = MarketDataPacket::scalar_update(ScalarUpdate::new(
            1_000,
            instrument.clone(),
            "fair",
            Some(0.025),
        ));
        let by_cycles = flatten_signal_notifications(engine().on_packet(packet.clone()));
        let ids: Vec<&str> = by_cycles.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, ["Now", "ExternalScalar:fair"]);
        assert_eq!(by_cycles, engine().on_packet_signal_notifications(packet));
    }

    #[test]
    fn trade_subscribed_or_explicitly_disabled_feed_does_not_seed_on_scalar() {
        let trade_inst = InstrumentId::from("EXT_TRADE.MONUSDC");
        let scalar_inst = InstrumentId::from("EXT_ACTOR.MONUSDC");
        let configs: Vec<SignalConfig> = vec![
            serde_json::from_value(json!({
                "id": "ExternalScalar:t",
                "type": "ExternalScalar",
                "instrument": "EXT_TRADE.MONUSDC",
                "key": "fair"
            }))
            .unwrap(),
            serde_json::from_value(json!({
                "id": "TradeAttrImpulse:t",
                "type": "TradeAttrImpulse",
                "instrument": "EXT_TRADE.MONUSDC",
                "attr": "price"
            }))
            .unwrap(),
            serde_json::from_value(json!({
                "id": "ExternalScalar:a",
                "type": "ExternalScalar",
                "instrument": "EXT_ACTOR.MONUSDC",
                "key": "fair"
            }))
            .unwrap(),
        ];
        let mut engine = MarketDataEngine::from_signal_configs(
            &configs,
            vec![trade_inst.clone(), scalar_inst.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(!engine.feeds[&trade_inst].seed_on_scalar());
        assert!(engine.feeds[&scalar_inst].seed_on_scalar());

        // Simulates StrategyEngine disabling scalar-seeding for an actor-traded instrument.
        engine.set_feed_seed_on_scalar(&scalar_inst, false);
        assert!(!engine.feeds[&scalar_inst].seed_on_scalar());

        engine.on_packet(MarketDataPacket::scalar_update(ScalarUpdate::new(
            1_000,
            trade_inst.clone(),
            "fair",
            Some(1.0),
        )));
        engine.on_packet(MarketDataPacket::scalar_update(ScalarUpdate::new(
            1_000,
            scalar_inst.clone(),
            "fair",
            Some(1.0),
        )));
        assert!(!engine.feed_is_valid(&trade_inst));
        assert!(!engine.feed_is_valid(&scalar_inst));
    }

    #[test]
    fn book_snapshot_preserves_scalars_and_health_on_combined_feed() {
        let instrument = InstrumentId::from("EXT_MIX.MONUSDC");
        let scalar_id = SignalId::from("ExternalScalar:fair");
        let mid_id = SignalId::from("Midpoint:mid");
        let configs: Vec<SignalConfig> = vec![
            serde_json::from_value(json!({
                "id": "ExternalScalar:fair",
                "type": "ExternalScalar",
                "instrument": "EXT_MIX.MONUSDC",
                "key": "fair"
            }))
            .unwrap(),
            serde_json::from_value(json!({
                "id": "Midpoint:mid",
                "type": "Midpoint",
                "instrument": "EXT_MIX.MONUSDC"
            }))
            .unwrap(),
        ];
        let mut engine = MarketDataEngine::from_signal_configs(
            &configs,
            vec![instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        engine.on_packet(MarketDataPacket::scalar_update(ScalarUpdate::new(
            1_000,
            instrument.clone(),
            "fair",
            Some(100.5),
        )));
        assert!(
            !engine.feed_is_valid(&instrument),
            "combined feed with book subscribers must wait for its book snapshot"
        );
        assert!(engine.signal_snapshot(&scalar_id).unwrap().is_valid);

        engine.on_book_snapshot(BookSnapshot::new(
            2_000,
            instrument.clone(),
            vec![FeedBookLevel::aggregate(100.0, 5.0)],
            vec![FeedBookLevel::aggregate(101.0, 5.0)],
        ));
        assert!(engine.feed_is_valid(&instrument));
        assert_eq!(
            engine.feeds[&instrument].scalar("fair"),
            Some(100.5),
            "book snapshot must preserve previously stored scalars"
        );
        assert_eq!(
            engine.signal_snapshot(&mid_id).unwrap().value,
            SignalValue::Number(100.5)
        );
    }
}

#[cfg(test)]
mod market_data_update_dispatch_tests {
    use super::*;
    use monte_config::SignalConfig;
    use monte_core::{InstrumentId, Side, SignalId};
    use monte_feed::{MarketDataUpdatePayload, PublicTradeUpdate, TradeUpdate};
    use monte_signals::{
        Dependency, Signal, SignalContext, SignalRegistry, SignalUpdate, SignalValue,
    };
    use std::cell::RefCell;

    thread_local! {
        static CALL_LOG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    const INST: &str = "BINANCE.MONUSDT";

    struct RawTradeSignal {
        id: SignalId,
        deps: Vec<SignalId>,
        dep: Option<Dependency>,
        subs: Vec<InstrumentId>,
        value: f64,
    }

    impl Signal for RawTradeSignal {
        fn id(&self) -> &SignalId {
            &self.id
        }

        fn dependencies(&self) -> &[SignalId] {
            &self.deps
        }

        fn market_data_update_subscriptions(&self) -> &[InstrumentId] {
            &self.subs
        }

        fn resolve_dependencies(&mut self, ctx: &SignalContext) {
            if let Some(dep_id) = self.deps.first() {
                let mut dep = Dependency::new(dep_id.clone());
                dep.resolve(ctx);
                self.dep = Some(dep);
            }
        }

        fn on_market_data_update(
            &mut self,
            ctx: &SignalContext,
            event: &MarketDataUpdate,
        ) -> SignalUpdate {
            let MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) =
                &event.payload
            else {
                return SignalUpdate::none();
            };
            let upstream = self
                .dep
                .as_ref()
                .and_then(|d| ctx.valid_number(d))
                .unwrap_or(0.0);
            self.value = upstream + t.size;
            CALL_LOG.with(|log| {
                log.borrow_mut()
                    .push(format!("{}:raw={}", self.id.as_str(), self.value));
            });
            SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            }
        }

        fn value(&self) -> SignalValue {
            SignalValue::Number(self.value)
        }

        fn is_valid(&self) -> bool {
            true
        }
    }

    struct NormalizedTradeSignal {
        id: SignalId,
        subs: Vec<InstrumentId>,
        value: f64,
    }

    impl Signal for NormalizedTradeSignal {
        fn id(&self) -> &SignalId {
            &self.id
        }

        fn dependencies(&self) -> &[SignalId] {
            &[]
        }

        fn trade_update_subscriptions(&self) -> &[InstrumentId] {
            &self.subs
        }

        fn on_trade_update(
            &mut self,
            _ctx: &SignalContext,
            event: &FeedTradeUpdate,
        ) -> SignalUpdate {
            self.value = event.update.size;
            CALL_LOG.with(|log| {
                log.borrow_mut()
                    .push(format!("{}:feed={}", self.id.as_str(), self.value));
            });
            SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            }
        }

        fn value(&self) -> SignalValue {
            SignalValue::Number(self.value)
        }

        fn is_valid(&self) -> bool {
            true
        }
    }

    #[test]
    fn raw_market_data_update_runs_in_topological_order_before_feed() {
        CALL_LOG.with(|log| log.borrow_mut().clear());
        let inst = InstrumentId::from(INST);
        let mut registry = SignalRegistry::new();

        registry.register("RawA", |cfg| {
            Ok(Box::new(RawTradeSignal {
                id: cfg.id.clone().unwrap(),
                deps: Vec::new(),
                dep: None,
                subs: vec![InstrumentId::from(INST)],
                value: 0.0,
            }))
        });
        registry.register("RawB", |cfg| {
            Ok(Box::new(RawTradeSignal {
                id: cfg.id.clone().unwrap(),
                deps: vec![SignalId::from("raw_a")],
                dep: None,
                subs: vec![InstrumentId::from(INST)],
                value: 0.0,
            }))
        });
        registry.register("FeedTrade", |cfg| {
            Ok(Box::new(NormalizedTradeSignal {
                id: cfg.id.clone().unwrap(),
                subs: vec![InstrumentId::from(INST)],
                value: 0.0,
            }))
        });

        // Deliberately register RawB before RawA to verify topological sort.
        let configs = vec![
            SignalConfig {
                id: Some(SignalId::from("raw_b")),
                signal_type: Some("RawB".to_owned()),
                params: Default::default(),
            },
            SignalConfig {
                id: Some(SignalId::from("feed_trade")),
                signal_type: Some("FeedTrade".to_owned()),
                params: Default::default(),
            },
            SignalConfig {
                id: Some(SignalId::from("raw_a")),
                signal_type: Some("RawA".to_owned()),
                params: Default::default(),
            },
        ];
        let graph = SignalGraph::from_configs(&configs, &registry).expect("graph");
        let mut engine = MarketDataEngine::new(graph, [inst.clone()]);

        let update =
            MarketDataUpdate::trade_update(inst, TradeUpdate::new(1_000, Side::Buy, 0.01, 5.0));
        let cycles = engine.on_packet(MarketDataPacket::new(vec![update]));

        // 1. RawA runs before RawB (topological order), and RawB sees RawA's updated value (5 + 5 = 10).
        // 2. Both run before Feed's normalized on_trade_update.
        CALL_LOG.with(|log| {
            assert_eq!(
                *log.borrow(),
                vec!["raw_a:raw=5", "raw_b:raw=10", "feed_trade:feed=5"]
            );
        });
        let notif_ids: Vec<&str> = cycles
            .iter()
            .flat_map(|c| c.signal_notifications().iter().map(|n| n.id.as_str()))
            .collect();
        assert_eq!(notif_ids, vec!["raw_a", "raw_b", "feed_trade"]);

        // Verify on_packet vs on_packet_signal_notifications parity.
        let graph2 = SignalGraph::from_configs(&configs, &registry).expect("graph");
        let mut direct_engine = MarketDataEngine::new(graph2, [InstrumentId::from(INST)]);
        let direct_notifs =
            direct_engine.on_packet_signal_notifications(MarketDataPacket::new(vec![
                MarketDataUpdate::trade_update(
                    InstrumentId::from(INST),
                    TradeUpdate::new(1_000, Side::Buy, 0.01, 5.0),
                ),
            ]));
        let direct_ids: Vec<&str> = direct_notifs.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(direct_ids, notif_ids);
    }
}
