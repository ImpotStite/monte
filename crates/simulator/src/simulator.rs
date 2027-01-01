mod activity;
mod level_queue;
pub(crate) mod level_queue_probe;
mod level_venue;
mod maker_rewards;
mod pendle_amm;
mod pendle_fee;
mod pendle_lob;
pub(crate) use pendle_lob::PendleRest;
mod traits;

use crate::{
    config::OrderBookExchangeSimulatorConfig,
    filled_orders::FilledOrders,
    latency_trace::{LatencyLeg, LatencyTrace},
    orders::{
        SimulatedCancelRequest, SimulatedExchangeOrder, SimulatedOrder, SimulatedReplaceRequest,
    },
    records::{SimulatedFillLogRecord, SimulatedOrderLogRecord},
    reject_reason::RejectReason,
    util::{
        QTY_EPSILON, limit_price_crosses_resting, opposite_side, side_rank,
        trade_price_crosses_order, validate_positive_finite,
    },
};
pub use activity::{VenueActivity, VenueActivityKind};
pub(crate) use level_queue::LevelQueuePosition;
use level_queue::{LevelBook, LevelFeed, QueueModel};
pub use maker_rewards::{QualifyingOrders, RewardRanges, RewardSample};
use monte_core::venue_capabilities::{
    FilledTotal, ModifySupport, VenueCapabilities, child_cancel_reaches_parent, modify_total_rule,
    venue_capabilities_for_instrument,
};
use monte_core::{InstrumentId, InternalOrderId, OrderId, Side, Timestamp, VenueOrderId};
use monte_engine::{
    BookSnapshot, LevelUpdate, MarketDataPacket, MarketDataUpdate, MarketDataUpdatePayload,
    SourceExchange, TradeOrderUpdate,
};
use monte_execution::{
    ExecutionError, FillLiquidity, GenericCancel, GenericOrder, GenericReplace, OrderEvent,
};
use monte_feed::{
    BookOrder, FeedBookLevel, OrderBookUpdate, TradeUpdate, remove_orders_crossed_by,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Bound,
    sync::Arc,
};

#[derive(Clone, Debug)]
struct PendingSubmission {
    held: bool,
    visible_timestamp: Timestamp,
    sequence: u64,
    order: GenericOrder,
    immediate_or_cancel: bool,
    post_only: bool,
}

#[derive(Clone, Debug)]
struct PendingCancel {
    visible_timestamp: Timestamp,
    sequence: u64,
    cancel: GenericCancel,
    /// Sent for the new order of a modify the venue then refused, so it now
    /// names the old order, whose own cancel the strategy never requested.
    child_refused: bool,
}

#[derive(Clone, Debug)]
struct PendingReplace {
    visible_timestamp: Timestamp,
    sequence: u64,
    replace: GenericReplace,
    /// Where a modify names a total quantity, the requested resting size less
    /// parent fills unknown when it was sent.
    remaining_of_total: Option<f64>,
    post_only: bool,
}

/// Fills from book messages crossing resting orders of ours before any trade
/// reached them. Where the book leads its trades, the trade behind the move can
/// print later. The fill still counts here, so this is an upper bound on the
/// fills no trade explains.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct BookCrossFills {
    pub count: usize,
    pub quantity: f64,
}

#[derive(Clone, Debug)]
struct QueuedOrderEvent {
    event: OrderEvent,
    /// Once the order leaves the venue, its terminal event carries the key
    /// needed to route requests until the strategy receives that event.
    terminal_post_only: Option<bool>,
    /// A fill from a book message crossing the order before any trade reached it.
    book_cross: bool,
}

#[derive(Clone, Debug)]
struct PendingOrderEvent {
    visible_timestamp: Timestamp,
    sequence: u64,
    queued: QueuedOrderEvent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DueAction {
    Submission(usize),
    Cancel(usize),
    Replace(usize),
    OrderEvent(usize),
}

/// A level's side and price. The price is stored in `f64::total_cmp` order
/// (negative prices first, NaN last), so on each side the keys sort by price
/// for every price, and a price range is one range of keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct LevelKey {
    side: u8,
    price: u64,
}

impl LevelKey {
    const SIGN: u64 = 1 << 63;

    fn new(side: Side, price: f64) -> Self {
        let bits = price.to_bits();
        Self {
            side: side_rank(side),
            price: if bits & Self::SIGN == 0 {
                bits | Self::SIGN
            } else {
                !bits
            },
        }
    }

    fn side(self) -> Side {
        match self.side {
            0 => Side::Buy,
            _ => Side::Sell,
        }
    }

    fn price(self) -> f64 {
        f64::from_bits(if self.price & Self::SIGN == 0 {
            !self.price
        } else {
            self.price & !Self::SIGN
        })
    }

    /// The keys on `side` priced within `prices`. An unbounded end is the
    /// side's first or last key.
    fn range(side: Side, (low, high): (Bound<f64>, Bound<f64>)) -> (Bound<Self>, Bound<Self>) {
        let key = |price| Self::new(side, price);
        let first = Self {
            side: side_rank(side),
            price: 0,
        };
        let last = Self {
            side: side_rank(side),
            price: u64::MAX,
        };
        let bound = |price: Bound<f64>, end| match price {
            Bound::Unbounded => Bound::Included(end),
            price => price.map(key),
        };
        (bound(low, first), bound(high, last))
    }
}

#[derive(Clone, Debug, PartialEq)]
struct RealOrderState {
    key: LevelKey,
    remaining_size: f64,
    aggressed_size: f64,
    queue_sequence: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum QueueEntry {
    Real(OrderId),
    Simulated(InternalOrderId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CrossedRealLiquidity {
    MarketData,
    SimulatedOnly,
}

pub struct OrderBookExchangeSimulator {
    instrument: InstrumentId,
    config: OrderBookExchangeSimulatorConfig,
    /// Recorded latency, in place of the config's for the legs it samples.
    latency_trace: Option<Arc<LatencyTrace>>,
    /// What the instrument's venue does with modifies, from the venue
    /// capability table, so a simulated venue answers as the live one does.
    capabilities: VenueCapabilities,
    modify_total_rule: Option<FilledTotal>,
    child_cancel_reaches_parent: bool,
    /// The new and old order of each refused modify whose reply has yet to
    /// reach the strategy, where [`child_cancel_reaches_parent`].
    unreported_refusals: Vec<(InternalOrderId, InternalOrderId)>,
    queue_model: QueueModel,
    /// The venue's levels, on a level venue. Empty otherwise.
    level_book: LevelBook,
    clmm_curves: BTreeMap<LevelKey, monte_feed::CurveRange>,
    /// Per-bucket exact-price depth and cached pricing clock for `PENDLELOB`,
    /// kept empty on all price-keyed venues.
    pendle_lob: pendle_lob::PendleLobState,
    /// Book timestamp and consumed-liquidity carryover state for `PENDLE` AMM.
    pendle_amm: pendle_amm::PendleAmmState,
    /// Whether the venue is order-by-order, so updates remove the real orders
    /// they prove stale, as the strategy's feed does.
    removes_stale_orders: bool,
    /// Lighter handles each key's requests in the order they were sent.
    is_lighter: bool,
    /// Last visibility per key. Single-key traffic uses only slot zero.
    last_fifo_visible_timestamp: [Timestamp; 2],
    next_request_sequence: u64,
    next_exchange_order_sequence: u64,
    next_order_sequence: u64,
    next_fill_sequence: u64,
    pending_submissions: Vec<PendingSubmission>,
    pending_cancels: Vec<PendingCancel>,
    pending_replaces: Vec<PendingReplace>,
    pending_order_events: Vec<PendingOrderEvent>,
    live_orders: BTreeMap<InternalOrderId, SimulatedOrder>,
    /// Our orders that have fully filled, so a later cancel of one is refused
    /// as already filled, not as unknown.
    filled_orders: FilledOrders,
    real_queues: BTreeMap<LevelKey, VecDeque<OrderId>>,
    real_order_locations: BTreeMap<OrderId, LevelKey>,
    real_orders: BTreeMap<OrderId, RealOrderState>,
    real_order_aggressed_sizes: BTreeMap<OrderId, f64>,
    simulated_only_real_orders: BTreeSet<OrderId>,
    events: VecDeque<QueuedOrderEvent>,
    retain_logs: bool,
    /// `None` unless asked for.
    activity: Option<activity::ActivityLog>,
    submitted_order_count: usize,
    fill_count: usize,
    book_cross_fills: BookCrossFills,
    order_log: Vec<SimulatedOrderLogRecord>,
    fill_log: Vec<SimulatedFillLogRecord>,
    /// Samples our orders for Pendle's maker rewards, when asked to.
    reward_meter: Option<maker_rewards::RewardMeter>,
}

/// What a late PENDLELOB print must leave alone.
struct SetAside {
    newer_orders: BTreeMap<InternalOrderId, SimulatedOrder>,
    level_book: LevelBook,
    pendle_lob: pendle_lob::PendleLobState,
}

impl OrderBookExchangeSimulator {
    pub fn new(
        instrument: impl Into<InstrumentId>,
        config: OrderBookExchangeSimulatorConfig,
    ) -> Self {
        config.assert_valid();
        let instrument = instrument.into();
        let exchange = SourceExchange::from_instrument(&instrument);
        assert!(
            exchange == SourceExchange::PendleLob || config.taker_fee_per_year_bps.is_none(),
            "taker_fee_per_year_bps is only supported on PENDLELOB instruments; got {instrument}"
        );
        assert!(
            exchange == SourceExchange::PendleLob || config.pendle_lob_pt_decimals.is_none(),
            "pendle_lob_pt_decimals is only supported on PENDLELOB instruments; got {instrument}"
        );
        let is_lighter = exchange == SourceExchange::Lighter;
        assert!(
            is_lighter || (config.lighter_account_type.is_none() && !config.split_maker_taker),
            "lighter_account_type is only supported on Lighter instruments; got {instrument}"
        );
        assert!(
            config.level_queue_model.supports(&instrument),
            "level_queue_model pendle_front is only supported on PENDLELOB instruments; got \
             {instrument}"
        );
        let mut queue_model =
            QueueModel::for_instrument(&instrument).unwrap_or(QueueModel::OrderByOrder);
        if let (QueueModel::PendleLob(model), Some(pt_decimals)) =
            (&mut queue_model, config.pendle_lob_pt_decimals)
        {
            model.set_pt_decimals(pt_decimals);
        }
        Self {
            capabilities: venue_capabilities_for_instrument(&instrument),
            modify_total_rule: modify_total_rule(&instrument),
            child_cancel_reaches_parent: child_cancel_reaches_parent(&instrument),
            unreported_refusals: Vec::new(),
            removes_stale_orders: exchange.is_order_by_order(),
            is_lighter,
            last_fifo_visible_timestamp: [0; 2],
            queue_model,
            clmm_curves: BTreeMap::new(),
            level_book: LevelBook::new(match queue_model {
                QueueModel::Levels(feed) => feed,
                QueueModel::PendleLob(model) => model.feed,
                QueueModel::OrderByOrder | QueueModel::Clmm | QueueModel::PendleAmm(_) => {
                    LevelFeed::default()
                }
            }),
            pendle_lob: pendle_lob::PendleLobState::default(),
            pendle_amm: pendle_amm::PendleAmmState::default(),
            instrument,
            config,
            latency_trace: None,
            next_request_sequence: 1,
            next_exchange_order_sequence: 1,
            next_order_sequence: 1,
            next_fill_sequence: 1,
            pending_submissions: Vec::new(),
            pending_cancels: Vec::new(),
            pending_replaces: Vec::new(),
            pending_order_events: Vec::new(),
            live_orders: BTreeMap::new(),
            filled_orders: FilledOrders::default(),
            real_queues: BTreeMap::new(),
            real_order_locations: BTreeMap::new(),
            real_orders: BTreeMap::new(),
            real_order_aggressed_sizes: BTreeMap::new(),
            simulated_only_real_orders: BTreeSet::new(),
            events: VecDeque::new(),
            retain_logs: true,
            activity: None,
            submitted_order_count: 0,
            fill_count: 0,
            book_cross_fills: BookCrossFills::default(),
            order_log: Vec::new(),
            fill_log: Vec::new(),
            reward_meter: None,
        }
    }

    /// Replay recorded latency in place of the config's fixed values. Only on
    /// venue time, whose stamps are what a request's latency was recorded to.
    pub(crate) fn set_latency_trace(&mut self, trace: Arc<LatencyTrace>) {
        assert_eq!(self.config.clock(), crate::SimulatorClock::Venue);
        self.latency_trace = Some(trace);
    }

    /// Whether the simulator can place an order of ours in this
    /// instrument's queues: an order-by-order venue, or an enabled level
    /// venue (see `QueueModel::for_instrument`). Anywhere else an order would
    /// join an empty queue and fill on every trade at its price.
    pub fn simulates(instrument: &InstrumentId) -> bool {
        QueueModel::for_instrument(instrument).is_some()
    }

    pub fn instrument(&self) -> &InstrumentId {
        &self.instrument
    }

    pub fn config(&self) -> OrderBookExchangeSimulatorConfig {
        self.config
    }

    pub fn live_order(&self, local_order_id: &InternalOrderId) -> Option<&SimulatedOrder> {
        self.live_orders.get(local_order_id)
    }

    pub fn real_queue(&self, side: Side, price: f64) -> Vec<OrderId> {
        self.real_queues
            .get(&LevelKey::new(side, price))
            .map(|queue| queue.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn order_log(&self) -> &[SimulatedOrderLogRecord] {
        &self.order_log
    }

    pub fn fill_log(&self) -> &[SimulatedFillLogRecord] {
        &self.fill_log
    }

    pub fn set_log_retention(&mut self, retain_logs: bool) {
        self.retain_logs = retain_logs;
        if !retain_logs {
            self.order_log.clear();
            self.fill_log.clear();
        }
    }

    pub fn submitted_order_count(&self) -> usize {
        self.submitted_order_count
    }

    /// Fills the strategy has received. One can still be on its way to the
    /// strategy when a run ends.
    pub fn fill_count(&self) -> usize {
        let on_the_way = self
            .undelivered_events()
            .filter(|queued| matches!(queued.event, OrderEvent::Filled { .. }))
            .count();
        self.fill_count - on_the_way
    }

    /// Events the strategy has yet to receive.
    fn undelivered_events(&self) -> impl Iterator<Item = &QueuedOrderEvent> {
        let pending = self.pending_order_events.iter();
        self.events
            .iter()
            .chain(pending.map(|pending| &pending.queued))
    }

    /// The part of [`Self::fill_count`] that came from book messages crossing
    /// our orders (see `fill_level_crosses`), or `None` on a venue without
    /// price levels to cross them.
    pub fn book_cross_fills(&self) -> Option<BookCrossFills> {
        matches!(self.queue_model, QueueModel::Levels(_)).then(|| {
            let mut fills = self.book_cross_fills;
            for queued in self.undelivered_events().filter(|queued| queued.book_cross) {
                if let OrderEvent::Filled { quantity, .. } = &queued.event {
                    fills.count -= 1;
                    fills.quantity -= quantity;
                }
            }
            fills
        })
    }

    pub fn submit_generic(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<SimulatedExchangeOrder, ExecutionError> {
        self.submit_with_mode(timestamp, order, false, false)
    }

    fn submit_ioc_generic(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<SimulatedExchangeOrder, ExecutionError> {
        self.submit_with_mode(timestamp, order, true, false)
    }

    fn submit_arrival(&self, sent: Timestamp, post_only: bool) -> Timestamp {
        let leg = if post_only {
            LatencyLeg::AloSubmit
        } else {
            LatencyLeg::NonAloSubmit
        };
        let fixed_ns = self.config.submit_latency_ns(post_only);
        arrival(self.latency_trace.as_deref(), leg, sent, fixed_ns)
    }

    fn cancel_arrival(&self, sent: Timestamp) -> Timestamp {
        let fixed_ns = self.config.cancel_latency_ns();
        arrival(
            self.latency_trace.as_deref(),
            LatencyLeg::Cancel,
            sent,
            fixed_ns,
        )
    }

    /// A modify takes the longer of its submit and its cancel.
    pub(crate) fn modify_arrival(&self, sent: Timestamp, post_only: bool) -> Timestamp {
        self.submit_arrival(sent, post_only)
            .max(self.cancel_arrival(sent))
    }

    /// When the strategy receives a response the venue stamped at `stamped`.
    fn response_arrival(&self, stamped: Timestamp) -> Timestamp {
        arrival(
            self.latency_trace.as_deref(),
            LatencyLeg::Response,
            stamped,
            self.config.response_latency_ns(),
        )
    }

    /// `arrival` at the venue, held behind earlier requests on the same
    /// Lighter key.
    fn schedule_visible_timestamp(&mut self, arrival: Timestamp, post_only: bool) -> Timestamp {
        if self.is_lighter {
            let key = usize::from(self.config.split_maker_taker && !post_only);
            let last = &mut self.last_fifo_visible_timestamp[key];
            *last = arrival.max(*last);
            *last
        } else {
            arrival
        }
    }

    fn submit_with_mode(
        &mut self,
        timestamp: Timestamp,
        mut order: GenericOrder,
        immediate_or_cancel: bool,
        post_only: bool,
    ) -> Result<SimulatedExchangeOrder, ExecutionError> {
        validate_positive_finite("price", order.price)?;
        validate_positive_finite("size", order.size)?;
        order.price = self.level_book.feed().matching_price(order.price);
        let visible_timestamp =
            self.schedule_visible_timestamp(self.submit_arrival(timestamp, post_only), post_only);
        let exchange_order = SimulatedExchangeOrder {
            timestamp,
            visible_timestamp,
            local_order_id: order.local_order_id.clone(),
            side: order.side,
            price: order.price,
            size: order.size,
        };
        self.submitted_order_count += 1;
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::submit_requested(
                    timestamp,
                    visible_timestamp,
                    &order,
                ));
        }
        let sequence = self.next_sequence();
        self.pending_submissions.push(PendingSubmission {
            held: false,
            visible_timestamp,
            sequence,
            order,
            immediate_or_cancel,
            post_only,
        });
        self.record_request(visible_timestamp, VenueActivityKind::Order);
        Ok(exchange_order)
    }

    pub fn cancel_generic(
        &mut self,
        timestamp: Timestamp,
        cancel: GenericCancel,
    ) -> Result<SimulatedCancelRequest, ExecutionError> {
        let arrival = self.cancel_arrival(timestamp);
        let refused_parent = self.unreported_refusal_parent(&cancel.local_order_id);
        let route = self.order_post_only(refused_parent.as_ref().unwrap_or(&cancel.local_order_id));
        let reaches_venue = route.is_some()
            || refused_parent.is_some()
            || (!self.is_lighter
                && self
                    .unreported_order_event(&cancel.local_order_id)
                    .is_some());
        let visible_timestamp = if let Some(post_only) = route {
            self.schedule_visible_timestamp(arrival, post_only)
        } else {
            arrival
        };
        let request = SimulatedCancelRequest {
            timestamp,
            visible_timestamp,
            local_order_id: cancel.local_order_id.clone(),
            exchange_order_id: cancel.exchange_order_id.clone(),
        };
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::cancel_requested(
                    timestamp,
                    visible_timestamp,
                    &cancel,
                ));
        }
        if reaches_venue {
            let sequence = self.next_sequence();
            let child_refused = refused_parent.is_some();
            let mut cancel = cancel;
            if let Some(parent) = refused_parent {
                cancel.local_order_id = parent;
            }
            self.pending_cancels.push(PendingCancel {
                visible_timestamp,
                sequence,
                cancel,
                child_refused,
            });
        } else {
            let reject_reason = self.gone_order_cancel_reject_reason(&cancel.local_order_id);
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_rejected(
                        timestamp,
                        cancel.local_order_id.clone(),
                        cancel.exchange_order_id.clone(),
                        reject_reason,
                    ));
            }
            self.emit(
                OrderEvent::CancelRejected {
                    timestamp,
                    internal_order_id: cancel.local_order_id,
                    reason: reject_reason.execution_reason(),
                    transaction_hash: None,
                },
                None,
            );
        }
        self.record_request(visible_timestamp, VenueActivityKind::Cancel);
        Ok(request)
    }

    /// Replace the parent with a new order at the modify latency. If the parent
    /// is gone by then, the new order is rejected. A post-only order that would
    /// cross leaves the parent where the venue does both or neither (Crystal,
    /// OKX), and cancels it where the venue cancels it anyway (KURU2,
    /// Hyperliquid).
    pub fn replace_generic(
        &mut self,
        timestamp: Timestamp,
        mut replace: GenericReplace,
        post_only: bool,
    ) -> Result<SimulatedReplaceRequest, ExecutionError> {
        validate_positive_finite("price", replace.order.price)?;
        validate_positive_finite("size", replace.order.size)?;
        replace.order.price = self.level_book.feed().matching_price(replace.order.price);
        // A replace submits a new order, so it counts like any other submit.
        self.submitted_order_count += 1;
        let arrival = self.modify_arrival(timestamp, post_only);
        if self.config.split_maker_taker
            && self
                .order_post_only(&replace.parent.local_order_id)
                .is_some_and(|alo| alo != post_only)
        {
            return Err(ExecutionError::new(
                "changing Lighter key requires cancel and submit",
            ));
        }
        // A faster modify cannot overtake the modify that creates its parent.
        let parent_visible = self
            .pending_replaces
            .iter()
            .find(|pending| pending.replace.order.local_order_id == replace.parent.local_order_id)
            .filter(|_| self.capabilities.pipelines_modifies())
            .map(|pending| pending.visible_timestamp);
        let can_replace = parent_visible.is_some()
            || self
                .live_orders
                .contains_key(&replace.parent.local_order_id)
            || self
                .unreported_order_event(&replace.parent.local_order_id)
                .is_some();
        let visible_timestamp = if can_replace {
            self.schedule_visible_timestamp(arrival, post_only)
                .max(parent_visible.unwrap_or_default())
        } else {
            arrival
        };
        let request = SimulatedReplaceRequest {
            timestamp,
            visible_timestamp,
            parent_local_order_id: replace.parent.local_order_id.clone(),
            parent_exchange_order_id: replace.parent.exchange_order_id.clone(),
            local_order_id: replace.order.local_order_id.clone(),
            side: replace.order.side,
            price: replace.order.price,
            size: replace.order.size,
        };
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::replace_requested(
                    timestamp,
                    visible_timestamp,
                    &replace,
                ));
        }
        if can_replace {
            let sequence = self.next_sequence();
            let remaining_of_total = self
                .live_orders
                .get(&replace.parent.local_order_id)
                .filter(|_| self.modify_total_rule.is_some())
                .map(|parent| {
                    // Deduct the actual fills in report order, as the order manager
                    // does. Subtracting large parent balances loses small fills.
                    parent
                        .unreported_fills
                        .iter()
                        .filter(|(received, _)| *received > timestamp)
                        .fold(replace.order.size, |size, (_, quantity)| size - quantity)
                });
            self.pending_replaces.push(PendingReplace {
                remaining_of_total,
                visible_timestamp,
                sequence,
                replace,
                post_only,
            });
        } else {
            self.reject_replace_with_gone_parent(timestamp, &replace, None);
        }
        self.record_request(visible_timestamp, VenueActivityKind::Order);
        Ok(request)
    }

    /// Apply executed fills still awaiting delivery to the strategy's position.
    /// On receive time the simulator may already have seen future packets.
    pub(crate) fn venue_position(&self, observed: f64) -> f64 {
        if self.config.clock() != crate::SimulatorClock::Venue {
            return observed;
        }
        self.events
            .iter()
            .fold(observed, |position, queued| match &queued.event {
                OrderEvent::Filled {
                    side: Side::Buy,
                    quantity,
                    ..
                } => position + quantity,
                OrderEvent::Filled {
                    side: Side::Sell,
                    quantity,
                    ..
                } => position - quantity,
                _ => position,
            })
    }

    fn emit(&mut self, event: OrderEvent, terminal_post_only: Option<bool>) {
        self.events.push_back(QueuedOrderEvent {
            event,
            terminal_post_only,
            book_cross: false,
        });
    }

    fn emit_cancel_accepted(
        &mut self,
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        post_only: bool,
    ) {
        self.emit(
            OrderEvent::CancelAccepted {
                timestamp,
                internal_order_id,
                transaction_hash: None,
            },
            Some(post_only),
        );
    }

    fn emit_fill_or_expiry(
        &mut self,
        timestamp: Timestamp,
        event: OrderEvent,
        terminal_post_only: Option<bool>,
        book_cross: bool,
    ) {
        let visible_timestamp = event.timestamp();
        let queued = QueuedOrderEvent {
            event,
            terminal_post_only,
            book_cross,
        };
        if visible_timestamp <= timestamp {
            self.events.push_back(queued);
        } else {
            let sequence = self.next_sequence();
            self.pending_order_events.push(PendingOrderEvent {
                visible_timestamp,
                sequence,
                queued,
            });
        }
    }

    /// Every event emitted so far, each stamped when the strategy receives
    /// it.
    pub fn poll_events(&mut self) -> Vec<OrderEvent> {
        let mut events: Vec<_> = self.events.drain(..).map(|queued| queued.event).collect();
        self.mark_received(&mut events);
        events
    }

    /// Whether `poll_events` has anything to return.
    pub fn has_pending_events(&self) -> bool {
        !self.events.is_empty()
    }

    /// Whether polling at this cutoff would deliver an event. A later
    /// response may be queued before an earlier one, so check the whole queue.
    pub(crate) fn has_events_until(&self, timestamp: Timestamp) -> bool {
        self.events
            .iter()
            .any(|queued| self.response_arrival(queued.event.timestamp()) <= timestamp)
    }

    /// First activation or response delivery. Responses can be queued out of order.
    pub(crate) fn next_work_timestamp(&self) -> Option<Timestamp> {
        let activation = self.next_due_action(Timestamp::MAX).map(|(_, (ts, _))| ts);
        self.events
            .iter()
            .map(|queued| self.response_arrival(queued.event.timestamp()))
            .chain(activation)
            .min()
    }

    /// The first [`Self::next_work_timestamp`] past `after`. Work at or before
    /// it can stay queued, and must not hide what comes next.
    pub(crate) fn next_work_after(&self, after: Timestamp) -> Option<Timestamp> {
        let events = self
            .events
            .iter()
            .map(|queued| self.response_arrival(queued.event.timestamp()));
        let submissions = self.pending_submissions.iter().map(|p| p.visible_timestamp);
        let cancels = self.pending_cancels.iter().map(|p| p.visible_timestamp);
        let replaces = self.pending_replaces.iter().map(|p| p.visible_timestamp);
        let order_events = self
            .pending_order_events
            .iter()
            .map(|p| p.visible_timestamp);
        events
            .chain(submissions)
            .chain(cancels)
            .chain(replaces)
            .chain(order_events)
            .filter(|&timestamp| timestamp > after)
            .min()
    }

    /// Earliest pending request or event timestamp, or `Some(0)` if events are queued.
    pub fn next_event_timestamp(&self) -> Option<Timestamp> {
        if !self.events.is_empty() {
            return Some(0);
        }
        self.next_due_action(Timestamp::MAX).map(|(_, (ts, _))| ts)
    }

    /// The events the strategy has received by `timestamp`, each stamped
    /// when it was received: on venue time, a response latency after the
    /// venue stamped it. Events received together keep the venue's order.
    pub fn poll_events_until(&mut self, timestamp: Timestamp) -> Vec<OrderEvent> {
        let mut due = Vec::new();
        let mut pending = VecDeque::new();
        while let Some(queued) = self.events.pop_front() {
            if self.response_arrival(queued.event.timestamp()) <= timestamp {
                due.push(queued.event);
            } else {
                pending.push_back(queued);
            }
        }
        self.events = pending;
        due.sort_by_key(OrderEvent::timestamp);
        self.mark_received(&mut due);
        due
    }

    /// Restamp events with when the strategy receives them.
    fn mark_received(&mut self, events: &mut [OrderEvent]) {
        self.record_fills(events);
        for event in events {
            let stamped = event.timestamp();
            let received = self.response_arrival(stamped);
            if received != stamped {
                event.set_timestamp(received);
            }
        }
    }

    pub fn advance_to(&mut self, timestamp: Timestamp) {
        while let Some(at) = self.next_reward_sample(timestamp) {
            self.run_due_actions(at);
            self.sample_rewards();
        }
        self.run_due_actions(timestamp);
        self.invalidate_if_pendle_expired(timestamp);
    }

    fn run_due_actions(&mut self, timestamp: Timestamp) {
        while let Some((due, _)) = self.next_due_action(timestamp) {
            match due {
                DueAction::Submission(submit_index) => {
                    let pending = self.pending_submissions.remove(submit_index);
                    self.activate_submission(pending);
                }
                DueAction::Cancel(cancel_index) => {
                    let pending = self.pending_cancels.remove(cancel_index);
                    self.activate_cancel(pending);
                }
                DueAction::Replace(replace_index) => {
                    let pending = self.pending_replaces.remove(replace_index);
                    self.activate_replace(pending);
                }
                DueAction::OrderEvent(event_index) => {
                    let pending = self.pending_order_events.remove(event_index);
                    self.events.push_back(pending.queued);
                }
            }
        }
    }

    pub fn on_market_data_packet(&mut self, packet: &MarketDataPacket) {
        for update in packet.updates() {
            self.on_market_data_update(update);
        }
    }

    /// Book-leading feeds reconcile delayed trades against reductions tagged
    /// with each case's order sequence. Transformed books have their own models.
    pub(crate) fn can_share_depth(&self) -> bool {
        matches!(self.queue_model, QueueModel::Levels(feed)
            if feed.book_lead_ns == 0 && !feed.is_kalshi && !feed.is_kraken_futures)
    }

    #[cfg(test)]
    pub(crate) fn shares_depth_with(&self, other: &Self) -> bool {
        self.level_book.shares_depth(&other.level_book)
    }

    /// All cases have the same eligible instrument and simulator timeline.
    pub(crate) fn replay_level_batch(cases: &mut [&mut Self], packet: &MarketDataPacket) {
        let (first, rest) = cases.split_first_mut().unwrap();
        for update in packet.updates() {
            let snapshot = update.as_book_snapshot();
            let delta = match &update.payload {
                MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(c)) => {
                    Some((c.timestamp, std::slice::from_ref(c)))
                }
                MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(c)) => {
                    Some((c.timestamp, c.updates.as_slice()))
                }
                _ => None,
            };
            let image = snapshot.filter(|s| {
                s.instrument == first.instrument && !(s.bids.is_empty() && s.asks.is_empty())
            });
            let shared = update.instrument() == &first.instrument
                && if image.is_some() {
                    rest.iter()
                        .all(|s| s.level_book.can_follow_snapshot(&first.level_book))
                } else {
                    delta.is_some()
                        && !first.level_book.recovering()
                        && rest
                            .iter()
                            .all(|s| s.level_book.shares_depth(&first.level_book))
                };
            if !shared {
                first.on_market_data_update(update);
                for case in &mut *rest {
                    case.on_market_data_update(update);
                }
                continue;
            }
            for case in &mut *rest {
                case.advance_to(update.timestamp());
                if let Some(snapshot) = image {
                    case.advance_to(snapshot.timestamp);
                }
                case.level_book.detach_depth();
            }
            first.on_market_data_update(update);
            let (at, changes) = if let Some(snapshot) = image {
                (snapshot.timestamp, &[][..])
            } else {
                delta.unwrap()
            };
            for case in &mut *rest {
                case.level_book.next_order_sequence = case.next_order_sequence;
                case.level_book.follow_depth(&first.level_book, changes);
                case.update_level_queues(at, None);
                case.fill_level_crosses(at);
            }
        }
    }

    pub fn on_market_data_update(&mut self, update: &MarketDataUpdate) {
        self.advance_to(update.timestamp());
        if update.instrument() != &self.instrument || self.missed_before_reseed(update) {
            return;
        }
        let set_aside = self.set_aside_for_late_print(update);
        self.apply_market_data_update(update);
        if let Some(aside) = set_aside {
            self.live_orders.extend(aside.newer_orders);
            self.level_book = aside.level_book;
            self.pendle_lob = aside.pendle_lob;
        }
        let received = update.header.source_received_timestamp_ns;
        self.level_book
            .note_reseed(received.unwrap_or(update.timestamp()));
    }

    /// Whether `update` is a trade missed while the book was lost, which a
    /// recorder can get from the venue on reconnecting. It must fill nothing:
    /// our orders may be newer than it, and the new book already reflects it.
    /// Pendle's block times trail its receive times too far to tell.
    fn missed_before_reseed(&self, update: &MarketDataUpdate) -> bool {
        let MarketDataUpdatePayload::PublicTrade(trade) = &update.payload else {
            return false;
        };
        let resting_side = opposite_side(trade.trade_update().side);
        matches!(self.queue_model, QueueModel::Levels(_))
            && update
                .header
                .venue_timestamp_ns
                .is_some_and(|at| self.level_book.predates_reseed(resting_side, at))
    }

    /// The PENDLELOB recorder adds the fills of an RPC outage once it ends. Only
    /// orders that were resting then can have met the taker, and the book
    /// already shows what it took. So hide the newer orders from such a print,
    /// and return them with the book to put back after it.
    fn set_aside_for_late_print(&mut self, update: &MarketDataUpdate) -> Option<SetAside> {
        let block = update.header.venue_timestamp_ns?;
        if !matches!(self.queue_model, QueueModel::PendleLob(_))
            || !matches!(update.payload, MarketDataUpdatePayload::PublicTrade(_))
            || update.timestamp().saturating_sub(block) <= pendle_lob::LATE_PRINT_NS
            || self.invalidate_if_pendle_expired(update.timestamp())
        {
            return None;
        }
        let (resting, newer_orders) = std::mem::take(&mut self.live_orders)
            .into_iter()
            .partition(|(_, order)| order.accepted_timestamp <= block);
        self.live_orders = resting;
        Some(SetAside {
            newer_orders,
            level_book: self.level_book.clone(),
            pendle_lob: self.pendle_lob.clone(),
        })
    }

    fn apply_market_data_update(&mut self, update: &MarketDataUpdate) {
        let batch = self.level_book.feed().matching.batch(update);
        if let Some(snapshot) = update.as_book_snapshot() {
            if (batch.is_some()
                || self.level_book.feed().is_kalshi
                || matches!(self.queue_model, QueueModel::PendleAmm(_)))
                && let monte_feed::SourceEventType::Generic(origin) =
                    update.header.source_event_type
            {
                self.apply_level_image(snapshot, origin, update.header.curve_timestamp_ns, batch);
            } else {
                self.apply_book_snapshot(snapshot);
            }
            return;
        }
        if matches!(
            self.queue_model,
            QueueModel::Levels(_)
                | QueueModel::Clmm
                | QueueModel::PendleAmm(_)
                | QueueModel::PendleLob(_)
        ) {
            match &update.payload {
                // Off-book prints never consume visible depth.
                MarketDataUpdatePayload::PublicTrade(trade) if !trade.is_book_trade() => {
                    if trade.is_rpi_trade() {
                        self.fill_orders_better_than_rpi_trade(trade.trade_update());
                    }
                    return;
                }
                MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(change)) => {
                    self.apply_level_changes(
                        change.timestamp,
                        std::slice::from_ref(change),
                        batch,
                        None,
                        None,
                        update.header.curve_timestamp_ns,
                    );
                    return;
                }
                MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(changes)) => {
                    self.apply_level_changes(
                        changes.timestamp,
                        &changes.updates,
                        batch,
                        changes.pendle_redraw,
                        changes.pendle_pt_out,
                        update.header.curve_timestamp_ns,
                    );
                    return;
                }
                _ => {}
            }
        }
        if !self.on_trade_order_update(update) {
            if let Some(trade) = update.as_trade_update() {
                self.on_trade_update_at(
                    update.instrument(),
                    trade,
                    batch,
                    update.header.venue_timestamp_ns,
                );
            }
            if let Some(order_update) = update.as_order_book_update() {
                self.on_order_book_update(update.instrument(), order_update);
            }
        }
        // The rule the strategy's feed applies (`Feed::remove_stale_orders`).
        // Without it a stale order the feed no longer shows would keep
        // rejecting post-only orders that cross it and absorb fills ahead of
        // ours.
        if self.removes_stale_orders {
            for evidence in update.crossing_evidence().into_iter().flatten() {
                remove_orders_crossed_by(self, evidence);
            }
        }
    }

    /// Apply a snapshot received at its own timestamp. One that was restamped
    /// must go through [`Self::on_market_data_update`], whose header keeps when
    /// it was received.
    pub fn on_book_snapshot(&mut self, snapshot: &BookSnapshot) {
        self.apply_book_snapshot(snapshot);
        if snapshot.instrument == self.instrument {
            self.level_book.note_reseed(snapshot.timestamp);
        }
    }

    fn apply_book_snapshot(&mut self, snapshot: &BookSnapshot) {
        if snapshot.instrument != self.instrument {
            return;
        }
        self.advance_to(snapshot.timestamp);
        if matches!(
            self.queue_model,
            QueueModel::Levels(_)
                | QueueModel::Clmm
                | QueueModel::PendleAmm(_)
                | QueueModel::PendleLob(_)
        ) {
            self.apply_level_image(
                snapshot,
                monte_feed::GenericSourceEventType::BookSnapshot,
                None,
                None,
            );
            return;
        }
        self.real_queues.clear();
        self.real_order_locations.clear();
        self.real_orders.clear();
        self.simulated_only_real_orders.clear();
        self.insert_snapshot_levels(Side::Buy, &snapshot.bids);
        self.insert_snapshot_levels(Side::Sell, &snapshot.asks);
        self.refresh_front_attachments();
    }

    pub fn on_order_book_update(&mut self, instrument: &InstrumentId, update: &OrderBookUpdate) {
        if instrument != &self.instrument {
            return;
        }
        self.advance_to(update.book_update.timestamp);
        self.apply_real_order_update(update);
    }

    pub fn on_trade_update(&mut self, instrument: &InstrumentId, update: &TradeUpdate) {
        self.on_trade_update_at(instrument, update, None, None);
    }

    fn on_trade_update_at(
        &mut self,
        instrument: &InstrumentId,
        update: &TradeUpdate,
        batch: Option<Timestamp>,
        venue_timestamp: Option<Timestamp>,
    ) {
        if instrument != &self.instrument {
            return;
        }
        self.advance_to(update.timestamp);
        let resting_side = opposite_side(update.side);
        if matches!(self.queue_model, QueueModel::PendleAmm(_)) {
            self.invalidate_if_pendle_expired(update.timestamp);
            // Pendle AMM holds no resting simulated orders; the swap's
            // MultiLevelBookUpdate updates `level_book` in the same packet.
            return;
        }
        if matches!(self.queue_model, QueueModel::Clmm) {
            // The swap's curve follows in the same packet and holds exactly
            // what traded past each order. Filling from the print as well
            // counts it twice, and a dust print's rounded price can cross
            // orders the pool never reached.
            return;
        }
        if let QueueModel::PendleLob(model) = &mut self.queue_model {
            model.observe_quantities(std::iter::once(update.size));
            let model = *model;
            if self.invalidate_if_pendle_expired(update.timestamp) {
                return;
            }
            // Block time determines price, while receive time schedules the print.
            // Legacy recordings only have receive time.
            let pricing_ts = venue_timestamp.unwrap_or(update.timestamp);
            let mut error = model.settlement_error(update.price, update.size);
            if venue_timestamp.is_none() {
                error += model.drift(update.price, pricing_ts, pendle_lob::PRINT_DELAY_NS);
            }
            let Some(print) = self.match_pendle_print(
                model,
                resting_side,
                (update.price, update.size),
                pricing_ts,
                error,
            ) else {
                return;
            };
            self.fill_level_trade(
                update.timestamp,
                resting_side,
                print.key,
                update.size,
                batch,
                Some(print),
            );
            return;
        }
        if matches!(self.queue_model, QueueModel::Levels(_)) {
            let price = self.level_book.feed().matching_price(update.price);
            self.fill_level_trade(
                update.timestamp,
                resting_side,
                price,
                update.size,
                batch,
                None,
            );
            return;
        }
        let remaining = self.fill_trade_through_orders(
            update.timestamp,
            resting_side,
            update.price,
            update.size,
        );
        self.fill_front_orders(update.timestamp, resting_side, update.price, remaining);
    }

    /// A taker that filled an RPI order would have met any better-priced order
    /// of ours first, and everything resting ahead of it. So nothing is left
    /// ahead of those orders, even ones the trade had no size left to fill.
    /// The visible book never showed the RPI order, so its depth stays as is.
    fn fill_orders_better_than_rpi_trade(&mut self, trade: &TradeUpdate) {
        let resting_side = opposite_side(trade.side);
        if self.level_book.awaiting_seed(resting_side) || !(trade.price > 0.0 && trade.size > 0.0) {
            return;
        }
        self.advance_to(trade.timestamp);
        for (_, id) in self.orders_traded_through(resting_side, trade.price) {
            if let Some(order) = self.live_orders.get_mut(&id)
                && let Some(position) = order.level_queue.as_mut()
            {
                position.clear_through(None, None);
            }
        }
        self.fill_trade_through_orders(trade.timestamp, resting_side, trade.price, trade.size);
    }

    fn on_trade_order_update(&mut self, update: &MarketDataUpdate) -> bool {
        match &update.payload {
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
                self.on_order_trade_update(
                    &update.order_book_update,
                    &update.trade_update,
                    Some(&update.order_book_update.order_id),
                );
                true
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
                self.on_order_trade_update(
                    &update.order_book_update,
                    &update.trade_update,
                    Some(&update.order_book_update.order_id),
                );
                true
            }
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
                self.on_order_trade_update(
                    &update.order_book_update,
                    &update.trade_update,
                    Some(&update.order_book_update.order_id),
                );
                true
            }
            _ => false,
        }
    }

    fn on_order_trade_update(
        &mut self,
        order_update: &OrderBookUpdate,
        trade_update: &TradeUpdate,
        traded_order_id: Option<&OrderId>,
    ) {
        self.advance_to(trade_update.timestamp);
        let resting_side = opposite_side(trade_update.side);
        let simulated_quantity = self.fill_trade_through_orders(
            trade_update.timestamp,
            resting_side,
            trade_update.price,
            trade_update.size,
        );
        self.fill_queue_at_trade_price(
            trade_update.timestamp,
            resting_side,
            trade_update.price,
            trade_update.size,
            simulated_quantity,
            traded_order_id,
        );
        self.apply_trade_order_source_update(order_update);
    }

    fn insert_snapshot_levels(&mut self, side: Side, levels: &[FeedBookLevel]) {
        for level in levels {
            let key = LevelKey::new(side, level.price);
            for order in level.orders() {
                self.insert_snapshot_order(key, order);
            }
        }
    }

    fn insert_snapshot_order(&mut self, key: LevelKey, order: &BookOrder) {
        let Some(order_id) = &order.order_id else {
            return;
        };
        let aggressed_size = self
            .real_order_aggressed_sizes
            .get(order_id)
            .copied()
            .unwrap_or(0.0);
        let remaining_size = (order.quantity - aggressed_size).max(0.0);
        if remaining_size <= QTY_EPSILON {
            return;
        }
        self.real_queues
            .entry(key)
            .or_default()
            .push_back(order_id.clone());
        self.real_order_locations.insert(order_id.clone(), key);
        self.real_orders.insert(
            order_id.clone(),
            RealOrderState {
                key,
                remaining_size,
                aggressed_size,
                queue_sequence: order.queue_sequence,
            },
        );
    }

    fn apply_real_order_update(&mut self, update: &OrderBookUpdate) {
        let order_id = update.order_id.clone();
        if let (Some(previous_side), Some(previous_price)) =
            (update.previous_order_side, update.previous_order_price)
        {
            self.remove_real_order_from_key(
                &order_id,
                LevelKey::new(previous_side, previous_price),
            );
        }

        let key = LevelKey::new(update.book_update.side, update.book_update.price);
        let aggressed_size = self
            .real_order_aggressed_sizes
            .get(&order_id)
            .copied()
            .or_else(|| {
                self.real_orders
                    .get(&order_id)
                    .map(|order| order.aggressed_size)
            })
            .unwrap_or(0.0);
        let remaining_size = (update.order_qty_after - aggressed_size).max(0.0);
        if remaining_size <= QTY_EPSILON {
            self.remove_real_order(&order_id, key);
            return;
        }

        self.simulated_only_real_orders.remove(&order_id);
        if let Some(current_key) = self.real_order_locations.get(&order_id).copied() {
            let loses_priority = update.queue_sequence.is_some_and(|next| {
                self.real_orders
                    .get(&order_id)
                    .and_then(|o| o.queue_sequence)
                    .is_some_and(|previous| previous != next)
            });
            if current_key != key || loses_priority {
                self.remove_real_order_from_key(&order_id, current_key);
            }
        }
        self.insert_real_order_id_if_missing(key, order_id.clone());
        self.real_order_locations.insert(order_id, key);
        let order_id = update.order_id.clone();
        self.real_orders.insert(
            order_id,
            RealOrderState {
                key,
                remaining_size,
                aggressed_size,
                queue_sequence: update.queue_sequence,
            },
        );
    }

    fn apply_trade_order_source_update(&mut self, update: &OrderBookUpdate) {
        let key = LevelKey::new(update.book_update.side, update.book_update.price);
        let order_id = update.order_id.clone();
        let sim_order_is_removed = self
            .real_orders
            .get(&order_id)
            .map(|order| order.remaining_size <= QTY_EPSILON)
            .unwrap_or(true);
        if sim_order_is_removed {
            self.remove_real_order(&order_id, key);
        } else if update.order_qty_after <= QTY_EPSILON {
            self.simulated_only_real_orders.insert(order_id);
        } else {
            self.simulated_only_real_orders.remove(&order_id);
        }
    }

    fn remove_real_order(&mut self, order_id: &OrderId, fallback_key: LevelKey) {
        let key = self
            .real_order_locations
            .remove(order_id)
            .unwrap_or(fallback_key);
        self.remove_real_order_from_key(order_id, key);
    }

    fn remove_real_order_from_key(&mut self, order_id: &OrderId, key: LevelKey) {
        let Some(previous_ahead_order_id) = self.remove_from_queue(order_id, key) else {
            return;
        };
        self.real_order_locations.remove(order_id);
        self.real_orders.remove(order_id);
        self.simulated_only_real_orders.remove(order_id);
        self.reanchor_simulated_orders(order_id, key, previous_ahead_order_id);
    }

    fn remove_from_queue(&mut self, order_id: &OrderId, key: LevelKey) -> Option<Option<OrderId>> {
        let queue = self.real_queues.get_mut(&key)?;
        let index = queue.iter().position(|queued_id| queued_id == order_id)?;
        let previous_ahead_order_id = (index > 0).then(|| queue[index - 1].clone());
        queue.remove(index);
        if queue.is_empty() {
            self.real_queues.remove(&key);
        }
        Some(previous_ahead_order_id)
    }

    fn reanchor_simulated_orders(
        &mut self,
        removed_order_id: &OrderId,
        key: LevelKey,
        previous_ahead_order_id: Option<OrderId>,
    ) {
        for order in self.live_orders.values_mut() {
            if LevelKey::new(order.side, order.price) == key
                && order.attached_behind_order_id.as_ref() == Some(removed_order_id)
            {
                order.attached_behind_order_id = previous_ahead_order_id.clone();
            }
        }
    }

    fn refresh_front_attachments(&mut self) {
        let attachments = self
            .live_orders
            .iter()
            .map(|(local_order_id, order)| {
                let key = LevelKey::new(order.side, order.price);
                let attachment = self
                    .real_queues
                    .get(&key)
                    .and_then(|queue| queue.back().cloned());
                (local_order_id.clone(), attachment)
            })
            .collect::<Vec<_>>();
        for (local_order_id, attachment) in attachments {
            if let Some(order) = self.live_orders.get_mut(&local_order_id) {
                order.attached_behind_order_id = attachment;
            }
        }
    }

    fn insert_real_order_id_if_missing(&mut self, key: LevelKey, order_id: OrderId) {
        let queue = self.real_queues.entry(key).or_default();
        if !queue.iter().any(|queued_id| queued_id == &order_id) {
            queue.push_back(order_id);
        }
    }

    /// A trade priced through orders of ours fills them best price first, up
    /// to the trade's quantity: the taker would have met our better price
    /// before the one it printed at, but only for the size it traded. Returns
    /// what is left of the trade for orders of ours at the price it printed
    /// at, so one print cannot fill more of ours than it traded.
    fn fill_trade_through_orders(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        trade_price: f64,
        trade_quantity: f64,
    ) -> f64 {
        let mut remaining = trade_quantity;
        for (key, local_order_id) in self.orders_traded_through(resting_side, trade_price) {
            if remaining <= QTY_EPSILON {
                break;
            }
            remaining -= self.fill_simulated_order(
                timestamp,
                &local_order_id,
                key.price(),
                remaining,
                FillLiquidity::Passive,
            );
        }
        remaining
    }

    /// Our orders on `resting_side` that a trade at `trade_price` printed
    /// through, best price first and in sequence order within a price.
    fn orders_traded_through(
        &self,
        resting_side: Side,
        trade_price: f64,
    ) -> Vec<(LevelKey, InternalOrderId)> {
        self.orders_best_first(resting_side, |order| {
            trade_price_crosses_order(order.side, trade_price, order.queue_price)
        })
    }

    // Compare orders submitted across clock refreshes at one common time, by
    // their own rate. Orders at one rate tie, whenever they were submitted: the
    // rounding drops what projecting the price adds, far below an APY bucket.
    fn order_priority_price(&self, order: &SimulatedOrder) -> f64 {
        match (self.queue_model, order.pendle_rate) {
            (QueueModel::PendleLob(_), Some(rate)) => {
                let common = self.pendle_lob.pricing_timestamp(order.side, rate.clock);
                (self.pendle_price_at(order, common) * 1e10).round() / 1e10
            }
            _ => order.price,
        }
    }

    /// Whether an order that crosses the book rests until a taker fills it.
    /// A Pendle limit order is only a signed offer: posting it takes nothing,
    /// and just an IOC, which stands for a call to the router, does.
    fn crossing_orders_rest(&self) -> bool {
        matches!(self.queue_model, QueueModel::PendleLob(_))
    }

    /// A Pendle order rests at an implied rate, which only a price strictly
    /// between 0 and 1 has.
    fn price_can_rest(&self, price: f64) -> bool {
        !matches!(self.queue_model, QueueModel::PendleLob(_)) || (price > 0.0 && price < 1.0)
    }

    /// A resting order keeps its implied rate, so its price moves with time.
    fn pendle_price_at(&self, order: &SimulatedOrder, timestamp: Timestamp) -> f64 {
        match (self.queue_model, order.pendle_rate) {
            (QueueModel::PendleLob(model), Some(rate)) => {
                model.implied_price_at(rate.price, rate.clock, timestamp)
            }
            _ => order.price,
        }
    }

    /// The price at which a print of block time `timestamp` fills our order.
    ///
    /// Time only improves the price of a `PT` ask or a `YT` bid. A block older
    /// than the image we priced the order on, or an image whose clock we do not
    /// know, can still project it a little past the submitted price.
    fn pendle_fill_price_at(&self, order: &SimulatedOrder, timestamp: Timestamp) -> f64 {
        let price = self.pendle_price_at(order, timestamp);
        match (self.queue_model, order.side) {
            (QueueModel::PendleLob(model), side) if !model.buys_pt(side) => match side {
                Side::Buy => price.min(order.price),
                Side::Sell => price.max(order.price),
            },
            _ => price,
        }
    }

    /// Our orders on `side` that `include` picks, best price first and in
    /// sequence order within a price.
    fn orders_best_first(
        &self,
        side: Side,
        include: impl Fn(&SimulatedOrder) -> bool,
    ) -> Vec<(LevelKey, InternalOrderId)> {
        let mut orders = self
            .live_orders
            .iter()
            .filter(|(_, order)| order.side == side && include(order))
            .map(|(local_order_id, order)| {
                (
                    LevelKey::new(order.side, order.queue_price),
                    self.order_priority_price(order),
                    order.sequence,
                    local_order_id.clone(),
                )
            })
            .collect::<Vec<_>>();
        // Keys ascend with price on both sides: bids go in reverse, best first.
        // Break same-bucket APY ties by exact order price before sequence.
        orders.sort_by(|left, right| match side {
            Side::Buy => right
                .0
                .cmp(&left.0)
                .then_with(|| right.1.total_cmp(&left.1))
                .then(left.2.cmp(&right.2)),
            Side::Sell => left
                .0
                .cmp(&right.0)
                .then_with(|| left.1.total_cmp(&right.1))
                .then(left.2.cmp(&right.2)),
        });
        orders
            .into_iter()
            .map(|(key, _, _, local_order_id)| (key, local_order_id))
            .collect()
    }

    fn fill_front_orders(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
    ) {
        if quantity <= QTY_EPSILON {
            return;
        }
        let mut remaining_trade_size = quantity;
        let mut candidates = self
            .live_orders
            .iter()
            .filter_map(|(local_order_id, order)| {
                (order.side == resting_side
                    && order.price.to_bits() == price.to_bits()
                    && order.attached_behind_order_id.is_none())
                .then_some((order.sequence, local_order_id.clone()))
            })
            .collect::<Vec<_>>();
        candidates.sort_by_key(|(sequence, _)| *sequence);

        for (_, local_order_id) in candidates {
            if remaining_trade_size <= QTY_EPSILON {
                break;
            }
            let fill_quantity = self.fill_simulated_order(
                timestamp,
                &local_order_id,
                price,
                remaining_trade_size,
                FillLiquidity::Passive,
            );
            remaining_trade_size -= fill_quantity;
        }
    }

    /// Walks the level's queue for a trade of `quantity`. Fills of ours are
    /// capped at `simulated_quantity`, what the trade did not spend through a
    /// better price of ours, so one print cannot fill more of ours than it
    /// traded. The walk itself still starts from the whole `quantity`, so
    /// what the trade spent through a better price takes nothing from the
    /// real orders here; a simulated order ahead of one still eats the trade
    /// before it, as it always has.
    fn fill_queue_at_trade_price(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
        simulated_quantity: f64,
        target_order_id: Option<&OrderId>,
    ) {
        if quantity <= QTY_EPSILON {
            return;
        }
        let key = LevelKey::new(resting_side, price);
        let entries = self.level_queue_entries(key);
        let mut remaining_trade_size = quantity;
        let mut remaining_simulated_size = simulated_quantity;
        for entry in entries {
            if remaining_trade_size <= QTY_EPSILON {
                break;
            }
            match entry {
                QueueEntry::Simulated(local_order_id) => {
                    let fill_quantity = self.fill_simulated_order(
                        timestamp,
                        &local_order_id,
                        price,
                        remaining_trade_size.min(remaining_simulated_size),
                        FillLiquidity::Passive,
                    );
                    remaining_trade_size -= fill_quantity;
                    remaining_simulated_size -= fill_quantity;
                }
                QueueEntry::Real(order_id) => {
                    if target_order_id.is_none()
                        || target_order_id.is_some_and(|target| target == &order_id)
                    {
                        self.reduce_real_order(&order_id, remaining_trade_size);
                        break;
                    }
                    let consumed = self.reduce_real_order(&order_id, remaining_trade_size);
                    remaining_trade_size -= consumed;
                }
            }
        }
    }

    fn fill_simulated_order(
        &mut self,
        timestamp: Timestamp,
        local_order_id: &InternalOrderId,
        price: f64,
        quantity: f64,
        liquidity: FillLiquidity,
    ) -> f64 {
        self.fill_order(timestamp, local_order_id, price, quantity, liquidity, false)
    }

    /// `book_cross` marks a fill from a book message rather than a trade, to
    /// count it apart.
    fn fill_order(
        &mut self,
        timestamp: Timestamp,
        local_order_id: &InternalOrderId,
        price: f64,
        quantity: f64,
        liquidity: FillLiquidity,
        book_cross: bool,
    ) -> f64 {
        if quantity <= QTY_EPSILON {
            return 0.0;
        }
        let Some((fill_quantity, side, remaining_size, fully_filled, visible_timestamp)) = ({
            let Some(order) = self.live_orders.get_mut(local_order_id) else {
                return 0.0;
            };
            let mut fill_quantity = order.remaining_size.min(quantity);
            if fill_quantity <= QTY_EPSILON {
                return 0.0;
            }
            // A fill that leaves only float noise takes the whole order, and
            // says so: the order manager must see the same full fill we do,
            // as a venue reports one (Crystal's `remaining == 0`). A trade
            // size converted from quote, such as 6.324 / 0.02108 for 300,
            // otherwise leaves the order open there with nothing to close it.
            let fully_filled = order.remaining_size - fill_quantity <= QTY_EPSILON;
            if fully_filled {
                fill_quantity = order.remaining_size;
            }
            order.remaining_size = if fully_filled {
                0.0
            } else {
                order.remaining_size - fill_quantity
            };
            let visible_timestamp = self
                .config
                .fill_visible_timestamp(timestamp)
                .max(order.accepted_timestamp);
            if !fully_filled && self.modify_total_rule.is_some() {
                for pending in &mut self.pending_replaces {
                    if &pending.replace.parent.local_order_id == local_order_id
                        && let Some(remaining) = &mut pending.remaining_of_total
                    {
                        *remaining -= fill_quantity;
                    }
                }
                let received = arrival(
                    self.latency_trace.as_deref(),
                    LatencyLeg::Response,
                    visible_timestamp,
                    self.config.response_latency_ns(),
                );
                if received > timestamp {
                    order.unreported_fills.retain(|(at, _)| *at > timestamp);
                    order.unreported_fills.push((received, fill_quantity));
                }
            }
            Some((
                fill_quantity,
                order.side,
                order.remaining_size,
                fully_filled,
                visible_timestamp,
            ))
        }) else {
            return 0.0;
        };
        let fill_id = self.next_fill_id();
        let price = self.settled_price(liquidity, side, price, fill_quantity);
        let fee_quote = self.fill_fee_quote(liquidity, side, price, fill_quantity, timestamp);
        self.fill_count += 1;
        if book_cross {
            self.book_cross_fills.count += 1;
            self.book_cross_fills.quantity += fill_quantity;
        }
        if self.retain_logs {
            self.order_log.push(SimulatedOrderLogRecord::filled(
                timestamp,
                local_order_id.clone(),
                side,
                price,
                fill_quantity,
                remaining_size,
            ));
            self.fill_log.push(SimulatedFillLogRecord {
                timestamp,
                fill_id: fill_id.clone(),
                local_order_id: local_order_id.clone(),
                side,
                price,
                quantity: fill_quantity,
                fee_quote,
                remaining_size,
                fully_filled,
            });
        }
        let fill_event = OrderEvent::Filled {
            timestamp: visible_timestamp,
            internal_order_id: local_order_id.clone(),
            fill_id,
            liquidity,
            side,
            price,
            quantity: fill_quantity,
            fee_quote,
            transaction_hash: None,
            left_book: false,
        };
        let terminal_post_only = if fully_filled {
            let order = self.live_orders.remove(local_order_id).unwrap();
            self.filled_orders.insert(local_order_id);
            self.remove_pending_cancels_for(local_order_id);
            Some(order.post_only)
        } else {
            None
        };
        self.emit_fill_or_expiry(timestamp, fill_event, terminal_post_only, book_cross);
        fill_quantity
    }

    fn reduce_real_order(&mut self, order_id: &OrderId, quantity: f64) -> f64 {
        if quantity <= QTY_EPSILON {
            return 0.0;
        }
        let Some((key, consumed, remove)) = ({
            let Some(order) = self.real_orders.get_mut(order_id) else {
                return 0.0;
            };
            let consumed = order.remaining_size.min(quantity);
            order.remaining_size = (order.remaining_size - consumed).max(0.0);
            let remove = order.remaining_size <= QTY_EPSILON;
            if remove {
                order.remaining_size = 0.0;
            }
            Some((order.key, consumed, remove))
        }) else {
            return 0.0;
        };
        if remove {
            self.remove_real_order(order_id, key);
        }
        consumed
    }

    fn aggress_real_order(&mut self, order_id: &OrderId, quantity: f64) -> f64 {
        if quantity <= QTY_EPSILON {
            return 0.0;
        }
        let Some((key, consumed, total_aggressed_size, remove)) = ({
            let Some(order) = self.real_orders.get_mut(order_id) else {
                return 0.0;
            };
            let consumed = order.remaining_size.min(quantity);
            order.remaining_size = (order.remaining_size - consumed).max(0.0);
            order.aggressed_size += consumed;
            let total_aggressed_size = order.aggressed_size;
            let remove = order.remaining_size <= QTY_EPSILON;
            if remove {
                order.remaining_size = 0.0;
            }
            Some((order.key, consumed, total_aggressed_size, remove))
        }) else {
            return 0.0;
        };
        self.real_order_aggressed_sizes
            .insert(order_id.clone(), total_aggressed_size);
        if remove {
            self.remove_real_order(order_id, key);
        }
        consumed
    }

    fn level_queue_entries(&self, key: LevelKey) -> Vec<QueueEntry> {
        let mut entries = Vec::new();
        entries.extend(
            self.simulated_orders_after(key, None)
                .into_iter()
                .map(QueueEntry::Simulated),
        );
        if let Some(queue) = self.real_queues.get(&key) {
            for order_id in queue {
                entries.push(QueueEntry::Real(order_id.clone()));
                entries.extend(
                    self.simulated_orders_after(key, Some(order_id))
                        .into_iter()
                        .map(QueueEntry::Simulated),
                );
            }
        }
        entries
    }

    fn simulated_orders_after(
        &self,
        key: LevelKey,
        attached_behind_order_id: Option<&OrderId>,
    ) -> Vec<InternalOrderId> {
        let mut orders = self
            .live_orders
            .iter()
            .filter_map(|(local_order_id, order)| {
                let order_key = LevelKey::new(order.side, order.price);
                (order_key == key
                    && order.attached_behind_order_id.as_ref() == attached_behind_order_id)
                    .then_some((order.sequence, local_order_id.clone()))
            })
            .collect::<Vec<_>>();
        orders.sort_by_key(|(sequence, _)| *sequence);
        orders
            .into_iter()
            .map(|(_, local_order_id)| local_order_id)
            .collect()
    }

    fn activate_submission(&mut self, mut pending: PendingSubmission) {
        self.invalidate_if_pendle_expired(pending.visible_timestamp);
        let order = &mut pending.order;
        let mut rejection = self
            .live_orders
            .contains_key(&order.local_order_id)
            .then_some(RejectReason::DuplicateSimulatedOrder);
        if let Some(rules) = self.config.kraken_futures {
            let ticks = order.price / rules.tick_size;
            if ticks.round() < 1. || (ticks - ticks.round()).abs() > ticks * 1e-9 {
                rejection = Some(RejectReason::InvalidTick);
            } else {
                // Match the decimal price sent on the wire, including when the
                // Actor uses a coarser tick than the exchange.
                let scale = 10_f64.powi(rules.price_precision as i32);
                order.price = (ticks.round() * rules.tick_size * scale).round() / scale;
            }
        }
        if self.level_book.feed().is_kraken_futures && order.price * order.size > 20_000_000.0 {
            rejection = Some(RejectReason::MaximumOrderNotional);
        }
        if rejection.is_none()
            && matches!(self.queue_model, QueueModel::PendleAmm(_))
            && (!pending.immediate_or_cancel || pending.post_only)
        {
            rejection = Some(RejectReason::PassiveOrderUnsupported);
        }
        // An IOC only limits what it takes, and any limit does that.
        if rejection.is_none() && !pending.immediate_or_cancel && !self.price_can_rest(order.price)
        {
            rejection = Some(RejectReason::PriceOutOfRange);
        }
        if rejection.is_none() && pending.post_only {
            rejection = self
                .crossed_liquidity(order.side, order.price)
                .map(post_only_reject_reason);
        }
        if let Some(reject_reason) = rejection {
            if self.retain_logs {
                self.order_log.push(SimulatedOrderLogRecord::rejected(
                    pending.visible_timestamp,
                    order,
                    reject_reason,
                ));
            }
            self.emit(
                OrderEvent::Rejected {
                    timestamp: pending.visible_timestamp,
                    internal_order_id: order.local_order_id.clone(),
                    reason: reject_reason.execution_reason(),
                    transaction_hash: None,
                },
                (reject_reason != RejectReason::DuplicateSimulatedOrder)
                    .then_some(pending.post_only),
            );
            if reject_reason != RejectReason::DuplicateSimulatedOrder {
                self.remove_pending_cancels_for(&order.local_order_id);
            }
            return;
        }
        // Maker Protection looks at the arrival book exactly once. Only
        // eligible aggression waits. Actual fills use the release-time book.
        if !pending.post_only
            && !pending.held
            && let Some(rules) = self.config.kraken_futures
            && rules.maker_protection_millis > 0
            && self
                .level_book
                .next_crossed_level(order.side, order.price)
                .is_some()
        {
            pending.held = true;
            pending.visible_timestamp = pending
                .visible_timestamp
                .saturating_add(rules.maker_protection_millis.saturating_mul(1_000_000));
            self.pending_submissions.push(pending);
            return;
        }
        let exchange_order_id = self.next_exchange_order_id();
        let (pendle_rest, pendle_rate, queue_price) = self.queue_price_for(
            pending.order.side,
            pending.order.price,
            pending.visible_timestamp,
        );
        let (attached_behind_order_id, level_queue) =
            self.queue_back(LevelKey::new(pending.order.side, queue_price), pendle_rest);
        let order = SimulatedOrder {
            post_only: pending.post_only,
            local_order_id: pending.order.local_order_id.clone(),
            exchange_order_id: exchange_order_id.clone(),
            side: pending.order.side,
            price: pending.order.price,
            queue_price,
            pendle_rest,
            pendle_rate,
            size: pending.order.size,
            remaining_size: pending.order.size,
            unreported_fills: Vec::new(),
            attached_behind_order_id,
            level_queue,
            accepted_timestamp: pending.visible_timestamp,
            sequence: self.next_order_sequence(),
        };
        if self.retain_logs {
            self.order_log.push(SimulatedOrderLogRecord::accepted(
                pending.visible_timestamp,
                &order,
            ));
        }
        let local_order_id = pending.order.local_order_id.clone();
        self.live_orders
            .insert(pending.order.local_order_id.clone(), order);
        self.emit(
            OrderEvent::Accepted {
                timestamp: pending.visible_timestamp,
                internal_order_id: pending.order.local_order_id.clone(),
                venue_order_id: exchange_order_id,
                transaction_hash: None,
            },
            None,
        );
        let crossing_rests = !pending.immediate_or_cancel && self.crossing_orders_rest();
        if !crossing_rests && (!pending.post_only || !matches!(self.queue_model, QueueModel::Clmm))
        {
            self.match_crossing_order(pending.visible_timestamp, &local_order_id, pending.held);
        }
        if pending.immediate_or_cancel {
            self.expire_ioc_remainder(pending.visible_timestamp, &local_order_id);
        }
    }

    fn match_crossing_order(
        &mut self,
        timestamp: Timestamp,
        local_order_id: &InternalOrderId,
        held: bool,
    ) {
        let mut amm_swap = pendle_amm::SwapProgress::default();
        while let Some((side, limit_price, remaining_size)) = self
            .live_orders
            .get(local_order_id)
            .map(|order| (order.side, order.price, order.remaining_size))
        {
            if remaining_size <= QTY_EPSILON {
                break;
            }
            // A held taker cancels its own makers only as it reaches
            // their price. Better external liquidity may exhaust it first.
            if held {
                let next = self
                    .level_book
                    .next_crossed_level(side, limit_price)
                    .map_or(limit_price, |(key, _)| key.price());
                let makers: Vec<_> = self
                    .live_orders
                    .values()
                    .filter(|o| o.side != side && limit_price_crosses_resting(side, next, o.price))
                    .map(|o| o.local_order_id.clone())
                    .collect();
                for id in makers {
                    let maker = self.live_orders.remove(&id).unwrap();
                    if self.retain_logs {
                        self.order_log
                            .push(SimulatedOrderLogRecord::cancel_accepted(
                                timestamp,
                                id.clone(),
                                Some(&maker),
                            ));
                    }
                    self.emit_cancel_accepted(timestamp, id, maker.post_only);
                }
            }
            let fill = match self.queue_model {
                QueueModel::OrderByOrder => self.next_crossed_real_order(side, limit_price).map(
                    |(real_order_id, resting_price)| {
                        (
                            self.aggress_real_order(&real_order_id, remaining_size),
                            resting_price,
                        )
                    },
                ),
                QueueModel::PendleAmm(_) => amm_swap
                    .next_level(&self.level_book, side, limit_price, remaining_size)
                    .map(|(key, quantity, price)| {
                        self.level_book.aggress(key, quantity);
                        self.pendle_amm.record_fill(key.side(), quantity);
                        (quantity, price)
                    }),
                QueueModel::Levels(_) => {
                    self.level_book
                        .next_crossed_level(side, limit_price)
                        .map(|(key, available)| {
                            let quantity = available.min(remaining_size);
                            self.level_book.aggress(key, quantity);
                            (quantity, key.price())
                        })
                }
                QueueModel::Clmm => self.aggress_clmm_level(side, limit_price, remaining_size),
                QueueModel::PendleLob(_) => {
                    self.aggress_pendle_lob_level(side, limit_price, remaining_size)
                }
            };
            let Some((fill_quantity, resting_price)) = fill else {
                break;
            };
            if fill_quantity <= QTY_EPSILON {
                break;
            }
            self.fill_simulated_order(
                timestamp,
                local_order_id,
                resting_price,
                fill_quantity,
                FillLiquidity::Aggressive,
            );
        }
    }

    fn expire_ioc_remainder(&mut self, timestamp: Timestamp, local_order_id: &InternalOrderId) {
        let Some(order) = self.live_orders.remove(local_order_id) else {
            return;
        };
        self.remove_pending_cancels_for(local_order_id);
        if order.remaining_size <= QTY_EPSILON {
            return;
        }

        if self.retain_logs {
            self.order_log.push(SimulatedOrderLogRecord::expired(
                timestamp,
                &order,
                "ioc_unfilled",
            ));
        }
        let has_fill = order.remaining_size < order.size - QTY_EPSILON;
        let visible_timestamp = if has_fill {
            self.config.fill_visible_timestamp(timestamp).max(timestamp)
        } else {
            timestamp
        };
        let event = OrderEvent::Expired {
            timestamp: visible_timestamp,
            internal_order_id: local_order_id.clone(),
            transaction_hash: None,
        };
        self.emit_fill_or_expiry(timestamp, event, Some(order.post_only), false);
    }

    fn next_crossed_real_order(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<(OrderId, f64)> {
        let resting_side = opposite_side(taker_side);
        let mut levels = self
            .real_queues
            .keys()
            .copied()
            .filter(|key| {
                key.side() == resting_side
                    && limit_price_crosses_resting(taker_side, limit_price, key.price())
            })
            .collect::<Vec<_>>();
        levels.sort_by(|left, right| match taker_side {
            Side::Buy => left
                .price()
                .partial_cmp(&right.price())
                .unwrap_or(std::cmp::Ordering::Equal),
            Side::Sell => right
                .price()
                .partial_cmp(&left.price())
                .unwrap_or(std::cmp::Ordering::Equal),
        });
        for key in levels {
            let Some(queue) = self.real_queues.get(&key) else {
                continue;
            };
            for order_id in queue {
                if self
                    .real_orders
                    .get(order_id)
                    .map(|order| order.remaining_size > QTY_EPSILON)
                    .unwrap_or(false)
                {
                    return Some((order_id.clone(), key.price()));
                }
            }
        }
        None
    }

    /// The queue price of an order at `price`, and on Pendle the level it
    /// follows and its own rate.
    fn queue_price_for(
        &self,
        side: Side,
        price: f64,
        timestamp: Timestamp,
    ) -> (
        Option<pendle_lob::PendleRest>,
        Option<pendle_lob::PendleRest>,
        f64,
    ) {
        if matches!(self.queue_model, QueueModel::Clmm) {
            let edge = self
                .clmm_maker_edge(side, price)
                .map_or(price, |(edge, _)| edge);
            return (None, None, edge);
        }
        match self.queue_model {
            QueueModel::PendleLob(model) => {
                let rate = self.pendle_lob.join(model, side, price, timestamp);
                let rest = self.pendle_lob.level_of(model, side, rate);
                (Some(rest), Some(rate), rest.key)
            }
            QueueModel::OrderByOrder
            | QueueModel::Levels(_)
            | QueueModel::Clmm
            | QueueModel::PendleAmm(_) => (None, None, price),
        }
    }

    /// Match an on-chain print to the resting order it filled: a public level,
    /// or our own order when no public level is as close.
    fn match_pendle_print(
        &self,
        model: pendle_lob::PendleLobModel,
        side: Side,
        (price, size): (f64, f64),
        timestamp: Timestamp,
        error: f64,
    ) -> Option<pendle_lob::PendlePrint> {
        let unmatched = pendle_lob::PendlePrint {
            key: model.apy_key(side, price, timestamp, error)?,
            price,
            timestamp,
            slice: None,
            error,
        };
        let public = self.pendle_lob.match_print(model, side, unmatched, size);
        let own = self
            .live_orders
            .values()
            .filter(|order| order.side == side)
            .map(|order| {
                let resting = self.pendle_price_at(order, timestamp);
                let print = pendle_lob::PendlePrint {
                    key: order.queue_price,
                    price: resting,
                    ..unmatched
                };
                ((resting - price).abs(), print)
            })
            .filter(|(distance, _)| *distance <= error)
            .min_by(|a, b| a.0.total_cmp(&b.0));
        Some(match (public, own) {
            (Some(public), Some(own)) if own.0 + f64::EPSILON < public.0 => own.1,
            (Some((_, print)), _) | (None, Some((_, print))) => print,
            (None, None) => unmatched,
        })
    }

    fn crossed_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        match self.queue_model {
            QueueModel::OrderByOrder => self.crossed_real_liquidity(taker_side, limit_price),
            QueueModel::Clmm => {
                if let Some((_, crosses)) = self.clmm_maker_edge(taker_side, limit_price) {
                    return crosses.then_some(CrossedRealLiquidity::MarketData);
                }
                // Legacy or synthetic snapshots without a tick grid.
                self.clmm_quote(taker_side, limit_price, f64::MAX)
                    .map(|_| CrossedRealLiquidity::MarketData)
                    .or_else(|| self.level_book.crossed_liquidity(taker_side, limit_price))
            }
            QueueModel::Levels(_) | QueueModel::PendleAmm(_) => {
                self.level_book.crossed_liquidity(taker_side, limit_price)
            }
            // Posting takes nothing there, whatever the price.
            QueueModel::PendleLob(_) => None,
        }
    }

    /// Where a new order at `key` joins: behind the last real order there on
    /// an order-by-order venue, behind the level's quantity on a level venue
    /// (or ahead of it under `LevelQueueModel::PendleFront`),
    /// or with no FIFO queue ahead on a CLMM (liquidity fills pro-rata / on
    /// crossing rather than waiting behind earlier orders).
    fn queue_back(
        &self,
        key: LevelKey,
        pendle_rest: Option<pendle_lob::PendleRest>,
    ) -> (Option<OrderId>, Option<LevelQueuePosition>) {
        match self.queue_model {
            QueueModel::OrderByOrder => (
                self.real_queues
                    .get(&key)
                    .and_then(|queue| queue.back().cloned()),
                None,
            ),
            QueueModel::PendleLob(model) => (
                None,
                Some(LevelQueuePosition::joining_pendle(
                    pendle_rest.and_then(|rest| {
                        self.pendle_lob
                            .queue_depth(&self.level_book, model, key.side(), rest)
                    }),
                    self.config.level_queue_model,
                )),
            ),
            QueueModel::Levels(_) => (
                None,
                Some(LevelQueuePosition::joining(
                    self.level_book.visible_quantity(key),
                )),
            ),
            QueueModel::Clmm | QueueModel::PendleAmm(_) => {
                (None, Some(LevelQueuePosition::cleared()))
            }
        }
    }

    fn crossed_real_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        let resting_side = opposite_side(taker_side);
        let mut has_simulated_only_liquidity = false;
        let mut levels = self
            .real_queues
            .keys()
            .copied()
            .filter(|key| {
                key.side() == resting_side
                    && limit_price_crosses_resting(taker_side, limit_price, key.price())
            })
            .collect::<Vec<_>>();
        levels.sort_by(|left, right| match taker_side {
            Side::Buy => left
                .price()
                .partial_cmp(&right.price())
                .unwrap_or(std::cmp::Ordering::Equal),
            Side::Sell => right
                .price()
                .partial_cmp(&left.price())
                .unwrap_or(std::cmp::Ordering::Equal),
        });
        for key in levels {
            let Some(queue) = self.real_queues.get(&key) else {
                continue;
            };
            for order_id in queue {
                if !self
                    .real_orders
                    .get(order_id)
                    .map(|order| order.remaining_size > QTY_EPSILON)
                    .unwrap_or(false)
                {
                    continue;
                }
                if self.simulated_only_real_orders.contains(order_id) {
                    has_simulated_only_liquidity = true;
                } else {
                    return Some(CrossedRealLiquidity::MarketData);
                }
            }
        }
        has_simulated_only_liquidity.then_some(CrossedRealLiquidity::SimulatedOnly)
    }

    fn activate_cancel(&mut self, mut pending: PendingCancel) {
        if let Some(held) = self.pending_submissions.iter().find(|submission| {
            submission.held && submission.order.local_order_id == pending.cancel.local_order_id
        }) {
            // A cancel during a hold removes only the remainder after matching.
            pending.visible_timestamp = held.visible_timestamp;
            pending.sequence = self.next_sequence();
            self.pending_cancels.push(pending);
            return;
        }
        if let Some(pending_replace) =
            self.remove_pending_replace_for(&pending.cancel.local_order_id)
        {
            self.cancel_pending_replace(pending.visible_timestamp, pending_replace);
            return;
        }
        if let Some(pending_submission) =
            self.remove_pending_submission(&pending.cancel.local_order_id)
        {
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::pending_cancel_accepted(
                        pending.visible_timestamp,
                        &pending_submission.order,
                    ));
            }
            self.emit_cancel_accepted(
                pending.visible_timestamp,
                pending.cancel.local_order_id,
                pending_submission.post_only,
            );
            return;
        }

        if pending.child_refused {
            // The refused modify put the old order back to resting, and only
            // an order being canceled can take a `CancelAccepted`.
            if let Some(order) = self.live_orders.remove(&pending.cancel.local_order_id) {
                if self.retain_logs {
                    self.order_log.push(SimulatedOrderLogRecord::expired(
                        pending.visible_timestamp,
                        &order,
                        "canceled_with_refused_child",
                    ));
                }
                self.emit(
                    OrderEvent::Expired {
                        timestamp: pending.visible_timestamp,
                        internal_order_id: pending.cancel.local_order_id,
                        transaction_hash: None,
                    },
                    Some(order.post_only),
                );
            }
            return;
        }

        if let Some(order) = self.live_orders.remove(&pending.cancel.local_order_id) {
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_accepted(
                        pending.visible_timestamp,
                        pending.cancel.local_order_id.clone(),
                        Some(&order),
                    ));
            }
            self.emit_cancel_accepted(
                pending.visible_timestamp,
                pending.cancel.local_order_id,
                order.post_only,
            );
        } else {
            let reject_reason =
                self.gone_order_cancel_reject_reason(&pending.cancel.local_order_id);
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_rejected(
                        pending.visible_timestamp,
                        pending.cancel.local_order_id.clone(),
                        pending.cancel.exchange_order_id.clone(),
                        reject_reason,
                    ));
            }
            self.emit(
                OrderEvent::CancelRejected {
                    timestamp: pending.visible_timestamp,
                    internal_order_id: pending.cancel.local_order_id,
                    reason: reject_reason.execution_reason(),
                    transaction_hash: None,
                },
                None,
            );
        }
    }

    fn activate_replace(&mut self, pending: PendingReplace) {
        let timestamp = pending.visible_timestamp;
        self.invalidate_if_pendle_expired(timestamp);
        let replace = pending.replace;
        let replacement = replace.replacement();
        let Some(parent) = self.live_orders.get(&replace.parent.local_order_id) else {
            self.reject_replace_with_gone_parent(timestamp, &replace, Some(pending.post_only));
            return;
        };
        let remaining_size = pending.remaining_of_total.unwrap_or(replace.order.size);
        let exchange_order_id = parent.exchange_order_id.clone();
        let partial_fill_refused = self.capabilities.modify == ModifySupport::UnfilledOnly
            && parent.remaining_size < parent.size;
        // Repeated fractional fills can leave either sign of rounding error.
        // Scale by the requested size, even when the parent is much larger.
        let slack = QTY_EPSILON.max(monte_execution::fill_slack(replace.order.size));
        let exhausted = pending.remaining_of_total.is_some() && remaining_size <= slack;
        let total_cancels = exhausted && self.modify_total_rule == Some(FilledTotal::Cancels);
        let total_refused = remaining_size < -slack
            && self.modify_total_rule == Some(FilledTotal::CompletesIfExact);
        let rejection = if partial_fill_refused {
            Some(RejectReason::ModifyOfPartialFill)
        } else if total_cancels || total_refused {
            Some(RejectReason::InvalidAmendQuantity)
        } else if !exhausted && !self.price_can_rest(replace.order.price) {
            Some(RejectReason::PriceOutOfRange)
        } else if !exhausted
            && pending.post_only
            && let Some(crossed_liquidity) =
                self.crossed_liquidity(replace.order.side, replace.order.price)
        {
            Some(post_only_reject_reason(crossed_liquidity))
        } else {
            None
        };
        if let Some(reject_reason) = rejection {
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::replace_rejected(
                        timestamp,
                        &replace,
                        reject_reason,
                    ));
            }
            if self.capabilities.rejected_modify_keeps_parent && !total_cancels {
                if self.child_cancel_reaches_parent {
                    for pending in &mut self.pending_cancels {
                        if pending.cancel.local_order_id == replacement.child {
                            pending.cancel.local_order_id = replacement.parent.clone();
                            pending.child_refused = true;
                        }
                    }
                    let mut refusals = std::mem::take(&mut self.unreported_refusals);
                    refusals.retain(|(child, _)| self.unreported_order_event(child).is_some());
                    refusals.push((replacement.child.clone(), replacement.parent.clone()));
                    self.unreported_refusals = refusals;
                } else {
                    self.remove_pending_cancels_for(&replacement.child);
                }
                let [parent_event, child_event] =
                    replacement.rejected(timestamp, reject_reason.execution_reason(), None);
                self.emit(parent_event, None);
                self.emit(child_event, Some(pending.post_only));
            } else {
                let parent = self.live_orders.remove(&replace.parent.local_order_id);
                self.remove_pending_cancels_for(&replace.parent.local_order_id);
                self.remove_pending_cancels_for(&replacement.child);
                if self.retain_logs {
                    self.order_log
                        .push(SimulatedOrderLogRecord::cancel_accepted(
                            timestamp,
                            replacement.parent.clone(),
                            parent.as_ref(),
                        ));
                }
                let [parent_event, child_event] = replacement.canceled_without_child(
                    timestamp,
                    reject_reason.execution_reason(),
                    None,
                );
                self.emit(parent_event, parent.map(|order| order.post_only));
                self.emit(child_event, Some(pending.post_only));
            }
            return;
        }

        let parent = self
            .live_orders
            .remove(&replace.parent.local_order_id)
            .unwrap();
        self.remove_pending_cancels_for(&replace.parent.local_order_id);
        let (pendle_rest, pendle_rate, queue_price) =
            self.queue_price_for(replace.order.side, replace.order.price, timestamp);
        let (attached_behind_order_id, level_queue) =
            self.queue_back(LevelKey::new(replace.order.side, queue_price), pendle_rest);
        let order = SimulatedOrder {
            post_only: pending.post_only,
            local_order_id: replace.order.local_order_id.clone(),
            exchange_order_id: exchange_order_id.clone(),
            side: replace.order.side,
            price: replace.order.price,
            queue_price,
            pendle_rest,
            pendle_rate,
            size: replace.order.size,
            remaining_size: if exhausted { 0.0 } else { remaining_size },
            unreported_fills: parent.unreported_fills,
            attached_behind_order_id,
            level_queue,
            accepted_timestamp: timestamp,
            sequence: self.next_order_sequence(),
        };
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::replace_accepted(timestamp, &order));
        }
        let [canceled, accepted] = replacement.accepted(timestamp, exchange_order_id, None);
        self.emit(canceled, Some(parent.post_only));
        self.emit(accepted, None);
        if exhausted {
            self.remove_pending_cancels_for(&replacement.child);
            if self.retain_logs {
                self.order_log.push(SimulatedOrderLogRecord::expired(
                    timestamp,
                    &order,
                    "amend_count_reached",
                ));
            }
            self.emit(
                OrderEvent::Expired {
                    timestamp,
                    internal_order_id: replacement.child,
                    transaction_hash: None,
                },
                Some(pending.post_only),
            );
            return;
        }
        self.live_orders.insert(replacement.child.clone(), order);
        if !self.crossing_orders_rest()
            && (!pending.post_only || !matches!(self.queue_model, QueueModel::Clmm))
        {
            self.match_crossing_order(timestamp, &replacement.child, false);
        }
    }

    fn reject_replace_with_gone_parent(
        &mut self,
        timestamp: Timestamp,
        replace: &GenericReplace,
        terminal_post_only: Option<bool>,
    ) {
        self.remove_pending_cancels_for(&replace.order.local_order_id);
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::replace_rejected(
                    timestamp,
                    replace,
                    RejectReason::ReplacedOrderGone,
                ));
        }
        self.emit(
            replace.replacement().parent_gone(timestamp, None),
            terminal_post_only,
        );
    }

    /// A cancel of the new order that arrives before its replace: the replace
    /// never reaches the book, and the parent it would have canceled is
    /// canceled too, since the strategy already let it go.
    fn cancel_pending_replace(&mut self, timestamp: Timestamp, pending: PendingReplace) {
        let replacement = pending.replace.replacement();
        // A pipelined modify's parent can itself be a modify still on its way:
        // that one never reaches the book either.
        if !self.live_orders.contains_key(&replacement.parent)
            && let Some(parent_replace) = self.remove_pending_replace_for(&replacement.parent)
        {
            self.cancel_pending_replace(timestamp, parent_replace);
        } else if let Some(parent) = self.live_orders.remove(&replacement.parent) {
            if self.retain_logs {
                self.order_log
                    .push(SimulatedOrderLogRecord::cancel_accepted(
                        timestamp,
                        replacement.parent.clone(),
                        Some(&parent),
                    ));
            }
            self.emit_cancel_accepted(timestamp, replacement.parent.clone(), parent.post_only);
        }
        if self.retain_logs {
            self.order_log
                .push(SimulatedOrderLogRecord::pending_cancel_accepted(
                    timestamp,
                    &pending.replace.order,
                ));
        }
        self.emit_cancel_accepted(timestamp, replacement.child, pending.post_only);
    }

    fn next_due_action(&self, timestamp: Timestamp) -> Option<(DueAction, (Timestamp, u64))> {
        [
            next_due(&self.pending_submissions, timestamp, |p| {
                (p.visible_timestamp, p.sequence)
            })
            .map(|(i, k)| (DueAction::Submission(i), k)),
            next_due(&self.pending_cancels, timestamp, |p| {
                (p.visible_timestamp, p.sequence)
            })
            .map(|(i, k)| (DueAction::Cancel(i), k)),
            next_due(&self.pending_replaces, timestamp, |p| {
                (p.visible_timestamp, p.sequence)
            })
            .map(|(i, k)| (DueAction::Replace(i), k)),
            next_due(&self.pending_order_events, timestamp, |p| {
                (p.visible_timestamp, p.sequence)
            })
            .map(|(i, k)| (DueAction::OrderEvent(i), k)),
        ]
        .into_iter()
        .flatten()
        .min_by_key(|(_, key)| *key)
    }

    fn order_post_only(&self, id: &InternalOrderId) -> Option<bool> {
        self.live_orders
            .get(id)
            .map(|order| order.post_only)
            .or_else(|| {
                self.pending_submissions
                    .iter()
                    .find(|p| &p.order.local_order_id == id)
                    .map(|p| p.post_only)
            })
            .or_else(|| {
                self.pending_replaces
                    .iter()
                    .find(|p| &p.replace.order.local_order_id == id)
                    .map(|p| p.post_only)
            })
            .or_else(|| {
                if !self.is_lighter {
                    return None;
                }
                self.unreported_order_event(id)?.terminal_post_only
            })
    }

    /// A Lighter request needs the key of an actual order. Only its terminal
    /// event carries that key. Other venues accept any undelivered response.
    fn unreported_order_event(&self, id: &InternalOrderId) -> Option<&QueuedOrderEvent> {
        self.events
            .iter()
            .chain(
                self.pending_order_events
                    .iter()
                    .map(|pending| &pending.queued),
            )
            .find(|queued| {
                queued.event.internal_order_id() == id
                    && (!self.is_lighter || queued.terminal_post_only.is_some())
            })
    }

    /// The old order of a refused modify, while the strategy has yet to
    /// receive the refusal and so may still cancel the new order `child`.
    fn unreported_refusal_parent(&self, child: &InternalOrderId) -> Option<InternalOrderId> {
        let (_, parent) = self
            .unreported_refusals
            .iter()
            .find(|(id, _)| id == child)?;
        self.unreported_order_event(child)?;
        Some(parent.clone())
    }

    fn remove_pending_submission(
        &mut self,
        local_order_id: &InternalOrderId,
    ) -> Option<PendingSubmission> {
        let index = self
            .pending_submissions
            .iter()
            .position(|pending| &pending.order.local_order_id == local_order_id)?;
        Some(self.pending_submissions.remove(index))
    }

    fn gone_order_cancel_reject_reason(&self, local_order_id: &InternalOrderId) -> RejectReason {
        if self.filled_orders.contains(local_order_id) {
            RejectReason::OrderAlreadyFilled
        } else {
            RejectReason::UnknownSimulatedOrder
        }
    }

    fn remove_pending_cancels_for(&mut self, local_order_id: &InternalOrderId) {
        self.pending_cancels
            .retain(|pending| &pending.cancel.local_order_id != local_order_id);
    }

    fn remove_pending_replace_for(
        &mut self,
        local_order_id: &InternalOrderId,
    ) -> Option<PendingReplace> {
        let index = self
            .pending_replaces
            .iter()
            .position(|pending| &pending.replace.order.local_order_id == local_order_id)?;
        Some(self.pending_replaces.remove(index))
    }

    fn next_sequence(&mut self) -> u64 {
        let sequence = self.next_request_sequence;
        self.next_request_sequence += 1;
        sequence
    }

    fn next_exchange_order_id(&mut self) -> VenueOrderId {
        let sequence = self.next_exchange_order_sequence;
        self.next_exchange_order_sequence += 1;
        VenueOrderId::from(format!("sim-{sequence}"))
    }

    fn next_order_sequence(&mut self) -> u64 {
        let sequence = self.next_order_sequence;
        self.next_order_sequence += 1;
        sequence
    }

    fn next_fill_id(&mut self) -> String {
        let sequence = self.next_fill_sequence;
        self.next_fill_sequence += 1;
        format!("sim-fill-{sequence}")
    }
}

/// When a message of `leg` departing at `departed` arrives: from the recorded
/// latency if `trace` samples the leg, else after `fixed_ns`.
fn arrival(
    trace: Option<&LatencyTrace>,
    leg: LatencyLeg,
    departed: Timestamp,
    fixed_ns: Timestamp,
) -> Timestamp {
    trace
        .and_then(|trace| trace.arrival(leg, departed))
        .unwrap_or_else(|| departed.saturating_add(fixed_ns))
}

fn next_due<T>(
    items: &[T],
    timestamp: Timestamp,
    key: impl Fn(&T) -> (Timestamp, u64),
) -> Option<(usize, (Timestamp, u64))> {
    items
        .iter()
        .enumerate()
        .map(|(index, item)| (index, key(item)))
        .filter(|(_, (visible, _))| *visible <= timestamp)
        .min_by_key(|(_, key)| *key)
}

fn post_only_reject_reason(crossed_liquidity: CrossedRealLiquidity) -> RejectReason {
    match crossed_liquidity {
        CrossedRealLiquidity::MarketData => RejectReason::PostOnlyWouldCrossRestingLiquidity,
        CrossedRealLiquidity::SimulatedOnly => RejectReason::PostOnlyWouldCrossSimulatedLiquidity,
    }
}
