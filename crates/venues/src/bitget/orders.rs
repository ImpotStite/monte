//! The order state behind Bitget order entry, with no I/O: strategy requests
//! in, private websocket frames out; answers, pushes, and REST reads in
//! ([`updates`]), order events out.
//!
//! Each order gets a `clientOid` (`bg_<16 hex of the run>_<sequence>`) before
//! it is sent, so a cancel can name it before Bitget answers the placement.
//!
//! An order ends once Bitget reported it `filled` or `cancelled` **and** the
//! fills counted add up to its `cumExecQty` exactly. Fewer wait; more are
//! fatal. A cancelled order ends with `CancelAccepted` while the order manager
//! holds it cancelling and with `Expired` otherwise, so no ending is an invalid
//! transition. Ended orders are kept a while to recognise late or duplicate
//! pushes; scans walk [`BitgetOrders::active`], never the ended ones kept.

/// Return a fatal error: the session stops and sweeps its orders.
macro_rules! bail {
    ($($text:tt)*) => {
        return Err(ExecutionError::new(format!($($text)*)))
    };
}

/// `Err` is fatal.
type Checked<T = ()> = Result<T, ExecutionError>;

mod updates;
use crate::recovery::live::{Completion, LiveLedger, LiveOrder};

pub(crate) use updates::{CodeKind, OrderRead, code_kind, scalar};

use super::units::OrderUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    ExecutionError, OrderEvent, PRUNED_ORDER_RETENTION_NS, RejectReason, SubmitOrderRequest,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;

/// Orders a websocket `batch-cancel` frame names at most.
pub(crate) const MAX_BATCH_CANCEL: usize = 20;
/// Request frames awaiting an answer at once.
pub(crate) const MAX_IN_FLIGHT: usize = 64;
/// After this without an answer a request, and after the shorter without a push
/// an acknowledged one, is looked up over REST.
const SENT_TIMEOUT_MS: u64 = 5_000;
const PUSH_TIMEOUT_MS: u64 = 2_000;
/// "Does not exist" is not believed sooner than this after the placement was
/// sent: Bitget's reads can lag.
const NOT_FOUND_GRACE_MS: u64 = 5_000;
/// Anything unresolved this long, or failing to be read this often, goes to
/// recovery.
const ESCALATE_MS: u64 = 15_000;
const MAX_READ_FAILURES: u32 = 3;
/// Between REST reads, and cancel retries, of one order.
const BACKOFF_MS: [u64; 4] = [250, 500, 1_000, 2_000];
/// How long ended orders and their fill IDs are kept.
const ENDED_RETENTION_MS: u64 = 5 * PRUNED_ORDER_RETENTION_NS / 1_000_000;
const WS_CATEGORY: &str = "usdt-futures";
/// Orders and fill IDs the maps hold before they first grow: growing one moves
/// every entry in front of the next cancel, about 12 ms at 14,336 orders.
const RESERVED_ORDERS: usize = 16_384;

/// One step's wall-clock and monotonic time.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Now {
    pub(crate) wall: Timestamp,
    pub(crate) mono_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tif {
    Gtc,
    PostOnly,
    Ioc,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum CancelState {
    #[default]
    None,
    /// Waiting for the next flush.
    Queued,
    /// Overtook its placement: sent again once that is answered or pushed.
    Deferred,
    /// Written, or taken by Bitget, at this time.
    Sent(u64),
    Acked(u64),
}

#[derive(Default)]
struct Cancel {
    state: CancelState,
    /// The strategy's cancel has not been timed yet (its first send does).
    untimed: bool,
    /// Sent before the placement was answered.
    early: bool,
    early_retried: bool,
    /// When to send it again after a definite error.
    retry_due_ms: Option<u64>,
    retries: usize,
    /// Send the next one on its own: its batch was refused.
    single: bool,
}

/// When the watchdog reads an order back over REST.
#[derive(Default)]
struct Watch {
    due_ms: Option<u64>,
    in_flight: bool,
    /// The order itself is in doubt, not just its fills.
    doubtful: bool,
    attempt: usize,
    failures: u32,
    /// Since when something about the order has been unresolved.
    since_ms: Option<u64>,
}

pub(super) struct Order {
    live: LiveOrder,
    tif: Tif,
    /// What `place-order` sends of it, until it is sent.
    placement: String,
    /// `None` until the placement is written.
    sent_at_ms: Option<u64>,
    /// Written, with no answer or push yet.
    placing: bool,
    acked_at_ms: Option<u64>,
    /// An IOC or fully filled order still needs its terminal order update.
    awaiting_end_ms: Option<u64>,
    cancel: Cancel,
    /// Since when it holds it in `PendingFill`, after `OrderAlreadyFilled`.
    om_pending_fill_ms: Option<u64>,
    exec_ids: Vec<String>,
    /// Fills whose fee Bitget has not reported yet, booked once it has:
    /// `execId`, steps, and since when.
    unpriced: Vec<(String, u64, u64)>,
    /// The filled steps Bitget last reported, and since when.
    reported_ms: u64,
    watch: Watch,
}

impl Order {
    fn unsent(&self) -> bool {
        self.live.queued()
    }

    /// Filled steps, those of fills still short of their fee included.
    fn counted_steps(&self) -> u64 {
        let unpriced = self.unpriced.iter().map(|fill| fill.1);
        self.live.executed() + unpriced.sum::<u64>()
    }

    /// A cancel is written, its order not ended yet.
    fn cancelling(&self) -> bool {
        matches!(
            self.cancel.state,
            CancelState::Sent(_) | CancelState::Acked(_)
        )
    }

    fn cancel_ready(&self) -> bool {
        self.cancel.state == CancelState::Queued && !self.live.complete()
    }

}

/// What a request frame carried, keyed by its `id`.
pub(super) enum InFlight {
    Place(String),
    Cancel(String),
    BatchCancel(Vec<String>),
}

/// A websocket frame ready to write, the strategy requests whose timing it
/// carries, and how many orders it names, as Bitget's rate limit counts.
pub(crate) struct Frame {
    pub(crate) text: String,
    pub(crate) ids: Vec<InternalOrderId>,
    pub(crate) orders: usize,
}

pub(crate) struct BitgetOrders {
    pub(super) ledger: LiveLedger,
    instrument: InstrumentId,
    pub(crate) units: OrderUnits,
    /// The time of the input at hand.
    now: Now,
    run_id: u64,
    next_sequence: u64,
    next_request: u64,
    /// Orders by `clientOid`, ended ones included until pruned.
    pub(super) orders: HashMap<String, Order>,
    /// The `clientOid` of every order not ended, or with a REST read due or in
    /// flight: the session loop's scans are as long as this, not as `orders`.
    pub(super) active: Vec<String>,
    pub(super) by_internal: HashMap<InternalOrderId, String>,
    queued_submits: VecDeque<String>,
    queued_cancels: VecDeque<String>,
    pub(super) in_flight: HashMap<String, InFlight>,
    pub(super) seen_exec_ids: HashSet<String>,
    /// The signed position in size steps the fills add up to.
    pub(crate) position_steps: i128,
    /// Why the session must reconcile with Bitget, when it must.
    pub(crate) needs_recovery: Option<String>,
    ended: VecDeque<(u64, String)>,
    events: Vec<VenueEvent>,
}

impl BitgetOrders {
    pub(crate) fn new(instrument: InstrumentId, units: OrderUnits, run_id: u64) -> Self {
        Self {
            instrument,
            units,
            ledger: LiveLedger::default(),
            now: Now::default(),
            run_id,
            next_sequence: 1,
            next_request: 1,
            orders: HashMap::with_capacity(RESERVED_ORDERS),
            active: Vec::with_capacity(RESERVED_ORDERS),
            by_internal: HashMap::with_capacity(RESERVED_ORDERS),
            queued_submits: VecDeque::new(),
            queued_cancels: VecDeque::new(),
            in_flight: HashMap::new(),
            seen_exec_ids: HashSet::with_capacity(RESERVED_ORDERS),
            position_steps: 0,
            needs_recovery: None,
            ended: VecDeque::new(),
            events: Vec::new(),
        }
    }

    /// The order events since the last call.
    pub(crate) fn take_events(&mut self) -> Vec<VenueEvent> {
        std::mem::take(&mut self.events)
    }

    /// The orders not ended, with their `clientOid`.
    pub(crate) fn open_orders(&self) -> impl Iterator<Item = (&String, &Order)> {
        self.active
            .iter()
            .filter_map(|cloid| Some((cloid, self.orders.get(cloid)?)))
            .filter(|(_, order)| !order.live.complete())
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        self.open_orders().next().is_some()
    }

    pub(crate) fn has_queued_work(&self) -> bool {
        !self.queued_submits.is_empty() || !self.queued_cancels.is_empty()
    }

    /// Whether a request for `id` still waits to be written.
    pub(crate) fn is_queued(&self, id: &InternalOrderId) -> bool {
        self.by_internal
            .get(id)
            .and_then(|cloid| self.orders.get(cloid))
            .is_some_and(|order| order.unsent() || (order.cancel.untimed && order.cancel_ready()))
    }

    /// A placement may still reach the book after an empty REST sweep.
    pub(super) fn has_unconfirmed_placement(&self) -> bool {
        self.open_orders()
            .any(|(_, order)| !order.unsent() && !order.live.accepted())
    }

    /// Nothing is pending: the session may move to a new connection.
    pub(crate) fn is_quiescent(&self) -> bool {
        let is_quiet = |order: &Order| {
            !order.cancelling()
                && !order.placing
                && (order.live.accepted() || order.acked_at_ms.is_none())
                && order.awaiting_end_ms.is_none()
                && !order.live.ending()
                && order.unpriced.is_empty()
                && !order.watch.in_flight
        };
        self.in_flight.is_empty()
            && !self.has_queued_work()
            && self.open_orders().all(|(_, order)| is_quiet(order))
    }

    /// Queue a strategy placement for the next flush, or refuse it.
    pub(crate) fn submit(&mut self, request: SubmitOrderRequest, now: Now) {
        self.now = now;
        let id = request.internal_order_id.clone();
        if let Err(reason) = self.try_submit(request) {
            let event = rejected(Stamp::Local(now.wall), &id, reason);
            self.events.push(event);
        }
    }

    fn try_submit(&mut self, request: SubmitOrderRequest) -> Result<(), RejectReason> {
        let invalid = |text: String| Err(RejectReason::InvalidOrder(text));
        let (id, instrument) = (request.internal_order_id, request.instrument);
        if instrument != self.instrument {
            return invalid(format!("Bitget does not trade {instrument} here"));
        }
        if self.by_internal.contains_key(&id) {
            return invalid(format!("duplicate order id {id}"));
        }
        let tif = match (request.order_type, request.time_in_force, request.post_only) {
            (OrderType::Ioc, _, true) | (_, TimeInForce::Ioc, true) => {
                return invalid("an IOC order cannot be post-only".to_owned());
            }
            (OrderType::Ioc | OrderType::Limit, TimeInForce::Ioc, false) => Tif::Ioc,
            (OrderType::Limit, TimeInForce::Gtc, true) => Tif::PostOnly,
            (OrderType::Limit, TimeInForce::Gtc, false) => Tif::Gtc,
            (kind, tif, _) => {
                return invalid(format!("Bitget adapter does not support {kind:?} {tif:?}"));
            }
        };
        let checked = self.units.check_order(request.price, request.quantity);
        let (price, quantity_steps, qty) = checked?;
        let cloid = format!("bg_{:016x}_{}", self.run_id, self.next_sequence);
        let side = match request.side {
            Side::Buy => "buy",
            Side::Sell => "sell",
        };
        let time_in_force = match tif {
            Tif::Gtc => "gtc",
            Tif::PostOnly => "post_only",
            Tif::Ioc => "ioc",
        };
        // Like every value Bitget is sent, plain ASCII with nothing to escape.
        let placement = format!(
            r#"{{"symbol":"{}","side":"{side}","orderType":"limit","qty":"{qty}","price":"{price}","timeInForce":"{time_in_force}","reduceOnly":"no","clientOid":"{cloid}"}}"#,
            self.units.symbol
        );
        self.next_sequence += 1;
        let order = Order {
            live: LiveOrder::new(
                id.clone(),
                request.side,
                quantity_steps,
                tif == Tif::Ioc,
                Completion::TerminalReport,
            ),
            tif,
            placement,
            sent_at_ms: None,
            placing: false,
            acked_at_ms: None,
            awaiting_end_ms: None,
            cancel: Cancel::default(),
            om_pending_fill_ms: None,
            exec_ids: Vec::new(),
            unpriced: Vec::new(),
            reported_ms: 0,
            watch: Watch::default(),
        };
        self.by_internal.insert(id, cloid.clone());
        self.orders.insert(cloid.clone(), order);
        self.active.push(cloid.clone());
        self.queued_submits.push_back(cloid);
        Ok(())
    }

    /// Take a strategy cancel: queue it, answer it at once, or leave that to
    /// the ending of an order already cancelling or ending.
    pub(crate) fn cancel(&mut self, id: &InternalOrderId, now: Now) {
        self.now = now;
        let at = Stamp::Local(now.wall);
        let cloid = self.by_internal.get(id).cloned().unwrap_or_default();
        let Some(order) = self.orders.get_mut(&cloid) else {
            let reason = RejectReason::OrderNotLive("Bitget order not found for cancel".to_owned());
            self.events.push(cancel_rejected(at, id, reason));
            return;
        };
        if order.live.complete() {
            return;
        }
        if order.unsent() {
            // Never written: drop it and answer both locally.
            order.live.cancel_unsent();
            self.end_order(&cloid);
            self.events.push(cancel_accepted(at, id));
            return;
        }
        let covered = order.live.cancel_pending() || order.live.ending();
        order.live.cancel();
        if !covered {
            order.cancel.untimed = true;
            order.cancel.state = CancelState::Queued;
            self.queued_cancels.push_back(cloid);
        }
    }

    fn queued_cancel_orders(&self) -> impl Iterator<Item = &Order> {
        self.queued_cancels
            .iter()
            .filter_map(|cloid| self.orders.get(cloid))
            .filter(|order| order.cancel_ready())
    }

    pub(crate) fn ready_cancels(&self) -> usize {
        // A refused batch retries individually, even behind fresh cancels.
        let mut ready = self.queued_cancel_orders();
        match ready.next() {
            None => 0,
            Some(order) if order.cancel.single => 1,
            Some(_) => 1 + ready.take_while(|order| !order.cancel.single).count(),
        }
    }

    /// The oldest queued placement that reduces the position.
    fn next_reducing(&self) -> Option<usize> {
        let reduces = |order: &Order| match order.live.side() {
            Side::Buy => self.position_steps < 0,
            Side::Sell => self.position_steps > 0,
        };
        let mut queued = self.queued_submits.iter();
        queued.position(|cloid| self.orders.get(cloid).is_some_and(reduces))
    }

    /// Whether the next request is one a frame cap keeps its reserve for: a
    /// cancel, or a placement that reduces the position.
    pub(crate) fn next_is_urgent(&self) -> bool {
        self.ready_cancels() > 0 || self.next_reducing().is_some()
    }

    /// The frame that sends `request`, its `args` one order each.
    fn frame(&mut self, request: InFlight, args: &str, ids: Vec<InternalOrderId>) -> Frame {
        let (topic, orders) = match &request {
            InFlight::Place(_) => ("place-order", 1),
            InFlight::Cancel(_) => ("cancel-order", 1),
            InFlight::BatchCancel(cloids) => ("batch-cancel", cloids.len()),
        };
        let id = self.next_request;
        self.next_request += 1;
        let text = format!(
            r#"{{"op":"trade","id":"{id}","topic":"{topic}","category":"{WS_CATEGORY}","args":[{args}]}}"#
        );
        self.in_flight.insert(id.to_string(), request);
        Frame { text, ids, orders }
    }

    /// Up to `max` ready cancels as one frame: `cancel-order` when `max` is
    /// one, else `batch-cancel`.
    pub(crate) fn build_cancel(&mut self, max: usize, now: Now) -> Option<Frame> {
        let (mut cloids, mut requests) = (Vec::new(), Vec::new());
        let mut args = String::with_capacity(64 * max.min(MAX_BATCH_CANCEL));
        while cloids.len() < max.min(MAX_BATCH_CANCEL) {
            let Some(cloid) = self.queued_cancels.pop_front() else {
                break;
            };
            let order = self.orders.get_mut(&cloid);
            let Some(order) = order.filter(|order| order.cancel_ready()) else {
                continue;
            };
            order.cancel.state = CancelState::Sent(now.mono_ms);
            order.cancel.early = order.placing && !order.live.accepted();
            order.cancel.single = false;
            if std::mem::take(&mut order.cancel.untimed) {
                requests.push(order.live.id().clone());
            }
            let (comma, symbol) = (if args.is_empty() { "" } else { "," }, &self.units.symbol);
            let _ = write!(
                args,
                r#"{comma}{{"symbol":"{symbol}","clientOid":"{cloid}"}}"#
            );
            cloids.push(cloid);
        }
        let request = match max {
            1 => InFlight::Cancel(cloids.pop()?),
            _ if cloids.is_empty() => return None,
            _ => InFlight::BatchCancel(cloids),
        };
        Some(self.frame(request, &args, requests))
    }

    /// The next queued placement as a `place-order` frame: one that reduces
    /// the position first, then (if `allow_opening`) the oldest.
    pub(crate) fn build_submit(&mut self, allow_opening: bool, now: Now) -> Option<Frame> {
        let at = self.next_reducing().or(allow_opening.then_some(0))?;
        let cloid = self.queued_submits.remove(at)?;
        let order = self.orders.get_mut(&cloid)?;
        order.placing = true;
        self.ledger.sent(&mut order.live);
        order.sent_at_ms = Some(now.mono_ms);
        let ids = vec![order.live.id().clone()];
        let args = std::mem::take(&mut order.placement);
        Some(self.frame(InFlight::Place(cloid), &args, ids))
    }

    /// `batch-cancel` frames naming every open order, for a shutdown.
    pub(crate) fn cancel_all_frames(&mut self, now: Now) -> Vec<Frame> {
        for cloid in self.active.clone() {
            if let Some(order) = self.orders.get_mut(&cloid)
                && !order.unsent()
                && !order.cancelling()
            {
                order.live.cancel();
                self.requeue_cancel(&cloid, false);
            }
        }
        std::iter::from_fn(|| self.build_cancel(self.ready_cancels(), now)).collect()
    }

    /// A lost connection: refuse what was not written, and leave the rest to
    /// recovery.
    pub(crate) fn clear_on_disconnect(&mut self, now: Now) -> Checked {
        self.now = now;
        for cloid in std::mem::take(&mut self.queued_submits) {
            let reason = RejectReason::NotSent("Bitget connection lost".to_owned());
            self.reject(&cloid, reason, Stamp::Local(now.wall))?;
        }
        self.queued_cancels.clear();
        self.in_flight.clear();
        for cloid in &self.active {
            if let Some(order) = self.orders.get_mut(cloid) {
                order.cancel = Cancel::default();
                order.watch = Watch::default();
            }
        }
        Ok(())
    }

    /// Queue another cancel of an order the manager still holds cancelling.
    fn requeue_cancel(&mut self, cloid: &str, single: bool) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.live.complete() || order.live.ending() || !order.live.cancel_pending() {
            return;
        }
        order.cancel.single |= single;
        order.cancel.retry_due_ms = None;
        if order.cancel.state != CancelState::Queued {
            order.cancel.state = CancelState::Queued;
            self.queued_cancels.push_back(cloid.to_owned());
        }
    }

    fn recover(&mut self, reason: String) {
        self.needs_recovery.get_or_insert(reason);
    }

    fn reject(
        &mut self,
        cloid: &str,
        reason: RejectReason,
        at: Stamp,
    ) -> Checked {
        if let Some(order) = self.orders.get_mut(cloid) {
            order.live.reject(reason, at, &mut self.events)?;
            self.end_order(cloid);
        }
        Ok(())
    }

    /// Stop all retries and reads when the ledger closes the order.
    fn end_order(&mut self, cloid: &str) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.sent_at_ms.is_none() {
            self.queued_submits.retain(|queued| queued != cloid);
        }
        self.ledger.retire(&order.live);
        order.placing = false;

        order.unpriced.clear();
        order.cancel = Cancel::default();
        order.om_pending_fill_ms = None;
        order.watch = Watch::default();
        self.queued_cancels.retain(|queued| queued != cloid);
        self.forget_requests(cloid, true, true);
        self.ended.push_back((self.now.mono_ms, cloid.to_owned()));
    }

    /// Stop waiting for answers about `cloid`: one that still comes is ignored.
    fn forget_requests(&mut self, cloid: &str, placement: bool, cancels: bool) {
        self.in_flight.retain(|_, request| match request {
            InFlight::Place(of) => !placement || of != cloid,
            InFlight::Cancel(of) => !cancels || of != cloid,
            InFlight::BatchCancel(of) => {
                of.retain(|of| !cancels || of != cloid);
                !of.is_empty()
            }
        });
    }

    /// Forget orders ended more than [`ENDED_RETENTION_MS`] ago.
    fn prune(&mut self) {
        let old = |ended: &mut (u64, String)| ended.0 + ENDED_RETENTION_MS <= self.now.mono_ms;
        while let Some((_, cloid)) = self.ended.pop_front_if(old) {
            if let Some(order) = self.orders.remove(&cloid) {
                self.by_internal.remove(order.live.id());
                for exec_id in &order.exec_ids {
                    self.seen_exec_ids.remove(exec_id);
                }
            }
        }
    }
}

fn rejected(at: Stamp, id: &InternalOrderId, reason: RejectReason) -> VenueEvent {
    at.event(OrderEvent::Rejected {
        timestamp: at.timestamp(),
        internal_order_id: id.clone(),
        reason,
        transaction_hash: None,
    })
}

fn cancel_accepted(at: Stamp, id: &InternalOrderId) -> VenueEvent {
    at.event(OrderEvent::CancelAccepted {
        timestamp: at.timestamp(),
        internal_order_id: id.clone(),
        transaction_hash: None,
    })
}

fn cancel_rejected(at: Stamp, id: &InternalOrderId, reason: RejectReason) -> VenueEvent {
    at.event(OrderEvent::CancelRejected {
        timestamp: at.timestamp(),
        internal_order_id: id.clone(),
        reason,
        transaction_hash: None,
    })
}
