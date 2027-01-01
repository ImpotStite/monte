//! The order state behind OKX order entry (spot and perpetual swaps), with no
//! I/O: requests in, WebSocket JSON frames out; venue replies and `orders`
//! channel pushes in, order events out.
//!
//! Each order gets a unique `clOrdId` (29 alphanumeric characters: `o` + 16
//! hex chars of the session start timestamp + 12 hex chars of a sequence
//! counter) before it is sent, so cancels and amends can name it without
//! waiting for OKX's `ordId`.
//!
//! Requests queue until the session flushes them, then go out in batches of up
//! to 20 (`batch-cancel-orders`, `batch-amend-orders`, `batch-orders`),
//! cancels first, then amends, then placements.
//!
//! An amend (`batch-amend-orders` with `cxlOnFail: false`) modifies the order
//! in place, keeping its `clOrdId` and `ordId`. On success, the adapter
//! transitions the order's `internal_order_id` from parent to child, emitting
//! `CancelAccepted(parent)` + `Accepted(child)`. On refusal, the parent stays
//! resting and the adapter emits `CancelRejected(parent)` + `Rejected(child)`.

mod replies;
mod settle;
use crate::recovery::live::{Amend, ClosedOrder, Completion, Execution, LiveLedger, LiveOrder};
pub(crate) use settle::Source;

use super::MarketKind;
use super::units::OrderUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

/// Maximum requests per OKX batch WS message (`batch-orders`,
/// `batch-cancel-orders`, `batch-amend-orders`).
pub(crate) const MAX_BATCH_SIZE: usize = 20;
/// Maximum WS request frames awaiting a reply at once.
pub(crate) const MAX_IN_FLIGHT: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CancelState {
    None,
    /// Refused as sent ahead of its unacknowledged placement: sent again at
    /// the acknowledgment.
    Deferred,
    /// Waiting for the next flush.
    Queued,
    Sent,
}

#[derive(Debug)]
struct PendingAmend {
    change: Amend,
    req_id: String,
    new_price: String,
    /// Requested new remaining size in lots (wire `newSz` = `filled + new_remaining`).
    new_remaining: u64,
}

#[derive(Debug)]
struct Order {
    live: LiveOrder,
    ord_type: &'static str,
    price: String,
    placing: bool,
    cancel: CancelState,
    /// Cancel in flight was sent before placement was acknowledged, and has
    /// not yet been retried.
    cancel_early: bool,
    pending_amend: Option<PendingAmend>,
}

/// What a sent WebSocket frame carried, keyed by its `id` field.
#[derive(Debug)]
enum Batch {
    Place(Vec<String>),
    Cancel(Vec<String>),
    /// Each amend's `(cl_ord_id, req_id)`.
    Amend(Vec<(String, String)>),
}

/// A WebSocket JSON frame ready to write, and the strategy requests it carries
/// (for `UntimedRequests` timing).
#[derive(Debug)]
pub(crate) struct Post {
    pub(crate) text: String,
    pub(crate) requests: Vec<InternalOrderId>,
}

/// What to do with a cancel request.
#[derive(Debug, PartialEq)]
pub(crate) enum CancelAction {
    Queued,
    Deferred,
    CancelledLocally(Vec<InternalOrderId>),
    Refused(RejectReason),
}

pub(crate) struct OkxOrders {
    pub(super) ledger: LiveLedger,
    instrument: InstrumentId,
    units: OrderUnits,
    /// Session tag embedded in every `clOrdId` and `reqId`.
    session: u64,
    next_sequence: u64,
    /// Active orders keyed by `clOrdId`.
    orders: HashMap<String, Order>,
    /// `internal_order_id` -> `clOrdId` for active orders.
    cl_ord_ids: HashMap<InternalOrderId, String>,
    /// `clOrdId`s already finished during this session, so a late duplicate
    /// push with no new fills is ignored rather than treated as an unknown order.
    finished_cl_ord_ids: HashMap<String, ClosedOrder>,
    queued_places: Vec<String>,
    queued_cancels: Vec<String>,
    queued_amends: Vec<String>,
    in_flight: HashMap<String, Batch>,
    next_msg_id: u64,
    /// Trade IDs already counted, so a fill seen on both WS and REST recovery
    /// counts once.
    seen_fills: HashSet<String>,
    /// Set when an ambiguous OKX timeout (`50004` / `51149`) requires REST
    /// reconciliation via recovery.
    needs_recovery: Option<String>,
    /// For Perp: signed position in integer lots (contracts / lotSz).
    position_lots: i128,
    /// For Spot: expected base balance in base units (tracks fills + base fees).
    base_balance: f64,
}

impl OkxOrders {
    pub(crate) fn new(instrument: InstrumentId, units: OrderUnits, now: Timestamp) -> Self {
        Self {
            instrument,
            units,
            ledger: LiveLedger::default(),
            session: now,
            next_sequence: 1,
            orders: HashMap::new(),
            cl_ord_ids: HashMap::new(),
            finished_cl_ord_ids: HashMap::new(),
            queued_places: Vec::new(),
            queued_cancels: Vec::new(),
            queued_amends: Vec::new(),
            in_flight: HashMap::new(),
            next_msg_id: 1,
            seen_fills: HashSet::new(),
            needs_recovery: None,
            position_lots: 0,
            base_balance: 0.0,
        }
    }

    pub(crate) fn take_needs_recovery(&mut self) -> Option<String> {
        self.needs_recovery.take()
    }

    pub(crate) fn units(&self) -> &OrderUnits {
        &self.units
    }

    pub(crate) fn set_position_lots(&mut self, lots: i128) {
        self.position_lots = lots;
    }

    pub(crate) fn position_lots(&self) -> i128 {
        self.position_lots
    }

    pub(crate) fn set_base_balance(&mut self, balance: f64) {
        self.base_balance = balance;
    }

    pub(crate) fn base_balance(&self) -> f64 {
        self.base_balance
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty()
    }

    pub(crate) fn open_cl_ord_ids(&self) -> Vec<String> {
        self.orders.keys().cloned().collect()
    }

    /// Whether `internal_order_id` is still waiting in a send queue (used by
    /// `UntimedRequests::settle`).
    pub(crate) fn is_queued(&self, internal_order_id: &InternalOrderId) -> bool {
        if let Some(cl_ord_id) = self.cl_ord_ids.get(internal_order_id) {
            if self.queued_places.contains(cl_ord_id)
                || self.queued_cancels.contains(cl_ord_id)
                || self.queued_amends.contains(cl_ord_id)
            {
                return true;
            }
        }
        // Also check if this ID is the child of a queued amend or has a cancel
        // held until its in-flight amend resolves.
        self.orders.values().any(|order| {
            order.pending_amend.as_ref().is_some_and(|amend| {
                &amend.change.child_id == internal_order_id
                    && (order.live.amend_total().is_none() || amend.change.cancel_requested)
            })
        })
    }

    fn next_id(&mut self, prefix: char) -> String {
        let seq = self.next_sequence;
        self.next_sequence += 1;
        format!("{prefix}{:016x}{:012x}", self.session, seq)
    }

    fn next_cl_ord_id(&mut self) -> String {
        self.next_id('o')
    }

    fn next_req_id(&mut self) -> String {
        self.next_id('a')
    }

    fn next_msg_id(&mut self) -> String {
        let id = self.next_msg_id;
        self.next_msg_id += 1;
        id.to_string()
    }

    fn td_mode(&self) -> &'static str {
        match self.units.kind() {
            MarketKind::Spot => "cash",
            MarketKind::Perp => "cross",
        }
    }

    /// Validate and queue a new order submission.
    pub(crate) fn queue_submit(&mut self, request: SubmitOrderRequest) -> Result<(), RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "wrong instrument {} for OKX {}",
                request.instrument, self.instrument
            )));
        }
        if self.cl_ord_ids.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate order id {}",
                request.internal_order_id
            )));
        }
        let ord_type = match (request.order_type, request.time_in_force, request.post_only) {
            (OrderType::Ioc | OrderType::Limit, TimeInForce::Ioc, false) => "ioc",
            (OrderType::Ioc, _, true) | (_, TimeInForce::Ioc, true) => {
                return Err(RejectReason::InvalidOrder(
                    "IOC order cannot be post_only".to_owned(),
                ));
            }
            (OrderType::Limit, TimeInForce::Gtc, true) => "post_only",
            (OrderType::Limit, TimeInForce::Gtc, false) => "limit",
            (other, tif, _) => {
                return Err(RejectReason::InvalidOrder(format!(
                    "OKX adapter does not support {other:?} with {tif:?}"
                )));
            }
        };
        let price = self.units.format_price(request.price)?;
        let (lots, _) = self.units.size_to_lots(request.quantity)?;
        let cl_ord_id = self.next_cl_ord_id();
        self.cl_ord_ids
            .insert(request.internal_order_id.clone(), cl_ord_id.clone());
        self.orders.insert(
            cl_ord_id.clone(),
            Order {
                live: LiveOrder::new(
                    request.internal_order_id,
                    request.side,
                    lots,
                    ord_type == "ioc",
                    Completion::FullExecution,
                ),
                ord_type,
                price,
                placing: true,
                cancel: CancelState::None,
                cancel_early: false,
                pending_amend: None,
            },
        );
        self.queued_places.push(cl_ord_id);
        Ok(())
    }

    /// Validate and queue an in-place order replace (OKX `amend-order`).
    pub(crate) fn queue_replace(
        &mut self,
        request: ReplaceOrderRequest,
        now: Timestamp,
    ) -> Result<(), Vec<VenueEvent>> {
        let reject = |reason: RejectReason| {
            request
                .replacement()
                .rejected(now, reason, None)
                .into_iter()
                .map(VenueEvent::local)
                .collect::<Vec<_>>()
        };
        if request.submit.instrument != self.instrument {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "wrong instrument {} for OKX {}",
                request.submit.instrument, self.instrument
            ))));
        }
        if request.submit.order_type != OrderType::Limit {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "OKX adapter only supports limit orders for replace, got {:?}",
                request.submit.order_type
            ))));
        }
        if self
            .cl_ord_ids
            .contains_key(&request.submit.internal_order_id)
        {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "duplicate order id {}",
                request.submit.internal_order_id
            ))));
        }
        let new_price = match self.units.format_price(request.submit.price) {
            Ok(p) => p,
            Err(r) => return Err(reject(r)),
        };
        let (new_remaining, _) = match self.units.size_to_lots(request.submit.quantity) {
            Ok(s) => s,
            Err(r) => return Err(reject(r)),
        };
        let Some(cl_ord_id) = self
            .cl_ord_ids
            .get(&request.cancel.internal_order_id)
            .cloned()
        else {
            return Err(reject(RejectReason::OrderNotLive(
                "order not found for replace".to_owned(),
            )));
        };
        let Some(order) = self.orders.get(&cl_ord_id) else {
            return Err(reject(RejectReason::OrderNotLive(
                "order not found for replace".to_owned(),
            )));
        };
        if order.live.queued() || order.live.ending() || order.cancel != CancelState::None {
            return Err(reject(RejectReason::OrderNotLive(
                "order is unsent, ending or cancelling".to_owned(),
            )));
        }
        if order.pending_amend.is_some() {
            return Err(reject(RejectReason::InvalidOrder(
                "order already has an amend in flight".to_owned(),
            )));
        }
        if order.live.side() != request.submit.side {
            return Err(reject(RejectReason::InvalidOrder(
                "cannot change order side on amend".to_owned(),
            )));
        }
        let req_id = self.next_req_id();
        let order = self.orders.get_mut(&cl_ord_id).unwrap();
        order.pending_amend = Some(PendingAmend {
            change: Amend::new(request.submit.internal_order_id),
            req_id,
            new_price,
            new_remaining,
        });
        self.queued_amends.push(cl_ord_id);
        Ok(())
    }

    /// Queue a cancel for `request.internal_order_id`.
    /// Also handles cancelling the `PendingSubmit` child of an in-flight or
    /// queued amend (which shares the same OKX `clOrdId`).
    pub(crate) fn queue_cancel(
        &mut self,
        request: &CancelOrderRequest,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> CancelAction {
        let found_by_child = if self.cl_ord_ids.contains_key(&request.internal_order_id) {
            None
        } else {
            self.orders.iter().find_map(|(cl_ord_id, order)| {
                order
                    .pending_amend
                    .as_ref()
                    .is_some_and(|a| a.change.child_id == request.internal_order_id)
                    .then(|| cl_ord_id.clone())
            })
        };
        let Some(cl_ord_id) = self
            .cl_ord_ids
            .get(&request.internal_order_id)
            .cloned()
            .or(found_by_child.clone())
        else {
            return CancelAction::Refused(RejectReason::OrderNotLive(
                "order not found for cancel".to_owned(),
            ));
        };
        let Some(order) = self.orders.get(&cl_ord_id) else {
            return CancelAction::Refused(RejectReason::OrderNotLive(
                "order not found for cancel".to_owned(),
            ));
        };
        if order.live.ending() {
            return CancelAction::Refused(RejectReason::OrderNotLive(
                "order already ending".to_owned(),
            ));
        }
        if order.cancel != CancelState::None {
            return CancelAction::Deferred;
        }
        // If the placement was never sent, cancel locally with nothing on the wire.
        if order.live.queued() {
            self.queued_places.retain(|id| id != &cl_ord_id);
            let mut cancelled = vec![request.internal_order_id.clone()];
            if let Some(amend) = self
                .orders
                .get_mut(&cl_ord_id)
                .and_then(|o| o.pending_amend.take())
            {
                self.queued_amends.retain(|id| id != &cl_ord_id);
                events.push(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: amend.change.child_id.clone(),
                    reason: RejectReason::NotSent("order cancelled before send".to_owned()),
                    transaction_hash: None,
                }));
                cancelled.push(amend.change.child_id);
            }
            self.remove(&cl_ord_id);
            return CancelAction::CancelledLocally(cancelled);
        }
        if found_by_child.is_some() {
            // Cancelling the `PendingSubmit` child of a pending amend: never
            // send a wire cancel on the shared `clOrdId` while the amend is in
            // flight, because an amend refusal keeps the parent resting.
            let order = self.orders.get_mut(&cl_ord_id).unwrap();
            if let Some(amend) = order.pending_amend.as_mut() {
                if order.live.amend_total().is_none() {
                    let amend = order.pending_amend.take().unwrap();
                    self.queued_amends.retain(|id| id != &cl_ord_id);
                    self.ledger.reject_amend(
                        &mut order.live,
                        amend.change,
                        RejectReason::NotSent("amend cancelled before send".to_owned()),
                        Stamp::Local(now),
                        events,
                    );
                    return CancelAction::Deferred;
                }
                amend.change.cancel_requested = true;
                return CancelAction::Queued;
            }
        }
        // Drop any unsent queued amend on this order before cancelling it.
        if let Some(order) = self.orders.get_mut(&cl_ord_id) {
            if order.pending_amend.is_some() {
                if order.live.amend_total().is_none() {
                    let amend = order.pending_amend.take().unwrap();
                    self.queued_amends.retain(|id| id != &cl_ord_id);
                    events.push(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: amend.change.child_id,
                        reason: RejectReason::NotSent(
                            "order cancelled before amend sent".to_owned(),
                        ),
                        transaction_hash: None,
                    }));
                }
            }
            order.live.cancel();
            order.cancel = CancelState::Queued;
        }
        self.queued_cancels.push(cl_ord_id);
        CancelAction::Queued
    }

    /// Build the next WebSocket batch frame to send, if any queue is non-empty
    /// and `in_flight` has capacity. Cancels go first, then amends, then places.
    pub(crate) fn next_post(&mut self) -> Option<Post> {
        if self.in_flight.len() >= MAX_IN_FLIGHT {
            return None;
        }
        if !self.queued_cancels.is_empty() {
            return self.build_cancel_batch();
        }
        if !self.queued_amends.is_empty() {
            return self.build_amend_batch();
        }
        if !self.queued_places.is_empty() {
            return self.build_place_batch();
        }
        None
    }

    fn build_cancel_batch(&mut self) -> Option<Post> {
        let mut args = Vec::new();
        let mut cl_ord_ids = Vec::new();
        let mut requests = Vec::new();
        while args.len() < MAX_BATCH_SIZE && !self.queued_cancels.is_empty() {
            let cl_ord_id = self.queued_cancels.remove(0);
            let Some(order) = self.orders.get_mut(&cl_ord_id) else {
                continue;
            };
            if order.cancel != CancelState::Queued {
                continue;
            }
            order.cancel = CancelState::Sent;
            order.cancel_early = order.placing && !order.live.accepted();
            args.push(json!({
                "instIdCode": self.units.inst_id_code(),
                "clOrdId": cl_ord_id,
            }));
            requests.push(order.live.id().clone());
            cl_ord_ids.push(cl_ord_id);
        }
        if args.is_empty() {
            return None;
        }
        let msg_id = self.next_msg_id();
        let text = json!({
            "id": msg_id,
            "op": "batch-cancel-orders",
            "args": args,
        })
        .to_string();
        self.in_flight.insert(msg_id, Batch::Cancel(cl_ord_ids));
        Some(Post { text, requests })
    }

    fn build_amend_batch(&mut self) -> Option<Post> {
        let mut args = Vec::new();
        let mut pairs = Vec::new();
        let mut requests = Vec::new();
        while args.len() < MAX_BATCH_SIZE && !self.queued_amends.is_empty() {
            let cl_ord_id = self.queued_amends.remove(0);
            let Some(order) = self.orders.get_mut(&cl_ord_id) else {
                continue;
            };
            let Some(amend) = order.pending_amend.as_mut() else {
                continue;
            };
            if order.live.amend_total().is_some() {
                continue;
            }
            let total_lots = order.live.executed().saturating_add(amend.new_remaining);
            self.ledger
                .sent_amend(&mut order.live, &amend.change, total_lots);
            let new_sz = self.units.format_lots(total_lots);
            args.push(json!({
                "instIdCode": self.units.inst_id_code(),
                "clOrdId": cl_ord_id,
                "reqId": amend.req_id,
                "cxlOnFail": false,
                "newPx": amend.new_price,
                "newSz": new_sz,
            }));
            requests.push(amend.change.child_id.clone());
            pairs.push((cl_ord_id, amend.req_id.clone()));
        }
        if args.is_empty() {
            return None;
        }
        let msg_id = self.next_msg_id();
        let text = json!({
            "id": msg_id,
            "op": "batch-amend-orders",
            "args": args,
        })
        .to_string();
        self.in_flight.insert(msg_id, Batch::Amend(pairs));
        Some(Post { text, requests })
    }

    fn build_place_batch(&mut self) -> Option<Post> {
        let mut args = Vec::new();
        let mut cl_ord_ids = Vec::new();
        let mut requests = Vec::new();
        let td_mode = self.td_mode();
        while args.len() < MAX_BATCH_SIZE && !self.queued_places.is_empty() {
            let cl_ord_id = self.queued_places.remove(0);
            let Some(order) = self.orders.get_mut(&cl_ord_id) else {
                continue;
            };
            if !order.live.queued() {
                continue;
            }
            self.ledger.sent(&mut order.live);
            let sz = self.units.format_lots(order.live.quantity());
            let side = match order.live.side() {
                Side::Buy => "buy",
                Side::Sell => "sell",
            };
            let item = json!({
                "instIdCode": self.units.inst_id_code(),
                "tdMode": td_mode,
                "clOrdId": cl_ord_id,
                "side": side,
                "ordType": order.ord_type,
                "px": order.price,
                "sz": sz,
            });
            args.push(item);
            requests.push(order.live.id().clone());
            cl_ord_ids.push(cl_ord_id);
        }
        if args.is_empty() {
            return None;
        }
        let msg_id = self.next_msg_id();
        let text = json!({
            "id": msg_id,
            "op": "batch-orders",
            "args": args,
        })
        .to_string();
        self.in_flight.insert(msg_id, Batch::Place(cl_ord_ids));
        Some(Post { text, requests })
    }

    /// Build a `batch-cancel-orders` JSON message for every open order (for
    /// fatal / shutdown cancel over the socket).
    pub(crate) fn cancel_all_posts(&mut self) -> Vec<String> {
        let ids: Vec<String> = self.orders.keys().cloned().collect();
        ids.chunks(MAX_BATCH_SIZE)
            .map(|chunk| {
                let msg_id = self.next_msg_id();
                let args: Vec<Value> = chunk
                    .iter()
                    .map(|cl_ord_id| {
                        json!({
                            "instIdCode": self.units.inst_id_code(),
                            "clOrdId": cl_ord_id,
                        })
                    })
                    .collect();
                json!({
                    "id": msg_id,
                    "op": "batch-cancel-orders",
                    "args": args,
                })
                .to_string()
            })
            .collect()
    }

    /// Reject every unsent queued request when the connection drops or fails.
    pub(crate) fn clear_queues_on_disconnect(&mut self, now: Timestamp) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let reason = || RejectReason::NotSent("OKX connection lost".to_owned());
        // Drop unsent placements.
        let places = std::mem::take(&mut self.queued_places);
        for cl_ord_id in places {
            if let Some(order) = self.orders.get(&cl_ord_id) {
                if order.live.queued() {
                    let id = order.live.id().clone();
                    self.remove(&cl_ord_id);
                    events.push(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: id,
                        reason: reason(),
                        transaction_hash: None,
                    }));
                }
            }
        }
        // Drop unsent amends.
        let amends = std::mem::take(&mut self.queued_amends);
        for cl_ord_id in amends {
            if let Some(order) = self.orders.get_mut(&cl_ord_id) {
                if order.pending_amend.is_some() && order.live.amend_total().is_none() {
                    let amend = order.pending_amend.take().unwrap();
                    self.ledger.reject_amend(
                        &mut order.live,
                        amend.change,
                        reason(),
                        Stamp::Local(now),
                        &mut events,
                    );
                }
            }
        }
        // Drop unsent cancels (recovery will cancel every open order anyway).
        let cancels = std::mem::take(&mut self.queued_cancels);
        for cl_ord_id in cancels {
            if let Some(order) = self.orders.get_mut(&cl_ord_id) {
                if order.cancel == CancelState::Queued {
                    order.cancel = CancelState::None;
                }
            }
        }
        self.in_flight.clear();
        events
    }

    fn remove(&mut self, cl_ord_id: &str) {
        let Some(order) = self.orders.remove(cl_ord_id) else {
            return;
        };
        self.ledger.retire(&order.live);
        self.cl_ord_ids.remove(order.live.id());
        self.finished_cl_ord_ids
            .insert(cl_ord_id.to_owned(), order.live.closure());
    }

    fn finish(&mut self, cl_ord_id: &str, at: Stamp, events: &mut Vec<VenueEvent>) {
        let Some(order) = self.orders.get_mut(cl_ord_id).filter(|o| o.live.complete()) else {
            return;
        };
        if let Some(amend) = order.pending_amend.take() {
            self.ledger.reject_amend(
                &mut order.live,
                amend.change,
                RejectReason::ReplacedOrderGone,
                at,
                events,
            );
        }
        self.remove(cl_ord_id);
    }

    fn retry_deferred_cancel(&mut self, cl_ord_id: &str) {
        if let Some(order) = self.orders.get_mut(cl_ord_id) {
            if order.cancel == CancelState::Deferred && !order.live.ending() {
                order.cancel = CancelState::Queued;
                order.cancel_early = false;
                self.queued_cancels.push(cl_ord_id.to_owned());
            }
        }
    }

    /// Apply a single fill (from either WS `orders` channel or REST `trade/fills`).
    #[allow(clippy::too_many_arguments)]
    fn apply_fill(
        &mut self,
        cl_ord_id: &str,
        trade_id: &str,
        side: Side,
        fill_px_str: &str,
        fill_sz_str: &str,
        fill_fee_str: &str,
        fee_ccy: &str,
        exec_type: &str,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if trade_id.is_empty() || self.seen_fills.contains(trade_id) {
            return Ok(());
        }
        let lots = self
            .units
            .parse_wire_lots(fill_sz_str)
            .map_err(|e| fatal(format!("OKX fill invalid fillSz {fill_sz_str:?}: {e}")))?;
        if lots == 0 {
            return Ok(());
        }
        let price = parse_positive_f64(fill_px_str, "fillPx")?;
        let raw_fee = if fill_fee_str.trim().is_empty() {
            0.0
        } else {
            fill_fee_str
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .ok_or_else(|| fatal(format!("OKX fill invalid fee {fill_fee_str:?}")))?
        };
        // OKX reports fees as negative when paid, positive when rebated.
        // OrderEvent::Filled.fee_quote is positive when paid, negative when rebated.
        let fee_quote = if raw_fee == 0.0 {
            0.0
        } else if fee_ccy == self.units.quote() {
            -raw_fee
        } else if fee_ccy == self.units.base() {
            -raw_fee * price
        } else {
            return Err(fatal(format!(
                "OKX fill reported unexpected fee currency {fee_ccy:?} (expected {} or {})",
                self.units.quote(),
                self.units.base()
            )));
        };

        let Some(order) = self.orders.get_mut(cl_ord_id) else {
            return Err(fatal(format!(
                "OKX filled unknown order {cl_ord_id} (tradeId {trade_id})"
            )));
        };
        let quantity_base = self.units.lots_to_base(lots);
        let liquidity = match exec_type {
            "M" => FillLiquidity::Passive,
            "T" => FillLiquidity::Aggressive,
            _ => FillLiquidity::Unknown,
        };
        order.live.execute_before_amend(
            cl_ord_id,
            Execution {
                id: trade_id.to_owned(),
                steps: lots,
                side,
                price,
                quantity: quantity_base,
                fee_quote,
                at,
                liquidity,
            },
            events,
        )?;
        self.seen_fills.insert(trade_id.to_owned());
        match self.units.kind() {
            MarketKind::Perp => {
                self.position_lots += match side {
                    Side::Buy => i128::from(lots),
                    Side::Sell => -i128::from(lots),
                };
            }
            MarketKind::Spot => {
                let delta = match side {
                    Side::Buy => quantity_base,
                    Side::Sell => -quantity_base,
                };
                // On spot buys, OKX deducts fee in base currency (`raw_fee < 0`).
                let base_fee = if fee_ccy == self.units.base() {
                    raw_fee
                } else {
                    0.0
                };
                self.base_balance += delta + base_fee;
            }
        }

        self.finish(cl_ord_id, at, events);
        Ok(())
    }
}

pub(crate) fn parse_side(text: &str) -> Option<Side> {
    match text {
        "buy" => Some(Side::Buy),
        "sell" => Some(Side::Sell),
        _ => None,
    }
}

pub(crate) fn parse_ms(value: &Value) -> Option<u64> {
    value
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| value.as_u64())
}

fn parse_positive_f64(text: &str, field: &str) -> Result<f64, ExecutionError> {
    text.trim()
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| fatal(format!("OKX invalid {field} {text:?}")))
}

pub(crate) fn fatal(message: String) -> ExecutionError {
    ExecutionError::new(message)
}
