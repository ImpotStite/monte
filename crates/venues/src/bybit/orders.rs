//! Bybit order state machine: queueing submits and cancels for the Trade WS,
//! applying Trade WS replies and Private WS `order` / `execution` updates, and
//! settling orders across reconnects.

mod updates;
use crate::recovery::live::{ClosedOrder, Completion, LiveLedger, LiveOrder, Recent};

use updates::{
    bybit_side, classify_cancel_code, classify_submit_code, is_order_not_found_code,
    parse_u64_field,
};
pub(crate) use updates::{
    coin_wallet_balance_str, linear_position_rows, non_empty_str, parse_coin_wallet_balance,
    parse_linear_position,
};

use super::Category;
use super::units::OrderUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FundingPayment, OrderEvent, RejectReason,
    SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

/// Maximum Trade WS frames waiting for a reply at once.
const MAX_IN_FLIGHT_REQUESTS: usize = 64;
/// Seen execution IDs kept for fill deduplication.
const MAX_SEEN_EXEC_IDS: usize = 10_000;

/// One Trade WS frame ready to send, plus the `internal_order_id`s it covers
/// so the session can time each request on write.
#[derive(Debug)]
pub(crate) struct OutboundFrame {
    pub(crate) text: String,
    pub(crate) internal_order_ids: Vec<InternalOrderId>,
}

/// Outcome of handling a Trade WS reply frame.
#[derive(Debug)]
pub(crate) enum TradeReplyOutcome {
    Events(Vec<VenueEvent>),
    /// Bybit WS Trade service is restarting (`retCode == 10019`): reconnect.
    Reconnect(String),
}

#[derive(Clone, Debug)]
struct QueuedSubmit {
    internal_order_id: InternalOrderId,
    order_link_id: String,
    side: Side,
    price_str: String,
    qty_str: String,
    time_in_force: &'static str,
}

#[derive(Clone, Debug)]
pub(super) struct QueuedCancel {
    pub(super) internal_order_id: InternalOrderId,
    pub(super) order_link_id: String,
    pub(super) order_id: Option<String>,
    /// True if this cancel was queued before the order was acknowledged on the
    /// private stream, so an unknown-order reject should retry once on ack.
    pub(super) sent_before_ack: bool,
}

#[derive(Clone, Debug)]
enum InFlightKind {
    Submit {
        internal_order_id: InternalOrderId,
    },
    Cancel {
        internal_order_id: InternalOrderId,
        sent_before_ack: bool,
    },
    SubmitBatch {
        internal_order_ids: Vec<InternalOrderId>,
    },
    CancelBatch {
        entries: Vec<(InternalOrderId, bool)>,
    },
}

#[derive(Clone, Debug)]
pub(super) struct TrackedOrder {
    pub(super) live: LiveOrder,
    pub(super) order_link_id: String,
    pub(super) created_ms: u64,
    /// Retry a cancel once the matching engine acknowledges placement.
    pub(super) retry_cancel_on_ack: bool,
    /// A successful REST cancel-all may have beaten an individual cancel.
    covered_by_cancel_all: bool,
}

pub(crate) struct BybitOrders {
    pub(super) ledger: LiveLedger,
    instrument: InstrumentId,
    pub(super) units: OrderUnits,
    /// Prefix for `orderLinkId` (`b<run_hex>-<seq>`), always <= 36 chars.
    run_prefix: String,
    next_link_seq: u64,
    next_req_seq: u64,
    pub(super) orders: HashMap<InternalOrderId, TrackedOrder>,
    pub(super) by_link_id: HashMap<String, InternalOrderId>,
    pub(super) by_order_id: HashMap<String, InternalOrderId>,
    /// Bounded history of closed `orderLinkId` / `orderId` strings so late
    /// duplicate Private WS order updates are ignored rather than fatal.
    recently_closed: Recent<String, ClosedOrder>,
    queued_submits: VecDeque<QueuedSubmit>,
    pub(super) queued_cancels: VecDeque<QueuedCancel>,
    in_flight: HashMap<String, InFlightKind>,
    seen_exec_ids: HashSet<String>,
    seen_exec_ring: VecDeque<String>,
    /// Initial linear position or spot base wallet balance at startup.
    initial_position: f64,
    /// Cumulative signed position delta from fills we have applied:
    /// - linear: `+qty` on Buy, `-qty` on Sell
    /// - spot: `+(qty - base_fee)` on Buy, `-(qty + base_fee)` on Sell (`base_fee`
    ///   is the fee charged in base coin, negative for a rebate)
    pub(super) position_delta: f64,
    /// Funding settled and not yet reported to the strategy.
    pub(super) funding: Vec<FundingPayment>,
}

impl BybitOrders {
    pub(crate) fn new(instrument: InstrumentId, units: OrderUnits, run_id: u64) -> Self {
        // Keep orderLinkId well under Bybit's 36-char limit:
        // "b" (1) + 12 hex chars + "-" (1) + up to 10 digits <= 24 chars.
        let run_prefix = format!("b{:012x}", run_id & 0xffff_ffff_ffff);
        Self {
            instrument,
            units,
            run_prefix,
            ledger: LiveLedger::default(),
            next_link_seq: 0,
            next_req_seq: 0,
            orders: HashMap::new(),
            by_link_id: HashMap::new(),
            by_order_id: HashMap::new(),
            recently_closed: Recent::default(),
            queued_submits: VecDeque::new(),
            queued_cancels: VecDeque::new(),
            in_flight: HashMap::new(),
            seen_exec_ids: HashSet::new(),
            seen_exec_ring: VecDeque::new(),
            initial_position: 0.0,
            position_delta: 0.0,
            funding: Vec::new(),
        }
    }

    pub(crate) fn units(&self) -> &OrderUnits {
        &self.units
    }

    pub(crate) fn set_initial_position(&mut self, position: f64) {
        self.initial_position = position;
    }

    pub(crate) fn expected_position(&self) -> f64 {
        self.initial_position + self.position_delta
    }

    pub(crate) fn take_funding(&mut self) -> Vec<FundingPayment> {
        std::mem::take(&mut self.funding)
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty()
    }

    pub(crate) fn oldest_open_ms(&self) -> Option<u64> {
        self.orders.values().map(|order| order.created_ms).min()
    }

    pub(crate) fn open_order_link_ids(&self) -> Vec<(InternalOrderId, String, Option<String>)> {
        self.orders
            .values()
            .map(|order| {
                (
                    order.live.id().clone(),
                    order.order_link_id.clone(),
                    order.live.venue().map(str::to_owned),
                )
            })
            .collect()
    }

    pub(super) fn record_exec_id(&mut self, exec_id: &str) -> bool {
        if !self.seen_exec_ids.insert(exec_id.to_owned()) {
            return false;
        }
        self.seen_exec_ring.push_back(exec_id.to_owned());
        while self.seen_exec_ring.len() > MAX_SEEN_EXEC_IDS {
            if let Some(old) = self.seen_exec_ring.pop_front() {
                self.seen_exec_ids.remove(&old);
            }
        }
        true
    }

    pub(super) fn close_order(&mut self, internal_order_id: &InternalOrderId) {
        let Some(order) = self.orders.remove(internal_order_id) else {
            return;
        };
        let closed = order.live.closure();
        self.ledger.retire(&order.live);
        // A full execution can acknowledge a submit and queue a cancel
        // retry in the same update, without a terminal order report.
        self.queued_cancels
            .retain(|cancel| &cancel.internal_order_id != internal_order_id);
        self.by_link_id.remove(&order.order_link_id);
        if let Some(oid) = order.live.venue() {
            self.by_order_id.remove(oid);
        }
        for key in [
            Some(order.order_link_id),
            order.live.venue().map(str::to_owned),
        ]
        .into_iter()
        .flatten()
        {
            self.recently_closed.remember(key, closed);
        }
    }

    pub(crate) fn clear_cancel_requested(&mut self, ids: &[InternalOrderId]) {
        for id in ids {
            if let Some(order) = self.orders.get_mut(id) {
                order.live.cancel_refused();
                order.retry_cancel_on_ack = false;
                order.covered_by_cancel_all = false;
            }
        }
    }

    pub(crate) fn is_queued(&self, internal_order_id: &InternalOrderId) -> bool {
        self.queued_submits
            .iter()
            .any(|item| &item.internal_order_id == internal_order_id)
            || self
                .queued_cancels
                .iter()
                .any(|item| &item.internal_order_id == internal_order_id)
    }

    /// Queue a submit, or reject it locally if it fails venue rules.
    pub(crate) fn queue_submit(
        &mut self,
        request: SubmitOrderRequest,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        if request.instrument != self.instrument {
            return vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: request.internal_order_id,
                reason: RejectReason::InvalidOrder(format!(
                    "order instrument {} does not match Bybit venue {}",
                    request.instrument, self.instrument
                )),
                transaction_hash: None,
            })];
        }
        if self.orders.contains_key(&request.internal_order_id) {
            return vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: request.internal_order_id,
                reason: RejectReason::InvalidOrder("duplicate internal_order_id".to_owned()),
                transaction_hash: None,
            })];
        }
        let time_in_force = match (request.order_type, request.time_in_force, request.post_only) {
            (OrderType::Limit, TimeInForce::Gtc, true) => "PostOnly",
            (OrderType::Limit, TimeInForce::Gtc, false) => "GTC",
            (OrderType::Limit, TimeInForce::Ioc, false) | (OrderType::Ioc, _, false) => "IOC",
            (OrderType::Limit, TimeInForce::Ioc, true) | (OrderType::Ioc, _, true) => {
                return vec![VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: request.internal_order_id,
                    reason: RejectReason::InvalidOrder(
                        "IOC order cannot be post_only on Bybit".to_owned(),
                    ),
                    transaction_hash: None,
                })];
            }
        };
        let (price_str, qty_str, steps) =
            match self.units.format_order(request.price, request.quantity) {
                Ok(formatted) => formatted,
                Err(reason) => {
                    return vec![VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: request.internal_order_id,
                        reason,
                        transaction_hash: None,
                    })];
                }
            };

        self.next_link_seq += 1;
        let order_link_id = format!("{}-{}", self.run_prefix, self.next_link_seq);
        self.by_link_id
            .insert(order_link_id.clone(), request.internal_order_id.clone());
        self.orders.insert(
            request.internal_order_id.clone(),
            TrackedOrder {
                live: LiveOrder::new(
                    request.internal_order_id.clone(),
                    request.side,
                    steps,
                    time_in_force == "IOC",
                    Completion::FullExecution,
                ),
                order_link_id: order_link_id.clone(),
                created_ms: super::signing::now_unix_ms(),
                retry_cancel_on_ack: false,
                covered_by_cancel_all: false,
            },
        );
        self.queued_submits.push_back(QueuedSubmit {
            internal_order_id: request.internal_order_id,
            order_link_id,
            side: request.side,
            price_str,
            qty_str,
            time_in_force,
        });
        Vec::new()
    }

    /// Queue a cancel, or answer it locally if the submit was not sent yet.
    pub(crate) fn queue_cancel(
        &mut self,
        request: CancelOrderRequest,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(&request.internal_order_id) else {
            return vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: request.internal_order_id,
                reason: RejectReason::OrderNotLive("unknown or closed order".to_owned()),
                transaction_hash: None,
            })];
        };
        order.live.cancel();
        order.covered_by_cancel_all = false;
        if order.live.queued() {
            // Placement has not left the process yet: drop it locally.
            self.queued_submits
                .retain(|item| item.internal_order_id != request.internal_order_id);
            self.close_order(&request.internal_order_id);
            return vec![VenueEvent::local(OrderEvent::CancelAccepted {
                timestamp: now,
                internal_order_id: request.internal_order_id,
                transaction_hash: None,
            })];
        }
        self.queued_cancels.push_back(QueuedCancel {
            internal_order_id: request.internal_order_id,
            order_link_id: order.order_link_id.clone(),
            order_id: order.live.venue().map(str::to_owned),
            sent_before_ack: !order.live.accepted(),
        });
        Vec::new()
    }

    /// Mark every open order covered by a graceful-shutdown `CancelAll`,
    /// cancelling any unsent queued submits locally right away.
    /// Returns `(local_events, remote_ids)` where `remote_ids` are the orders
    /// that require the remote REST `cancel-all` call.
    pub(crate) fn prepare_cancel_all(
        &mut self,
        requests: &[CancelOrderRequest],
        now: Timestamp,
    ) -> (Vec<VenueEvent>, Vec<InternalOrderId>) {
        let mut events = Vec::new();
        let mut local_closed = Vec::new();
        let mut remote_ids = Vec::new();
        let requested_ids: BTreeSet<&InternalOrderId> =
            requests.iter().map(|req| &req.internal_order_id).collect();
        for order in self.orders.values_mut() {
            if !requested_ids.contains(order.live.id()) {
                // A queued IOC has no shutdown cancel. Drop it before flush,
                // and leave sent IOCs to their own execution reports.
                if order.live.queued() {
                    local_closed.push(order.live.id().clone());
                    events.push(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: order.live.id().clone(),
                        reason: RejectReason::NotSent("Bybit shutdown before submit".to_owned()),
                        transaction_hash: None,
                    }));
                }
                continue;
            }
            order.live.cancel();
            if order.live.queued() {
                local_closed.push(order.live.id().clone());
                events.push(VenueEvent::local(OrderEvent::CancelAccepted {
                    timestamp: now,
                    internal_order_id: order.live.id().clone(),
                    transaction_hash: None,
                }));
            } else {
                if !order.live.accepted() {
                    // If REST cancel-all beats an in-flight Trade WS order.create,
                    // retry cancelling the order once New arrives.
                    order.retry_cancel_on_ack = true;
                }
                remote_ids.push(order.live.id().clone());
            }
        }
        for id in local_closed {
            self.close_order(&id);
        }
        // Drop any queued submits and individual cancels superseded by cancel-all.
        self.queued_submits.clear();
        self.queued_cancels
            .retain(|cancel| !requested_ids.contains(&cancel.internal_order_id));
        for id in requested_ids {
            if !self.orders.contains_key(id)
                && !events.iter().any(|e| e.event.internal_order_id() == id)
            {
                events.push(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now,
                    internal_order_id: (*id).clone(),
                    reason: RejectReason::OrderNotLive("unknown or closed order".to_owned()),
                    transaction_hash: None,
                }));
            }
        }
        (events, remote_ids)
    }

    /// The REST request covers the whole symbol, including individual
    /// cancels queued or in flight before the shutdown batch.
    pub(crate) fn confirm_cancel_all(&mut self) {
        for order in self.orders.values_mut() {
            if !order.live.queued() && order.live.cancel_pending() {
                order.covered_by_cancel_all = true;
            }
        }
    }

    /// Pop the next Trade WS frame (cancels first, then submits), batching
    /// queued items up to Bybit's per-category limit.
    pub(crate) fn next_outbound_frame(&mut self, now_ms: u64) -> Option<OutboundFrame> {
        if self.in_flight.len() >= MAX_IN_FLIGHT_REQUESTS {
            return None;
        }
        let max_batch = self.units.max_batch_size();
        if !self.queued_cancels.is_empty() {
            let mut batch = Vec::with_capacity(self.queued_cancels.len().min(max_batch));
            while batch.len() < max_batch {
                let Some(item) = self.queued_cancels.pop_front() else {
                    break;
                };
                batch.push(item);
            }
            return Some(self.build_cancel_frame(batch, now_ms));
        }
        if !self.queued_submits.is_empty() {
            let mut batch = Vec::with_capacity(self.queued_submits.len().min(max_batch));
            while batch.len() < max_batch {
                let Some(item) = self.queued_submits.pop_front() else {
                    break;
                };
                if let Some(order) = self.orders.get_mut(&item.internal_order_id) {
                    self.ledger.sent(&mut order.live);
                }
                batch.push(item);
            }
            return Some(self.build_submit_frame(batch, now_ms));
        }
        None
    }

    fn next_req_id(&mut self) -> String {
        self.next_req_seq += 1;
        format!("r{}-{}", self.run_prefix, self.next_req_seq)
    }

    fn build_submit_frame(&mut self, batch: Vec<QueuedSubmit>, now_ms: u64) -> OutboundFrame {
        let req_id = self.next_req_id();
        let header = json!({
            "X-BAPI-TIMESTAMP": now_ms.to_string(),
            "X-BAPI-RECV-WINDOW": super::signing::DEFAULT_RECV_WINDOW_MS.to_string(),
        });
        let internal_order_ids: Vec<InternalOrderId> = batch
            .iter()
            .map(|item| item.internal_order_id.clone())
            .collect();
        let text = if batch.len() == 1 {
            let item = &batch[0];
            let arg = self.submit_arg(item, true);
            self.in_flight.insert(
                req_id.clone(),
                InFlightKind::Submit {
                    internal_order_id: item.internal_order_id.clone(),
                },
            );
            json!({
                "reqId": req_id,
                "header": header,
                "op": "order.create",
                "args": [arg],
            })
            .to_string()
        } else {
            let requests: Vec<Value> = batch
                .iter()
                .map(|item| self.submit_arg(item, false))
                .collect();
            self.in_flight.insert(
                req_id.clone(),
                InFlightKind::SubmitBatch {
                    internal_order_ids: internal_order_ids.clone(),
                },
            );
            json!({
                "reqId": req_id,
                "header": header,
                "op": "order.create-batch",
                "args": [{
                    "category": self.units.category.as_str(),
                    "request": requests,
                }],
            })
            .to_string()
        };
        OutboundFrame {
            text,
            internal_order_ids,
        }
    }

    fn submit_arg(&self, item: &QueuedSubmit, include_category: bool) -> Value {
        let mut obj = serde_json::Map::new();
        if include_category {
            obj.insert(
                "category".to_owned(),
                Value::String(self.units.category.as_str().to_owned()),
            );
        }
        obj.insert(
            "symbol".to_owned(),
            Value::String(self.units.symbol.clone()),
        );
        obj.insert(
            "side".to_owned(),
            Value::String(bybit_side(item.side).to_owned()),
        );
        obj.insert("orderType".to_owned(), Value::String("Limit".to_owned()));
        obj.insert("qty".to_owned(), Value::String(item.qty_str.clone()));
        obj.insert("price".to_owned(), Value::String(item.price_str.clone()));
        obj.insert(
            "timeInForce".to_owned(),
            Value::String(item.time_in_force.to_owned()),
        );
        obj.insert(
            "orderLinkId".to_owned(),
            Value::String(item.order_link_id.clone()),
        );
        match self.units.category {
            Category::Spot => {
                obj.insert("isLeverage".to_owned(), Value::from(0));
            }
            Category::Linear => {
                obj.insert("positionIdx".to_owned(), Value::from(0));
            }
        }
        Value::Object(obj)
    }

    fn build_cancel_frame(&mut self, batch: Vec<QueuedCancel>, now_ms: u64) -> OutboundFrame {
        let req_id = self.next_req_id();
        let header = json!({
            "X-BAPI-TIMESTAMP": now_ms.to_string(),
            "X-BAPI-RECV-WINDOW": super::signing::DEFAULT_RECV_WINDOW_MS.to_string(),
        });
        let internal_order_ids: Vec<InternalOrderId> = batch
            .iter()
            .map(|item| item.internal_order_id.clone())
            .collect();
        let text = if batch.len() == 1 {
            let item = &batch[0];
            let arg = self.cancel_arg(item, true);
            self.in_flight.insert(
                req_id.clone(),
                InFlightKind::Cancel {
                    internal_order_id: item.internal_order_id.clone(),
                    sent_before_ack: item.sent_before_ack,
                },
            );
            json!({
                "reqId": req_id,
                "header": header,
                "op": "order.cancel",
                "args": [arg],
            })
            .to_string()
        } else {
            let requests: Vec<Value> = batch
                .iter()
                .map(|item| self.cancel_arg(item, false))
                .collect();
            let entries = batch
                .iter()
                .map(|item| (item.internal_order_id.clone(), item.sent_before_ack))
                .collect();
            self.in_flight
                .insert(req_id.clone(), InFlightKind::CancelBatch { entries });
            json!({
                "reqId": req_id,
                "header": header,
                "op": "order.cancel-batch",
                "args": [{
                    "category": self.units.category.as_str(),
                    "request": requests,
                }],
            })
            .to_string()
        };
        OutboundFrame {
            text,
            internal_order_ids,
        }
    }

    fn cancel_arg(&self, item: &QueuedCancel, include_category: bool) -> Value {
        let mut obj = serde_json::Map::new();
        if include_category {
            obj.insert(
                "category".to_owned(),
                Value::String(self.units.category.as_str().to_owned()),
            );
        }
        obj.insert(
            "symbol".to_owned(),
            Value::String(self.units.symbol.clone()),
        );
        if let Some(order_id) = &item.order_id {
            obj.insert("orderId".to_owned(), Value::String(order_id.clone()));
        } else {
            obj.insert(
                "orderLinkId".to_owned(),
                Value::String(item.order_link_id.clone()),
            );
        }
        Value::Object(obj)
    }

    /// Reject all unsent queued submits/cancels (e.g. on disconnect).
    pub(crate) fn reject_queued(&mut self, reason: &str, now: Timestamp) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        while let Some(item) = self.queued_submits.pop_front() {
            self.close_order(&item.internal_order_id);
            events.push(VenueEvent::local(OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: item.internal_order_id,
                reason: RejectReason::NotSent(reason.to_owned()),
                transaction_hash: None,
            }));
        }
        while let Some(item) = self.queued_cancels.pop_front() {
            if let Some(order) = self.orders.get_mut(&item.internal_order_id) {
                order.live.cancel_refused();
                order.retry_cancel_on_ack = false;
                order.covered_by_cancel_all = false;
            }
            events.push(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: item.internal_order_id,
                reason: RejectReason::NotSent(reason.to_owned()),
                transaction_hash: None,
            }));
        }
        self.in_flight.clear();
        events
    }

    /// Handle a Trade WS JSON message (`order.create`, `order.cancel`, batches, `pong`).
    pub(crate) fn on_trade_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<TradeReplyOutcome, ExecutionError> {
        let op = message["op"].as_str().unwrap_or("");
        if op == "pong" || op == "ping" || op == "auth" {
            return Ok(TradeReplyOutcome::Events(Vec::new()));
        }
        let ret_code = message["retCode"].as_i64().unwrap_or(-1);
        let ret_msg = message["retMsg"].as_str().unwrap_or("");
        if is_ambiguous_trade_code(ret_code) {
            // 10000 (server timeout), 10016 (internal error / restarting),
            // 10019 (restarting), or a missing retCode (-1) do not guarantee
            // an order was not placed. Keep tracked orders open and reconcile
            // via recovery.
            return Ok(TradeReplyOutcome::Reconnect(format!(
                "Bybit WS Trade ambiguous reply ({ret_code}): {ret_msg}"
            )));
        }
        let Some(req_id) = message["reqId"].as_str() else {
            return Ok(TradeReplyOutcome::Events(Vec::new()));
        };
        let Some(kind) = self.in_flight.remove(req_id) else {
            return Ok(TradeReplyOutcome::Events(Vec::new()));
        };
        let stamp = Stamp::from_ms(parse_u64_field(&message["header"]["Timenow"]), now);

        let mut events = Vec::new();
        match kind {
            InFlightKind::Submit { internal_order_id } => {
                if ret_code == 0 {
                    if let Some(order_id) = non_empty_str(&message["data"]["orderId"]) {
                        self.bind_order_id(&internal_order_id, order_id)?;
                    }
                    // Do not emit Accepted yet: Bybit's WS Trade ack is
                    // asynchronous, and a PostOnly order that crosses gets
                    // retCode=0 here followed by Rejected on the order stream.
                } else {
                    self.reject_submit(
                        &internal_order_id,
                        classify_submit_code(ret_code, ret_msg),
                        stamp,
                        &mut events,
                    )?;
                }
            }
            InFlightKind::Cancel {
                internal_order_id,
                sent_before_ack,
            } => {
                if ret_code != 0 {
                    self.handle_cancel_error(
                        &internal_order_id,
                        sent_before_ack,
                        ret_code,
                        ret_msg,
                        stamp,
                        &mut events,
                    );
                }
            }
            InFlightKind::SubmitBatch { internal_order_ids } => {
                if ret_code != 0 {
                    let reason = classify_submit_code(ret_code, ret_msg);
                    for id in internal_order_ids {
                        self.reject_submit(&id, reason.clone(), stamp, &mut events)?;
                    }
                } else {
                    let data_list = message["data"]["list"].as_array();
                    let ext_list = message["retExtInfo"]["list"].as_array();
                    let statuses: Vec<(i64, &str)> = (0..internal_order_ids.len())
                        .map(|idx| {
                            let code = ext_list
                                .and_then(|list| list.get(idx))
                                .and_then(|entry| entry["code"].as_i64())
                                .unwrap_or(-1);
                            let msg = ext_list
                                .and_then(|list| list.get(idx))
                                .and_then(|entry| entry["msg"].as_str())
                                .unwrap_or("missing batch status");
                            (code, msg)
                        })
                        .collect();
                    if let Some(&(code, msg)) = statuses
                        .iter()
                        .find(|&&(code, _)| is_ambiguous_trade_code(code))
                    {
                        return Ok(TradeReplyOutcome::Reconnect(format!(
                            "Bybit WS Trade batch submit ambiguous entry ({code}): {msg}"
                        )));
                    }
                    for (idx, (id, (code, msg))) in
                        internal_order_ids.iter().zip(statuses).enumerate()
                    {
                        if code == 0 {
                            if let Some(order_id) = data_list
                                .and_then(|list| list.get(idx))
                                .and_then(|entry| non_empty_str(&entry["orderId"]))
                            {
                                self.bind_order_id(id, order_id)?;
                            }
                        } else {
                            self.reject_submit(
                                id,
                                classify_submit_code(code, msg),
                                stamp,
                                &mut events,
                            )?;
                        }
                    }
                }
            }
            InFlightKind::CancelBatch { entries } => {
                if ret_code != 0 {
                    for (id, sent_before_ack) in entries {
                        self.handle_cancel_error(
                            &id,
                            sent_before_ack,
                            ret_code,
                            ret_msg,
                            stamp,
                            &mut events,
                        );
                    }
                } else {
                    let ext_list = message["retExtInfo"]["list"].as_array();
                    let statuses: Vec<(i64, &str)> = (0..entries.len())
                        .map(|idx| {
                            let code = ext_list
                                .and_then(|list| list.get(idx))
                                .and_then(|entry| entry["code"].as_i64())
                                .unwrap_or(-1);
                            let msg = ext_list
                                .and_then(|list| list.get(idx))
                                .and_then(|entry| entry["msg"].as_str())
                                .unwrap_or("missing batch status");
                            (code, msg)
                        })
                        .collect();
                    if let Some(&(code, msg)) = statuses
                        .iter()
                        .find(|&&(code, _)| is_ambiguous_trade_code(code))
                    {
                        return Ok(TradeReplyOutcome::Reconnect(format!(
                            "Bybit WS Trade batch cancel ambiguous entry ({code}): {msg}"
                        )));
                    }
                    for ((id, sent_before_ack), (code, msg)) in entries.into_iter().zip(statuses) {
                        if code != 0 {
                            self.handle_cancel_error(
                                &id,
                                sent_before_ack,
                                code,
                                msg,
                                stamp,
                                &mut events,
                            );
                        }
                    }
                }
            }
        }
        Ok(TradeReplyOutcome::Events(events))
    }

    pub(super) fn bind_order_id(
        &mut self,
        id: &InternalOrderId,
        venue: &str,
    ) -> Result<(), ExecutionError> {
        if let Some(order) = self.orders.get_mut(id) {
            if self.by_order_id.get(venue).is_some_and(|other| other != id) {
                return Err(ExecutionError::new("ambiguous Bybit order ID"));
            }
            order.live.bind(venue)?;
            self.by_order_id
                .entry(venue.to_owned())
                .or_insert_with(|| id.clone());
        }
        Ok(())
    }

    fn reject_submit(
        &mut self,
        id: &InternalOrderId,
        reason: RejectReason,
        stamp: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if let Some(order) = self.orders.get_mut(id)
            && !order.live.accepted()
        {
            order.live.reject(reason, stamp, events)?;
            self.close_order(id);
        }
        Ok(())
    }

    fn handle_cancel_error(
        &mut self,
        internal_order_id: &InternalOrderId,
        sent_before_ack: bool,
        code: i64,
        msg: &str,
        stamp: Stamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(internal_order_id) else {
            return;
        };
        // The private report already settled the order. Missing executions
        // delay its terminal event, but a late cancel error cannot undo it.
        if order.live.ending() {
            return;
        }
        if !sent_before_ack && order.covered_by_cancel_all && is_order_not_found_code(code) {
            // The private cancellation report can trail the targeted retry.
            return;
        }
        if sent_before_ack && is_order_not_found_code(code) {
            // The cancel raced ahead of the placement on the matching engine.
            if !order.live.accepted() {
                order.retry_cancel_on_ack = true;
            } else {
                // Private WS already delivered New before this Trade WS reply:
                // re-queue immediately with orderId now that it is known.
                self.queued_cancels.push_back(QueuedCancel {
                    internal_order_id: internal_order_id.clone(),
                    order_link_id: order.order_link_id.clone(),
                    order_id: order.live.venue().map(str::to_owned),
                    sent_before_ack: false,
                });
            }
            return;
        }
        order.live.cancel_refused();
        order.retry_cancel_on_ack = false;
        order.covered_by_cancel_all = false;
        // An accepted order the venue no longer has usually just filled. Wait
        // for the private stream to say how it ended.
        let reason = match classify_cancel_code(code, msg) {
            RejectReason::OrderNotLive(_) if order.live.accepted() => {
                RejectReason::OrderAlreadyFilled
            }
            reason => reason,
        };
        events.push(stamp.event(OrderEvent::CancelRejected {
            timestamp: stamp.timestamp(),
            internal_order_id: internal_order_id.clone(),
            reason,
            transaction_hash: None,
        }));
    }
}

/// Trade WS codes where the server does not guarantee the request was not
/// executed: missing status (`-1`), `10000` (server timeout), `10016`
/// (internal server error / service restarting), or `10019` (service restarting).
fn is_ambiguous_trade_code(code: i64) -> bool {
    code < 0 || matches!(code, 10000 | 10016 | 10019)
}
