//! Shared Kraken order state. Spot uses short client IDs and quote fees.
//! Futures uses UUIDv4 client IDs and the execution and reply rules in
//! `futures`. Both can cancel by client ID before placement acknowledgment.

pub(crate) mod futures;
use super::rest::{RestOrderInfo, RestTrade};
use super::units::{OrderUnits, json_number};
use crate::recovery::live::{ClosedOrder, Completion, Execution, LiveLedger, LiveOrder, Recent};
use crate::worker::{Stamp, VenueEvent};
use chrono::DateTime;
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

/// Requests awaiting a WebSocket reply at once.
pub(crate) const MAX_REQUESTS_IN_FLIGHT: usize = 64;
/// Kraken WS v2 `cancel_order` accepts at most 50 order IDs per request.
const MAX_CANCELS_PER_REQUEST: usize = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CancelState {
    None,
    /// Refused as sent ahead of its unacknowledged placement: sent again at ack.
    Deferred,
    /// Waiting for the next flush.
    Queued,
    Sent,
}

#[derive(Debug)]
struct Order {
    live: LiveOrder,
    cl_ord_id: String,
    tif: TimeInForce,
    post_only: bool,
    price_text: String,
    submitted_unix_secs: u64,
    cancel: CancelState,
    cancel_early: bool,
}

impl Order {
    fn retry_deferred_cancel(&mut self, queued: &mut Vec<String>) {
        if self.cancel == CancelState::Deferred {
            self.cancel = CancelState::Queued;
            queued.push(self.cl_ord_id.clone());
        }
    }
}

#[derive(Debug)]
struct InFlight {
    action: RequestAction,
    deadline: Option<tokio::time::Instant>,
}

#[derive(Debug)]
enum RequestAction {
    Place(String),
    Cancel(String),
}

/// One serialized WebSocket v2 request and the strategy requests it carries.
#[derive(Debug)]
pub(crate) struct WsRequest {
    pub(crate) text: String,
    pub(crate) requests: Vec<InternalOrderId>,
}

/// Outcome of queueing a cancel request.
#[derive(Debug, PartialEq)]
pub(crate) enum CancelAction {
    Queued,
    Deferred,
    CancelledLocally,
    Refused(RejectReason),
}

/// Common order reply fields on Spot and Unified WebSocket v2.
pub(crate) struct Reply<'a> {
    pub(crate) req_id: Option<u64>,
    pub(crate) time_in: Option<&'a str>,
    pub(crate) success: bool,
    pub(crate) order_id: Option<&'a str>,
    pub(crate) error: Option<&'a str>,
}

impl<'a> From<&'a Value> for Reply<'a> {
    fn from(message: &'a Value) -> Self {
        Self {
            req_id: message["req_id"].as_u64(),
            time_in: message["time_in"].as_str(),
            success: message["success"].as_bool().unwrap_or(false),
            order_id: message["result"]["order_id"].as_str(),
            error: message["error"].as_str(),
        }
    }
}

pub(crate) struct KrakenOrders {
    instrument: InstrumentId,
    units: OrderUnits,
    session: u64,
    next_sequence: u64,
    next_req_id: u64,
    pub(super) ledger: LiveLedger,
    orders: HashMap<String, Order>,
    by_internal_id: HashMap<InternalOrderId, String>,
    by_order_id: HashMap<String, String>,
    closed_clients: Recent<String, ClosedOrder>,
    closed_venues: Recent<String, ClosedOrder>,
    queued_places: Vec<String>,
    queued_cancels: Vec<String>,
    in_flight: std::collections::BTreeMap<u64, InFlight>,
    /// `exec_id` values already counted so fills are never double-counted.
    seen_fills: HashSet<String>,
    /// Trade events whose `order_id` is not yet mapped while a placement is in flight.
    pending_derivatives: std::collections::VecDeque<futures::PendingExecution>,
    parked_fills: Vec<Value>,
    /// Expected spot base balance in lots: startup balance + net fill delta.
    base_balance_lots: i128,
}

impl KrakenOrders {
    pub(crate) fn new(instrument: InstrumentId, units: OrderUnits, now: Timestamp) -> Self {
        Self {
            instrument,
            units,
            session: now,
            next_sequence: 1,
            next_req_id: 1,
            ledger: LiveLedger::default(),
            orders: HashMap::new(),
            by_internal_id: HashMap::new(),
            by_order_id: HashMap::new(),
            closed_clients: Recent::default(),
            closed_venues: Recent::default(),
            queued_places: Vec::new(),
            queued_cancels: Vec::new(),
            in_flight: Default::default(),
            seen_fills: HashSet::new(),
            pending_derivatives: Default::default(),
            parked_fills: Vec::new(),
            base_balance_lots: 0,
        }
    }

    pub(crate) fn units(&self) -> &OrderUnits {
        &self.units
    }

    pub(crate) fn set_base_balance_lots(&mut self, lots: i128) {
        self.base_balance_lots = lots;
    }

    pub(crate) fn base_balance_lots(&self) -> i128 {
        self.base_balance_lots
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        !self.orders.is_empty()
    }

    /// Oldest open order's submission time in Unix seconds, for bounding
    /// `TradesHistory` during recovery.
    pub(crate) fn oldest_open_unix_secs(&self) -> Option<u64> {
        self.orders.values().map(|o| o.submitted_unix_secs).min()
    }

    pub(crate) fn is_queued(&self, internal_order_id: &InternalOrderId) -> bool {
        let Some(cl_ord_id) = self.by_internal_id.get(internal_order_id) else {
            return false;
        };
        self.queued_places.iter().any(|id| id == cl_ord_id)
            || self.queued_cancels.iter().any(|id| id == cl_ord_id)
    }

    pub(crate) fn next_req_id(&mut self) -> u64 {
        let id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1).max(1);
        id
    }

    fn track_request(&mut self, req_id: u64, action: RequestAction) {
        let deadline = self
            .derivatives()
            .then(|| tokio::time::Instant::now() + std::time::Duration::from_secs(10));
        self.in_flight.insert(req_id, InFlight { action, deadline });
    }

    pub(crate) fn reply_deadline(&self) -> Option<tokio::time::Instant> {
        self.in_flight
            .first_key_value()
            .and_then(|(_, request)| request.deadline)
    }

    fn derivatives(&self) -> bool {
        monte_core::is_perp_instrument(self.instrument.as_str())
    }

    fn next_cl_ord_id(&mut self) -> String {
        if self.derivatives() {
            return futures::client_id();
        }
        let seq = self.next_sequence;
        self.next_sequence = self.next_sequence.wrapping_add(1);
        let raw: u128 = (u128::from(self.session) << 64) | u128::from(seq);
        format!("{raw:032x}")
    }

    /// Validate and queue a submit request. Refuses invalid instrument, order
    /// type, price, size, or minimums locally.
    pub(crate) fn queue_submit(
        &mut self,
        request: SubmitOrderRequest,
        now_unix_secs: u64,
    ) -> Result<(), RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "Kraken venue trades {}, not {}",
                self.instrument, request.instrument
            )));
        }
        if request.order_type != OrderType::Limit && request.time_in_force != TimeInForce::Ioc {
            return Err(RejectReason::InvalidOrder(format!(
                "Kraken adapter supports limit orders only, got {:?}",
                request.order_type
            )));
        }
        if request.post_only && request.time_in_force == TimeInForce::Ioc {
            return Err(RejectReason::InvalidOrder(
                "Kraken does not allow post_only with IOC".to_owned(),
            ));
        }
        if !matches!(request.time_in_force, TimeInForce::Gtc | TimeInForce::Ioc) {
            return Err(RejectReason::InvalidOrder(format!(
                "unsupported time_in_force {:?}",
                request.time_in_force
            )));
        }
        if self.by_internal_id.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal_order_id {}",
                request.internal_order_id
            )));
        }
        let price_text = self.units.format_price(request.price)?;
        let quantity = self.units.quantity_to_lots(request.quantity)?;
        self.units.check_minimums(quantity, request.price)?;
        if self.derivatives() && request.quantity * request.price > 20_000_000.0 {
            return Err(RejectReason::InvalidSize(
                "Kraken Futures order exceeds 20 million USD".into(),
            ));
        }

        let cl_ord_id = self.next_cl_ord_id();
        self.by_internal_id
            .insert(request.internal_order_id.clone(), cl_ord_id.clone());
        self.orders.insert(
            cl_ord_id.clone(),
            Order {
                live: LiveOrder::new(
                    request.internal_order_id,
                    request.side,
                    quantity,
                    request.time_in_force == TimeInForce::Ioc,
                    Completion::FullExecution,
                ),
                cl_ord_id: cl_ord_id.clone(),
                tif: request.time_in_force,
                post_only: request.post_only,
                price_text,
                submitted_unix_secs: now_unix_secs,
                cancel: CancelState::None,
                cancel_early: false,
            },
        );
        self.queued_places.push(cl_ord_id);
        Ok(())
    }

    /// Queue a cancel for `request.internal_order_id`. If the placement has not
    /// been sent yet, removes the order locally without sending anything.
    pub(crate) fn queue_cancel(&mut self, request: CancelOrderRequest) -> CancelAction {
        let Some(cl_ord_id) = self.by_internal_id.get(&request.internal_order_id).cloned() else {
            return CancelAction::Refused(RejectReason::OrderNotLive(format!(
                "order {} is not open on Kraken",
                request.internal_order_id
            )));
        };
        let Some(order) = self.orders.get_mut(&cl_ord_id) else {
            return CancelAction::Refused(RejectReason::OrderNotLive(format!(
                "order {} is not open on Kraken",
                request.internal_order_id
            )));
        };
        if order.live.queued() {
            self.queued_places.retain(|id| id != &cl_ord_id);
            self.remove_order(&cl_ord_id);
            return CancelAction::CancelledLocally;
        }
        match order.cancel {
            CancelState::Sent | CancelState::Queued | CancelState::Deferred => {
                CancelAction::Deferred
            }
            CancelState::None => {
                order.live.cancel();
                order.cancel = CancelState::Queued;
                self.queued_cancels.push(cl_ord_id);
                CancelAction::Queued
            }
        }
    }

    /// Drain queued cancels (one `cl_ord_id` per `cancel_order` request so
    /// `req_id` unambiguously identifies the order even on error replies
    /// without a `result` object) and places into serialized WebSocket v2
    /// frames, respecting [`MAX_REQUESTS_IN_FLIGHT`].
    pub(crate) fn next_requests(&mut self, token: &str) -> Vec<WsRequest> {
        self.request_batch(token, MAX_REQUESTS_IN_FLIGHT)
    }

    pub(super) fn request_batch(&mut self, token: &str, limit: usize) -> Vec<WsRequest> {
        let derivatives = self.derivatives();
        let mut out = Vec::new();
        while out.len() < limit
            && !self.queued_cancels.is_empty()
            && self.in_flight.len() < MAX_REQUESTS_IN_FLIGHT
        {
            let cl_ord_id = self.queued_cancels.remove(0);
            let Some(order) = self.orders.get_mut(&cl_ord_id) else {
                continue;
            };
            order.cancel = CancelState::Sent;
            order.cancel_early = !order.live.accepted();
            let internal_id = order.live.id().clone();
            let req_id = self.next_req_id();
            let text = if derivatives {
                futures::cancel(req_id, std::slice::from_ref(&cl_ord_id), token)
            } else {
                json!({
                    "method": "cancel_order",
                    "params": {
                        "cl_ord_id": [&cl_ord_id],
                        "token": token,
                    },
                    "req_id": req_id,
                })
                .to_string()
            };
            self.track_request(req_id, RequestAction::Cancel(cl_ord_id));
            out.push(WsRequest {
                text,
                requests: vec![internal_id],
            });
        }

        while out.len() < limit
            && !self.queued_places.is_empty()
            && self.in_flight.len() < MAX_REQUESTS_IN_FLIGHT
        {
            let cl_ord_id = self.queued_places.remove(0);
            let Some(order) = self.orders.get_mut(&cl_ord_id) else {
                continue;
            };
            self.ledger.sent(&mut order.live);
            let internal_id = order.live.id().clone();
            if derivatives {
                let req_id = self.next_req_id();
                let text = futures::submit(req_id, &self.orders[&cl_ord_id], &self.units, token);
                self.track_request(req_id, RequestAction::Place(cl_ord_id));
                out.push(WsRequest {
                    text,
                    requests: vec![internal_id],
                });
                continue;
            }
            let side = match order.live.side() {
                Side::Buy => "buy",
                Side::Sell => "sell",
            };
            let tif = match order.tif {
                TimeInForce::Gtc => "gtc",
                TimeInForce::Ioc => "ioc",
            };
            let qty_str = self.units.format_lots(order.live.quantity());
            let price_num = json_number(&order.price_text);
            let qty_num = json_number(&qty_str);
            let post_only = order.post_only;
            let symbol = self.units.pair.clone();
            let req_id = self.next_req_id();
            let payload = json!({
                "method": "add_order",
                "params": {
                    "order_type": "limit",
                    "side": side,
                    "order_qty": qty_num,
                    "symbol": symbol,
                    "limit_price": price_num,
                    "time_in_force": tif,
                    "post_only": post_only,
                    "fee_preference": "quote",
                    "cl_ord_id": cl_ord_id,
                    "token": token,
                },
                "req_id": req_id,
            });
            self.track_request(req_id, RequestAction::Place(cl_ord_id));
            out.push(WsRequest {
                text: payload.to_string(),
                requests: vec![internal_id],
            });
        }

        out
    }

    /// Build `cancel_order` messages (chunked to 50 IDs each) for every
    /// currently open sent order (used during fatal/shutdown cleanup).
    pub(crate) fn cancel_all_open_requests(&mut self, token: &str) -> Vec<String> {
        let cl_ord_ids: Vec<String> = self
            .orders
            .values()
            .filter(|order| !order.live.queued())
            .map(|order| order.cl_ord_id.clone())
            .collect();
        cl_ord_ids
            .chunks(MAX_CANCELS_PER_REQUEST)
            .map(|chunk| {
                let req_id = self.next_req_id();
                if self.derivatives() {
                    return futures::cancel(req_id, chunk, token);
                }
                json!({
                    "method": "cancel_order",
                    "params": {
                        "cl_ord_id": chunk,
                        "token": token,
                    },
                    "req_id": req_id,
                })
                .to_string()
            })
            .collect()
    }

    /// Process one WebSocket v2 message from Kraken.
    pub(crate) fn on_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if let Some(channel) = message["channel"].as_str() {
            return match channel {
                "executions" => self.on_executions(message, now),
                "heartbeat" | "status" => Ok(Vec::new()),
                _ => Ok(Vec::new()),
            };
        }
        if let Some(method) = message["method"].as_str() {
            return match method {
                "add_order" => self.on_add_order_reply(message.into(), now),
                "cancel_order" => self.on_cancel_order_reply(message.into(), now),
                "pong" | "subscribe" | "unsubscribe" => Ok(Vec::new()),
                _ => Ok(Vec::new()),
            };
        }
        Ok(Vec::new())
    }

    pub(crate) fn on_add_order_reply(
        &mut self,
        message: Reply<'_>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(req_id) = message.req_id else {
            return Ok(Vec::new());
        };
        let Some(RequestAction::Place(cl_ord_id)) =
            self.in_flight.remove(&req_id).map(|r| r.action)
        else {
            return Ok(Vec::new());
        };
        let stamp = parse_stamp(message.time_in, now);
        let success = message.success;
        if success {
            let order_id = message.order_id.ok_or_else(|| {
                ExecutionError::new(format!(
                    "Kraken add_order reply succeeded without order_id for request {req_id}"
                ))
            })?;
            let mut events = self.accept_order(&cl_ord_id, order_id, stamp)?;
            events.extend(self.drain_parked_fills(now)?);
            Ok(events)
        } else {
            let error = message.error.unwrap_or("Kraken add_order rejected");
            let mut events = if self.derivatives() && futures::is_unfilled_ioc(error) {
                let Some(order) = self.orders.get_mut(&cl_ord_id) else {
                    return self.drain_parked_fills(now);
                };
                if order.live.accepted() {
                    return Err(ExecutionError::new(
                        "Kraken reported an unfilled IOC after acceptance",
                    ));
                }
                // An unmatched IOC expires without a resting acknowledgment.
                let mut events = vec![];
                order.live.cancel_refused();
                order
                    .live
                    .report(&cl_ord_id, 0, Some(stamp), None, &mut events)?;
                self.remove_order(&cl_ord_id);
                events
            } else {
                let reason = if self.derivatives() {
                    futures::rejection(error)
                } else {
                    classify_submit_error(error)
                };
                self.reject_order(&cl_ord_id, reason, stamp)?
            };
            events.extend(self.drain_parked_fills(now)?);
            Ok(events)
        }
    }

    pub(crate) fn on_cancel_order_reply(
        &mut self,
        message: Reply<'_>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(req_id) = message.req_id else {
            return Ok(Vec::new());
        };
        let Some(RequestAction::Cancel(cl_ord_id)) =
            self.in_flight.remove(&req_id).map(|r| r.action)
        else {
            return Ok(Vec::new());
        };
        if message.success {
            return Ok(Vec::new());
        }
        let error = message.error.unwrap_or("Kraken cancel_order rejected");
        let reason = if self.derivatives() {
            futures::rejection(error)
        } else {
            classify_cancel_error(error)
        };
        let stamp = parse_stamp(message.time_in, now);
        let Some(order) = self.orders.get_mut(&cl_ord_id) else {
            return Ok(Vec::new());
        };
        if matches!(reason, RejectReason::OrderNotLive(_)) && order.cancel_early {
            order.cancel_early = false;
            if !order.live.accepted() {
                order.cancel = CancelState::Deferred;
            } else {
                // Ack arrived before the early cancel's Unknown order reply;
                // retry immediately now that Kraken holds the order.
                order.cancel = CancelState::Queued;
                self.queued_cancels.push(cl_ord_id);
            }
            return Ok(Vec::new());
        }
        order.live.cancel_refused();
        order.cancel = CancelState::None;
        order.cancel_early = false;
        Ok(vec![stamp.event(OrderEvent::CancelRejected {
            timestamp: stamp.timestamp(),
            internal_order_id: order.live.id().clone(),
            reason,
            transaction_hash: None,
        })])
    }

    fn on_executions(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(items) = message["data"].as_array() else {
            return Ok(Vec::new());
        };
        let mut events = Vec::new();
        for item in items {
            events.extend(self.on_execution_item(item, now)?);
        }
        Ok(events)
    }

    fn on_execution_item(
        &mut self,
        item: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if item["liquidated"].as_bool() == Some(true) {
            return Err(ExecutionError::new(format!(
                "Kraken reported a liquidation event: {item}"
            )));
        }
        let exec_type = item["exec_type"].as_str().unwrap_or("");
        let stamp = parse_stamp(item["timestamp"].as_str(), now);
        let order_id = item["order_id"].as_str();
        let cl_ord_id = item["cl_ord_id"].as_str();
        let symbol = item["symbol"].as_str();

        if let Some(closed) = cl_ord_id
            .and_then(|id| self.closed_clients.get(id))
            .or_else(|| order_id.and_then(|id| self.closed_venues.get(id)))
        {
            match exec_type {
                "new" | "pending_new" => closed.check(true, self.parse_cum_lots(item)?, stamp)?,
                "filled" | "canceled" | "expired" => {
                    closed.check(false, self.parse_cum_lots(item)?, stamp)?
                }
                "trade" => {
                    let id = execution_id(item)?;
                    if !self.seen_fills.contains(&id) {
                        return Err(ExecutionError::new("new Kraken trade for closed order"));
                    }
                }
                _ => {}
            }
            return Ok(vec![]);
        }

        // Find matching tracked order by cl_ord_id or order_id.
        let tracked = cl_ord_id
            .filter(|cid| self.orders.contains_key(*cid))
            .map(str::to_owned)
            .or_else(|| order_id.and_then(|oid| self.by_order_id.get(oid).cloned()));

        match exec_type {
            "pending_new" => {
                if let (Some(cid), Some(oid)) = (tracked, order_id) {
                    self.bind_order_id(&cid, oid)?;
                }
                Ok(Vec::new())
            }
            "new" => {
                if let Some(cid) = tracked {
                    let oid = order_id.unwrap_or_default();
                    let mut events = self.accept_order(&cid, oid, stamp)?;
                    events.extend(self.drain_parked_fills(now)?);
                    return Ok(events);
                }
                if symbol.is_some_and(|s| s == self.units.pair)
                    && !self.has_unacknowledged_placements()
                {
                    return Err(ExecutionError::new(format!(
                        "Kraken reported a new order on {} that this strategy did not place: {item}",
                        self.units.pair
                    )));
                }
                Ok(Vec::new())
            }
            "trade" => self.on_trade_execution(item, tracked, stamp, now),
            "filled" | "canceled" | "expired" => {
                let Some(cid) = tracked else {
                    return Ok(Vec::new());
                };
                if let Some(oid) = order_id {
                    self.bind_order_id(&cid, oid)?;
                }
                let reason = item["reason"].as_str().unwrap_or("");
                if exec_type == "canceled"
                    && !self.orders[&cid].live.accepted()
                    && is_post_only_error(reason)
                {
                    return self.reject_order(
                        &cid,
                        RejectReason::PostOnlyWouldCross(reason.to_owned()),
                        stamp,
                    );
                }
                let lots = self.parse_cum_lots(item)?;
                self.mark_ending(&cid, lots, stamp, exec_type == "expired")
            }
            "amended" | "restated" | "status" | "" => Ok(Vec::new()),
            _ => Ok(Vec::new()),
        }
    }

    fn on_trade_execution(
        &mut self,
        item: &Value,
        tracked: Option<String>,
        stamp: Stamp,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let exec_id = execution_id(item)?;
        if self.seen_fills.contains(&exec_id) {
            return Ok(Vec::new());
        }
        let Some(cid) = tracked else {
            if self.has_unacknowledged_placements() {
                self.parked_fills.push(item.clone());
                return Ok(Vec::new());
            }
            return Err(ExecutionError::new(format!(
                "Kraken reported a fill ({exec_id}) for an order this strategy did not place: {item}"
            )));
        };
        let last_qty = item["last_qty"].as_f64().ok_or_else(|| {
            ExecutionError::new(format!("Kraken trade {exec_id} missing last_qty: {item}"))
        })?;
        let last_price = item["last_price"].as_f64().ok_or_else(|| {
            ExecutionError::new(format!("Kraken trade {exec_id} missing last_price: {item}"))
        })?;
        let fill_lots = self
            .units
            .quantity_to_lots(last_qty)
            .map_err(|reason| ExecutionError::new(format!("Kraken trade {exec_id}: {reason}")))?;
        let liquidity = match item["liquidity_ind"].as_str() {
            Some("m") => FillLiquidity::Passive,
            Some("t") => FillLiquidity::Aggressive,
            _ => FillLiquidity::Unknown,
        };
        let fee = parse_quote_fee(item, &self.units.quote)?;
        let order_id = item["order_id"].as_str().map(str::to_owned);
        let left_book = item["order_status"].as_str() == Some("filled");

        self.apply_fill(
            &cid,
            order_id.as_deref(),
            exec_id,
            fill_lots,
            last_price,
            fee,
            liquidity,
            left_book,
            stamp,
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_fill(
        &mut self,
        cl_ord_id: &str,
        order_id: Option<&str>,
        exec_id: String,
        fill_lots: u64,
        price: f64,
        fee_quote: f64,
        liquidity: FillLiquidity,
        left_book: bool,
        stamp: Stamp,
        _now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.seen_fills.contains(&exec_id) {
            return Ok(Vec::new());
        }
        if let Some(oid) = order_id {
            self.bind_order_id(cl_ord_id, oid)?;
        }
        let order = self.orders.get_mut(cl_ord_id).ok_or_else(|| {
            ExecutionError::new(format!(
                "Kraken fill {exec_id} for closed order {cl_ord_id}"
            ))
        })?;
        let mut events = vec![];
        let side = order.live.side();
        // The final trade can arrive ahead of earlier executions. Keep the
        // order outstanding until their quantities account for the full size.
        if left_book {
            order.live.report(
                cl_ord_id,
                order.live.quantity(),
                Some(stamp),
                None,
                &mut events,
            )?;
        }
        order.live.execute(
            cl_ord_id,
            Execution {
                id: exec_id.clone(),
                steps: fill_lots,
                side,
                price,
                quantity: self.units.lots_to_f64(fill_lots),
                fee_quote,
                liquidity,
                at: stamp,
            },
            &mut events,
        )?;
        self.seen_fills.insert(exec_id);
        self.base_balance_lots += match side {
            Side::Buy => i128::from(fill_lots),
            Side::Sell => -i128::from(fill_lots),
        };
        if order.live.complete() {
            self.remove_order(cl_ord_id);
        } else if !order.live.ending() {
            order.retry_deferred_cancel(&mut self.queued_cancels);
        }
        Ok(events)
    }

    fn reject_order(
        &mut self,
        cid: &str,
        reason: RejectReason,
        stamp: Stamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = vec![];
        if let Some(order) = self.orders.get_mut(cid) {
            order.live.reject(reason, stamp, &mut events)?;
            self.remove_order(cid);
        }
        Ok(events)
    }

    fn accept_order(
        &mut self,
        cid: &str,
        oid: &str,
        stamp: Stamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        self.bind_order_id(cid, oid)?;
        let mut events = vec![];
        if let Some(order) = self.orders.get_mut(cid) {
            order.live.accept(cid, stamp, &mut events);
            order.retry_deferred_cancel(&mut self.queued_cancels);
        }
        Ok(events)
    }

    pub(crate) fn bind_order_id(&mut self, cid: &str, oid: &str) -> Result<(), ExecutionError> {
        if !oid.is_empty()
            && let Some(order) = self.orders.get_mut(cid)
        {
            if self.by_order_id.get(oid).is_some_and(|old| old != cid) {
                return Err(ExecutionError::new("conflicting Kraken order owner"));
            }
            order.live.bind(oid)?;
            self.by_order_id.insert(oid.to_owned(), cid.to_owned());
        }
        Ok(())
    }

    fn mark_ending(
        &mut self,
        cid: &str,
        lots: u64,
        at: Stamp,
        expired: bool,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = vec![];
        if let Some(order) = self.orders.get_mut(cid) {
            if expired {
                order.live.cancel_refused();
            }
            order
                .live
                .report(cid, lots, Some(at), Some(at), &mut events)?;
            if order.live.complete() {
                self.remove_order(cid);
            }
        }
        Ok(events)
    }

    fn drain_parked_fills(&mut self, now: Timestamp) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.parked_fills.is_empty() {
            return Ok(Vec::new());
        }
        let parked = std::mem::take(&mut self.parked_fills);
        let mut events = Vec::new();
        let mut still_parked = Vec::new();
        for item in parked {
            let exec_id = item["exec_id"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| item["trade_id"].as_u64().map(|id| id.to_string()));
            if exec_id
                .as_deref()
                .is_some_and(|id| self.seen_fills.contains(id))
            {
                continue;
            }
            let tracked = item["cl_ord_id"]
                .as_str()
                .filter(|cid| self.orders.contains_key(*cid))
                .map(str::to_owned)
                .or_else(|| {
                    item["order_id"]
                        .as_str()
                        .and_then(|oid| self.by_order_id.get(oid).cloned())
                });
            if tracked.is_some() {
                let stamp = parse_stamp(item["timestamp"].as_str(), now);
                events.extend(self.on_trade_execution(&item, tracked, stamp, now)?);
            } else if self.has_unacknowledged_placements() {
                still_parked.push(item);
            } else {
                return Err(ExecutionError::new(format!(
                    "Kraken fill parked during placement never matched any order: {item}"
                )));
            }
        }
        self.parked_fills = still_parked;
        Ok(events)
    }

    fn has_unacknowledged_placements(&self) -> bool {
        self.orders.values().any(|order| !order.live.accepted())
    }

    fn parse_cum_lots(&self, item: &Value) -> Result<u64, ExecutionError> {
        let cum_qty = item["cum_qty"].as_f64().unwrap_or(0.0);
        if cum_qty <= 0.0 {
            return Ok(0);
        }
        self.units
            .quantity_to_lots(cum_qty)
            .map_err(|reason| ExecutionError::new(format!("Kraken cum_qty {cum_qty}: {reason}")))
    }

    fn remove_order(&mut self, cl_ord_id: &str) -> Option<Order> {
        let order = self.orders.remove(cl_ord_id)?;
        self.ledger.retire(&order.live);
        if !self.derivatives() {
            let closed = order.live.closure();
            self.closed_clients.remember(cl_ord_id.to_owned(), closed);
            if let Some(oid) = order.live.venue() {
                self.closed_venues.remember(oid.to_owned(), closed);
            }
        }
        self.by_internal_id.remove(order.live.id());
        if let Some(oid) = order.live.venue() {
            self.by_order_id.remove(oid);
        }
        Some(order)
    }

    pub(super) fn reject_unsent(&mut self, now: Timestamp) -> Vec<VenueEvent> {
        let unsent = std::mem::take(&mut self.queued_places);
        let mut events = Vec::new();
        for cl_ord_id in unsent {
            if let Some(order) = self.remove_order(&cl_ord_id) {
                events.push(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: order.live.id().clone(),
                    reason: RejectReason::NotSent("Kraken connection lost before send".to_owned()),
                    transaction_hash: None,
                }));
            }
        }
        events
    }

    /// Clear transient wire queues on disconnect and return `(cl_ord_id, order_id)`
    /// for every order that may have reached Kraken, plus local rejects for
    /// orders that never left the process.
    pub(crate) fn begin_recovery(
        &mut self,
        now: Timestamp,
    ) -> (Vec<(String, Option<String>)>, Vec<VenueEvent>) {
        self.in_flight.clear();
        self.queued_cancels.clear();
        self.parked_fills.clear();
        let events = self.reject_unsent(now);
        let open: Vec<(String, Option<String>)> = self
            .orders
            .values()
            .map(|o| (o.cl_ord_id.clone(), o.live.venue().map(str::to_owned)))
            .collect();
        (open, events)
    }

    /// Apply a fill returned by REST `TradesHistory` during reconnect recovery.
    pub(crate) fn apply_rest_trade(
        &mut self,
        trade: &RestTrade,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.seen_fills.contains(&trade.exec_id) {
            return Ok(Vec::new());
        }
        if self.closed_venues.get(&trade.order_id).is_some() {
            return Err(ExecutionError::new("new Kraken trade for closed order"));
        }
        let Some(cl_ord_id) = self.by_order_id.get(&trade.order_id).cloned() else {
            return Ok(Vec::new());
        };
        let fill_lots = self.units.quantity_to_lots(trade.qty).map_err(|reason| {
            ExecutionError::new(format!("REST trade {}: {reason}", trade.exec_id))
        })?;
        let liquidity = if trade.maker {
            FillLiquidity::Passive
        } else {
            FillLiquidity::Aggressive
        };
        let stamp = if trade.time_ns > 0 {
            Stamp::Venue(trade.time_ns)
        } else {
            Stamp::Local(now)
        };
        self.apply_fill(
            &cl_ord_id,
            Some(&trade.order_id),
            trade.exec_id.clone(),
            fill_lots,
            trade.price,
            trade.fee,
            liquidity,
            false,
            stamp,
            now,
        )
    }

    /// Settle one tracked order from its REST `QueryOrders` result during
    /// reconnect recovery. Returns `Ok(true)` if settled, `Ok(false)` if still
    /// open or waiting for fills. Absence is inconclusive.
    pub(crate) fn settle_from_rest(
        &mut self,
        cl_ord_id: &str,
        order_id: Option<&str>,
        info: Option<&RestOrderInfo>,
        now: Timestamp,
    ) -> Result<(bool, Vec<VenueEvent>), ExecutionError> {
        let Some(info) = info else {
            return Ok((!self.orders.contains_key(cl_ord_id), vec![]));
        };
        let vol_lots = if info.vol_exec > 0.0 {
            self.units
                .quantity_to_lots(info.vol_exec)
                .map_err(|reason| ExecutionError::new(format!("REST vol_exec: {reason}")))?
        } else {
            0
        };
        let at = info.close_time_ns.map_or(Stamp::Local(now), Stamp::Venue);
        // TradesHistory can complete the order just before QueryOrders
        // supplies the final total in the same poll.
        if !self.orders.contains_key(cl_ord_id) {
            let closed = self
                .closed_clients
                .get(cl_ord_id)
                .ok_or_else(|| ExecutionError::new("missing Kraken closure evidence"))?;
            closed.check(
                matches!(info.status.as_str(), "pending" | "open"),
                vol_lots,
                at,
            )?;
            return Ok((true, vec![]));
        }
        if let Some(oid) = order_id {
            self.bind_order_id(cl_ord_id, oid)?;
        }
        let expired = match info.status.as_str() {
            "pending" | "open" => {
                self.orders.get_mut(cl_ord_id).unwrap().live.report(
                    cl_ord_id,
                    vol_lots,
                    None,
                    None,
                    &mut vec![],
                )?;
                return Ok((false, Vec::new()));
            }
            "closed" | "canceled" => false,
            "expired" => true,
            other => {
                return Err(ExecutionError::new(format!(
                    "unexpected Kraken order status {other:?} during recovery"
                )));
            }
        };

        let events = self.mark_ending(cl_ord_id, vol_lots, at, expired)?;
        let settled = !self.orders.contains_key(cl_ord_id);
        Ok((settled, events))
    }
}

fn execution_id(item: &Value) -> Result<String, ExecutionError> {
    item["exec_id"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| item["trade_id"].as_u64().map(|id| id.to_string()))
        .ok_or_else(|| {
            ExecutionError::new(format!(
                "Kraken trade event missing exec_id/trade_id: {item}"
            ))
        })
}

fn parse_quote_fee(item: &Value, quote: &str) -> Result<f64, ExecutionError> {
    let Some(fees) = item["fees"].as_array() else {
        return Ok(0.0);
    };
    let mut total = 0.0;
    for entry in fees {
        let asset = entry["asset"].as_str().unwrap_or("");
        let qty = entry["qty"].as_f64().unwrap_or(0.0);
        if !asset.is_empty() && !asset.eq_ignore_ascii_case(quote) {
            return Err(ExecutionError::new(format!(
                "Kraken trade reported fee in {asset}, expected quote currency {quote}: {item}"
            )));
        }
        total += qty;
    }
    Ok(total)
}

fn parse_stamp(rfc3339: Option<&str>, now: Timestamp) -> Stamp {
    rfc3339
        .and_then(|text| DateTime::parse_from_rfc3339(text).ok())
        .and_then(|dt| dt.timestamp_nanos_opt())
        .and_then(|ns| u64::try_from(ns).ok())
        .filter(|&ns| ns > 0)
        .map_or(Stamp::Local(now), Stamp::Venue)
}

pub(crate) fn classify_submit_error(error: &str) -> RejectReason {
    let lower = error.to_ascii_lowercase();
    if is_post_only_error(error) {
        RejectReason::PostOnlyWouldCross(error.to_owned())
    } else if lower.contains("rate limit") {
        RejectReason::RateLimited(error.to_owned())
    } else if lower.contains("cost minimum") || lower.contains("costmin") {
        RejectReason::BelowMinimumValue(error.to_owned())
    } else if lower.contains("order minimum")
        || lower.contains("ordermin")
        || lower.contains("invalid volume")
        || lower.contains("order_qty")
    {
        RejectReason::InvalidSize(error.to_owned())
    } else if lower.contains("invalid price")
        || lower.contains("tick size")
        || lower.contains("price must be")
        || lower.contains("limit_price")
    {
        RejectReason::InvalidPrice(error.to_owned())
    } else if lower.contains("cl_ord_id") || lower.contains("invalid symbol") {
        RejectReason::InvalidOrder(error.to_owned())
    } else {
        RejectReason::VenueError(error.to_owned())
    }
}

pub(crate) fn classify_cancel_error(error: &str) -> RejectReason {
    let lower = error.to_ascii_lowercase();
    if lower.contains("rate limit") {
        RejectReason::RateLimited(error.to_owned())
    } else if is_unknown_order_error(error) {
        RejectReason::OrderNotLive(error.to_owned())
    } else {
        RejectReason::VenueError(error.to_owned())
    }
}

fn is_post_only_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("post only") || lower.contains("post-only") || lower.contains("postonly")
}

fn is_unknown_order_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("unknown order")
        || lower.contains("not found")
        || lower.contains("invalid order")
}
