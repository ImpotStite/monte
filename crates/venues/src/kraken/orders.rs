//! Shared Kraken order state. Spot uses short client IDs and quote fees.
//! Futures uses UUIDv4 client IDs and the execution and reply rules in
//! `futures`. Both can cancel by client ID before placement acknowledgment.

pub(crate) mod futures;
use super::rest::{RestOrderInfo, RestTrade};
use super::units::{OrderUnits, json_number};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{
    InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use chrono::DateTime;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndKind {
    Filled,
    Cancelled { requested: bool },
    Expired,
}

#[derive(Clone, Copy, Debug)]
struct Ending {
    kind: EndKind,
    /// Cumulative filled quantity Kraken reported when the order ended, in lots.
    venue_filled: u64,
    at: Stamp,
}

#[derive(Debug)]
struct Order {
    internal_order_id: InternalOrderId,
    cl_ord_id: String,
    side: Side,
    tif: TimeInForce,
    post_only: bool,
    price_text: String,
    quantity: u64,
    submitted_unix_secs: u64,
    order_id: Option<String>,
    /// Placement has had neither a reply nor an `executions` event yet.
    placing: bool,
    /// Placement has been written to the socket.
    placement_sent: bool,
    accepted: bool,
    cancel: CancelState,
    cancel_early: bool,
    /// Filled so far, in lots.
    filled: u64,
    ending: Option<Ending>,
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
    orders: HashMap<String, Order>,
    by_internal_id: HashMap<InternalOrderId, String>,
    by_order_id: HashMap<String, String>,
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
            orders: HashMap::new(),
            by_internal_id: HashMap::new(),
            by_order_id: HashMap::new(),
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
                internal_order_id: request.internal_order_id,
                cl_ord_id: cl_ord_id.clone(),
                side: request.side,
                tif: request.time_in_force,
                post_only: request.post_only,
                price_text,
                quantity,
                submitted_unix_secs: now_unix_secs,
                order_id: None,
                placing: true,
                placement_sent: false,
                accepted: false,
                cancel: CancelState::None,
                cancel_early: false,
                filled: 0,
                ending: None,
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
        if !order.placement_sent {
            self.queued_places.retain(|id| id != &cl_ord_id);
            self.remove_order(&cl_ord_id);
            return CancelAction::CancelledLocally;
        }
        match order.cancel {
            CancelState::Sent | CancelState::Queued | CancelState::Deferred => {
                CancelAction::Deferred
            }
            CancelState::None => {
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
            order.cancel_early = order.placing;
            let internal_id = order.internal_order_id.clone();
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
            order.placement_sent = true;
            let internal_id = order.internal_order_id.clone();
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
            let side = match order.side {
                Side::Buy => "buy",
                Side::Sell => "sell",
            };
            let tif = match order.tif {
                TimeInForce::Gtc => "gtc",
                TimeInForce::Ioc => "ioc",
            };
            let qty_str = self.units.format_lots(order.quantity);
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
            .filter(|order| order.placement_sent)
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
            let Some(order) = self.remove_order(&cl_ord_id) else {
                return self.drain_parked_fills(now);
            };
            if order.accepted || order.filled > 0 {
                return Err(ExecutionError::new(format!(
                    "Kraken rejected order {} ({cl_ord_id}) after it was already accepted/filled: {error}",
                    order.internal_order_id
                )));
            }
            let event = if self.derivatives() && futures::is_unfilled_ioc(error) {
                OrderEvent::Expired {
                    timestamp: stamp.timestamp(),
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Rejected {
                    timestamp: stamp.timestamp(),
                    internal_order_id: order.internal_order_id,
                    reason: if self.derivatives() {
                        futures::rejection(error)
                    } else {
                        classify_submit_error(error)
                    },
                    transaction_hash: None,
                }
            };
            let mut events = vec![stamp.event(event)];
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
            if order.placing {
                order.cancel = CancelState::Deferred;
            } else {
                // Ack arrived before the early cancel's Unknown order reply;
                // retry immediately now that Kraken holds the order.
                order.cancel = CancelState::Queued;
                self.queued_cancels.push(cl_ord_id);
            }
            return Ok(Vec::new());
        }
        order.cancel = CancelState::None;
        order.cancel_early = false;
        Ok(vec![stamp.event(OrderEvent::CancelRejected {
            timestamp: stamp.timestamp(),
            internal_order_id: order.internal_order_id.clone(),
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

        // Find matching tracked order by cl_ord_id or order_id.
        let tracked = cl_ord_id
            .filter(|cid| self.orders.contains_key(*cid))
            .map(str::to_owned)
            .or_else(|| order_id.and_then(|oid| self.by_order_id.get(oid).cloned()));

        match exec_type {
            "pending_new" => {
                if let (Some(cid), Some(oid)) = (tracked, order_id) {
                    self.bind_order_id(&cid, oid);
                }
                Ok(Vec::new())
            }
            "new" => {
                if let Some(cid) = tracked {
                    let oid = order_id.unwrap_or(&cid);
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
            "filled" => {
                let Some(cid) = tracked else {
                    return Ok(Vec::new());
                };
                let cum_lots = self.parse_cum_lots(item)?;
                self.mark_ending(
                    &cid,
                    Ending {
                        kind: EndKind::Filled,
                        venue_filled: cum_lots,
                        at: stamp,
                    },
                )
            }
            "canceled" => {
                let Some(cid) = tracked else {
                    return Ok(Vec::new());
                };
                let reason = item["reason"].as_str().unwrap_or("");
                if let Some(order) = self.orders.get(&cid)
                    && !order.accepted
                    && is_post_only_error(reason)
                {
                    let order = self.remove_order(&cid).expect("checked present");
                    return Ok(vec![stamp.event(OrderEvent::Rejected {
                        timestamp: stamp.timestamp(),
                        internal_order_id: order.internal_order_id,
                        reason: RejectReason::PostOnlyWouldCross(reason.to_owned()),
                        transaction_hash: None,
                    })]);
                }
                let cum_lots = self.parse_cum_lots(item)?;
                let requested = self
                    .orders
                    .get(&cid)
                    .is_some_and(|order| order.cancel != CancelState::None);
                self.mark_ending(
                    &cid,
                    Ending {
                        kind: EndKind::Cancelled { requested },
                        venue_filled: cum_lots,
                        at: stamp,
                    },
                )
            }
            "expired" => {
                let Some(cid) = tracked else {
                    return Ok(Vec::new());
                };
                let cum_lots = self.parse_cum_lots(item)?;
                self.mark_ending(
                    &cid,
                    Ending {
                        kind: EndKind::Expired,
                        venue_filled: cum_lots,
                        at: stamp,
                    },
                )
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
        let exec_id = item["exec_id"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| item["trade_id"].as_u64().map(|id| id.to_string()))
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "Kraken trade event missing exec_id/trade_id: {item}"
                ))
            })?;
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
        if !self.seen_fills.insert(exec_id.clone()) {
            return Ok(Vec::new());
        }
        let mut events = Vec::new();
        if let Some(oid) = order_id {
            self.bind_order_id(cl_ord_id, oid);
        }
        let (internal_order_id, side, newly_accepted, venue_oid, completed) = {
            let order = self.orders.get_mut(cl_ord_id).ok_or_else(|| {
                ExecutionError::new(format!("Kraken fill {exec_id} for closed order {cl_ord_id}"))
            })?;
            let next_filled = order.filled.checked_add(fill_lots).ok_or_else(|| {
                ExecutionError::new(format!("Kraken fill {exec_id} overflowed filled lots"))
            })?;
            if next_filled > order.quantity {
                return Err(ExecutionError::new(format!(
                    "Kraken fill {exec_id} overfilled order {} ({next_filled} > {} lots)",
                    order.internal_order_id, order.quantity
                )));
            }
            order.placing = false;
            let newly_accepted = !order.accepted;
            if newly_accepted {
                order.accepted = true;
            }
            order.filled = next_filled;
            let completed = left_book || order.filled >= order.quantity;
            if !completed {
                order.retry_deferred_cancel(&mut self.queued_cancels);
            }
            let venue_oid = order
                .order_id
                .clone()
                .unwrap_or_else(|| order.cl_ord_id.clone());
            (
                order.internal_order_id.clone(),
                order.side,
                newly_accepted,
                venue_oid,
                completed,
            )
        };
        if newly_accepted {
            events.push(stamp.event(OrderEvent::Accepted {
                timestamp: stamp.timestamp(),
                internal_order_id: internal_order_id.clone(),
                venue_order_id: VenueOrderId::from(venue_oid),
                transaction_hash: None,
            }));
        }
        let signed_lots = match side {
            Side::Buy => i128::from(fill_lots),
            Side::Sell => -i128::from(fill_lots),
        };
        self.base_balance_lots += signed_lots;
        events.push(stamp.event(OrderEvent::Filled {
            timestamp: stamp.timestamp(),
            internal_order_id,
            fill_id: exec_id,
            liquidity,
            side,
            price,
            quantity: self.units.lots_to_f64(fill_lots),
            fee_quote,
            transaction_hash: None,
            left_book: completed,
        }));
        if completed && self.orders.get(cl_ord_id).is_some_and(|o| o.ending.is_none()) {
            self.remove_order(cl_ord_id);
        } else {
            events.extend(self.finish_if_ready(cl_ord_id)?);
        }
        Ok(events)
    }

    fn accept_order(
        &mut self,
        cl_ord_id: &str,
        order_id: &str,
        stamp: Stamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        self.bind_order_id(cl_ord_id, order_id);
        let Some(order) = self.orders.get_mut(cl_ord_id) else {
            return Ok(Vec::new());
        };
        order.placing = false;
        order.retry_deferred_cancel(&mut self.queued_cancels);
        if order.accepted {
            return Ok(Vec::new());
        }
        order.accepted = true;
        Ok(vec![stamp.event(OrderEvent::Accepted {
            timestamp: stamp.timestamp(),
            internal_order_id: order.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(order_id.to_owned()),
            transaction_hash: None,
        })])
    }

    pub(crate) fn bind_order_id(&mut self, cl_ord_id: &str, order_id: &str) {
        if let Some(order) = self.orders.get_mut(cl_ord_id) {
            order.order_id = Some(order_id.to_owned());
            self.by_order_id
                .insert(order_id.to_owned(), cl_ord_id.to_owned());
        }
    }

    fn mark_ending(
        &mut self,
        cl_ord_id: &str,
        ending: Ending,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if let Some(order) = self.orders.get_mut(cl_ord_id) {
            order.placing = false;
            order.ending = Some(ending);
        }
        self.finish_if_ready(cl_ord_id)
    }

    fn finish_if_ready(&mut self, cl_ord_id: &str) -> Result<Vec<VenueEvent>, ExecutionError> {
        let ready = {
            let Some(order) = self.orders.get(cl_ord_id) else {
                return Ok(Vec::new());
            };
            let Some(ending) = order.ending else {
                return Ok(Vec::new());
            };
            if order.filled > ending.venue_filled {
                return Err(ExecutionError::new(format!(
                    "Kraken order {} filled {} lots, exceeding venue_filled {}",
                    order.internal_order_id, order.filled, ending.venue_filled
                )));
            }
            if order.filled < ending.venue_filled {
                return Ok(Vec::new());
            }
            ending
        };
        let Some(order) = self.remove_order(cl_ord_id) else {
            return Ok(Vec::new());
        };
        let events = match ready.kind {
            EndKind::Filled => Vec::new(),
            EndKind::Cancelled { requested: true } => vec![ready.at.event(
                OrderEvent::CancelAccepted {
                    timestamp: ready.at.timestamp(),
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                },
            )],
            EndKind::Cancelled { requested: false } | EndKind::Expired => {
                vec![ready.at.event(OrderEvent::Expired {
                    timestamp: ready.at.timestamp(),
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                })]
            }
        };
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
        self.orders.values().any(|order| order.placing)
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
        self.by_internal_id.remove(&order.internal_order_id);
        if let Some(ref oid) = order.order_id {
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
                    internal_order_id: order.internal_order_id,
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
            .map(|o| (o.cl_ord_id.clone(), o.order_id.clone()))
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
        let Some(cl_ord_id) = self.by_order_id.get(&trade.order_id).cloned() else {
            return Ok(Vec::new());
        };
        let fill_lots = self
            .units
            .quantity_to_lots(trade.qty)
            .map_err(|reason| {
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
    /// open or waiting for fills. Missing unacked orders are only rejected once
    /// `past_deadline` is true so transient REST indexing delays do not drop a
    /// live order.
    pub(crate) fn settle_from_rest(
        &mut self,
        cl_ord_id: &str,
        order_id: Option<&str>,
        info: Option<&RestOrderInfo>,
        past_deadline: bool,
        now: Timestamp,
    ) -> Result<(bool, Vec<VenueEvent>), ExecutionError> {
        if !self.orders.contains_key(cl_ord_id) {
            return Ok((true, Vec::new()));
        }
        if let Some(oid) = order_id {
            self.bind_order_id(cl_ord_id, oid);
        }
        let Some(info) = info else {
            let unacked = self
                .orders
                .get(cl_ord_id)
                .is_some_and(|o| !o.accepted && o.filled == 0);
            if unacked && past_deadline {
                let order = self.remove_order(cl_ord_id).expect("checked present");
                return Ok((
                    true,
                    vec![VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: order.internal_order_id,
                        reason: RejectReason::NotSent(
                            "order not found on Kraken after reconnect".to_owned(),
                        ),
                        transaction_hash: None,
                    })],
                ));
            }
            return Ok((false, Vec::new()));
        };
        let vol_lots = if info.vol_exec > 0.0 {
            self.units
                .quantity_to_lots(info.vol_exec)
                .map_err(|reason| ExecutionError::new(format!("REST vol_exec: {reason}")))?
        } else {
            0
        };
        let (order_qty, cancel_requested) = {
            let order = self.orders.get(cl_ord_id).expect("checked present");
            (order.quantity, order.cancel != CancelState::None)
        };
        let kind = match info.status.as_str() {
            "pending" | "open" => return Ok((false, Vec::new())),
            "closed" if vol_lots >= order_qty => EndKind::Filled,
            "closed" | "canceled" => EndKind::Cancelled {
                requested: cancel_requested,
            },
            "expired" => EndKind::Expired,
            other => {
                return Err(ExecutionError::new(format!(
                    "unexpected Kraken order status {other:?} during recovery"
                )));
            }
        };
        let at = info.close_time_ns.map_or(Stamp::Local(now), Stamp::Venue);
        let events = self.mark_ending(
            cl_ord_id,
            Ending {
                kind,
                venue_filled: vol_lots,
                at,
            },
        )?;
        let settled = !self.orders.contains_key(cl_ord_id);
        Ok((settled, events))
    }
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
    lower.contains("unknown order") || lower.contains("not found") || lower.contains("invalid order")
}
