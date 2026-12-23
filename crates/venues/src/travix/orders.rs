//! Pure order-state machine for Travix order entry: local validation,
//! tracking, WebSocket update handling, fill/fee reconciliation, and
//! reconnect recovery.

use super::rest::{OpenOrderRecord, OrderAck, PlaceOrderBody, UserTradeRecord, value_to_i64, value_to_string};
use super::units::MarketUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};

const QTY_EPS: f64 = 1e-9;
const MAX_REMEMBERED_SETTLED: usize = 2048;

#[derive(Clone, Debug)]
pub(crate) struct TrackedOrder {
    pub(crate) internal_order_id: InternalOrderId,
    pub(crate) client_order_id: String,
    pub(crate) venue_order_id: Option<String>,
    pub(crate) side: Side,
    pub(crate) quantity: f64,
    pub(crate) filled_quantity: f64,
    pub(crate) post_only: bool,
    pub(crate) accepted: bool,
    pub(crate) cancel_requested: bool,
    pub(crate) reported_quantity: f64,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct WsOrderResult {
    pub(crate) events: Vec<VenueEvent>,
    /// True when the WS update indicates a partial or full fill and the worker
    /// should query `GET /api/v1/order/trades` for exact fill IDs and fees.
    pub(crate) needs_trade_sync: bool,
}

impl TrackedOrder {
    fn observe_fills(&mut self, status: Option<OrderStatusCode>, quantity: f64) -> bool {
        let reported = match status {
            Some(OrderStatusCode::Filled) => self.quantity,
            _ => quantity,
        };
        self.reported_quantity = self.reported_quantity.max(reported);
        self.needs_trades()
    }

    fn needs_trades(&self) -> bool {
        self.filled_quantity + QTY_EPS < self.reported_quantity
    }
}

pub(crate) struct TravixOrders {
    instrument: InstrumentId,
    venue_symbol: String,
    pair_id: i64,
    units: MarketUnits,
    leverage: u32,
    margin_type: u8,
    session_tag: u64,
    next_client_seq: u64,
    expected_position: f64,
    active: HashMap<InternalOrderId, TrackedOrder>,
    by_venue_id: HashMap<String, InternalOrderId>,
    by_client_id: HashMap<String, InternalOrderId>,
    /// Recently settled venue orders keyed by venue_order_id so late fills
    /// arriving after cancel/expiry still emit `OrderEvent::Filled` and update
    /// `expected_position`.
    settled_orders: HashMap<String, TrackedOrder>,
    settled_order_queue: VecDeque<String>,
    /// Trade IDs already processed (including pre-existing trades at startup).
    seen_trade_ids: HashSet<String>,
}

impl TravixOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        venue_symbol: String,
        pair_id: i64,
        units: MarketUnits,
        leverage: u32,
        margin_type: u8,
        session_tag: u64,
        starting_position: f64,
        preexisting_trade_ids: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            instrument,
            venue_symbol,
            pair_id,
            units,
            leverage,
            margin_type,
            session_tag,
            next_client_seq: 1,
            expected_position: starting_position,
            active: HashMap::new(),
            by_venue_id: HashMap::new(),
            by_client_id: HashMap::new(),
            settled_orders: HashMap::new(),
            settled_order_queue: VecDeque::new(),
            seen_trade_ids: preexisting_trade_ids.into_iter().collect(),
        }
    }

    pub(crate) fn pair_id(&self) -> i64 {
        self.pair_id
    }

    pub(crate) fn venue_symbol(&self) -> &str {
        &self.venue_symbol
    }

    /// Venue order IDs of all active orders that have an exchange-assigned ID,
    /// for shutdown/fatal cancellation.
    pub(crate) fn active_venue_order_ids(&self) -> Vec<(InternalOrderId, String)> {
        self.active
            .values()
            .filter_map(|o| {
                o.venue_order_id
                    .as_ref()
                    .map(|vid| (o.internal_order_id.clone(), vid.clone()))
            })
            .collect()
    }

    pub(crate) fn prepare_submit(
        &mut self,
        request: &SubmitOrderRequest,
    ) -> Result<PlaceOrderBody, RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "instrument {} does not match Travix venue instrument {}",
                request.instrument, self.instrument
            )));
        }
        if request.order_type != OrderType::Limit && request.time_in_force != TimeInForce::Ioc {
            return Err(RejectReason::InvalidOrder(format!(
                "Travix adapter supports Limit orders only, got {:?}",
                request.order_type
            )));
        }
        if request.post_only && request.time_in_force == TimeInForce::Ioc {
            return Err(RejectReason::InvalidOrder(
                "Travix does not allow post_only with IOC".to_string(),
            ));
        }
        if self.active.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal_order_id {}",
                request.internal_order_id
            )));
        }

        let price_str = self.units.format_price(request.price)?;
        let qty_str = self.units.format_quantity(request.quantity)?;
        self.units.check_min_notional(request.price, request.quantity)?;

        let seq = self.next_client_seq;
        self.next_client_seq += 1;
        let client_order_id = format!("monte-{:x}-{seq}", self.session_tag);
        let idempotency_key = client_order_id.clone();

        let side_code = match request.side {
            Side::Buy => 1,
            Side::Sell => 2,
        };
        let time_in_force = if request.post_only {
            4 // Post-Only
        } else {
            match request.time_in_force {
                TimeInForce::Gtc => 1,
                TimeInForce::Ioc => 2,
            }
        };

        let tracked = TrackedOrder {
            internal_order_id: request.internal_order_id.clone(),
            client_order_id: client_order_id.clone(),
            venue_order_id: None,
            side: request.side,
            quantity: request.quantity,
            filled_quantity: 0.0,
            post_only: request.post_only,
            accepted: false,
            cancel_requested: false,
            reported_quantity: 0.0,
        };
        self.by_client_id
            .insert(client_order_id.clone(), request.internal_order_id.clone());
        self.active.insert(request.internal_order_id.clone(), tracked);

        Ok(PlaceOrderBody {
            pair_name: self.venue_symbol.clone(),
            side: side_code,
            is_market: false,
            price: price_str,
            quantity: qty_str,
            lever: self.leverage,
            margin_type: self.margin_type,
            time_in_force,
            idempotency_key,
            client_order_id,
            reduce_only: false,
        })
    }

    pub(crate) fn on_submit_ack(
        &mut self,
        internal_order_id: &InternalOrderId,
        ack: &OrderAck,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.active.get_mut(internal_order_id) else {
            return Vec::new();
        };
        let venue_id = if !ack.order_id.is_empty() {
            ack.order_id.clone()
        } else if let Some(existing) = order.venue_order_id.clone() {
            existing
        } else {
            order.client_order_id.clone()
        };
        order.venue_order_id = Some(venue_id.clone());
        self.by_venue_id
            .insert(venue_id.clone(), internal_order_id.clone());

        if !order.accepted {
            order.accepted = true;
            vec![VenueEvent::local(OrderEvent::Accepted {
                timestamp: now,
                internal_order_id: internal_order_id.clone(),
                venue_order_id: VenueOrderId::from(venue_id),
                transaction_hash: None,
            })]
        } else {
            Vec::new()
        }
    }

    pub(crate) fn on_submit_reject(
        &mut self,
        internal_order_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        self.remove_order(internal_order_id);
        vec![VenueEvent::local(OrderEvent::Rejected {
            timestamp: now,
            internal_order_id: internal_order_id.clone(),
            reason,
            transaction_hash: None,
        })]
    }

    pub(crate) fn prepare_cancel(
        &mut self,
        request: &CancelOrderRequest,
    ) -> Result<(String, i64), RejectReason> {
        let Some(order) = self.active.get_mut(&request.internal_order_id) else {
            return Err(RejectReason::OrderNotLive(format!(
                "order {} is not active on Travix",
                request.internal_order_id
            )));
        };
        let Some(venue_id) = order.venue_order_id.clone() else {
            return Err(RejectReason::InvalidOrder(format!(
                "order {} has no Travix order_id yet (cancel before ack unsupported)",
                request.internal_order_id
            )));
        };
        order.cancel_requested = true;
        Ok((venue_id, self.pair_id))
    }

    pub(crate) fn on_cancel_reject(
        &mut self,
        internal_order_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        if let Some(order) = self.active.get_mut(internal_order_id) {
            order.cancel_requested = false;
        }
        vec![VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: internal_order_id.clone(),
            reason,
            transaction_hash: None,
        })]
    }

    pub(crate) fn on_ws_order_update(
        &mut self,
        update: &WsOrderUpdate,
        now: Timestamp,
    ) -> Result<WsOrderResult, ExecutionError> {
        if let Some(pid) = update.pair_id
            && pid != self.pair_id
        {
            return Ok(WsOrderResult::default());
        }
        if let Some(pair_name) = update.pair_name.as_deref()
            && !pair_name.is_empty()
            && !pair_name.eq_ignore_ascii_case(&self.venue_symbol)
        {
            return Ok(WsOrderResult::default());
        }

        let venue_id = update.order_id_str();
        let client_id = update.client_order_id.as_deref().unwrap_or("");
        let internal_id = self
            .by_venue_id
            .get(&venue_id)
            .or_else(|| self.by_client_id.get(client_id))
            .cloned();

        let status = update.normalized_status();
        let Some(internal_id) = internal_id else {
            if let Some(order) = self.settled_orders.get_mut(&venue_id) {
                return Ok(WsOrderResult {
                    needs_trade_sync: order.observe_fills(status, update.filled_qty()),
                    ..Default::default()
                });
            }
            if matches!(status, Some(OrderStatusCode::Partial | OrderStatusCode::Filled)) {
                return Err(ExecutionError::new(format!(
                    "Travix reported fill on unknown order {venue_id} (client_order_id={client_id})"
                )));
            }
            return Ok(WsOrderResult::default());
        };

        let stamp = Stamp::from_ms(update.updated_at_ms().or_else(|| update.created_at_ms()), now);
        let mut result = WsOrderResult::default();

        if let Some(order) = self.active.get_mut(&internal_id) {
            if !venue_id.is_empty() && order.venue_order_id.is_none() {
                order.venue_order_id = Some(venue_id.clone());
                self.by_venue_id.insert(venue_id.clone(), internal_id.clone());
            }
            result.needs_trade_sync = order.observe_fills(status, update.filled_qty())
                || matches!(status, Some(OrderStatusCode::Partial | OrderStatusCode::Filled));
            // During recovery a buffered fill notification can lead the trade
            // feed. Keep polling until the snapshot proves the order is open,
            // the full quantity replays, or a cancellation settles the remainder.
            if !order.accepted && !matches!(status, Some(OrderStatusCode::Canceled)) {
                return Ok(result);
            }
            if !order.accepted && !venue_id.is_empty() {
                order.accepted = true;
                result.events.push(stamp.event(OrderEvent::Accepted {
                    timestamp: stamp.timestamp(),
                    internal_order_id: internal_id.clone(),
                    venue_order_id: VenueOrderId::from(venue_id.clone()),
                    transaction_hash: None,
                }));
            }
            if matches!(status, Some(OrderStatusCode::Canceled)) {
                let cancel_requested = order.cancel_requested;
                self.remove_order(&internal_id);
                let ev = if cancel_requested {
                    OrderEvent::CancelAccepted {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }
                } else {
                    OrderEvent::Expired {
                        timestamp: stamp.timestamp(),
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }
                };
                result.events.push(stamp.event(ev));
            }
        }
        Ok(result)
    }

    pub(crate) fn on_ws_position_update(
        &self,
        update: &WsPositionUpdate,
    ) -> Result<(), ExecutionError> {
        if update.ws_event.as_deref() == Some("position_liquidated") {
            return Err(ExecutionError::new(format!(
                "Travix position liquidated on pair {}",
                update
                    .pair_name
                    .as_deref()
                    .unwrap_or(&self.venue_symbol)
            )));
        }
        Ok(())
    }

    /// Process fills from `GET /api/v1/order/trades`. Any fill for an order
    /// this strategy did not place is fatal.
    pub(crate) fn apply_trades(
        &mut self,
        trades: &[UserTradeRecord],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut sorted: Vec<&UserTradeRecord> = trades
            .iter()
            .filter(|t| {
                t.pair_name.is_empty() || t.pair_name.eq_ignore_ascii_case(&self.venue_symbol)
            })
            .collect();
        sorted.sort_by_key(|t| (t.created_at_ms().unwrap_or(0), t.trade_id_str()));

        let mut events = Vec::new();
        for trade in sorted {
            let trade_id = trade.trade_id_str();
            if trade_id.is_empty() || self.seen_trade_ids.contains(&trade_id) {
                continue;
            }
            let venue_order_id = trade.order_id_str();
            let client_id = trade.client_order_id.as_deref().unwrap_or("");
            let active_internal = self
                .by_venue_id
                .get(&venue_order_id)
                .or_else(|| self.by_client_id.get(client_id))
                .cloned();
            let price: f64 = trade.price.parse().map_err(|_| {
                ExecutionError::new(format!(
                    "invalid Travix fill price {:?} on trade {trade_id}",
                    trade.price
                ))
            })?;
            let quantity: f64 = trade.quantity.parse().map_err(|_| {
                ExecutionError::new(format!(
                    "invalid Travix fill quantity {:?} on trade {trade_id}",
                    trade.quantity
                ))
            })?;
            if !price.is_finite() || price <= 0.0 || !quantity.is_finite() || quantity <= 0.0 {
                return Err(ExecutionError::new(format!(
                    "non-positive Travix fill price/qty ({price}/{quantity}) on trade {trade_id}"
                )));
            }

            // Active and recently closed orders use the same cumulative fill
            // accounting. A REST page boundary never implies a final fill.
            let order = match &active_internal {
                Some(id) => self.active.get_mut(id),
                None => self.settled_orders.get_mut(&venue_order_id),
            }
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "Travix fill {trade_id} belongs to unknown order {venue_order_id}"
                ))
            })?;
            self.seen_trade_ids.insert(trade_id.clone());
            let internal_id = order.internal_order_id.clone();
            if order.venue_order_id.is_none() && !venue_order_id.is_empty() {
                self.by_venue_id
                    .insert(venue_order_id.clone(), internal_id.clone());
                order.venue_order_id = Some(venue_order_id);
            }
            order.filled_quantity += quantity;
            let side = order.side;
            self.expected_position += match side {
                Side::Buy => quantity,
                Side::Sell => -quantity,
            };
            let liquidity = match trade.is_maker {
                Some(true) => FillLiquidity::Passive,
                Some(false) => FillLiquidity::Aggressive,
                None if order.post_only => FillLiquidity::Passive,
                None => FillLiquidity::Unknown,
            };
            let left_book =
                active_internal.is_none() || order.filled_quantity + QTY_EPS >= order.quantity;
            if left_book && active_internal.is_some() {
                self.remove_order(&internal_id);
            }
            let stamp = Stamp::from_ms(trade.created_at_ms(), now);
            let fee_quote = trade.net_fee_quote();
            events.push(stamp.event(OrderEvent::Filled {
                timestamp: stamp.timestamp(),
                internal_order_id: internal_id,
                fill_id: trade_id,
                liquidity,
                side,
                price,
                quantity,
                fee_quote,
                transaction_hash: None,
                left_book,
            }));
        }
        Ok(events)
    }

    pub(crate) fn has_unresolved_submit(&self) -> bool {
        // A partial trade identifies the order but cannot settle the remainder.
        self.active.values().any(|order| !order.accepted)
    }

    /// Reconcile local state against REST open orders and recent trades after a
    /// disconnect. Binds `client_order_id -> venue_order_id` from `open_orders`
    /// *before* applying trades so an order whose HTTP ack was lost before
    /// disconnect still matches its fills.
    pub(crate) fn reconcile_open_orders_and_trades(
        &mut self,
        open_orders: &[OpenOrderRecord],
        recent_trades: &[UserTradeRecord],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        for open in open_orders {
            if !open.pair_name.is_empty()
                && !open.pair_name.eq_ignore_ascii_case(&self.venue_symbol)
            {
                continue;
            }
            let vid = open.order_id_str();
            // A previous poll may have settled this order from newer trades.
            // Wait for the open-order snapshot to catch up before resuming.
            if self.settled_orders.contains_key(&vid) {
                continue;
            }
            let cid = open.client_order_id.as_deref().unwrap_or("");
            let Some(internal_id) = self.by_venue_id.get(&vid)
                .or_else(|| self.by_client_id.get(cid))
                .cloned()
            else {
                return Err(ExecutionError::new(format!(
                    "Travix recovery found unmanaged open order {vid} on {}",
                    self.venue_symbol
                )));
            };
            if let Some(order) = self.active.get_mut(&internal_id)
                && !order.accepted
            {
                order.venue_order_id = Some(vid.clone());
                self.by_venue_id.insert(vid.clone(), internal_id.clone());
                order.accepted = true;
                events.push(VenueEvent::local(OrderEvent::Accepted {
                    timestamp: now,
                    internal_order_id: internal_id,
                    venue_order_id: VenueOrderId::from(vid.clone()),
                    transaction_hash: None,
                }));
            }
        }

        events.extend(self.apply_trades(recent_trades, now)?);

        Ok(events)
    }

    pub(crate) fn has_stale_open_orders(&self, open: &[OpenOrderRecord]) -> bool {
        open.iter().any(|order| {
            (order.pair_name.is_empty() || order.pair_name.eq_ignore_ascii_case(&self.venue_symbol))
                && self.settled_orders.contains_key(&order.order_id_str())
        })
    }

    /// Only infer absence or a failed cancel after replaying socket updates,
    /// reconciling reported fills and confirming the position.
    pub(crate) fn finish_recovery(
        &mut self,
        open: &[OpenOrderRecord],
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let live_venue_ids: HashSet<_> = open.iter().map(OpenOrderRecord::order_id_str).collect();
        let gone: Vec<(InternalOrderId, bool)> = self
            .active
            .values()
            // A missing acknowledgment can precede placement. Keep the client
            // ID until an open order or a complete fill resolves the submit.
            .filter(|o| {
                o.accepted
                    && o.venue_order_id
                        .as_ref()
                        .is_some_and(|id| !live_venue_ids.contains(id))
            })
            .map(|o| (o.internal_order_id.clone(), o.cancel_requested))
            .collect();

        for (internal_id, cancel_requested) in gone {
            self.remove_order(&internal_id);
            let ev = if cancel_requested {
                OrderEvent::CancelAccepted {
                    timestamp: now,
                    internal_order_id: internal_id,
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: now,
                    internal_order_id: internal_id,
                    transaction_hash: None,
                }
            };
            events.push(VenueEvent::local(ev));
        }

        for order in self.active.values_mut() {
            if order.cancel_requested {
                order.cancel_requested = false;
                events.push(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now,
                    internal_order_id: order.internal_order_id.clone(),
                    reason: RejectReason::NotSent("order still open after reconnect".to_owned()),
                    transaction_hash: None,
                }));
            }
        }

        events
    }

    pub(crate) fn has_missing_fills(&self) -> bool {
        self.active
            .values()
            .chain(self.settled_orders.values())
            .any(TrackedOrder::needs_trades)
    }

    pub(crate) fn check_position(&self, actual_position: f64) -> Result<(), ExecutionError> {
        // A stale position or offsetting trades can mask missing executions.
        if self.has_missing_fills() {
            return Err(ExecutionError::new("Travix trades behind reported fills"));
        }
        let tolerance = (self.units.quantity_step.value() * 0.5).max(1e-8);
        if (actual_position - self.expected_position).abs() > tolerance {
            return Err(ExecutionError::new(format!(
                "Travix position mismatch on {}: venue reports {actual_position}, fills explain {}",
                self.venue_symbol, self.expected_position
            )));
        }
        Ok(())
    }

    fn remove_order(&mut self, internal_order_id: &InternalOrderId) {
        if let Some(removed) = self.active.remove(internal_order_id) {
            self.by_client_id.remove(&removed.client_order_id);
            if let Some(vid) = removed.venue_order_id.clone() {
                self.by_venue_id.remove(&vid);
                if self.settled_orders.insert(vid.clone(), removed).is_none() {
                    self.settled_order_queue.push_back(vid);
                }
                // Never evict the evidence for a fill still missing from REST.
                if self.settled_order_queue.len() > MAX_REMEMBERED_SETTLED
                    && let Some(index) = self.settled_order_queue.iter()
                        .position(|id| !self.settled_orders[id].needs_trades())
                    && let Some(oldest) = self.settled_order_queue.remove(index)
                {
                    self.settled_orders.remove(&oldest);
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderStatusCode {
    Pending,
    Partial,
    Filled,
    Canceled,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct WsOrderUpdate {
    #[serde(default, alias = "orderId", alias = "entrust_id")]
    pub(crate) order_id: Option<serde_json::Value>,
    #[serde(default, alias = "clientOrderId")]
    pub(crate) client_order_id: Option<String>,
    #[serde(default, alias = "pairId", alias = "contract_pair_id")]
    pub(crate) pair_id: Option<i64>,
    #[serde(default, alias = "pairName")]
    pub(crate) pair_name: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<serde_json::Value>,
    #[serde(default, alias = "filled_qty", alias = "filledQuantity")]
    pub(crate) filled_quantity: Option<String>,
    #[serde(default, alias = "createdAt")]
    pub(crate) created_at: Option<serde_json::Value>,
    #[serde(default, alias = "updatedAt")]
    pub(crate) updated_at: Option<serde_json::Value>,
}

impl WsOrderUpdate {
    pub(crate) fn order_id_str(&self) -> String {
        self.order_id
            .as_ref()
            .map(value_to_string)
            .unwrap_or_default()
    }

    pub(crate) fn filled_qty(&self) -> f64 {
        self.filled_quantity
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(0.0)
    }

    pub(crate) fn created_at_ms(&self) -> Option<u64> {
        self.created_at
            .as_ref()
            .and_then(value_to_i64)
            .and_then(|v| u64::try_from(v).ok())
    }

    pub(crate) fn updated_at_ms(&self) -> Option<u64> {
        self.updated_at
            .as_ref()
            .and_then(value_to_i64)
            .and_then(|v| u64::try_from(v).ok())
    }

    pub(crate) fn normalized_status(&self) -> Option<OrderStatusCode> {
        let val = self.status.as_ref()?;
        if let Some(n) = val.as_i64() {
            return match n {
                0 => Some(OrderStatusCode::Pending),
                1 => Some(OrderStatusCode::Partial),
                2 => Some(OrderStatusCode::Filled),
                3 => Some(OrderStatusCode::Canceled),
                _ => None,
            };
        }
        if let Some(s) = val.as_str() {
            let upper = s.trim().to_ascii_uppercase();
            if let Ok(n) = upper.parse::<i64>() {
                return match n {
                    0 => Some(OrderStatusCode::Pending),
                    1 => Some(OrderStatusCode::Partial),
                    2 => Some(OrderStatusCode::Filled),
                    3 => Some(OrderStatusCode::Canceled),
                    _ => None,
                };
            }
            return match upper.as_str() {
                "PENDING" | "ORDER_STATUS_PENDING" | "NEW" | "ORDER_STATUS_NEW" | "OPEN"
                | "ORDER_STATUS_OPEN" => Some(OrderStatusCode::Pending),
                "PARTIAL" | "ORDER_STATUS_PARTIAL" | "PARTIALLY_FILLED"
                | "ORDER_STATUS_PARTIALLY_FILLED" => Some(OrderStatusCode::Partial),
                "FILLED" | "ORDER_STATUS_FILLED" => Some(OrderStatusCode::Filled),
                "CANCELED" | "CANCELLED" | "ORDER_STATUS_CANCELED" | "ORDER_STATUS_CANCELLED" => {
                    Some(OrderStatusCode::Canceled)
                }
                _ => None,
            };
        }
        None
    }
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct WsPositionUpdate {
    #[serde(default)]
    pub(crate) ws_event: Option<String>,
    #[serde(default, alias = "pairName")]
    pub(crate) pair_name: Option<String>,
}
