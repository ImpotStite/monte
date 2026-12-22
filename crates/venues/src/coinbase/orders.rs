//! Coinbase spot order state machine, REST payload formatting, reject
//! classification, and `user` WebSocket / REST settlement.

use super::units::MarketUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{
    InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason,
    SubmitOrderRequest,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;

const QTY_EPS: f64 = 1e-12;

/// A validated submit ready to POST to `/api/v3/brokerage/orders`.
#[derive(Clone, Debug)]
pub(crate) struct PreparedSubmit {
    pub internal_order_id: InternalOrderId,
    pub payload: Value,
}

/// A validated cancel ready to include in `/api/v3/brokerage/orders/batch_cancel`.
#[derive(Clone, Debug)]
pub(crate) struct PreparedCancel {
    pub internal_order_id: InternalOrderId,
    pub venue_order_id: String,
}

/// Parsed outcome of `POST /api/v3/brokerage/orders`.
#[derive(Clone, Debug)]
pub(crate) enum CreateOrderReply {
    Accepted { order_id: String },
    Rejected { reason: RejectReason },
}

/// One entry of `POST /api/v3/brokerage/orders/batch_cancel`'s `results`.
#[derive(Clone, Debug, Deserialize)]
pub(crate) struct CancelOrderResult {
    pub success: bool,
    #[serde(default)]
    pub failure_reason: String,
    pub order_id: String,
}

/// One order entry on the `user` WebSocket channel (`events[].orders[]`).
#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct WsUserOrder {
    #[serde(default)]
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: String,
    #[serde(default)]
    pub product_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub cumulative_quantity: String,
    #[serde(default)]
    pub avg_price: String,
    #[serde(default)]
    pub filled_value: String,
    #[serde(default)]
    pub total_fees: String,
    #[serde(default)]
    pub cancel_reason: String,
    #[serde(default)]
    pub reject_reason: String,
}

/// One order from `GET /api/v3/brokerage/orders/historical/batch` or
/// `GET /api/v3/brokerage/orders/historical/{order_id}`.
#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct RestOrder {
    #[serde(default)]
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: String,
    #[serde(default)]
    pub product_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub filled_size: String,
    #[serde(default)]
    pub average_filled_price: String,
    #[serde(default)]
    pub filled_value: String,
    #[serde(default)]
    pub total_fees: String,
    #[serde(default)]
    pub fee: String,
    #[serde(default)]
    pub reject_reason: String,
    #[serde(default)]
    pub reject_message: String,
    #[serde(default)]
    pub cancel_message: String,
    #[serde(default)]
    pub last_fill_time: Option<String>,
}

impl RestOrder {
    pub(crate) fn as_ws_order(&self) -> WsUserOrder {
        let fees = if !self.total_fees.trim().is_empty() {
            self.total_fees.clone()
        } else {
            self.fee.clone()
        };
        let reject_reason = if !self.reject_reason.trim().is_empty() {
            self.reject_reason.clone()
        } else {
            self.reject_message.clone()
        };
        WsUserOrder {
            order_id: self.order_id.clone(),
            client_order_id: self.client_order_id.clone(),
            product_id: self.product_id.clone(),
            status: self.status.clone(),
            cumulative_quantity: self.filled_size.clone(),
            avg_price: self.average_filled_price.clone(),
            filled_value: self.filled_value.clone(),
            total_fees: fees,
            cancel_reason: self.cancel_message.clone(),
            reject_reason,
        }
    }
}

#[derive(Clone, Debug)]
struct TrackedOrder {
    internal_order_id: InternalOrderId,
    client_order_id: String,
    venue_order_id: Option<String>,
    side: Side,
    quantity: f64,
    price: f64,
    post_only: bool,
    is_ioc: bool,
    accepted: bool,
    cancel_requested: bool,
    terminal: bool,
    rejected: bool,
    filled_terminal: bool,
    created_at_secs: i64,
    reported_filled_qty: f64,
    reported_filled_value: f64,
    reported_total_fees: f64,
    fill_seq: u64,
}

/// Order state for one Coinbase spot product.
pub(crate) struct CoinbaseOrders {
    instrument: InstrumentId,
    units: MarketUnits,
    run_tag: u64,
    next_client_seq: u64,
    orders: HashMap<InternalOrderId, TrackedOrder>,
    by_client_id: HashMap<String, InternalOrderId>,
    by_venue_id: HashMap<String, InternalOrderId>,
    initial_base_balance: f64,
    net_filled_base: f64,
}

impl CoinbaseOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        units: MarketUnits,
        start_ts_ns: Timestamp,
        initial_base_balance: f64,
    ) -> Self {
        Self {
            instrument,
            units,
            run_tag: start_ts_ns / 1_000_000,
            next_client_seq: 0,
            orders: HashMap::new(),
            by_client_id: HashMap::new(),
            by_venue_id: HashMap::new(),
            initial_base_balance,
            net_filled_base: 0.0,
        }
    }

    pub(crate) fn product_id(&self) -> &str {
        &self.units.product_id
    }

    pub(crate) fn units(&self) -> &MarketUnits {
        &self.units
    }

    pub(crate) fn expected_base_balance(&self) -> f64 {
        self.initial_base_balance + self.net_filled_base
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        self.orders.values().any(|order| !order.terminal)
    }

    /// Unix timestamp (seconds) of the oldest locally open unacknowledged
    /// order, used to bound `start_date` when querying REST history during
    /// recovery (acknowledged orders are settled directly via `get_order`).
    pub(crate) fn oldest_unacknowledged_created_at_secs(&self) -> Option<i64> {
        self.orders
            .values()
            .filter(|order| !order.terminal && order.venue_order_id.is_none())
            .map(|order| order.created_at_secs)
            .min()
    }

    /// `(internal_order_id, client_order_id, venue_order_id)` for every order
    /// not yet terminal locally.
    pub(crate) fn open_orders(&self) -> Vec<(InternalOrderId, String, Option<String>)> {
        self.orders
            .values()
            .filter(|order| !order.terminal)
            .map(|order| {
                (
                    order.internal_order_id.clone(),
                    order.client_order_id.clone(),
                    order.venue_order_id.clone(),
                )
            })
            .collect()
    }

    /// Exchange `order_id`s of every open order that has been acknowledged.
    pub(crate) fn open_venue_order_ids(&self) -> Vec<String> {
        self.orders
            .values()
            .filter(|order| !order.terminal)
            .filter_map(|order| order.venue_order_id.clone())
            .collect()
    }

    /// Validate `request` locally and build the `POST /api/v3/brokerage/orders`
    /// JSON body, or return a local `OrderEvent::Rejected`.
    pub(crate) fn prepare_submit(
        &mut self,
        request: SubmitOrderRequest,
        now: Timestamp,
    ) -> Result<PreparedSubmit, VenueEvent> {
        let reject = |reason: RejectReason| {
            VenueEvent::local(OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            })
        };
        if request.instrument != self.instrument {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "wrong instrument {} for Coinbase {}",
                request.instrument, self.instrument
            ))));
        }
        if request.order_type != OrderType::Limit && request.time_in_force != TimeInForce::Ioc {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "Coinbase spot order entry supports only limit orders, got {:?}",
                request.order_type
            ))));
        }
        let is_ioc = match request.time_in_force {
            TimeInForce::Gtc => false,
            TimeInForce::Ioc => true,
        };
        if is_ioc && request.post_only {
            return Err(reject(RejectReason::InvalidOrder(
                "post_only is not valid on an IOC order".to_owned(),
            )));
        }
        let (price_text, size_text) = match self.units.format_order(request.price, request.quantity)
        {
            Ok(formatted) => formatted,
            Err(reason) => return Err(reject(reason)),
        };

        self.next_client_seq += 1;
        let client_order_id = format!("cb-{}-{:06}", self.run_tag, self.next_client_seq);
        let side_str = match request.side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        };
        let order_configuration = if is_ioc {
            json!({
                "sor_limit_ioc": {
                    "base_size": size_text,
                    "limit_price": price_text,
                }
            })
        } else {
            json!({
                "limit_limit_gtc": {
                    "base_size": size_text,
                    "limit_price": price_text,
                    "post_only": request.post_only,
                }
            })
        };
        let payload = json!({
            "client_order_id": client_order_id,
            "product_id": self.units.product_id,
            "side": side_str,
            "order_configuration": order_configuration,
        });

        let tracked = TrackedOrder {
            internal_order_id: request.internal_order_id.clone(),
            client_order_id: client_order_id.clone(),
            venue_order_id: None,
            side: request.side,
            quantity: request.quantity,
            price: request.price,
            post_only: request.post_only,
            is_ioc,
            accepted: false,
            cancel_requested: false,
            terminal: false,
            rejected: false,
            filled_terminal: false,
            created_at_secs: (now / 1_000_000_000) as i64,
            reported_filled_qty: 0.0,
            reported_filled_value: 0.0,
            reported_total_fees: 0.0,
            fill_seq: 0,
        };
        self.by_client_id
            .insert(client_order_id.clone(), request.internal_order_id.clone());
        self.orders
            .insert(request.internal_order_id.clone(), tracked);

        Ok(PreparedSubmit {
            internal_order_id: request.internal_order_id,
            payload,
        })
    }

    /// Apply the synchronous REST response to `POST /api/v3/brokerage/orders`.
    pub(crate) fn apply_create_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        reply: CreateOrderReply,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(internal_order_id) else {
            return Vec::new();
        };
        match reply {
            CreateOrderReply::Accepted { order_id } => {
                if order.venue_order_id.is_none() {
                    order.venue_order_id = Some(order_id.clone());
                    self.by_venue_id
                        .insert(order_id.clone(), internal_order_id.clone());
                }
                if order.accepted || order.terminal {
                    return Vec::new();
                }
                order.accepted = true;
                vec![VenueEvent::local(OrderEvent::Accepted {
                    timestamp: now,
                    internal_order_id: internal_order_id.clone(),
                    venue_order_id: VenueOrderId::from(order_id),
                    transaction_hash: None,
                })]
            }
            CreateOrderReply::Rejected { reason } => {
                if order.terminal || order.accepted {
                    return Vec::new();
                }
                order.terminal = true;
                order.rejected = true;
                vec![VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: internal_order_id.clone(),
                    reason,
                    transaction_hash: None,
                })]
            }
        }
    }

    /// Reject a cancel locally (e.g. HTTP 4xx or omitted from `batch_cancel`'s
    /// `results`) and clear `cancel_requested` so `OrderManager` does not wedge
    /// in `PendingCancel`.
    pub(crate) fn mark_cancel_failed(
        &mut self,
        internal_order_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(internal_order_id) else {
            return Vec::new();
        };
        order.cancel_requested = false;
        if order.terminal {
            return Vec::new();
        }
        vec![VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: internal_order_id.clone(),
            reason,
            transaction_hash: None,
        })]
    }

    /// Validate a cancel request locally and resolve its Coinbase `order_id`.
    pub(crate) fn prepare_cancel(
        &mut self,
        request: CancelOrderRequest,
        now: Timestamp,
    ) -> Result<PreparedCancel, VenueEvent> {
        let reject = |reason: RejectReason| {
            VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            })
        };
        let Some(order) = self.orders.get_mut(&request.internal_order_id) else {
            return Err(reject(RejectReason::OrderNotLive(
                "order is unknown to Coinbase adapter".to_owned(),
            )));
        };
        if order.terminal {
            let reason = if order.filled_terminal {
                RejectReason::OrderAlreadyFilled
            } else {
                RejectReason::OrderNotLive("order is already terminal".to_owned())
            };
            return Err(reject(reason));
        }
        let venue_order_id = order
            .venue_order_id
            .clone()
            .or_else(|| request.venue_order_id.map(|id| id.as_str().to_owned()));
        let Some(venue_order_id) = venue_order_id else {
            return Err(reject(RejectReason::InvalidOrder(
                "order has no Coinbase order_id yet".to_owned(),
            )));
        };
        order.cancel_requested = true;
        Ok(PreparedCancel {
            internal_order_id: request.internal_order_id,
            venue_order_id,
        })
    }

    /// Apply one per-order result from `POST /api/v3/brokerage/orders/batch_cancel`.
    pub(crate) fn apply_cancel_result(
        &mut self,
        result: &CancelOrderResult,
        now: Timestamp,
    ) -> Option<VenueEvent> {
        if result.success {
            return None;
        }
        let internal_id = self.by_venue_id.get(&result.order_id)?.clone();
        let order = self.orders.get_mut(&internal_id)?;
        order.cancel_requested = false;
        if order.terminal {
            return None;
        }
        let reason = classify_cancel_failure(&result.failure_reason);
        Some(VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: internal_id,
            reason,
            transaction_hash: None,
        }))
    }

    /// Reject a batch of cancels whose HTTP request failed with a known reason
    /// (such as HTTP 429 rate limit).
    pub(crate) fn reject_cancels(
        &mut self,
        cancels: &[PreparedCancel],
        reason: RejectReason,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        for cancel in cancels {
            if let Some(order) = self.orders.get_mut(&cancel.internal_order_id) {
                order.cancel_requested = false;
                if !order.terminal {
                    events.push(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: now,
                        internal_order_id: cancel.internal_order_id.clone(),
                        reason: reason.clone(),
                        transaction_hash: None,
                    }));
                }
            }
        }
        events
    }

    /// Apply one order update from the `user` WebSocket channel.
    pub(crate) fn apply_order_update(
        &mut self,
        update: &WsUserOrder,
        stamp: Stamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        self.apply_order_update_with_fill_stamp(update, stamp, stamp)
    }

    /// Apply one order update using `fill_stamp` for `OrderEvent::Filled` and
    /// `stamp` for all other lifecycle events (so REST recovery can attach
    /// `last_fill_time` only to fills, never to `CancelAccepted`/`Expired`).
    pub(crate) fn apply_order_update_with_fill_stamp(
        &mut self,
        update: &WsUserOrder,
        stamp: Stamp,
        fill_stamp: Stamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !update.product_id.is_empty() && update.product_id != self.units.product_id {
            return Ok(Vec::new());
        }
        let internal_id = self
            .by_venue_id
            .get(&update.order_id)
            .or_else(|| self.by_client_id.get(&update.client_order_id))
            .cloned();

        let status = update.status.trim().to_ascii_uppercase();
        let cum_qty = parse_non_neg(&update.cumulative_quantity);
        let is_live = matches!(
            status.as_str(),
            "OPEN" | "PENDING" | "QUEUED" | "CANCEL_QUEUED"
        );

        let Some(internal_id) = internal_id else {
            // An order/fill on our product that this strategy did not place is
            // fatal if it is active or filled any quantity.
            if is_live || cum_qty > QTY_EPS {
                return Err(ExecutionError::new(format!(
                    "Coinbase reported an order/fill this strategy did not place \
                     (order_id={}, client_order_id={}, status={}, filled={})",
                    update.order_id, update.client_order_id, status, cum_qty
                )));
            }
            return Ok(Vec::new());
        };

        let Some(order) = self.orders.get_mut(&internal_id) else {
            return Ok(Vec::new());
        };

        if order.rejected {
            if is_live || cum_qty > QTY_EPS {
                return Err(ExecutionError::new(format!(
                    "Coinbase reported live/filled state for rejected order {} \
                     (order_id={}, status={}, filled={})",
                    internal_id, update.order_id, status, cum_qty
                )));
            }
            return Ok(Vec::new());
        }

        if !update.order_id.is_empty() && order.venue_order_id.is_none() {
            order.venue_order_id = Some(update.order_id.clone());
            self.by_venue_id
                .insert(update.order_id.clone(), internal_id.clone());
        }

        let mut events = Vec::new();
        let ts = stamp.timestamp();

        // Check whether this is an immediate post-only reject or failure
        // before any fill or resting ack. Only classify CANCELLED as
        // PostOnlyWouldCross when the venue's reason actually says so, so a
        // recovery-cancelled unacknowledged post-only order is not misclassified.
        let immediate_post_only_reject = !order.accepted
            && status == "CANCELLED"
            && cum_qty <= QTY_EPS
            && (is_post_only_reason(&update.cancel_reason)
                || is_post_only_reason(&update.reject_reason));

        let immediate_failure = !order.accepted && status == "FAILED" && cum_qty <= QTY_EPS;

        // 1. Emit Accepted if not yet accepted and not an immediate reject.
        if !order.accepted && !order.terminal && !immediate_post_only_reject && !immediate_failure {
            if let Some(venue_id) = order.venue_order_id.clone() {
                order.accepted = true;
                events.push(stamp.event(OrderEvent::Accepted {
                    timestamp: ts,
                    internal_order_id: internal_id.clone(),
                    venue_order_id: VenueOrderId::from(venue_id),
                    transaction_hash: None,
                }));
            }
        }

        // 2. Emit incremental fill if cumulative_quantity increased.
        if cum_qty > order.reported_filled_qty + QTY_EPS {
            let delta_qty = cum_qty - order.reported_filled_qty;
            let avg_price = parse_non_neg(&update.avg_price);
            let raw_filled_value = parse_non_neg(&update.filled_value);
            let synthesized_value = raw_filled_value <= 0.0;
            let filled_value = if synthesized_value {
                cum_qty * avg_price
            } else {
                raw_filled_value
            };
            let delta_value = filled_value - order.reported_filled_value;
            let mut fill_price = if delta_value > 0.0 && delta_qty > QTY_EPS {
                delta_value / delta_qty
            } else if avg_price > 0.0 {
                avg_price
            } else {
                order.price
            };
            // Guard against rounding drift when filled_value was synthesized
            // from rounded avg_price across multiple partial fills.
            if synthesized_value && avg_price > 0.0 {
                let out_of_bounds = match order.side {
                    Side::Buy => fill_price > order.price + 1e-9,
                    Side::Sell => fill_price < order.price - 1e-9,
                };
                if out_of_bounds {
                    fill_price = avg_price;
                }
            }
            let total_fees = parse_non_neg(&update.total_fees);
            let delta_fee = (total_fees - order.reported_total_fees).max(0.0);

            order.reported_filled_qty = cum_qty;
            order.reported_filled_value = filled_value.max(order.reported_filled_value);
            order.reported_total_fees = total_fees.max(order.reported_total_fees);
            order.fill_seq += 1;

            let signed = match order.side {
                Side::Buy => delta_qty,
                Side::Sell => -delta_qty,
            };
            self.net_filled_base += signed;

            let liquidity = if order.post_only {
                FillLiquidity::Passive
            } else if order.is_ioc {
                FillLiquidity::Aggressive
            } else {
                FillLiquidity::Unknown
            };
            let venue_order_id = order
                .venue_order_id
                .clone()
                .unwrap_or_else(|| order.client_order_id.clone());
            let fill_id = format!("{venue_order_id}:{}", order.fill_seq);
            let left_book = status == "FILLED" || cum_qty + QTY_EPS >= order.quantity;

            events.push(fill_stamp.event(OrderEvent::Filled {
                timestamp: fill_stamp.timestamp(),
                internal_order_id: internal_id.clone(),
                fill_id,
                liquidity,
                side: order.side,
                price: fill_price,
                quantity: delta_qty,
                fee_quote: delta_fee,
                transaction_hash: None,
                left_book,
            }));

            if left_book {
                order.terminal = true;
                order.filled_terminal = true;
            }
        }

        // 3. Emit terminal status event if the order ended without full fill.
        if !order.terminal {
            match status.as_str() {
                "FILLED" => {
                    // Status flipped to FILLED without a new fill delta (e.g.
                    // dust remainder after an earlier partial fill). Emit
                    // Expired so OrderManager closes the order cleanly.
                    order.terminal = true;
                    order.filled_terminal = true;
                    events.push(stamp.event(OrderEvent::Expired {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }));
                }
                "CANCELLED" => {
                    order.terminal = true;
                    if immediate_post_only_reject {
                        order.rejected = true;
                        let detail = non_empty_reason(&update.cancel_reason, &update.reject_reason)
                            .unwrap_or_else(|| "post-only order would cross".to_owned());
                        events.push(stamp.event(OrderEvent::Rejected {
                            timestamp: ts,
                            internal_order_id: internal_id,
                            reason: RejectReason::PostOnlyWouldCross(detail),
                            transaction_hash: None,
                        }));
                    } else if order.cancel_requested {
                        events.push(stamp.event(OrderEvent::CancelAccepted {
                            timestamp: ts,
                            internal_order_id: internal_id,
                            transaction_hash: None,
                        }));
                    } else {
                        events.push(stamp.event(OrderEvent::Expired {
                            timestamp: ts,
                            internal_order_id: internal_id,
                            transaction_hash: None,
                        }));
                    }
                }
                "EXPIRED" => {
                    order.terminal = true;
                    events.push(stamp.event(OrderEvent::Expired {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }));
                }
                "FAILED" => {
                    order.terminal = true;
                    if order.accepted || order.reported_filled_qty > QTY_EPS {
                        // Already resting or partially filled; OrderManager
                        // forbids Rejected after Accepted.
                        if order.cancel_requested {
                            events.push(stamp.event(OrderEvent::CancelAccepted {
                                timestamp: ts,
                                internal_order_id: internal_id,
                                transaction_hash: None,
                            }));
                        } else {
                            events.push(stamp.event(OrderEvent::Expired {
                                timestamp: ts,
                                internal_order_id: internal_id,
                                transaction_hash: None,
                            }));
                        }
                    } else {
                        order.rejected = true;
                        let detail = non_empty_reason(&update.reject_reason, &update.cancel_reason)
                            .unwrap_or_else(|| "order failed".to_owned());
                        let reason = classify_create_failure(&detail, "");
                        events.push(stamp.event(OrderEvent::Rejected {
                            timestamp: ts,
                            internal_order_id: internal_id,
                            reason,
                            transaction_hash: None,
                        }));
                    }
                }
                _ => {}
            }
        }

        Ok(events)
    }

    /// End any still-open unacknowledged order that recovery did not find on
    /// Coinbase as `NotSent`.
    pub(crate) fn reject_unfound_unacknowledged(&mut self, now: Timestamp) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        for order in self.orders.values_mut() {
            if !order.terminal && !order.accepted && order.venue_order_id.is_none() {
                order.terminal = true;
                order.rejected = true;
                events.push(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: order.internal_order_id.clone(),
                    reason: RejectReason::NotSent(
                        "order was not found on Coinbase after reconnect".to_owned(),
                    ),
                    transaction_hash: None,
                }));
            }
        }
        events
    }
}

/// Classify a Coinbase `CreateOrder` error response (`error` /
/// `new_order_failure_reason` / `preview_failure_reason` + `message`).
pub(crate) fn classify_create_failure(code: &str, message: &str) -> RejectReason {
    let combined = format!("{code} {message}");
    let upper = combined.to_ascii_uppercase();
    let detail = if message.trim().is_empty() {
        code.trim().to_owned()
    } else if code.trim().is_empty() || code == "UNKNOWN_FAILURE_REASON" {
        message.trim().to_owned()
    } else {
        format!("{}: {}", code.trim(), message.trim())
    };
    let detail = if detail.is_empty() {
        "Coinbase rejected order".to_owned()
    } else {
        detail
    };

    if is_post_only_reason(&upper) {
        return RejectReason::PostOnlyWouldCross(detail);
    }
    if upper.contains("RATE_LIMIT") || upper.contains("TOO MANY REQUESTS") {
        return RejectReason::RateLimited(detail);
    }
    if upper.contains("PRICE_PRECISION")
        || upper.contains("PRICE_INCREMENT")
        || upper.contains("INVALID_LIMIT_PRICE")
        || upper.contains("INVALID_PRICE")
    {
        return RejectReason::InvalidPrice(detail);
    }
    if upper.contains("QUOTE_MIN_SIZE")
        || upper.contains("MIN_NOTIONAL")
        || upper.contains("MIN_MARKET_FUNDS")
        || upper.contains("MINIMUM_NOTIONAL")
    {
        return RejectReason::BelowMinimumValue(detail);
    }
    if upper.contains("SIZE_PRECISION")
        || upper.contains("BASE_INCREMENT")
        || upper.contains("INVALID_SIZE")
        || upper.contains("MIN_SIZE")
        || upper.contains("MAX_SIZE")
        || upper.contains("BASE_MIN_SIZE")
        || upper.contains("BASE_MAX_SIZE")
    {
        return RejectReason::InvalidSize(detail);
    }
    RejectReason::VenueError(detail)
}

/// Classify a Coinbase `batch_cancel` per-order `failure_reason`.
pub(crate) fn classify_cancel_failure(reason: &str) -> RejectReason {
    let upper = reason.to_ascii_uppercase();
    let detail = if reason.trim().is_empty() {
        "Coinbase rejected cancel".to_owned()
    } else {
        reason.trim().to_owned()
    };
    if upper.contains("ALREADY_FILLED") || upper.contains("FILLED") {
        RejectReason::OrderAlreadyFilled
    } else if upper.contains("NOT_FOUND")
        || upper.contains("UNKNOWN_CANCEL_ORDER")
        || upper.contains("ALREADY_CANCELLED")
        || upper.contains("ALREADY_CANCELED")
        || upper.contains("NOT_OPEN")
    {
        RejectReason::OrderNotLive(detail)
    } else if upper.contains("RATE_LIMIT") {
        RejectReason::RateLimited(detail)
    } else {
        RejectReason::VenueError(detail)
    }
}

fn is_post_only_reason(text: &str) -> bool {
    let upper = text.to_ascii_uppercase();
    upper.contains("POST_ONLY") || upper.contains("POST ONLY")
}

fn non_empty_reason(primary: &str, secondary: &str) -> Option<String> {
    let p = primary.trim();
    if !p.is_empty() {
        return Some(p.to_owned());
    }
    let s = secondary.trim();
    if !s.is_empty() {
        return Some(s.to_owned());
    }
    None
}

fn parse_non_neg(text: &str) -> f64 {
    text.trim()
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(0.0)
}
