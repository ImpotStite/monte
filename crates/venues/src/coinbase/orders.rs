//! Coinbase spot order state machine, REST payload formatting, reject
//! classification, and `user` WebSocket / REST settlement.

use super::units::MarketUnits;
use crate::recovery::{
    driver::size,
    live::{Completion, Execution, LiveLedger, LiveOrder},
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;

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

struct TrackedOrder {
    live: LiveOrder,
    client_order_id: String,
    price: f64,
    post_only: bool,
    created_at_secs: i64,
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
    pub(super) ledger: LiveLedger,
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
            ledger: LiveLedger::default(),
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
        self.orders.values().any(|order| !order.live.complete())
    }

    /// Unix timestamp (seconds) of the oldest locally open unacknowledged
    /// order, used to bound `start_date` when querying REST history during
    /// recovery (acknowledged orders are settled directly via `get_order`).
    pub(crate) fn oldest_unacknowledged_created_at_secs(&self) -> Option<i64> {
        self.orders
            .values()
            .filter(|order| !order.live.complete() && order.live.venue().is_none())
            .map(|order| order.created_at_secs)
            .min()
    }

    /// `(internal_order_id, client_order_id, venue_order_id)` for every order
    /// not yet terminal locally.
    pub(crate) fn open_orders(&self) -> Vec<(InternalOrderId, String, Option<String>)> {
        self.orders
            .values()
            .filter(|order| !order.live.complete())
            .map(|order| {
                (
                    order.live.id().clone(),
                    order.client_order_id.clone(),
                    order.live.venue().map(str::to_owned),
                )
            })
            .collect()
    }

    /// Exchange `order_id`s of every open order that has been acknowledged.
    pub(crate) fn open_venue_order_ids(&self) -> Vec<String> {
        self.orders
            .values()
            .filter(|order| !order.live.complete())
            .filter_map(|order| order.live.venue().map(str::to_owned))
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

        let quantity = size(request.quantity, self.units.base_increment)
            .map_err(|e| reject(RejectReason::InvalidSize(e.to_string())))?;
        if self.orders.contains_key(&request.internal_order_id) {
            return Err(reject(RejectReason::InvalidOrder(
                "duplicate Coinbase internal order ID".into(),
            )));
        }
        let mut live = LiveOrder::new(
            request.internal_order_id.clone(),
            request.side,
            quantity,
            is_ioc,
            Completion::FullExecution,
        );
        self.ledger.sent(&mut live);
        let tracked = TrackedOrder {
            live,
            client_order_id: client_order_id.clone(),
            price: request.price,
            post_only: request.post_only,
            created_at_secs: (now / 1_000_000_000) as i64,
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

    fn bind(&mut self, id: &InternalOrderId, venue: &str) -> Result<(), ExecutionError> {
        if venue.is_empty() {
            return Ok(());
        }
        if self.by_venue_id.get(venue).is_some_and(|owner| owner != id) {
            return Err(ExecutionError::new("conflicting Coinbase order owner"));
        }
        if let Some(order) = self.orders.get_mut(id)
            && order.live.venue().is_none_or(|old| old != venue)
        {
            order.live.bind(venue)?;
            self.by_venue_id.insert(venue.to_owned(), id.clone());
        }
        Ok(())
    }

    /// Apply the synchronous REST response to `POST /api/v3/brokerage/orders`.
    pub(crate) fn apply_create_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        reply: CreateOrderReply,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if let CreateOrderReply::Accepted { order_id } = &reply {
            self.bind(internal_order_id, order_id)?;
        }
        let mut events = vec![];
        if let Some(order) = self.orders.get_mut(internal_order_id)
            && !order.live.complete()
        {
            match reply {
                CreateOrderReply::Accepted { .. } => {
                    order
                        .live
                        .accept(&order.client_order_id, Stamp::Local(now), &mut events)
                }
                CreateOrderReply::Rejected { reason } if !order.live.accepted() => {
                    refuse(
                        &mut order.live,
                        &order.client_order_id,
                        reason,
                        Stamp::Local(now),
                        &mut events,
                    )?;
                    self.ledger.retire(&order.live);
                }
                _ => {}
            }
        }
        Ok(events)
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
        order.live.cancel_refused();
        if order.live.complete() {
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
        if order.live.complete() {
            let reason = if order.live.executed() == order.live.quantity() {
                RejectReason::OrderAlreadyFilled
            } else {
                RejectReason::OrderNotLive("order is already terminal".to_owned())
            };
            return Err(reject(reason));
        }
        let venue_order_id = order
            .live
            .venue()
            .map(str::to_owned)
            .or_else(|| request.venue_order_id.map(|id| id.as_str().to_owned()));
        let Some(venue_order_id) = venue_order_id else {
            return Err(reject(RejectReason::InvalidOrder(
                "order has no Coinbase order_id yet".to_owned(),
            )));
        };
        order.live.cancel();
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
        order.live.cancel_refused();
        if order.live.complete() {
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
                order.live.cancel_refused();
                if !order.live.complete() {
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
        let cum_qty = match update.cumulative_quantity.trim() {
            "" => 0.,
            value => value
                .parse::<f64>()
                .map_err(|_| ExecutionError::new("invalid Coinbase cumulative quantity"))?,
        };
        let steps = size(cum_qty, self.units.base_increment)?;
        let is_live = matches!(
            status.as_str(),
            "OPEN" | "PENDING" | "QUEUED" | "CANCEL_QUEUED"
        );

        let Some(internal_id) = internal_id else {
            // An order/fill on our product that this strategy did not place is
            // fatal if it is active or filled any quantity.
            if is_live || steps > 0 {
                return Err(ExecutionError::new(format!(
                    "Coinbase reported an order/fill this strategy did not place \
                     (order_id={}, client_order_id={}, status={}, filled={})",
                    update.order_id, update.client_order_id, status, cum_qty
                )));
            }
            return Ok(Vec::new());
        };

        if !update.client_order_id.is_empty()
            && self.by_client_id.get(&update.client_order_id) != Some(&internal_id)
        {
            return Err(ExecutionError::new("conflicting Coinbase client order ID"));
        }
        self.bind(&internal_id, &update.order_id)?;
        let order = self
            .orders
            .get_mut(&internal_id)
            .expect("mapped Coinbase order");
        let terminal = matches!(
            status.as_str(),
            "FILLED" | "CANCELLED" | "EXPIRED" | "FAILED"
        );
        if order.live.complete() {
            order.live.closure().check(!terminal, steps, stamp)?;
            return Ok(vec![]);
        }
        let mut events = vec![];

        // Check whether this is an immediate post-only reject or failure
        // before any fill or resting ack. Only classify CANCELLED as
        // PostOnlyWouldCross when the venue's reason actually says so, so a
        // recovery-cancelled unacknowledged post-only order is not misclassified.
        let immediate_post_only_reject = !order.live.accepted()
            && status == "CANCELLED"
            && steps == 0
            && (is_post_only_reason(&update.cancel_reason)
                || is_post_only_reason(&update.reject_reason));

        let immediate_failure = !order.live.accepted() && status == "FAILED" && steps == 0;

        if immediate_post_only_reject || immediate_failure {
            let reason = if immediate_post_only_reject {
                RejectReason::PostOnlyWouldCross(
                    non_empty_reason(&update.cancel_reason, &update.reject_reason)
                        .unwrap_or_else(|| "post-only order would cross".into()),
                )
            } else {
                let detail = non_empty_reason(&update.reject_reason, &update.cancel_reason)
                    .unwrap_or_else(|| "order failed".into());
                classify_create_failure(&detail, "")
            };
            refuse(
                &mut order.live,
                &order.client_order_id,
                reason,
                stamp,
                &mut events,
            )?;
            self.ledger.retire(&order.live);
            return Ok(events);
        }
        if status == "EXPIRED" {
            order.live.cancel_refused();
        }
        let client = &order.client_order_id;
        let accepted = order.live.venue().map(|_| stamp);
        order.live.report(
            client,
            steps,
            terminal.then_some(stamp),
            accepted,
            &mut events,
        )?;
        let delta = steps.saturating_sub(order.live.executed());
        if delta > 0 {
            let delta_qty = delta as f64 * self.units.base_increment;
            let avg_price = parse_non_neg(&update.avg_price);
            let raw_filled_value = parse_non_neg(&update.filled_value);
            let synthesized_value = raw_filled_value <= 0.0;
            let filled_value = if synthesized_value {
                cum_qty * avg_price
            } else {
                raw_filled_value
            };
            let delta_value = filled_value - order.reported_filled_value;
            let mut fill_price = if delta_value > 0.0 && delta_qty > 0. {
                delta_value / delta_qty
            } else if avg_price > 0.0 {
                avg_price
            } else {
                order.price
            };
            // Guard against rounding drift when filled_value was synthesized
            // from rounded avg_price across multiple partial fills.
            if synthesized_value && avg_price > 0.0 {
                let out_of_bounds = match order.live.side() {
                    Side::Buy => fill_price > order.price + 1e-9,
                    Side::Sell => fill_price < order.price - 1e-9,
                };
                if out_of_bounds {
                    fill_price = avg_price;
                }
            }
            let total_fees = parse_non_neg(&update.total_fees);
            let delta_fee = (total_fees - order.reported_total_fees).max(0.0);

            let liquidity = if order.post_only {
                FillLiquidity::Passive
            } else if order.live.ioc() {
                FillLiquidity::Aggressive
            } else {
                FillLiquidity::Unknown
            };
            let venue = order.live.venue().unwrap_or(client);
            let side = order.live.side();
            let id = format!("{venue}:{}", order.fill_seq + 1);
            order.live.execute(
                client,
                Execution {
                    id,
                    steps: delta,
                    side,
                    price: fill_price,
                    quantity: delta_qty,
                    fee_quote: delta_fee,
                    liquidity,
                    at: fill_stamp,
                },
                &mut events,
            )?;
            order.reported_filled_value = filled_value.max(order.reported_filled_value);
            order.reported_total_fees = total_fees.max(order.reported_total_fees);
            order.fill_seq += 1;
            self.net_filled_base += match side {
                Side::Buy => delta_qty,
                Side::Sell => -delta_qty,
            };
        }
        self.ledger.retire(&order.live);
        Ok(events)
    }
}

/// End an order Coinbase refused. An IOC refused for lack of liquidity
/// (`INVALID_NO_LIQUIDITY`, `PREVIEW_INVALID_NO_LIQUIDITY`) missed: it
/// expires, so it does not count toward stopping the strategy.
fn refuse(
    live: &mut LiveOrder,
    client: &str,
    reason: RejectReason,
    at: Stamp,
    events: &mut Vec<VenueEvent>,
) -> Result<(), ExecutionError> {
    if live.ioc() && reason.message().contains("INVALID_NO_LIQUIDITY") {
        live.cancel_refused();
        return live.report(client, 0, Some(at), None, events);
    }
    live.reject(reason, at, events)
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
