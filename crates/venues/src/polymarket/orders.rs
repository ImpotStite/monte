//! Order state tracker and event decoder for Polymarket CLOB live order entry.
//!
//! Tracks active orders (`InternalOrderId <-> venue_order_id`), deduplicates
//! fills across Polymarket NEX's User WebSocket `trade` lifecycle (`MATCHED` ->
//! `CONFIRMED` / `FAILED`, where `FAILED` is non-terminal and can retry to
//! `CONFIRMED`) and REST `GET /data/trades` reconciliation, and converts
//! `POST /order`, `DELETE /order`, `DELETE /cancel-market-orders`, and User
//! WebSocket `order`/`trade` messages into [`VenueEvent`]s.

use super::rest::{
    CancelOrdersResponse, MakerOrderRecord, OpenOrderRecord, PostOrderResponse, TakerFeeCurve,
    TradeRecord, classify_cancel_reject, classify_submit_reject, deserialize_null_default,
};
use crate::worker::{VenueEvent, now_timestamp_ns};
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId};
use monte_execution::{
    ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

const SHARE_ATOM: f64 = 1e-6;

/// Parsed User WebSocket `order` event (`event_type == "order"`).
#[derive(Clone, Debug, Deserialize)]
pub struct WsOrderMessage {
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub market: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub asset_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub price: String,
    #[serde(
        rename = "type",
        default,
        deserialize_with = "deserialize_null_default"
    )]
    pub msg_type: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub original_size: Option<String>,
    #[serde(default)]
    pub size_matched: Option<String>,
    #[serde(default)]
    pub timestamp: Option<Value>,
}

/// Parsed User WebSocket `trade` event (`event_type == "trade"`).
#[derive(Clone, Debug, Deserialize)]
pub struct WsTradeMessage {
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub market: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub asset_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub size: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub price: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status: String,
    #[serde(default)]
    pub taker_order_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub maker_orders: Vec<MakerOrderRecord>,
    #[serde(default)]
    pub trader_side: Option<String>,
    #[serde(default)]
    pub transaction_hash: Option<String>,
    #[serde(default)]
    pub match_time_micro: Option<String>,
    #[serde(default, alias = "match_time")]
    pub matchtime: Option<Value>,
    #[serde(default)]
    pub timestamp: Option<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeferredClose {
    LeftBook,
    CancelAccepted {
        timestamp: Timestamp,
        venue_ts: Option<Timestamp>,
    },
}

#[derive(Clone, Debug)]
struct TrackedOrder {
    core: crate::recovery::Order,
    /// USDC an IOC buy has left. It ends when that is spent, not at a number
    /// of shares: a price below its limit brings more than were ordered.
    usdc_left: Option<f64>,
    close_on_last_trade_id: bool,
    expected_trade_ids: HashSet<String>,
    /// Capture the outcome when the venue confirms closure. Later cancel
    /// attempts can change cancel_requested while fills are still in flight.
    deferred_close: Option<DeferredClose>,
}

impl TrackedOrder {
    fn observe_matched(&mut self, size: Option<&str>) -> Result<bool, ExecutionError> {
        let Some(size) = size.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(false);
        };
        let value = size
            .parse::<f64>()
            .map_err(|_| ExecutionError::new("invalid Polymarket matched size"))?;
        let lots = crate::recovery::driver::size(value, SHARE_ATOM)?;
        self.core
            .fills
            .observe(self.core.quantity, lots, false)
            .map_err(ExecutionError::new)?;
        Ok(lots > 0)
    }

    fn awaiting_fills(&self) -> bool {
        self.core.fills.missing() || !self.expected_trade_ids.is_empty()
    }

    fn defer_close(&mut self, timestamp: Timestamp, venue_ts: Option<Timestamp>) -> bool {
        if !self.awaiting_fills() {
            return false;
        }
        self.deferred_close
            .get_or_insert(if self.core.cancel_pending {
                DeferredClose::CancelAccepted {
                    timestamp,
                    venue_ts,
                }
            } else {
                DeferredClose::LeftBook
            });
        true
    }

    /// REST and the user stream can report closure before the final trades.
    fn close_or_defer(
        &mut self,
        timestamp: Timestamp,
        venue_ts: Option<Timestamp>,
    ) -> Vec<VenueEvent> {
        if self.defer_close(timestamp, venue_ts) {
            return Vec::new();
        }
        let internal_order_id = self.core.id.clone();
        let event = if self.core.cancel_pending {
            OrderEvent::CancelAccepted {
                timestamp,
                internal_order_id,
                transaction_hash: None,
            }
        } else {
            OrderEvent::Expired {
                timestamp,
                internal_order_id,
                transaction_hash: None,
            }
        };
        self.core.retire();
        vec![wrap_event(event, venue_ts)]
    }
}

struct TradeLeg {
    key: (String, String),
    fills: crate::recovery::FillProgress,
    fill_id: String,
    liquidity: FillLiquidity,
    price: f64,
    quantity: f64,
    fee_quote: f64,
}

/// Tracks every order placed in this session and decodes Polymarket REST & WS
/// events into `VenueEvent`s.
pub struct PolymarketOrderTracker {
    token_id: String,
    condition_id: String,
    owner: Option<String>,
    by_venue_id: HashMap<String, TrackedOrder>,
    venue_id_by_internal: HashMap<InternalOrderId, String>,
    /// Deduplication keys `(trade_id, venue_order_id)` for already-emitted fills.
    seen_fills: HashSet<(String, String)>,
    /// Trade IDs seen before startup or already accounted for.
    ignored_trade_ids: HashSet<String>,
    /// Our trade IDs that reported non-terminal `FAILED` and have not yet
    /// transitioned to `CONFIRMED`, mapped to first-seen time.
    failed_trades: HashMap<String, Instant>,
    confirmed_trades: HashSet<String>,
    /// Net position change from our own fills in this session (in outcome
    /// shares, for balance reconciliation).
    session_net_fill_qty: f64,
    taker_fee: TakerFeeCurve,
}

impl PolymarketOrderTracker {
    pub fn new(token_id: String, condition_id: String) -> Self {
        Self {
            token_id,
            condition_id,
            owner: None,
            by_venue_id: HashMap::new(),
            venue_id_by_internal: HashMap::new(),
            seen_fills: HashSet::new(),
            ignored_trade_ids: HashSet::new(),
            failed_trades: HashMap::new(),
            confirmed_trades: HashSet::new(),
            session_net_fill_qty: 0.0,
            taker_fee: TakerFeeCurve::default(),
        }
    }

    pub(super) fn with_taker_fee(mut self, taker_fee: TakerFeeCurve) -> Self {
        self.taker_fee = taker_fee;
        self
    }

    /// Maker legs identify their owner by the API key used to submit the order.
    pub(super) fn with_owner(mut self, owner: String) -> Self {
        self.owner = Some(owner);
        self
    }

    /// Return trade IDs that reported `FAILED` and have remained unconfirmed
    /// for at least `grace`.
    pub fn expired_failed_trades(&self, now: Instant, grace: Duration) -> Vec<String> {
        let mut expired: Vec<String> = self
            .failed_trades
            .iter()
            .filter(|(_, first_seen)| now.saturating_duration_since(**first_seen) >= grace)
            .map(|(id, _)| id.clone())
            .collect();
        expired.sort();
        expired
    }

    pub fn oldest_failed_trade(&self) -> Option<Instant> {
        self.failed_trades.values().copied().min()
    }

    /// A late FAILED can still arrive for a MATCHED fill. Keep its original
    /// match time in the next REST query even if opposing fills net to zero.
    pub(super) fn all_fills_confirmed(&self) -> bool {
        self.by_venue_id
            .values()
            .all(|o| o.expected_trade_ids.is_empty())
            && self
                .seen_fills
                .iter()
                .all(|(id, _)| self.confirmed_trades.contains(id))
    }

    /// Record trade IDs that already existed before this session started so
    /// reconnect reconciliation never mistakes historical fills for unknown fills.
    pub fn seed_existing_trades(&mut self, trades: &[TradeRecord]) {
        for trade in trades {
            self.ignored_trade_ids.insert(trade.id.clone());
        }
    }

    pub fn venue_order_id(&self, internal_id: &InternalOrderId) -> Option<&str> {
        self.venue_id_by_internal
            .get(internal_id)
            .map(String::as_str)
    }

    pub(super) fn exposure(
        &self,
    ) -> Result<crate::recovery::Exposure, monte_execution::ExecutionError> {
        let mut e = crate::recovery::Exposure::default();
        for order in self.by_venue_id.values().filter(|o| o.core.active()) {
            e.track(&order.core.id, order.core.tracked(SHARE_ATOM))?;
        }
        Ok(e)
    }

    pub fn has_open_orders(&self) -> bool {
        self.by_venue_id
            .values()
            .any(|o| o.core.active() || !o.expected_trade_ids.is_empty())
    }

    pub fn open_venue_order_ids(&self) -> Vec<String> {
        self.by_venue_id
            .iter()
            .filter(|(_, o)| o.core.active())
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub fn session_net_fill_qty(&self) -> f64 {
        self.session_net_fill_qty
    }

    /// Mark an order as having a cancel in flight so its cancellation emits
    /// `CancelAccepted` rather than an unsolicited `Expired`.
    pub fn mark_cancel_requested(&mut self, internal_id: &InternalOrderId) -> Option<String> {
        let venue_id = self.venue_id_by_internal.get(internal_id)?.clone();
        if let Some(order) = self.by_venue_id.get_mut(&venue_id) {
            order.core.cancel_pending = true;
        }
        Some(venue_id)
    }

    /// Clear `cancel_requested` after a definitive HTTP cancel failure so a
    /// subsequent unsolicited exchange cancellation emits `Expired`.
    pub fn clear_cancel_requested(&mut self, internal_id: &InternalOrderId) {
        if let Some(venue_id) = self.venue_id_by_internal.get(internal_id)
            && let Some(order) = self.by_venue_id.get_mut(venue_id)
        {
            order.core.cancel_pending = false;
        }
    }

    /// Mark all listed internal orders as having a cancel requested (for `CancelAll`).
    pub fn mark_cancel_all_requested(&mut self, internal_ids: &[InternalOrderId]) {
        for id in internal_ids {
            let _ = self.mark_cancel_requested(id);
        }
    }

    /// Process a failed `DELETE /cancel-market-orders` call for `WorkerCommand::CancelAll`.
    pub fn on_cancel_all_error(
        &mut self,
        requested: &[InternalOrderId],
        reason: RejectReason,
        timestamp: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        for internal_id in requested {
            if let Some(venue_id) = self.venue_id_by_internal.get(internal_id)
                && let Some(order) = self.by_venue_id.get(venue_id)
                && (!order.core.active() || order.deferred_close.is_some())
            {
                continue;
            }
            self.clear_cancel_requested(internal_id);
            events.push(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp,
                internal_order_id: internal_id.clone(),
                reason: reason.clone(),
                transaction_hash: None,
            }));
        }
        events
    }

    /// Process the synchronous `POST /order` response.
    pub fn on_post_order_response(
        &mut self,
        request: &SubmitOrderRequest,
        resp: PostOrderResponse,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let now = now_timestamp_ns();
        if !resp.success || resp.order_id.trim().is_empty() {
            let msg = resp
                .error_msg
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("order rejected (status={})", resp.status));
            let reason = classify_submit_reject(None, &msg);
            return Ok(vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            })]);
        }

        let venue_id = resp.order_id.trim().to_owned();
        let status_lower = resp.status.to_ascii_lowercase();
        let is_ioc = matches!(request.order_type, OrderType::Ioc)
            || matches!(request.time_in_force, TimeInForce::Ioc);
        let expected_trade_ids: HashSet<String> = resp
            .trade_ids
            .into_iter()
            .filter(|id| !id.trim().is_empty())
            .collect();
        let mut quantity = crate::recovery::driver::size(request.quantity, SHARE_ATOM)?;
        // The venue takes whole cents, rounded down. The 1e-6 keeps an exact
        // cent amount from losing a cent to float error.
        let usdc_left = (is_ioc && request.side == Side::Buy)
            .then(|| (request.quantity * request.price * 100.0 + 1e-6).floor() / 100.0);
        if usdc_left.is_some() {
            // The most shares it can bring, at the lowest price of 0.0001.
            quantity = quantity.saturating_mul(10_000);
        }
        let mut core = crate::recovery::Order::submitted_lots(
            request.internal_order_id.clone(),
            request.side,
            quantity,
            is_ioc,
        );
        core.state = crate::recovery::OrderState::Accepted(VenueOrderId::from(venue_id.clone()));
        let tracked = TrackedOrder {
            core,
            usdc_left,
            close_on_last_trade_id: is_ioc && !expected_trade_ids.is_empty(),
            expected_trade_ids,
            deferred_close: None,
        };
        self.venue_id_by_internal
            .insert(request.internal_order_id.clone(), venue_id.clone());
        self.by_venue_id.insert(venue_id.clone(), tracked);

        let mut events = vec![VenueEvent::local(OrderEvent::Accepted {
            timestamp: now,
            internal_order_id: request.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(venue_id.clone()),
            transaction_hash: resp.transaction_hashes.first().cloned(),
        })];

        // If an IOC/FAK order matched nothing (`unmatched` or immediate `canceled`),
        // it leaves the book immediately.
        if status_lower == "unmatched" || (is_ioc && status_lower == "canceled") {
            if let Some(order) = self.by_venue_id.get_mut(&venue_id) {
                order.core.retire();
            }
            events.push(VenueEvent::local(OrderEvent::Expired {
                timestamp: now,
                internal_order_id: request.internal_order_id.clone(),
                transaction_hash: None,
            }));
        }

        Ok(events)
    }

    /// Process a `DELETE /order` response.
    pub fn on_cancel_order_response(
        &mut self,
        internal_id: &InternalOrderId,
        venue_id: &str,
        resp: CancelOrdersResponse,
    ) -> Vec<VenueEvent> {
        let now = now_timestamp_ns();
        if resp.canceled.iter().any(|id| id == venue_id) {
            if let Some(order) = self.by_venue_id.get_mut(venue_id) {
                if !order.core.active() || order.defer_close(now, None) {
                    return Vec::new();
                }
                order.core.retire();
            }
            return vec![VenueEvent::local(OrderEvent::CancelAccepted {
                timestamp: now,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            })];
        }
        if let Some(reason_msg) = resp.not_canceled.get(venue_id) {
            if let Some(order) = self.by_venue_id.get_mut(venue_id) {
                order.core.cancel_pending = false;
            }
            let reason = classify_cancel_reject(None, reason_msg);
            return vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: internal_id.clone(),
                reason,
                transaction_hash: None,
            })];
        }
        // Empty canceled + empty not_canceled can happen if the order already left the book.
        if let Some(order) = self.by_venue_id.get_mut(venue_id) {
            if !order.core.active() {
                return Vec::new();
            }
            order.core.cancel_pending = false;
        }
        vec![VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: internal_id.clone(),
            reason: RejectReason::OrderNotLive("order not returned in cancel response".to_owned()),
            transaction_hash: None,
        })]
    }

    /// Process a `DELETE /cancel-market-orders` response for `WorkerCommand::CancelAll`.
    pub fn on_cancel_all_response(
        &mut self,
        requested: &[InternalOrderId],
        resp: CancelOrdersResponse,
    ) -> Vec<VenueEvent> {
        let now = now_timestamp_ns();
        let canceled_set: HashSet<&str> = resp.canceled.iter().map(String::as_str).collect();
        let mut events = Vec::new();
        for venue_id in &resp.canceled {
            if let Some(order) = self.by_venue_id.get_mut(venue_id)
                && order.core.active()
            {
                // A placement can finish after shutdown selected its cancels.
                // The market-wide request removes that order too.
                events.extend(order.close_or_defer(now, None));
            }
        }

        for internal_id in requested {
            let Some(venue_id) = self.venue_id_by_internal.get(internal_id).cloned() else {
                events.push(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now,
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::OrderNotLive("unknown venue order ID".to_owned()),
                    transaction_hash: None,
                }));
                continue;
            };
            if canceled_set.contains(venue_id.as_str()) {
                continue;
            }
            if let Some(order) = self.by_venue_id.get(&venue_id)
                && (!order.core.active() || order.deferred_close.is_some())
            {
                continue;
            }
            self.clear_cancel_requested(internal_id);
            let reason = resp
                .not_canceled
                .get(&venue_id)
                .map(|msg| classify_cancel_reject(None, msg))
                .unwrap_or_else(|| {
                    RejectReason::OrderNotLive(
                        "order not canceled by cancel-market-orders".to_owned(),
                    )
                });
            events.push(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: internal_id.clone(),
                reason,
                transaction_hash: None,
            }));
        }

        events
    }

    /// Process a User WebSocket `order` event.
    pub fn on_ws_order(&mut self, msg: &WsOrderMessage) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !msg.asset_id.is_empty() && msg.asset_id != self.token_id {
            return Ok(Vec::new());
        }
        let Some(order) = self.by_venue_id.get_mut(&msg.id) else {
            // Order from before startup or another strategy is ignored on placement/cancel
            // if we never placed it, except an active placement in our market that we
            // did not place is fatal.
            if msg.msg_type.eq_ignore_ascii_case("PLACEMENT") {
                return Err(ExecutionError::new(format!(
                    "Polymarket reported order placement {} in {} that this strategy did not place",
                    msg.id, self.token_id
                )));
            }
            return Ok(Vec::new());
        };
        if !order.core.active() {
            return Ok(Vec::new());
        }
        let venue_ts = parse_ws_timestamp_ns(msg.timestamp.as_ref());
        let event_ts = venue_ts.unwrap_or_else(now_timestamp_ns);
        let msg_type = msg.msg_type.to_ascii_uppercase();
        let status = msg.status.as_deref().unwrap_or("").to_ascii_uppercase();

        order.observe_matched(msg.size_matched.as_deref())?;
        if msg_type == "CANCELLATION"
            || status == "CANCELED"
            || status == "CANCELLED"
            || status == "INVALID"
        {
            // A partial IOC or dust cancellation can have status MATCHED.
            return Ok(order.close_or_defer(event_ts, venue_ts));
        }

        Ok(Vec::new())
    }

    /// Process a User WebSocket `trade` event.
    pub fn on_ws_trade(&mut self, msg: &WsTradeMessage) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !msg.market.is_empty()
            && !msg.market.eq_ignore_ascii_case(&self.condition_id)
            && !msg.asset_id.is_empty()
            && msg.asset_id != self.token_id
        {
            return Ok(Vec::new());
        }
        let venue_ts = parse_trade_timestamp_ns(
            msg.match_time_micro.as_deref(),
            msg.matchtime.as_ref(),
            msg.timestamp.as_ref(),
        );
        self.apply_trade(
            &msg.id,
            &msg.status,
            &msg.asset_id,
            &msg.side,
            &msg.price,
            &msg.size,
            msg.taker_order_id.as_deref(),
            &msg.maker_orders,
            msg.trader_side.as_deref(),
            msg.transaction_hash.as_deref(),
            venue_ts,
        )
    }

    /// Reconcile a REST `TradeRecord` after a WebSocket disconnect.
    pub fn reconcile_trade(
        &mut self,
        trade: &TradeRecord,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.ignored_trade_ids.contains(&trade.id) {
            return Ok(Vec::new());
        }
        let venue_ts = parse_trade_timestamp_ns(
            trade.match_time_micro.as_deref(),
            trade.match_time.as_ref(),
            trade.last_update.as_ref(),
        );
        self.apply_trade(
            &trade.id,
            &trade.status,
            &trade.asset_id,
            &trade.side,
            &trade.price,
            &trade.size,
            Some(&trade.taker_order_id),
            &trade.maker_orders,
            trade.trader_side.as_deref(),
            trade.transaction_hash.as_deref(),
            venue_ts,
        )
    }

    /// Reconcile one tracked open order against `GET /data/order/{id}` after a disconnect.
    pub fn reconcile_order_status(
        &mut self,
        venue_id: &str,
        record: Option<&OpenOrderRecord>,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(order) = self.by_venue_id.get_mut(venue_id) else {
            return Ok(Vec::new());
        };
        if !order.core.active() {
            return Ok(Vec::new());
        }
        let now = now_timestamp_ns();
        let status = record
            .map(|r| r.status.to_ascii_uppercase())
            .unwrap_or_else(|| "CANCELED".to_owned());
        let has_size = order.observe_matched(record.map(|r| r.size_matched.as_str()))?;
        if matches!(status.as_str(), "LIVE" | "OPEN" | "DELAYED") {
            return Ok(Vec::new());
        }
        // Without any matched size, MATCHED may still represent a full fill.
        if status == "MATCHED" && !has_size {
            return Ok(Vec::new());
        }
        Ok(order.close_or_defer(now, None))
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_trade(
        &mut self,
        trade_id: &str,
        status: &str,
        asset_id: &str,
        _side_str: &str,
        price_str: &str,
        size_str: &str,
        taker_order_id: Option<&str>,
        maker_orders: &[MakerOrderRecord],
        trader_side: Option<&str>,
        tx_hash: Option<&str>,
        venue_ts: Option<Timestamp>,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        // REST prefixes the statuses that the user stream sends bare.
        let status = status.to_ascii_uppercase().replace("TRADE_STATUS_", "");
        // Mint/Merge trades can name the complementary token at the top
        // level. Check every owned leg, even when another leg is tracked.
        if matches!(
            status.as_str(),
            "FAILED" | "MATCHED" | "MINED" | "CONFIRMED"
        ) && !self.ignored_trade_ids.contains(trade_id)
            && let Some(owner) = &self.owner
            && maker_orders.iter().any(|leg| {
                leg.asset_id == self.token_id
                    && leg.owner.as_ref() == Some(owner)
                    && !self.by_venue_id.contains_key(&leg.order_id)
            })
        {
            return Err(ExecutionError::new(format!(
                "Polymarket reported trade {trade_id} for an unknown maker order on token {}",
                self.token_id
            )));
        }
        match status.as_str() {
            "FAILED" => {
                // FAILED can precede MATCHED. Track known legs even before
                // their first fill, and never regress a confirmed trade.
                if self.confirmed_trades.contains(trade_id)
                    || self.ignored_trade_ids.contains(trade_id)
                {
                    return Ok(Vec::new());
                }
                let mut ours = false;
                for id in taker_order_id
                    .into_iter()
                    .chain(maker_orders.iter().map(|m| m.order_id.as_str()))
                {
                    if let Some(order) = self.by_venue_id.get_mut(id) {
                        ours = true;
                        if !self
                            .seen_fills
                            .contains(&(trade_id.to_owned(), id.to_owned()))
                        {
                            order.expected_trade_ids.insert(trade_id.to_owned());
                        }
                    }
                }
                if ours || self.seen_fills.iter().any(|(id, _)| id == trade_id) {
                    self.failed_trades
                        .entry(trade_id.to_owned())
                        .or_insert_with(|| {
                            crate::events::order_state_unknown(
                                crate::polymarket::VENUE,
                                format_args!(
                                    "trade {trade_id} reported FAILED, awaiting confirmation"
                                ),
                            );
                            Instant::now()
                        });
                } else {
                    self.check_unknown_fill(trade_id, asset_id, trader_side, maker_orders)?;
                }
                return Ok(Vec::new());
            }
            "CONFIRMED" => {}
            "MATCHED" | "MINED" if !self.failed_trades.contains_key(trade_id) => {}
            _ => return Ok(Vec::new()),
        }
        let event_ts = venue_ts.unwrap_or_else(now_timestamp_ns);
        let tx = tx_hash
            .filter(|h| !h.trim().is_empty() && !h.chars().all(|c| c == '0' || c == 'x'))
            .map(str::to_owned);
        // Validate every local leg before changing trade identity, settlement
        // status or position. A single trade can execute multiple orders.
        let mut legs: Vec<TradeLeg> = Vec::new();
        let mut matched_any = false;
        let mut incomplete = Vec::new();
        let mut stage = |id: &str,
                         price: &str,
                         size: &str,
                         maker: Option<usize>|
         -> Result<(), ExecutionError> {
            let Some(order) = self.by_venue_id.get(id) else {
                return Ok(());
            };
            matched_any = true;
            let key = (trade_id.to_owned(), id.to_owned());
            if self.seen_fills.contains(&key) {
                return Ok(());
            }
            if legs.iter().any(|other| other.key == key) {
                return Err(ExecutionError::new("duplicate Polymarket trade leg"));
            }
            let mut px = price.parse::<f64>().unwrap_or(0.);
            let qty = size.parse::<f64>().unwrap_or(0.);
            if !(px.is_finite() && px > 0. && qty.is_finite() && qty > 0.) {
                incomplete.push(key);
                return Ok(());
            }
            let mut fills = order.core.fills;
            fills
                .execute(
                    order.core.quantity,
                    crate::recovery::driver::size(qty, SHARE_ATOM)?,
                )
                .map_err(ExecutionError::new)?;
            let (fill_id, liquidity, fee) = if let Some(idx) = maker {
                (
                    format!("{trade_id}:maker:{idx}"),
                    FillLiquidity::Passive,
                    0.,
                )
            } else {
                let fee;
                (px, fee) = match self.taker_price_and_fee(px, qty, maker_orders) {
                    Some(fill) => fill,
                    None => {
                        let fee = self.taker_fee.fee_quote(price, size).ok_or_else(|| {
                            ExecutionError::new(format!(
                                "invalid Polymarket taker fee for trade {trade_id}"
                            ))
                        })?;
                        (px, fee)
                    }
                };
                (format!("{trade_id}:taker"), FillLiquidity::Aggressive, fee)
            };
            legs.push(TradeLeg {
                key,
                fills,
                fill_id,
                liquidity,
                price: px,
                quantity: qty,
                fee_quote: fee,
            });
            Ok(())
        };
        if let Some(id) = taker_order_id.filter(|id| !id.is_empty()) {
            stage(id, price_str, size_str, None)?;
        }
        for (idx, maker) in maker_orders.iter().enumerate() {
            if !maker.asset_id.is_empty() && maker.asset_id != self.token_id {
                continue;
            }
            let price = if maker.price.trim().is_empty() {
                price_str
            } else {
                &maker.price
            };
            stage(&maker.order_id, price, &maker.matched_amount, Some(idx))?;
        }
        // Commit no fills from a partial message. Every local leg, including
        // the valid ones we staged, must still arrive before recovery drains.
        if !incomplete.is_empty() {
            for (trade, id) in incomplete
                .into_iter()
                .chain(legs.into_iter().map(|leg| leg.key))
            {
                self.by_venue_id
                    .get_mut(&id)
                    .expect("local trade leg")
                    .expected_trade_ids
                    .insert(trade);
            }
            return Ok(Vec::new());
        }
        if !matched_any {
            self.check_unknown_fill(trade_id, asset_id, trader_side, maker_orders)?;
        }
        if status == "CONFIRMED" {
            self.failed_trades.remove(trade_id);
            self.confirmed_trades.insert(trade_id.to_owned());
        }
        let mut events = Vec::new();
        for leg in legs {
            events.extend(self.record_fill(leg, tx.clone(), event_ts, venue_ts));
        }
        Ok(events)
    }

    /// Average price and total fee of a taker fill from the maker orders it
    /// matched, since the trade itself has one price for all of them. `None`
    /// unless their prices are valid and they add up to `quantity`.
    fn taker_price_and_fee(
        &self,
        trade_price: f64,
        quantity: f64,
        maker_orders: &[MakerOrderRecord],
    ) -> Option<(f64, f64)> {
        let mut matched = 0.0;
        let mut improvement = 0.0;
        let mut fee = 0.0;
        for maker in maker_orders {
            let mut price = maker.price.parse::<f64>().ok()?;
            let size = maker.matched_amount.parse::<f64>().ok()?;
            if !(price > 0.0 && price < 1.0 && size > 0.0) {
                return None;
            }
            // A Mint/Merge leg is priced in the other outcome.
            if !maker.asset_id.is_empty() && maker.asset_id != self.token_id {
                price = 1.0 - price;
            }
            matched += size;
            improvement += (price - trade_price) * size;
            fee += self
                .taker_fee
                .fee_quote(&maker.price, &maker.matched_amount)?;
        }
        ((matched - quantity).abs() < SHARE_ATOM / 2.0)
            .then_some((trade_price + improvement / quantity, fee))
    }

    fn check_unknown_fill(
        &self,
        trade_id: &str,
        asset_id: &str,
        trader_side: Option<&str>,
        maker_orders: &[MakerOrderRecord],
    ) -> Result<(), ExecutionError> {
        // For a Mint/Merge, the top-level asset belongs to the taker.
        // Only override that fallback when every identified leg of ours
        // explicitly belongs to another outcome.
        if trader_side.is_some_and(|side| side.eq_ignore_ascii_case("MAKER"))
            && let Some(owner) = &self.owner
        {
            let owns_leg = maker_orders
                .iter()
                .any(|leg| leg.owner.as_ref() == Some(owner));
            let could_be_ours = maker_orders.iter().any(|leg| {
                (leg.asset_id.is_empty() || leg.asset_id == self.token_id)
                    && leg
                        .owner
                        .as_ref()
                        .is_none_or(|id| id.is_empty() || id == owner)
            });
            if owns_leg && !could_be_ours {
                return Ok(());
            }
        }
        if asset_id == self.token_id
            && !self.ignored_trade_ids.contains(trade_id)
            && !matches!(trader_side, Some(s) if s.is_empty())
        {
            return Err(ExecutionError::new(format!(
                "Polymarket reported fill {trade_id} on token {} for an order this strategy did not place",
                self.token_id
            )));
        }

        Ok(())
    }

    fn record_fill(
        &mut self,
        leg: TradeLeg,
        transaction_hash: Option<String>,
        event_ts: Timestamp,
        venue_ts: Option<Timestamp>,
    ) -> Vec<VenueEvent> {
        let TradeLeg {
            key,
            fills,
            fill_id,
            liquidity,
            price,
            quantity,
            fee_quote,
        } = leg;
        let order = self
            .by_venue_id
            .get_mut(&key.1)
            .expect("validated trade leg");
        order.core.fills = fills;
        let expected_fill = order.expected_trade_ids.remove(&key.0);
        self.seen_fills.insert(key);
        let signed = match order.core.side {
            Side::Buy => quantity,
            Side::Sell => -quantity,
        };
        self.session_net_fill_qty += signed;
        let awaiting_fills = order.awaiting_fills();
        let full_fill = match &mut order.usdc_left {
            Some(left) => {
                *left -= price * quantity;
                // Covers how the venue rounds each match. A larger remainder
                // can still fill, so only the venue's close ends it.
                *left < 1e-4 && !awaiting_fills
            }
            None => order.core.fills.executed() == order.core.quantity,
        };
        // No IDs in the submit response means the fill count is unknown.
        let caught_up = !awaiting_fills;
        let close = if full_fill || caught_up {
            order.deferred_close.take()
        } else {
            None
        };
        let ioc_done =
            order.close_on_last_trade_id && expected_fill && caught_up && close.is_none();
        // A partial user cancel stays PendingCancel through the fill and
        // transitions to Canceled on the original acknowledgement below.
        let left_book = full_fill || ioc_done || close == Some(DeferredClose::LeftBook);
        if left_book || close.is_some() {
            order.core.retire();
        }
        let internal_order_id = order.core.id.clone();
        let mut out = vec![wrap_event(
            OrderEvent::Filled {
                timestamp: event_ts,
                internal_order_id: internal_order_id.clone(),
                fill_id,
                liquidity,
                side: order.core.side,
                price,
                quantity,
                fee_quote,
                transaction_hash,
                left_book,
            },
            venue_ts,
        )];
        if let Some(DeferredClose::CancelAccepted {
            timestamp,
            venue_ts,
        }) = close
            && !full_fill
        {
            out.push(wrap_event(
                OrderEvent::CancelAccepted {
                    timestamp,
                    internal_order_id,
                    transaction_hash: None,
                },
                venue_ts,
            ));
        }
        out
    }
}

fn wrap_event(event: OrderEvent, venue_ts: Option<Timestamp>) -> VenueEvent {
    match venue_ts {
        Some(_) => VenueEvent::venue(event),
        None => VenueEvent::local(event),
    }
}

fn parse_numeric_value(val: &Value) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        Some(u)
    } else if let Some(s) = val.as_str() {
        s.trim().parse::<u64>().ok()
    } else {
        None
    }
}

/// Parse Polymarket timestamp (seconds, milliseconds, or microseconds) to nanoseconds.
pub fn parse_ws_timestamp_ns(val: Option<&Value>) -> Option<Timestamp> {
    let raw = parse_numeric_value(val?)?;
    if raw == 0 {
        return None;
    }
    if raw < 100_000_000_000 {
        raw.checked_mul(1_000_000_000)
    } else if raw < 100_000_000_000_000 {
        raw.checked_mul(1_000_000)
    } else if raw < 100_000_000_000_000_000 {
        raw.checked_mul(1_000)
    } else {
        Some(raw)
    }
}

/// Prefer `match_time_micro` (Unix microseconds), falling back to `matchtime` / `timestamp`.
pub fn parse_trade_timestamp_ns(
    match_time_micro: Option<&str>,
    matchtime: Option<&Value>,
    timestamp: Option<&Value>,
) -> Option<Timestamp> {
    if let Some(micro_str) = match_time_micro
        && let Ok(us) = micro_str.trim().parse::<u64>()
        && us > 0
    {
        return us.checked_mul(1_000);
    }
    parse_ws_timestamp_ns(matchtime).or_else(|| parse_ws_timestamp_ns(timestamp))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::{ActorId, InstrumentId};

    const TOK: &str = "123456";
    const COND: &str = "0xcond";

    fn submit_req(
        id: &str,
        side: Side,
        order_type: OrderType,
        tif: TimeInForce,
        qty: f64,
    ) -> SubmitOrderRequest {
        SubmitOrderRequest {
            internal_order_id: InternalOrderId::new(id),
            actor_id: ActorId::new("a1"),
            instrument: InstrumentId::new("POLYMARKET.TEST_YES_00000000"),
            side,
            price: 0.80,
            quantity: qty,
            order_type,
            time_in_force: tif,
            post_only: false,
            timestamp: 1_000,
            reference_price: None,
        }
    }

    #[test]
    fn taker_fee_follows_the_market_curve_and_is_charged_in_usdc() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned())
            .with_taker_fee(TakerFeeCurve {
                rate: 0.05,
                exponent: 1.0,
            });
        let buy_req = submit_req("b1", Side::Buy, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        tracker
            .on_post_order_response(
                &buy_req,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xbuy".to_owned(),
                    status: "matched".to_owned(),
                    making_amount: "8".to_owned(),
                    taking_amount: "10".to_owned(),
                    transaction_hashes: vec![],
                    trade_ids: vec!["t-buy".to_owned()],
                },
            )
            .unwrap();
        // 10 shares * 0.05 * 0.80 * 0.20 = 0.08 USDC, on top of the 10 shares.
        let evs = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                price: "0.80".to_owned(),
                ..ws_fill("t-buy", "0xbuy", "10", "MATCHED")
            })
            .unwrap();
        assert_eq!(evs.len(), 1);
        match &evs[0].event {
            OrderEvent::Filled {
                liquidity,
                fee_quote,
                left_book,
                ..
            } => {
                assert_eq!(*liquidity, FillLiquidity::Aggressive);
                assert!((*fee_quote - 0.08).abs() < 1e-9);
                assert!(*left_book);
            }
            other => panic!("expected Filled, got {other:?}"),
        }
        assert_eq!(tracker.session_net_fill_qty(), 10.0);

        // The curve is symmetric, so selling at 0.20 costs the same.
        let sell_req = submit_req("s1", Side::Sell, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        tracker
            .on_post_order_response(
                &sell_req,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xsell".to_owned(),
                    status: "matched".to_owned(),
                    making_amount: "10".to_owned(),
                    taking_amount: "2".to_owned(),
                    transaction_hashes: vec![],
                    trade_ids: vec!["t-sell".to_owned()],
                },
            )
            .unwrap();
        let evs2 = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "SELL".to_owned(),
                price: "0.20".to_owned(),
                ..ws_fill("t-sell", "0xsell", "10", "MATCHED")
            })
            .unwrap();
        assert!(matches!(
            &evs2[..],
            [VenueEvent { event: OrderEvent::Filled { fee_quote, .. }, .. }]
                if (*fee_quote - 0.08).abs() < 1e-9
        ));
        assert_eq!(tracker.session_net_fill_qty(), 0.0);
    }

    #[test]
    fn a_taker_fill_over_several_prices_is_booked_at_their_average() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned())
            .with_taker_fee(TakerFeeCurve {
                rate: 0.05,
                exponent: 1.0,
            });
        let request = submit_req("b1", Side::Buy, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        accept_order(&mut tracker, request, "0xbuy", "live");
        let mut msg = trade("t1", "0xbuy", "MATCHED");
        msg["size"] = Value::from("10");
        msg["price"] = Value::from("0.60");
        // The second maker bought the other outcome at 0.40, so 0.60 here.
        msg["maker_orders"] = serde_json::json!([
            {"order_id": "m1", "asset_id": TOK, "matched_amount": "4", "price": "0.30"},
            {"order_id": "m2", "asset_id": "other", "matched_amount": "6", "price": "0.40"}
        ]);
        let events = tracker
            .on_ws_trade(&serde_json::from_value(msg).unwrap())
            .unwrap();
        let [
            VenueEvent {
                event:
                    OrderEvent::Filled {
                        price,
                        quantity,
                        fee_quote,
                        ..
                    },
                ..
            },
        ] = &events[..]
        else {
            panic!("expected one fill, got {events:?}");
        };
        assert_eq!(*quantity, 10.0);
        assert!((*price - 0.48).abs() < 1e-12, "{price}");
        // 4 * 0.05 * 0.30 * 0.70 + 6 * 0.05 * 0.60 * 0.40
        assert!((*fee_quote - 0.114).abs() < 1e-12, "{fee_quote}");
    }

    #[test]
    fn a_taker_fill_ignores_an_invalid_maker_price() {
        for bad in ["NaN", "inf", "-0.30", "0", "1.5"] {
            // Without a fee, nothing else reads the maker's price.
            let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
            let request = submit_req("b1", Side::Buy, OrderType::Ioc, TimeInForce::Ioc, 10.0);
            accept_order(&mut tracker, request, "0xbuy", "live");
            let mut msg = trade("t1", "0xbuy", "MATCHED");
            msg["size"] = Value::from("10");
            msg["price"] = Value::from("0.60");
            msg["maker_orders"] = serde_json::json!([
                {"order_id": "m1", "asset_id": TOK, "matched_amount": "10", "price": bad}
            ]);
            let events = tracker
                .on_ws_trade(&serde_json::from_value(msg).unwrap())
                .unwrap();
            let [
                VenueEvent {
                    event: OrderEvent::Filled { price, .. },
                    ..
                },
            ] = &events[..]
            else {
                panic!("expected one fill, got {events:?}");
            };
            assert_eq!(*price, 0.60, "{bad}");
        }
    }

    #[test]
    fn limit_ioc_and_multi_trade_fak_sweep_handle_left_book_and_unmatched() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        // (Limit, Ioc) returning status "canceled" emits Accepted + Expired.
        let req1 = submit_req("ioc-1", Side::Buy, OrderType::Limit, TimeInForce::Ioc, 10.0);
        let evs1 = tracker
            .on_post_order_response(
                &req1,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0x1".to_owned(),
                    status: "canceled".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec![],
                },
            )
            .unwrap();
        assert_eq!(evs1.len(), 2);
        assert!(matches!(evs1[0].event, OrderEvent::Accepted { .. }));
        assert!(matches!(evs1[1].event, OrderEvent::Expired { .. }));
        assert!(!tracker.has_open_orders());

        // Multi-trade FAK sweep keeps left_book = false until the last expected trade arrives.
        let req2 = submit_req("fak-2", Side::Buy, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        tracker
            .on_post_order_response(
                &req2,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0x2".to_owned(),
                    status: "matched".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec!["t1".to_owned(), "t2".to_owned()],
                },
            )
            .unwrap();
        let f1 = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                ..ws_fill("t1", "0x2", "4", "MATCHED")
            })
            .unwrap();
        assert!(matches!(
            f1[0].event,
            OrderEvent::Filled {
                left_book: false,
                ..
            }
        ));
        assert!(tracker.has_open_orders());

        let f2 = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                price: "0.51".to_owned(),
                ..ws_fill("t2", "0x2", "4", "MATCHED")
            })
            .unwrap();
        assert!(matches!(
            f2[0].event,
            OrderEvent::Filled {
                left_book: true,
                ..
            }
        ));
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn an_ioc_buy_below_its_limit_brings_more_shares_than_ordered() {
        use monte_actors::OrderIntent;
        use monte_execution::{OrderManager, OrderRequest, OrderStatus};

        for (status, trade_ids) in [("matched", vec!["t1", "t2"]), ("delayed", vec![])] {
            let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
            let mut manager = OrderManager::new("s");
            let OrderRequest::Submit(request) = manager
                .apply_intents(
                    [OrderIntent::SubmitIoc {
                        actor_id: "aggressor".into(),
                        instrument: InstrumentId::from("POLYMARKET.TEST"),
                        side: Side::Buy,
                        limit_price: 0.80,
                        quantity: 10.0,
                    }],
                    10,
                )
                .unwrap()
                .remove(0)
            else {
                panic!("expected submit")
            };
            let response = serde_json::from_value(serde_json::json!({
                "success": true, "orderID": "pm", "status": status, "tradeIDs": trade_ids
            }))
            .unwrap();
            for ev in tracker.on_post_order_response(&request, response).unwrap() {
                manager.apply_order_event(ev.event).unwrap();
            }
            for (id, size, order_status) in [
                ("t1", "10.4", OrderStatus::Resting),
                ("t2", "5.6", OrderStatus::Filled),
            ] {
                for ev in tracker
                    .on_ws_trade(&ws_fill(id, "pm", size, "MATCHED"))
                    .unwrap()
                {
                    manager.apply_order_event(ev.event).unwrap();
                }
                let order = manager.live_order(&request.internal_order_id).unwrap();
                assert_eq!(order.status, order_status, "{status} {id}");
            }
            let order = manager.live_order(&request.internal_order_id).unwrap();
            assert_eq!(order.filled_quantity, 16.0);
            assert_eq!(tracker.session_net_fill_qty(), 16.0);
            assert!(!tracker.has_open_orders());
        }
    }

    #[test]
    fn a_delayed_ioc_buy_stays_open_until_its_whole_cents_are_spent() {
        // Limit price, quantity, then the fills that spend its USDC.
        for (limit, quantity, fills) in [
            (0.80, 10.0, vec![("0.80", "9.99"), ("0.80", "0.01")]),
            (0.80, 10.0, vec![("0.50", "15.99"), ("0.50", "0.01")]),
            (0.80, 10.0, vec![("0.70", "11.428571")]),
            // 5.2052 USDC is sent as 5.20.
            (0.52, 10.01, vec![("0.52", "10")]),
            // In floats this is just under 57 USDC.
            (0.57, 100.0, vec![("0.57", "100")]),
        ] {
            let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
            let mut request = submit_req(
                "pm-1",
                Side::Buy,
                OrderType::Limit,
                TimeInForce::Ioc,
                quantity,
            );
            request.price = limit;
            accept_order(&mut tracker, request, "pm", "delayed");
            for (i, (price, size)) in fills.iter().enumerate() {
                let mut fill = ws_fill(&format!("t{i}"), "pm", size, "MATCHED");
                fill.price = (*price).to_owned();
                let events = tracker.on_ws_trade(&fill).unwrap();
                let last = i + 1 == fills.len();
                assert!(
                    matches!(&events[..], [VenueEvent { event: OrderEvent::Filled { left_book, .. }, .. }] if *left_book == last),
                    "{limit} {quantity} fill {i}: {events:?}"
                );
                assert_eq!(tracker.has_open_orders(), !last);
            }
        }
    }

    #[test]
    fn an_ioc_buy_waits_for_shares_the_venue_already_reported() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let request = submit_req("pm-1", Side::Buy, OrderType::Limit, TimeInForce::Ioc, 10.0);
        accept_order(&mut tracker, request, "pm", "delayed");
        let update = serde_json::from_value(serde_json::json!({
            "id": "pm", "type": "UPDATE", "size_matched": "10", "asset_id": TOK
        }))
        .unwrap();
        tracker.on_ws_order(&update).unwrap();
        // 0.00008 USDC is left, within rounding, but 0.0001 share is missing.
        for (id, size, open) in [("t1", "9.9999", true), ("t2", "0.0001", false)] {
            let mut fill = ws_fill(id, "pm", size, "MATCHED");
            fill.price = "0.80".to_owned();
            assert_eq!(tracker.on_ws_trade(&fill).unwrap().len(), 1);
            assert_eq!(tracker.has_open_orders(), open, "{id}");
        }
    }

    #[test]
    fn failed_settlement_unknown_placement_and_unknown_fill_are_fatal() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        // Unknown PLACEMENT in our token is fatal.
        let err = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xstranger".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "PLACEMENT".to_owned(),
                status: Some("LIVE".to_owned()),
                original_size: None,
                size_matched: None,
                timestamp: None,
            })
            .unwrap_err();
        assert!(err.to_string().contains("did not place"));

        // Unknown fill in our token is fatal.
        let err2 = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                ..ws_fill("t-unknown", "0xstranger", "5", "MATCHED")
            })
            .unwrap_err();
        assert!(err2.to_string().contains("did not place"));

        // On Polymarket NEX, FAILED settlement after MATCHED is non-terminal:
        // it must not kill the strategy, and a subsequent CONFIRMED (even with
        // a new tx hash) is deduplicated cleanly.
        let req = submit_req("g1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker
            .on_post_order_response(
                &req,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xg1".to_owned(),
                    status: "live".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec![],
                },
            )
            .unwrap();
        let filled = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                ..ws_fill("t-fail", "0xg1", "5", "MATCHED")
            })
            .unwrap();
        assert_eq!(filled.len(), 1);
        let failed = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                ..ws_fill("t-fail", "0xg1", "5", "FAILED")
            })
            .unwrap();
        assert!(failed.is_empty());
        let confirmed = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                transaction_hash: Some("0xnewtxhash".to_owned()),
                ..ws_fill("t-fail", "0xg1", "5", "CONFIRMED")
            })
            .unwrap();
        assert!(confirmed.is_empty());
    }

    #[test]
    fn nex_invalid_status_and_cancellation_before_trade_fills() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());

        // 1. Exchange-removed order with status INVALID transitions to terminal Expired.
        let req1 = submit_req("inv-1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker
            .on_post_order_response(
                &req1,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xinv1".to_owned(),
                    status: "live".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec![],
                },
            )
            .unwrap();
        let evs = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xinv1".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "UPDATE".to_owned(),
                status: Some("INVALID".to_owned()),
                original_size: Some("5".to_owned()),
                size_matched: Some("0".to_owned()),
                timestamp: None,
            })
            .unwrap();
        assert_eq!(evs.len(), 1);
        assert!(matches!(evs[0].event, OrderEvent::Expired { .. }));
        assert!(!tracker.has_open_orders());

        // 2. CANCELLATION (status MATCHED, size_matched 4.0) arriving BEFORE the
        // trade fill defers closing the order until the fill arrives, then marks
        // left_book = true on the fill without emitting Expired before Filled.
        let req2 = submit_req("stp-1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 10.0);
        tracker
            .on_post_order_response(
                &req2,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xstp1".to_owned(),
                    status: "live".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec![],
                },
            )
            .unwrap();
        let deferred = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xstp1".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "CANCELLATION".to_owned(),
                status: Some("MATCHED".to_owned()),
                original_size: Some("10".to_owned()),
                size_matched: Some("4".to_owned()),
                timestamp: None,
            })
            .unwrap();
        assert!(deferred.is_empty());
        assert!(tracker.has_open_orders());

        let fill = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                ..ws_fill("t-stp-1", "0xstp1", "4", "MATCHED")
            })
            .unwrap();
        assert_eq!(fill.len(), 1);
        assert!(matches!(
            fill[0].event,
            OrderEvent::Filled {
                left_book: true,
                quantity,
                ..
            } if (quantity - 4.0).abs() < 1e-9
        ));
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn generated_native_recovery_history() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        track_order(&mut tracker, "test", Side::Buy, TimeInForce::Gtc);
        tracker.exposure().unwrap().replay(3.);
    }

    #[test]
    fn generated_settlement_through_live_handlers_and_recovery() {
        use crate::recovery::generated::Fact;
        use crate::recovery::native::{Book, Recovery};
        use crate::worker::WorkerOutput;
        for schedule in crate::recovery::generated::schedules() {
            for failed_first in [false, true] {
                let mut tracker = PolymarketOrderTracker::new(TOK.into(), COND.into());
                track_order(&mut tracker, "a", Side::Buy, TimeInForce::Gtc);
                let (mut output, rx) = WorkerOutput::capture_events();
                let mut recovery = Recovery::new(
                    "polymarket",
                    tokio::time::Instant::now() + Duration::from_secs(10),
                    false,
                )
                .unwrap();
                recovery.watch(&mut output, tracker.exposure().unwrap());
                let mut published = HashSet::new();
                let mut closed = false;
                let mut delivered = HashSet::new();
                for page in schedule.pages() {
                    recovery.interrupt(&page);
                    for fact in page.deliveries() {
                        let Fact::Trade(id) = fact else {
                            output.emit_all(
                                tracker.on_ws_order(&cancellation("a", Some("6"))).unwrap(),
                            );
                            // The next listing can already omit the order.
                            output.emit_all(tracker.reconcile_order_status("a", None).unwrap());
                            continue;
                        };
                        let id = id.to_string();
                        delivered.insert(id.clone());
                        let statuses = if failed_first {
                            ["FAILED", "MATCHED"]
                        } else {
                            ["MATCHED", "FAILED"]
                        };
                        for status in statuses {
                            output.emit_all(
                                tracker
                                    .on_ws_trade(&ws_fill(&id, "a", "3", status))
                                    .unwrap(),
                            );
                        }
                    }
                    if !delivered.is_empty() {
                        assert!(tracker.oldest_failed_trade().is_some(), "{schedule:?}");
                    }
                    if page.last {
                        for id in ["2", "1"] {
                            let confirmed =
                                serde_json::from_value(trade(id, "a", "CONFIRMED")).unwrap();
                            output.emit_all(tracker.reconcile_trade(&confirmed).unwrap());
                            output.emit_all(
                                tracker
                                    .on_ws_trade(&ws_fill(id, "a", "3", "FAILED"))
                                    .unwrap(),
                            );
                            assert_eq!(tracker.oldest_failed_trade().is_some(), id == "2");
                        }
                    }
                    for timed in rx.try_iter() {
                        assert!(!closed, "event after closure: {schedule:?}");
                        match timed.event {
                            OrderEvent::Filled {
                                fill_id,
                                quantity,
                                side: Side::Buy,
                                left_book,
                                ..
                            } => {
                                assert_eq!(quantity, 3.);
                                assert!(
                                    delivered.contains(fill_id.strip_suffix(":taker").unwrap())
                                );
                                assert!(published.insert(fill_id));
                                closed = left_book;
                            }
                            OrderEvent::Expired { .. } => closed = true,
                            event => panic!("unexpected {event:?} for {schedule:?}"),
                        }
                    }
                    assert_eq!(closed, page.last, "{schedule:?}");
                    assert_eq!(tracker.session_net_fill_qty(), 3. * published.len() as f64);
                    assert_eq!(
                        recovery.orders_ready(tracker.exposure().unwrap()).unwrap(),
                        page.last,
                        "{schedule:?}"
                    );
                }
                assert_eq!(published.len(), 2);
                assert!(tracker.all_fills_confirmed());
                let book = Book::swept(
                    tracker.has_open_orders() || tracker.oldest_failed_trade().is_some(),
                );
                assert!(
                    recovery
                        .balance(book, TOK, Ok(6.), tracker.session_net_fill_qty(), 0., false)
                        .unwrap()
                );
                recovery.drained().unwrap();
            }
        }
    }

    fn track_order(tracker: &mut PolymarketOrderTracker, id: &str, side: Side, tif: TimeInForce) {
        let request = submit_req(id, side, OrderType::Limit, tif, 10.0);
        accept_order(tracker, request, id, "matched");
    }

    fn accept_order(
        tracker: &mut PolymarketOrderTracker,
        request: SubmitOrderRequest,
        venue_id: &str,
        status: &str,
    ) {
        let response = serde_json::from_value(serde_json::json!({
            "success": true, "orderID": venue_id, "status": status
        }))
        .unwrap();
        tracker.on_post_order_response(&request, response).unwrap();
    }

    fn trade(id: &str, order: &str, status: &str) -> Value {
        serde_json::json!({
            "id": id, "market": COND, "asset_id": TOK, "status": status,
            "size": "3", "price": "0.50", "taker_order_id": order
        })
    }

    #[test]
    fn ioc_without_trade_ids_waits_for_terminal_status_across_ws_and_rest() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        track_order(&mut tracker, "ioc", Side::Buy, TimeInForce::Ioc);
        let first = serde_json::from_value(trade("a", "ioc", "MATCHED")).unwrap();
        let second = serde_json::from_value(trade("b", "ioc", "CONFIRMED")).unwrap();
        for events in [
            tracker.on_ws_trade(&first).unwrap(),
            tracker.reconcile_trade(&second).unwrap(),
        ] {
            assert!(matches!(
                events[0].event,
                OrderEvent::Filled {
                    left_book: false,
                    ..
                }
            ));
        }
        let closed = tracker.reconcile_order_status("ioc", None).unwrap();
        assert!(matches!(closed[0].event, OrderEvent::Expired { .. }));
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn stale_rest_and_delete_responses_cannot_erase_a_pending_match() {
        for cancel_all in [false, true] {
            let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
            track_order(&mut tracker, "order", Side::Buy, TimeInForce::Gtc);
            let internal = InternalOrderId::new("order");
            tracker.mark_cancel_requested(&internal);
            let cancel = serde_json::from_value(serde_json::json!({
                "id": "order", "market": COND, "asset_id": TOK, "type": "CANCELLATION",
                "status": "MATCHED", "size_matched": "6"
            }))
            .unwrap();
            assert!(tracker.on_ws_order(&cancel).unwrap().is_empty());
            let first = serde_json::from_value(trade("a", "order", "MATCHED")).unwrap();
            assert_eq!(tracker.on_ws_trade(&first).unwrap().len(), 1);
            let stale = serde_json::from_value(serde_json::json!({
                "id": "order", "status": "MATCHED", "size_matched": "3"
            }))
            .unwrap();
            assert!(
                tracker
                    .reconcile_order_status("order", Some(&stale))
                    .unwrap()
                    .is_empty()
            );
            assert!(
                tracker
                    .reconcile_order_status("order", None)
                    .unwrap()
                    .is_empty()
            );
            let response = CancelOrdersResponse {
                canceled: vec!["order".to_owned()],
                not_canceled: HashMap::new(),
            };
            let events = if cancel_all {
                tracker.on_cancel_all_response(&[internal], response)
            } else {
                tracker.on_cancel_order_response(&internal, "order", response)
            };
            assert!(events.is_empty());
            let last = serde_json::from_value(trade("b", "order", "MATCHED")).unwrap();
            let close = tracker.on_ws_trade(&last).unwrap();
            assert_eq!(close.len(), 2);
            assert!(matches!(close[1].event, OrderEvent::CancelAccepted { .. }));
        }
    }

    #[test]
    fn unrelated_cancel_all_cannot_erase_an_acknowledged_cancel() {
        for http_error in [false, true] {
            let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
            track_order(&mut tracker, "a", Side::Buy, TimeInForce::Gtc);
            track_order(&mut tracker, "b", Side::Buy, TimeInForce::Gtc);
            let update = serde_json::from_value(serde_json::json!({
                "id": "a", "type": "UPDATE", "size_matched": "3", "asset_id": TOK
            }))
            .unwrap();
            tracker.on_ws_order(&update).unwrap();
            let a = InternalOrderId::new("a");
            tracker.mark_cancel_requested(&a);
            let success = |id: &str| CancelOrdersResponse {
                canceled: vec![id.to_owned()],
                not_canceled: HashMap::new(),
            };
            assert!(
                tracker
                    .on_cancel_order_response(&a, "a", success("a"))
                    .is_empty()
            );
            let others = [InternalOrderId::new("b")];
            tracker.mark_cancel_all_requested(&others);
            if http_error {
                tracker.on_cancel_all_error(
                    &others,
                    RejectReason::NotSent("http error".to_owned()),
                    1,
                );
            } else {
                tracker.on_cancel_all_response(&others, success("b"));
            }
            let mut msg = trade("trade-a", "a", "MATCHED");
            msg["timestamp"] = serde_json::json!(1700000000);
            let fill = serde_json::from_value(msg).unwrap();
            let events = tracker.on_ws_trade(&fill).unwrap();
            assert_eq!(events.len(), 2);
            assert!(events[0].venue_ts.is_some());
            assert_eq!(events[1].venue_ts, None);
            assert!(matches!(
                events[0].event,
                OrderEvent::Filled {
                    left_book: false,
                    ..
                }
            ));
            assert!(matches!(events[1].event, OrderEvent::CancelAccepted { .. }));
        }
    }

    #[test]
    fn unknown_maker_guard_only_applies_to_owned_legs_on_our_token() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned())
            .with_owner("ours".to_owned());
        for (owner, token, fatal) in [
            ("other", TOK, false),
            ("ours", "other", false),
            ("ours", TOK, true),
        ] {
            let record = serde_json::from_value(serde_json::json!({
                "id": "mint", "asset_id": "other", "status": "FAILED",
                "trader_side": "MAKER", "maker_orders": [
                    {"asset_id": token, "owner": owner, "order_id": "unknown"}
                ]
            }))
            .unwrap();
            assert_eq!(tracker.reconcile_trade(&record).is_err(), fatal);
        }
    }

    #[test]
    fn complementary_maker_does_not_inherit_the_takers_token() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned())
            .with_owner("ours".to_owned());
        for status in ["FAILED", "MATCHED", "CONFIRMED"] {
            let mut msg = serde_json::json!({
                "id": format!("mint-{status}"), "asset_id": TOK, "market": COND,
                "status": status, "trader_side": "MAKER", "taker_order_id": "external",
                "maker_orders": [
                    {"asset_id": TOK, "owner": "other", "order_id": "counterparty"},
                    {"asset_id": "complement", "owner": "ours", "order_id": "external-maker"}
                ]
            });
            let record = serde_json::from_value(msg.clone()).unwrap();
            assert!(tracker.reconcile_trade(&record).unwrap().is_empty());
            let ws = serde_json::from_value(msg.clone()).unwrap();
            assert!(tracker.on_ws_trade(&ws).unwrap().is_empty());
            assert!(tracker.oldest_failed_trade().is_none());

            // Missing ownership or outcome information is ambiguous.
            msg["maker_orders"][0]["owner"] = Value::Null;
            let ambiguous = serde_json::from_value(msg.clone()).unwrap();
            assert!(tracker.reconcile_trade(&ambiguous).is_err());
            msg["maker_orders"][0]["owner"] = Value::from("other");
            msg["maker_orders"][1]["asset_id"] = Value::Null;
            let ambiguous = serde_json::from_value(msg).unwrap();
            assert!(tracker.reconcile_trade(&ambiguous).is_err());
        }
    }

    #[test]
    fn failed_settlement_is_monotonic_across_ws_and_rest_even_when_fills_net_to_zero() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        for (id, side) in [("a", Side::Buy), ("b", Side::Sell)] {
            track_order(&mut tracker, id, side, TimeInForce::Gtc);
            let matched = serde_json::from_value(trade(id, id, "MATCHED")).unwrap();
            let failed = serde_json::from_value(trade(id, id, "FAILED")).unwrap();
            assert_eq!(tracker.on_ws_trade(&matched).unwrap().len(), 1);
            assert!(!tracker.all_fills_confirmed());
            assert!(tracker.reconcile_trade(&failed).unwrap().is_empty());
            let first_seen = tracker.failed_trades[id];
            tracker.reconcile_trade(&failed).unwrap();
            assert_eq!(tracker.failed_trades[id], first_seen);
        }
        assert_eq!(tracker.session_net_fill_qty(), 0.0);
        assert!(tracker.oldest_failed_trade().is_some());
        for id in ["a", "b"] {
            let confirmed = serde_json::from_value(trade(id, id, "CONFIRMED")).unwrap();
            assert!(tracker.reconcile_trade(&confirmed).unwrap().is_empty());
            let stale = serde_json::from_value(trade(id, id, "FAILED")).unwrap();
            tracker.on_ws_trade(&stale).unwrap();
            assert_eq!(tracker.oldest_failed_trade().is_some(), id == "a");
            assert_eq!(tracker.all_fills_confirmed(), id == "b");
        }

        let early = serde_json::from_value(trade("c", "a", "FAILED")).unwrap();
        tracker.on_ws_trade(&early).unwrap();
        assert!(
            tracker
                .reconcile_order_status("a", None)
                .unwrap()
                .is_empty()
        );
        let late = serde_json::from_value(trade("c", "a", "MATCHED")).unwrap();
        assert!(tracker.reconcile_trade(&late).unwrap().is_empty());
        assert_eq!(tracker.session_net_fill_qty(), 0.0);
        let confirmed = serde_json::from_value(trade("c", "a", "CONFIRMED")).unwrap();
        let events = tracker.reconcile_trade(&confirmed).unwrap();
        assert!(matches!(
            events[0].event,
            OrderEvent::Filled {
                left_book: true,
                ..
            }
        ));
        assert!(tracker.reconcile_trade(&confirmed).unwrap().is_empty());
        assert_eq!(tracker.session_net_fill_qty(), 3.0);
        assert!(tracker.oldest_failed_trade().is_none());
    }

    #[test]
    fn failed_trade_on_unknown_order_prevents_false_not_sent() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let failed = serde_json::from_value(trade("a", "unknown", "FAILED")).unwrap();
        assert!(tracker.reconcile_trade(&failed).is_err());
        tracker.seed_existing_trades(std::slice::from_ref(&failed));
        assert!(tracker.reconcile_trade(&failed).unwrap().is_empty());
    }

    #[test]
    fn matched_without_a_size_cannot_reuse_an_earlier_partial_update() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        track_order(&mut tracker, "order", Side::Buy, TimeInForce::Gtc);
        let first = serde_json::from_value(trade("a", "order", "MATCHED")).unwrap();
        tracker.on_ws_trade(&first).unwrap();
        for (status, size) in [("LIVE", Some("3")), ("MATCHED", None)] {
            let record = serde_json::from_value(serde_json::json!({
                "id": "order", "status": status, "size_matched": size
            }))
            .unwrap();
            assert!(
                tracker
                    .reconcile_order_status("order", Some(&record))
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(tracker.has_open_orders());
    }

    #[test]
    fn invalid_maker_leg_cannot_commit_a_taker_fill_or_confirm_the_trade() {
        let mut tracker = PolymarketOrderTracker::new(TOK.into(), COND.into());
        track_order(&mut tracker, "a", Side::Buy, TimeInForce::Gtc);
        track_order(&mut tracker, "b", Side::Sell, TimeInForce::Gtc);
        let mut msg = trade("t", "a", "CONFIRMED");
        msg["maker_orders"] =
            serde_json::json!([{"order_id":"b","matched_amount":"10.000001","price":"0.50"}]);
        assert!(
            tracker
                .on_ws_trade(&serde_json::from_value(msg.clone()).unwrap())
                .is_err()
        );
        assert_eq!(tracker.session_net_fill_qty(), 0.);
        assert!(!tracker.confirmed_trades.contains("t"));
        assert!(tracker.seen_fills.is_empty());
        msg["maker_orders"][0]["matched_amount"] = Value::from("");
        assert!(
            tracker
                .on_ws_trade(&serde_json::from_value(msg.clone()).unwrap())
                .unwrap()
                .is_empty()
        );
        assert!(tracker.seen_fills.is_empty());
        assert!(!tracker.confirmed_trades.contains("t"));
        msg["maker_orders"][0]["matched_amount"] = Value::from("3");
        let corrected = serde_json::from_value(msg).unwrap();
        assert_eq!(tracker.on_ws_trade(&corrected).unwrap().len(), 2);
        assert_eq!(tracker.session_net_fill_qty(), 0.);
        assert!(tracker.on_ws_trade(&corrected).unwrap().is_empty());
    }

    #[test]
    fn a_single_missing_share_atom_holds_cancellation_until_execution() {
        let mut tracker = PolymarketOrderTracker::new(TOK.into(), COND.into());
        track_order(&mut tracker, "a", Side::Buy, TimeInForce::Gtc);
        for invalid in ["10.000001", "0.0000001", "NaN"] {
            assert!(
                tracker
                    .on_ws_order(&cancellation("a", Some(invalid)))
                    .is_err()
            );
        }
        assert!(
            tracker
                .on_ws_order(&cancellation("a", Some("0.000001")))
                .unwrap()
                .is_empty()
        );
        let events = tracker
            .on_ws_trade(&ws_fill("t", "a", "0.000001", "CONFIRMED"))
            .unwrap();
        assert!(matches!(
            events[0].event,
            OrderEvent::Filled {
                left_book: true,
                ..
            }
        ));
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn incomplete_offsetting_trades_block_recovery_until_replayed() {
        use crate::recovery::native::{Book, Recovery};
        let mut tracker = PolymarketOrderTracker::new(TOK.into(), COND.into());
        track_order(&mut tracker, "a", Side::Buy, TimeInForce::Gtc);
        track_order(&mut tracker, "b", Side::Sell, TimeInForce::Gtc);
        let (mut output, rx) = crate::worker::WorkerOutput::capture_events();
        let mut recovery = Recovery::new(
            "polymarket",
            tokio::time::Instant::now() + Duration::from_secs(10),
            false,
        )
        .unwrap();
        recovery.watch(&mut output, tracker.exposure().unwrap());
        for id in ["a", "b"] {
            let mut data = trade(id, id, "CONFIRMED");
            data["price"] = Value::from("");
            output.emit_all(
                tracker
                    .reconcile_trade(&serde_json::from_value(data).unwrap())
                    .unwrap(),
            );
            output.emit_all(tracker.reconcile_order_status(id, None).unwrap());
        }
        assert!(tracker.has_open_orders() && !tracker.all_fills_confirmed());
        assert!(rx.try_iter().next().is_none());
        assert!(!recovery.orders_ready(tracker.exposure().unwrap()).unwrap());
        for id in ["a", "b", "a", "b"] {
            let data = serde_json::from_value(trade(id, id, "CONFIRMED")).unwrap();
            output.emit_all(tracker.reconcile_trade(&data).unwrap());
        }
        assert_eq!(rx.try_iter().count(), 2);
        assert!(!tracker.has_open_orders() && tracker.all_fills_confirmed());
        assert!(recovery.orders_ready(tracker.exposure().unwrap()).unwrap());
        assert!(
            recovery
                .balance(
                    Book::swept(false),
                    TOK,
                    Ok(0.),
                    tracker.session_net_fill_qty(),
                    0.,
                    false
                )
                .unwrap()
        );
        recovery.drained().unwrap();
    }

    fn cancellation(order: &str, matched: Option<&str>) -> WsOrderMessage {
        serde_json::from_value(serde_json::json!({
            "id": order, "market": COND, "asset_id": TOK, "side": "BUY", "price": "0.50",
            "type": "CANCELLATION", "status": "MATCHED", "original_size": "10",
            "size_matched": matched
        }))
        .unwrap()
    }

    fn ws_fill(id: &str, order: &str, size: &str, status: &str) -> WsTradeMessage {
        let mut msg = trade(id, order, status);
        msg["size"] = Value::from(size);
        msg["trader_side"] = Value::from("TAKER");
        serde_json::from_value(msg).unwrap()
    }

    #[test]
    fn partial_rest_match_waits_for_the_fill_even_after_a_missing_order_read() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let request = submit_req("pm-1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 10.0);
        accept_order(&mut tracker, request, "pm", "live");
        let record = serde_json::from_value(serde_json::json!({
            "id": "pm", "status": "MATCHED", "market": COND, "asset_id": TOK,
            "side": "BUY", "original_size": "10", "size_matched": "4", "price": "0.50"
        }))
        .unwrap();
        assert!(
            tracker
                .reconcile_order_status("pm", Some(&record))
                .unwrap()
                .is_empty()
        );
        assert!(tracker.has_open_orders());
        assert!(
            tracker
                .reconcile_order_status("pm", None)
                .unwrap()
                .is_empty()
        );

        let mut fill = ws_fill("t-pm", "pm", "4", "CONFIRMED");
        fill.transaction_hash = Some("0xtx1".to_owned());
        let events = tracker.on_ws_trade(&fill).unwrap();
        assert!(matches!(
            events[0].event,
            OrderEvent::Filled {
                left_book: true,
                ..
            }
        ));
        assert!(
            tracker
                .reconcile_order_status("pm", Some(&record))
                .unwrap()
                .is_empty()
        );
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn duplicate_cancellation_without_size_preserves_the_multi_fill_ioc_target() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let request = submit_req("ioc-mf", Side::Buy, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        accept_order(&mut tracker, request, "ioc", "matched");
        for size in [Some("6"), None] {
            assert!(
                tracker
                    .on_ws_order(&cancellation("ioc", size))
                    .unwrap()
                    .is_empty()
            );
        }
        let first = tracker
            .on_ws_trade(&ws_fill("a", "ioc", "4", "MATCHED"))
            .unwrap();
        assert!(matches!(
            first[0].event,
            OrderEvent::Filled {
                left_book: false,
                ..
            }
        ));
        assert!(tracker.has_open_orders());
        let last = tracker
            .on_ws_trade(&ws_fill("b", "ioc", "2", "MATCHED"))
            .unwrap();
        assert!(matches!(
            last[0].event,
            OrderEvent::Filled {
                left_book: true,
                ..
            }
        ));
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn deferred_cancel_preserves_timestamps_and_tracks_settlement_after_close() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let request = submit_req("uc-1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 10.0);
        accept_order(&mut tracker, request, "uc", "live");
        tracker.mark_cancel_requested(&InternalOrderId::new("uc-1"));
        let mut cancel = cancellation("uc", Some("3"));
        cancel.timestamp = Some(Value::from(1700000002));
        assert!(tracker.on_ws_order(&cancel).unwrap().is_empty());

        let mut fill = ws_fill("t-uc", "uc", "3", "MATCHED");
        fill.match_time_micro = Some("1700000001000000".to_owned());
        let events = tracker.on_ws_trade(&fill).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].venue_ts, Some(1_700_000_001_000_000_000));
        assert_eq!(events[1].venue_ts, Some(1_700_000_002_000_000_000));
        assert!(matches!(
            events[0].event,
            OrderEvent::Filled {
                left_book: false,
                ..
            }
        ));
        assert!(matches!(events[1].event, OrderEvent::CancelAccepted { .. }));
        assert!(!tracker.has_open_orders());

        let failed = ws_fill("t-uc", "uc", "3", "FAILED");
        assert!(tracker.on_ws_trade(&failed).unwrap().is_empty());
        let grace = Duration::from_secs(90);
        let now = Instant::now();
        assert!(tracker.expired_failed_trades(now, grace).is_empty());
        assert_eq!(
            tracker.expired_failed_trades(now + grace, grace),
            vec!["t-uc"]
        );
        let mut confirmed = ws_fill("t-uc", "uc", "3", "CONFIRMED");
        confirmed.transaction_hash = Some("0xconfirmed".to_owned());
        assert!(tracker.on_ws_trade(&confirmed).unwrap().is_empty());
        assert!(tracker.expired_failed_trades(now + grace, grace).is_empty());
    }

    #[test]
    fn seen_fills_not_poisoned_by_empty_fill_and_cancel_all_resets_cancel_requested() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let req = submit_req("o1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker
            .on_post_order_response(
                &req,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xo1".to_owned(),
                    status: "live".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec![],
                },
            )
            .unwrap();
        // Malformed/zero-size trade does not poison seen_fills.
        let empty = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                ..ws_fill("t-retry", "0xo1", "", "MATCHED")
            })
            .unwrap();
        assert!(empty.is_empty());

        // Reconcile status MATCHED before fill arrives leaves order open.
        let rec = OpenOrderRecord {
            id: "0xo1".to_owned(),
            status: "MATCHED".to_owned(),
            market: COND.to_owned(),
            asset_id: TOK.to_owned(),
            side: "BUY".to_owned(),
            original_size: "5".to_owned(),
            size_matched: "5".to_owned(),
            price: "0.50".to_owned(),
            created_at: None,
        };
        assert!(
            tracker
                .reconcile_order_status("0xo1", Some(&rec))
                .unwrap()
                .is_empty()
        );
        assert!(tracker.has_open_orders());

        // Subsequent valid trade still applies.
        let applied = tracker
            .on_ws_trade(&WsTradeMessage {
                side: "BUY".to_owned(),
                ..ws_fill("t-retry", "0xo1", "5", "MATCHED")
            })
            .unwrap();
        assert_eq!(applied.len(), 1);
        assert!(!tracker.has_open_orders());

        // Partial cancel-all resets cancel_requested so later unsolicited cancel emits Expired.
        let req2 = submit_req("o2", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker
            .on_post_order_response(
                &req2,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xo2".to_owned(),
                    status: "live".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec![],
                },
            )
            .unwrap();
        tracker.mark_cancel_all_requested(&[InternalOrderId::new("o2")]);
        let mut not_canceled = HashMap::new();
        not_canceled.insert("0xo2".to_owned(), "temporary error".to_owned());
        let rej = tracker.on_cancel_all_response(
            &[InternalOrderId::new("o2")],
            CancelOrdersResponse {
                canceled: vec![],
                not_canceled,
            },
        );
        assert!(matches!(rej[0].event, OrderEvent::CancelRejected { .. }));
        let exp = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xo2".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "CANCELLATION".to_owned(),
                status: Some("CANCELED".to_owned()),
                original_size: None,
                size_matched: None,
                timestamp: None,
            })
            .unwrap();
        assert!(matches!(exp[0].event, OrderEvent::Expired { .. }));
    }

    #[test]
    fn cancel_all_expires_a_placement_accepted_after_shutdown_selected_its_orders() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        for id in ["a", "b", "c"] {
            let req = submit_req(id, Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
            let events = tracker
                .on_post_order_response(
                    &req,
                    PostOrderResponse {
                        success: true,
                        error_msg: None,
                        order_id: format!("0x{id}"),
                        status: "live".into(),
                        making_amount: String::new(),
                        taking_amount: String::new(),
                        transaction_hashes: vec![],
                        trade_ids: vec![],
                    },
                )
                .unwrap();
            assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
        }
        // A separate cancel was already outstanding when the worker
        // accepted B and processed the shutdown request for A.
        tracker.mark_cancel_requested(&InternalOrderId::new("c"));
        let ids = [InternalOrderId::new("a")];
        tracker.mark_cancel_all_requested(&ids);
        let closed = tracker.on_cancel_all_response(
            &ids,
            CancelOrdersResponse {
                canceled: vec!["0xa".into(), "0xb".into()],
                not_canceled: HashMap::new(),
            },
        );
        assert_eq!(closed.len(), 2);
        assert!(
            matches!(&closed[0].event, OrderEvent::CancelAccepted { internal_order_id, .. }
            if internal_order_id.as_str() == "a")
        );
        assert!(
            matches!(&closed[1].event, OrderEvent::Expired { internal_order_id, .. }
            if internal_order_id.as_str() == "b")
        );
        let individual = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xc".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "CANCELLATION".to_owned(),
                status: Some("CANCELED".to_owned()),
                original_size: None,
                size_matched: None,
                timestamp: None,
            })
            .unwrap();
        assert!(
            matches!(&individual[0].event, OrderEvent::CancelAccepted { internal_order_id, .. }
            if internal_order_id.as_str() == "c")
        );
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn cancel_all_error_skips_terminal_orders_and_preserves_unrelated_cancel_requests() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        for (id, oid) in [("a", "0xa"), ("b", "0xb"), ("c", "0xc")] {
            let req = submit_req(id, Side::Buy, OrderType::Limit, TimeInForce::Gtc, 10.0);
            tracker
                .on_post_order_response(
                    &req,
                    PostOrderResponse {
                        success: true,
                        error_msg: None,
                        order_id: oid.to_owned(),
                        status: "live".to_owned(),
                        making_amount: String::new(),
                        taking_amount: String::new(),
                        transaction_hashes: vec![],
                        trade_ids: vec![],
                    },
                )
                .unwrap();
        }
        // Targeted cancel is already in flight for `c`; batch cancel-all covers `a` and `b`.
        let _ = tracker.mark_cancel_requested(&InternalOrderId::from("c"));
        let requested = vec![InternalOrderId::from("a"), InternalOrderId::from("b")];
        tracker.mark_cancel_all_requested(&requested);

        // `a` closes on WS before the REST cancel-all error returns.
        let closed_a = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xa".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "CANCELLATION".to_owned(),
                status: Some("CANCELED".to_owned()),
                original_size: None,
                size_matched: None,
                timestamp: None,
            })
            .unwrap();
        assert!(matches!(
            &closed_a[0].event,
            OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "a"
        ));

        let rejected = tracker.on_cancel_all_error(
            &requested,
            RejectReason::NotSent("timeout".to_owned()),
            123,
        );
        assert_eq!(rejected.len(), 1);
        assert!(matches!(
            &rejected[0].event,
            OrderEvent::CancelRejected { internal_order_id, .. } if internal_order_id.as_str() == "b"
        ));

        // `c`'s independent targeted cancel must still emit CancelAccepted on WS.
        let closed_c = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xc".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "CANCELLATION".to_owned(),
                status: Some("CANCELED".to_owned()),
                original_size: None,
                size_matched: None,
                timestamp: None,
            })
            .unwrap();
        assert!(matches!(
            &closed_c[0].event,
            OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "c"
        ));
    }

    #[test]
    fn cancel_all_not_canceled_and_error_skip_deferred_close_until_trailing_fill() {
        use monte_actors::OrderIntent;
        use monte_execution::{OrderManager, OrderRequest, OrderStatus};

        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let mut manager = OrderManager::new("s");
        let instrument = InstrumentId::from("POLYMARKET.TEST");

        let mut submit_and_cancel = |venue_oid: &str, ts: u64| -> InternalOrderId {
            let OrderRequest::Submit(req) = manager
                .apply_intents(
                    [OrderIntent::SubmitLimit {
                        actor_id: "quoter".into(),
                        instrument: instrument.clone(),
                        side: Side::Buy,
                        price: 0.50,
                        quantity: 10.0,
                        post_only: true,
                    }],
                    ts,
                )
                .unwrap()
                .remove(0)
            else {
                panic!("expected submit")
            };
            let id = req.internal_order_id.clone();
            let accepted = tracker
                .on_post_order_response(
                    &req,
                    PostOrderResponse {
                        success: true,
                        error_msg: None,
                        order_id: venue_oid.to_owned(),
                        status: "live".to_owned(),
                        making_amount: String::new(),
                        taking_amount: String::new(),
                        transaction_hashes: vec![],
                        trade_ids: vec![],
                    },
                )
                .unwrap();
            for ev in accepted {
                manager.apply_order_event(ev.event).unwrap();
            }
            let OrderRequest::Cancel(_) = manager
                .apply_intents(
                    [OrderIntent::CancelOrder {
                        actor_id: "quoter".into(),
                        instrument: instrument.clone(),
                        internal_order_id: id.clone(),
                    }],
                    ts + 1,
                )
                .unwrap()
                .remove(0)
            else {
                panic!("expected cancel")
            };
            id
        };

        let a = submit_and_cancel("0xda", 10);
        let b = submit_and_cancel("0xdb", 20);
        tracker.mark_cancel_all_requested(&[a.clone(), b.clone()]);

        // Both orders receive WS CANCELLATION with partial size_matched before
        // their trades arrive, holding closure in `deferred_close`.
        assert!(
            tracker
                .on_ws_order(&cancellation("0xda", Some("4")))
                .unwrap()
                .is_empty()
        );
        assert!(
            tracker
                .on_ws_order(&cancellation("0xdb", Some("3")))
                .unwrap()
                .is_empty()
        );

        // `not_canceled` reply for `a` and HTTP error for `b` must not emit
        // CancelRejected while `deferred_close` is pending.
        let mut not_canceled = HashMap::new();
        not_canceled.insert("0xda".to_owned(), "order already canceled".to_owned());
        let resp_events = tracker.on_cancel_all_response(
            std::slice::from_ref(&a),
            CancelOrdersResponse {
                canceled: vec![],
                not_canceled,
            },
        );
        assert!(
            resp_events.is_empty(),
            "expected no events, got {resp_events:?}"
        );

        let err_events = tracker.on_cancel_all_error(
            std::slice::from_ref(&b),
            RejectReason::NotSent("timeout".to_owned()),
            30,
        );
        assert!(
            err_events.is_empty(),
            "expected no events, got {err_events:?}"
        );

        // Trailing fills flush DeferredClose::CancelAccepted cleanly into OrderManager.
        for (fill_id, oid, size, internal_id, expected_qty) in [
            ("t-da", "0xda", "4", &a, 4.0),
            ("t-db", "0xdb", "3", &b, 3.0),
        ] {
            let mut fill = ws_fill(fill_id, oid, size, "CONFIRMED");
            fill.transaction_hash = Some(format!("0xtx-{fill_id}"));
            let evs = tracker.on_ws_trade(&fill).unwrap();
            assert_eq!(evs.len(), 2);
            assert!(matches!(
                evs[0].event,
                OrderEvent::Filled {
                    left_book: false,
                    ..
                }
            ));
            assert!(matches!(
                &evs[1].event,
                OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id == internal_id
            ));
            for ev in evs {
                manager.apply_order_event(ev.event).unwrap();
            }
            let order = manager.live_order(internal_id).unwrap();
            assert_eq!(order.status, OrderStatus::Canceled);
            assert!((order.filled_quantity - expected_qty).abs() < 1e-12);
        }
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn mint_merge_maker_fill_on_complementary_taker_token_reconciles() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let req = submit_req("mm-1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker
            .on_post_order_response(
                &req,
                PostOrderResponse {
                    success: true,
                    error_msg: None,
                    order_id: "0xmm1".to_owned(),
                    status: "live".to_owned(),
                    making_amount: String::new(),
                    taking_amount: String::new(),
                    transaction_hashes: vec![],
                    trade_ids: vec![],
                },
            )
            .unwrap();
        // Mint/Merge trade: taker was on complementary outcome token ("999999"),
        // while our resting maker order on TOK ("123456") was filled.
        let trade = TradeRecord {
            id: "t-mint-merge".to_owned(),
            taker_order_id: "0xother".to_owned(),
            market: COND.to_owned(),
            asset_id: "999999".to_owned(),
            side: "BUY".to_owned(),
            size: "5".to_owned(),
            price: "0.20".to_owned(),
            status: "CONFIRMED".to_owned(),
            match_time: None,
            match_time_micro: None,
            last_update: None,
            trader_side: Some("MAKER".to_owned()),
            transaction_hash: None,
            maker_orders: vec![MakerOrderRecord {
                order_id: "0xmm1".to_owned(),
                asset_id: TOK.to_owned(),
                matched_amount: "5".to_owned(),
                price: "0.80".to_owned(),
                side: Some("BUY".to_owned()),
                owner: None,
            }],
        };
        let evs = tracker.reconcile_trade(&trade).unwrap();
        assert_eq!(evs.len(), 1);
        assert!(matches!(
            evs[0].event,
            OrderEvent::Filled {
                liquidity: FillLiquidity::Passive,
                price,
                quantity,
                left_book: true,
                ..
            } if (price - 0.80).abs() < 1e-9 && (quantity - 5.0).abs() < 1e-9
        ));
        assert!(!tracker.has_open_orders());
        assert!((tracker.session_net_fill_qty() - 5.0).abs() < 1e-9);
    }
}
