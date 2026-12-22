//! Pure Kalshi order-tracking state machine for both Event V2 and Perp/Margin
//! order entry.
//!
//! Tracks orders by `InternalOrderId`, `client_order_id`, and venue `order_id`,
//! deduplicates fills by `trade_id`, tracks native `amend` replacements, and
//! reconciles signed contract positions against REST snapshots on reconnect.

use super::KalshiCategory;
use super::rest::{
    KalshiAmendOrderResponse, KalshiCancelOrderResponse, KalshiCreateOrderResponse, KalshiRestFill,
    KalshiRestOrder, parse_count_or_zero, parse_fill_side,
};
use super::units::{
    KalshiMarketRules, format_price_ticks, format_qty_lots, lots_to_contracts, parse_price_ticks,
    parse_qty_lots, ticks_to_dollars,
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId};
use monte_execution::{
    CancelOrderRequest, FillLiquidity, OrderEvent, RejectReason, ReplaceOrderRequest, Replacement,
    SubmitOrderRequest,
};
use serde::Deserialize;
use std::collections::HashMap;

mod retention;

/// Typed private WebSocket envelope for `fill` and `user_order` messages.
#[derive(Debug, Deserialize)]
pub struct WsPrivateFrame<'a> {
    #[serde(rename = "type")]
    pub msg_type: &'a str,
    #[serde(default)]
    pub sending_ts_ms: Option<u64>,
    #[serde(default)]
    pub msg: Option<&'a serde_json::value::RawValue>,
}

/// Typed `fill` message payload (supports both Event and Margin schemas).
#[derive(Debug, Deserialize)]
pub struct WsFillMsg<'a> {
    pub subaccount: Option<u32>,
    pub trade_id: &'a str,
    pub order_id: &'a str,
    #[serde(default)]
    pub client_order_id: Option<&'a str>,
    #[serde(default)]
    pub ticker: Option<&'a str>,
    #[serde(default)]
    pub market_ticker: Option<&'a str>,
    #[serde(default)]
    pub is_taker: Option<bool>,
    #[serde(default)]
    pub side: Option<&'a str>,
    #[serde(default)]
    pub book_side: Option<&'a str>,
    #[serde(default)]
    pub action: Option<&'a str>,
    #[serde(default)]
    pub yes_price_dollars: Option<&'a str>,
    #[serde(default)]
    pub price: Option<&'a str>,
    #[serde(default)]
    pub count_fp: Option<&'a str>,
    #[serde(default)]
    pub count: Option<&'a str>,
    #[serde(default)]
    pub fee_cost: Option<&'a str>,
    #[serde(default)]
    pub ts_ms: Option<u64>,
    #[serde(default)]
    pub ts: Option<u64>,
}

/// Typed `user_order` message payload (supports both Event and Margin schemas).
#[derive(Debug, Deserialize)]
pub struct WsUserOrderMsg<'a> {
    #[serde(alias = "subaccount_number")]
    pub subaccount: Option<u32>,
    pub order_id: &'a str,
    #[serde(default)]
    pub client_order_id: Option<&'a str>,
    #[serde(default)]
    pub ticker: Option<&'a str>,
    #[serde(default)]
    pub market_ticker: Option<&'a str>,
    #[serde(default)]
    pub status: Option<&'a str>,
    pub last_update_reason: Option<&'a str>,
    #[serde(default)]
    pub remaining_count_fp: Option<&'a str>,
    #[serde(default)]
    pub remaining_count: Option<&'a str>,
    #[serde(default)]
    pub fill_count_fp: Option<&'a str>,
    #[serde(default)]
    pub fill_count: Option<&'a str>,
    #[serde(default)]
    pub last_updated_ts_ms: Option<u64>,
    #[serde(default)]
    pub created_ts_ms: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct PreparedSubmit {
    pub internal_id: InternalOrderId,
    pub client_order_id: String,
    pub side: Side,
    pub price_ticks: i64,
    pub qty_lots: u64,
    pub price_str: String,
    pub count_str: String,
    pub time_in_force: &'static str,
    pub post_only: bool,
    pub reduce_only: bool,
}

#[derive(Clone, Debug)]
pub struct PreparedCancel {
    pub internal_id: InternalOrderId,
    pub venue_order_id: String,
}

#[derive(Clone, Debug)]
pub struct PreparedAmend {
    pub replacement: Replacement,
    pub venue_order_id: String,
    pub old_client_order_id: String,
    pub new_client_order_id: String,
    pub side: Side,
    pub new_price_ticks: i64,
    pub total_lots: u64,
    pub total_count_str: String,
    pub price_str: String,
}

#[derive(Clone, Debug)]
struct TrackedOrder {
    internal_id: InternalOrderId,
    client_order_id: String,
    venue_order_id: Option<String>,
    side: Side,
    qty_lots: u64,
    filled_lots: u64,
    is_ioc: bool,
    final_filled_lots: Option<u64>,
    cancel_requested: bool,
    acked: bool,
    terminal_at: Option<Timestamp>,
}

/// Pure order-entry state machine for one Kalshi instrument.
pub struct KalshiOrderTracker {
    rules: KalshiMarketRules,
    session_tag: String,
    next_cloid_seq: u64,
    orders: HashMap<InternalOrderId, TrackedOrder>,
    by_cloid: HashMap<String, InternalOrderId>,
    by_venue_id: HashMap<String, InternalOrderId>,
    pending_amend: Option<PreparedAmend>,
    successors: HashMap<InternalOrderId, InternalOrderId>,
    seen_trade_ids: HashMap<String, i64>,
    /// Signed position in hundredths of a contract (`100` = 1.00 contract).
    position_lots: i128,
}

impl KalshiOrderTracker {
    pub fn new(rules: KalshiMarketRules, session_tag: String, starting_position_lots: i128) -> Self {
        Self {
            rules,
            session_tag,
            next_cloid_seq: 1,
            orders: HashMap::new(),
            by_cloid: HashMap::new(),
            by_venue_id: HashMap::new(),
            pending_amend: None,
            successors: HashMap::new(),
            seen_trade_ids: HashMap::new(),
            position_lots: starting_position_lots,
        }
    }

    pub fn rules(&self) -> &KalshiMarketRules {
        &self.rules
    }

    pub fn category(&self) -> KalshiCategory {
        self.rules.category
    }

    pub fn ticker(&self) -> &str {
        &self.rules.ticker
    }

    pub fn position_lots(&self) -> i128 {
        self.position_lots
    }

    pub fn seed_trade_ids(&mut self, fills: &[KalshiRestFill], now: Timestamp) {
        for f in fills {
            if !f.trade_id.is_empty() {
                self.remember_trade(&f.trade_id, f.ts_ms, now);
            }
        }
    }

    pub fn has_open_orders(&self) -> bool {
        self.pending_amend.is_some() || self.orders.values().any(|o| o.terminal_at.is_none())
    }

    /// Return `(internal_id, venue_order_id)` for every non-terminal order that
    /// has a venue order ID.
    pub fn open_venue_orders(&self) -> Vec<(InternalOrderId, String)> {
        self.orders
            .values()
            .filter(|o| o.terminal_at.is_none())
            .filter_map(|o| {
                o.venue_order_id
                    .as_ref()
                    .map(|vid| (o.internal_id.clone(), vid.clone()))
            })
            .collect()
    }

    /// A lost create or amend response can leave only a client ID to cancel by.
    pub(super) fn cleanup_order_id(&self, order: &KalshiRestOrder) -> Option<InternalOrderId> {
        if !order.ticker.eq_ignore_ascii_case(self.ticker()) {
            return None;
        }
        let client_id = order.client_order_id.as_deref();
        if let Some(amend) = &self.pending_amend
            && client_id == Some(amend.new_client_order_id.as_str())
        {
            return Some(amend.replacement.parent.clone());
        }
        self.resolve_order_id(&order.order_id, client_id)
    }

    fn next_client_order_id(&mut self) -> String {
        let seq = self.next_cloid_seq;
        self.next_cloid_seq += 1;
        format!("m-{}-{seq}", self.session_tag)
    }

    /// Validate and register a `SubmitOrderRequest` locally before hitting REST.
    pub fn prepare_submit(
        &mut self,
        request: &SubmitOrderRequest,
    ) -> Result<PreparedSubmit, RejectReason> {
        if request.order_type != OrderType::Limit && request.time_in_force != TimeInForce::Ioc {
            return Err(RejectReason::InvalidOrder(format!(
                "unsupported Kalshi order type {:?}",
                request.order_type
            )));
        }
        let tif = match request.time_in_force {
            TimeInForce::Gtc => "good_till_canceled",
            TimeInForce::Ioc => "immediate_or_cancel",
        };
        if request.post_only && request.time_in_force != TimeInForce::Gtc {
            return Err(RejectReason::InvalidOrder(
                "Kalshi post_only is only valid with good_till_canceled".to_owned(),
            ));
        }
        let price_ticks = self.rules.validate_price(request.price)?;
        let qty_lots = self.rules.validate_qty(request.quantity)?;
        let client_order_id = self.next_client_order_id();

        let tracked = TrackedOrder {
            internal_id: request.internal_order_id.clone(),
            client_order_id: client_order_id.clone(),
            venue_order_id: None,
            side: request.side,
            qty_lots,
            filled_lots: 0,
            is_ioc: request.time_in_force == TimeInForce::Ioc,
            final_filled_lots: None,
            cancel_requested: false,
            acked: false,
            terminal_at: None,
        };
        self.by_cloid
            .insert(client_order_id.clone(), request.internal_order_id.clone());
        self.orders
            .insert(request.internal_order_id.clone(), tracked);

        Ok(PreparedSubmit {
            internal_id: request.internal_order_id.clone(),
            client_order_id,
            side: request.side,
            price_ticks,
            qty_lots,
            price_str: format_price_ticks(price_ticks),
            count_str: format_qty_lots(qty_lots),
            time_in_force: tif,
            post_only: request.post_only,
            reduce_only: false,
        })
    }

    /// Apply a successful `CreateOrderResponse` (`201`).
    pub fn on_submit_accepted(
        &mut self,
        internal_id: &InternalOrderId,
        resp: &KalshiCreateOrderResponse,
        is_ioc: bool,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let stamp = Stamp::from_ms(resp.ts_ms, now);
        let Some(order) = self.orders.get_mut(internal_id) else {
            return events;
        };
        order.venue_order_id = Some(resp.order_id.clone());
        self.by_venue_id
            .insert(resp.order_id.clone(), internal_id.clone());
        if !order.acked {
            order.acked = true;
            events.push(stamp.event(OrderEvent::Accepted {
                internal_order_id: internal_id.clone(),
                venue_order_id: VenueOrderId::from(resp.order_id.as_str()),
                timestamp: stamp.timestamp(),
                transaction_hash: None,
            }));
        }
        let remaining = parse_count_or_zero(resp.remaining_count.as_deref());
        let filled = parse_count_or_zero(resp.fill_count.as_deref());
        if (is_ioc || order.is_ioc) && remaining == 0 && order.terminal_at.is_none() {
            order.final_filled_lots = Some(filled);
            if order.filled_lots >= filled {
                order.terminal_at = Some(now);
                if order.filled_lots < order.qty_lots {
                    events.push(stamp.event(OrderEvent::Expired {
                        internal_order_id: internal_id.clone(),
                        timestamp: stamp.timestamp(),
                        transaction_hash: None,
                    }));
                }
            }
        }
        events
    }

    /// Apply a definitive submit rejection from REST.
    pub fn on_submit_rejected(
        &mut self,
        internal_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> VenueEvent {
        if let Some(order) = self.orders.get_mut(internal_id) {
            order.terminal_at = Some(now);
        }
        Stamp::Local(now).event(OrderEvent::Rejected {
            internal_order_id: internal_id.clone(),
            reason,
            timestamp: now,
            transaction_hash: None,
        })
    }

    /// Validate a `CancelOrderRequest` and return the venue order ID to cancel.
    pub fn prepare_cancel(
        &mut self,
        request: &CancelOrderRequest,
    ) -> Result<PreparedCancel, RejectReason> {
        let Some(order) = self.orders.get_mut(&request.internal_order_id) else {
            return Err(RejectReason::OrderNotLive(format!(
                "unknown order {}",
                request.internal_order_id
            )));
        };
        if order.terminal_at.is_some() {
            return Err(RejectReason::OrderNotLive(format!(
                "order {} is already terminal",
                request.internal_order_id
            )));
        }
        let Some(vid) = order.venue_order_id.clone() else {
            return Err(RejectReason::OrderNotLive(format!(
                "order {} has no venue_order_id yet (Kalshi cancels require ACK)",
                request.internal_order_id
            )));
        };
        order.cancel_requested = true;
        Ok(PreparedCancel {
            internal_id: request.internal_order_id.clone(),
            venue_order_id: vid,
        })
    }

    /// Apply a successful `CancelOrderResponse` (`200`).
    pub fn on_cancel_accepted(
        &mut self,
        internal_id: &InternalOrderId,
        resp: &KalshiCancelOrderResponse,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let stamp = Stamp::from_ms(resp.ts_ms, now);
        if let Some(order) = self.orders.get_mut(internal_id) {
            if order.terminal_at.is_none() {
                order.terminal_at = Some(now);
                events.push(stamp.event(OrderEvent::CancelAccepted {
                    internal_order_id: internal_id.clone(),
                    timestamp: stamp.timestamp(),
                    transaction_hash: None,
                }));
            }
        }
        events
    }

    /// Apply a cancel rejection from REST.
    pub fn on_cancel_rejected(
        &mut self,
        internal_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> VenueEvent {
        if let Some(order) = self.orders.get_mut(internal_id) {
            order.cancel_requested = false;
        }
        Stamp::Local(now).event(OrderEvent::CancelRejected {
            internal_order_id: internal_id.clone(),
            reason,
            timestamp: now,
            transaction_hash: None,
        })
    }

    /// Validate a `ReplaceOrderRequest` (native Kalshi `amend`).
    pub fn prepare_amend(
        &mut self,
        request: &ReplaceOrderRequest,
    ) -> Result<PreparedAmend, RejectReason> {
        request
            .submit
            .validate_post_only()
            .map_err(|error| RejectReason::InvalidOrder(error.message().to_owned()))?;
        let new_price_ticks = self.rules.validate_price(request.submit.price)?;
        let new_resting_qty_lots = self.rules.validate_qty(request.submit.quantity)?;
        let replacement = request.replacement();
        if self.orders.contains_key(&replacement.child) {
            return Err(RejectReason::InvalidOrder(
                "reused Kalshi amend child ID".into(),
            ));
        }

        let (vid, old_cloid, side, filled_lots) = {
            let Some(parent) = self.orders.get(&replacement.parent) else {
                return Err(RejectReason::ReplacedOrderGone);
            };
            if parent.terminal_at.is_some() {
                return Err(RejectReason::ReplacedOrderGone);
            }
            let Some(vid) = parent.venue_order_id.clone() else {
                return Err(RejectReason::OrderNotLive(format!(
                    "parent order {} has no venue_order_id yet",
                    replacement.parent
                )));
            };
            if parent.side != request.submit.side {
                return Err(RejectReason::InvalidOrder(
                    "Kalshi amend cannot change order side".to_owned(),
                ));
            }
            (
                vid,
                parent.client_order_id.clone(),
                parent.side,
                parent.filled_lots,
            )
        };

        // Kalshi Amend Order V2 / Margin `count` is total fillable count =
        // already filled + desired resting remaining count.
        let total_lots = filled_lots.saturating_add(new_resting_qty_lots);
        let new_cloid = self.next_client_order_id();
        let prepared = PreparedAmend {
            replacement,
            venue_order_id: vid,
            old_client_order_id: old_cloid,
            new_client_order_id: new_cloid,
            side,
            new_price_ticks,
            total_lots,
            total_count_str: format_qty_lots(total_lots),
            price_str: format_price_ticks(new_price_ticks),
        };
        self.pending_amend = Some(prepared.clone());
        Ok(prepared)
    }

    fn promote_amend(
        &mut self,
        prepared: &PreparedAmend,
        new_venue_order_id: &str,
        stamp: Stamp,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        self.successors.insert(
            prepared.replacement.parent.clone(),
            prepared.replacement.child.clone(),
        );
        let mut filled_lots = 0_u64;
        if let Some(parent) = self.orders.get_mut(&prepared.replacement.parent) {
            parent.terminal_at = Some(now);
            filled_lots = parent.filled_lots;
        }
        let tracked = TrackedOrder {
            internal_id: prepared.replacement.child.clone(),
            client_order_id: prepared.new_client_order_id.clone(),
            venue_order_id: Some(new_venue_order_id.to_owned()),
            side: prepared.side,
            qty_lots: prepared.total_lots,
            filled_lots,
            is_ioc: false,
            final_filled_lots: None,
            cancel_requested: false,
            acked: true,
            terminal_at: None,
        };
        self.by_cloid.insert(
            prepared.new_client_order_id.clone(),
            prepared.replacement.child.clone(),
        );
        self.by_venue_id.insert(
            new_venue_order_id.to_owned(),
            prepared.replacement.child.clone(),
        );
        self.orders
            .insert(prepared.replacement.child.clone(), tracked);

        prepared
            .replacement
            .accepted(
                stamp.timestamp(),
                VenueOrderId::from(new_venue_order_id),
                None,
            )
            .into_iter()
            .map(|ev| stamp.event(ev))
            .collect()
    }

    /// Apply a successful `AmendOrderResponse` (`200`).
    /// Moves tracking from `parent` to `child` on the same (or updated) venue
    /// `order_id` and emits `[CancelAccepted(parent), Accepted(child)]`.
    pub fn on_amend_accepted(
        &mut self,
        prepared: &PreparedAmend,
        resp: &KalshiAmendOrderResponse,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        self.pending_amend = None;
        if self.orders.contains_key(&prepared.replacement.child) {
            // Already promoted via an early WS fill or reconnect reconciliation.
            return Vec::new();
        }
        let stamp = Stamp::from_ms(resp.ts_ms, now);
        self.promote_amend(prepared, &resp.order_id, stamp, now)
    }

    /// Apply an amend rejection from REST (parent stays resting intact).
    pub fn on_amend_rejected(
        &mut self,
        replacement: &Replacement,
        reason: RejectReason,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        self.pending_amend = None;
        replacement
            .rejected(now, reason, None)
            .into_iter()
            .map(|ev| Stamp::Local(now).event(ev))
            .collect()
    }

    /// Apply a real-time `fill` WS event. Returns `Err` if the fill belongs to
    /// an untracked order on this market (fatal per checklist).
    pub fn on_ws_fill(
        &mut self,
        msg: &WsFillMsg<'_>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, String> {
        if let Some(t) = msg.ticker.or(msg.market_ticker) {
            if !t.eq_ignore_ascii_case(&self.rules.ticker) {
                return Ok(Vec::new());
            }
        }
        if !self.remember_trade(msg.trade_id, msg.ts_ms, now) {
            return Ok(Vec::new());
        }
        let price_str = msg.yes_price_dollars.or(msg.price).unwrap_or("0.0000");
        let count_str = msg.count_fp.or(msg.count).unwrap_or("0.00");
        let price_ticks = parse_price_ticks(price_str)
            .map_err(|e| format!("invalid fill price {price_str:?}: {e}"))?;
        let fill_lots = parse_qty_lots(count_str)
            .map_err(|e| format!("invalid fill count {count_str:?}: {e}"))?;
        let fee_quote = msg
            .fee_cost
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(0.0);
        let ts_ms = msg.ts_ms.or_else(|| msg.ts.map(|s| s.saturating_mul(1_000)));
        let side = parse_fill_side(self.rules.category, msg.book_side, msg.side, msg.action)?;
        let liquidity = match msg.is_taker {
            Some(true) => FillLiquidity::Aggressive,
            Some(false) => FillLiquidity::Passive,
            None => FillLiquidity::Unknown,
        };

        self.apply_fill_inner(
            msg.trade_id,
            msg.order_id,
            msg.client_order_id,
            side,
            liquidity,
            price_ticks,
            fill_lots,
            fee_quote,
            ts_ms,
            now,
        )
    }

    pub(super) fn needs_order_lookup(
        &self,
        trade_id: &str,
        order_id: &str,
        client_id: Option<&str>,
    ) -> bool {
        !self.seen_trade_ids.contains_key(trade_id)
            && client_id.is_none_or(str::is_empty)
            // Native amends can reuse the parent's venue ID.
            && (!self.by_venue_id.contains_key(order_id)
                || self.pending_amend.as_ref().is_some_and(|a| a.venue_order_id == order_id))
    }

    /// Capture the in-flight write before any recovery fill can acknowledge it.
    /// Only one REST request can be in flight on this worker.
    pub(super) fn uncertain_write(&self) -> Option<(InternalOrderId, String)> {
        if let Some(a) = &self.pending_amend {
            return Some((a.replacement.child.clone(), a.new_client_order_id.clone()));
        }
        self.orders
            .values()
            .find(|o| o.terminal_at.is_none() && !o.acked)
            .map(|o| (o.internal_id.clone(), o.client_order_id.clone()))
    }

    pub(super) fn write_confirmed(
        &self,
        (id, client_id): &(InternalOrderId, String),
        resting: &[KalshiRestOrder],
    ) -> bool {
        self.orders.get(id).is_some_and(|o| o.terminal_at.is_some())
            || resting
                .iter()
                .any(|o| o.client_order_id.as_deref() == Some(client_id.as_str()))
    }

    /// Apply a REST fill discovered during reconnect reconciliation.
    pub fn on_rest_fill(
        &mut self,
        fill: &KalshiRestFill,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, String> {
        if !fill.ticker.eq_ignore_ascii_case(&self.rules.ticker) {
            return Ok(Vec::new());
        }
        if !self.remember_trade(&fill.trade_id, fill.ts_ms, now) {
            return Ok(Vec::new());
        }
        let price_ticks = parse_price_ticks(&fill.price)
            .map_err(|e| format!("invalid REST fill price {:?}: {e}", fill.price))?;
        let fill_lots = parse_qty_lots(&fill.count)
            .map_err(|e| format!("invalid REST fill count {:?}: {e}", fill.count))?;
        let liquidity = if fill.is_taker {
            FillLiquidity::Aggressive
        } else {
            FillLiquidity::Passive
        };
        self.apply_fill_inner(
            &fill.trade_id,
            &fill.order_id,
            fill.client_order_id.as_deref(),
            fill.side,
            liquidity,
            price_ticks,
            fill_lots,
            fill.fee_cost,
            fill.ts_ms,
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_fill_inner(
        &mut self,
        trade_id: &str,
        venue_order_id: &str,
        client_order_id: Option<&str>,
        side: Side,
        liquidity: FillLiquidity,
        price_ticks: i64,
        fill_lots: u64,
        fee_quote: f64,
        ts_ms: Option<u64>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, String> {
        let stamp = Stamp::from_ms(ts_ms, now);
        let mut events = Vec::new();
        self.confirm_amend(client_order_id, venue_order_id, stamp, now, &mut events);
        let Some(internal_id) = self.resolve_order_id(venue_order_id, client_order_id) else {
            return Err(format!(
                "unexpected Kalshi fill on {} for untracked order_id={venue_order_id} client_order_id={client_order_id:?}",
                self.rules.ticker
            ));
        };
        let Some(order) = self.orders.get_mut(&internal_id) else {
            return Ok(events);
        };
        if side != order.side {
            return Err(format!(
                "Kalshi fill side mismatch for {internal_id} on {}: fill={side:?}, order={:?}",
                self.rules.ticker, order.side
            ));
        }
        if order.venue_order_id.is_none() {
            order.venue_order_id = Some(venue_order_id.to_owned());
            self.by_venue_id
                .insert(venue_order_id.to_owned(), internal_id.clone());
        }
        if !order.acked {
            order.acked = true;
            events.push(stamp.event(OrderEvent::Accepted {
                internal_order_id: internal_id.clone(),
                venue_order_id: VenueOrderId::from(venue_order_id),
                timestamp: stamp.timestamp(),
                transaction_hash: None,
            }));
        }
        order.filled_lots = order.filled_lots.saturating_add(fill_lots);
        let signed = match side {
            Side::Buy => i128::from(fill_lots),
            Side::Sell => -i128::from(fill_lots),
        };
        self.position_lots += signed;
        let left_book = order.filled_lots >= order.qty_lots
            || order
                .final_filled_lots
                .is_some_and(|exp| order.filled_lots >= exp);
        if left_book {
            order.terminal_at.get_or_insert(now);
        }
        events.push(stamp.event(OrderEvent::Filled {
            internal_order_id: internal_id.clone(),
            fill_id: trade_id.to_owned(),
            liquidity,
            side,
            price: self.rules.wire_price_to_base(ticks_to_dollars(price_ticks)),
            quantity: self.rules.wire_qty_to_base(lots_to_contracts(fill_lots)),
            fee_quote,
            transaction_hash: None,
            left_book,
            timestamp: stamp.timestamp(),
        }));
        // Each amend specifies a cumulative count. A delayed parent fill consumes
        // capacity on every successor, but only changes the position once.
        let mut cursor = &internal_id;
        while let Some(child) = self.successors.get(cursor) {
            let successor = self.orders.get_mut(child).expect("tracked amend child");
            successor.filled_lots = successor.filled_lots.saturating_add(fill_lots);
            if successor.terminal_at.is_none() && successor.filled_lots >= successor.qty_lots {
                // Child fills may have arrived first during REST reconciliation.
                successor.terminal_at = Some(now);
                events.push(stamp.event(OrderEvent::Expired {
                    internal_order_id: child.clone(),
                    transaction_hash: None,
                    timestamp: stamp.timestamp(),
                }));
            }
            cursor = child;
        }
        Ok(events)
    }

    fn confirm_amend(
        &mut self,
        client_id: Option<&str>,
        venue_id: &str,
        stamp: Stamp,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        if self
            .pending_amend
            .as_ref()
            .is_some_and(|a| Some(a.new_client_order_id.as_str()) == client_id)
            && let Some(pending) = self.pending_amend.take()
        {
            events.extend(self.promote_amend(&pending, venue_id, stamp, now));
        }
    }

    /// Apply a real-time `user_order` WS update.
    pub fn on_ws_user_order(
        &mut self,
        msg: &WsUserOrderMsg<'_>,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        if let Some(t) = msg.ticker.or(msg.market_ticker) {
            if !t.eq_ignore_ascii_case(&self.rules.ticker) {
                return Vec::new();
            }
        }
        let stamp = Stamp::from_ms(msg.last_updated_ts_ms.or(msg.created_ts_ms), now);
        let mut events = Vec::new();
        self.confirm_amend(msg.client_order_id, msg.order_id, stamp, now, &mut events);
        let Some(internal_id) = self.resolve_order_id(msg.order_id, msg.client_order_id) else {
            return events;
        };
        let Some(order) = self.orders.get_mut(&internal_id) else {
            return events;
        };
        if order.venue_order_id.is_none() {
            order.venue_order_id = Some(msg.order_id.to_owned());
            self.by_venue_id
                .insert(msg.order_id.to_owned(), internal_id.clone());
        }
        if !order.acked {
            order.acked = true;
            events.push(stamp.event(OrderEvent::Accepted {
                internal_order_id: internal_id.clone(),
                venue_order_id: VenueOrderId::from(msg.order_id),
                timestamp: stamp.timestamp(),
                transaction_hash: None,
            }));
        }
        // Margin omits status. ReduceOnlyCancel may only cap the size,
        // so a cancellation reason alone does not prove the order is gone.
        let canceled = msg
            .status
            .is_some_and(|s| s.eq_ignore_ascii_case("canceled"))
            || (self.rules.category == KalshiCategory::Perp
                && msg
                    .last_update_reason
                    .is_some_and(|r| r.ends_with("Cancel"))
                && msg.remaining_count.and_then(|s| parse_qty_lots(s).ok()) == Some(0));
        let executed = order.is_ioc
            && msg
                .status
                .is_some_and(|s| s.eq_ignore_ascii_case("executed"));
        if (canceled || executed) && order.terminal_at.is_none() {
            let reported = msg
                .fill_count_fp
                .or(msg.fill_count)
                .and_then(|s| parse_qty_lots(s).ok())
                .unwrap_or(0);
            let expected = order.final_filled_lots.unwrap_or(0).max(reported);
            if expected > order.filled_lots {
                // The final fill can follow the user_order frame on the other channel.
                order.final_filled_lots = Some(expected);
                return events;
            }
            if executed && order.filled_lots == 0 {
                return events;
            }
            order.terminal_at = Some(now);
            if order.cancel_requested {
                events.push(stamp.event(OrderEvent::CancelAccepted {
                    internal_order_id: internal_id,
                    timestamp: stamp.timestamp(),
                    transaction_hash: None,
                }));
            } else {
                events.push(stamp.event(OrderEvent::Expired {
                    internal_order_id: internal_id,
                    timestamp: stamp.timestamp(),
                    transaction_hash: None,
                }));
            }
        }
        events
    }

    /// Reconcile tracked open orders against the venue's live resting orders
    /// list after a reconnect: settles any in-flight amend, binds venue IDs and
    /// emits `Accepted` for newly-confirmed resting orders, and settles absent
    /// orders as `CancelAccepted`, `Rejected` (if never acked or filled), or
    /// `Expired`.
    pub fn reconcile_open_orders(
        &mut self,
        resting: &[KalshiRestOrder],
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        if let Some(pending) = self.pending_amend.take() {
            if let Some(rest_ord) = resting.iter().find(|o| {
                o.client_order_id
                    .as_deref()
                    .is_some_and(|c| c == pending.new_client_order_id)
            }) {
                events.extend(self.promote_amend(
                    &pending,
                    &rest_ord.order_id,
                    Stamp::Local(now),
                    now,
                ));
            } else {
                events.extend(self.on_amend_rejected(
                    &pending.replacement,
                    RejectReason::NotSent("amend not present after reconnect".to_owned()),
                    now,
                ));
            }
        }

        let mut new_venue_bindings = Vec::new();
        for order in self.orders.values_mut() {
            if order.terminal_at.is_some() {
                continue;
            }
            let matched = resting.iter().find(|o| {
                order
                    .venue_order_id
                    .as_deref()
                    .is_some_and(|id| id == o.order_id)
                    || o.client_order_id
                        .as_deref()
                        .is_some_and(|c| c == order.client_order_id)
            });
            if let Some(rest_ord) = matched {
                if order.cancel_requested {
                    order.cancel_requested = false;
                    events.push(Stamp::Local(now).event(OrderEvent::CancelRejected {
                        internal_order_id: order.internal_id.clone(),
                        transaction_hash: None,
                        reason: RejectReason::NotSent("order still resting after reconnect".into()),
                        timestamp: now,
                    }));
                }
                if order.venue_order_id.is_none() {
                    order.venue_order_id = Some(rest_ord.order_id.clone());
                    new_venue_bindings.push((rest_ord.order_id.clone(), order.internal_id.clone()));
                }
                if !order.acked {
                    order.acked = true;
                    events.push(Stamp::Local(now).event(OrderEvent::Accepted {
                        internal_order_id: order.internal_id.clone(),
                        venue_order_id: VenueOrderId::from(rest_ord.order_id.as_str()),
                        timestamp: now,
                        transaction_hash: None,
                    }));
                }
            } else {
                order.terminal_at = Some(now);
                if order.cancel_requested {
                    events.push(Stamp::Local(now).event(OrderEvent::CancelAccepted {
                        internal_order_id: order.internal_id.clone(),
                        timestamp: now,
                        transaction_hash: None,
                    }));
                } else if !order.acked && order.filled_lots == 0 {
                    events.push(Stamp::Local(now).event(OrderEvent::Rejected {
                        internal_order_id: order.internal_id.clone(),
                        reason: RejectReason::NotSent(
                            "order not present after reconnect".to_owned(),
                        ),
                        timestamp: now,
                        transaction_hash: None,
                    }));
                } else {
                    events.push(Stamp::Local(now).event(OrderEvent::Expired {
                        internal_order_id: order.internal_id.clone(),
                        timestamp: now,
                        transaction_hash: None,
                    }));
                }
            }
        }
        for (vid, internal_id) in new_venue_bindings {
            self.by_venue_id.insert(vid, internal_id);
        }
        events
    }

    fn resolve_order_id(
        &self,
        venue_order_id: &str,
        client_order_id: Option<&str>,
    ) -> Option<InternalOrderId> {
        // Native amend can reuse the parent's venue ID.
        client_order_id
            .and_then(|id| self.by_cloid.get(id))
            .or_else(|| self.by_venue_id.get(venue_order_id))
            .cloned()
    }
}
