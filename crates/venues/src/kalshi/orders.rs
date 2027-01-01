//! Pure Kalshi order-tracking state machine for both Event V2 and Perp/Margin
//! order entry.
//!
//! Tracks orders by `InternalOrderId`, `client_order_id`, and venue `order_id`,
//! deduplicates fills by `trade_id`, tracks native `amend` replacements, and
//! reconciles signed contract positions against REST snapshots on reconnect.

use super::KalshiCategory;
use super::rest::{
    KalshiAmendOrderResponse, KalshiCancelOrderResponse, KalshiCreateOrderResponse, KalshiRestFill,
    KalshiRestOrder, parse_fill_side,
};
use super::units::{
    KalshiMarketRules, format_price_ticks, format_qty_lots, lots_to_contracts, parse_price_ticks,
    parse_qty_lots, ticks_to_dollars,
};
use crate::recovery::{Action, Fill, Order, OrderState};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId};
use monte_execution::ExecutionError;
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
    core: Order,
    client_order_id: String,
    // Receipt time controls retention. The exchange stamp belongs on the
    // eventual closure, even when executions arrive on a later channel.
    terminal_at: Option<Timestamp>,
    closure_stamp: Option<Stamp>,
}

impl TrackedOrder {
    fn report(
        &mut self,
        venue: &str,
        count: Option<u64>,
        terminal: bool,
        stamp: Stamp,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if venue.is_empty() {
            return Err(ExecutionError::new("missing Kalshi order ID"));
        }
        let mut next = self.core.clone();
        let mut actions = Vec::new();
        let venue = VenueOrderId::from(venue);
        if terminal {
            next.close_live(&venue, count, &mut actions)
                .map_err(ExecutionError::new)?;
            self.closure_stamp.get_or_insert(stamp);
        } else {
            if let Some(count) = count {
                next.fills
                    .observe(next.quantity, count, false)
                    .map_err(ExecutionError::new)?;
            }
            next.accept(&venue, &mut actions)
                .map_err(ExecutionError::new)?;
        }
        if next.live_closed() {
            self.terminal_at.get_or_insert(now);
        }
        self.core = next;
        actions
            .into_iter()
            .map(|a| a.order_event(stamp, || unreachable!()))
            .collect()
    }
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
    pub fn new(
        rules: KalshiMarketRules,
        session_tag: String,
        starting_position_lots: i128,
    ) -> Self {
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

    pub(super) fn exposure(
        &self,
    ) -> Result<crate::recovery::Exposure, monte_execution::ExecutionError> {
        let mut e = crate::recovery::Exposure::default();
        for (parent, child) in &self.successors {
            e.amend(parent, child);
        }
        if let Some(pending) = &self.pending_amend {
            e.amend(&pending.replacement.parent, &pending.replacement.child);
        }
        // The observer sees strategy fills in base units, even when the
        // account and order history use contracts.
        let step = self.rules.wire_qty_to_base(lots_to_contracts(1));
        for o in self.orders.values().filter(|o| o.terminal_at.is_none()) {
            e.track(&o.core.id, o.core.tracked(step))?;
            if let Some(a) = self
                .pending_amend
                .as_ref()
                .filter(|a| a.old_client_order_id == o.client_order_id)
            {
                e.track(
                    &a.replacement.child,
                    crate::recovery::Tracked {
                        side: o.core.side,
                        step,
                        quantity: a.total_lots,
                        executed: o.core.fills.executed(),
                        reported: 0,
                        terminal: false,
                        accepted: false,
                        cancel_pending: false,
                    },
                )?;
            }
        }
        Ok(e)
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
                o.core
                    .venue()
                    .map(|vid| (o.core.id.clone(), vid.as_str().to_owned()))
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
            core: Order::submitted_lots(
                request.internal_order_id.clone(),
                request.side,
                qty_lots,
                request.time_in_force == TimeInForce::Ioc,
            ),
            client_order_id: client_order_id.clone(),
            terminal_at: None,
            closure_stamp: None,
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
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(order) = self.orders.get_mut(internal_id) else {
            return Ok(Vec::new());
        };
        let count = resp
            .fill_count
            .as_deref()
            .map(parse_qty_lots)
            .transpose()
            .map_err(ExecutionError::new)?;
        let remaining = resp
            .remaining_count
            .as_deref()
            .map(parse_qty_lots)
            .transpose()
            .map_err(ExecutionError::new)?;
        let terminal = (is_ioc || order.core.ioc) && remaining == Some(0);
        if terminal && count.is_none() {
            return Err(ExecutionError::new("missing Kalshi IOC fill count"));
        }
        let events = order.report(
            &resp.order_id,
            count,
            terminal,
            Stamp::from_ms(resp.ts_ms, now),
            now,
        )?;
        self.by_venue_id
            .insert(resp.order_id.clone(), internal_id.clone());
        Ok(events)
    }

    /// Apply a definitive submit rejection from REST.
    pub fn on_submit_rejected(
        &mut self,
        internal_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> VenueEvent {
        if let Some(order) = self.orders.get_mut(internal_id) {
            order.core.state = OrderState::Rejected;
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
        if !order.core.active() {
            return Err(RejectReason::OrderNotLive(format!(
                "order {} is already terminal",
                request.internal_order_id
            )));
        }
        let Some(vid) = order.core.venue().map(|id| id.as_str().to_owned()) else {
            return Err(RejectReason::OrderNotLive(format!(
                "order {} has no venue_order_id yet (Kalshi cancels require ACK)",
                request.internal_order_id
            )));
        };
        order.core.cancel_pending = true;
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
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(order) = self.orders.get_mut(internal_id) else {
            return Ok(Vec::new());
        };
        if !order.core.active() {
            return Ok(Vec::new());
        }
        // reduced_by is the removed remainder, not a cumulative execution count.
        let total =
            resp.reduced_by
                .as_deref()
                .map(|raw| {
                    let removed = parse_qty_lots(raw).map_err(ExecutionError::new)?;
                    order.core.quantity.checked_sub(removed).ok_or_else(|| {
                        ExecutionError::new("Kalshi cancellation exceeds order size")
                    })
                })
                .transpose()?;
        order.core.cancel_pending = true;
        order.report(
            &resp.order_id,
            total,
            true,
            Stamp::from_ms(resp.ts_ms, now),
            now,
        )
    }

    /// Apply a cancel rejection from REST.
    pub fn on_cancel_rejected(
        &mut self,
        internal_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> VenueEvent {
        if let Some(order) = self.orders.get_mut(internal_id) {
            order.core.cancel_pending = false;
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
            if !parent.core.active() {
                return Err(RejectReason::ReplacedOrderGone);
            }
            let Some(vid) = parent.core.venue().map(|id| id.as_str().to_owned()) else {
                return Err(RejectReason::OrderNotLive(format!(
                    "parent order {} has no venue_order_id yet",
                    replacement.parent
                )));
            };
            if parent.core.side != request.submit.side {
                return Err(RejectReason::InvalidOrder(
                    "Kalshi amend cannot change order side".to_owned(),
                ));
            }
            (
                vid,
                parent.client_order_id.clone(),
                parent.core.side,
                parent.core.fills.executed(),
            )
        };

        // Kalshi Amend Order V2 / Margin `count` is total fillable count =
        // already filled + desired resting remaining count.
        let total_lots = filled_lots
            .checked_add(new_resting_qty_lots)
            .ok_or_else(|| RejectReason::InvalidSize("Kalshi amend size overflow".into()))?;
        if self.orders[&replacement.parent].core.fills.reported() >= total_lots {
            return Err(RejectReason::InvalidSize(
                "Kalshi amend leaves no unfilled quantity".into(),
            ));
        }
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
        count: Option<u64>,
        stamp: Stamp,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let parent = self
            .orders
            .get_mut(&prepared.replacement.parent)
            .ok_or_else(|| ExecutionError::new("missing Kalshi amend parent"))?;
        let core = parent
            .core
            .successor(
                prepared.replacement.child.clone(),
                VenueOrderId::from(new_venue_order_id),
                prepared.total_lots,
                count,
            )
            .map_err(ExecutionError::new)?;
        parent.terminal_at = Some(now);
        self.pending_amend = None;
        self.successors.insert(
            prepared.replacement.parent.clone(),
            prepared.replacement.child.clone(),
        );
        let tracked = TrackedOrder {
            core,
            client_order_id: prepared.new_client_order_id.clone(),
            terminal_at: None,
            closure_stamp: None,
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

        Ok(prepared
            .replacement
            .accepted(
                stamp.timestamp(),
                VenueOrderId::from(new_venue_order_id),
                None,
            )
            .into_iter()
            .map(|ev| stamp.event(ev))
            .collect())
    }

    /// Apply a successful `AmendOrderResponse` (`200`).
    /// Moves tracking from `parent` to `child` on the same (or updated) venue
    /// `order_id` and emits `[CancelAccepted(parent), Accepted(child)]`.
    pub fn on_amend_accepted(
        &mut self,
        prepared: &PreparedAmend,
        resp: &KalshiAmendOrderResponse,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let count = resp
            .fill_count
            .as_deref()
            .map(parse_qty_lots)
            .transpose()
            .map_err(ExecutionError::new)?;
        let stamp = Stamp::from_ms(resp.ts_ms, now);
        if let Some(child) = self.orders.get_mut(&prepared.replacement.child) {
            return child.report(&resp.order_id, count, false, stamp, now);
        }
        self.promote_amend(prepared, &resp.order_id, count, stamp, now)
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
        if self.seen_trade_ids.contains_key(msg.trade_id) {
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
        let ts_ms = msg
            .ts_ms
            .or_else(|| msg.ts.map(|s| s.saturating_mul(1_000)));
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
            .find(|o| o.terminal_at.is_none() && o.core.venue().is_none())
            .map(|o| (o.core.id.clone(), o.client_order_id.clone()))
    }

    /// Bind a confirmed create or amend before the next await so cleanup can
    /// cancel it even if the socket closes and subsequent listings fail.
    pub(super) fn bind_resting_write(
        &mut self,
        (id, client_id): &(InternalOrderId, String),
        resting: &[KalshiRestOrder],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(row) = resting
            .iter()
            .find(|row| row.client_order_id.as_deref() == Some(client_id.as_str()))
        else {
            return Ok(Vec::new());
        };
        let stamp = Stamp::Local(now);
        if let Some(pending) = self.pending_amend.clone() {
            return self.promote_amend(&pending, &row.order_id, None, stamp, now);
        }
        let Some(order) = self.orders.get_mut(id) else {
            return Ok(Vec::new());
        };
        if order.terminal_at.is_some() || order.core.venue().is_some() {
            return Ok(Vec::new());
        }
        let events = order.report(&row.order_id, None, false, stamp, now)?;
        self.by_venue_id.insert(row.order_id.clone(), id.clone());
        Ok(events)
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
        if self.seen_trade_ids.contains_key(&fill.trade_id) {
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
        if trade_id.is_empty()
            || venue_order_id.is_empty()
            || !fee_quote.is_finite()
            || fill_lots == 0
        {
            return Err("invalid Kalshi execution".into());
        }
        let stamp = Stamp::from_ms(ts_ms, now);
        let mut events = Vec::new();
        if let Some(amend) = self
            .pending_amend
            .as_ref()
            .filter(|a| Some(a.new_client_order_id.as_str()) == client_order_id)
        {
            let parent = &self.orders[&amend.replacement.parent].core;
            if amend.side != side
                || parent.fills.executed().saturating_add(fill_lots) > amend.total_lots
            {
                return Err("Kalshi execution conflicts with pending amend".into());
            }
        }
        self.confirm_amend(client_order_id, venue_order_id, stamp, now, &mut events)
            .map_err(|e| e.to_string())?;
        let Some(internal_id) = self.resolve_order_id(venue_order_id, client_order_id) else {
            return Err(format!(
                "unexpected Kalshi fill on {} for untracked order_id={venue_order_id} client_order_id={client_order_id:?}",
                self.rules.ticker
            ));
        };
        let order = &self.orders[&internal_id];
        if side != order.core.side
            || client_order_id.is_some_and(|c| !c.is_empty() && c != order.client_order_id)
        {
            return Err(format!(
                "Kalshi fill side or client ID mismatch for {internal_id}"
            ));
        }
        let mut next = order.core.clone();
        let mut actions = Vec::new();
        next.execute_live(
            &Fill {
                order: internal_id.clone(),
                venue: VenueOrderId::from(venue_order_id),
                trade: trade_id.to_owned(),
                quantity: fill_lots,
            },
            &mut actions,
        )?;
        // Validate the entire chain before committing a trade ID, position,
        // or any predecessor. A late parent trade consumes capacity once
        // on each successor and changes the account position only once.
        let mut staged = Vec::new();
        let mut cursor = &internal_id;
        while let Some(child) = self.successors.get(cursor) {
            let mut successor = self.orders[child].core.clone();
            let outcome = successor.inherit_execution(fill_lots)?;
            staged.push((successor, outcome));
            cursor = child;
        }
        let order = self.orders.get_mut(&internal_id).expect("resolved order");
        let left_book = next.fills.executed() == next.quantity;
        order.core = next;
        if order.core.live_closed() {
            order.terminal_at.get_or_insert(now);
        }
        if !self.successors.contains_key(&internal_id) {
            self.by_venue_id
                .insert(venue_order_id.to_owned(), internal_id.clone());
        }
        for action in actions {
            events.push(match action {
                Action::Filled(_) => stamp.event(OrderEvent::Filled {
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
                }),
                Action::Accepted(..) => action
                    .order_event(stamp, || unreachable!())
                    .map_err(|e| e.to_string())?,
                _ => action
                    .order_event(order.closure_stamp.unwrap_or(stamp), || unreachable!())
                    .map_err(|e| e.to_string())?,
            });
        }
        for (successor, outcome) in staged {
            let child = self
                .orders
                .get_mut(&successor.id)
                .expect("tracked successor");
            if successor.live_closed() {
                child.terminal_at.get_or_insert(now);
            }
            child.core = successor;
            if let Some(action) = outcome {
                events.push(
                    action
                        .order_event(child.closure_stamp.unwrap_or(stamp), || unreachable!())
                        .map_err(|e| e.to_string())?,
                );
            }
        }
        self.remember_trade(trade_id, ts_ms, now);
        self.position_lots += if side == Side::Buy {
            i128::from(fill_lots)
        } else {
            -i128::from(fill_lots)
        };
        Ok(events)
    }

    fn confirm_amend(
        &mut self,
        client_id: Option<&str>,
        venue_id: &str,
        stamp: Stamp,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if let Some(pending) = self
            .pending_amend
            .as_ref()
            .filter(|a| Some(a.new_client_order_id.as_str()) == client_id)
            .cloned()
        {
            events.extend(self.promote_amend(&pending, venue_id, None, stamp, now)?);
        }
        Ok(())
    }

    /// Apply a real-time `user_order` WS update.
    pub fn on_ws_user_order(
        &mut self,
        msg: &WsUserOrderMsg<'_>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if msg
            .ticker
            .or(msg.market_ticker)
            .is_some_and(|t| !t.eq_ignore_ascii_case(&self.rules.ticker))
        {
            return Ok(Vec::new());
        }
        let stamp = Stamp::from_ms(msg.last_updated_ts_ms.or(msg.created_ts_ms), now);
        let mut events = Vec::new();
        let reported = msg
            .fill_count_fp
            .or(msg.fill_count)
            .map(parse_qty_lots)
            .transpose()
            .map_err(ExecutionError::new)?;
        self.confirm_amend(msg.client_order_id, msg.order_id, stamp, now, &mut events)?;
        let Some(internal_id) = self.resolve_order_id(msg.order_id, msg.client_order_id) else {
            return Ok(events);
        };
        let order = self.orders.get_mut(&internal_id).expect("resolved order");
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
        // The order is already rejected, so a cancel without fills adds nothing.
        // Kalshi sends one after refusing a post-only order that would cross.
        if canceled
            && reported.unwrap_or(0) == 0
            && matches!(order.core.state, OrderState::Rejected)
        {
            return Ok(events);
        }
        let executed = msg
            .status
            .is_some_and(|s| s.eq_ignore_ascii_case("executed"));
        let total = if executed && !order.core.ioc {
            Some(order.core.quantity)
        } else {
            reported
        };
        if executed && total.is_none() {
            return Err(ExecutionError::new("missing Kalshi execution total"));
        }
        events.extend(order.report(msg.order_id, total, canceled || executed, stamp, now)?);
        if !self.successors.contains_key(&internal_id) {
            self.by_venue_id
                .insert(msg.order_id.to_owned(), internal_id);
        }
        Ok(events)
    }

    /// Check the listing before publishing any closures. An amend may
    /// retain its parent's venue ID and cumulative executions.
    pub(super) fn recovery_book(
        &self,
        resting: &[KalshiRestOrder],
    ) -> Result<crate::recovery::native::Book, monte_execution::ExecutionError> {
        let mut book = crate::recovery::native::Book::default();
        for row in resting {
            let Some(order) = self
                .cleanup_order_id(row)
                .and_then(|id| self.orders.get(&id))
            else {
                return Err(ExecutionError::new(
                    "Kalshi untracked resting order during recovery",
                ));
            };
            let amend = self
                .pending_amend
                .as_ref()
                .filter(|a| row.client_order_id.as_deref() == Some(&a.new_client_order_id));
            let (id, quantity) = amend.map_or((&order.core.id, order.core.quantity), |a| {
                (&a.replacement.child, a.total_lots)
            });
            if order.terminal_at.is_some()
                || order
                    .core
                    .venue()
                    .is_some_and(|v| v.as_str() != row.order_id && amend.is_none())
            {
                book.pending();
                continue;
            }
            // A resting row can lag a fill or an in-place amend. It gives
            // a lower bound, unlike a terminal execution report.
            book.reported(
                id,
                parse_qty_lots(&row.fill_count).map_err(ExecutionError::new)?,
            );
            book.resting(
                id,
                Some(&row.order_id),
                order.core.side,
                quantity,
                order.core.fills.executed(),
                order.core.ioc,
            )?;
        }
        for order in self.orders.values() {
            book.executed(&order.core.id, order.core.fills.executed());
            if order.terminal_at.is_none() && order.core.fills.missing() {
                book.pending();
            }
        }
        Ok(book)
    }

    /// Reconcile tracked open orders against the venue's live resting orders
    /// list after a reconnect: settles any in-flight amend, binds venue IDs and
    /// emits `Accepted` for newly confirmed resting orders. Absence cannot
    /// prove that an unanswered placement was rejected.
    pub fn reconcile_open_orders(
        &mut self,
        resting: &[KalshiRestOrder],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        if let Some(pending) = self.pending_amend.clone() {
            if let Some(rest_ord) = resting.iter().find(|o| {
                o.client_order_id
                    .as_deref()
                    .is_some_and(|c| c == pending.new_client_order_id)
            }) {
                events.extend(self.promote_amend(
                    &pending,
                    &rest_ord.order_id,
                    None,
                    Stamp::Local(now),
                    now,
                )?);
            } else {
                events.extend(self.on_amend_rejected(
                    &pending.replacement,
                    RejectReason::NotSent("amend not present after reconnect".to_owned()),
                    now,
                ));
            }
        }

        for order in self.orders.values_mut().filter(|o| o.terminal_at.is_none()) {
            let stamp = Stamp::Local(now);
            let matched = resting.iter().find(|row| {
                order
                    .core
                    .venue()
                    .is_some_and(|v| v.as_str() == row.order_id)
                    || row.client_order_id.as_deref() == Some(&order.client_order_id)
            });
            if let Some(row) = matched {
                let count = parse_qty_lots(&row.fill_count).map_err(ExecutionError::new)?;
                events.extend(order.report(&row.order_id, Some(count), false, stamp, now)?);
                self.by_venue_id
                    .insert(row.order_id.clone(), order.core.id.clone());
                if std::mem::take(&mut order.core.cancel_pending) {
                    events.push(stamp.event(OrderEvent::CancelRejected {
                        internal_order_id: order.core.id.clone(),
                        transaction_hash: None,
                        reason: RejectReason::NotSent("order still resting after reconnect".into()),
                        timestamp: now,
                    }));
                }
            } else {
                let venue = order
                    .core
                    .venue()
                    .ok_or_else(|| ExecutionError::new("unconfirmed Kalshi placement"))?
                    .as_str()
                    .to_owned();
                events.extend(order.report(&venue, None, true, stamp, now)?);
            }
        }
        Ok(events)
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
