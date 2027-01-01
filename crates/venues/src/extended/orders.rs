//! Extended order-entry state machine: tracks live orders, deduplicates fills,
//! maps Extended REST error codes and WS `statusReason`s to `RejectReason`,
//! and reconciles state on reconnect.

pub(super) mod recovery;

use crate::recovery::{Action, Fill, Order, OrderState, driver::size};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use monte_execution::{
    ExecutionError, FillLiquidity, OrderEvent, RejectReason, ReplaceOrderRequest,
    SubmitOrderRequest,
};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};

/// Map an Extended REST error `(http_status, error_code, message)` to a specific [`RejectReason`].
pub(crate) fn map_rest_error(
    http_status: u16,
    code: Option<i64>,
    message: &str,
    is_replace: bool,
    is_cancel: bool,
) -> RejectReason {
    let desc = match code {
        Some(c) => format!("Extended error {c}: {message}"),
        None => format!("Extended HTTP {http_status}: {message}"),
    };
    if http_status == 429 || code == Some(429) || code == Some(1950) {
        return RejectReason::RateLimited(desc);
    }
    match code {
        Some(1120..=1123) => RejectReason::InvalidSize(desc),
        Some(1124 | 1125 | 1130 | 1141) => RejectReason::InvalidPrice(desc),
        Some(1128 | 1132 | 1133 | 1134 | 1135 | 1139 | 1151 | 1152 | 1157 | 1158 | 1160) => {
            RejectReason::InvalidOrder(desc)
        }
        Some(1142) => {
            if is_replace {
                RejectReason::ReplacedOrderGone
            } else {
                RejectReason::OrderNotLive(desc)
            }
        }
        Some(404) if is_cancel => RejectReason::OrderNotLive(desc),
        _ if http_status == 404 && is_cancel => RejectReason::OrderNotLive(desc),
        _ => RejectReason::VenueError(desc),
    }
}

/// Map an Extended WS `statusReason` to a specific [`RejectReason`].
pub(crate) fn map_status_reason(reason: Option<&str>, is_replace: bool) -> RejectReason {
    let raw = reason.unwrap_or("UNKNOWN");
    match raw {
        "POST_ONLY_FAILED" => RejectReason::PostOnlyWouldCross(raw.to_owned()),
        "INVALID_QTY" | "INVALID_VALUE" => RejectReason::InvalidSize(raw.to_owned()),
        "INVALID_PRICE" => RejectReason::InvalidPrice(raw.to_owned()),
        "INVALID_FEE" | "INVALID_EXPIRE_TIME" | "INVALID_LEVERAGE" => {
            RejectReason::InvalidOrder(raw.to_owned())
        }
        "PREV_ORDER_NOT_FOUND" | "PREV_ORDER_TRIGGERED" => {
            if is_replace {
                RejectReason::ReplacedOrderGone
            } else {
                RejectReason::OrderNotLive(raw.to_owned())
            }
        }
        _ => RejectReason::VenueError(format!("Extended order rejected: {raw}")),
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TrackedOrder {
    pub venue_id: Option<u64>,
    price: f64,
    core: Order,
    pub is_replace: bool,
    terminal_at: Option<Stamp>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsOrder {
    pub id: u64,
    pub external_id: String,
    pub market: String,
    pub status: String,
    #[serde(default)]
    pub filled_qty: Option<String>,
    #[serde(default)]
    pub status_reason: Option<String>,
    #[serde(default)]
    pub updated_time: Option<u64>,
    #[serde(default)]
    pub created_time: Option<u64>,
}

impl WsOrder {
    /// `status`, corrected where Extended's word for how an order ended is
    /// not ours: a crossing post-only order is a rejection even when Extended
    /// cancels it, and an IOC that found no liquidity is not one even when
    /// Extended rejects it.
    fn outcome(&self, ioc: bool) -> &str {
        match (self.status.as_str(), self.status_reason.as_deref()) {
            ("CANCELLED", Some("POST_ONLY_FAILED")) => "REJECTED",
            ("REJECTED", Some("NO_LIQUIDITY")) if ioc => "CANCELLED",
            (status, _) => status,
        }
    }

    pub(super) fn check_account_status(&self) -> Result<(), ExecutionError> {
        // Account-level liquidation / negative equity is fatal regardless of market.
        if matches!(
            self.status_reason.as_deref(),
            Some("ACCOUNT_LIQUIDATION" | "NEGATIVE_EQUITY")
        ) {
            return Err(ExecutionError::new(format!(
                "Extended account liquidation or negative equity on order {} (market {}, {:?})",
                self.id, self.market, self.status_reason
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsTrade {
    pub id: u64,
    pub market: String,
    pub order_id: u64,
    #[serde(default, alias = "externalId")]
    pub external_order_id: Option<String>,
    pub side: String,
    pub price: String,
    pub qty: String,
    pub fee: String,
    pub trade_type: String,
    pub created_time: u64,
    pub is_taker: bool,
}

impl WsTrade {
    fn details(&self) -> Result<(f64, f64, f64, Side), ExecutionError> {
        let price: f64 = self.price.parse().map_err(|err| {
            ExecutionError::new(format!(
                "invalid Extended trade price {:?}: {err}",
                self.price
            ))
        })?;
        if !price.is_finite() || price <= 0.0 {
            return Err(ExecutionError::new(format!(
                "non-positive Extended trade price {:?} on trade {}",
                self.price, self.id
            )));
        }
        let qty: f64 = self.qty.parse().map_err(|err| {
            ExecutionError::new(format!("invalid Extended trade qty {:?}: {err}", self.qty))
        })?;
        if !qty.is_finite() || qty <= 0.0 {
            return Err(ExecutionError::new(format!(
                "non-positive Extended trade qty {:?} on trade {}",
                self.qty, self.id
            )));
        }
        let fee_quote: f64 = self.fee.parse().map_err(|err| {
            ExecutionError::new(format!("invalid Extended trade fee {:?}: {err}", self.fee))
        })?;
        if !fee_quote.is_finite() {
            return Err(ExecutionError::new(format!(
                "non-finite Extended trade fee {:?} on trade {}",
                self.fee, self.id
            )));
        }
        let side = match self.side.as_str() {
            "BUY" => Side::Buy,
            "SELL" => Side::Sell,
            other => {
                return Err(ExecutionError::new(format!(
                    "unknown Extended trade side {other:?}"
                )));
            }
        };

        Ok((price, qty, fee_quote, side))
    }

    pub(super) fn check_account_status(&self) -> Result<(), ExecutionError> {
        // Account-level liquidation / ADL / force-close is fatal regardless of market.
        if matches!(
            self.trade_type.as_str(),
            "LIQUIDATION" | "DELEVERAGE" | "FORCE_CLOSE"
        ) {
            return Err(ExecutionError::new(format!(
                "Extended fatal trade type {} on trade {} (market {})",
                self.trade_type, self.id, self.market
            )));
        }
        Ok(())
    }
}

/// Manages all live orders and fill deduplication for one Extended market.
pub(crate) struct OrderTracker {
    market: String,
    size_step: f64,
    session_prefix: String,
    next_seq: u64,
    orders: HashMap<InternalOrderId, TrackedOrder>,
    internal_to_external: HashMap<InternalOrderId, String>,
    external_to_internal: HashMap<String, InternalOrderId>,
    by_venue_id: HashMap<u64, InternalOrderId>,
    seen_trade_ids: HashSet<u64>,
    pending_reports: Vec<WsOrder>,
    /// Net signed base-quantity change from fills we have emitted since startup.
    pub filled_net_qty: f64,
}

impl OrderTracker {
    pub(crate) fn new(market: String, size_step: f64) -> Self {
        let start_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            market,
            size_step,
            session_prefix: format!("monte-{start_ms}-"),
            next_seq: 0,
            orders: HashMap::new(),
            internal_to_external: HashMap::new(),
            external_to_internal: HashMap::new(),
            by_venue_id: HashMap::new(),
            seen_trade_ids: HashSet::new(),
            pending_reports: Vec::new(),
            filled_net_qty: 0.0,
        }
    }

    fn alloc_external_id(&mut self, internal_id: &InternalOrderId) -> String {
        self.next_seq += 1;
        let ext_id = format!("{}{}", self.session_prefix, self.next_seq);
        self.internal_to_external
            .insert(internal_id.clone(), ext_id.clone());
        self.external_to_internal
            .insert(ext_id.clone(), internal_id.clone());
        ext_id
    }

    pub(crate) fn external_id_for(&self, id: &InternalOrderId) -> Option<&str> {
        self.internal_to_external.get(id).map(String::as_str)
    }

    pub(crate) fn register_submit(
        &mut self,
        req: &SubmitOrderRequest,
    ) -> Result<String, RejectReason> {
        let core = Order::submitted(req, self.size_step)?;
        let ext_id = self.alloc_external_id(&req.internal_order_id);
        self.orders.insert(
            req.internal_order_id.clone(),
            TrackedOrder {
                core,
                price: req.price,
                venue_id: None,
                is_replace: false,
                terminal_at: None,
            },
        );
        Ok(ext_id)
    }

    pub(crate) fn register_replace(
        &mut self,
        req: &ReplaceOrderRequest,
    ) -> Result<(String, Option<String>), RejectReason> {
        let parent_ext = self
            .internal_to_external
            .get(&req.cancel.internal_order_id)
            .cloned();
        let child_ext = self.register_submit(&req.submit)?;
        self.orders
            .get_mut(&req.submit.internal_order_id)
            .unwrap()
            .is_replace = true;
        self.mark_cancel_requested(&req.cancel.internal_order_id);
        Ok((child_ext, parent_ext))
    }

    /// The limit price of an order sent this session.
    pub(super) fn price(&self, id: &InternalOrderId) -> Option<f64> {
        self.orders.get(id).map(|order| order.price)
    }

    /// Whether the order may still rest or fill, as far as we have been told.
    pub(super) fn is_active(&self, id: &InternalOrderId) -> bool {
        self.orders.get(id).is_some_and(|order| order.core.active())
    }

    /// Whether nothing has yet said that the venue took or refused the order.
    pub(super) fn is_unanswered(&self, id: &InternalOrderId) -> bool {
        self.orders
            .get(id)
            .is_some_and(|order| order.core.uncertain())
    }

    /// Whether `trade` names only a venue order ID we have not seen. While a
    /// submit is unanswered, it can be that order's fill.
    pub(super) fn cannot_place(&self, trade: &WsTrade) -> bool {
        trade.market == self.market
            && trade.external_order_id.is_none()
            && !self.by_venue_id.contains_key(&trade.order_id)
            && !self.seen_trade_ids.contains(&trade.id)
            && trade.check_account_status().is_ok()
    }

    pub(crate) fn revert_cancel_requested(&mut self, id: &InternalOrderId) {
        if let Some(order) = self.orders.get_mut(id) {
            order.core.cancel_pending = false;
        }
    }

    pub(crate) fn mark_cancel_requested(&mut self, id: &InternalOrderId) -> bool {
        if let Some(order) = self.orders.get_mut(id) {
            order.core.cancel_pending = true;
            true
        } else {
            false
        }
    }

    /// Take the venue's ID from the reply to a submit. An account event may
    /// have given it first, and must agree.
    pub(crate) fn record_venue_id(
        &mut self,
        id: &InternalOrderId,
        venue_id: u64,
    ) -> Result<(), ExecutionError> {
        if self
            .by_venue_id
            .get(&venue_id)
            .is_some_and(|owner| owner != id)
        {
            return Err(ExecutionError::new("conflicting Extended venue order ID"));
        }
        if let Some(order) = self.orders.get_mut(id) {
            if order.venue_id.is_some_and(|old| old != venue_id) {
                return Err(ExecutionError::new("conflicting Extended venue order ID"));
            }
            order.venue_id = Some(venue_id);
        }
        self.by_venue_id.insert(venue_id, id.clone());
        Ok(())
    }

    /// Seed `seen_trade_ids` from historical account trades at startup so reconnect
    /// recovery never fatals on pre-session trade history.
    pub(crate) fn seed_seen_trades(&mut self, trades: &[WsTrade]) {
        for trade in trades {
            self.seen_trade_ids.insert(trade.id);
        }
    }

    /// Preserve each observation until the next complete batch, even if a
    /// later request fails or the socket drops. Only a fresh read proves open.
    pub(super) fn remember_reports(&mut self, reports: Vec<WsOrder>) -> Result<(), ExecutionError> {
        self.index_snapshot(&reports)?;
        self.pending_reports
            .extend(reports.into_iter().filter(|msg| {
                msg.market == self.market
                    && self.external_to_internal.contains_key(&msg.external_id)
            }));
        Ok(())
    }

    /// Index IDs before replaying trades that may omit externalOrderId.
    /// Retain the highest cumulative fill across polls, even if an order
    /// disappears from the next snapshot before its trades become visible.
    pub(crate) fn index_snapshot(&mut self, orders: &[WsOrder]) -> Result<(), ExecutionError> {
        for msg in orders {
            msg.check_account_status()?;
            if msg.market != self.market {
                continue;
            }
            let Some(id) = self.external_to_internal.get(&msg.external_id) else {
                continue;
            };
            let Some(order) = self.orders.get_mut(id) else {
                continue;
            };
            if order.venue_id.is_some_and(|old| old != msg.id)
                || self
                    .by_venue_id
                    .get(&msg.id)
                    .is_some_and(|owner| owner != id)
            {
                return Err(ExecutionError::new("conflicting Extended venue order ID"));
            }
            self.by_venue_id.insert(msg.id, id.clone());
            order.venue_id = Some(msg.id);
            let outcome = msg.outcome(order.core.ioc);
            if outcome == "REJECTED" {
                order.core.fills.reject().map_err(ExecutionError::new)?;
            }
            let reported = match (outcome, msg.filled_qty.as_deref()) {
                ("FILLED", _) => order.core.quantity as f64 * self.size_step,
                ("PARTIALLY_FILLED", None) => {
                    return Err(ExecutionError::new(format!(
                        "Extended partial fill missing filledQty for order {}",
                        msg.id
                    )));
                }
                // A missed IOC filled nothing, whether or not the report says so.
                ("CANCELLED", None) if msg.status == "REJECTED" => 0.0,
                (_, None) => continue,
                (_, Some(raw)) => raw
                    .parse::<f64>()
                    .ok()
                    .filter(|qty| {
                        qty.is_finite()
                            && *qty >= 0.0
                            && (msg.status != "PARTIALLY_FILLED" || *qty > 0.0)
                    })
                    .ok_or_else(|| {
                        ExecutionError::new(format!(
                            "invalid Extended filledQty {raw:?} for order {}",
                            msg.id
                        ))
                    })?,
            };
            let terminal = matches!(outcome, "FILLED" | "CANCELLED" | "EXPIRED");
            order
                .core
                .fills
                .observe(
                    order.core.quantity,
                    size(reported, self.size_step)?,
                    terminal,
                )
                .map_err(ExecutionError::new)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn is_terminal_external_id(&self, external_id: &str) -> bool {
        self.external_to_internal
            .get(external_id)
            .and_then(|id| self.orders.get(id))
            .is_some_and(|order| !order.core.active())
    }

    #[cfg(test)]
    pub(crate) fn needs_fill_replay(&self) -> bool {
        self.orders.values().any(|order| order.core.fills.missing())
    }

    pub(crate) fn mark_rejected(&mut self, id: &InternalOrderId) -> Result<(), ExecutionError> {
        if let Some(order) = self.orders.get_mut(id) {
            order.core.fills.reject().map_err(ExecutionError::new)?;
            order.core.state = OrderState::Rejected;
        }
        Ok(())
    }

    pub(crate) fn has_live_orders(&self) -> bool {
        self.orders.values().any(|o| o.core.active())
    }

    /// Process one `ORDER` update from Extended's account WebSocket or REST poll.
    pub(crate) fn on_order_update(
        &mut self,
        msg: &WsOrder,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        msg.check_account_status()?;
        if msg.market != self.market {
            return Ok(Vec::new());
        }

        let Some(internal_id) = self.external_to_internal.get(&msg.external_id).cloned() else {
            return Ok(Vec::new());
        };
        self.index_snapshot(std::slice::from_ref(msg))?;
        let Some(order) = self.orders.get_mut(&internal_id) else {
            return Ok(Vec::new());
        };
        if !order.core.active() {
            return Ok(vec![]);
        }
        let stamp = Stamp::from_ms(msg.updated_time.or(msg.created_time), now);
        let venue = VenueOrderId::from(msg.id.to_string());
        let mut actions = vec![];
        match msg.outcome(order.core.ioc) {
            "REJECTED" => {
                if order.core.venue().is_some() {
                    return Err(ExecutionError::new("Extended rejection after acceptance"));
                }
                order.core.state = OrderState::Rejected;
                return Ok(vec![stamp.event(OrderEvent::Rejected {
                    timestamp: stamp.timestamp(),
                    internal_order_id: internal_id,
                    reason: map_status_reason(msg.status_reason.as_deref(), order.is_replace),
                    transaction_hash: None,
                })]);
            }
            "NEW" | "PARTIALLY_FILLED" | "UNTRIGGERED" => order
                .core
                .accept(&venue, &mut actions)
                .map_err(ExecutionError::new)?,
            "FILLED" | "CANCELLED" | "EXPIRED" => {
                if msg.status == "EXPIRED" {
                    order.core.cancel_pending = false;
                }
                order.terminal_at = Some(stamp);
                let total = order.core.fills.total();
                order
                    .core
                    .close_live(&venue, total, &mut actions)
                    .map_err(ExecutionError::new)?;
            }
            _ => {}
        }
        actions
            .into_iter()
            .map(|a| a.order_event(stamp, retry_reason))
            .collect()
    }

    fn trade_owner(&self, trade: &WsTrade, side: Side) -> Result<&InternalOrderId, ExecutionError> {
        let by_external = trade
            .external_order_id
            .as_ref()
            .and_then(|ext| self.external_to_internal.get(ext));
        let by_venue = self.by_venue_id.get(&trade.order_id);
        let id = by_external.or(by_venue).ok_or_else(|| {
            ExecutionError::new(format!(
                "Extended fill {} for unknown order_id {} on {}",
                trade.id, trade.order_id, trade.market
            ))
        })?;
        let order = &self.orders[id];
        if side != order.core.side
            || by_venue.is_some_and(|owner| owner != id)
            || order.venue_id.is_some_and(|venue| venue != trade.order_id)
        {
            return Err(ExecutionError::new(
                "conflicting Extended fill identity or side",
            ));
        }
        Ok(id)
    }

    /// Process one `TRADE` update from Extended's account WebSocket or REST history.
    /// Returns fatal on liquidation/ADL/force-close (any market) or a fill for an unknown order.
    pub(crate) fn on_trade_update(
        &mut self,
        trade: &WsTrade,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.seen_trade_ids.contains(&trade.id) {
            return Ok(Vec::new());
        }
        trade.check_account_status()?;
        if trade.market != self.market {
            return Ok(Vec::new());
        }
        let (_, qty, _, side) = trade.details()?;
        let id = self.trade_owner(trade, side)?.clone();
        let order = self.orders.get_mut(&id).unwrap();
        let mut actions = vec![];
        let fill = Fill {
            order: id.clone(),
            venue: trade.order_id.to_string().into(),
            trade: trade.id.to_string(),
            quantity: size(qty, self.size_step)?,
        };
        order
            .core
            .execute_live(&fill, &mut actions)
            .map_err(ExecutionError::new)?;
        let left = order.core.fills.executed() == order.core.quantity;
        let stamp = Stamp::from_ms(Some(trade.created_time), now);
        let terminal = order.terminal_at.unwrap_or(stamp);
        let mut out = vec![];
        for action in actions {
            out.push(match action {
                Action::Filled(_) => self.publish_trade(trade, now, left)?,
                Action::Accepted(..) => action.order_event(stamp, retry_reason)?,
                _ => action.order_event(terminal, retry_reason)?,
            });
        }
        Ok(out)
    }

    fn publish_trade(
        &mut self,
        trade: &WsTrade,
        now: Timestamp,
        left_book: bool,
    ) -> Result<VenueEvent, ExecutionError> {
        let (price, qty, fee_quote, side) = trade.details()?;
        let internal_id = self.trade_owner(trade, side)?.clone();
        self.seen_trade_ids.insert(trade.id);
        self.orders.get_mut(&internal_id).unwrap().venue_id = Some(trade.order_id);
        self.by_venue_id.insert(trade.order_id, internal_id.clone());
        let stamp = Stamp::from_ms(Some(trade.created_time), now);
        let ts = stamp.timestamp();
        match side {
            Side::Buy => self.filled_net_qty += qty,
            Side::Sell => self.filled_net_qty -= qty,
        }

        let liquidity = if trade.is_taker {
            FillLiquidity::Aggressive
        } else {
            FillLiquidity::Passive
        };
        Ok(stamp.event(OrderEvent::Filled {
            timestamp: ts,
            internal_order_id: internal_id,
            fill_id: trade.id.to_string(),
            liquidity,
            side,
            price,
            quantity: qty,
            fee_quote,
            transaction_hash: None,
            left_book,
        }))
    }
}

fn retry_reason() -> RejectReason {
    RejectReason::VenueError("order still open after reconnect".into())
}
