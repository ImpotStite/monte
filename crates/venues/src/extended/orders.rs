//! Extended order-entry state machine: tracks live orders, deduplicates fills,
//! maps Extended REST error codes and WS `statusReason`s to `RejectReason`,
//! and reconciles state on reconnect.

use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use monte_execution::{
    ExecutionError, FillLiquidity, OrderEvent, RejectReason, ReplaceOrderRequest,
    SubmitOrderRequest,
};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};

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
    pub qty: f64,
    pub filled_qty: f64,
    reported_filled_qty: f64,
    pub accepted: bool,
    pub cancel_requested: bool,
    pub is_replace: bool,
    pub terminal: bool,
}

impl TrackedOrder {
    fn filled_through(&self, target: f64, size_step: f64) -> bool {
        // A sum of decimal fills can fall a few ulps short of the snapshot.
        // Quantities are on the size grid, so a whole missing step still counts.
        target - self.filled_qty < size_step * 0.5
    }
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
    pending_history: BTreeMap<u64, WsOrder>,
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
            pending_history: BTreeMap::new(),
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

    pub(crate) fn register_submit(&mut self, req: &SubmitOrderRequest) -> String {
        let ext_id = self.alloc_external_id(&req.internal_order_id);
        self.orders.insert(
            req.internal_order_id.clone(),
            TrackedOrder {
                venue_id: None,
                qty: req.quantity,
                filled_qty: 0.0,
                reported_filled_qty: 0.0,
                accepted: false,
                cancel_requested: false,
                is_replace: false,
                terminal: false,
            },
        );
        ext_id
    }

    /// Register a replace request, marking parent `cancel_requested = true`, and return
    /// `(child_external_id, parent_external_id)`.
    pub(crate) fn register_replace(&mut self, req: &ReplaceOrderRequest) -> (String, Option<String>) {
        let parent_ext = self
            .internal_to_external
            .get(&req.cancel.internal_order_id)
            .cloned();
        if let Some(parent) = self.orders.get_mut(&req.cancel.internal_order_id) {
            parent.cancel_requested = true;
        }
        let child_ext = self.alloc_external_id(&req.submit.internal_order_id);
        self.orders.insert(
            req.submit.internal_order_id.clone(),
            TrackedOrder {
                venue_id: None,
                qty: req.submit.quantity,
                filled_qty: 0.0,
                reported_filled_qty: 0.0,
                accepted: false,
                cancel_requested: false,
                is_replace: true,
                terminal: false,
            },
        );
        (child_ext, parent_ext)
    }

    pub(crate) fn revert_cancel_requested(&mut self, id: &InternalOrderId) {
        if let Some(order) = self.orders.get_mut(id) {
            order.cancel_requested = false;
        }
    }

    pub(crate) fn mark_cancel_requested(&mut self, id: &InternalOrderId) -> bool {
        if let Some(order) = self.orders.get_mut(id) {
            order.cancel_requested = true;
            true
        } else {
            false
        }
    }

    pub(crate) fn record_venue_id(&mut self, id: &InternalOrderId, venue_id: u64) {
        if let Some(order) = self.orders.get_mut(id) {
            order.venue_id = Some(venue_id);
        }
        self.by_venue_id.insert(venue_id, id.clone());
    }

    /// Seed `seen_trade_ids` from historical account trades at startup so reconnect
    /// recovery never fatals on pre-session trade history.
    pub(crate) fn seed_seen_trades(&mut self, trades: &[WsTrade]) {
        for trade in trades {
            self.seen_trade_ids.insert(trade.id);
        }
    }

    /// History can roll off the REST page while a trade read retries or
    /// fills catch up. Keep one report per tracked order until replay.
    pub(super) fn index_history(&mut self, history: Vec<WsOrder>) -> Result<(), ExecutionError> {
        self.index_snapshot(&history)?;
        for msg in history {
            if self.external_to_internal.contains_key(&msg.external_id)
                && !self.is_terminal_external_id(&msg.external_id)
            {
                self.pending_history.insert(msg.id, msg);
            }
        }
        Ok(())
    }

    pub(super) fn take_history(&mut self) -> BTreeMap<u64, WsOrder> {
        std::mem::take(&mut self.pending_history)
    }

    /// Index IDs before replaying trades that may omit externalOrderId.
    /// Retain the highest cumulative fill across polls, even if an order
    /// disappears from the next snapshot before its trades become visible.
    pub(crate) fn index_snapshot(&mut self, orders: &[WsOrder]) -> Result<(), ExecutionError> {
        for msg in orders {
            msg.check_account_status()?;
            let Some(id) = self.external_to_internal.get(&msg.external_id) else {
                continue;
            };
            let Some(order) = self.orders.get_mut(id) else {
                continue;
            };
            self.by_venue_id.insert(msg.id, id.clone());
            order.venue_id = Some(msg.id);
            let reported = match (msg.status.as_str(), msg.filled_qty.as_deref()) {
                ("FILLED", _) => order.qty,
                ("PARTIALLY_FILLED", None) => {
                    return Err(ExecutionError::new(format!(
                        "Extended partial fill missing filledQty for order {}", msg.id
                    )));
                }
                (_, None) => continue,
                (_, Some(raw)) => raw.parse::<f64>().ok()
                    .filter(|qty| {
                        qty.is_finite() && *qty >= 0.0
                            && (msg.status != "PARTIALLY_FILLED" || *qty > 0.0)
                    })
                    .ok_or_else(|| ExecutionError::new(format!(
                        "invalid Extended filledQty {raw:?} for order {}", msg.id
                    )))?,
            };
            order.reported_filled_qty = order.reported_filled_qty.max(reported);
        }
        Ok(())
    }

    pub(crate) fn is_terminal_external_id(&self, external_id: &str) -> bool {
        self.external_to_internal
            .get(external_id)
            .and_then(|id| self.orders.get(id))
            .is_some_and(|order| order.terminal)
    }

    pub(crate) fn needs_fill_replay(&self) -> bool {
        self.orders.values().any(|order| {
            !order.filled_through(order.reported_filled_qty, self.size_step)
        })
    }

    pub(crate) fn mark_terminal(&mut self, id: &InternalOrderId) {
        if let Some(order) = self.orders.get_mut(id) {
            order.terminal = true;
        }
    }

    pub(crate) fn has_live_orders(&self) -> bool {
        self.orders.values().any(|o| !o.terminal)
    }

    /// Only infer outcomes for orders left live after explicit reports.
    pub(super) fn finish_recovery(&mut self, open: &[WsOrder], now: Timestamp) -> Vec<VenueEvent> {
        let resting: HashSet<_> = open.iter().map(|o| o.external_id.as_str()).collect();
        let mut events = Vec::new();
        for (id, order) in self.orders.iter_mut().filter(|(_, order)| !order.terminal) {
            let internal_order_id = id.clone();
            let timestamp = now;
            let transaction_hash = None;
            let event = if self
                .internal_to_external
                .get(id)
                .is_some_and(|ext| resting.contains(ext.as_str()))
            {
                if !order.cancel_requested {
                    continue;
                }
                order.cancel_requested = false;
                OrderEvent::CancelRejected {
                    timestamp,
                    internal_order_id,
                    transaction_hash,
                    reason: RejectReason::VenueError("order still open after reconnect".to_owned()),
                }
            } else {
                order.terminal = true;
                if order.cancel_requested {
                    OrderEvent::CancelAccepted {
                        timestamp,
                        internal_order_id,
                        transaction_hash,
                    }
                } else if order.accepted {
                    OrderEvent::Expired {
                        timestamp,
                        internal_order_id,
                        transaction_hash,
                    }
                } else {
                    OrderEvent::Rejected {
                        timestamp,
                        internal_order_id,
                        transaction_hash,
                        reason: RejectReason::NotSent("order absent after reconnect".to_owned()),
                    }
                }
            };
            events.push(Stamp::Local(now).event(event));
        }
        events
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
        self.by_venue_id.insert(msg.id, internal_id.clone());
        let Some(order) = self.orders.get_mut(&internal_id) else {
            return Ok(Vec::new());
        };
        order.venue_id = Some(msg.id);
        if order.terminal {
            return Ok(Vec::new());
        }

        let stamp = Stamp::from_ms(msg.updated_time.or(msg.created_time), now);
        let ts = stamp.timestamp();
        let mut out = Vec::new();

        match msg.status.as_str() {
            "NEW" | "PARTIALLY_FILLED" | "UNTRIGGERED" => {
                if !order.accepted {
                    order.accepted = true;
                    out.push(stamp.event(OrderEvent::Accepted {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        venue_order_id: VenueOrderId::from(msg.id.to_string()),
                        transaction_hash: None,
                    }));
                }
            }
            "FILLED" => {
                if !order.accepted {
                    order.accepted = true;
                    out.push(stamp.event(OrderEvent::Accepted {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        venue_order_id: VenueOrderId::from(msg.id.to_string()),
                        transaction_hash: None,
                    }));
                }
                order.terminal = true;
            }
            "REJECTED" => {
                order.terminal = true;
                let reason = map_status_reason(msg.status_reason.as_deref(), order.is_replace);
                out.push(stamp.event(OrderEvent::Rejected {
                    timestamp: ts,
                    internal_order_id: internal_id,
                    reason,
                    transaction_hash: None,
                }));
            }
            "CANCELLED" => {
                order.terminal = true;
                if !order.accepted && msg.status_reason.as_deref() == Some("POST_ONLY_FAILED") {
                    out.push(stamp.event(OrderEvent::Rejected {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        reason: RejectReason::PostOnlyWouldCross("POST_ONLY_FAILED".to_owned()),
                        transaction_hash: None,
                    }));
                } else if order.cancel_requested {
                    out.push(stamp.event(OrderEvent::CancelAccepted {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }));
                } else {
                    out.push(stamp.event(OrderEvent::Expired {
                        timestamp: ts,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }));
                }
            }
            "EXPIRED" => {
                order.terminal = true;
                out.push(stamp.event(OrderEvent::Expired {
                    timestamp: ts,
                    internal_order_id: internal_id,
                    transaction_hash: None,
                }));
            }
            _ => {}
        }
        Ok(out)
    }

    /// Process one `TRADE` update from Extended's account WebSocket or REST history.
    /// Returns fatal on liquidation/ADL/force-close (any market) or a fill for an unknown order.
    pub(crate) fn on_trade_update(
        &mut self,
        trade: &WsTrade,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !self.seen_trade_ids.insert(trade.id) {
            return Ok(Vec::new());
        }
        trade.check_account_status()?;
        if trade.market != self.market {
            return Ok(Vec::new());
        }

        let internal_id = trade
            .external_order_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .and_then(|ext| self.external_to_internal.get(ext).cloned())
            .or_else(|| self.by_venue_id.get(&trade.order_id).cloned());

        let Some(internal_id) = internal_id else {
            return Err(ExecutionError::new(format!(
                "Extended fill {} for unknown order_id {} (external {:?}) on {}",
                trade.id, trade.order_id, trade.external_order_id, trade.market
            )));
        };

        let Some(order) = self.orders.get_mut(&internal_id) else {
            return Err(ExecutionError::new(format!(
                "Extended fill {} for untracked external order {} on {}",
                trade.id,
                internal_id.as_str(),
                trade.market
            )));
        };

        let price: f64 = trade.price.parse().map_err(|err| {
            ExecutionError::new(format!("invalid Extended trade price {:?}: {err}", trade.price))
        })?;
        if !price.is_finite() || price <= 0.0 {
            return Err(ExecutionError::new(format!(
                "non-positive Extended trade price {:?} on trade {}",
                trade.price, trade.id
            )));
        }
        let qty: f64 = trade.qty.parse().map_err(|err| {
            ExecutionError::new(format!("invalid Extended trade qty {:?}: {err}", trade.qty))
        })?;
        if !qty.is_finite() || qty <= 0.0 {
            return Err(ExecutionError::new(format!(
                "non-positive Extended trade qty {:?} on trade {}",
                trade.qty, trade.id
            )));
        }
        let fee_quote: f64 = trade.fee.parse().map_err(|err| {
            ExecutionError::new(format!("invalid Extended trade fee {:?}: {err}", trade.fee))
        })?;
        if !fee_quote.is_finite() {
            return Err(ExecutionError::new(format!(
                "non-finite Extended trade fee {:?} on trade {}",
                trade.fee, trade.id
            )));
        }
        let side = match trade.side.as_str() {
            "BUY" => Side::Buy,
            "SELL" => Side::Sell,
            other => {
                return Err(ExecutionError::new(format!(
                    "unknown Extended trade side {other:?}"
                )));
            }
        };

        let stamp = Stamp::from_ms(Some(trade.created_time), now);
        let ts = stamp.timestamp();
        let mut out = Vec::new();
        if !order.accepted {
            order.accepted = true;
            out.push(stamp.event(OrderEvent::Accepted {
                timestamp: ts,
                internal_order_id: internal_id.clone(),
                venue_order_id: VenueOrderId::from(trade.order_id.to_string()),
                transaction_hash: None,
            }));
        }

        order.filled_qty += qty;
        let left_book = order.filled_through(order.qty, self.size_step);
        if left_book {
            order.terminal = true;
        }
        match side {
            Side::Buy => self.filled_net_qty += qty,
            Side::Sell => self.filled_net_qty -= qty,
        }

        let liquidity = if trade.is_taker {
            FillLiquidity::Aggressive
        } else {
            FillLiquidity::Passive
        };
        out.push(stamp.event(OrderEvent::Filled {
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
        }));
        Ok(out)
    }
}
