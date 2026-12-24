//! Pure QFEX order-entry state machine: command preparation, order response
//! handling, native modify tracking, and soft-liquidation `reduce_only` updates.

pub(super) use super::wire::{
    QfexErrResponse, QfexFillResponse, QfexMarketRules, QfexOrderResponse, QfexUserTrade,
    classify_order_status_reject, is_modify_reject_status, side_to_wire, stamped_event,
    unix_secs_to_ns,
};
use crate::worker::VenueEvent;
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId};
use monte_execution::{
    CancelOrderRequest, OrderEvent, RejectReason, ReplaceOrderRequest, Replacement,
    SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug)]
pub(super) struct TrackedOrder {
    pub(super) internal_id: InternalOrderId,
    pub(super) client_order_id: String,
    pub(super) venue_order_id: Option<String>,
    pub(super) side: Side,
    pub(super) order_type: &'static str,
    pub(super) qty_lots: u64,
    pub(super) filled_lots: u64,
    pub(super) ioc: bool,
    // A report may precede the corresponding trades and the disconnect.
    pub(super) reported_lots: u64,
    pub(super) missing_final_size: bool,
    pub(super) reduce_only: bool,
    pub(super) cancel_requested: bool,
    pub(super) acked: bool,
    pub(super) terminal: bool,
}

#[derive(Clone, Debug)]
pub(super) struct PendingModify {
    pub(super) parent_internal_id: InternalOrderId,
    pub(super) child_internal_id: InternalOrderId,
    pub(super) parent_client_order_id: String,
    pub(super) old_venue_order_id: String,
    pub(super) side: Side,
    pub(super) order_type: &'static str,
    pub(super) new_qty_lots: u64,
    pub(super) reduce_only: bool,
    /// A cancel was sent for the child before QFEX answered the modify.
    pub(super) cancel_requested: bool,
}

impl TrackedOrder {
    pub(super) fn awaiting_alo_entry(&self) -> bool {
        !self.acked && !self.terminal && !self.cancel_requested && self.order_type == "ALO"
    }
}

impl QfexOrderResponse {
    pub(super) fn reduce_only_conversion(&self) -> Option<bool> {
        (self.status == "MODIFIED" && self.order_origin.as_deref() == Some("SET_REDUCE_ONLY_ALL"))
            .then_some(self.reduce_only.unwrap_or(true))
    }

    pub(super) fn executed_lots(
        &self,
        rules: &QfexMarketRules,
        quantity: u64,
    ) -> Result<Option<u64>, String> {
        if self.status == "FILLED" {
            return Ok(Some(quantity));
        }
        self.quantity_remaining
            .map(|left| {
                let left = rules.signed_position_to_lots(left)?;
                u64::try_from(left)
                    .ok()
                    .and_then(|n| quantity.checked_sub(n))
                    .ok_or_else(|| "invalid QFEX remaining quantity".to_string())
            })
            .transpose()
    }
}

/// Pure order-tracking state machine for one QFEX instrument.
pub struct QfexOrderTracker {
    pub(super) rules: QfexMarketRules,
    pub(super) dark: bool,
    pub(super) session_tag: String,
    pub(super) next_cloid_seq: u64,
    pub(super) orders: HashMap<InternalOrderId, TrackedOrder>,
    pub(super) by_cloid: HashMap<String, InternalOrderId>,
    pub(super) by_venue_id: HashMap<String, InternalOrderId>,
    /// Active native modifies keyed by the parent's `old_venue_order_id`.
    pub(super) pending_modifies: HashMap<String, PendingModify>,
    pub(super) seen_trade_ids: HashSet<String>,
    pub(super) position_lots: i128,
}

impl QfexOrderTracker {
    pub fn new(
        rules: QfexMarketRules,
        dark: bool,
        session_tag: String,
        starting_position_lots: i128,
    ) -> Self {
        Self {
            rules,
            dark,
            session_tag,
            next_cloid_seq: 1,
            orders: HashMap::new(),
            by_cloid: HashMap::new(),
            by_venue_id: HashMap::new(),
            pending_modifies: HashMap::new(),
            seen_trade_ids: HashSet::new(),
            position_lots: starting_position_lots,
        }
    }

    pub fn rules(&self) -> &QfexMarketRules {
        &self.rules
    }

    pub fn position_lots(&self) -> i128 {
        self.position_lots
    }

    /// All currently non-terminal orders (for shutdown/fatal cancel sweep or
    /// reconnect settlement). Orders with an in-flight modify return `None`
    /// for `venue_order_id` so best-effort cancel uses `client_order_id`
    /// (which cancels either the old or replacement order).
    pub fn open_orders(&self) -> Vec<(InternalOrderId, Option<String>, String)> {
        self.orders
            .values()
            .filter_map(|o| {
                let has_pending_modify = o
                    .venue_order_id
                    .as_deref()
                    .is_some_and(|vid| self.pending_modifies.contains_key(vid));
                // The parent can leave the book before we learn whether
                // its replacement landed. Keep the shared cancel target.
                if o.terminal && !has_pending_modify {
                    return None;
                }
                let venue_id = if has_pending_modify {
                    None
                } else {
                    o.venue_order_id.clone()
                };
                Some((o.internal_id.clone(), venue_id, o.client_order_id.clone()))
            })
            .collect()
    }

    pub fn has_open_orders(&self) -> bool {
        !self.pending_modifies.is_empty() || self.orders.values().any(|o| !o.terminal)
    }

    fn next_client_order_id(&mut self) -> String {
        let seq = self.next_cloid_seq;
        self.next_cloid_seq += 1;
        format!("m-{}-{seq}", self.session_tag)
    }

    /// Validate and prepare an `add_order` wire message. Returns `Err(events)`
    /// on local rejection (nothing should be sent on the wire).
    pub fn prepare_submit(
        &mut self,
        req: &SubmitOrderRequest,
        local_ts: Timestamp,
    ) -> Result<Value, Vec<VenueEvent>> {
        if req.instrument != self.rules.instrument {
            return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: local_ts,
                internal_order_id: req.internal_order_id.clone(),
                reason: RejectReason::InvalidOrder(format!(
                    "instrument {} does not match configured {}",
                    req.instrument, self.rules.instrument
                )),
                transaction_hash: None,
            })]);
        }
        if req.order_type != OrderType::Limit && req.time_in_force != TimeInForce::Ioc {
            return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: local_ts,
                internal_order_id: req.internal_order_id.clone(),
                reason: RejectReason::InvalidOrder(format!(
                    "unsupported order type {:?}",
                    req.order_type
                )),
                transaction_hash: None,
            })]);
        }
        let (order_type_wire, tif_wire) = match (req.post_only, req.time_in_force) {
            (true, TimeInForce::Gtc) => ("ALO", "GTC"),
            (true, other) => {
                return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                    timestamp: local_ts,
                    internal_order_id: req.internal_order_id.clone(),
                    reason: RejectReason::InvalidOrder(format!(
                        "QFEX ALO (post_only) requires GTC time in force, got {other:?}"
                    )),
                    transaction_hash: None,
                })]);
            }
            (false, TimeInForce::Gtc) => ("LIMIT", "GTC"),
            (false, TimeInForce::Ioc) => ("LIMIT", "IOC"),
        };
        let price_num = match self.rules.validate_price(req.price) {
            Ok(v) => v,
            Err(reason) => {
                return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                    timestamp: local_ts,
                    internal_order_id: req.internal_order_id.clone(),
                    reason,
                    transaction_hash: None,
                })]);
            }
        };
        let (qty_lots, qty_num) = match self.rules.validate_quantity(req.quantity) {
            Ok(v) => v,
            Err(reason) => {
                return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                    timestamp: local_ts,
                    internal_order_id: req.internal_order_id.clone(),
                    reason,
                    transaction_hash: None,
                })]);
            }
        };
        if self.orders.contains_key(&req.internal_order_id) {
            return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: local_ts,
                internal_order_id: req.internal_order_id.clone(),
                reason: RejectReason::InvalidOrder(format!(
                    "duplicate internal_order_id {}",
                    req.internal_order_id
                )),
                transaction_hash: None,
            })]);
        }

        let cloid = self.next_client_order_id();
        let tracked = TrackedOrder {
            internal_id: req.internal_order_id.clone(),
            client_order_id: cloid.clone(),
            venue_order_id: None,
            side: req.side,
            order_type: order_type_wire,
            qty_lots,
            filled_lots: 0,
            reported_lots: 0,
            missing_final_size: false,
            ioc: req.time_in_force == TimeInForce::Ioc,
            reduce_only: false,
            cancel_requested: false,
            acked: false,
            terminal: false,
        };
        self.by_cloid
            .insert(cloid.clone(), req.internal_order_id.clone());
        self.orders.insert(req.internal_order_id.clone(), tracked);

        let mut params = serde_json::Map::new();
        params.insert(
            "symbol".to_string(),
            Value::String(self.rules.venue_symbol.clone()),
        );
        params.insert(
            "side".to_string(),
            Value::String(side_to_wire(req.side).to_string()),
        );
        params.insert(
            "order_type".to_string(),
            Value::String(order_type_wire.to_string()),
        );
        params.insert(
            "order_time_in_force".to_string(),
            Value::String(tif_wire.to_string()),
        );
        params.insert("quantity".to_string(), qty_num);
        params.insert("price".to_string(), price_num);
        params.insert("reduce_only".to_string(), Value::Bool(false));
        params.insert("client_order_id".to_string(), Value::String(cloid));
        if self.dark {
            params.insert("dark".to_string(), Value::Bool(true));
        }

        Ok(json!({
            "type": "add_order",
            "params": Value::Object(params),
        }))
    }

    /// Validate and prepare a native `modify_order` wire message for a
    /// [`ReplaceOrderRequest`].
    pub fn prepare_replace(
        &mut self,
        req: &ReplaceOrderRequest,
        local_ts: Timestamp,
    ) -> Result<Value, Vec<VenueEvent>> {
        let replacement = req.replacement();
        let reject_pair = |reason: RejectReason| {
            replacement
                .rejected(local_ts, reason, None)
                .into_iter()
                .map(VenueEvent::local)
                .collect::<Vec<_>>()
        };

        if req.submit.instrument != self.rules.instrument {
            return Err(reject_pair(RejectReason::InvalidOrder(format!(
                "instrument {} does not match configured {}",
                req.submit.instrument, self.rules.instrument
            ))));
        }
        let price_num = match self.rules.validate_price(req.submit.price) {
            Ok(v) => v,
            Err(reason) => return Err(reject_pair(reason)),
        };
        let (new_qty_lots, qty_num) = match self.rules.validate_quantity(req.submit.quantity) {
            Ok(v) => v,
            Err(reason) => return Err(reject_pair(reason)),
        };

        let Some(parent) = self.orders.get(&req.cancel.internal_order_id) else {
            return Err(vec![VenueEvent::local(
                replacement.parent_gone(local_ts, None),
            )]);
        };
        if parent.terminal {
            return Err(vec![VenueEvent::local(
                replacement.parent_gone(local_ts, None),
            )]);
        }
        let Some(old_venue_id) = parent.venue_order_id.clone() else {
            return Err(reject_pair(RejectReason::InvalidOrder(
                "QFEX modify_order requires venue order_id (parent not yet acknowledged)"
                    .to_string(),
            )));
        };
        if parent.filled_lots > 0 {
            return Err(reject_pair(RejectReason::VenueError(
                "CANNOT_MODIFY_PARTIAL_FILL".to_string(),
            )));
        }
        if parent.side != req.submit.side {
            return Err(reject_pair(RejectReason::InvalidOrder(
                "QFEX modify_order cannot change side".to_string(),
            )));
        }
        let expected_type = if req.submit.post_only { "ALO" } else { "LIMIT" };
        if parent.order_type != expected_type {
            return Err(reject_pair(RejectReason::InvalidOrder(format!(
                "QFEX modify_order cannot change order_type from {} to {expected_type}",
                parent.order_type
            ))));
        }
        if self.pending_modifies.contains_key(&old_venue_id) {
            return Err(reject_pair(RejectReason::InvalidOrder(
                "QFEX does not support pipelining modifies on the same order".to_string(),
            )));
        }

        let side = parent.side;
        let order_type = parent.order_type;
        let reduce_only = parent.reduce_only;
        let parent_cloid = parent.client_order_id.clone();

        self.pending_modifies.insert(
            old_venue_id.clone(),
            PendingModify {
                parent_internal_id: req.cancel.internal_order_id.clone(),
                child_internal_id: req.submit.internal_order_id.clone(),
                parent_client_order_id: parent_cloid,
                old_venue_order_id: old_venue_id.clone(),
                side,
                order_type,
                new_qty_lots,
                reduce_only,
                cancel_requested: false,
            },
        );

        Ok(json!({
            "type": "modify_order",
            "params": {
                "symbol": self.rules.venue_symbol,
                "order_id": old_venue_id,
                "side": side_to_wire(side),
                "order_type": order_type,
                "price": price_num,
                "quantity": qty_num,
                "reduce_only": reduce_only,
            }
        }))
    }

    /// Validate and prepare a `cancel_order` wire message. Uses `order_id`
    /// once ACKed, or `client_order_id` if cancelling before ACK.
    ///
    /// The new order of an unanswered modify is cancelled by the
    /// `client_order_id` it shares with its parent. That ends whichever of the
    /// two rests: a cancel skips the 500 ms speed bump a `LIMIT` modify waits
    /// in, so it can arrive first, and QFEX then refuses the modify.
    pub fn prepare_cancel(
        &mut self,
        req: &CancelOrderRequest,
        local_ts: Timestamp,
    ) -> Result<Value, Vec<VenueEvent>> {
        if let Some(pending) = self
            .pending_modifies
            .values_mut()
            .find(|pending| pending.child_internal_id == req.internal_order_id)
        {
            pending.cancel_requested = true;
            let cloid = pending.parent_client_order_id.clone();
            return Ok(self.build_cancel_wire(&cloid, "client_order_id"));
        }
        let Some(order) = self.orders.get_mut(&req.internal_order_id) else {
            return Err(vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: local_ts,
                internal_order_id: req.internal_order_id.clone(),
                reason: RejectReason::OrderNotLive("unknown order".to_string()),
                transaction_hash: None,
            })]);
        };
        if order.terminal {
            return Err(vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: local_ts,
                internal_order_id: req.internal_order_id.clone(),
                reason: RejectReason::OrderNotLive("order already terminal".to_string()),
                transaction_hash: None,
            })]);
        }
        order.cancel_requested = true;
        let (id_value, id_type) = match &order.venue_order_id {
            Some(vid) => (vid.clone(), "order_id"),
            None => (order.client_order_id.clone(), "client_order_id"),
        };
        Ok(self.build_cancel_wire(&id_value, id_type))
    }

    pub fn build_cancel_wire(&self, id_value: &str, id_type: &str) -> Value {
        json!({
            "type": "cancel_order",
            "params": {
                "symbol": self.rules.venue_symbol,
                "order_id": id_value,
                "cancel_order_id_type": id_type,
            }
        })
    }

    /// Handle an incoming `order_response` from QFEX Trade WebSocket.
    pub fn on_order_response(
        &mut self,
        resp: &QfexOrderResponse,
        local_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let venue_ts = unix_secs_to_ns(resp.update_time);
        let status = resp.status.as_str();

        // 1. Exchange-initiated soft-liquidation reduce-only conversion:
        //    preserves order_id and price/time priority; update local reduce_only.
        if let Some(reduce_only) = resp.reduce_only_conversion() {
            if let Some(internal_id) = self.resolve_order_id(
                resp.order_id.as_deref(),
                resp.client_order_id.as_deref(),
            ) && let Some(order) = self.orders.get_mut(&internal_id)
            {
                order.reduce_only = reduce_only;
            }
            return Vec::new();
        }

        // 2. Client-requested modify success (`MODIFIED` with new `order_id`).
        if status == "MODIFIED" {
            if let Some(pending) = self.take_matching_pending_modify(resp, true) {
                let new_vid = resp
                    .order_id
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| pending.old_venue_order_id.clone());
                // Mark parent terminal and register child under the new venue_order_id.
                if let Some(parent) = self.orders.get_mut(&pending.parent_internal_id) {
                    parent.terminal = true;
                }
                self.by_venue_id.remove(&pending.old_venue_order_id);
                let child_cloid = resp
                    .client_order_id
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| pending.parent_client_order_id.clone());
                let child = TrackedOrder {
                    internal_id: pending.child_internal_id.clone(),
                    client_order_id: child_cloid.clone(),
                    venue_order_id: Some(new_vid.clone()),
                    side: pending.side,
                    order_type: pending.order_type,
                    qty_lots: pending.new_qty_lots,
                    filled_lots: 0,
                    reported_lots: 0,
                    missing_final_size: false,
                    ioc: false,
                    reduce_only: resp.reduce_only.unwrap_or(pending.reduce_only),
                    cancel_requested: pending.cancel_requested,
                    acked: true,
                    terminal: false,
                };
                self.by_cloid
                    .insert(child_cloid, pending.child_internal_id.clone());
                self.by_venue_id
                    .insert(new_vid.clone(), pending.child_internal_id.clone());
                self.orders.insert(pending.child_internal_id.clone(), child);

                let replacement = Replacement {
                    parent: pending.parent_internal_id,
                    child: pending.child_internal_id,
                };
                return replacement
                    .accepted(local_ts, VenueOrderId::from(new_vid), None)
                    .into_iter()
                    .map(|ev| stamped_event(venue_ts, local_ts, ev))
                    .collect();
            }
            return Vec::new();
        }

        // 3. Modify rejection statuses (strict match, no singleton hijack).
        if is_modify_reject_status(status)
            && let Some(pending) = self.take_matching_pending_modify(resp, false)
        {
            let replacement = Replacement {
                parent: pending.parent_internal_id.clone(),
                child: pending.child_internal_id,
            };
            // Per modify_order.md: if soft-liquidation (`SET_REDUCE_ONLY_ALL`)
            // flipped the resting order to `reduce_only: true` while a modify
            // with `reduce_only: false` was in flight, QFEX rejects with
            // `CANNOT_MODIFY_NO_SUCH_ORDER` even though the parent stays live.
            let reduce_only_mismatch = self
                .orders
                .get(&pending.parent_internal_id)
                .is_some_and(|parent| !parent.terminal && parent.reduce_only != pending.reduce_only);
            if status == "CANNOT_MODIFY_NO_SUCH_ORDER" && !reduce_only_mismatch {
                return vec![stamped_event(
                    venue_ts,
                    local_ts,
                    replacement.parent_gone(local_ts, None),
                )];
            }
            let reason = classify_order_status_reject(status);
            return replacement
                .rejected(local_ts, reason, None)
                .into_iter()
                .map(|ev| stamped_event(venue_ts, local_ts, ev))
                .collect();
        }

        // Resolve order for standard lifecycle updates.
        let Some(internal_id) =
            self.resolve_order_id(resp.order_id.as_deref(), resp.client_order_id.as_deref())
        else {
            return Vec::new();
        };

        // Record venue_order_id as soon as QFEX reports one.
        if let Some(vid) = resp.order_id.as_deref().filter(|s| !s.is_empty()) {
            self.by_venue_id.insert(vid.to_string(), internal_id.clone());
            if let Some(order) = self.orders.get_mut(&internal_id)
                && order.venue_order_id.is_none()
            {
                order.venue_order_id = Some(vid.to_string());
            }
        }

        if let Some(order) = self.orders.get_mut(&internal_id) {
            let reported = resp
                .executed_lots(&self.rules, order.qty_lots)
                .ok()
                .flatten();
            if let Some(executed) = reported {
                order.reported_lots = order.reported_lots.max(executed);
            }
            if matches!(
                status,
                "CANCELLED"
                    | "CANCELLED_STP"
                    | "IOC_CANCELLED"
                    | "IOC_PARTIALLY_FILLED"
                    | "EXPIRED"
                    | "FILLED"
            ) && (!order.terminal || reported.is_some())
            {
                // A later incomplete duplicate cannot erase a known total.
                order.missing_final_size = reported.is_none();
            }
        }

        match status {
            "ACK" => {
                let Some(order) = self.orders.get_mut(&internal_id) else {
                    return Vec::new();
                };
                if order.acked || order.terminal {
                    return Vec::new();
                }
                order.acked = true;
                let vid = order
                    .venue_order_id
                    .clone()
                    .unwrap_or_else(|| order.client_order_id.clone());
                vec![stamped_event(
                    venue_ts,
                    local_ts,
                    OrderEvent::Accepted {
                        timestamp: local_ts,
                        internal_order_id: internal_id,
                        venue_order_id: VenueOrderId::from(vid),
                        transaction_hash: None,
                    },
                )]
            }
            "CANCELLED" | "CANCELLED_STP" | "IOC_CANCELLED" | "IOC_PARTIALLY_FILLED"
            | "EXPIRED" => {
                let new_order_cancelled = self
                    .pending_modifies
                    .values()
                    .any(|p| p.cancel_requested && p.parent_internal_id == internal_id);
                let Some(order) = self.orders.get_mut(&internal_id) else {
                    return Vec::new();
                };
                if order.terminal {
                    return Vec::new();
                }
                let awaiting_entry = order.awaiting_alo_entry();
                order.terminal = true;
                let cancel_requested = order.cancel_requested || new_order_cancelled;
                let event = if cancel_requested && status == "CANCELLED" {
                    OrderEvent::CancelAccepted {
                        timestamp: local_ts,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }
                } else if awaiting_entry && status == "CANCELLED" {
                    // QFEX cancels an incoming ALO that would cross without resting.
                    OrderEvent::Rejected {
                        timestamp: local_ts,
                        internal_order_id: internal_id,
                        reason: RejectReason::PostOnlyWouldCross(
                            "ALO order cancelled on entry (would cross)".to_string(),
                        ),
                        transaction_hash: None,
                    }
                } else {
                    OrderEvent::Expired {
                        timestamp: local_ts,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }
                };
                vec![stamped_event(venue_ts, local_ts, event)]
            }
            "FILLED" | "PARTIAL_FILL" | "PARTIALLY_FILLED" => {
                // Fills are delivered on the `fills` channel (`fill_response`);
                // `order_response` with `FILLED` / `PARTIAL_FILL` / `PARTIALLY_FILLED`
                // can arrive before or without a separate `ACK`. Only synthesize
                // `Accepted` while the order is still non-terminal so we never
                // emit `Accepted` after `Expired` or `CancelAccepted`.
                if let Some(order) = self.orders.get_mut(&internal_id)
                    && !order.acked
                    && !order.terminal
                {
                    order.acked = true;
                    let vid = order
                        .venue_order_id
                        .clone()
                        .unwrap_or_else(|| order.client_order_id.clone());
                    return vec![stamped_event(
                        venue_ts,
                        local_ts,
                        OrderEvent::Accepted {
                            timestamp: local_ts,
                            internal_order_id: internal_id,
                            venue_order_id: VenueOrderId::from(vid),
                            transaction_hash: None,
                        },
                    )];
                }
                Vec::new()
            }
            "NO_SUCH_ORDER" | "NOT_FOUND" => {
                let Some(refused) = self.take_refused_cancel(&internal_id) else {
                    return Vec::new();
                };
                vec![stamped_event(
                    venue_ts,
                    local_ts,
                    OrderEvent::CancelRejected {
                        timestamp: local_ts,
                        internal_order_id: refused,
                        reason: RejectReason::OrderNotLive(status.to_string()),
                        transaction_hash: None,
                    },
                )]
            }
            _ => {
                // Any other status is a rejection. Only treat it as a pending
                // modify rejection if it belongs to this resolved `internal_id`.
                if let Some(pending) = self.take_pending_modify_for_parent(&internal_id) {
                    let replacement = Replacement {
                        parent: pending.parent_internal_id,
                        child: pending.child_internal_id,
                    };
                    let reason = classify_order_status_reject(status);
                    return replacement
                        .rejected(local_ts, reason, None)
                        .into_iter()
                        .map(|ev| stamped_event(venue_ts, local_ts, ev))
                        .collect();
                }
                let Some(order) = self.orders.get_mut(&internal_id) else {
                    return Vec::new();
                };
                if order.terminal {
                    return Vec::new();
                }
                let reason = classify_order_status_reject(status);
                if order.cancel_requested && order.acked {
                    order.cancel_requested = false;
                    vec![stamped_event(
                        venue_ts,
                        local_ts,
                        OrderEvent::CancelRejected {
                            timestamp: local_ts,
                            internal_order_id: internal_id,
                            reason,
                            transaction_hash: None,
                        },
                    )]
                } else {
                    order.terminal = true;
                    vec![stamped_event(
                        venue_ts,
                        local_ts,
                        OrderEvent::Rejected {
                            timestamp: local_ts,
                            internal_order_id: internal_id,
                            reason,
                            transaction_hash: None,
                        },
                    )]
                }
            }
        }
    }


    pub(super) fn resolve_order_id(
        &self,
        venue_order_id: Option<&str>,
        client_order_id: Option<&str>,
    ) -> Option<InternalOrderId> {
        if let Some(vid) = venue_order_id.filter(|s| !s.is_empty())
            && let Some(id) = self.by_venue_id.get(vid)
        {
            return Some(id.clone());
        }
        if let Some(cid) = client_order_id.filter(|s| !s.is_empty())
            && let Some(id) = self.by_cloid.get(cid)
        {
            return Some(id.clone());
        }
        None
    }

    /// Clear the cancel QFEX refused for the live order `internal_id` and
    /// return the order it was for: that order, or the new order of its
    /// unanswered modify.
    pub(super) fn take_refused_cancel(
        &mut self,
        internal_id: &InternalOrderId,
    ) -> Option<InternalOrderId> {
        let order = self.orders.get_mut(internal_id)?;
        if order.terminal {
            return None;
        }
        if std::mem::take(&mut order.cancel_requested) {
            return Some(internal_id.clone());
        }
        let pending = self
            .pending_modifies
            .values_mut()
            .find(|p| p.cancel_requested && &p.parent_internal_id == internal_id)?;
        pending.cancel_requested = false;
        Some(pending.child_internal_id.clone())
    }

    fn take_pending_modify_for_parent(
        &mut self,
        parent_internal_id: &InternalOrderId,
    ) -> Option<PendingModify> {
        let key = self
            .pending_modifies
            .iter()
            .find(|(_, p)| &p.parent_internal_id == parent_internal_id)
            .map(|(k, _)| k.clone())?;
        self.pending_modifies.remove(&key)
    }

    fn take_matching_pending_modify(
        &mut self,
        resp: &QfexOrderResponse,
        allow_singleton_fallback: bool,
    ) -> Option<PendingModify> {
        let vid = resp.order_id.as_deref().filter(|s| !s.is_empty());
        let cid = resp.client_order_id.as_deref().filter(|s| !s.is_empty());
        if let Some(vid) = vid
            && let Some(pending) = self.pending_modifies.remove(vid)
        {
            return Some(pending);
        }
        if let Some(cid) = cid {
            let matched_key = self
                .pending_modifies
                .iter()
                .find(|(_, p)| p.parent_client_order_id == cid)
                .map(|(k, _)| k.clone());
            if let Some(key) = matched_key {
                return self.pending_modifies.remove(&key);
            }
        }
        // Only allow singleton fallback on `MODIFIED` (where QFEX issues a new
        // `order_id` and may omit `client_order_id`) when neither ID belongs to
        // another tracked order.
        if allow_singleton_fallback && self.pending_modifies.len() == 1 {
            let belongs_to_other = cid.is_some_and(|c| self.by_cloid.contains_key(c))
                || vid.is_some_and(|v| self.by_venue_id.contains_key(v));
            if !belongs_to_other {
                let key = self.pending_modifies.keys().next().cloned()?;
                return self.pending_modifies.remove(&key);
            }
        }
        None
    }
}
