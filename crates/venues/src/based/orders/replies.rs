//! Handling Based REST order replies (`POST /fapi/v1/order`,
//! `DELETE /fapi/v1/order`, `PUT /fapi/v1/order`, `DELETE /fapi/v1/allOpenOrders`).

use super::{
    BasedOrders, CancelState, EventResult, cancel_found_no_order, classify_reject,
    is_ambiguous_reply, is_fatal_auth_error,
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::Value;

/// Outcome of one REST order call (parsed JSON on HTTP 2xx, or structured error).
#[derive(Debug)]
pub(crate) enum RestCallResult {
    Ok(Value),
    ApiError {
        status: Option<u16>,
        code: i64,
        msg: String,
    },
    /// Transport / timeout error: outcome is unknown on Atlas.
    Transport(String),
}

impl BasedOrders {
    pub(crate) fn on_submit_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        match result {
            RestCallResult::Ok(body) => {
                let Some(order) = self.orders.get_mut(internal_order_id) else {
                    return Ok(Vec::new());
                };
                order.placing = false;
                let oid = body["orderId"].as_u64();
                let venue_ms = body["updateTime"]
                    .as_u64()
                    .or_else(|| body["transactTime"].as_u64());
                let stamp = Stamp::from_ms(venue_ms, now_ns);
                if let Some(oid) = oid {
                    order.order_id = Some(oid);
                    let cloid = order.client_order_id.clone();
                    if !order.live.complete()
                        && self.by_cloid.get(&cloid) == Some(internal_order_id)
                    {
                        self.by_oid.insert(oid, internal_order_id.clone());
                    }
                }
                let order = self
                    .orders
                    .get_mut(internal_order_id)
                    .expect("checked above");
                let mut events = Vec::new();
                order.accept(stamp, &mut events);
                Ok(events)
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_fatal_auth_error(code) {
                    return Err(ExecutionError::new(format!(
                        "Based authentication/permission error on submit ({code}): {msg}"
                    )));
                }
                let Some(order) = self.orders.get_mut(internal_order_id) else {
                    return Ok(Vec::new());
                };
                if order.live.complete() || order.live.accepted() {
                    order.placing = false;
                    return Ok(Vec::new());
                }
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based submit ambiguous reply for {internal_order_id} \
                         (status={status:?}, code={code}): {msg}; reconciling"
                    ));
                    return Ok(Vec::new());
                }
                order.placing = false;
                let mut events = Vec::new();
                order.live.reject(
                    classify_reject(code, &msg, false),
                    Stamp::Local(now_ns),
                    &mut events,
                )?;
                Ok(events)
            }
            RestCallResult::Transport(err) => {
                if self
                    .orders
                    .get(internal_order_id)
                    .is_some_and(|o| !o.live.complete() && !o.live.accepted())
                {
                    self.needs_recovery = Some(format!(
                        "Based submit transport error for {internal_order_id}: {err}; reconciling"
                    ));
                }
                Ok(Vec::new())
            }
        }
    }

    pub(crate) fn on_cancel_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        // Authentication failures affect the session even if the stream
        // already confirmed this order's cancellation.
        if let RestCallResult::ApiError { code, msg, .. } = &result
            && is_fatal_auth_error(*code)
        {
            return Err(ExecutionError::new(format!(
                "Based authentication/permission error on cancel ({code}): {msg}"
            )));
        }
        let cloid = {
            let Some(order) = self.orders.get(internal_order_id) else {
                return Ok(Vec::new());
            };
            // A stream report can confirm cancellation before the last trade.
            // Preserve that outcome until the missing fills arrive.
            if order.live.complete() || order.live.ending() {
                return Ok(Vec::new());
            }
            order.client_order_id.clone()
        };
        match result {
            RestCallResult::Ok(body) => {
                let venue_ms = body["updateTime"]
                    .as_u64()
                    .or_else(|| body["transactTime"].as_u64());
                let stamp = Stamp::from_ms(venue_ms, now_ns);
                let cum_filled = self.cum_filled_for(&cloid);
                let venue_filled = body["executedQty"]
                    .as_str()
                    .and_then(|s| self.units.qty_from_str(s).ok())
                    .unwrap_or(cum_filled);
                let order = self
                    .orders
                    .get_mut(internal_order_id)
                    .expect("checked above");
                let mut events = Vec::new();
                if let Err(error) = order.end(venue_filled, true, stamp, &mut events) {
                    self.needs_recovery = Some(error.to_string());
                }
                Ok(events)
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based cancel ambiguous reply for {internal_order_id} \
                         (status={status:?}, code={code}): {msg}; reconciling"
                    ));
                    return Ok(Vec::new());
                }
                let order = self
                    .orders
                    .get_mut(internal_order_id)
                    .expect("checked above");
                if code == -2011 && order.cancel_early {
                    order.cancel = CancelState::Deferred;
                    order.cancel_early = false;
                    return Ok(Vec::new());
                }
                if code == -2011 && order.cancel_all_followup {
                    order.cancel_all_followup = false;
                    return Ok(Vec::new());
                }
                // An accepted order the venue no longer has usually just
                // filled. Wait for the stream to say how it ended. A cancel
                // sent before placement was acknowledged may have arrived
                // first, so that order can be live.
                let reason = match classify_reject(code, &msg, true) {
                    RejectReason::OrderNotLive(_)
                        if order.live.accepted()
                            && !order.cancel_early
                            && cancel_found_no_order(code, &msg) =>
                    {
                        RejectReason::OrderAlreadyFilled
                    }
                    reason => reason,
                };
                order.cancel = CancelState::None;
                order.cancel_early = false;
                order.cancel_all_followup = false;
                Ok(vec![VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now_ns,
                    internal_order_id: internal_order_id.clone(),
                    reason,
                    transaction_hash: None,
                })])
            }
            RestCallResult::Transport(err) => {
                self.needs_recovery = Some(format!(
                    "Based cancel transport error for {internal_order_id}: {err}; reconciling"
                ));
                Ok(Vec::new())
            }
        }
    }

    pub(crate) fn on_modify_reply(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        match result {
            RestCallResult::Ok(body) => {
                if matches!(
                    body["status"].as_str(),
                    Some("CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH")
                ) {
                    let mut events = Vec::new();
                    self.on_modify_ended_order(parent_id, child_id, &body, now_ns, &mut events);
                    return Ok(events);
                }
                let oid = body["orderId"].as_u64();
                let venue_ms = body["updateTime"].as_u64();
                let orig_qty = body["origQty"]
                    .as_str()
                    .and_then(|q| self.units.qty_from_str(q).ok());
                let stamp = Stamp::from_ms(venue_ms, now_ns);
                let mut events =
                    self.transfer_modified_order(parent_id, child_id, oid, orig_qty, stamp);
                if body["status"].as_str() == Some("FILLED")
                    && let Some(cloid) =
                        self.orders.get(child_id).map(|o| o.client_order_id.clone())
                {
                    let cum_filled = self.cum_filled_for(&cloid);
                    let venue_filled = body["executedQty"]
                        .as_str()
                        .and_then(|s| self.units.qty_from_str(s).ok())
                        .unwrap_or(cum_filled);
                    if let Some(child) = self.orders.get_mut(child_id)
                        && child.live.accepted()
                        && !child.live.complete()
                        && let Err(error) = child.end(venue_filled, false, stamp, &mut events)
                    {
                        self.needs_recovery = Some(error.to_string());
                    }
                }
                Ok(events)
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_fatal_auth_error(code) {
                    return Err(ExecutionError::new(format!(
                        "Based authentication/permission error on modify ({code}): {msg}"
                    )));
                }
                if self
                    .orders
                    .get(child_id)
                    .is_some_and(|c| c.live.accepted() || c.live.complete())
                {
                    return Ok(Vec::new());
                }
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based modify ambiguous reply for {parent_id}->{child_id} \
                         (status={status:?}, code={code}): {msg}; reconciling"
                    ));
                    return Ok(Vec::new());
                }
                let mut events = Vec::new();
                if let Some(parent) = self.orders.get_mut(parent_id) {
                    parent.pending_replace = None;
                }
                let parent_open = self
                    .orders
                    .get(parent_id)
                    .is_some_and(|p| !p.live.complete() && !p.live.ending());
                let Some(child) = self.orders.get_mut(child_id) else {
                    return Ok(events);
                };
                child.placing = false;
                if code == -2011 || code == -2013 {
                    child.live.reject(
                        RejectReason::ReplacedOrderGone,
                        Stamp::Local(now_ns),
                        &mut events,
                    )?;
                    return Ok(events);
                }
                // Atlas leaves the parent resting on modify refusal (including
                // `-5022` post-only would cross): roll back the parent's pending
                // cancel with `BatchRolledBack` and reject the child.
                if parent_open {
                    events.push(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: now_ns,
                        internal_order_id: parent_id.clone(),
                        reason: RejectReason::BatchRolledBack,
                        transaction_hash: None,
                    }));
                }
                child.live.reject(
                    classify_reject(code, &msg, false),
                    Stamp::Local(now_ns),
                    &mut events,
                )?;
                Ok(events)
            }
            RestCallResult::Transport(err) => {
                if self
                    .orders
                    .get(child_id)
                    .is_some_and(|c| !c.live.accepted() && !c.live.complete())
                {
                    self.needs_recovery = Some(format!(
                        "Based modify transport error for {parent_id}->{child_id}: {err}; reconciling"
                    ));
                }
                Ok(Vec::new())
            }
        }
    }

    pub(crate) fn on_cancel_all_reply(
        &mut self,
        internal_order_ids: &[InternalOrderId],
        result: RestCallResult,
        now_ns: Timestamp,
    ) -> EventResult {
        match result {
            RestCallResult::Ok(_) => {
                // Individual `ORDER_TRADE_UPDATE` `CANCELED` events close each
                // resting order on the User Data Stream. Any order whose `POST`
                // was still in flight when `CancelAll` was prepared gets a
                // targeted follow-up cancel once placement settles.
                for id in internal_order_ids {
                    if let Some(order) = self.orders.get_mut(id)
                        && !order.live.complete()
                        && !order.live.ending()
                        && order.cancel_early
                    {
                        order.cancel = CancelState::Deferred;
                        order.cancel_early = false;
                        order.cancel_all_followup = true;
                    }
                }
                Ok(Vec::new())
            }
            RestCallResult::ApiError { status, code, msg } => {
                if is_fatal_auth_error(code) {
                    return Err(ExecutionError::new(format!(
                        "Based authentication/permission error on cancel-all ({code}): {msg}"
                    )));
                }
                if code == -2011 {
                    for id in internal_order_ids {
                        if let Some(order) = self.orders.get_mut(id)
                            && !order.live.complete()
                            && !order.live.ending()
                            && order.cancel_early
                        {
                            order.cancel = CancelState::Deferred;
                            order.cancel_early = false;
                            order.cancel_all_followup = true;
                        }
                    }
                    return Ok(Vec::new());
                }
                if is_ambiguous_reply(status, code) {
                    self.needs_recovery = Some(format!(
                        "Based cancel-all ambiguous reply (status={status:?}, code={code}): {msg}; \
                         reconciling"
                    ));
                    return Ok(Vec::new());
                }
                let reason = classify_reject(code, &msg, true);
                let mut events = Vec::new();
                for id in internal_order_ids {
                    if let Some(order) = self.orders.get_mut(id)
                        && !order.live.complete()
                        && !order.live.ending()
                    {
                        order.cancel = CancelState::None;
                        order.cancel_early = false;
                        order.cancel_all_followup = false;
                        events.push(VenueEvent::local(OrderEvent::CancelRejected {
                            timestamp: now_ns,
                            internal_order_id: id.clone(),
                            reason: reason.clone(),
                            transaction_hash: None,
                        }));
                    }
                }
                Ok(events)
            }
            RestCallResult::Transport(err) => {
                self.needs_recovery = Some(format!(
                    "Based cancel-all transport error: {err}; reconciling"
                ));
                Ok(Vec::new())
            }
        }
    }

    fn on_modify_ended_order(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        body: &Value,
        now_ns: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let executed = body["executedQty"]
            .as_str()
            .and_then(|s| self.units.qty_from_str(s).ok());
        let reason = match self.orders.get(child_id) {
            Some(child) if executed.is_some_and(|filled| filled >= child.live.quantity()) => {
                RejectReason::InvalidSize(
                    "Based modify quantity is not above the filled quantity; the order was \
                     cancelled"
                        .to_owned(),
                )
            }
            Some(child) if child.post_only => RejectReason::PostOnlyWouldCross(
                "Based post-only modify would cross; the order was cancelled".to_owned(),
            ),
            _ => RejectReason::VenueError(format!(
                "Based modify ended the order ({})",
                body["status"].as_str().unwrap_or("?")
            )),
        };

        let parent_cloid = self.orders.get_mut(parent_id).and_then(|parent| {
            parent.pending_replace = None;
            (!parent.live.complete()).then(|| parent.client_order_id.clone())
        });
        if let Some(cloid) = parent_cloid {
            let venue_ms = body["transactTime"]
                .as_u64()
                .or_else(|| body["updateTime"].as_u64());
            let stamp = Stamp::from_ms(venue_ms, now_ns);
            let cum_filled = self.cum_filled_for(&cloid);
            let venue_filled = executed.unwrap_or(cum_filled);
            if let Some(parent) = self.orders.get_mut(parent_id)
                && let Err(error) = parent.end(venue_filled, true, stamp, events)
            {
                self.needs_recovery = Some(error.to_string());
            }
        }

        if let Some(child) = self.orders.get_mut(child_id) {
            child.placing = false;
            if !child.live.complete()
                && let Err(error) = child.live.reject(reason, Stamp::Local(now_ns), events)
            {
                self.needs_recovery = Some(error.to_string());
            }
        }
    }
}
