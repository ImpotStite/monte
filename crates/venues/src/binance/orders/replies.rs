//! Handling Binance WebSocket API replies (`order.place`, `order.cancel`,
//! `order.cancelReplace`, `order.modify`, `openOrders.cancelAll`).

use super::{
    BinanceOrders, CancelState, EventResult, InflightRequest, cancel_found_no_order,
    classify_reject,
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{OrderEvent, RejectReason};
use serde_json::Value;

impl BinanceOrders {
    /// Apply one Binance WebSocket API response frame (`{"id": ..., "status": ...}`).
    pub(crate) fn on_ws_reply(&mut self, msg: &Value, now_ns: Timestamp) -> EventResult {
        let Some(id) = msg["id"].as_str() else {
            return Ok(Vec::new());
        };
        let Some(inflight) = self.inflight.remove(id) else {
            return Ok(Vec::new());
        };
        let status = msg["status"].as_u64().unwrap_or(0);
        match inflight {
            InflightRequest::Place { internal_order_id } => {
                Ok(self.on_place_reply(&internal_order_id, status, msg, now_ns))
            }
            InflightRequest::Cancel { internal_order_id } => {
                Ok(self.on_cancel_reply(&internal_order_id, status, msg, now_ns))
            }
            InflightRequest::Modify {
                parent_id,
                child_id,
            } => Ok(self.on_modify_reply(&parent_id, &child_id, status, msg, now_ns)),
            InflightRequest::CancelAll { internal_order_ids } => {
                Ok(self.on_cancel_all_reply(&internal_order_ids, status, msg, now_ns))
            }
        }
    }

    fn on_place_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        status: u64,
        msg: &Value,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.orders.get_mut(internal_order_id) else {
            return Vec::new();
        };
        if status == 200 {
            order.placing = false;
            let result = &msg["result"];
            let oid = result["orderId"].as_u64();
            let venue_ms = result["transactTime"]
                .as_u64()
                .or_else(|| result["updateTime"].as_u64());
            let stamp = Stamp::from_ms(venue_ms, now_ns);
            if let Some(oid) = oid {
                order.order_id = Some(oid);
                self.by_oid.insert(oid, internal_order_id.clone());
            }
            let mut events = Vec::new();
            order.accept(stamp, &mut events);
            return events;
        }
        let (code, err_msg) = parse_error(msg, status);
        if order.live.complete() || order.live.accepted() {
            order.placing = false;
            return Vec::new();
        }
        if is_ambiguous_reply(status, code) {
            self.needs_recovery = Some(format!(
                "Binance order.place ambiguous reply for {internal_order_id} \
                 (status={status}, code={code}): {err_msg}; reconciling"
            ));
            return Vec::new();
        }
        order.placing = false;
        let mut events = Vec::new();
        if let Err(error) = order.live.reject(
            classify_reject(code, &err_msg, false),
            Stamp::Local(now_ns),
            &mut events,
        ) {
            self.needs_recovery = Some(error.to_string());
        }
        events
    }

    fn on_cancel_reply(
        &mut self,
        internal_order_id: &InternalOrderId,
        status: u64,
        msg: &Value,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let cloid = {
            let Some(order) = self.orders.get(internal_order_id) else {
                return Vec::new();
            };
            // Cancel-all or the stream may have confirmed closure before
            // this reply. Keep the pending outcome until the last fill.
            if order.live.complete() || order.live.ending() {
                return Vec::new();
            }
            order.client_order_id.clone()
        };
        if status == 200 {
            let result = &msg["result"];
            let venue_ms = result["transactTime"]
                .as_u64()
                .or_else(|| result["updateTime"].as_u64());
            let stamp = Stamp::from_ms(venue_ms, now_ns);
            let cum_filled = self.cum_filled_for(&cloid);
            let venue_filled = result["executedQty"]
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
            return events;
        }
        let (code, err_msg) = parse_error(msg, status);
        if is_ambiguous_reply(status, code) {
            self.needs_recovery = Some(format!(
                "Binance order.cancel ambiguous reply for {internal_order_id} \
                 (status={status}, code={code}): {err_msg}; reconciling"
            ));
            return Vec::new();
        }
        let order = self
            .orders
            .get_mut(internal_order_id)
            .expect("checked above");
        // REST cancel-all may have succeeded before the targeted retry.
        // Keep the cancel pending until the stream reports the actual outcome.
        if matches!(code, -2011 | -2013) && order.cancel == CancelState::RetryAfterRestCancelAll {
            return Vec::new();
        }
        // Cancel sent before placement ack raced ahead of the placement: defer
        // until the placement ack arrives.
        if code == -2011 && order.cancel_early && order.placing {
            order.cancel = CancelState::Deferred;
            self.has_deferred_cancels = true;
            order.cancel_early = false;
            return Vec::new();
        }
        // An accepted order the venue no longer has usually just filled. Wait
        // for the stream to say how it ended. A cancel sent before placement
        // was acknowledged may have arrived first, so that order can be live.
        let reason = match classify_reject(code, &err_msg, true) {
            RejectReason::OrderNotLive(_)
                if order.live.accepted()
                    && !order.cancel_early
                    && cancel_found_no_order(code, &err_msg) =>
            {
                RejectReason::OrderAlreadyFilled
            }
            reason => reason,
        };
        order.cancel = CancelState::None;
        order.cancel_early = false;
        vec![VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now_ns,
            internal_order_id: internal_order_id.clone(),
            reason,
            transaction_hash: None,
        })]
    }

    fn on_modify_reply(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        status: u64,
        msg: &Value,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        match self.category {
            crate::binance::Category::Spot => {
                self.on_spot_cancel_replace_reply(parent_id, child_id, status, msg, now_ns)
            }
            crate::binance::Category::Perp => {
                self.on_perp_modify_reply(parent_id, child_id, status, msg, now_ns)
            }
        }
    }

    fn on_spot_cancel_replace_reply(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        status: u64,
        msg: &Value,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        if status == 200 {
            let result = &msg["result"];
            let cancel_resp = &result["cancelResponse"];
            let new_resp = &result["newOrderResponse"];
            self.finish_parent_cancel(parent_id, cancel_resp, now_ns, &mut events);
            self.accept_child_order(child_id, new_resp, now_ns, &mut events);
            return events;
        }
        let (code, err_msg) = parse_error(msg, status);
        let data = &msg["error"]["data"];
        let cancel_result = data["cancelResult"].as_str();
        let new_result = data["newOrderResult"].as_str();

        if cancel_result == Some("SUCCESS") && new_result == Some("FAILURE") {
            let cancel_resp = &data["cancelResponse"];
            let new_resp = &data["newOrderResponse"];
            let new_code = new_resp["code"].as_i64().unwrap_or(code);
            let new_msg = new_resp["msg"].as_str().unwrap_or(&err_msg);
            self.finish_parent_cancel(parent_id, cancel_resp, now_ns, &mut events);
            if is_ambiguous_reply(status, new_code) {
                if self
                    .orders
                    .get(child_id)
                    .is_some_and(|child| !child.live.complete() && !child.live.accepted())
                {
                    self.needs_recovery = Some(format!(
                        "Binance order.cancelReplace ambiguous new-order leg for {child_id} \
                         (status={status}, code={new_code}): {new_msg}; reconciling"
                    ));
                }
                return events;
            }
            self.reject_child_order(
                child_id,
                classify_reject(new_code, new_msg, false),
                now_ns,
                &mut events,
            );
            return events;
        }
        if cancel_result == Some("FAILURE") && new_result == Some("NOT_ATTEMPTED") {
            let cancel_resp = &data["cancelResponse"];
            let cancel_code = cancel_resp["code"].as_i64().unwrap_or(code);
            let cancel_msg = cancel_resp["msg"].as_str().unwrap_or(&err_msg);
            if is_ambiguous_reply(status, cancel_code) {
                self.needs_recovery = Some(format!(
                    "Binance order.cancelReplace ambiguous cancel leg for {parent_id} \
                     (status={status}, code={cancel_code}): {cancel_msg}; reconciling"
                ));
                return events;
            }
            if cancel_code == -2011 || cancel_code == -2013 {
                // Parent already left the book; leave parent to its stream
                // event and reject the child as ReplacedOrderGone.
                if let Some(parent) = self.orders.get_mut(parent_id) {
                    parent.pending_replace = None;
                }
                self.reject_child_order(
                    child_id,
                    RejectReason::ReplacedOrderGone,
                    now_ns,
                    &mut events,
                );
                return events;
            }
            let reason = classify_reject(cancel_code, cancel_msg, true);
            self.rollback_modify(parent_id, child_id, reason, now_ns, &mut events);
            return events;
        }
        if is_ambiguous_reply(status, code) {
            self.needs_recovery = Some(format!(
                "Binance order.cancelReplace ambiguous reply for {parent_id}->{child_id} \
                 (status={status}, code={code}): {err_msg}; reconciling"
            ));
            return events;
        }
        let reason = classify_reject(code, &err_msg, false);
        self.rollback_modify(parent_id, child_id, reason, now_ns, &mut events);
        events
    }

    fn on_perp_modify_reply(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        status: u64,
        msg: &Value,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        if status == 200 {
            let result = &msg["result"];
            // Binance answers a modify that ends the order with success and
            // the order's final status: a `GTX` modify whose new price would
            // cross, or a new quantity at or below what has filled, cancels
            // the order (measured on USD-M testnet; no `-5022` comes back).
            if matches!(result["status"].as_str(), Some("CANCELED" | "EXPIRED")) {
                self.on_perp_modify_ended_order(parent_id, child_id, result, now_ns, &mut events);
                return events;
            }
            let oid = result["orderId"].as_u64();
            let venue_ms = result["updateTime"].as_u64();
            let stamp = Stamp::from_ms(venue_ms, now_ns);
            let orig_qty = result["origQty"]
                .as_str()
                .and_then(|s| self.units.qty_from_str(s).ok());
            events.extend(self.transfer_modified_order(parent_id, child_id, oid, orig_qty, stamp));
            // If racing fills already reached the modified total quantity,
            // Binance immediately marks the order FILLED.
            if result["status"].as_str() == Some("FILLED")
                && let Some(cloid) = self.orders.get(child_id).map(|o| o.client_order_id.clone())
            {
                let cum_filled = self.cum_filled_for(&cloid);
                let venue_filled = result["executedQty"]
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
            return events;
        }
        let (code, err_msg) = parse_error(msg, status);
        if is_ambiguous_reply(status, code) {
            self.needs_recovery = Some(format!(
                "Binance order.modify ambiguous reply for {parent_id}->{child_id} \
                 (status={status}, code={code}): {err_msg}; reconciling"
            ));
            return events;
        }
        if code == -5027 {
            // A no-op has no AMENDMENT. If cancel-all already ended the
            // shared order, leave any outstanding fills with the parent.
            if let Some(parent) = self.orders.get_mut(parent_id)
                && (parent.live.complete() || parent.live.ending())
                && parent.pending_replace.as_ref() == Some(child_id)
            {
                parent.pending_replace = None;
                self.reject_child_order(
                    child_id,
                    RejectReason::ReplacedOrderGone,
                    now_ns,
                    &mut events,
                );
                return events;
            }
            // "No need to modify the order": the requested price and total
            // quantity are what already rests, so the order is unchanged and
            // the child takes it over as a successful modify would.
            return self.on_perp_modify_reply(
                parent_id,
                child_id,
                200,
                &serde_json::json!({"result": {}}),
                now_ns,
            );
        }
        if code == -5022 {
            // GTX post-only modify would cross: Binance cancels the order.
            if let Some(parent) = self.orders.get_mut(parent_id) {
                parent.pending_replace = None;
                if !parent.live.complete()
                    && let Err(error) = parent.end(
                        parent.live.executed(),
                        true,
                        Stamp::Local(now_ns),
                        &mut events,
                    )
                {
                    self.needs_recovery = Some(error.to_string());
                }
            }
            self.reject_child_order(
                child_id,
                classify_reject(code, &err_msg, false),
                now_ns,
                &mut events,
            );
            return events;
        }
        if code == -2011 || code == -2013 {
            if let Some(parent) = self.orders.get_mut(parent_id) {
                parent.pending_replace = None;
            }
            self.reject_child_order(
                child_id,
                RejectReason::ReplacedOrderGone,
                now_ns,
                &mut events,
            );
            return events;
        }
        let reason = classify_reject(code, &err_msg, false);
        self.rollback_modify(parent_id, child_id, reason, now_ns, &mut events);
        events
    }

    // Cancel-all can reach the book before a placement. Retry only the
    // early orders that the reply or stream has not already closed.
    fn defer_missed_placements(&mut self, ids: &[InternalOrderId]) {
        for id in ids {
            if let Some(order) = self.orders.get_mut(id)
                && order.cancel_early
                && !order.live.complete()
                && !order.live.ending()
            {
                order.cancel_early = false;
                order.cancel = match self.category {
                    crate::binance::Category::Spot => CancelState::Deferred,
                    crate::binance::Category::Perp => CancelState::DeferredAfterRestCancelAll,
                };
                self.has_deferred_cancels = true;
            }
        }
    }

    fn on_cancel_all_reply(
        &mut self,
        internal_order_ids: &[InternalOrderId],
        status: u64,
        msg: &Value,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        if status == 200 {
            if let Some(list) = msg["result"].as_array() {
                for item in list {
                    let cloid = item["origClientOrderId"]
                        .as_str()
                        .or_else(|| item["clientOrderId"].as_str());
                    if let Some(id) = cloid.and_then(|c| self.by_cloid.get(c)).cloned() {
                        self.finish_parent_cancel(&id, item, now_ns, &mut events);
                    }
                }
            }
            self.defer_missed_placements(internal_order_ids);
            return events;
        }
        let (code, err_msg) = parse_error(msg, status);
        // `-2011` on openOrders.cancelAll means no orders were open.
        if code == -2011 {
            self.defer_missed_placements(internal_order_ids);
            return events;
        }
        if is_ambiguous_reply(status, code) {
            self.needs_recovery = Some(format!(
                "Binance openOrders.cancelAll ambiguous reply (status={status}, code={code}): \
                 {err_msg}; reconciling"
            ));
            return events;
        }
        let reason = classify_reject(code, &err_msg, true);
        for id in internal_order_ids {
            if let Some(order) = self.orders.get_mut(id)
                && !order.live.complete()
                && !order.live.ending()
            {
                order.cancel = CancelState::None;
                order.cancel_early = false;
                events.push(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now_ns,
                    internal_order_id: id.clone(),
                    reason: reason.clone(),
                    transaction_hash: None,
                }));
            }
        }
        events
    }

    /// Handle the REST reply of USD-M `DELETE /fapi/v1/allOpenOrders`.
    pub(crate) fn on_rest_cancel_all_result(
        &mut self,
        internal_order_ids: &[InternalOrderId],
        result: Result<(), (Option<u16>, i64, String)>,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        match result {
            // Each cancelled order receives its own `ORDER_TRADE_UPDATE`
            // (`CANCELED`) on the user data stream.
            Ok(()) => {
                self.defer_missed_placements(internal_order_ids);
                Vec::new()
            }
            Err((status, code, err_msg)) => {
                if is_ambiguous_rest_error(status, code) {
                    self.needs_recovery = Some(format!(
                        "Binance REST cancel-all ambiguous reply (status={status:?}, code={code}): \
                         {err_msg}; reconciling"
                    ));
                    return Vec::new();
                }
                let reason = classify_reject(code, &err_msg, true);
                let mut events = Vec::new();
                for id in internal_order_ids {
                    if let Some(order) = self.orders.get_mut(id)
                        && !order.live.complete()
                        && !order.live.ending()
                    {
                        order.cancel = CancelState::None;
                        order.cancel_early = false;
                        events.push(VenueEvent::local(OrderEvent::CancelRejected {
                            timestamp: now_ns,
                            internal_order_id: id.clone(),
                            reason: reason.clone(),
                            transaction_hash: None,
                        }));
                    }
                }
                events
            }
        }
    }

    /// USD-M: Binance applied an in-place `order.modify`, so the order its
    /// `clientOrderId` and `orderId` name is now the child's. Cancels the
    /// parent and accepts the child, once: the modify's reply, its stream
    /// `AMENDMENT`, or recovery's order query may each show it first.
    pub(crate) fn transfer_modified_order(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        oid: Option<u64>,
        orig_qty: Option<u64>,
        stamp: Stamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let [Some(parent), Some(child)] = self.orders.get_disjoint_mut([parent_id, child_id])
        else {
            return events;
        };
        // A delayed acknowledgement must never restore a previous owner.
        if parent.pending_replace.as_ref() != Some(child_id) || child.live.complete() {
            return events;
        }
        if let Err(error) = parent.transfer(child, oid, orig_qty, stamp, &mut events) {
            self.needs_recovery = Some(error.to_string());
            return events;
        }
        self.by_cloid
            .insert(child.client_order_id.clone(), child_id.clone());
        if let Some(id) = child.order_id {
            self.by_oid.insert(id, child_id.clone());
        }
        events
    }

    /// The unaccepted in-place USD-M modify child of `parent_id`, if one is in
    /// flight: it shares the parent's `clientOrderId` until Binance answers.
    pub(crate) fn in_flight_modify_child(
        &self,
        parent_id: &InternalOrderId,
    ) -> Option<InternalOrderId> {
        let parent = self.orders.get(parent_id)?;
        let child_id = parent.pending_replace.as_ref()?;
        let child = self.orders.get(child_id)?;
        (!child.live.accepted()
            && !child.live.complete()
            && child.client_order_id == parent.client_order_id)
            .then(|| child_id.clone())
    }

    /// A USD-M `order.modify` that Binance answered by ending the order: the
    /// parent is cancelled (once its fills are in) and the child never rests,
    /// as [`monte_execution::Replacement::canceled_without_child`] describes.
    fn on_perp_modify_ended_order(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        result: &Value,
        now_ns: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let executed = result["executedQty"]
            .as_str()
            .and_then(|s| self.units.qty_from_str(s).ok());
        let reason = match self.orders.get(child_id) {
            Some(child) if executed.is_some_and(|filled| filled >= child.live.quantity()) => {
                RejectReason::InvalidSize(
                    "binance: modify quantity is not above the filled quantity; the order was \
                     cancelled"
                        .to_owned(),
                )
            }
            Some(child) if child.post_only => RejectReason::PostOnlyWouldCross(
                "binance: post-only modify would cross; the order was cancelled".to_owned(),
            ),
            _ => RejectReason::VenueError(format!(
                "binance: modify ended the order ({})",
                result["status"].as_str().unwrap_or("?")
            )),
        };
        self.finish_parent_cancel(parent_id, result, now_ns, events);
        self.reject_child_order(child_id, reason, now_ns, events);
    }

    fn finish_parent_cancel(
        &mut self,
        parent_id: &InternalOrderId,
        resp: &Value,
        now_ns: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let cloid = {
            let Some(parent) = self.orders.get_mut(parent_id) else {
                return;
            };
            parent.pending_replace = None;
            if parent.live.complete() {
                return;
            }
            parent.client_order_id.clone()
        };
        let venue_ms = resp["transactTime"]
            .as_u64()
            .or_else(|| resp["updateTime"].as_u64());
        let stamp = Stamp::from_ms(venue_ms, now_ns);
        let cum_filled = self.cum_filled_for(&cloid);
        let venue_filled = resp["executedQty"]
            .as_str()
            .and_then(|s| self.units.qty_from_str(s).ok())
            .unwrap_or(cum_filled);
        let parent = self.orders.get_mut(parent_id).expect("checked above");
        if let Err(error) = parent.end(
            venue_filled,
            parent.cancel != CancelState::None,
            stamp,
            events,
        ) {
            self.needs_recovery = Some(error.to_string());
        }
    }

    fn accept_child_order(
        &mut self,
        child_id: &InternalOrderId,
        resp: &Value,
        now_ns: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(child) = self.orders.get_mut(child_id) else {
            return;
        };
        child.placing = false;
        let oid = resp["orderId"].as_u64();
        let venue_ms = resp["transactTime"]
            .as_u64()
            .or_else(|| resp["updateTime"].as_u64());
        let stamp = Stamp::from_ms(venue_ms, now_ns);
        if let Some(oid) = oid {
            child.order_id = Some(oid);
            self.by_oid.insert(oid, child_id.clone());
        }
        child.accept(stamp, events);
    }

    fn reject_child_order(
        &mut self,
        child_id: &InternalOrderId,
        reason: RejectReason,
        now_ns: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        if let Some(child) = self.orders.get_mut(child_id) {
            child.placing = false;
            if !child.live.complete()
                && !child.live.accepted()
                && let Err(error) = child.live.reject(reason, Stamp::Local(now_ns), events)
            {
                self.needs_recovery = Some(error.to_string());
            }
        }
    }

    fn rollback_modify(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        reason: RejectReason,
        now_ns: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let cancel_reason = match &reason {
            RejectReason::RateLimited(_) => reason.clone(),
            _ => RejectReason::BatchRolledBack,
        };
        if let Some(parent) = self.orders.get_mut(parent_id) {
            parent.pending_replace = None;
            // A cancel-all reply may have already closed the parent. While
            // waiting for its last fills, keep that confirmed cancellation.
            if !parent.live.complete() && !parent.live.ending() {
                parent.cancel = CancelState::None;
                events.push(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now_ns,
                    internal_order_id: parent_id.clone(),
                    reason: cancel_reason,
                    transaction_hash: None,
                }));
            }
        }
        self.reject_child_order(child_id, reason, now_ns, events);
    }
}

fn parse_error(msg: &Value, status: u64) -> (i64, String) {
    let err = &msg["error"];
    let code = err["code"].as_i64().unwrap_or(status as i64);
    let text = err["msg"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| format!("HTTP/WS status {status}"));
    (code, text)
}

/// Whether a Binance WebSocket API reply leaves execution status unknown:
/// missing status (`0`), `status >= 500`, `-1006` (`UNEXPECTED_RESP`), or
/// `-1007` (`TIMEOUT`). The request may have reached the matching engine and
/// must be reconciled via REST recovery rather than assumed rejected.
fn is_ambiguous_reply(status: u64, code: i64) -> bool {
    status == 0 || status >= 500 || matches!(code, -1006 | -1007)
}

/// Whether a Binance REST error leaves execution status unknown: transport or
/// parse failure (`status == None`), HTTP `>= 500`, `-1006`, or `-1007`.
fn is_ambiguous_rest_error(status: Option<u16>, code: i64) -> bool {
    status.is_none_or(|s| s >= 500) || code == -1 || code >= 500 || matches!(code, -1006 | -1007)
}
