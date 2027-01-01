//! Inbound WebSocket messages for OKX order entry: replies to `batch-orders`,
//! `batch-cancel-orders`, `batch-amend-orders`, and pushes on the `orders`
//! channel.

use super::{Batch, CancelState, OkxOrders, fatal, parse_ms, parse_side};
use crate::worker::{Stamp, VenueEvent};
use monte_core::Timestamp;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::Value;

/// Find a batch reply item matching `cl_ord_id`, falling back to `items[idx]`
/// only when that slot has no conflicting `clOrdId`.
fn find_batch_item<'a>(items: &'a [Value], idx: usize, cl_ord_id: &str) -> Option<&'a Value> {
    items
        .iter()
        .find(|entry| entry["clOrdId"].as_str() == Some(cl_ord_id))
        .or_else(|| {
            items.get(idx).filter(|entry| {
                entry["clOrdId"]
                    .as_str()
                    .is_none_or(|id| id.is_empty() || id == cl_ord_id)
            })
        })
}

/// Find an amend reply item matching `req_id` or `cl_ord_id`, falling back to
/// `items[idx]` only when that slot carries no conflicting `reqId`/`clOrdId`.
fn find_amend_item<'a>(
    items: &'a [Value],
    idx: usize,
    cl_ord_id: &str,
    req_id: &str,
) -> Option<&'a Value> {
    items
        .iter()
        .find(|entry| entry["reqId"].as_str() == Some(req_id))
        .or_else(|| {
            items
                .iter()
                .find(|entry| entry["clOrdId"].as_str() == Some(cl_ord_id))
        })
        .or_else(|| {
            items.get(idx).filter(|entry| {
                let req_ok = entry["reqId"]
                    .as_str()
                    .is_none_or(|id| id.is_empty() || id == req_id);
                let cl_ok = entry["clOrdId"]
                    .as_str()
                    .is_none_or(|id| id.is_empty() || id == cl_ord_id);
                req_ok && cl_ok
            })
        })
}

impl OkxOrders {
    /// Process one parsed JSON message from the OKX private WebSocket.
    pub(crate) fn on_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        // Reply to a request we sent (`id` + `op`).
        if let Some(op) = message["op"].as_str() {
            if matches!(
                op,
                "batch-orders"
                    | "order"
                    | "batch-cancel-orders"
                    | "cancel-order"
                    | "batch-amend-orders"
                    | "amend-order"
            ) {
                self.on_op_reply(message, now, &mut events)?;
                return Ok(events);
            }
        }
        // Push from the `orders` channel.
        if message["arg"]["channel"].as_str() == Some("orders") {
            if let Some(items) = message["data"].as_array() {
                for item in items {
                    self.on_order_push(item, now, &mut events)?;
                }
            }
            return Ok(events);
        }
        Self::check_event(message)?;
        Ok(events)
    }

    /// Fails if OKX refused a request or ended our subscription.
    pub(crate) fn check_event(message: &Value) -> Result<(), ExecutionError> {
        match message["event"].as_str() {
            Some("error") => {
                let code = message["code"].as_str().unwrap_or("");
                let msg = message["msg"].as_str().unwrap_or("");
                Err(fatal(format!("OKX websocket error {code}: {msg}")))
            }
            // Sent when the subscription ends, so no more fills would arrive.
            Some("channel-conn-count-error") => Err(fatal(format!(
                "OKX ended the {} subscription: too many connections ({})",
                message["channel"].as_str().unwrap_or("orders"),
                message["connCount"]
            ))),
            _ => Ok(()),
        }
    }

    fn on_op_reply(
        &mut self,
        reply: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(msg_id) = reply["id"].as_str() else {
            return Ok(());
        };
        let Some(batch) = self.in_flight.remove(msg_id) else {
            return Ok(());
        };
        let top_code = reply["code"].as_str().unwrap_or("");
        let top_msg = reply["msg"].as_str().unwrap_or("");
        let data = reply["data"].as_array();

        match batch {
            Batch::Place(cl_ord_ids) => {
                self.on_place_reply(reply, &cl_ord_ids, top_code, top_msg, data, now, events)
            }
            Batch::Cancel(cl_ord_ids) => {
                self.on_cancel_reply(reply, &cl_ord_ids, top_code, top_msg, data, now, events)
            }
            Batch::Amend(pairs) => {
                self.on_amend_reply(reply, &pairs, top_code, top_msg, data, now, events)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_place_reply(
        &mut self,
        reply: &Value,
        cl_ord_ids: &[String],
        top_code: &str,
        top_msg: &str,
        data: Option<&Vec<Value>>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(items) = data.filter(|items| !items.is_empty()) else {
            if is_ambiguous_timeout(top_code) {
                self.needs_recovery = Some(format!(
                    "OKX place reply timeout ({top_code}: {top_msg}); reconciling"
                ));
                return Ok(());
            }
            let at = reply_stamp(reply, None, now);
            let reason = classify_okx_error(top_code, top_msg);
            for cl_ord_id in cl_ord_ids {
                self.reject_placed_order(cl_ord_id, reason.clone(), at, events)?;
            }
            return Ok(());
        };
        for (idx, cl_ord_id) in cl_ord_ids.iter().enumerate() {
            let Some(item) = find_batch_item(items, idx, cl_ord_id) else {
                if is_ambiguous_timeout(top_code) {
                    self.needs_recovery = Some(format!(
                        "OKX place reply timeout ({top_code}: {top_msg}); reconciling"
                    ));
                    continue;
                }
                let at = reply_stamp(reply, None, now);
                let reason = classify_okx_error(top_code, top_msg);
                self.reject_placed_order(cl_ord_id, reason, at, events)?;
                continue;
            };
            let s_code = item["sCode"].as_str().unwrap_or(top_code);
            let s_msg = item["sMsg"].as_str().unwrap_or(top_msg);
            let at = reply_stamp(reply, Some(item), now);
            if s_code == "0" {
                let ord_id = item["ordId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                if let Some(order) = self.orders.get_mut(cl_ord_id) {
                    order.placing = false;
                    if let Some(id) = ord_id {
                        order.live.bind(&id)?;
                    }
                    // For `post_only` and `ioc`, OKX returns `sCode: "0"` at
                    // gateway receipt before matching; a crossing `post_only`
                    // then pushes `state: "canceled"` without `state: "live"`.
                    // Wait for the `orders` channel push to accept or reject.
                    if order.ord_type == "limit" {
                        order.live.accept(cl_ord_id, at, events);
                    }
                }
                self.retry_deferred_cancel(cl_ord_id);
            } else if is_ambiguous_timeout(s_code) {
                self.needs_recovery = Some(format!(
                    "OKX place reply timeout for {cl_ord_id} ({s_code}: {s_msg}); reconciling"
                ));
            } else {
                let reason = classify_okx_error(s_code, s_msg);
                self.reject_placed_order(cl_ord_id, reason, at, events)?;
            }
        }
        Ok(())
    }

    fn reject_placed_order(
        &mut self,
        cl_ord_id: &str,
        reason: RejectReason,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if let Some(order) = self.orders.get_mut(cl_ord_id)
            && !order.live.accepted()
        {
            order.live.reject(reason, at, events)?;
            self.finish(cl_ord_id, at, events);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn on_cancel_reply(
        &mut self,
        reply: &Value,
        cl_ord_ids: &[String],
        top_code: &str,
        top_msg: &str,
        data: Option<&Vec<Value>>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(items) = data.filter(|items| !items.is_empty()) else {
            let at = reply_stamp(reply, None, now);
            let reason = classify_okx_error(top_code, top_msg);
            for cl_ord_id in cl_ord_ids {
                self.handle_cancel_error(cl_ord_id, top_code, reason.clone(), at, events);
            }
            return Ok(());
        };
        for (idx, cl_ord_id) in cl_ord_ids.iter().enumerate() {
            let Some(item) = find_batch_item(items, idx, cl_ord_id) else {
                let at = reply_stamp(reply, None, now);
                let reason = classify_okx_error(top_code, top_msg);
                self.handle_cancel_error(cl_ord_id, top_code, reason, at, events);
                continue;
            };
            let s_code = item["sCode"].as_str().unwrap_or(top_code);
            let s_msg = item["sMsg"].as_str().unwrap_or(top_msg);
            if s_code == "0" {
                // Cancel accepted by matching engine; the `orders` channel push
                // will deliver `state: "canceled"` with final `accFillSz`.
                continue;
            }
            let at = reply_stamp(reply, Some(item), now);
            let reason = classify_okx_error(s_code, s_msg);
            self.handle_cancel_error(cl_ord_id, s_code, reason, at, events);
        }
        Ok(())
    }

    fn handle_cancel_error(
        &mut self,
        cl_ord_id: &str,
        code: &str,
        reason: RejectReason,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(cl_ord_id) else {
            return;
        };
        if order.live.ending() {
            return;
        }
        // If this cancel was sent before placement ack and OKX says order not
        // found (`51400`), defer and retry once placement is acknowledged.
        if order.cancel_early && is_order_not_found(code) {
            order.cancel = CancelState::Deferred;
            order.cancel_early = false;
            if !order.placing {
                self.retry_deferred_cancel(cl_ord_id);
            }
            return;
        }
        order.live.cancel_refused();
        order.cancel = CancelState::None;
        order.cancel_early = false;
        let id = order.live.id().clone();
        // On spot and swap, OKX returns `51400` when cancelling an order that
        // already filled or left the book. On an accepted order, report
        // `OrderAlreadyFilled` so `OrderManager` waits in `PendingFill` for the
        // `orders` push (fill or expired) rather than returning it to `Resting`.
        let effective_reason = if is_order_not_found(code) && order.live.accepted() {
            RejectReason::OrderAlreadyFilled
        } else {
            reason
        };
        events.push(at.event(OrderEvent::CancelRejected {
            timestamp: at.timestamp(),
            internal_order_id: id,
            reason: effective_reason,
            transaction_hash: None,
        }));
    }

    #[allow(clippy::too_many_arguments)]
    fn on_amend_reply(
        &mut self,
        reply: &Value,
        pairs: &[(String, String)],
        top_code: &str,
        top_msg: &str,
        data: Option<&Vec<Value>>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(items) = data.filter(|items| !items.is_empty()) else {
            if is_ambiguous_timeout(top_code) {
                self.needs_recovery = Some(format!(
                    "OKX amend reply timeout ({top_code}: {top_msg}); reconciling"
                ));
                return Ok(());
            }
            let at = reply_stamp(reply, None, now);
            let reason = classify_okx_error(top_code, top_msg);
            for (cl_ord_id, req_id) in pairs {
                self.reject_amend(cl_ord_id, req_id, reason.clone(), at, events);
            }
            return Ok(());
        };
        for (idx, (cl_ord_id, req_id)) in pairs.iter().enumerate() {
            let Some(item) = find_amend_item(items, idx, cl_ord_id, req_id) else {
                if is_ambiguous_timeout(top_code) {
                    self.needs_recovery = Some(format!(
                        "OKX amend reply timeout ({top_code}: {top_msg}); reconciling"
                    ));
                    continue;
                }
                let at = reply_stamp(reply, None, now);
                let reason = classify_okx_error(top_code, top_msg);
                self.reject_amend(cl_ord_id, req_id, reason, at, events);
                continue;
            };
            let s_code = item["sCode"].as_str().unwrap_or(top_code);
            let s_msg = item["sMsg"].as_str().unwrap_or(top_msg);
            if s_code == "0" {
                // `sCode: "0"` only acknowledges gateway receipt; matching can
                // still fail asynchronously and push `amendResult: "-1"` on the
                // `orders` channel. Wait for the `orders` push carrying `reqId`
                // to accept (`amendResult: "0"`) or reject (`amendResult: "-1"`).
                continue;
            } else if is_ambiguous_timeout(s_code) {
                self.needs_recovery = Some(format!(
                    "OKX amend reply timeout for {cl_ord_id} ({s_code}: {s_msg}); reconciling"
                ));
            } else {
                let at = reply_stamp(reply, Some(item), now);
                let reason = classify_okx_error(s_code, s_msg);
                self.reject_amend(cl_ord_id, req_id, reason, at, events);
            }
        }
        Ok(())
    }

    pub(super) fn accept_amend(
        &mut self,
        cl_ord_id: &str,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let order = self.orders.get_mut(cl_ord_id).unwrap();
        let amend = order.pending_amend.as_ref().unwrap();
        // Amended to no more than its filled size, the order ended.
        if order
            .live
            .amend_total()
            .is_some_and(|total| total <= order.live.executed())
        {
            let req_id = amend.req_id.clone();
            self.reject_amend(
                cl_ord_id,
                &req_id,
                RejectReason::ReplacedOrderGone,
                at,
                events,
            );
            return Ok(());
        }
        let parent_id = order.live.id().clone();
        self.ledger
            .accept_amend(&mut order.live, &amend.change, cl_ord_id, at, events)?;
        let amend = order.pending_amend.take().unwrap();
        order.price = amend.new_price;
        self.cl_ord_ids.remove(&parent_id);
        self.cl_ord_ids
            .insert(order.live.id().clone(), cl_ord_id.to_owned());
        if order.live.cancel_pending() && order.cancel == CancelState::None {
            order.cancel = CancelState::Queued;
            self.queued_cancels.push(cl_ord_id.to_owned());
        }
        Ok(())
    }

    pub(super) fn reject_amend(
        &mut self,
        cl_ord_id: &str,
        req_id: &str,
        reason: RejectReason,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(cl_ord_id) else {
            return;
        };
        let matches = order
            .pending_amend
            .as_ref()
            .is_some_and(|a| a.req_id == req_id);
        if !matches {
            return;
        }
        let amend = order.pending_amend.take().unwrap();
        self.ledger
            .reject_amend(&mut order.live, amend.change, reason, at, events);
    }

    fn on_order_push(
        &mut self,
        item: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        // Liquidation or ADL is always fatal: the account's position moved
        // outside the strategy's orders.
        let category = item["category"].as_str().unwrap_or("normal");
        if matches!(
            category,
            "full_liquidation" | "partial_liquidation" | "adl" | "delivery"
        ) {
            return Err(fatal(format!("OKX {category} event on account: {item}")));
        }

        let inst_id = item["instId"].as_str().unwrap_or("");
        if inst_id != self.units.inst_id() {
            return Err(fatal(format!(
                "OKX order event for another instrument {inst_id:?}: {item}"
            )));
        }

        let cl_ord_id = item["clOrdId"].as_str().unwrap_or("");
        let before_amend = self.before_amend(cl_ord_id, item);
        self.apply_status(cl_ord_id, item, super::Source::Push, now, events)?;
        if !self.awaiting_amend(cl_ord_id) {
            self.retry_deferred_cancel(cl_ord_id);
        } else if !before_amend {
            return Ok(());
        }

        // Apply any incremental fill carried on this push.
        let trade_id = item["tradeId"].as_str().unwrap_or("");
        let fill_sz = item["fillSz"].as_str().unwrap_or("");
        if !trade_id.is_empty() && !fill_sz.is_empty() {
            let side = item["side"]
                .as_str()
                .and_then(parse_side)
                .ok_or_else(|| fatal(format!("OKX order push missing side: {item}")))?;
            let fill_px = item["fillPx"].as_str().unwrap_or("");
            let fill_fee = item["fillFee"].as_str().unwrap_or("");
            let fee_ccy = item["fillFeeCcy"].as_str().unwrap_or("");
            let exec_type = item["execType"].as_str().unwrap_or("");
            let fill_at = Stamp::from_ms(
                parse_ms(&item["fillTime"]).or_else(|| parse_ms(&item["uTime"])),
                now,
            );
            self.apply_fill(
                cl_ord_id, trade_id, side, fill_px, fill_sz, fill_fee, fee_ccy, exec_type, fill_at,
                events,
            )?;
        }
        // Recovery finds a fill this push leaves out in the trade history.
        if before_amend
            && self
                .orders
                .get(cl_ord_id)
                .is_some_and(|order| order.live.reported() > order.live.executed())
        {
            self.needs_recovery = Some(format!("OKX unresolved amendment {cl_ord_id}"));
        }

        Ok(())
    }
}

/// Extract OKX's exchange timestamp from a WebSocket reply: prefers the
/// per-item `ts` (ms), then the reply's `outTime` / `inTime` (microseconds),
/// then top-level `ts` (ms), falling back to `now` when absent.
fn reply_stamp(reply: &Value, item: Option<&Value>, now: Timestamp) -> Stamp {
    if let Some(ms) = item.and_then(|entry| parse_ms(&entry["ts"])) {
        if ms > 0 {
            return Stamp::from_ms(Some(ms), now);
        }
    }
    if let Some(us) = parse_ms(&reply["outTime"]).or_else(|| parse_ms(&reply["inTime"])) {
        if us > 0 {
            return Stamp::from_us(Some(us), now);
        }
    }
    Stamp::from_ms(parse_ms(&reply["ts"]), now)
}

/// Classify an OKX v5 error code (`sCode` or top-level `code`) and message
/// into a specific [`RejectReason`].
pub(super) fn classify_okx_error(code: &str, msg: &str) -> RejectReason {
    let text = if msg.is_empty() {
        format!("OKX error {code}")
    } else {
        format!("OKX {code}: {msg}")
    };
    match code {
        // Rate limits / system busy
        "50011" | "50013" | "51513" => RejectReason::RateLimited(text),
        // Size below minSz or off lotSz
        "51020" | "51121" => RejectReason::InvalidSize(text),
        // Amend failed: post-only order would cross the book
        "51511" => RejectReason::PostOnlyWouldCross(text),
        // Order does not exist / already canceled or filled (cancel or amend)
        "51400" | "51503" => RejectReason::OrderNotLive(text),
        // Request timeout: outcome unknown
        "50004" | "51149" => RejectReason::NotSent(text),
        // Price band (51006), insufficient balance/margin (51008, 51119, 51120,
        // 51131, 51502), options-only codes (51019), and anything else
        _ => RejectReason::VenueError(text),
    }
}

/// Whether an OKX cancel error code means the order was not found (which can
/// happen if a cancel sent before ack races ahead of its placement, or if the
/// order already filled/canceled on spot or swap).
pub(super) fn is_order_not_found(code: &str) -> bool {
    code == "51400"
}

/// Whether an OKX error code means the request timed out with unknown outcome
/// (order or amend may have landed on the matching engine and must be
/// reconciled via REST rather than assumed rejected).
pub(super) fn is_ambiguous_timeout(code: &str) -> bool {
    matches!(code, "50004" | "51149")
}

/// Classify an asynchronous `amendResult: "-1"` failure from an `orders` push
/// or REST `trade/order` read.
pub(super) fn classify_async_amend_failure(item: &Value) -> RejectReason {
    let code = item["code"].as_str().unwrap_or("");
    let msg = item["msg"].as_str().unwrap_or("");
    let amend_source = item["amendSource"].as_str().unwrap_or("");
    if !code.is_empty() && code != "0" {
        classify_okx_error(code, msg)
    } else {
        RejectReason::VenueError(format!(
            "OKX amend failed asynchronously (amendSource={amend_source}, msg={msg})"
        ))
    }
}

/// If an OKX `orders` / `trade/order` cancellation was caused by post-only
/// crossing the book (`cancelSource == "31"` per OKX v5 docs) rather than
/// self-trade prevention (`"32"`), MMP, or another system cancel, return the
/// corresponding `PostOnlyWouldCross` reason.
pub(super) fn post_only_cancel_reason(item: &Value) -> Option<RejectReason> {
    let cancel_source = item["cancelSource"].as_str().unwrap_or("");
    let cancel_reason = item["cancelSourceReason"].as_str().unwrap_or("");
    let is_post_only = cancel_source == "31"
        || (cancel_source.is_empty() && cancel_reason.to_ascii_lowercase().contains("post"));
    if !is_post_only {
        return None;
    }
    let msg = if cancel_reason.is_empty() {
        format!("OKX post-only order cancelled (cancelSource={cancel_source})")
    } else {
        format!("OKX post-only: {cancel_reason}")
    };
    Some(RejectReason::PostOnlyWouldCross(msg))
}
