//! Handling Binance User Data Stream events:
//! - Spot: `executionReport` (wrapped in `{"subscriptionId": ..., "event": {...}}`
//!   over the Spot WebSocket API).
//! - USD-M Futures: `ORDER_TRADE_UPDATE` (over `wss://fstream.binance.com/private/ws/<listenKey>`).

use super::{BinanceOrders, CancelState, EventResult};
use crate::worker::Stamp;
use monte_core::Timestamp;
use monte_execution::{ExecutionError, RejectReason};
use serde_json::Value;

struct StreamOrderUpdate<'a> {
    symbol: &'a str,
    client_order_id: &'a str,
    orig_client_order_id: Option<&'a str>,
    order_id: u64,
    exec_type: &'a str,
    order_status: &'a str,
    last_qty: &'a str,
    last_price: &'a str,
    cum_qty: &'a str,
    /// The order's total quantity (`q`), which a USD-M `order.modify` sets.
    orig_qty: Option<&'a str>,
    commission: &'a str,
    commission_asset: Option<&'a str>,
    is_maker: bool,
    trade_id: i64,
    venue_ms: Option<u64>,
}

impl BinanceOrders {
    /// Apply a Spot User Data Stream event (either wrapped in
    /// `{"subscriptionId": ..., "event": {...}}` or unwrapped).
    pub(crate) fn on_spot_stream_event(&mut self, msg: &Value, now_ns: Timestamp) -> EventResult {
        let event = if msg.get("event").is_some() {
            &msg["event"]
        } else {
            msg
        };
        if event["e"].as_str() != Some("executionReport") {
            return Ok(Vec::new());
        }
        let update = StreamOrderUpdate {
            symbol: event["s"].as_str().unwrap_or(""),
            client_order_id: event["c"].as_str().unwrap_or(""),
            orig_client_order_id: event["C"].as_str().filter(|s| !s.is_empty()),
            order_id: event["i"].as_u64().unwrap_or(0),
            exec_type: event["x"].as_str().unwrap_or(""),
            order_status: event["X"].as_str().unwrap_or(""),
            last_qty: event["l"].as_str().unwrap_or("0"),
            last_price: event["L"].as_str().unwrap_or("0"),
            cum_qty: event["z"].as_str().unwrap_or("0"),
            orig_qty: event["q"].as_str(),
            commission: event["n"].as_str().unwrap_or("0"),
            commission_asset: event["N"].as_str(),
            is_maker: event["m"].as_bool().unwrap_or(false),
            trade_id: event["t"].as_i64().unwrap_or(-1),
            venue_ms: event["T"].as_u64().or_else(|| event["E"].as_u64()),
        };
        self.apply_stream_update(update, now_ns)
    }

    /// Apply a USD-M Futures User Data Stream event (`ORDER_TRADE_UPDATE`).
    pub(crate) fn on_perp_stream_event(&mut self, msg: &Value, now_ns: Timestamp) -> EventResult {
        match msg["e"].as_str() {
            Some("ORDER_TRADE_UPDATE") => {}
            _ => return Ok(Vec::new()),
        }
        let o = &msg["o"];
        let update = StreamOrderUpdate {
            symbol: o["s"].as_str().unwrap_or(""),
            client_order_id: o["c"].as_str().unwrap_or(""),
            orig_client_order_id: None,
            order_id: o["i"].as_u64().unwrap_or(0),
            exec_type: o["x"].as_str().unwrap_or(""),
            order_status: o["X"].as_str().unwrap_or(""),
            last_qty: o["l"].as_str().unwrap_or("0"),
            last_price: o["L"].as_str().unwrap_or("0"),
            cum_qty: o["z"].as_str().unwrap_or("0"),
            orig_qty: o["q"].as_str(),
            commission: o["n"].as_str().unwrap_or("0"),
            commission_asset: o["N"].as_str(),
            is_maker: o["m"].as_bool().unwrap_or(false),
            trade_id: o["t"].as_i64().unwrap_or(-1),
            venue_ms: o["T"].as_u64().or_else(|| msg["E"].as_u64()),
        };
        self.apply_stream_update(update, now_ns)
    }

    fn apply_stream_update(
        &mut self,
        update: StreamOrderUpdate<'_>,
        now_ns: Timestamp,
    ) -> EventResult {
        // Liquidation or ADL on USD-M Futures is always fatal.
        if update.exec_type == "CALCULATED"
            || update.client_order_id.starts_with("autoclose-")
            || update.client_order_id == "adl_autoclose"
        {
            return Err(ExecutionError::new(format!(
                "Binance liquidation or ADL on {} (clientOrderId={}, execType={})",
                update.symbol, update.client_order_id, update.exec_type
            )));
        }

        // A fill on another symbol on this account is fatal.
        if update.symbol != self.symbol {
            if update.exec_type == "TRADE" {
                return Err(ExecutionError::new(format!(
                    "Binance reported a fill on another symbol {} (expected {})",
                    update.symbol, self.symbol
                )));
            }
            return Ok(Vec::new());
        }

        // Resolve the order: on Spot CANCELED/REPLACED, `C` holds the original
        // clientOrderId while `c` holds the cancel request's ID.
        let internal_order_id = self
            .by_cloid
            .get(update.client_order_id)
            .or_else(|| {
                update
                    .orig_client_order_id
                    .and_then(|orig| self.by_cloid.get(orig))
            })
            .or_else(|| {
                (update.order_id > 0)
                    .then(|| self.by_oid.get(&update.order_id))
                    .flatten()
            })
            .cloned();

        let Some(internal_order_id) = internal_order_id else {
            if update.exec_type == "TRADE" {
                return Err(ExecutionError::new(format!(
                    "Binance reported a fill for an order this strategy did not place \
                     (symbol={}, orderId={}, clientOrderId={})",
                    update.symbol, update.order_id, update.client_order_id
                )));
            }
            return Ok(Vec::new());
        };

        let stamp = Stamp::from_ms(update.venue_ms, now_ns);
        let mut events = Vec::new();

        // USD-M: the stream can show an in-place modify before its reply
        // does, and the two sockets are not ordered. An `AMENDMENT` says
        // Binance applied it, as does a fill the parent could not hold (past
        // its total, or completing the order short of it). Hand the order to
        // the child first, so that event and every later one land on it.
        let internal_order_id = match self.in_flight_modify_child(&internal_order_id) {
            Some(child_id) if self.shows_modify_applied(&internal_order_id, &update) => {
                let oid = (update.order_id > 0).then_some(update.order_id);
                let orig_qty = update
                    .orig_qty
                    .and_then(|q| self.units.qty_from_str(q).ok());
                events.extend(self.transfer_modified_order(
                    &internal_order_id,
                    &child_id,
                    oid,
                    orig_qty,
                    stamp,
                ));
                if !self.orders[&child_id].live.accepted() {
                    return Err(ExecutionError::new("unresolved amendment on stream"));
                }
                child_id
            }
            _ => internal_order_id,
        };

        if update.order_id > 0 {
            self.by_oid
                .insert(update.order_id, internal_order_id.clone());
            if let Some(order) = self.orders.get_mut(&internal_order_id) {
                order.order_id = Some(update.order_id);
            }
        }

        match update.exec_type {
            "NEW" | "AMENDMENT" => {
                if let Some(order) = self.orders.get_mut(&internal_order_id) {
                    if order.live.rejected() {
                        return Err(ExecutionError::new(format!(
                            "Binance reported {} for rejected order {} \
                             (orderId={}, clientOrderId={})",
                            update.exec_type,
                            internal_order_id,
                            update.order_id,
                            update.client_order_id
                        )));
                    }
                    order.placing = false;
                    order.accept(stamp, &mut events);
                }
            }
            "TRADE" => {
                let trade_id = u64::try_from(update.trade_id).unwrap_or(0);
                let price: f64 = update
                    .last_price
                    .parse()
                    .map_err(|e| ExecutionError::new(format!("Binance fill price: {e}")))?;
                let commission: f64 = update.commission.parse().unwrap_or(0.0);
                events.extend(
                    self.apply_fill(super::FillInput {
                        internal_order_id: &internal_order_id,
                        order_id: update.order_id,
                        trade_id,
                        price,
                        qty_str: update.last_qty,
                        commission,
                        commission_asset: update.commission_asset,
                        is_maker: update.is_maker,
                        report: Some((
                            self.units
                                .qty_from_str(update.cum_qty)
                                .map_err(ExecutionError::new)?,
                            update.order_status == "FILLED",
                        )),
                        stamp,
                    })?,
                );
            }
            "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" | "TRADE_PREVENTION" => {
                let total = self
                    .units
                    .qty_from_str(update.cum_qty)
                    .map_err(ExecutionError::new)?;
                let Some(order) = self.orders.get_mut(&internal_order_id) else {
                    return Ok(events);
                };
                if order.live.rejected() && total > 0 {
                    return Err(ExecutionError::new(format!(
                        "filled qty for rejected order {internal_order_id}"
                    )));
                }
                if order.live.complete() {
                    order.live.closure().check(false, total, stamp)?;
                    return Ok(events);
                }
                let cancel = update.exec_type == "CANCELED";
                if !cancel && order.post_only && !order.live.accepted() && total == 0 {
                    order.live.reject(
                        RejectReason::PostOnlyWouldCross(
                            "post-only order expired on arrival".to_owned(),
                        ),
                        stamp,
                        &mut events,
                    )?;
                    return Ok(events);
                }
                order.end(
                    total,
                    cancel
                        && (order.cancel != CancelState::None || order.pending_replace.is_some()),
                    stamp,
                    &mut events,
                )?;
            }
            "REJECTED" => {
                if let Some(order) = self.orders.get_mut(&internal_order_id)
                    && !order.live.complete()
                    && !order.live.accepted()
                {
                    order.live.reject(
                        RejectReason::VenueError("order rejected by Binance".to_owned()),
                        stamp,
                        &mut events,
                    )?;
                }
            }
            _ => {}
        }

        Ok(events)
    }

    /// Whether `update`, for a parent with a modify in flight, shows Binance
    /// already applied the modify.
    fn shows_modify_applied(
        &self,
        parent_id: &monte_core::InternalOrderId,
        update: &StreamOrderUpdate<'_>,
    ) -> bool {
        if update.exec_type == "AMENDMENT" {
            return true;
        }
        if update.exec_type != "TRADE" {
            return false;
        }
        let (Some(parent), Ok(cum)) = (
            self.orders.get(parent_id),
            self.units.qty_from_str(update.cum_qty),
        ) else {
            return false;
        };
        cum > parent.live.quantity()
            || (update.order_status == "FILLED" && cum < parent.live.quantity())
    }
}
