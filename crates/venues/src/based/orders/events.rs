//! Handling Based User Data Stream events (`ORDER_TRADE_UPDATE` on perpetuals,
//! `executionReport` on spot).

use super::{BasedOrders, CancelState, EventResult, FillInput};
use crate::worker::Stamp;
use monte_core::Timestamp;
use monte_execution::{ExecutionError, RejectReason};
use serde::Deserialize;
use std::borrow::Cow;

#[derive(Deserialize)]
struct WsUserEnvelope<'a> {
    #[serde(rename = "e", default, borrow)]
    event: Option<Cow<'a, str>>,
    #[serde(rename = "E", default)]
    event_time_ms: Option<u64>,
    #[serde(rename = "o", default, borrow)]
    order: Option<WsOrderFields<'a>>,
}

#[derive(Deserialize)]
pub(crate) struct WsOrderFields<'a> {
    #[serde(rename = "s", default, borrow)]
    symbol: Cow<'a, str>,
    #[serde(rename = "c", default, borrow)]
    client_order_id: Cow<'a, str>,
    #[serde(rename = "i", default)]
    order_id: u64,
    #[serde(rename = "x", default, borrow)]
    exec_type: Cow<'a, str>,
    #[serde(rename = "X", default, borrow)]
    order_status: Cow<'a, str>,
    #[serde(rename = "p", default, borrow)]
    price: Option<Cow<'a, str>>,
    #[serde(rename = "l", default, borrow)]
    last_qty: Option<Cow<'a, str>>,
    #[serde(rename = "L", default, borrow)]
    last_price: Option<Cow<'a, str>>,
    #[serde(rename = "z", default, borrow)]
    cum_qty: Option<Cow<'a, str>>,
    #[serde(rename = "q", default, borrow)]
    orig_qty: Option<Cow<'a, str>>,
    #[serde(rename = "n", default, borrow)]
    commission: Option<Cow<'a, str>>,
    #[serde(rename = "N", default, borrow)]
    commission_asset: Option<Cow<'a, str>>,
    #[serde(rename = "m", default)]
    is_maker: bool,
    #[serde(rename = "t", default = "default_trade_id")]
    trade_id: i64,
    #[serde(rename = "T", default)]
    trade_time_ms: Option<u64>,
}

fn default_trade_id() -> i64 {
    -1
}

#[derive(Deserialize)]
struct WsSpotExecutionReport<'a> {
    #[serde(rename = "E", default)]
    event_time_ms: Option<u64>,
    #[serde(rename = "s", default, borrow)]
    symbol: Cow<'a, str>,
    #[serde(rename = "c", default, borrow)]
    client_order_id: Cow<'a, str>,
    #[serde(rename = "C", default, borrow)]
    orig_client_order_id: Option<Cow<'a, str>>,
    #[serde(rename = "i", default)]
    order_id: u64,
    #[serde(rename = "x", default, borrow)]
    exec_type: Cow<'a, str>,
    #[serde(rename = "X", default, borrow)]
    order_status: Cow<'a, str>,
    #[serde(rename = "p", default, borrow)]
    price: Option<Cow<'a, str>>,
    #[serde(rename = "l", default, borrow)]
    last_qty: Option<Cow<'a, str>>,
    #[serde(rename = "L", default, borrow)]
    last_price: Option<Cow<'a, str>>,
    #[serde(rename = "z", default, borrow)]
    cum_qty: Option<Cow<'a, str>>,
    #[serde(rename = "q", default, borrow)]
    orig_qty: Option<Cow<'a, str>>,
    #[serde(rename = "n", default, borrow)]
    commission: Option<Cow<'a, str>>,
    #[serde(rename = "N", default, borrow)]
    commission_asset: Option<Cow<'a, str>>,
    #[serde(rename = "m", default)]
    is_maker: bool,
    #[serde(rename = "t", default = "default_trade_id")]
    trade_id: i64,
    #[serde(rename = "T", default)]
    trade_time_ms: Option<u64>,
}

#[derive(Deserialize)]
struct WsUserResync<'a> {
    #[serde(rename = "c", default)]
    complete: bool,
    #[serde(rename = "r", default, borrow)]
    reason: Option<Cow<'a, str>>,
}

pub(crate) enum UserStreamFrame<'a> {
    ListenKeyExpired,
    UserStreamGap,
    UserStreamResync {
        complete: bool,
        reason: Option<Cow<'a, str>>,
    },
    OrderUpdate(StreamOrderUpdate<'a>),
    Other,
}

/// Parse one Based User Data Stream frame into a typed borrowed representation
/// without building a `serde_json::Value` DOM tree.
pub(crate) fn parse_user_frame(text: &str) -> Result<UserStreamFrame<'_>, serde_json::Error> {
    let env: WsUserEnvelope<'_> = serde_json::from_str(text)?;
    match env.event.as_deref() {
        Some("listenKeyExpired") => Ok(UserStreamFrame::ListenKeyExpired),
        Some("userStreamGap") => Ok(UserStreamFrame::UserStreamGap),
        Some("userStreamResync") => {
            let resync: WsUserResync<'_> = serde_json::from_str(text)?;
            Ok(UserStreamFrame::UserStreamResync {
                complete: resync.complete,
                reason: resync.reason,
            })
        }
        Some("ORDER_TRADE_UPDATE") => {
            let Some(o) = env.order else {
                return Ok(UserStreamFrame::Other);
            };
            Ok(UserStreamFrame::OrderUpdate(StreamOrderUpdate {
                symbol: o.symbol,
                client_order_id: o.client_order_id,
                orig_client_order_id: None,
                order_id: o.order_id,
                exec_type: o.exec_type,
                order_status: o.order_status,
                price: o.price,
                last_qty: o.last_qty.unwrap_or(Cow::Borrowed("0")),
                last_price: o.last_price.unwrap_or(Cow::Borrowed("0")),
                cum_qty: o.cum_qty.unwrap_or(Cow::Borrowed("0")),
                orig_qty: o.orig_qty,
                commission: o.commission.unwrap_or(Cow::Borrowed("0")),
                commission_asset: o.commission_asset,
                is_maker: o.is_maker,
                trade_id: o.trade_id,
                venue_ms: o.trade_time_ms.or(env.event_time_ms),
            }))
        }
        Some("executionReport") => {
            let r: WsSpotExecutionReport<'_> = serde_json::from_str(text)?;
            Ok(UserStreamFrame::OrderUpdate(StreamOrderUpdate {
                symbol: r.symbol,
                client_order_id: r.client_order_id,
                orig_client_order_id: r.orig_client_order_id.filter(|s| !s.is_empty()),
                order_id: r.order_id,
                exec_type: r.exec_type,
                order_status: r.order_status,
                price: r.price,
                last_qty: r.last_qty.unwrap_or(Cow::Borrowed("0")),
                last_price: r.last_price.unwrap_or(Cow::Borrowed("0")),
                cum_qty: r.cum_qty.unwrap_or(Cow::Borrowed("0")),
                orig_qty: r.orig_qty,
                commission: r.commission.unwrap_or(Cow::Borrowed("0")),
                commission_asset: r.commission_asset,
                is_maker: r.is_maker,
                trade_id: r.trade_id,
                venue_ms: r.trade_time_ms.or(r.event_time_ms),
            }))
        }
        _ => Ok(UserStreamFrame::Other),
    }
}

pub(crate) struct StreamOrderUpdate<'a> {
    symbol: Cow<'a, str>,
    client_order_id: Cow<'a, str>,
    orig_client_order_id: Option<Cow<'a, str>>,
    order_id: u64,
    exec_type: Cow<'a, str>,
    order_status: Cow<'a, str>,
    price: Option<Cow<'a, str>>,
    last_qty: Cow<'a, str>,
    last_price: Cow<'a, str>,
    cum_qty: Cow<'a, str>,
    orig_qty: Option<Cow<'a, str>>,
    commission: Cow<'a, str>,
    commission_asset: Option<Cow<'a, str>>,
    is_maker: bool,
    trade_id: i64,
    venue_ms: Option<u64>,
}

impl BasedOrders {
    /// Apply one already-parsed Based User Data Stream order update.
    pub(crate) fn on_stream_update(
        &mut self,
        update: StreamOrderUpdate<'_>,
        now_ns: Timestamp,
    ) -> EventResult {
        self.apply_stream_update(update, now_ns)
    }

    /// Parse and apply one raw Based User Data Stream JSON text frame.
    #[cfg(test)]
    pub(crate) fn on_stream_text(&mut self, text: &str, now_ns: Timestamp) -> EventResult {
        match parse_user_frame(text) {
            Ok(UserStreamFrame::OrderUpdate(update)) => self.apply_stream_update(update, now_ns),
            _ => Ok(Vec::new()),
        }
    }

    /// Test convenience wrapper accepting a `serde_json::Value`.
    #[cfg(test)]
    pub(crate) fn on_stream_event(
        &mut self,
        msg: &serde_json::Value,
        now_ns: Timestamp,
    ) -> EventResult {
        self.on_stream_text(&msg.to_string(), now_ns)
    }

    fn apply_stream_update(
        &mut self,
        update: StreamOrderUpdate<'_>,
        now_ns: Timestamp,
    ) -> EventResult {
        // Liquidation or ADL on Atlas is always fatal.
        if update.exec_type == "CALCULATED"
            || update.client_order_id.starts_with("autoclose-")
            || update.client_order_id == "adl_autoclose"
        {
            return Err(ExecutionError::new(format!(
                "Based liquidation or ADL on {} (clientOrderId={}, execType={})",
                update.symbol, update.client_order_id, update.exec_type
            )));
        }

        // A fill on another symbol on this account is fatal.
        if update.symbol != self.symbol {
            if update.exec_type == "TRADE" {
                return Err(ExecutionError::new(format!(
                    "Based reported a fill on another symbol {} (expected {})",
                    update.symbol, self.symbol
                )));
            }
            return Ok(Vec::new());
        }

        let internal_order_id = self
            .by_cloid
            .get(update.client_order_id.as_ref())
            .or_else(|| {
                update
                    .orig_client_order_id
                    .as_deref()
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
                    "Based reported a fill for an order this strategy did not place \
                     (symbol={}, orderId={}, clientOrderId={})",
                    update.symbol, update.order_id, update.client_order_id
                )));
            }
            return Ok(Vec::new());
        };

        let stamp = Stamp::from_ms(update.venue_ms, now_ns);
        let mut events = Vec::new();

        // The User Data Stream can show `AMENDMENT` (or a fill against the
        // modified quantity) before the REST `PUT /fapi/v1/order` reply returns.
        let internal_order_id = match self.in_flight_modify_child(&internal_order_id) {
            Some(child_id) if self.shows_modify_applied(&internal_order_id, &update) => {
                let oid = (update.order_id > 0).then_some(update.order_id);
                let orig_qty = update
                    .orig_qty
                    .as_deref()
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

        match update.exec_type.as_ref() {
            "NEW" | "AMENDMENT" => {
                if let Some(order) = self.orders.get_mut(&internal_order_id) {
                    if order.live.rejected() {
                        return Err(ExecutionError::new(format!(
                            "Based reported {} for rejected order {} \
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
                    .map_err(|e| ExecutionError::new(format!("Based fill price: {e}")))?;
                let commission: f64 = update.commission.parse().unwrap_or(0.0);
                events.extend(
                    self.apply_fill(FillInput {
                        internal_order_id: &internal_order_id,
                        order_id: update.order_id,
                        trade_id,
                        price,
                        qty_str: update.last_qty.as_ref(),
                        commission,
                        commission_asset: update.commission_asset.as_deref(),
                        is_maker: update.is_maker,
                        report: Some((
                            self.units
                                .qty_from_str(update.cum_qty.as_ref())
                                .map_err(ExecutionError::new)?,
                            update.order_status == "FILLED",
                        )),
                        stamp,
                    })?,
                );
            }
            "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" => {
                let total = self
                    .units
                    .qty_from_str(update.cum_qty.as_ref())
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
                let cancel = update.exec_type.as_ref() == "CANCELED";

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
                {
                    order.placing = false;
                    order.live.reject(
                        RejectReason::VenueError("order rejected by Based".to_owned()),
                        stamp,
                        &mut events,
                    )?;
                }
            }
            _ => {}
        }
        Ok(events)
    }

    fn shows_modify_applied(
        &self,
        parent_id: &monte_core::InternalOrderId,
        update: &StreamOrderUpdate<'_>,
    ) -> bool {
        if update.exec_type == "AMENDMENT" {
            return true;
        }
        let Some(parent) = self.orders.get(parent_id) else {
            return false;
        };
        if let Some(orig_qty) = update
            .orig_qty
            .as_deref()
            .and_then(|q| self.units.qty_from_str(q).ok())
            && orig_qty != parent.live.quantity()
        {
            return true;
        }
        if let Some(price_ticks) = update
            .price
            .as_deref()
            .and_then(|p| self.units.price_from_str(p).ok())
            .filter(|&p| p > 0)
            && parent
                .price_ticks
                .is_some_and(|parent_ticks| price_ticks != parent_ticks)
        {
            return true;
        }
        if update.exec_type == "TRADE" && update.order_status == "FILLED" {
            let cum = self
                .units
                .qty_from_str(update.cum_qty.as_ref())
                .unwrap_or(0);
            if cum != parent.live.quantity() {
                return true;
            }
        }
        false
    }
}
