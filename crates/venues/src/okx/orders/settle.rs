//! WebSocket pushes and REST history describe the same order. Resolve a
//! change in ownership before attributing trades and retain the final
//! cumulative quantity even if the next fill-history request fails.
use super::replies::{classify_async_amend_failure, post_only_cancel_reason};
use super::{OkxOrders, fatal, parse_ms, parse_positive_f64, parse_side};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{Side, Timestamp};
use monte_execution::{ExecutionError, RejectReason};
use serde_json::Value;

#[derive(PartialEq)]
pub(crate) enum Source {
    Push,
    Snapshot,
}

impl OkxOrders {
    pub(crate) fn awaiting_amend(&self, client: &str) -> bool {
        self.orders
            .get(client)
            .is_some_and(|order| order.live.amend_total().is_some())
    }

    /// Whether a report shows the order as it was before the amendment in
    /// flight.
    pub(super) fn before_amend(&self, client: &str, item: &Value) -> bool {
        let Some(order) = self.orders.get(client) else {
            return false;
        };
        let (Some(amend), Some(total)) = (&order.pending_amend, order.live.amend_total()) else {
            return false;
        };
        let size = item["sz"]
            .as_str()
            .and_then(|sz| self.units.parse_wire_lots(sz).ok());
        let price = item["px"]
            .as_str()
            .and_then(|px| px.parse().ok())
            .and_then(|px| self.units.format_price(px).ok());
        size == Some(order.live.quantity())
            && price.as_ref() == Some(&order.price)
            && (total != order.live.quantity() || amend.new_price != order.price)
    }

    pub(crate) fn apply_status(
        &mut self,
        cl_ord_id: &str,
        item: &Value,
        source: Source,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if item["clOrdId"]
            .as_str()
            .is_some_and(|id| !id.is_empty() && id != cl_ord_id)
        {
            return Err(fatal(format!(
                "OKX status for another order than {cl_ord_id}"
            )));
        }
        let state = item["state"].as_str().unwrap_or("");
        let terminal = match state {
            "live" | "partially_filled" => false,
            "filled" | "canceled" | "mmp_canceled" => true,
            _ => return Err(fatal(format!("unknown OKX order state {state:?}"))),
        };
        let cumulative = match item["accFillSz"].as_str().filter(|s| !s.is_empty()) {
            Some(s) => self
                .units
                .parse_wire_lots(s)
                .map_err(|e| fatal(format!("OKX invalid accFillSz: {e}")))?,
            None if !terminal => 0,
            None => return Err(fatal("OKX terminal order missing accFillSz".into())),
        };
        let before_amend = source == Source::Push && self.before_amend(cl_ord_id, item);
        let Some(order) = self.orders.get_mut(cl_ord_id) else {
            let closed = self.finished_cl_ord_ids.get(cl_ord_id)
                .ok_or_else(||fatal(format!("OKX reported an order this strategy did not place (clOrdId={cl_ord_id:?}): {item}")))?;
            return closed.check(
                !terminal,
                cumulative,
                Stamp::from_ms(parse_ms(&item["uTime"]), now),
            );
        };
        let created = Stamp::from_ms(
            parse_ms(&item["cTime"]).or_else(|| parse_ms(&item["uTime"])),
            now,
        );
        let at = Stamp::from_ms(
            parse_ms(&item["uTime"]).or_else(|| parse_ms(&item["cTime"])),
            now,
        );
        order.live.bind(item["ordId"].as_str().unwrap_or(""))?;
        order.placing = false;

        // REST order details can omit the request ID. A price-only amend
        // keeps the total, so compare the limit on the same tick grid.
        if let Some(amend) = &order.pending_amend
            && let Some(total) = order.live.amend_total()
        {
            let request = item["reqId"].as_str().filter(|id| !id.is_empty());
            let ours = request == Some(amend.req_id.as_str());
            let size = item["sz"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|s| self.units.parse_wire_lots(s))
                .transpose()
                .map_err(|e| fatal(format!("OKX invalid sz: {e}")))?;
            let changed = size == Some(total) && total != order.live.quantity();
            let price_only = total == order.live.quantity() && amend.new_price != order.price;
            let price = if price_only && source == Source::Snapshot && request.is_none() {
                item["px"]
                    .as_str()
                    .and_then(|px| px.parse().ok())
                    .and_then(|px| self.units.format_price(px).ok())
            } else {
                None
            };
            let new_limit = size == Some(total) && price.as_ref() == Some(&amend.new_price);
            let old_limit = price.as_ref() == Some(&order.price);
            match (ours, item["amendResult"].as_str()) {
                (true, Some("-1")) => {
                    if changed {
                        return Err(fatal(
                            "OKX refused amendment but reported its new size".into(),
                        ));
                    }
                    let req = amend.req_id.clone();
                    self.reject_amend(
                        cl_ord_id,
                        &req,
                        classify_async_amend_failure(item),
                        at,
                        events,
                    );
                }
                (true, Some("0")) => {
                    if size.is_some_and(|s| s != total) {
                        return Err(fatal("OKX accepted amendment with unexpected size".into()));
                    }
                    self.accept_amend(cl_ord_id, at, events)?;
                }
                // An old push can describe a previous amendment of the same size.
                _ if (changed || new_limit) && source == Source::Snapshot && request.is_none() => {
                    self.accept_amend(cl_ord_id, at, events)?;
                }
                _ if terminal
                    && source == Source::Snapshot
                    && request.is_none()
                    && size == Some(order.live.quantity())
                    && (total != order.live.quantity() || old_limit) =>
                {
                    let req = amend.req_id.clone();
                    self.reject_amend(cl_ord_id, &req, RejectReason::ReplacedOrderGone, at, events);
                }
                // Nothing can amend an order that has ended.
                _ if terminal && before_amend && !ours => {
                    let req = amend.req_id.clone();
                    self.reject_amend(cl_ord_id, &req, RejectReason::ReplacedOrderGone, at, events);
                }
                _ => {}
            }
        }
        let order = self.orders.get_mut(cl_ord_id).unwrap();
        // During an amendment the status is retained and the actual trade
        // is replayed from history. Require evidence that covers that trade.
        if order.live.amend_total().is_some()
            && let Some(trade) = item["tradeId"].as_str().filter(|id| !id.is_empty())
            && !self.seen_fills.contains(trade)
        {
            let lots = self
                .units
                .parse_wire_lots(item["fillSz"].as_str().unwrap_or(""))
                .map_err(|e| fatal(format!("OKX invalid fillSz: {e}")))?;
            if lots > cumulative.saturating_sub(order.live.executed()) {
                return Err(fatal(
                    "OKX cumulative quantity omits an unresolved execution".into(),
                ));
            }
        }
        let accepted =
            !terminal || state == "filled" || cumulative > 0 || order.live.cancel_pending();
        if !accepted
            && !order.live.accepted()
            && order.ord_type == "post_only"
            && let Some(reason) = post_only_cancel_reason(item)
        {
            order.live.reject(reason, at, events)?;
        } else {
            order.live.report(
                cl_ord_id,
                cumulative,
                terminal.then_some(at),
                accepted.then_some(created),
                events,
            )?;
        }
        if source == Source::Push
            && !before_amend
            && order.live.amend_total().is_some()
            && (terminal || cumulative > order.live.executed())
        {
            self.needs_recovery = Some(format!("OKX unresolved amendment {cl_ord_id}"));
        }
        self.finish(cl_ord_id, at, events);
        Ok(())
    }

    /// Settle an order from recovery's REST reads: its status, then the fills
    /// the stream missed. `fills` is `None` when that request failed.
    pub(crate) fn settle_order(
        &mut self,
        cl_ord_id: &str,
        item: &Value,
        fills: Option<&[Value]>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if self.awaiting_amend(cl_ord_id)
            && !self.settle_before_amend(cl_ord_id, item, fills, now, events)?
        {
            return Ok(());
        }
        self.apply_status(cl_ord_id, item, Source::Snapshot, now, events)?;
        if self.awaiting_amend(cl_ord_id) {
            return Ok(());
        }
        self.settle_fills(cl_ord_id, fills.unwrap_or_default(), now, events)
    }

    /// After an amend to a tighter limit (a lower buy or higher sell), the new
    /// order would refuse fills from before it, so book them on the old one.
    /// `false` while the history may still lack one of them.
    fn settle_before_amend(
        &mut self,
        cl_ord_id: &str,
        item: &Value,
        fills: Option<&[Value]>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<bool, ExecutionError> {
        let order = &self.orders[cl_ord_id];
        let side = order.live.side();
        let limit = parse_positive_f64(&order.pending_amend.as_ref().unwrap().new_price, "px")?;
        let worse = |price: f64| match side {
            Side::Buy => price > limit,
            Side::Sell => price < limit,
        };
        if !worse(parse_positive_f64(&order.price, "px")?) {
            return Ok(true);
        }
        let Some(fills) = fills else {
            return Ok(false);
        };
        let lots = |size: &Value| self.units.parse_wire_lots(size.as_str().unwrap_or("0"));
        let mut known = order.live.executed();
        let mut before = fills.len();
        for (index, fill) in fills.iter().enumerate().rev() {
            if !self
                .seen_fills
                .contains(fill["tradeId"].as_str().unwrap_or(""))
            {
                known += lots(&fill["fillSz"]).map_err(fatal)?;
            }
            if worse(parse_positive_f64(
                fill["fillPx"].as_str().unwrap_or(""),
                "fillPx",
            )?) {
                before = index;
            }
        }
        if known < lots(&item["accFillSz"]).unwrap_or(0) {
            return Ok(false);
        }
        self.settle_fills(cl_ord_id, &fills[before..], now, events)?;
        Ok(true)
    }

    /// Apply any missed fills from `GET /api/v5/trade/fills` for `cl_ord_id`
    /// during reconnect recovery.
    pub(crate) fn settle_fills(
        &mut self,
        cl_ord_id: &str,
        fills: &[Value],
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        // OKX returns fills newest-first; apply oldest-first.
        for fill in fills.iter().rev() {
            let trade_id = fill["tradeId"].as_str().unwrap_or("");
            if trade_id.is_empty() || self.seen_fills.contains(trade_id) {
                continue;
            }
            let side = fill["side"]
                .as_str()
                .and_then(parse_side)
                .ok_or_else(|| fatal(format!("OKX fill missing side: {fill}")))?;
            let fill_px = fill["fillPx"].as_str().unwrap_or("");
            let fill_sz = fill["fillSz"].as_str().unwrap_or("");
            let fee = fill["fee"].as_str().unwrap_or("");
            let fee_ccy = fill["feeCcy"].as_str().unwrap_or("");
            let exec_type = fill["execType"].as_str().unwrap_or("");
            let at = Stamp::from_ms(
                parse_ms(&fill["ts"]).or_else(|| parse_ms(&fill["fillTime"])),
                now,
            );
            self.apply_fill(
                cl_ord_id, trade_id, side, fill_px, fill_sz, fee, fee_ccy, exec_type, at, events,
            )?;
        }
        Ok(())
    }
}
