//! Settling open orders from the venue's order history after a lost
//! connection, when their execution reports may never arrive.

use super::{Execution, HelloTradeOrders, decimal, fatal, signed};
use crate::worker::Stamp;
use monte_core::Timestamp;
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason};
use serde_json::Value;

impl HelloTradeOrders {
    /// Settle an open order from its record in the venue's order history,
    /// once that shows it ended: the fills its reports never delivered, as
    /// one fill for their total quantity at their average price, then how it
    /// ended. Returns `None` while the order is still live there. An error is
    /// fatal: the history disagrees with what the reports said.
    pub(crate) fn settle(
        &mut self,
        trader_order_id: u64,
        record: &Value,
        now: Timestamp,
    ) -> Result<Option<Vec<OrderEvent>>, ExecutionError> {
        let quantity = |field: &str| {
            record[field]
                .as_str()
                .ok_or_else(|| format!("no {field}"))
                .and_then(|text| self.units.reported_quantity(text))
                .map_err(|error| fatal(format!("HelloTrade order history {error}: {record}")))
        };
        let terminal = matches!(
            record["status"].as_str(),
            Some("Executed" | "Cancelled" | "Ended")
        ) && quantity("remainingOpenQuantity")? == 0;
        let order = self
            .orders
            .get_mut(&trader_order_id)
            .expect("settled orders are open");
        if !terminal {
            if record["filledQuantity"].is_string() {
                order
                    .live
                    .report("", quantity("filledQuantity")?, None, None, &mut Vec::new())?;
            }
            return Ok(None);
        }
        let venue_filled = quantity("filledQuantity")?;
        let mut events = Vec::new();
        let at = Stamp::Local(now);
        if !order.live.accepted()
            && venue_filled == 0
            && record["cancelReason"].as_str() == Some("PostOnly")
        {
            order.live.reject(
                RejectReason::PostOnlyWouldCross("post-only order would have crossed".to_owned()),
                at,
                &mut events,
            )?;
        } else {
            if let Some(id) = record["orderId"].as_u64() {
                order.live.bind(&id.to_string())?;
            }
            let client = order
                .live
                .venue()
                .ok_or_else(|| {
                    fatal(format!(
                        "HelloTrade order history without orderId: {record}"
                    ))
                })?
                .to_owned();
            order
                .live
                .report(&client, venue_filled, Some(at), Some(at), &mut events)?;
            let missed = venue_filled - order.live.executed();
            if missed > 0 {
                let average = decimal(record, "filledPrice")?;
                let quantity = self
                    .units
                    .quantity_text(missed)
                    .parse::<f64>()
                    .expect("decimal text");
                let total = self
                    .units
                    .quantity_text(venue_filled)
                    .parse::<f64>()
                    .expect("decimal text");
                let price = (total * average - order.filled_notional) / quantity;
                if !price.is_finite() || price <= 0.0 {
                    return Err(fatal(format!(
                        "HelloTrade order history implies a fill price of {price} for order {}: {record}",
                        order.live.id()
                    )));
                }
                // A post-only order only ever rests, so it made every fill.
                let liquidity = if order.post_only {
                    FillLiquidity::Passive
                } else {
                    FillLiquidity::Unknown
                };
                let side = order.live.side();
                order.live.execute(
                    &client,
                    Execution {
                        id: format!("settled:{trader_order_id}:{venue_filled}"),
                        steps: missed,
                        side,
                        price,
                        quantity,
                        liquidity,
                        fee_quote: self.fees.fee_quote(liquidity, price * quantity),
                        at,
                    },
                    &mut events,
                )?;
                self.position += signed(side, missed);
            }
        }
        self.remove(trader_order_id);
        Ok(Some(events.into_iter().map(|e| e.event).collect()))
    }

    /// A `cancelAll` signed with the nonce of an unacknowledged placement.
    /// HelloTrade accepts each nonce once per wallet, so if it accepts this,
    /// it never accepted the placement and never can. `None` once the nonce
    /// is [spent](Self::spend_nonce).
    pub(crate) fn nonce_cancel_all(
        &self,
        trader_order_id: u64,
        now: Timestamp,
    ) -> Result<Option<String>, String> {
        self.orders
            .get(&trader_order_id)
            .filter(|order| order.placing && !order.live.accepted())
            .and_then(|order| order.nonce)
            .map(|nonce| self.cancel_all_with_nonce(nonce, now))
            .transpose()
    }

    /// Stop trying a placement's nonce: another try could only find it used,
    /// whoever used it.
    pub(crate) fn spend_nonce(&mut self, trader_order_id: u64) {
        if let Some(order) = self.orders.get_mut(&trader_order_id) {
            order.nonce = None;
        }
    }

    /// Reject a placement that never reached the venue: one still in the
    /// local outbox, or one whose nonce a cancel-all has used.
    pub(crate) fn lose(
        &mut self,
        trader_order_id: u64,
        now: Timestamp,
    ) -> Result<OrderEvent, ExecutionError> {
        let order = self.orders.get_mut(&trader_order_id).expect("queued order");
        if !order.placing {
            return Err(fatal(format!(
                "HelloTrade order history does not show order {} (trader order ID {trader_order_id})",
                order.live.id()
            )));
        }
        let mut events = vec![];
        order.live.reject(
            RejectReason::NotSent(
                "HelloTrade connection lost before the order reached the venue".to_owned(),
            ),
            Stamp::Local(now),
            &mut events,
        )?;
        self.remove(trader_order_id);
        Ok(events.pop().expect("placement rejected").event)
    }
}
