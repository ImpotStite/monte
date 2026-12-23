//! Derivatives executions have no pending_new or terminal filled event.
//! A final trade closes the order. Private sequence gaps invalidate the session.
use super::*;
use serde::{Deserialize, Serialize};

pub(super) fn client_id() -> String {
    let mut bytes = rand::random::<[u8; 16]>();
    bytes[6] = (bytes[6] & 15) | 64;
    bytes[8] = (bytes[8] & 63) | 128;
    let mut id = String::with_capacity(36);
    const HEX: &[u8] = b"0123456789abcdef";
    for (i, byte) in bytes.into_iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            id.push('-');
        }
        id.push(HEX[usize::from(byte >> 4)] as char);
        id.push(HEX[usize::from(byte & 15)] as char);
    }
    id
}

#[derive(Serialize)]
struct Request<T> {
    method: &'static str,
    req_id: u64,
    params: T,
}
#[derive(Serialize)]
struct Limit<'a> {
    asset_class: &'static str,
    order_type: &'static str,
    symbol: &'a str,
    side: &'a str,
    time_in_force: &'a str,
    post_only: bool,
    cl_ord_id: &'a str,
    limit_price: serde_json::Number,
    order_qty: serde_json::Number,
    token: &'a str,
}
#[derive(Serialize)]
struct Cancel<'a> {
    asset_class: &'static str,
    cl_ord_id: &'a [String],
    token: &'a str,
}

pub(super) fn cancel(req_id: u64, ids: &[String], token: &str) -> String {
    serde_json::to_string(&Request {
        method: "cancel_order",
        req_id,
        params: Cancel {
            asset_class: "derivatives",
            cl_ord_id: ids,
            token,
        },
    })
    .expect("serializable cancel")
}
pub(super) fn submit(req_id: u64, order: &Order, units: &OrderUnits, token: &str) -> String {
    serde_json::to_string(&Request {
        method: "add_order",
        req_id,
        params: Limit {
            asset_class: "derivatives",
            order_type: "limit",
            symbol: &units.pair,
            side: if order.side == Side::Buy {
                "buy"
            } else {
                "sell"
            },
            time_in_force: if order.tif == TimeInForce::Ioc {
                "ioc"
            } else {
                "gtc"
            },
            post_only: order.post_only,
            cl_ord_id: &order.cl_ord_id,
            limit_price: json_number(&order.price_text),
            order_qty: json_number(&units.format_lots(order.quantity)),
            token,
        },
    })
    .expect("serializable limit")
}

#[derive(Deserialize)]
pub(crate) struct Execution {
    order_id: String,
    symbol: String,
    cl_ord_id: Option<String>,
    exec_type: String,
    held_for_ms: Option<u64>,
    timestamp: Option<String>,
    exec_id: Option<String>,
    last_qty: Option<f64>,
    last_price: Option<f64>,
    cum_qty: Option<f64>,
    remaining_qty: Option<f64>,
    side: Option<String>,
    fees: Option<Vec<Fee>>,
    liquidity_ind: Option<String>,
    liquidated: Option<bool>,
    reason: Option<String>,
}
#[derive(Deserialize)]
struct Fee {
    asset: String,
    qty: f64,
}

pub(super) struct PendingExecution {
    item: Execution,
    observed: Timestamp,
    candidates: Vec<String>,
}

#[derive(PartialEq)]
enum Failure {
    Session,
    Missing,
    PostOnly,
    RateLimited,
    Unfilled,
    InvalidOrder,
    Other,
}

fn failure(error: &str) -> Failure {
    match error.strip_prefix("Other:").unwrap_or(error) {
        "Token(s) not found"
        | "Token field must be a string"
        | "Missing or invalid 'params.token'"
        | "ESession:Invalid session token"
        | "ESession:Invalid session"
        | "Invalid session"
        | "Invalid token"
        | "EAPI:Invalid token"
        | "EAPI:Invalid session"
        | "EAPI:Invalid key"
        | "Token expired" => Failure::Session,
        "ORDER_FOR_CANCELLATION_NOT_FOUND" | "Unknown order" => Failure::Missing,
        "POST_WOULD_EXECUTE" | "postOnlyWouldExecute" => Failure::PostOnly,
        "Rate limit exceeded" => Failure::RateLimited,
        "IOC_WOULD_ENTER_BOOK" => Failure::Unfilled,
        "CLIENT_ORDER_ID_IN_USE"
        | "VIOLATES_REDUCE_ONLY"
        | "Bad request"
        | "Unknown asset" => Failure::InvalidOrder,
        _ => Failure::Other,
    }
}

/// Whether `error` is how Kraken reports an IOC that found nothing to match,
/// including one that Maker Protection held until the liquidity was gone.
pub(super) fn is_unfilled_ioc(error: &str) -> bool {
    failure(error) == Failure::Unfilled
}

pub(super) fn rejection(error: &str) -> RejectReason {
    match failure(error) {
        Failure::Missing => RejectReason::OrderNotLive(error.into()),
        Failure::PostOnly => RejectReason::PostOnlyWouldCross(error.into()),
        Failure::RateLimited => RejectReason::RateLimited(error.into()),
        Failure::InvalidOrder => RejectReason::InvalidOrder(error.into()),
        _ => RejectReason::VenueError(error.into()),
    }
}

impl KrakenOrders {
    fn check_binding(&self, cid: &str, id: &str) -> Result<(), ExecutionError> {
        if id.is_empty()
            || self
                .orders
                .get(cid)
                .and_then(|o| o.order_id.as_deref())
                .is_some_and(|bound| bound != id)
            || self.by_order_id.get(id).is_some_and(|bound| bound != cid)
        {
            return Err(ExecutionError::new(format!(
                "unexpected Kraken Futures order id {id}"
            )));
        }
        Ok(())
    }

    pub(crate) fn on_futures_reply(
        &mut self,
        method: &str,
        reply: Reply<'_>,
        now: Timestamp,
        events: &mut Vec<(VenueEvent, Timestamp)>,
    ) -> Result<(), ExecutionError> {
        let req_id = reply.req_id;
        if reply.error.is_some_and(|e| failure(e) == Failure::Session) {
            return Err(ExecutionError::new("Kraken Futures session refused"));
        }
        // Validate before removing a request. Ambiguous placements need cleanup.
        let updates = match (
            method,
            req_id
                .and_then(|id| self.in_flight.get(&id))
                .map(|r| &r.action),
        ) {
            ("add_order", Some(RequestAction::Place(cid))) => {
                if reply.success {
                    self.check_binding(
                        cid,
                        reply.order_id.ok_or_else(|| {
                            ExecutionError::new("missing Kraken Futures order id")
                        })?,
                    )?;
                }
                self.on_add_order_reply(reply, now)?
            }
            ("cancel_order", Some(RequestAction::Cancel(_))) => {
                self.on_cancel_order_reply(reply, now)?
            }
            _ => {
                return Err(ExecutionError::new(format!(
                    "unmatched Kraken Futures {method} reply {req_id:?}"
                )));
            }
        };
        events.extend(updates.into_iter().map(|event| (event, now)));
        self.drain_derivatives(events)
    }

    pub(crate) fn execution_blocked(&self) -> bool {
        !self.pending_derivatives.is_empty()
    }

    pub(crate) fn pending_placement_ids(&self) -> Vec<String> {
        self.orders
            .values()
            .filter(|order| order.placement_sent && order.placing)
            .map(|order| order.cl_ord_id.clone())
            .collect()
    }

    pub(crate) fn on_futures_execution(
        &mut self,
        item: Execution,
        now: Timestamp,
        events: &mut Vec<(VenueEvent, Timestamp)>,
    ) -> Result<(), ExecutionError> {
        let fail = |s: String| ExecutionError::new(s);
        if item.symbol != self.units.pair || item.liquidated == Some(true) {
            return Err(fail(
                "unexpected Kraken Futures instrument or liquidation".to_string(),
            ));
        }
        // Maker Protection sends an advisory before matching, without a
        // client ID. A rejected placement will never bind its order ID.
        if item.exec_type == "status" && item.held_for_ms.is_some() {
            return Ok(());
        }
        if item
            .exec_id
            .as_ref()
            .is_some_and(|id| self.seen_fills.contains(id))
        {
            return Ok(());
        }
        let id = &item.order_id;
        let cid = item.cl_ord_id.as_ref().or_else(|| self.by_order_id.get(id));
        let Some(cid) = cid.cloned() else {
            let candidates = self.pending_placement_ids();
            if candidates.is_empty() {
                return Err(fail(format!("unknown Kraken Futures order {id}")));
            }
            self.pending_derivatives.push_back(PendingExecution {
                item,
                observed: now,
                candidates,
            });
            return Ok(());
        };
        self.check_binding(&cid, id)?;
        if !self.orders.contains_key(&cid) {
            return Err(fail(format!("unknown Kraken Futures order {id}")));
        }
        self.bind_order_id(&cid, id);
        // An execution naming both IDs can resolve trades earlier in the stream.
        self.drain_derivatives(events)?;
        if self.execution_blocked() {
            self.pending_derivatives.push_back(PendingExecution {
                item,
                observed: now,
                candidates: vec![cid],
            });
            return Ok(());
        }
        let updates = self.apply_execution(item, &cid, now)?;
        events.extend(updates.into_iter().map(|event| (event, now)));
        self.drain_derivatives(events)
    }

    fn apply_execution(
        &mut self,
        item: Execution,
        cid: &str,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let fail = |s: String| ExecutionError::new(s);
        let stamp = parse_stamp(item.timestamp.as_deref(), now);
        let id = &item.order_id;
        let Some(order) = self.orders.get(cid) else {
            // A parked final trade can close the order before its new event.
            if item.exec_type == "new"
                || item
                    .exec_id
                    .as_ref()
                    .is_some_and(|id| self.seen_fills.contains(id))
            {
                return Ok(vec![]);
            }
            return Err(fail(format!("unknown Kraken Futures order {id}")));
        };
        match item.exec_type.as_str() {
            "new" => self.accept_order(cid, id, stamp),
            "status" => Ok(vec![]),
            "trade" => {
                let qty = item
                    .last_qty
                    .ok_or_else(|| fail("missing fill size".into()))?;
                let price = item
                    .last_price
                    .filter(|p| *p > 0.)
                    .ok_or_else(|| fail("missing fill price".into()))?;
                let lots = self
                    .units
                    .quantity_to_lots(qty)
                    .map_err(|e| fail(e.to_string()))?;
                let side = match order.side {
                    Side::Buy => "buy",
                    Side::Sell => "sell",
                };
                if item.side.as_deref() != Some(side) {
                    return Err(fail("inconsistent Kraken Futures fill side".into()));
                }
                let liquidity = match item.liquidity_ind.as_deref() {
                    Some("m") => FillLiquidity::Passive,
                    Some("t") => FillLiquidity::Aggressive,
                    _ => return Err(fail("unexpected Kraken Futures liquidity".into())),
                };
                let exec = item
                    .exec_id
                    .ok_or_else(|| fail("missing execution id".into()))?;
                let fee = match item.fees.as_deref() {
                    Some([fee]) if fee.asset == self.units.quote => fee.qty,
                    None => {
                        // An omitted fee is unknown. Kraken explicitly sends
                        // zero for a fee-free trade, which takes the arm above.
                        let estimate = crate::fees::default_fee_bps(self.instrument.as_str())
                            .expect("Kraken Futures fee schedule")
                            .fee_quote(liquidity, price * qty);
                        eprintln!(
                            "Kraken Futures execution {exec} omitted fees, estimated {estimate} USD from the default tier"
                        );
                        estimate
                    }
                    _ => return Err(fail("unexpected Kraken Futures settlement fee".into())),
                };
                self.apply_fill(
                    cid,
                    Some(id),
                    exec,
                    lots,
                    price,
                    fee,
                    liquidity,
                    item.remaining_qty == Some(0.),
                    stamp,
                    now,
                )
            }
            "expired" | "canceled" => {
                if !order.accepted
                    && item
                        .reason
                        .as_deref()
                        .is_some_and(|reason| failure(reason) == Failure::PostOnly)
                {
                    let order = self.remove_order(cid).unwrap();
                    return Ok(vec![stamp.event(OrderEvent::Rejected {
                        timestamp: stamp.timestamp(),
                        internal_order_id: order.internal_order_id,
                        reason: RejectReason::PostOnlyWouldCross(item.reason.unwrap()),
                        transaction_hash: None,
                    })]);
                }
                let venue_filled = match item.cum_qty {
                    None => order.filled,
                    Some(0.) => 0,
                    Some(q) => self
                        .units
                        .quantity_to_lots(q)
                        .map_err(|e| fail(e.to_string()))?,
                };
                let kind = if item.exec_type == "expired" {
                    EndKind::Expired
                } else {
                    EndKind::Cancelled {
                        requested: order.cancel != CancelState::None,
                    }
                };
                self.mark_ending(
                    cid,
                    Ending {
                        kind,
                        venue_filled,
                        at: stamp,
                    },
                )
            }
            other => Err(fail(format!("unexpected Kraken Futures execution {other}"))),
        }
    }

    fn drain_derivatives(
        &mut self,
        events: &mut Vec<(VenueEvent, Timestamp)>,
    ) -> Result<(), ExecutionError> {
        while let Some(mut pending) = self.pending_derivatives.pop_front() {
            let id = &pending.item.order_id;
            if pending
                .item
                .exec_id
                .as_ref()
                .is_some_and(|exec| self.seen_fills.contains(exec))
            {
                continue;
            }
            if let Some(cid) = self
                .by_order_id
                .get(id)
                .cloned()
                .filter(|cid| pending.candidates.contains(cid))
            {
                let observed = pending.observed;
                let fills = self.apply_execution(pending.item, &cid, observed)?;
                events.extend(fills.into_iter().map(|event| (event, observed)));
            } else {
                pending.candidates.retain(|cid| {
                    self.orders
                        .get(cid)
                        .is_some_and(|order| order.placing && order.order_id.is_none())
                });
                if pending.candidates.is_empty() {
                    return Err(ExecutionError::new(format!(
                        "unknown Kraken Futures order {id}"
                    )));
                }
                self.pending_derivatives.push_front(pending);
                break;
            }
        }
        Ok(())
    }
}
