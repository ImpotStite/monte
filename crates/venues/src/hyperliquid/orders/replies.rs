//! Reading the replies to the posts the order state sent: each placement's
//! and cancel's status, or one error for the whole post.

use super::modify::GroupCancel;
#[cfg(test)]
use super::text;
use super::{
    Batch, CancelState, Cloid, HyperliquidOrders, IOC_MISSED, ORDER_GONE, fatal, is_rate_limited,
    raw_text,
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::Timestamp;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde::Deserialize;
#[cfg(test)]
use serde_json::Value;
use serde_json::value::RawValue;
use std::borrow::Cow;

pub(super) enum StatusView<'a> {
    Error(Cow<'a, str>),
    Resting {
        oid: u64,
    },
    Filled {
        oid: u64,
        total_sz: Option<Cow<'a, str>>,
        raw: &'a str,
    },
    OtherRaw(&'a RawValue),
    #[cfg(test)]
    OtherValue(&'a Value),
}

#[derive(Deserialize)]
struct WsPostData<'a> {
    #[serde(default)]
    id: Option<u64>,
    #[serde(borrow, default)]
    response: Option<WsPostResponse<'a>>,
}

#[derive(Deserialize)]
struct WsPostResponse<'a> {
    #[serde(rename = "type", default)]
    kind: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    payload: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsActionPayload<'a> {
    #[serde(default)]
    status: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    response: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsActionResponse<'a> {
    #[serde(borrow, default)]
    data: Option<WsActionResponseData<'a>>,
}

#[derive(Deserialize)]
struct WsActionResponseData<'a> {
    #[serde(borrow, default)]
    statuses: Option<Vec<&'a RawValue>>,
}

#[derive(Deserialize)]
struct WsStatusObject<'a> {
    #[serde(borrow, default)]
    error: Option<&'a RawValue>,
    #[serde(default)]
    resting: Option<WsResting>,
    #[serde(borrow, default)]
    filled: Option<WsFilled<'a>>,
}

#[derive(Deserialize)]
struct WsResting {
    #[serde(default)]
    oid: Option<u64>,
}

#[derive(Deserialize)]
struct WsFilled<'a> {
    #[serde(default)]
    oid: Option<u64>,
    #[serde(rename = "totalSz", default)]
    total_sz: Option<Cow<'a, str>>,
}

fn parse_raw_status<'a>(raw: &'a RawValue) -> StatusView<'a> {
    let text = raw.get();
    if text.as_bytes().first() == Some(&b'{')
        && let Ok(obj) = serde_json::from_str::<WsStatusObject<'a>>(text)
    {
        if let Some(error) = obj.error {
            return StatusView::Error(raw_text(error));
        }
        if let Some(resting) = obj.resting
            && let Some(oid) = resting.oid
        {
            return StatusView::Resting { oid };
        }
        if let Some(filled) = obj.filled
            && let Some(oid) = filled.oid
        {
            return StatusView::Filled {
                oid,
                total_sz: filled.total_sz,
                raw: text,
            };
        }
    }
    StatusView::OtherRaw(raw)
}

#[cfg(test)]
fn status_from_value<'a>(status: &'a Value) -> StatusView<'a> {
    if let Some(error) = status.get("error") {
        return StatusView::Error(Cow::Owned(text(error)));
    }
    if let Some(resting) = status.get("resting")
        && let Some(oid) = resting["oid"].as_u64()
    {
        return StatusView::Resting { oid };
    }
    if let Some(filled) = status.get("filled")
        && let Some(oid) = filled["oid"].as_u64()
    {
        return StatusView::Filled {
            oid,
            total_sz: filled["totalSz"].as_str().map(Cow::Borrowed),
            raw: "",
        };
    }
    StatusView::OtherValue(status)
}

impl HyperliquidOrders {
    pub(super) fn on_post_raw(
        &mut self,
        data: &RawValue,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let post: WsPostData<'_> = serde_json::from_str(data.get()).map_err(|error| {
            fatal(format!(
                "Hyperliquid post reply not understood ({error}): {data}"
            ))
        })?;
        let Some(super::InFlight { batch, .. }) = post.id.and_then(|id| self.in_flight.remove(&id))
        else {
            // A reply to a post this state no longer tracks, such as one
            // sent before a lost connection.
            return Ok(());
        };
        let Some(response) = post.response else {
            return Err(fatal(format!(
                "Hyperliquid post reply not understood: {data}"
            )));
        };
        enum Outcome<'a> {
            Statuses(Vec<&'a RawValue>),
            Error(Cow<'a, str>),
        }
        let outcome = match response.kind.as_deref() {
            Some("action") => {
                let payload = response
                    .payload
                    .and_then(|raw| serde_json::from_str::<WsActionPayload<'_>>(raw.get()).ok());
                match payload {
                    Some(payload) if payload.status.as_deref() == Some("ok") => {
                        let statuses = payload
                            .response
                            .and_then(|raw| {
                                serde_json::from_str::<WsActionResponse<'_>>(raw.get()).ok()
                            })
                            .and_then(|resp| resp.data)
                            .and_then(|data| data.statuses)
                            .ok_or_else(|| {
                                fatal(format!("Hyperliquid post reply without statuses: {data}"))
                            })?;
                        Outcome::Statuses(statuses)
                    }
                    Some(payload) => {
                        let reason = payload
                            .response
                            .map(raw_text)
                            .unwrap_or(Cow::Borrowed("null"));
                        Outcome::Error(reason)
                    }
                    None => Outcome::Error(Cow::Borrowed("null")),
                }
            }
            Some("error") => {
                let reason = response
                    .payload
                    .map(raw_text)
                    .unwrap_or(Cow::Borrowed("null"));
                Outcome::Error(reason)
            }
            _ => {
                return Err(fatal(format!(
                    "Hyperliquid post reply not understood: {data}"
                )));
            }
        };
        let requests = batch.len();
        match outcome {
            Outcome::Statuses(statuses) => {
                if statuses.len() == 1 && requests > 1 {
                    let single = statuses[0];
                    self.apply_batch_statuses(&batch, now, events, |_| parse_raw_status(single))
                } else if statuses.len() == requests {
                    self.apply_batch_statuses(&batch, now, events, |i| {
                        parse_raw_status(statuses[i])
                    })
                } else {
                    Err(fatal(format!(
                        "Hyperliquid replied with {} statuses for {} requests: {data}",
                        statuses.len(),
                        requests
                    )))
                }
            }
            Outcome::Error(reason) => self.apply_batch_statuses(&batch, now, events, |_| {
                StatusView::Error(Cow::Borrowed(&reason))
            }),
        }
    }

    #[cfg(test)]
    pub(super) fn on_post(
        &mut self,
        data: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(super::InFlight { batch, .. }) = data["id"]
            .as_u64()
            .and_then(|id| self.in_flight.remove(&id))
        else {
            // A reply to a post this state no longer tracks, such as one
            // sent before a lost connection.
            return Ok(());
        };
        let response = &data["response"];
        let outcome = match response["type"].as_str() {
            Some("action") if response["payload"]["status"] == "ok" => {
                Ok(&response["payload"]["response"]["data"]["statuses"])
            }
            Some("action") => Err(text(&response["payload"]["response"])),
            Some("error") => Err(text(&response["payload"])),
            _ => {
                return Err(fatal(format!(
                    "Hyperliquid post reply not understood: {data}"
                )));
            }
        };
        let requests = batch.len();
        match outcome {
            Ok(statuses) => {
                let statuses = statuses.as_array().ok_or_else(|| {
                    fatal(format!("Hyperliquid post reply without statuses: {data}"))
                })?;
                // An error found before the batch ran comes once for all.
                if statuses.len() == 1 && requests > 1 {
                    let single = &statuses[0];
                    self.apply_batch_statuses(&batch, now, events, |_| status_from_value(single))
                } else if statuses.len() == requests {
                    self.apply_batch_statuses(&batch, now, events, |i| {
                        status_from_value(&statuses[i])
                    })
                } else {
                    Err(fatal(format!(
                        "Hyperliquid replied with {} statuses for {} requests: {data}",
                        statuses.len(),
                        requests
                    )))
                }
            }
            Err(reason) => self.apply_batch_statuses(&batch, now, events, |_| {
                StatusView::Error(Cow::Borrowed(&reason))
            }),
        }
    }

    fn apply_batch_statuses<'a>(
        &mut self,
        batch: &Batch,
        timestamp: Timestamp,
        events: &mut Vec<VenueEvent>,
        mut status_at: impl FnMut(usize) -> StatusView<'a>,
    ) -> Result<(), ExecutionError> {
        match batch {
            Batch::Place(cloids) => {
                for (i, cloid) in cloids.iter().enumerate() {
                    self.on_place_status(*cloid, status_at(i), timestamp, events)?;
                }
            }
            Batch::Cancel(targets) => {
                for (i, target) in targets.iter().enumerate() {
                    self.on_cancel_status(target.wire, target.key, status_at(i), timestamp, events);
                }
            }
            Batch::Modify(pairs) => {
                for (i, (parent, child)) in pairs.iter().enumerate() {
                    self.on_modify_status(*parent, *child, status_at(i), timestamp, events)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn on_place_status(
        &mut self,
        cloid: Cloid,
        status: StatusView<'_>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let (oid, filled_total_sz) = match status {
            StatusView::Error(reason) => {
                // An IOC that found nothing to match filled nothing, and expires.
                if reason.starts_with(IOC_MISSED)
                    && let Some(order) = self.orders.get_mut(&cloid)
                    && order.tif == "Ioc"
                {
                    order
                        .core
                        .fills
                        .observe(order.core.quantity, 0, true)
                        .map_err(ExecutionError::new)?;
                    order.ending.get_or_insert(Stamp::Local(now));
                    return self.try_finish(cloid, events);
                }
                return self.reject(cloid, &reason, Stamp::Local(now), events);
            }
            StatusView::Resting { oid } => (oid, None),
            StatusView::Filled { oid, total_sz, raw } => (oid, Some((total_sz, raw))),
            StatusView::OtherRaw(raw) => {
                return Err(fatal(format!(
                    "Hyperliquid placement status not understood: {raw}"
                )));
            }
            #[cfg(test)]
            StatusView::OtherValue(value) => {
                return Err(fatal(format!(
                    "Hyperliquid placement status not understood: {value}"
                )));
            }
        };
        // An order filled on arrival ends once its fills arrive; an IOC that
        // filled only in part ends there too, its remainder dropped.
        if let (Some((total_sz, raw)), Some(order)) = (filled_total_sz, self.orders.get_mut(&cloid))
        {
            let total = total_sz
                .as_deref()
                .ok_or_else(|| fatal(format!("Hyperliquid fill status without totalSz: {raw}")))
                .and_then(|text| self.units.reported_quantity(text).map_err(fatal))?;
            let terminal = total == order.core.quantity || order.core.ioc;
            order
                .core
                .fills
                .observe(order.core.quantity, total, terminal)
                .map_err(ExecutionError::new)?;
            if terminal {
                order.ending.get_or_insert(Stamp::Local(now));
            }
        }
        self.acknowledge(cloid, oid, Stamp::Local(now), now, events)?;
        self.try_finish(cloid, events)
    }

    fn on_cancel_status(
        &mut self,
        wire: Cloid,
        cloid: Cloid,
        status: StatusView<'_>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let target = self
            .orders
            .get_mut(&cloid)
            .filter(|order| order.ending.is_none());
        let StatusView::Error(reason) = status else {
            // Success covers the shared cloid until its terminal update.
            if let Some(order) = target {
                order.cancel_early = false;
            }
            return;
        };
        if reason.contains(ORDER_GONE) {
            if let Some(order) = target
                && order.cancel_early
            {
                // Sent before the placement was acknowledged, the cancel may
                // have reached the venue ahead of it: send it once more, now
                // if the order is acknowledged, else when it is. A cancel
                // that raced a fill is refused again, and the fill ends it.
                order.cancel_early = false;
                if order.placing {
                    order.cancel = CancelState::Deferred;
                } else {
                    order.cancel = CancelState::Queued;
                    self.queued_cancels.push(super::CancelTarget {
                        wire,
                        key: cloid,
                        request_id: None,
                    });
                }
            }
            // Otherwise the cancel raced a fill or another cancel; that ends
            // the order.
            return;
        }
        let reason = if is_rate_limited(&reason) {
            RejectReason::RateLimited(format!("Hyperliquid: {reason}"))
        } else {
            RejectReason::VenueError(format!("Hyperliquid: {reason}"))
        };
        let Some(order) = target else {
            // A displaced version cannot be restored. Its survivor may
            // still be waiting for the reply that identifies its oid.
            if let Some(group) = self.groups.get_mut(&wire) {
                group.cancel = GroupCancel::Refused(reason);
                self.changed_groups.insert(wire);
            }
            return;
        };
        if let Some(group) = self.groups.get_mut(&wire) {
            group.cancel = GroupCancel::None;
        }
        order.cancel_early = false;
        order.cancel = CancelState::None;
        events.push(VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: order.core.id.clone(),
            reason,
            transaction_hash: None,
        }));
    }
}
