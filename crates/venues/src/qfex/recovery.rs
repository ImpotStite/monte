//! Reconcile Trade WS observations with the shared ledger. A native modify
//! reuses a client ID, so the old and new exchange IDs name distinct orders.
use super::orders::{PendingModify, QfexOrderTracker};
use super::wire::{
    QfexFillResponse, QfexOrderResponse, QfexUserTrade, classify_order_status_reject,
    is_modify_reject_status, parse_wire_side, stamped_event, unix_secs_to_ns,
};
use crate::live_session::RecoveryLimits;
use crate::recovery::{
    Action, CancelOutcome, Config, FillProgress, Order, OrderState, Policy, Reply, Snapshot,
    Status, VenueFact, driver::RecoveryDriver,
};
use crate::worker::VenueEvent;
use monte_core::{InternalOrderId as Id, Timestamp};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use std::collections::{HashMap, HashSet};
use tokio::time::Instant;

pub(super) struct Recovery {
    pub(super) episode: RecoveryDriver,
    // A venue ID may arrive in history before a report links it to a client.
    trades: HashMap<String, QfexFillResponse>,
    modifications: HashMap<String, PendingModify>,
    replacements: HashMap<Id, QfexOrderResponse>,
    replaced: HashSet<Id>,
    terminal: HashMap<Id, QfexOrderResponse>,
    times: HashMap<Id, Timestamp>,
    reduce_only: HashMap<Id, bool>,
}

impl Recovery {
    pub(super) fn start(
        tracker: &QfexOrderTracker,
        limits: RecoveryLimits,
    ) -> Result<Self, ExecutionError> {
        let mut orders = Vec::new();
        for o in tracker.orders.values().filter(|o| {
            !o.terminal
                || o.reported_lots > o.filled_lots
                || (o.missing_final_size && o.filled_lots < o.qty_lots)
        }) {
            let mut fills = FillProgress::default();
            if o.filled_lots > 0 {
                fills
                    .execute(o.qty_lots, o.filled_lots)
                    .map_err(ExecutionError::new)?;
            }
            fills
                .observe(
                    o.qty_lots,
                    o.reported_lots,
                    o.terminal && !o.missing_final_size,
                )
                .map_err(ExecutionError::new)?;
            let state = match &o.venue_order_id {
                Some(v) if o.terminal => OrderState::Closed {
                    venue: v.clone().into(),
                    published: true,
                },
                Some(v) if o.acked => OrderState::Accepted(v.clone().into()),
                _ => OrderState::Uncertain,
            };
            orders.push(Order {
                id: o.internal_id.clone(),
                side: o.side,
                quantity: o.qty_lots,
                fills,
                state,
                cancel_pending: o.cancel_requested,
                key: 0,
                ioc: o.ioc,
            });
        }
        let mut modifications = HashMap::new();
        for p in tracker.pending_modifies.values() {
            orders.push(Order {
                id: p.child_internal_id.clone(),
                side: p.side,
                quantity: p.new_qty_lots,
                fills: FillProgress::default(),
                state: OrderState::Uncertain,
                cancel_pending: p.cancel_requested,
                key: 0,
                ioc: false,
            });
            modifications.insert(p.parent_client_order_id.clone(), p.clone());
        }
        let config = Config {
            policy: Policy::Keep,
            rearm: false,
            reconnect_ns: limits.reconnect.as_nanos() as u64,
            settle_ns: limits.settle.as_nanos() as u64,
        };
        let episode = RecoveryDriver::individual(
            "QFEX",
            config,
            tracker.position_lots(),
            orders,
            Instant::now(),
        )?;
        Ok(Self {
            episode,
            modifications,
            trades: HashMap::new(),
            replacements: HashMap::new(),
            replaced: HashSet::new(),
            terminal: HashMap::new(),
            times: HashMap::new(),
            reduce_only: HashMap::new(),
        })
    }

    fn report(
        &mut self,
        tracker: &QfexOrderTracker,
        batch: &mut Snapshot,
        row: QfexOrderResponse,
        current: bool,
    ) -> Result<(), ExecutionError> {
        let status = row.status.as_str();
        if status == "USER_IN_LIQUIDATION"
            || row
                .symbol
                .as_ref()
                .is_some_and(|s| s != &tracker.rules.venue_symbol)
        {
            return Err(ExecutionError::new(
                "unsafe QFEX account report during recovery",
            ));
        }
        let cid = row.client_order_id.as_deref().filter(|s| !s.is_empty());
        let vid = row.order_id.as_deref().filter(|s| !s.is_empty());
        let pending = cid
            .and_then(|c| self.modifications.get(c))
            .or_else(|| vid.and_then(|v| tracker.pending_modifies.get(v)));
        if pending.is_some_and(|p| cid.is_some_and(|id| id != p.parent_client_order_id)) {
            return Err(ExecutionError::new("conflicting QFEX modify identities"));
        }
        if is_modify_reject_status(status) {
            let p =
                pending.ok_or_else(|| ExecutionError::new("unattributed QFEX modify rejection"))?;
            batch
                .orders
                .push((p.child_internal_id.clone(), Status::Rejected));
            self.terminal.insert(p.child_internal_id.clone(), row);
            return Ok(());
        }
        let (id, side, quantity) =
            if let Some(p) = pending.filter(|p| vid.is_some_and(|v| v != p.old_venue_order_id)) {
                // QFEX rejects modifies of partially executed orders. A proven
                // replacement therefore establishes zero executions on its parent.
                if !current
                    && status != "MODIFIED"
                    && !self.replacements.contains_key(&p.child_internal_id)
                {
                    return Err(ExecutionError::new("unconfirmed QFEX replacement identity"));
                }
                self.replaced.insert(p.parent_internal_id.clone());
                batch.orders.push((
                    p.parent_internal_id.clone(),
                    Status::Closed(p.old_venue_order_id.clone().into(), Some(0)),
                ));
                self.replacements
                    .entry(p.child_internal_id.clone())
                    .or_insert_with(|| row.clone());
                (p.child_internal_id.clone(), p.side, p.new_qty_lots)
            } else {
                let id = tracker
                    .resolve_order_id(vid, cid)
                    .ok_or_else(|| ExecutionError::new("unmanaged QFEX order"))?;
                let o = &tracker.orders[&id];
                if cid.is_some_and(|c| c != o.client_order_id)
                    || !self.episode.manager.tracks_order(&id)
                {
                    return Err(ExecutionError::new("unexpected QFEX order identity"));
                }
                (id, o.side, o.qty_lots)
            };
        if row
            .side
            .as_deref()
            .is_some_and(|s| parse_wire_side(s) != Some(side))
            || row
                .quantity
                .map(|q| tracker.rules.fill_quantity_to_lots(q))
                .transpose()
                .map_err(ExecutionError::new)?
                .is_some_and(|q| q != quantity)
        {
            return Err(ExecutionError::new("QFEX report conflicts with order"));
        }
        if let Some(ts) = unix_secs_to_ns(row.update_time) {
            self.times.entry(id.clone()).or_insert(ts);
        }
        if let Some(ro) = row.reduce_only_conversion().or(row.reduce_only) {
            self.reduce_only.insert(id.clone(), ro);
        }
        let executed = row
            .executed_lots(&tracker.rules, quantity)
            .map_err(ExecutionError::new)?;
        if let Some(n) = executed {
            batch.orders.push((id.clone(), Status::Reported(n)));
        }
        if matches!(
            status,
            "PARTIAL_FILL" | "PARTIALLY_FILLED" | "IOC_PARTIALLY_FILLED"
        ) && executed.is_none_or(|n| n == 0 || n >= quantity)
        {
            return Err(ExecutionError::new(
                "inconsistent QFEX partial fill quantity",
            ));
        }
        // A zero-fill ALO cancellation on entry means the order crossed.
        // A prior acknowledgment or a requested cancel rules that out.
        let crossed = status == "CANCELLED"
            && executed == Some(0)
            && tracker
                .orders
                .get(&id)
                .is_some_and(|o| o.awaiting_alo_entry())
            && !batch.orders.iter().any(|(other, state)| {
                *other == id && matches!(state, Status::Open(_) | Status::Accepted(_))
            });
        // A rejected submission may never have received an exchange ID.
        // Keep any supplied ID so a conflicting trade invalidates the batch.
        if !current
            && pending.is_none()
            && (crossed
                || matches!(
                    classify_order_status_reject(status),
                    RejectReason::InvalidPrice(_)
                        | RejectReason::InvalidOrder(_)
                        | RejectReason::InvalidSize(_)
                        | RejectReason::BelowMinimumValue(_)
                        | RejectReason::RateLimited(_)
                ))
        {
            if let Some(vid) = vid {
                batch.bindings.push((id.clone(), vid.to_owned().into()));
            }
            batch.orders.push((id.clone(), Status::Rejected));
            self.terminal.insert(id, row);
            return Ok(());
        }
        let vid = vid.ok_or_else(|| ExecutionError::new("missing QFEX order ID"))?;
        let venue = vid.to_owned().into();
        let observation = match status {
            "FILLED" => Status::Closed(venue, Some(quantity)),
            "CANCELLED"
            | "CANCELLED_STP"
            | "IOC_CANCELLED"
            | "IOC_PARTIALLY_FILLED"
            | "EXPIRED" => Status::Closed(venue, executed),
            "ACK" | "MODIFIED" | "PARTIAL_FILL" | "PARTIALLY_FILLED" | "OPEN" | "" if current => {
                Status::Open(venue)
            }
            "ACK" | "MODIFIED" | "PARTIAL_FILL" | "PARTIALLY_FILLED" => Status::Accepted(venue),
            "NOT_FOUND" | "NO_SUCH_ORDER" => return Ok(()),
            _ => {
                return Err(ExecutionError::new(format!(
                    "unrecognized QFEX recovery status {status}"
                )));
            }
        };
        if matches!(observation, Status::Closed(..)) {
            self.terminal.insert(id.clone(), row);
        }
        batch.orders.push((id, observation));
        Ok(())
    }

    fn trade(
        &mut self,
        tracker: &QfexOrderTracker,
        batch: &mut Snapshot,
        mut fill: QfexFillResponse,
    ) -> Result<(), ExecutionError> {
        if tracker.seen_trade_ids.contains(&fill.trade_id)
            && !self.episode.manager.tracks_trade(&fill.trade_id)
        {
            return Ok(());
        }
        if fill.execution_type.as_deref() == Some("LIQUIDATION")
            || fill.trade_id.is_empty()
            || fill
                .symbol
                .as_ref()
                .is_some_and(|s| s != &tracker.rules.venue_symbol)
        {
            return Err(ExecutionError::new("unsafe QFEX recovery fill"));
        }
        let vid = fill
            .order_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ExecutionError::new("missing QFEX trade order ID"))?;
        let side = parse_wire_side(&fill.side)
            .ok_or_else(|| ExecutionError::new("invalid QFEX trade side"))?;
        let quantity = tracker
            .rules
            .fill_quantity_to_lots(fill.quantity)
            .map_err(ExecutionError::new)?;
        if let Some(cid) = fill.client_order_id.as_deref().filter(|s| !s.is_empty()) {
            let id = if let Some(p) = self.modifications.get(cid) {
                if p.old_venue_order_id == vid {
                    Some(&p.parent_internal_id)
                } else {
                    None
                }
            } else {
                tracker.by_cloid.get(cid)
            };
            if let Some(id) = id {
                if !self.episode.manager.tracks_order(id) {
                    return Err(ExecutionError::new("QFEX trade on untracked order"));
                }
                batch
                    .orders
                    .push((id.clone(), Status::Accepted(vid.to_owned().into())));
                if let Some(ts) = unix_secs_to_ns(fill.timestamp) {
                    self.times.entry(id.clone()).or_insert(ts);
                }
            } else if !self.modifications.contains_key(cid) {
                return Err(ExecutionError::new("unknown QFEX trade client ID"));
            }
        }
        batch.unattributed.push((
            vid.to_owned().into(),
            VenueFact::Trade {
                trade: fill.trade_id.clone(),
                quantity,
                side: Some(side),
            },
        ));
        // A partial IOC can leave the book with zero remaining. Wait for
        // the ledger to authorize expiry from the terminal report.
        fill.remaining_quantity = None;
        self.trades.entry(fill.trade_id.clone()).or_insert(fill);
        Ok(())
    }

    pub(super) fn reconcile(
        &mut self,
        tracker: &mut QfexOrderTracker,
        active: Option<Vec<QfexOrderResponse>>,
        trades: Option<Vec<QfexUserTrade>>,
        frames: Vec<String>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut batch = Snapshot {
            book_empty: active.as_ref().map(Vec::is_empty),
            history_complete: trades.is_some(),
            ..Default::default()
        };
        for row in active.into_iter().flatten() {
            self.report(tracker, &mut batch, row, true)?;
        }
        for row in trades.into_iter().flatten() {
            if row
                .symbol
                .as_ref()
                .is_some_and(|s| s != &tracker.rules.venue_symbol)
            {
                continue;
            }
            self.trade(tracker, &mut batch, (&row).into())?;
        }
        for text in frames {
            let mut msg: serde_json::Value =
                serde_json::from_str(&text).map_err(|e| ExecutionError::new(e.to_string()))?;
            let bad = |e: serde_json::Error| ExecutionError::new(e.to_string());
            if let Some(row) = msg.get_mut("order_response") {
                self.report(
                    tracker,
                    &mut batch,
                    serde_json::from_value(row.take()).map_err(bad)?,
                    false,
                )?;
            } else if let Some(row) = msg.get_mut("fill_response") {
                self.trade(
                    tracker,
                    &mut batch,
                    serde_json::from_value(row.take()).map_err(bad)?,
                )?;
            } else if msg.get("err").is_some()
                || matches!(msg["type"].as_str(), Some("Err" | "error"))
            {
                return Err(ExecutionError::new("QFEX error during reconciliation"));
            }
        }
        let actions = self.episode.reply(Reply::Orders(batch))?;
        // A reduce-only conversion can explain a rejected modify even
        // though its parent is still resting. Translate against that state.
        for (id, ro) in self.reduce_only.drain() {
            if let Some(order) = tracker.orders.get_mut(&id) {
                order.reduce_only = ro;
            } else if let Some(row) = self.replacements.get_mut(&id) {
                row.reduce_only = Some(ro);
            }
        }
        let mut events = Vec::new();
        for action in actions {
            match action {
                Action::Accepted(id, venue) => {
                    if let Some(mut row) = self.replacements.get(&id).cloned() {
                        row.status = "MODIFIED".into();
                        row.order_origin = None;
                        events.extend(tracker.on_order_response(&row, now));
                    } else {
                        let o = tracker
                            .orders
                            .get_mut(&id)
                            .ok_or_else(|| ExecutionError::new("missing QFEX recovery order"))?;
                        tracker
                            .by_venue_id
                            .insert(venue.as_str().to_owned(), id.clone());
                        o.venue_order_id = Some(venue.as_str().to_owned());
                        if !o.acked && !o.terminal {
                            o.acked = true;
                            events.push(stamped_event(
                                self.times.get(&id).copied(),
                                now,
                                OrderEvent::Accepted {
                                    timestamp: now,
                                    internal_order_id: id,
                                    venue_order_id: venue,
                                    transaction_hash: None,
                                },
                            ));
                        }
                    }
                }
                Action::Filled(fill) => {
                    let wire = &self.trades[&fill.trade];
                    if tracker.by_venue_id.get(fill.venue.as_str()) != Some(&fill.order) {
                        return Err(ExecutionError::new("inconsistent QFEX fill attribution"));
                    }
                    events.extend(tracker.on_fill(wire, now)?);
                }
                Action::Expired(id)
                | Action::Cancel(id, CancelOutcome::Accepted)
                | Action::Rejected(id) => {
                    if !self.replaced.contains(&id) {
                        let row = self
                            .terminal
                            .get(&id)
                            .ok_or_else(|| ExecutionError::new("missing QFEX terminal evidence"))?;
                        events.extend(tracker.on_order_response(row, now));
                    }
                }
                Action::Cancel(_, CancelOutcome::PendingFill) => {}
                _ => return Err(ExecutionError::new("unexpected QFEX ledger action")),
            }
        }
        // A closure already published before the disconnect has no
        // second action. Retain its resolved total in the live tracker.
        for id in self.terminal.keys() {
            if let Some(order) = tracker.orders.get_mut(id)
                && order.missing_final_size
                && let Some(total) = self
                    .episode
                    .manager
                    .fill_progress(id)
                    .and_then(|fills| fills.total())
            {
                order.reported_lots = total;
                order.missing_final_size = false;
            }
        }
        Ok(events)
    }

    pub(super) fn drain(
        &mut self,
        tracker: &mut QfexOrderTracker,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        for action in self.episode.reply(Reply::Drained)? {
            let Action::Cancel(id, CancelOutcome::Retryable) = action else {
                return Err(ExecutionError::new("unexpected QFEX drain action"));
            };
            let order = tracker
                .orders
                .get_mut(&id)
                .ok_or_else(|| ExecutionError::new("missing QFEX cancel target"))?;
            order.cancel_requested = false;
            events.push(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: id,
                reason: RejectReason::NotSent("order still open after reconnect".into()),
                transaction_hash: None,
            }));
        }
        Ok(events)
    }
}
