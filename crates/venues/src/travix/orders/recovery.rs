//! Translate Travix evidence into ledger observations. Keep wire records for
//! fees and timestamps, and publish only the actions from a validated batch.
use super::*;
use crate::recovery::{
    Action, CancelOutcome, Fill, Order, OrderEnd, OrderState, Reply, Snapshot, Status, VenueFact,
    driver::{RecoveryDriver, size, units},
};
use tokio::time::Instant;

pub(in crate::travix) struct Recovery {
    pub(in crate::travix) episode: RecoveryDriver,
    step: f64,
    reports: Vec<(InternalOrderId, Status)>,
    history: Vec<WsOrderUpdate>,
    unbound: Vec<(VenueOrderId, VenueFact)>,
    pending_trades: HashMap<String, UserTradeRecord>,
    terminal_times: HashMap<String, u64>,
    timestamps: HashMap<InternalOrderId, u64>,
}

// Keep validation independent of whether the client ID arrived first.
fn report_quantity(
    update: &WsOrderUpdate,
    status: Option<OrderStatusCode>,
    step: f64,
) -> Result<Option<u64>, &'static str> {
    let cumulative = update
        .filled_qty()
        .map_err(|_| "invalid Travix quantity")?
        .map(|qty| size(qty, step).map_err(|_| "off-grid Travix cumulative size"))
        .transpose()?;
    if status == Some(OrderStatusCode::Partial)
        && cumulative.is_none_or(|qty| qty == 0)
    {
        return Err("Travix partial report missing cumulative size");
    }
    Ok(cumulative)
}

impl Recovery {
    pub(in crate::travix) fn start(
        orders: &TravixOrders,
        deadline: Instant,
    ) -> Result<Self, ExecutionError> {
        let step = orders.units.quantity_step.value();
        let mut seeds = Vec::new();
        for order in orders.active.values().chain(
            orders
                .settled_orders
                .values()
                .filter(|o| o.needs_accounting()),
        ) {
            let state = if order.closed || order.accepted {
                let venue = order
                    .venue_order_id
                    .clone()
                    .ok_or_else(|| ExecutionError::new("missing Travix venue ID"))?
                    .into();
                if order.closed {
                    OrderState::Closed {
                        venue,
                        published: !orders.active.contains_key(&order.internal_order_id),
                    }
                } else {
                    OrderState::Accepted(venue)
                }
            } else {
                OrderState::Uncertain
            };
            seeds.push(Order {
                id: order.internal_order_id.clone(),
                side: order.side,
                quantity: size(order.quantity, step)?,
                fills: order.fills,
                state,
                cancel_pending: order.cancel_requested,
                key: 0,
                ioc: order.ioc,
            });
        }
        let mut episode = RecoveryDriver::keep(
            "Travix",
            units(orders.expected_position, step)?,
            seeds,
            deadline,
            false,
        )?;
        // The settlement budget starts with the first authenticated socket.
        episode.reply(Reply::Connected)?;
        Ok(Self {
            episode,
            step,
            reports: Vec::new(),
            history: Vec::new(),
            unbound: Vec::new(),
            terminal_times: HashMap::new(),
            pending_trades: HashMap::new(),
            timestamps: HashMap::new(),
        })
    }

    // Remember identity even if a later HTTP read fails. Only the returned
    // snapshot can establish that an order is currently resting.
    pub(in crate::travix) fn open(
        &mut self,
        orders: &mut TravixOrders,
        open: &[OpenOrderRecord],
        updates: &[WsOrderUpdate],
    ) -> Result<Snapshot, ExecutionError> {
        self.index_reports(orders, updates)?;
        let mut snapshot = Snapshot {
            book_empty: Some(open.is_empty()),
            ..Default::default()
        };
        for row in open {
            let venue = row.order_id_str();
            if (!row.pair_name.is_empty()
                && !row.pair_name.eq_ignore_ascii_case(&orders.venue_symbol))
                || row
                    .contract_pair_id
                    .is_some_and(|pid| pid != orders.pair_id)
            {
                return Err(ExecutionError::new(
                    "unexpected Travix market in open orders",
                ));
            }
            let order = orders
                .bind(&venue, row.client_order_id.as_deref())?
                .ok_or_else(|| {
                    ExecutionError::new(format!(
                        "Travix recovery found unmanaged open order {venue}"
                    ))
                })?;
            let id = order.internal_order_id.clone();
            if let Some(raw) = &row.filled_quantity {
                let qty = size(parse_quantity(raw)?, self.step)?;
                order
                    .fills
                    .observe(size(order.quantity, self.step)?, qty, false)
                    .map_err(ExecutionError::new)?;
            }
            if !self.episode.manager.tracks_order(&id) {
                snapshot.book_empty = None;
                continue;
            }
            self.reports
                .push((id.clone(), Status::Reported(order.fills.reported())));
            self.reports
                .push((id.clone(), Status::Accepted(venue.clone().into())));
            snapshot.orders.push((id, Status::Open(venue.into())));
        }
        Ok(snapshot)
    }

    // Bind identities before checking exposure. A buffered report may be
    // the only link between a client-less open row and a lost submit.
    fn index_reports(
        &self,
        orders: &mut TravixOrders,
        updates: &[WsOrderUpdate],
    ) -> Result<(), ExecutionError> {
        for row in self.history.iter().chain(updates) {
            if orders.matches_market(row) && row.client_order_id.is_some() {
                orders.bind(&row.order_id_str(), row.client_order_id.as_deref())?;
            }
        }
        Ok(())
    }

    pub(in crate::travix) fn needs_history(
        &self,
        open: &[OpenOrderRecord],
        orders: &TravixOrders,
    ) -> bool {
        if !self.pending_trades.is_empty() {
            return true;
        }
        let resting: HashSet<_> = open.iter().map(OpenOrderRecord::order_id_str).collect();
        orders.active.values().any(|order| {
            self.episode
                .manager
                .fill_progress(&order.internal_order_id)
                .is_none_or(|fills| fills.total().is_none())
                && order
                    .venue_order_id
                    .as_ref()
                    .is_none_or(|id| !resting.contains(id))
        }) || orders
            .settled_orders
            .values()
            .any(|order| order.closed && order.fills.total().is_none())
    }

    pub(in crate::travix) fn remember_history(&mut self, rows: Vec<WsOrderUpdate>) {
        self.history.extend(rows);
    }

    pub(in crate::travix) fn report(
        &mut self,
        orders: &mut TravixOrders,
        update: &WsOrderUpdate,
        history: bool,
    ) -> Result<(), ExecutionError> {
        if !orders.matches_market(update) {
            return Ok(());
        }
        let venue = update.order_id_str();
        let status = update.normalized_status();
        let Some(order) = orders.bind(&venue, update.client_order_id.as_deref())? else {
            if !venue.is_empty()
                && update.client_order_id.as_deref().is_none_or(str::is_empty)
                && orders.active.values().any(|o| o.venue_order_id.is_none())
            {
                let cumulative = report_quantity(update, status, self.step);
                let end = match status {
                    Some(OrderStatusCode::Filled) => Some(OrderEnd::Filled),
                    Some(OrderStatusCode::Canceled) => Some(OrderEnd::Canceled),
                    _ => None,
                };
                if end.is_some()
                    && let Some(ts) = update.updated_at_ms().or_else(|| update.created_at_ms())
                {
                    self.terminal_times.insert(venue.clone(), ts);
                }
                if end.is_some() || cumulative != Ok(None) {
                    self.unbound.push((
                        venue.into(),
                        VenueFact::Report {
                            cumulative,
                            end,
                            history,
                        },
                    ));
                }
                return Ok(());
            }
            if !history
                && matches!(
                    status,
                    Some(OrderStatusCode::Filled | OrderStatusCode::Partial)
                )
            {
                return Err(ExecutionError::new("Travix reported fill on unknown order"));
            }
            return Ok(());
        };
        let id = order.internal_order_id.clone();
        // Fill evidence also constrains previously settled session orders
        // and reports whose status cannot be translated into a ledger action.
        report_quantity(update, status, self.step).map_err(ExecutionError::new)?;
        order.observe_fills(update, self.step)?;
        if !self.episode.manager.tracks_order(&id) {
            return Ok(());
        }
        self.reports
            .push((id.clone(), Status::Reported(order.fills.reported())));
        let Some(status) = status else { return Ok(()) };
        let status = match status {
            OrderStatusCode::Pending | OrderStatusCode::Partial => Status::Accepted(venue.into()),
            OrderStatusCode::Filled | OrderStatusCode::Canceled => {
                Status::Closed(venue.into(), order.fills.total())
            }
        };
        if let Some(ts) = update.updated_at_ms().or_else(|| update.created_at_ms()) {
            if matches!(status, Status::Closed(..)) {
                self.timestamps.insert(id.clone(), ts);
            } else {
                self.timestamps.entry(id.clone()).or_insert(ts);
            }
        }
        self.reports.push((id, status));
        Ok(())
    }

    pub(in crate::travix) fn reconcile(
        &mut self,
        orders: &mut TravixOrders,
        mut snapshot: Snapshot,
        trades: &[UserTradeRecord],
        updates: &mut Vec<WsOrderUpdate>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        // A trade may be the only link between a buffered report and an
        // uncertain submission. Resolve those IDs before interpreting status.
        let trades = orders.sorted_trades(trades);
        for trade in &trades {
            if !orders.seen_trade_ids.contains(&trade.trade_id_str())
                && trade.client_order_id.is_some()
            {
                orders.bind(&trade.order_id_str(), trade.client_order_id.as_deref())?;
            }
        }
        self.index_reports(orders, updates)?;
        // Only a placement without a venue ID can explain a client-less
        // observation. Keep that evidence across retries, even if it rolls
        // off the next page. The shared ledger can commit the rest now.
        let awaiting_id = orders.active.values().any(|o| o.venue_order_id.is_none());
        for row in std::mem::take(&mut self.history) {
            self.report(orders, &row, true)?;
        }
        for update in updates.drain(..) {
            self.report(orders, &update, false)?;
        }
        // Even a report with an unknown status can identify an execution.
        // Forward links learned before this batch, including interrupted reads.
        snapshot
            .bindings
            .extend(orders.active.values().filter_map(|order| {
                let venue = order.venue_order_id.as_ref()?;
                (!order.accepted).then(|| (order.internal_order_id.clone(), venue.clone().into()))
            }));
        snapshot.unattributed.append(&mut self.unbound);
        snapshot.orders.append(&mut self.reports);
        let mut wire = HashMap::new();
        for trade in trades {
            let key = trade.trade_id_str();
            let seen = orders.seen_trade_ids.contains(&key);
            if seen && !self.episode.manager.tracks_trade(&key) {
                continue;
            }
            let venue = trade.order_id_str();
            let qty = size(parse_quantity(&trade.quantity)?, self.step)?;
            if key.is_empty() || venue.is_empty() || qty == 0 {
                return Err(ExecutionError::new("invalid Travix trade identity or size"));
            }
            snapshot
                .trade_order
                .insert(key.clone(), trade.created_at_ms().unwrap_or(0));
            let Some(order) = orders.bind(&venue, trade.client_order_id.as_deref())? else {
                if awaiting_id && trade.client_order_id.as_deref().is_none_or(str::is_empty) {
                    snapshot.unattributed.push((
                        venue.into(),
                        VenueFact::Trade {
                            side: None,
                            trade: key.clone(),
                            quantity: qty,
                        },
                    ));
                    self.pending_trades
                        .entry(key)
                        .or_insert_with(|| trade.clone());
                    continue;
                }
                return Err(ExecutionError::new(format!(
                    "Travix fill {key} belongs to unknown order {venue}"
                )));
            };
            let id = order.internal_order_id.clone();
            snapshot.fills.push(Fill {
                order: id.clone(),
                trade: key.clone(),
                venue: venue.into(),
                quantity: qty,
            });
            if !seen {
                wire.entry(key).or_insert(trade);
            }
        }
        snapshot.history_complete = true;
        let actions = self.episode.reply(Reply::Orders(snapshot))?;
        for (key, trade) in &self.pending_trades {
            wire.entry(key.clone()).or_insert(trade);
        }
        let events = self.publish(orders, actions, wire, now)?;
        self.pending_trades
            .retain(|key, _| !orders.seen_trade_ids.contains(key));
        Ok(events)
    }

    pub(in crate::travix) fn position(&mut self, value: f64) -> Result<(), ExecutionError> {
        self.episode
            .reply(Reply::Position(units(value, self.step)?))?;
        Ok(())
    }

    pub(in crate::travix) fn drain(
        &mut self,
        orders: &mut TravixOrders,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let actions = self.episode.reply(Reply::Drained)?;
        self.publish(orders, actions, HashMap::new(), now)
    }

    fn publish(
        &self,
        orders: &mut TravixOrders,
        actions: Vec<Action>,
        wire: HashMap<String, &UserTradeRecord>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        let mut actions = actions.into_iter().peekable();
        while let Some(action) = actions.next() {
            let id = match &action {
                Action::Filled(fill) => {
                    let trade = wire
                        .get(&fill.trade)
                        .ok_or_else(|| ExecutionError::new("missing Travix trade"))?;
                    events.extend(orders.apply_trades(std::slice::from_ref(*trade), now)?);
                    continue;
                }
                Action::Accepted(id, _) | Action::Expired(id) | Action::Cancel(id, _) => id.clone(),
                _ => {
                    return Err(ExecutionError::new(format!(
                        "unexpected Travix action: {action:?}"
                    )));
                }
            };
            let inferred = match (&action, actions.peek()) {
                (Action::Accepted(..), Some(Action::Filled(fill))) if fill.order == id => {
                    wire.get(&fill.trade).and_then(|t| t.created_at_ms())
                }
                _ => None,
            };
            let terminal = if matches!(
                action,
                Action::Expired(_) | Action::Cancel(_, CancelOutcome::Accepted)
            ) {
                orders.active.get(&id).and_then(|order| {
                    order.terminal_time_ms.or_else(|| {
                        self.terminal_times
                            .get(order.venue_order_id.as_ref()?)
                            .copied()
                    })
                })
            } else {
                None
            };
            let stamp = Stamp::from_ms(
                terminal
                    .or(inferred)
                    .or_else(|| self.timestamps.get(&id).copied()),
                now,
            );
            let timestamp = stamp.timestamp();
            let transaction_hash = None;
            let event = match action {
                Action::Accepted(internal_order_id, venue_order_id) => {
                    orders
                        .active
                        .get_mut(&id)
                        .ok_or_else(|| ExecutionError::new("missing Travix acceptance"))?
                        .accepted = true;
                    OrderEvent::Accepted {
                        timestamp,
                        internal_order_id,
                        venue_order_id,
                        transaction_hash,
                    }
                }
                Action::Cancel(
                    _,
                    outcome @ (CancelOutcome::Retryable | CancelOutcome::PendingFill),
                ) => {
                    let reason = if outcome == CancelOutcome::PendingFill {
                        RejectReason::OrderAlreadyFilled
                    } else {
                        RejectReason::NotSent("order still open after reconnect".into())
                    };
                    events.extend(orders.on_cancel_reject(&id, reason, now));
                    continue;
                }
                Action::Expired(_) | Action::Cancel(_, CancelOutcome::Accepted) => {
                    if let Some(order) = orders.active.get_mut(&id) {
                        // Include any terminal history the ledger linked after
                        // the adapter first received the report.
                        order.fills = self
                            .episode
                            .manager
                            .fill_progress(&id)
                            .ok_or_else(|| ExecutionError::new("missing Travix close"))?;
                        order.closed = true;
                    }
                    orders.remove_order(&id);
                    if matches!(action, Action::Expired(_)) {
                        OrderEvent::Expired {
                            timestamp,
                            internal_order_id: id,
                            transaction_hash,
                        }
                    } else {
                        OrderEvent::CancelAccepted {
                            timestamp,
                            internal_order_id: id,
                            transaction_hash,
                        }
                    }
                }
                _ => unreachable!(),
            };
            events.push(stamp.event(event));
        }
        Ok(events)
    }
}
