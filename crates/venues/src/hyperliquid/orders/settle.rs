//! Settling open orders after a lost connection, when their replies, updates,
//! and fills may never arrive: the order state's side of recovery.

use super::{CancelState, Cloid, HyperliquidOrders, fatal};
use crate::recovery::FillProgress;
use crate::worker::VenueEvent;
use monte_core::{Side, Timestamp};
use monte_execution::{ExecutionError, FillLiquidity, GroupFill, OrderEvent, RejectReason};
use serde_json::Value;

#[derive(PartialEq)]
struct RecoveredTrade {
    oid: u64,
    tid: u64,
    lots: u64,
    timestamp: Timestamp,
    fill: GroupFill,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TerminalSize {
    pub(super) quantity: u64,
    pub(super) executed: u64,
}

#[derive(PartialEq)]
struct TerminalGroup {
    // Exact terminal quantities, even when no individual owner is known.
    orders: std::collections::BTreeMap<u64, TerminalSize>,
    trades: Vec<RecoveredTrade>,
}

/// Only ambiguous modifications are staged. No guessed order bindings,
/// inventory changes, or deduplication entries until account confirmation.
#[derive(PartialEq)]
pub(crate) struct GroupPlan {
    groups: Vec<(Cloid, Vec<Cloid>, TerminalGroup)>,
    trades: Vec<RecoveredTrade>,
    tids: std::collections::HashMap<u64, u64>,
}

impl GroupPlan {
    pub(crate) fn members<'a>(
        &'a self,
        orders: &'a HyperliquidOrders,
    ) -> impl Iterator<Item = &'a monte_core::InternalOrderId> {
        self.groups
            .iter()
            .flat_map(|(_, keys, _)| keys)
            .map(|key| &orders.orders[key].core.id)
    }

    pub(super) fn covers(&self, key: Cloid) -> bool {
        self.groups.iter().any(|(_, keys, _)| keys.contains(&key))
    }

    pub(super) fn terminal(&self, oid: u64) -> Option<TerminalSize> {
        self.groups
            .iter()
            .find_map(|(_, _, group)| group.orders.get(&oid).copied())
    }

    pub(crate) fn confirmed_by(&self, coin: &str, fills: &[Value]) -> bool {
        let mut missing = self.tids.clone();
        for fill in fills {
            if let Some(tid) = fill["tid"].as_u64()
                && let Some(&oid) = missing.get(&tid)
                && fill["coin"] == coin
                && fill["oid"] == oid
            {
                missing.remove(&tid);
            }
        }
        missing.is_empty()
    }

    pub(super) fn covers_parked_fills(&self, orders: &HyperliquidOrders) -> bool {
        orders.parked_fills.iter().all(|fill| {
            fill["tid"]
                .as_u64()
                .and_then(|tid| self.tids.get(&tid))
                .is_some_and(|oid| fill["oid"] == *oid)
        })
    }

    pub(crate) fn projected_position(&self, orders: &HyperliquidOrders) -> Option<i128> {
        let covered: usize = self.groups.iter().map(|(_, keys, _)| keys.len()).sum();
        if covered != orders.orders.len()
            || orders.unexpected_oids().next().is_some()
            || !self.covers_parked_fills(orders)
        {
            return None;
        }
        Some(
            self.trades
                .iter()
                .fold(orders.position, |position, trade| match trade.fill.side {
                    Side::Buy => position + i128::from(trade.lots),
                    Side::Sell => position - i128::from(trade.lots),
                }),
        )
    }
}

impl HyperliquidOrders {
    /// The connection is gone: what was queued never went out, and no reply
    /// to a post sent on it will come. Placements still queued, including the
    /// new orders of queued modifies, are rejected;
    /// queued cancels are left to recovery's cancel-all, which ends their
    /// orders as cancelled. Orders whose placement was sent stay open until
    /// the venue says what became of them.
    pub(crate) fn lose_connection(&mut self, now: Timestamp) -> Vec<OrderEvent> {
        self.recovery_book
            .begin(self.oldest_open_ms().unwrap_or(now / 1_000_000));
        self.capture_lost_requests();
        for order in self.orders.values_mut() {
            // Recovery cancels the whole group. Never restore a survivor.
            order.replacing = false;
        }
        for target in std::mem::take(&mut self.queued_cancels) {
            if let Some(order) = self.orders.get_mut(&target.key) {
                order.cancel = CancelState::Sent;
            }
        }
        self.reject_unsent(now)
    }

    /// Include posts removed from the queues for signing but never written.
    /// For a modify only its child is unsent. The parent still needs a cancel.
    pub(crate) fn reject_unsent(&mut self, now: Timestamp) -> Vec<OrderEvent> {
        self.queued_places.clear();
        self.queued_modifies.clear();
        let mut unsent: Vec<_> = self
            .orders
            .iter()
            .filter_map(|(&key, order)| (!order.placement_sent).then_some(key))
            .collect();
        unsent.sort_unstable();
        unsent
            .into_iter()
            .map(|key| OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: self.remove(key).core.id,
                reason: RejectReason::NotSent(
                    "Hyperliquid session ended before the order was sent".to_owned(),
                ),
                transaction_hash: None,
            })
            .collect()
    }

    /// Websocket posts cancelling every open order by cloid, chunked to at most
    /// [`super::MAX_BATCH_SIZE`] cancels per signed action, with each post's
    /// ID and cancel count. Empty when nothing is open. Its caller reads each reply. Each order
    /// still ends by its own update: cancelled as requested if the strategy
    /// asked, expired if not.
    pub(crate) fn cancel_all_posts(
        &mut self,
        now: Timestamp,
    ) -> Result<Vec<(u64, String, usize)>, String> {
        let mut seen = std::collections::HashSet::new();
        let mut cloids = self.open_orders();
        cloids.retain(|key| seen.insert(self.orders[key].wire_cloid));
        let mut posts = Vec::new();
        for chunk in cloids.chunks(super::MAX_BATCH_SIZE) {
            let action = self.cancel_action(chunk.iter().map(|key| self.orders[key].wire_cloid));
            let id = self.next_post_id;
            posts.push((id, self.post(action, None, now)?.text, chunk.len()));
        }
        Ok(posts)
    }

    /// Every open order, oldest first.
    pub(crate) fn open_orders(&self) -> Vec<Cloid> {
        let mut cloids: Vec<Cloid> = self.orders.keys().copied().collect();
        cloids.sort_unstable();
        cloids
    }

    /// A cloid lookup only returns one order. Query known incarnations by
    /// oid, and recover modifies whose post replies were lost from history.
    pub(crate) fn status_queries(&self) -> (Vec<Value>, bool) {
        let mut history = false;
        let mut queries = Vec::new();
        for key in self.open_orders() {
            let order = &self.orders[&key];
            if !self.groups.contains_key(&order.wire_cloid) {
                queries.push(Value::String(super::cloid_text(order.wire_cloid)));
            } else if let Some(oid) = order.oid {
                queries.push(Value::from(oid));
            } else {
                history = true;
            }
        }
        queries.extend(self.unexpected_oids().map(Value::from));
        // A REST-only order may be blocking a noop. Waiting for a complete
        // position projection before querying it would also wait for that noop.
        if !self.pending_invalidations.is_empty() || !self.confirmed_invalidations.is_empty() {
            queries.extend(
                self.sweep_oids()
                    .filter(|&oid| self.recovery_book.observed(oid))
                    .map(Value::from),
            );
        }
        (queries, history)
    }

    #[cfg(test)]
    pub(crate) fn settle_history(
        &mut self,
        history: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        let plan = self.stage_history(history, now, &mut events)?;
        events.extend(self.commit_groups(plan, now));
        Ok(events)
    }

    pub(crate) fn stage_history(
        &mut self,
        history: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<GroupPlan, ExecutionError> {
        // History can contain both an open and a terminal row for one oid.
        // Prefer its terminal row regardless of the response order.
        let mut rows = std::collections::BTreeMap::new();
        let mut opens = std::collections::HashMap::new();
        for update in history
            .as_array()
            .ok_or_else(|| fatal("invalid Hyperliquid order history".to_owned()))?
        {
            let row = &update["order"];
            let Some(wire) = row["cloid"].as_str().and_then(super::parse_cloid) else {
                continue;
            };
            let Some(group) = self.groups.get(&wire) else {
                continue;
            };
            let Some(oid) = row["oid"].as_u64() else {
                continue;
            };
            if self.oids.contains_key(&oid) || group.retired.contains(&oid) {
                continue;
            }
            if update["status"] == "open" {
                opens.insert(oid, update);
                rows.entry(oid).or_insert((wire, update));
            } else if let Some((_, previous)) = rows.insert(oid, (wire, update))
                && previous["status"] != "open"
                && (previous["status"] != update["status"] || previous["order"] != update["order"])
            {
                return Err(fatal(format!(
                    "conflicting Hyperliquid terminal history for oid {oid}"
                )));
            }
        }
        // Validate the entire mapping before emitting accepts or applying
        // parked fills. History order cannot identify which request ran first.
        let mut matches = Vec::new();
        // The same wire cloid, price and original size always select the
        // same set of pending requests. Count distinct oids for that set.
        let mut duplicates = std::collections::BTreeMap::<Vec<Cloid>, Vec<(u64, &Value)>>::new();
        let mut claimed = std::collections::HashSet::new();
        for (oid, (wire, update)) in rows {
            let group = &self.groups[&wire];
            let row = &update["order"];
            let price = row["limitPx"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .and_then(|p| self.units.price(p).ok());
            let size = row["origSz"]
                .as_str()
                .and_then(|s| self.units.reported_quantity(s).ok());
            let (Some(price), Some(size)) = (price, size) else {
                continue;
            };
            let status = update["status"].as_str().unwrap_or_default();
            // A refusal already handled by its post must not claim an
            // identical unanswered request. At the tracking limit we can
            // still recover successful orders, but cannot trust refusals.
            if (status == "rejected" || status.ends_with("Rejected"))
                && (group.rejected_without_oid.len() >= super::HISTORY_LIMIT
                    || group.rejected_without_oid.contains(&(price.clone(), size)))
            {
                continue;
            }
            let mut candidates = group.members.iter().copied().filter(|key| {
                let order = &self.orders[key];
                order.placing && order.price == price && order.core.quantity == size
            });
            let Some(key) = candidates.next() else {
                continue;
            };
            if let Some(second) = candidates.next() {
                let mut keys = vec![key, second];
                keys.extend(candidates);
                duplicates.entry(keys).or_default().push((oid, update));
                continue;
            }
            if !claimed.insert(key) {
                return Err(fatal(format!(
                    "ambiguous Hyperliquid modify history for oid {oid}: cannot identify the internal order"
                )));
            }
            matches.push((wire, oid, key, update));
        }
        let mut terminal_groups = Vec::new();
        for (keys, updates) in duplicates {
            if let Some(group) = self.terminal_group(&keys, &updates)? {
                terminal_groups.push((self.orders[&keys[0]].wire_cloid, keys, group));
            }
        }
        // Validate all groups before changing inventory. One trade ID
        // cannot belong to two orders, even across distinct price groups.
        let mut trades = Vec::new();
        let mut tids = std::collections::HashMap::new();
        for (_, _, group) in &mut terminal_groups {
            for trade in group.trades.drain(..) {
                if tids.insert(trade.tid, trade.oid).is_some()
                    || self.seen_fills.contains(&trade.tid)
                {
                    return Err(fatal(format!("conflicting Hyperliquid tid {}", trade.tid)));
                }
                trades.push(trade);
            }
        }
        for fill in &self.parked_fills {
            if let Some(tid) = fill["tid"].as_u64()
                && let Some(oid) = tids.get(&tid)
                && fill["oid"] != *oid
            {
                return Err(fatal(format!("conflicting Hyperliquid tid {tid}")));
            }
        }
        for (wire, oid, key, update) in matches {
            self.oids.insert(oid, key);
            self.recovery_book.tracked(oid);
            self.orders.get_mut(&key).unwrap().oid = Some(oid);
            self.changed_groups.insert(wire);
            // A terminal row settles the order, but only the open row
            // times acceptance. Preserve it before releasing parked fills.
            if update["status"] != "open"
                && let Some(open) = opens.remove(&oid)
            {
                self.groups
                    .get_mut(&wire)
                    .unwrap()
                    .waiting
                    .push(open.clone());
            }
            self.on_order_update(update, now, events)?;
        }
        // History can still show an order open after the socket reported
        // its cancellation. Replay buffered updates now that the oids bind.
        self.reconcile_modifies(now, events)?;
        // An unmatched socket open must survive removal of the last
        // group member, even when the REST openOrders snapshot lags.
        for (wire, group) in &mut self.groups {
            let resolved = terminal_groups.iter().filter(|(w, _, _)| w == wire);
            let covered: usize = resolved.clone().map(|(_, keys, _)| keys.len()).sum();
            if covered != group.members.len() {
                continue;
            }
            let known: std::collections::HashSet<_> = resolved
                .flat_map(|(_, _, g)| g.orders.keys().copied())
                .collect();
            for update in &group.waiting {
                if update["status"] == "open"
                    && let Some(oid) = update["order"]["oid"].as_u64()
                    && !known.contains(&oid)
                    && !group.retired.contains(&oid)
                {
                    self.recovery_book.observe_untracked(oid);
                }
            }
            group.waiting.retain(|u| {
                !u["order"]["oid"]
                    .as_u64()
                    .is_some_and(|oid| self.recovery_book.untracked(oid))
            });
        }
        trades.sort_by_key(|trade| (trade.timestamp, trade.tid));
        Ok(GroupPlan {
            groups: terminal_groups,
            trades,
            tids,
        })
    }

    /// This step is infallible. All status parsing, fill validation and
    /// account checks precede the first change to group accounting.
    pub(crate) fn commit_groups(&mut self, plan: GroupPlan, now: Timestamp) -> Vec<VenueEvent> {
        let GroupPlan {
            groups,
            trades,
            tids,
        } = plan;
        let mut events = vec![];

        for trade in trades {
            self.position += match trade.fill.side {
                Side::Buy => i128::from(trade.lots),
                Side::Sell => -i128::from(trade.lots),
            };
            self.seen_fills.insert(trade.tid);
            events.push(VenueEvent::venue(trade.fill.into_event(trade.timestamp)));
        }
        self.parked_fills
            .retain(|f| !f["tid"].as_u64().is_some_and(|tid| tids.contains_key(&tid)));
        for (wire, keys, terminal) in groups {
            let group = self.groups.get_mut(&wire).unwrap();
            eprintln!(
                "Hyperliquid recovered terminal orders {:?} for cloid {} without individual attribution",
                terminal.orders.keys(),
                super::cloid_text(wire)
            );
            let mut fully_filled = false;
            for (oid, size) in terminal.orders {
                group.retire_oid(oid);
                self.recovery_book.close(oid, size);
                fully_filled |= size.executed == size.quantity;
            }
            // Trades were accounted for on the group. Each individual
            // request releases its reservation without claiming any fill.
            for key in keys {
                let order = self.remove(key);
                let internal_order_id = order.core.id;
                events.push(VenueEvent::local(
                    if !fully_filled && order.cancel != CancelState::None {
                        OrderEvent::CancelAccepted {
                            timestamp: now,
                            internal_order_id,
                            transaction_hash: None,
                        }
                    } else {
                        OrderEvent::Expired {
                            timestamp: now,
                            internal_order_id,
                            transaction_hash: None,
                        }
                    },
                ));
            }
        }
        events
    }

    /// A missing reply can still land. Require a distinct terminal oid per
    /// request and match fill totals separately for each oid. Socket and
    /// REST trades are compared together before a trade ID is consumed.
    fn terminal_group(
        &self,
        keys: &[Cloid],
        updates: &[(u64, &Value)],
    ) -> Result<Option<TerminalGroup>, ExecutionError> {
        let first = &self.orders[&keys[0]];
        let wire = first.wire_cloid;
        let conflict = || {
            fatal(format!(
                "ambiguous Hyperliquid modify history for cloid {}: inconsistent order or fills",
                super::cloid_text(wire)
            ))
        };
        if updates.len() > keys.len()
            || keys
                .iter()
                .any(|k| self.orders[k].core.side != first.core.side)
        {
            return Err(conflict());
        }
        let side = match first.core.side {
            Side::Buy => "B",
            Side::Sell => "A",
        };
        let lots = |value: &Value| {
            value
                .as_str()
                .and_then(|s| self.units.reported_quantity(s).ok())
                .ok_or_else(conflict)
        };
        let mut group = TerminalGroup {
            orders: Default::default(),
            trades: Vec::new(),
        };
        for &(oid, update) in updates {
            let row = &update["order"];
            let remaining = lots(&row["sz"])?;
            if row["coin"] != self.units.coin
                || row["side"] != side
                || remaining > first.core.quantity
                || (remaining == 0) != (update["status"] == "filled")
                || !matches!(
                    update["status"].as_str(),
                    Some("open" | "canceled" | "scheduledCancel" | "filled")
                )
            {
                return Err(conflict());
            }
            if update["status"] == "open" {
                continue;
            }
            for other in &self.groups[&wire].waiting {
                let order = &other["order"];
                if order["oid"] != oid || other["status"] == "open" {
                    continue;
                }
                if other["status"] != update["status"]
                    || order["coin"] != self.units.coin
                    || order["side"] != side
                    || lots(&order["origSz"])? != first.core.quantity
                    || lots(&order["sz"])? != remaining
                {
                    return Err(conflict());
                }
            }
            let mut progress = FillProgress::default();
            progress
                .observe(first.core.quantity, first.core.quantity - remaining, true)
                .map_err(|_| conflict())?;
            let mut distinct = std::collections::BTreeMap::new();
            for fill in self.parked_fills.iter().filter(|f| f["oid"] == oid) {
                let tid = fill["tid"].as_u64().ok_or_else(conflict)?;
                let size = lots(&fill["sz"])?;
                let decimal = |field: &str| super::decimal_opt(fill[field].as_str(), field, fill);
                let price = decimal("px")?;
                let limit = first.price.parse::<f64>().map_err(|_| conflict())?;
                if fill["coin"] != self.units.coin
                    || fill["side"] != side
                    || size == 0
                    || price <= 0.0
                    || (first.core.side == Side::Buy && price > limit)
                    || (first.core.side == Side::Sell && price < limit)
                {
                    return Err(conflict());
                }
                let timestamp = fill["time"]
                    .as_u64()
                    .filter(|t| *t > 0)
                    .and_then(|ms| ms.checked_mul(1_000_000))
                    .ok_or_else(conflict)?;
                let trade = GroupFill {
                    candidates: keys
                        .iter()
                        .map(|k| self.orders[k].core.id.clone())
                        .collect(),
                    venue_order_id: oid.to_string().into(),
                    fill_id: tid.to_string(),
                    liquidity: match fill["crossed"].as_bool() {
                        Some(true) => FillLiquidity::Aggressive,
                        Some(false) => FillLiquidity::Passive,
                        None => FillLiquidity::Unknown,
                    },
                    side: first.core.side,
                    price,
                    quantity: decimal("sz")?,
                    fee_quote: decimal("fee")?,
                    transaction_hash: None,
                };
                let recovered = RecoveredTrade {
                    oid,
                    tid,
                    lots: size,
                    timestamp,
                    fill: trade,
                };
                if let Some(previous) = distinct.get(&tid) {
                    if *previous != recovered {
                        return Err(conflict());
                    }
                    continue;
                }
                distinct.insert(tid, recovered);
                progress
                    .execute(first.core.quantity, size)
                    .map_err(|_| conflict())?;
            }
            group.trades.extend(distinct.into_values());
            if !progress.missing() {
                group.orders.insert(
                    oid,
                    TerminalSize {
                        quantity: first.core.quantity,
                        executed: progress.executed(),
                    },
                );
            }
        }
        Ok((group.orders.len() == keys.len()).then_some(group))
    }

    /// When the oldest open order was submitted: no fill for an open order
    /// can be older.
    pub(crate) fn oldest_open_ms(&self) -> Option<u64> {
        self.orders.values().map(|order| order.submitted_ms).min()
    }

    /// Count fills from the fill history. Ones already counted are skipped.
    pub(crate) fn apply_fills(
        &mut self,
        fills: &[Value],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        for fill in fills {
            self.apply_fill(fill, now, &mut events)?;
        }
        Ok(events)
    }

    /// Apply an `orderStatus` reply for an open order: it accepts or ends the
    /// order as an update would. `unknownOid` says nothing yet.
    pub(crate) fn settle(
        &mut self,
        reply: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        match reply["status"].as_str() {
            // A numeric lookup can repeat the sweep's open observation
            // without a client ID. Preserve the modify group's chance to
            // claim it through history instead of marking it untracked.
            Some("order")
                if reply["order"]["status"] == "open"
                    && reply["order"]["order"]["cloid"].is_null()
                    && reply["order"]["order"]["oid"]
                        .as_u64()
                        .is_some_and(|oid| self.recovery_book.observed(oid)) => {}
            Some("order") => self.on_order_update(&reply["order"], now, &mut events)?,
            Some("unknownOid") => {}
            _ => {
                return Err(fatal(format!(
                    "Hyperliquid orderStatus reply not understood: {reply}"
                )));
            }
        }
        Ok(events)
    }

    /// A sent placement or modify can still arrive. A terminal update
    /// waiting for its last fill also needs reconciliation before restart.
    pub(crate) fn has_unresolved_transmission(&self) -> bool {
        self.orders.values().any(|order| {
            order.placement_sent && (order.core.venue().is_none() || order.ending.is_some())
        })
    }

    /// A shared wire cloid can represent several unanswered modifies.
    /// Keep every internal ID and any known venue ID for reconciliation.
    pub(crate) fn unsettled_orders(&self) -> String {
        self.open_orders()
            .into_iter()
            .filter(|key| self.orders[key].placement_sent)
            .map(|key| {
                let order = &self.orders[&key];
                format!(
                    "{} (cloid {}, oid {}, {} {:?} {} at {}, submitted {} ms)",
                    order.core.id,
                    super::cloid_text(order.wire_cloid),
                    order
                        .oid
                        .map_or_else(|| "unknown".to_owned(), |oid| oid.to_string()),
                    self.units.coin,
                    order.core.side,
                    self.units.quantity_text(order.core.quantity),
                    order.price,
                    order.submitted_ms
                )
            })
            .chain(
                self.unexpected_oids()
                    .map(|oid| format!("untracked oid {oid}")),
            )
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Fills that waited for an `oid` the venue never named are fills this
    /// strategy did not place.
    pub(crate) fn check_settled_fills(
        &self,
        plan: Option<&GroupPlan>,
    ) -> Result<(), ExecutionError> {
        self.recovery_book.check_fills(plan)?;
        self.check_parked_fills()
    }

    /// This coin's position in a `clearinghouseState` reply, in lots. No
    /// entry means no position.
    pub(crate) fn state_position(&self, state: &Value) -> Result<i128, String> {
        let positions = state["assetPositions"]
            .as_array()
            .ok_or_else(|| format!("Hyperliquid account state without assetPositions: {state}"))?;
        let mut total = 0;
        for entry in positions {
            let position = &entry["position"];
            if position["coin"].as_str() != Some(self.units.coin.as_str()) {
                continue;
            }
            let size = position["szi"]
                .as_str()
                .ok_or_else(|| format!("Hyperliquid position without szi: {entry}"))?;
            total += self.units.reported_signed_quantity(size)?;
        }
        Ok(total)
    }

    /// This HIP-4 outcome side's share balance (`+<encoding>`) in a
    /// `spotClearinghouseState` reply, in lots (whole shares). Missing entry
    /// means zero shares held.
    pub(crate) fn spot_balance_position(
        &self,
        state: &Value,
        balance_coin: &str,
    ) -> Result<i128, String> {
        let balances = state["balances"]
            .as_array()
            .ok_or_else(|| format!("Hyperliquid spot state without balances: {state}"))?;
        let mut total = 0i128;
        for entry in balances {
            if entry["coin"].as_str() != Some(balance_coin) {
                continue;
            }
            let size = entry["total"]
                .as_str()
                .ok_or_else(|| format!("Hyperliquid spot balance without total: {entry}"))?;
            total += i128::from(self.units.reported_quantity(size)?);
        }
        Ok(total)
    }

    pub(crate) fn position_text(&self, position: i128) -> String {
        self.units.signed_quantity_text(position)
    }
}
