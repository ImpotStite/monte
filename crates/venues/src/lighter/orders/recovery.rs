//! Client indexes are stable across both API keys, including before the
//! exchange assigns an order index. Keep both identities through settlement.
use super::updates::CheckedTrade;
use super::*;
use crate::live_session::RecoveryLimits;
use crate::recovery::{
    Action, CancelOutcome, Config, Fill, FillProgress, Order as Seed, OrderState, Policy, Reply,
    Snapshot, Status, driver::RecoveryDriver,
};
use tokio::time::Instant;

/// Only an applied transaction consumes a nonce. An applied sweep on the
/// same key at the placement's nonce excludes the placement, even if the
/// sweep itself reports "order not found". Its target need not be this order.
#[derive(Clone, Debug)]
pub(super) struct Placement {
    hash: String,
    key_nonce: (usize, i64),
    pub(super) outcome: Option<Outcome>,
}

impl Placement {
    pub(super) fn new(key: usize, tx: &SignedTx) -> Self {
        Self {
            hash: tx.hash.clone(),
            key_nonce: (key, tx.nonce),
            outcome: None,
        }
    }
}

// A dropped placement leaves the nonce available to a sweep. An applied
// placement consumes it even if the sequencer reports an application error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    // Status 2 proves nonce consumption even without application details.
    AppliedUnknown,
    Success,
    Failed(String),
    Dropped,
    Swept(String),
}

impl Outcome {
    fn merge(self, previous: &mut Option<Self>) -> Result<(), ExecutionError> {
        use Outcome::*;
        match (previous.as_ref(), &self) {
            (None, _) | (Some(AppliedUnknown), Success | Failed(_)) | (Some(Dropped), Swept(_)) => {
                *previous = Some(self)
            }
            (Some(Success | Failed(_)), AppliedUnknown) | (Some(Swept(_)), Dropped) => {}
            (Some(old), new) if old == new => {}
            _ => return Err(fatal("conflicting Lighter transaction outcomes".to_owned())),
        }
        Ok(())
    }
}

// Indexed by signed hash for the entire episode, independently of whether
// the placement sharing this nonce is still in the live order tracker.
pub(super) struct SweepEvidence {
    key_nonce: (usize, i64),
    state: SweepState,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SweepState {
    Accepted,
    Unknown,
    // Refused or already resolved. Keep the hash for late evidence.
    Done,
}

impl LighterOrders {
    pub(super) fn remember_sweep(&mut self, key: usize, txs: &[SignedTx]) {
        for tx in txs {
            self.sweeps.insert(
                tx.hash.clone(),
                SweepEvidence {
                    key_nonce: (key, tx.nonce),
                    state: SweepState::Unknown,
                },
            );
        }
    }

    // Transport failures leave the submission unknown. A receipt affects
    // lookup priority only and never establishes nonce consumption.
    pub(in crate::lighter) fn sweep_reply(&mut self, batch: &OutgoingBatch, reply: &SendReply) {
        for tx in &batch.txs {
            if let Some(sweep) = self.sweeps.get_mut(&tx.hash) {
                sweep.state = match reply {
                    SendReply::Accepted(_) => SweepState::Accepted,
                    SendReply::Refused { .. } => SweepState::Done,
                };
            }
        }
    }

    // A drop leaves the nonce unused. Invalidate it only once, even if
    // the same report is replayed after the next nonce refresh.
    pub(super) fn finish_sweep(&mut self, hash: &str, status: i64) {
        if let Some(sweep) = self.sweeps.get_mut(hash)
            && matches!(status, 0 | 2)
            && sweep.state != SweepState::Done
        {
            sweep.state = SweepState::Done;
            if status == 0 {
                self.keys[sweep.key_nonce.0].next_nonce = None;
            }
        }
    }
}

struct Identity {
    id: InternalOrderId,
    venue: Option<i64>,
    quantity: u64,
    side: Side,
    at: Option<Stamp>,
    accepted: bool,
    placement: Option<Placement>,
    transaction_rejection: Option<(Stamp, RejectReason)>,
}

impl Placement {
    fn transaction(
        &mut self,
        hash: &str,
        sweep: Option<&SweepEvidence>,
        status: i64,
        tx: &Value,
    ) -> Result<Option<RejectReason>, ExecutionError> {
        let outcome = if hash == self.hash {
            match status {
                0 => Outcome::Dropped,
                2 => match updates::application_error(tx["event_info"].as_str()) {
                    None => Outcome::AppliedUnknown,
                    Some(error) if error.is_empty() => Outcome::Success,
                    Some(error) => Outcome::Failed(error.into_owned()),
                },
                _ => return Ok(None),
            }
        } else if status == 2 && sweep.is_some_and(|s| s.key_nonce == self.key_nonce) {
            Outcome::Swept(hash.to_owned())
        } else {
            return Ok(None);
        };
        let rejection = match &outcome {
            Outcome::Dropped => Some(RejectReason::VenueError(
                "Lighter dropped the placement before execution".into(),
            )),
            Outcome::Failed(error) => Some(updates::applied_error_reason(error)),
            Outcome::Swept(_) => Some(RejectReason::Reconnecting(
                "Lighter recovery cancel consumed the placement nonce".into(),
            )),
            Outcome::Success | Outcome::AppliedUnknown => None,
        };
        outcome.merge(&mut self.outcome)?;
        Ok(rejection)
    }
}

impl Identity {
    fn bind(&mut self, venue: Option<i64>, at: Stamp) -> Result<(), ExecutionError> {
        if let Some(index) = venue {
            if self.venue.is_some_and(|old| old != index) {
                return Err(fatal(format!(
                    "conflicting Lighter order indexes for {}",
                    self.id
                )));
            }
            self.venue = Some(index);
        }
        self.at.get_or_insert(at);
        Ok(())
    }
}

pub(in crate::lighter) struct Recovery {
    pub(in crate::lighter) episode: RecoveryDriver,
    identities: HashMap<ClientIndex, Identity>,
    transactions: Vec<Value>,
    socket_orders: Vec<Value>,
    socket_trades: Vec<Value>,
    terminal: HashMap<InternalOrderId, (Stamp, String)>,
    indexes: HashMap<InternalOrderId, ClientIndex>,
}

fn transaction_status(tx: &Value) -> Option<(&str, i64)> {
    let hash = tx["hash"].as_str()?;
    Some((
        hash.strip_prefix("0x").unwrap_or(hash),
        tx["status"].as_i64()?,
    ))
}

impl Recovery {
    pub(in crate::lighter) fn start(
        orders: &mut LighterOrders,
        limits: RecoveryLimits,
    ) -> Result<Self, ExecutionError> {
        orders.sweeps.clear();
        let mut seeds = Vec::new();
        let mut identities = HashMap::new();
        let mut terminal = HashMap::new();
        for (&index, order) in &mut orders.orders {
            let id = order.internal_order_id.clone();
            let venue = index.to_string().into();
            let mut fills = FillProgress::default();
            if order.filled > 0 {
                fills
                    .execute(order.quantity, order.filled)
                    .map_err(ExecutionError::new)?;
            }
            // Transfer pending closure to the ledger. Applying a trade must
            // not independently publish that closure in the live tracker.
            let state = if let Some(end) = order.ending.take() {
                if end.kind == EndKind::Filled && end.venue_filled != order.quantity {
                    return Err(ExecutionError::new("incomplete Lighter filled order"));
                }
                fills
                    .observe(order.quantity, end.venue_filled, true)
                    .map_err(ExecutionError::new)?;
                terminal.insert(id.clone(), (end.at, String::new()));
                OrderState::Closed {
                    venue,
                    published: false,
                }
            } else if order.accepted {
                OrderState::Accepted(venue)
            } else {
                OrderState::Uncertain
            };
            identities.insert(
                index,
                Identity {
                    id: id.clone(),
                    venue: order.order_index,
                    quantity: order.quantity,
                    side: order.side,
                    at: None,
                    accepted: order.accepted,
                    placement: order.placement.take(),
                    transaction_rejection: None,
                },
            );
            seeds.push(Seed {
                id,
                state,
                fills,
                side: order.side,
                quantity: order.quantity,
                cancel_pending: order.cancel != CancelState::None,
                key: order.key,
                ioc: order.time_in_force == TimeInForce::ImmediateOrCancel,
            });
        }
        let config = Config {
            policy: if orders.keys.len() > 1 {
                Policy::SweepByKey
            } else {
                Policy::SweepSingleKey
            },
            rearm: false,
            reconnect_ns: limits.reconnect.as_nanos() as u64,
            settle_ns: limits.settle.as_nanos() as u64,
        };
        let episode =
            RecoveryDriver::individual("Lighter", config, orders.position, seeds, Instant::now())?;
        Ok(Self {
            episode,
            identities,
            transactions: Vec::new(),
            socket_orders: Vec::new(),
            socket_trades: Vec::new(),
            terminal,
            indexes: orders.indexes.clone(),
        })
    }

    pub(in crate::lighter) fn targets(&self, ids: &[InternalOrderId]) -> Vec<ClientIndex> {
        let mut indexes: Vec<_> = ids.iter().map(|id| self.indexes[id]).collect();
        indexes.sort_unstable();
        indexes
    }

    /// Retain updates even if the handshake or the next REST read fails.
    /// Subscription trade snapshots include executions from prior sessions.
    pub(in crate::lighter) fn observe(&mut self, mut message: Value, orders: &LighterOrders) {
        let market = orders.units.market_index;
        let kind = message["type"].as_str().unwrap_or_default();
        if matches!(kind, "update/account_tx" | "subscribed/account_tx") {
            if let Some(rows) = message["txs"].as_array_mut() {
                // Only evidence that can affect this episode should interrupt
                // position verification. Keep checking already settled orders.
                self.transactions.extend(rows.drain(..).filter(|tx| {
                    let Some((hash, status)) = transaction_status(tx) else {
                        return false;
                    };
                    matches!(status, 0 | 2)
                        && (orders.sweeps.contains_key(hash)
                            || self
                                .identities
                                .values()
                                .any(|id| id.placement.as_ref().is_some_and(|p| p.hash == hash)))
                }));
            }
            return;
        }
        let (field, pending) = match kind {
            "update/account_orders" | "subscribed/account_orders" => {
                ("orders", &mut self.socket_orders)
            }
            "update/account_all_trades" => ("trades", &mut self.socket_trades),
            _ => return,
        };
        if let Some(rows) = message
            .get_mut(field)
            .and_then(|markets| markets.get_mut(market.to_string()))
            .and_then(Value::as_array_mut)
        {
            pending.append(rows);
        }
    }

    pub(in crate::lighter) fn finish(self, orders: &mut LighterOrders) {
        // A still-pending cancel can drop after live trading resumes.
        orders
            .sweeps
            .retain(|_, sweep| sweep.state != SweepState::Done);
    }

    pub(in crate::lighter) fn lookup_hashes(&self, orders: &LighterOrders) -> Vec<String> {
        let mut cancels = HashMap::<_, Vec<_>>::new();
        for (hash, sweep) in &orders.sweeps {
            if sweep.state != SweepState::Done {
                cancels
                    .entry(sweep.key_nonce)
                    .or_default()
                    .push((sweep.state, hash));
            }
        }

        // Prefer one hash per unresolved order in this poll. An accepted
        // cancel takes priority over a lost reply, then the placement itself.
        let mut first = Vec::new();
        let mut alternatives = Vec::new();
        for (&index, order) in &orders.orders {
            if order.accepted {
                continue;
            }
            let Some(p) = &self.identities[&index].placement else {
                continue;
            };
            let mut candidates = cancels.remove(&p.key_nonce).unwrap_or_default();
            candidates.sort_by_key(|(state, _)| *state != SweepState::Accepted);
            let placement =
                matches!(p.outcome, None | Some(Outcome::AppliedUnknown)).then_some(&p.hash);
            let mut hashes = candidates
                .into_iter()
                .map(|(_, hash)| hash)
                .chain(placement);
            if let Some(hash) = hashes.next() {
                first.push(hash.clone());
                alternatives.extend(hashes.cloned());
            }
        }
        first.extend(alternatives);
        first
    }

    pub(in crate::lighter) fn observe_transaction(&mut self, tx: Value) {
        self.transactions.push(tx);
    }

    pub(in crate::lighter) fn has_updates(&self) -> bool {
        !self.transactions.is_empty()
            || !self.socket_orders.is_empty()
            || !self.socket_trades.is_empty()
    }

    pub(in crate::lighter) fn reconcile(
        &mut self,
        orders: &mut LighterOrders,
        active: Option<Vec<Value>>,
        inactive: Option<Vec<Value>>,
        trades: Option<Vec<Value>>,
        now: Timestamp,
    ) -> Result<(Vec<VenueEvent>, Vec<Action>), ExecutionError> {
        let mut snapshot = Snapshot {
            book_empty: active.as_ref().map(Vec::is_empty),
            history_complete: inactive.is_some() && trades.is_some(),
            ..Default::default()
        };
        // Only REST can certify the current book and history coverage.
        let updates = std::mem::take(&mut self.socket_orders);
        enum Source {
            Active,
            Inactive,
            Socket,
        }
        for (source, rows) in [
            (Source::Active, active),
            (Source::Inactive, inactive),
            (Source::Socket, Some(updates)),
        ] {
            for row in rows.into_iter().flatten() {
                if row["market_index"].as_i64() != Some(orders.units.market_index) {
                    return Err(ExecutionError::new("unexpected Lighter market in recovery"));
                }
                let Some(index) = row["client_order_index"]
                    .as_i64()
                    .filter(|i| self.identities.contains_key(i))
                else {
                    match source {
                        Source::Active => {
                            return Err(ExecutionError::new("unmanaged open Lighter order"));
                        }
                        // This open may have arrived after the active-orders
                        // snapshot. Require a subsequent read to rule it out.
                        Source::Socket if row["status"] == "open" => snapshot.book_empty = None,
                        _ => {}
                    }
                    continue;
                };
                let identity = self.identities.get_mut(&index).unwrap();
                let at = Stamp::from_us(row["transaction_time"].as_u64(), now);
                identity.bind(row["order_index"].as_i64(), at)?;
                let id = &identity.id;
                let amount = |field: &str| {
                    row[field]
                        .as_str()
                        .map(|s| orders.units.reported_quantity(s))
                        .transpose()
                        .map_err(fatal)
                };
                if amount("initial_base_amount")?.is_some_and(|n| n != identity.quantity) {
                    return Err(ExecutionError::new("inconsistent Lighter initial quantity"));
                }
                let cumulative = amount("filled_base_amount")?;
                if let Some(n) = cumulative {
                    snapshot.orders.push((id.clone(), Status::Reported(n)));
                }
                let venue = index.to_string().into();
                let status = row["status"].as_str().unwrap_or_default();
                let observation = match status {
                    "open" if matches!(source, Source::Active) => Status::Open(venue),
                    "open" => Status::Accepted(venue),
                    "canceled-liquidation" => {
                        return Err(ExecutionError::new("Lighter liquidation during recovery"));
                    }
                    "filled" | "canceled" => Status::Closed(venue, cumulative),
                    s if updates::placement_rejected(s, identity.accepted, cumulative) => {
                        Status::Rejected
                    }
                    s if s.starts_with("canceled-") => Status::Closed(venue, cumulative),
                    _ => continue,
                };
                if status == "filled" && cumulative != Some(identity.quantity) {
                    return Err(ExecutionError::new("inconsistent Lighter filled quantity"));
                }
                if matches!(observation, Status::Closed(..) | Status::Rejected) {
                    self.terminal
                        .entry(id.clone())
                        .or_insert((at, status.to_owned()));
                }
                snapshot.orders.push((id.clone(), observation));
            }
        }
        for tx in self.transactions.drain(..) {
            let Some((hash, status)) = transaction_status(&tx) else {
                continue;
            };
            orders.finish_sweep(hash, status);
            let sweep = orders.sweeps.get(hash);
            for identity in self.identities.values_mut() {
                let Some(p) = &mut identity.placement else {
                    continue;
                };
                let Some(reason) = p.transaction(hash, sweep, status, &tx)? else {
                    continue;
                };
                let at = Stamp::from_us(tx["transaction_time"].as_u64(), now);
                // A drop and a subsequent sweep can both be valid. Prefer
                // the placement itself, then the earliest venue timestamp.
                let priority = |stamp: Stamp, reason: &RejectReason| {
                    (
                        matches!(reason, RejectReason::Reconnecting(_)),
                        matches!(stamp, Stamp::Local(_)),
                        stamp.timestamp(),
                    )
                };
                if identity
                    .transaction_rejection
                    .as_ref()
                    .is_none_or(|(old_at, old_reason)| {
                        priority(at, &reason) < priority(*old_at, old_reason)
                    })
                {
                    identity.transaction_rejection = Some((at, reason));
                }
                snapshot
                    .orders
                    .push((identity.id.clone(), Status::Rejected));
            }
        }
        let mut executions = HashMap::<String, (i64, updates::Execution, Stamp)>::new();
        for row in trades
            .into_iter()
            .flatten()
            .chain(self.socket_trades.drain(..))
        {
            let at = Stamp::from_ms(row["timestamp"].as_u64(), now);
            let (trade_id, execution) = match orders.check_trade(&row)? {
                Some(CheckedTrade::New(id, execution)) => (id, execution),
                Some(CheckedTrade::Replay(execution)) => {
                    // Closed orders may predate this episode.
                    if let Some(identity) = self.identities.get_mut(&execution.index) {
                        identity.bind(execution.order_id, at)?;
                    }
                    continue;
                }
                None => continue,
            };
            let trade = trade_id.to_string();
            let index = execution.index;
            let identity = self
                .identities
                .get_mut(&index)
                .filter(|o| o.side == execution.side)
                .ok_or_else(|| ExecutionError::new("unattributed Lighter trade"))?;
            identity.bind(execution.order_id, at)?;
            if let Some((_, previous, _)) = executions.get_mut(&trade) {
                previous.merge_replay(&execution)?;
                continue;
            }
            snapshot.fills.push(Fill {
                order: identity.id.clone(),
                venue: index.to_string().into(),
                trade: trade.clone(),
                quantity: execution.lots,
            });
            executions.insert(trade, (trade_id, execution, at));
        }
        let mut events = Vec::new();
        let mut sweeps = Vec::new();
        for action in self.episode.reply(Reply::Orders(snapshot))? {
            match action {
                Action::Accepted(id, _) => {
                    let index = self.indexes[&id];
                    let identity = self.identities.get_mut(&index).unwrap();
                    identity.accepted = true;
                    orders.acknowledge(index, identity.venue, identity.at.unwrap(), &mut events)?;
                }
                Action::Filled(fill) => {
                    let (id, execution, at) = executions[&fill.trade];
                    orders.execute(id, execution, at, &mut events)?;
                }
                Action::Rejected(id) => {
                    let index = self.indexes[&id];
                    let identity = self.identities.get_mut(&index).unwrap();
                    if let Some((at, reason)) = identity.transaction_rejection.take() {
                        orders.reject_at(index, reason, at, &mut events);
                    } else {
                        let (at, status) = &self.terminal[&id];
                        orders.reject_order(index, status, *at, &mut events)?;
                    }
                }
                Action::Expired(id) | Action::Cancel(id, CancelOutcome::Accepted) => {
                    let order = orders.remove(self.indexes[&id]);
                    let at = self.terminal[&id].0;
                    // A strategy cancel can arrive while the ledger awaits trades.
                    events.push(at.event(if order.cancel != CancelState::None {
                        OrderEvent::CancelAccepted {
                            timestamp: at.timestamp(),
                            internal_order_id: id,
                            transaction_hash: None,
                        }
                    } else {
                        OrderEvent::Expired {
                            timestamp: at.timestamp(),
                            internal_order_id: id,
                            transaction_hash: None,
                        }
                    }));
                }
                Action::Cancel(_, CancelOutcome::PendingFill) => {}
                Action::CancelMarket | Action::CancelByKey(_) => sweeps.push(action),
                _ => return Err(ExecutionError::new("unexpected Lighter recovery action")),
            }
        }
        Ok((events, sweeps))
    }
}
