//! One recovery episode for one instrument, independent of network I/O.
//!
//! The adapter normalizes quantities into integer size units, resolves client
//! IDs, scopes history to the session and retains the wire data for each fill.
//! It executes actions in order. A sweep is an attempt, never proof of closure.
//! Keep driving the monotonic clock even if a network request hangs. Request
//! numbers are local to this episode. Discard its callbacks when it ends.
//!
//! The worker owns backoff, protocol heartbeats and any periodic dead-man
//! refresh. Report protection loss independently of reads. Arm is the final
//! re-arm before draining queued commands. Only Resume allows trading.

use monte_core::{InternalOrderId as Id, Side, Timestamp, VenueOrderId};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) mod driver;
mod exposure;
mod ledger;
pub(crate) use exposure::{Exposure, Observer, Tracked};
pub(crate) use ledger::live;
pub(crate) mod native;
mod progress;
use ledger::Ledger;
pub(crate) use ledger::{Order, OrderState};
pub(crate) use progress::FillProgress;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Policy {
    // Extended and Travix can keep resting orders after reconciliation.
    Keep,
    // Hyperliquid cancels again if a late order surfaces.
    SweepMarket,
    // Native order tracker, one deadline for settlement and account checks.
    SweepSymbol,
    // Lighter with one key sweeps the market without a separate position budget.
    SweepSingleKey,
    // Lighter with split keys must target only pre-disconnect resting orders.
    SweepByKey,
    // Keep resting orders only after comparing finalized account slots.
    Kuru2,
}

impl Policy {
    fn keeps_resting(self) -> bool {
        matches!(self, Self::Keep | Self::Kuru2)
    }
}

#[derive(Debug)]
pub(crate) struct Config {
    pub(crate) policy: Policy,
    pub(crate) rearm: bool,
    pub(crate) reconnect_ns: Timestamp,
    pub(crate) settle_ns: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Fill {
    pub(crate) order: Id,
    pub(crate) venue: VenueOrderId,
    // Stable within the instrument, including across REST and socket replay.
    pub(crate) trade: String,
    pub(crate) quantity: u64,
}

// Facts can arrive before the venue order ID is linked to this session.
// History can also include other sessions, so it only constrains a match.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VenueFact {
    Trade {
        trade: String,
        quantity: u64,
        // Some trade feeds identify the side before we can identify the owner.
        side: Option<Side>,
    },
    Report {
        // An absent total can be valid. A malformed one invalidates the
        // batch as soon as the report is known to concern this session.
        cumulative: Result<Option<u64>, &'static str>,
        end: Option<OrderEnd>,
        history: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderEnd {
    Filled,
    Canceled,
}

#[derive(Debug)]
pub(crate) enum Status {
    // A cumulative lower bound is independent of acceptance and book freshness.
    Reported(u64),
    // An acknowledgment establishes identity but cannot prove current exposure.
    Accepted(VenueOrderId),
    Open(VenueOrderId),
    // A closure proves the order left the book. Only an explicit cumulative
    // size or a full fill can establish how many executions to expect.
    Closed(VenueOrderId, Option<u64>),
    // Definitive non-placement. Never synthesized from an empty read.
    Rejected,
}

#[derive(Default, Debug)]
pub(crate) struct Snapshot {
    // Preserve independent observations until the ledger validates the batch.
    pub(crate) orders: Vec<(Id, Status)>,
    // A link can identify a retained execution without establishing status.
    pub(crate) bindings: Vec<(Id, VenueOrderId)>,
    pub(crate) fills: Vec<Fill>,
    // Optional venue sequence or timestamp, with trade ID as the tie breaker.
    pub(crate) trade_order: BTreeMap<String, u64>,
    pub(crate) unattributed: Vec<(VenueOrderId, VenueFact)>,
    // Explicit cancellation evidence for orders without a local request.
    pub(crate) canceled_untracked: BTreeSet<VenueOrderId>,
    // False for incomplete pagination or unresolved attribution (including
    // identical modifies). Net position alone cannot verify fill history.
    pub(crate) history_complete: bool,
    pub(crate) position: Option<i128>,
    // Fresh final read, after settlement. None means unavailable.
    pub(crate) book_empty: Option<bool>,
}

// Other venue adapters exercise additional inputs in conformance tests.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum Input {
    Tick,
    Lost,
    Submit(Id),
    Cancel(Id),
    Shutdown,
    // Stream fills can arrive while a snapshot or re-arm is in flight.
    Trade(Fill),
    // A buffered order update invalidates the last open-orders read.
    // The adapter includes its evidence in the next reconciliation.
    AccountChanged,
    // A delayed acknowledgment is weaker than a fresh open-orders read.
    Acknowledged(Id, VenueOrderId),
    // An unexpected resting order on the managed market, distinct from
    // a delayed acceptance. Only market-wide sweeps may target it.
    UnexpectedOpen(VenueOrderId),
    ProtectionLost,
    Reply(u64, Reply),
}

pub(crate) enum Reply {
    Connected,
    #[cfg_attr(not(test), allow(dead_code))]
    Snapshot(Snapshot),
    // Some workers obtain position only after settling the order read.
    Orders(Snapshot),
    Position(i128),
    Tracked(Exposure),
    LiveOrders {
        settled: bool,
    },
    Native(native::Book, native::Account),
    // A native tracker can prove a terminal group without assigning its
    // trades to individual modify attempts. Supply the signed position only
    // once every order and trade is accounted for.
    Projection(i128),
    // Spot balances include fees that need not be whole order size steps.
    SpotProjection {
        balance: f64,
        tolerance: f64,
    },
    SpotAccount {
        balance: f64,
        book_empty: bool,
    },
    // Both observations must come from this pass, after order settlement.
    Account {
        position: Option<i128>,
        book_empty: bool,
    },
    #[cfg(test)]
    Kuru2(Result<Option<Snapshot>, &'static str>),
    Armed,
    Drained,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Connect,
    Read,
    Position,
    Arm,
    Drain,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Request(u64, Step),
    // Each key has its own nonce sequence and ordered batches.
    CancelByKey(BTreeMap<usize, Vec<Id>>),
    CancelMarket,
    // Close the signing gate and run the existing finalized Relay sweep once.
    StartKuru2Sweep,
    CancelVenueOrder(VenueOrderId),
    RefuseSubmit(Id),
    RefuseCancel(Id),
    CoverCancel(Id),
    Accepted(Id, VenueOrderId),
    Rejected(Id),
    Filled(Fill),
    Cancel(Id, CancelOutcome),
    Expired(Id),
    Resume,
    ShutdownComplete,
    Stop(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CancelOutcome {
    Accepted,
    // Confirmed resting. OrderManager must allow another cancel.
    Retryable,
    // Fully executed, but the corresponding trades have not all arrived.
    PendingFill,
}

enum Expected {
    Position(i128),
    Spot { balance: f64, tolerance: f64 },
}

enum Accounting {
    Individual,
    Native,
    Grouped { projected: Option<Expected> },
}

pub(crate) struct RecoveryManager {
    accounting: Accounting,
    config: Config,
    ledger: Ledger,
    unexpected_open: BTreeSet<VenueOrderId>,
    reconnect_deadline: Timestamp,
    settle_deadline: Option<Timestamp>,
    position_deadline: Option<Timestamp>,
    pending: Option<Step>,
    sequence: u64,
    shutdown: bool,
    done: bool,
}

impl RecoveryManager {
    fn new(config: Config, now: Timestamp, accounting: Accounting) -> Self {
        Self {
            accounting,
            reconnect_deadline: now.saturating_add(config.reconnect_ns),
            config,
            ledger: Ledger::default(),
            unexpected_open: BTreeSet::new(),
            settle_deadline: None,
            position_deadline: None,
            pending: None,
            sequence: 0,
            shutdown: false,
            done: false,
        }
    }

    // Choose the accounting source once. A group projection must never
    // bypass outstanding orders in an individually seeded ledger.
    fn grouped(reconnect_ns: Timestamp, settle_ns: Timestamp, rearm: bool) -> (Self, Vec<Action>) {
        let config = Config {
            policy: Policy::SweepMarket,
            reconnect_ns,
            settle_ns,
            rearm,
        };
        Self::projected(config)
    }

    fn projected(config: Config) -> (Self, Vec<Action>) {
        let mut manager = Self::new(config, 0, Accounting::Grouped { projected: None });
        let mut actions = vec![];
        manager.request(Step::Connect, &mut actions);
        (manager, actions)
    }

    /// Position and order totals already include the supplied prior fills.
    /// Seed the entire replay window, even trades on already closed orders.
    pub(crate) fn start(
        config: Config,
        now: Timestamp,
        position: i128,
        orders: Vec<Order>,
        prior: Vec<Fill>,
    ) -> (Self, Vec<Action>) {
        let mut manager = Self::new(config, now, Accounting::Individual);
        let mut actions = vec![];
        match Ledger::start(position, &orders, prior) {
            Ok(ledger) => {
                for order in orders {
                    if matches!(order.state, OrderState::Queued) {
                        actions.push(Action::RefuseSubmit(order.id));
                    }
                }
                manager.ledger = ledger;
                manager.request(Step::Connect, &mut actions);
            }
            Err(why) => {
                // Even a failure on the first trade must cover the entire input.
                manager.done = true;
                actions.extend(manager.sweep_from(orders.iter()));
                actions.push(Action::Stop(why));
            }
        }
        (manager, actions)
    }

    // Adapters filter pre-episode history but must keep replaying facts
    // learned during this episode so the ledger can detect contradictions.
    pub(crate) fn tracks_order(&self, id: &Id) -> bool {
        self.ledger.orders.contains_key(id)
    }

    pub(crate) fn fill_progress(&self, id: &Id) -> Option<FillProgress> {
        self.ledger.orders.get(id).map(|order| order.fills)
    }

    pub(crate) fn tracks_trade(&self, trade: &str) -> bool {
        self.ledger.seen.contains_key(trade)
    }

    fn request(&mut self, step: Step, out: &mut Vec<Action>) {
        self.sequence += 1;
        self.pending = Some(step);
        out.push(Action::Request(self.sequence, step));
    }

    // A slow read may require another sweep without superseding the read.
    // Only orders that can still rest on the book need continued protection.
    pub(crate) fn pending_sweep(&self) -> Option<Action> {
        if self.done
            || self.pending != Some(Step::Read)
            || self.config.policy.keeps_resting()
            || !self.ledger.orders.values().any(|o| o.active() && !o.ioc)
        {
            return None;
        }
        self.sweep_before_read()
    }

    // History alone can settle an IOC. Read it before cancelling one, because
    // a refused cancel holds up the read. An unsettled read sweeps them all.
    fn sweep_before_read(&self) -> Option<Action> {
        self.sweep_from(self.ledger.orders.values().filter(|o| !o.ioc))
    }

    fn sweep(&self, out: &mut Vec<Action>) {
        out.extend(self.sweep_from(self.ledger.orders.values()));
    }

    fn sweep_from<'a>(&self, orders: impl Iterator<Item = &'a Order>) -> Option<Action> {
        if self.config.policy == Policy::Kuru2 {
            return (!self.shutdown).then_some(Action::StartKuru2Sweep);
        }
        if self.config.policy == Policy::SweepByKey {
            let mut targets = BTreeMap::<usize, Vec<Id>>::new();
            // An IOC cannot rest, but only a cancel that uses its nonce can
            // prove that a lost one never executed.
            for order in orders.filter(|o| o.active() && (!o.ioc || o.uncertain())) {
                targets.entry(order.key).or_default().push(order.id.clone());
            }
            for ids in targets.values_mut() {
                ids.sort();
                ids.dedup();
            }
            (!targets.is_empty()).then_some(Action::CancelByKey(targets))
        } else {
            Some(Action::CancelMarket)
        }
    }

    fn stop(&mut self, why: &'static str, out: &mut Vec<Action>) {
        self.done = true;
        self.sweep(out);
        out.push(Action::Stop(why));
    }

    fn deadline(&self) -> Timestamp {
        let mut deadline = self
            .position_deadline
            .or(self.settle_deadline)
            .unwrap_or(self.reconnect_deadline);
        if self.pending == Some(Step::Connect) {
            deadline = deadline.min(self.reconnect_deadline);
        }
        deadline
    }

    // SweepMarket gives the last in-flight poll a chance to succeed.
    // Only a current reply can advance past a retry deadline.
    fn can_finish(&self, input: &Input) -> bool {
        let Input::Reply(token, reply) = input else {
            return false;
        };
        // Native workers bound polling and may complete the last in-flight
        // read. A failed or incomplete pass cannot extend the deadline.
        if matches!(self.accounting, Accounting::Native) {
            return *token == self.sequence
                && matches!(
                    (self.pending, reply),
                    (
                        Some(Step::Read),
                        Reply::Tracked(_) | Reply::LiveOrders { .. }
                    ) | (Some(Step::Read | Step::Position), Reply::Native(..))
                        | (Some(Step::Arm), Reply::Armed)
                        | (Some(Step::Drain), Reply::Drained)
                );
        }
        if self.config.policy != Policy::SweepMarket || *token != self.sequence {
            return false;
        }
        match (self.pending, reply) {
            (Some(Step::Read), Reply::Snapshot(_) | Reply::Projection(_)) => {
                self.position_deadline.is_none() && self.settle_deadline.is_some()
            }
            (Some(Step::Position), Reply::Account { .. })
            | (Some(Step::Arm), Reply::Armed)
            | (Some(Step::Drain), Reply::Drained) => {
                matches!(self.accounting, Accounting::Grouped { .. })
            }
            _ => false,
        }
    }

    pub(crate) fn apply(&mut self, now: Timestamp, input: Input) -> Vec<Action> {
        let mut out = vec![];
        if self.done {
            return out;
        }
        let deadline = self.deadline();
        if now >= deadline && !self.can_finish(&input) {
            self.stop("recovery deadline exceeded", &mut out);
            return out;
        }
        match input {
            Input::Tick => {}
            Input::AccountChanged => {
                if self.pending != Some(Step::Connect) {
                    self.request(Step::Read, &mut out);
                }
            }
            Input::Submit(id) => out.push(Action::RefuseSubmit(id)),
            Input::Cancel(id) => {
                if let Some(order) = self.ledger.orders.get_mut(&id)
                    && (!self.config.policy.keeps_resting() || self.shutdown)
                    && order.active()
                    && !order.cancel_pending
                {
                    order.cancel_pending = true;
                    out.push(Action::CoverCancel(id));
                } else {
                    out.push(Action::RefuseCancel(id));
                }
            }
            Input::Shutdown if !self.shutdown => {
                self.sweep(&mut out);
                self.shutdown = true;
                self.request(Step::Read, &mut out);
            }
            Input::Shutdown => {}
            Input::Lost => {
                if now >= self.reconnect_deadline {
                    self.stop("reconnect deadline exceeded", &mut out);
                } else {
                    self.request(Step::Connect, &mut out);
                }
            }
            Input::UnexpectedOpen(venue) => {
                if matches!(
                    self.config.policy,
                    Policy::SweepMarket | Policy::SweepSymbol | Policy::SweepSingleKey
                ) {
                    if self.config.policy == Policy::SweepMarket {
                        self.unexpected_open.insert(venue.clone());
                    }
                    out.push(Action::CancelVenueOrder(venue));
                    if self.pending != Some(Step::Connect) {
                        self.request(Step::Read, &mut out);
                    }
                } else {
                    self.stop("unmanaged open order", &mut out);
                }
            }
            Input::ProtectionLost => self.stop("cancellation protection lost", &mut out),
            Input::Acknowledged(..) | Input::Trade(_) => {
                // A binding can resolve multiple prior observations. Validate
                // the entire transition before emitting any of its actions.
                let mut batch = Snapshot::default();
                match input {
                    Input::Acknowledged(id, venue) => {
                        batch.orders.push((id, Status::Accepted(venue)))
                    }
                    Input::Trade(fill) => batch.fills.push(fill),
                    _ => unreachable!(),
                }
                if let Err(why) = self.ledger.reconcile(&batch, true, &mut out) {
                    self.stop(why, &mut out);
                } else if self.pending != Some(Step::Connect)
                    && out.iter().any(|action| matches!(action, Action::Filled(_)))
                {
                    self.request(Step::Read, &mut out);
                }
            }
            Input::Reply(token, reply) if token == self.sequence => {
                let step = self.pending.take().unwrap();
                match (step, reply) {
                    (Step::Connect, Reply::Connected) => {
                        self.settle_deadline
                            .get_or_insert(now.saturating_add(self.config.settle_ns));
                        if !self.config.policy.keeps_resting() || self.shutdown {
                            out.extend(self.sweep_before_read());
                        }
                        self.request(Step::Read, &mut out);
                    }
                    (Step::Position, reply @ Reply::Native(..))
                        if matches!(self.accounting, Accounting::Native) =>
                    {
                        if let Err(why) = self.reconcile(now, reply, &mut out) {
                            self.stop(why, &mut out);
                        }
                    }
                    (Step::Position, reply) if !matches!(reply, Reply::Failed) => {
                        self.confirm_position(reply, now, &mut out);
                    }
                    (Step::Read, reply) if !matches!(reply, Reply::Failed) => {
                        if let Err(why) = self.reconcile(now, reply, &mut out) {
                            self.stop(why, &mut out);
                        }
                    }
                    (Step::Arm, Reply::Armed) => self.request(Step::Drain, &mut out),
                    (Step::Drain, Reply::Drained) => {
                        if let Some(exposure) = &mut self.ledger.exposure {
                            if let Err(why) = exposure.reconcile() {
                                self.stop(why, &mut out);
                                return out;
                            }
                            if !exposure.complete(&self.ledger.orders) {
                                self.stop("unresolved order at recovery drain", &mut out);
                                return out;
                            }
                        }
                        // Only confirmed resting orders survive settlement. A
                        // newer update during re-arm or drain supersedes this token.
                        for order in self.ledger.orders.values_mut().filter(|o| o.active()) {
                            if std::mem::take(&mut order.cancel_pending) {
                                out.push(Action::Cancel(
                                    order.id.clone(),
                                    CancelOutcome::Retryable,
                                ));
                            }
                        }
                        self.done = true;
                        out.push(Action::Resume);
                    }
                    (step, Reply::Failed)
                        if (step == Step::Read && self.config.policy == Policy::SweepMarket)
                            || (matches!(step, Step::Read | Step::Position | Step::Arm)
                                && self.config.policy == Policy::SweepSymbol) =>
                    {
                        // A late placement can miss the initial sweep even if
                        // history stays unavailable for the entire retry window.
                        self.sweep(&mut out);
                        self.request(Step::Read, &mut out);
                    }
                    (Step::Arm, Reply::Failed) => self.stop("protection re-arm failed", &mut out),
                    (_, Reply::Failed) => self.request(step, &mut out),
                    _ => self.stop("unexpected recovery reply", &mut out),
                }
            }
            Input::Reply(..) => {} // Superseded operation.
        }
        out
    }

    fn confirm_position(&mut self, reply: Reply, now: Timestamp, out: &mut Vec<Action>) {
        let (verified, retry) = match (&self.accounting, reply) {
            (Accounting::Individual, Reply::Position(position)) => {
                (position == self.ledger.position, Step::Read)
            }
            (
                Accounting::Grouped {
                    projected: Some(Expected::Position(expected)),
                },
                Reply::Account {
                    position,
                    book_empty,
                },
            ) => (book_empty && position == Some(*expected), Step::Position),
            (
                Accounting::Grouped {
                    projected: Some(Expected::Spot { balance, tolerance }),
                },
                Reply::SpotAccount {
                    balance: actual,
                    book_empty,
                },
            ) => (
                book_empty && native::balance_matches(actual, *balance, *tolerance),
                Step::Read,
            ),
            _ => return self.stop("unexpected position evidence", out),
        };
        if verified {
            self.settled(out);
        } else if now >= self.deadline() {
            self.stop("recovery deadline exceeded", out);
        } else if self.config.policy == Policy::SweepSymbol {
            self.sweep(out);
            self.request(Step::Read, out);
        } else {
            self.request(retry, out);
        }
    }

    fn reconcile(
        &mut self,
        now: Timestamp,
        reply: Reply,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        if matches!(self.accounting, Accounting::Native) {
            let ready = match reply {
                Reply::LiveOrders { settled } if self.ledger.exposure.is_none() => settled,
                Reply::Tracked(current) => {
                    let pending = !current.is_empty();
                    let exposure = self
                        .ledger
                        .exposure
                        .as_mut()
                        .ok_or("missing recovery exposure")?;
                    exposure.reconcile()?;
                    exposure.refresh(current)?;
                    !pending && exposure.complete(&self.ledger.orders)
                }
                Reply::Native(book, account) => {
                    if book.verify(&mut self.ledger)? && account.matches() {
                        self.settled(out);
                    } else if now >= self.deadline() {
                        return Err("recovery deadline exceeded with unresolved orders or account");
                    } else {
                        self.request(Step::Read, out);
                    }
                    return Ok(());
                }
                _ => return Err("missing native order evidence"),
            };

            if ready {
                self.request(Step::Position, out);
            } else if now >= self.deadline() {
                return Err("recovery deadline exceeded with unresolved orders");
            } else {
                self.request(Step::Read, out);
            }
            return Ok(());
        }
        if let Accounting::Grouped { projected } = &mut self.accounting {
            let expected = match reply {
                Reply::Projection(position) => Expected::Position(position),
                Reply::SpotProjection { balance, tolerance }
                    if self.config.policy == Policy::SweepSymbol =>
                {
                    Expected::Spot { balance, tolerance }
                }
                _ => return Err("missing group settlement evidence"),
            };
            if !self.unexpected_open.is_empty() {
                return Err("unresolved venue order");
            }
            *projected = Some(expected);
            if self.config.policy == Policy::SweepMarket {
                self.begin_position(now);
            }
            self.request(Step::Position, out);
            return Ok(());
        }
        // Validate against this episode only after checking the request token.
        let separate_position = matches!(reply, Reply::Orders(_));
        let snapshot = match (self.config.policy, reply) {
            #[cfg(test)]
            (Policy::Kuru2, Reply::Kuru2(read)) => {
                let Some(snapshot) = read? else {
                    self.request(Step::Read, out);
                    return Ok(());
                };
                snapshot
            }
            (Policy::Kuru2, _) => return Err("missing finalized KURU2 evidence"),
            (
                Policy::Keep | Policy::SweepSingleKey | Policy::SweepByKey,
                Reply::Orders(snapshot),
            )
            | (_, Reply::Snapshot(snapshot)) => snapshot,
            _ => return Err("unexpected recovery evidence"),
        };
        let keep = self.config.policy.keeps_resting() && !self.shutdown;
        let orders_settled = self.ledger.reconcile(&snapshot, keep, out)?;
        self.unexpected_open
            .retain(|id| !snapshot.canceled_untracked.contains(id));
        let settled = orders_settled && self.unexpected_open.is_empty();
        let has_active =
            !self.unexpected_open.is_empty() || self.ledger.orders.values().any(Order::active);
        if !settled
            && self.settle_deadline.is_some_and(|deadline| now >= deadline)
            && self.position_deadline.is_none()
        {
            return Err("recovery deadline exceeded");
        }
        if settled && self.config.policy == Policy::SweepMarket {
            // Hyperliquid gives the final position check its own retry budget.
            self.begin_position(now);
        }
        let book_verified = snapshot.book_empty == Some(!(keep && has_active));
        if settled && book_verified && separate_position {
            self.request(Step::Position, out);
        } else if !settled || !book_verified || snapshot.position != Some(self.ledger.position) {
            let missing_history =
                self.config.policy == Policy::SweepMarket && !snapshot.history_complete;
            if !keep && (missing_history || has_active || snapshot.book_empty == Some(false)) {
                self.sweep(out);
            }
            self.request(Step::Read, out);
        } else {
            self.settled(out);
        }
        Ok(())
    }

    fn begin_position(&mut self, now: Timestamp) {
        self.position_deadline
            .get_or_insert(now.saturating_add(self.config.settle_ns));
    }

    fn settled(&mut self, out: &mut Vec<Action>) {
        if self.shutdown {
            self.done = true;
            out.push(Action::ShutdownComplete);
        } else if self.config.rearm {
            self.request(Step::Arm, out);
        } else {
            self.request(Step::Drain, out);
        }
    }
}

#[cfg(test)]
mod aster;
#[cfg(test)]
pub(crate) mod generated;
#[cfg(test)]
pub(crate) mod kuru2;
#[cfg(test)]
pub(crate) mod replay;

#[cfg(test)]
mod tests;
