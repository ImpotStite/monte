//! The simulated venue: one generic venue standing in for any of them, and
//! the source of truth for the account's orders, fills, and position.
//!
//! It is lazy: whenever it is called, it first catches up to the simulated
//! clock, applying the strategy's requests and the market's events in time
//! order. A request takes effect `latency_ms` after it was sent. Requests
//! naming the same order land in the order sent, as Hyperliquid's cancels
//! land behind their orders; others land independently, so a slow one
//! delays only itself and what names its orders. The strategy hears of each
//! outcome `report_ms` after it happened, in order, as from one order-update
//! stream. Submits can be rejected at the plan's rate, and an order's first
//! cancel refused at the plan's rate, leaving it resting; a later cancel of
//! a live order always succeeds.
//!
//! Matching: an order that crosses the public book fills at once, in full,
//! at the best price (a post-only one is rejected instead). A resting order
//! fills at its price when a public trade reaches it or the public book
//! moves through it. The strategy's orders do not show in the public book.
//!
//! After a restart, each process reaches the venue through its own
//! [`SimVenue`]. The venue keys each order by the process that sent it, as
//! a new process numbers its orders from 1 again, and tells each process
//! only of its own.

use super::book_truth::BookTruthOracle;
use super::market::{MarketEvent, MarketEventKind};
use super::plan::{Plan, VenuePlan};
use super::rng::Rng;
use super::safety::SafetyMonitor;
use super::*;
use monte_core::{Side, TimeInForce};
use monte_execution::{FillLiquidity, RejectReason, ReplaceOrderRequest};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

/// An order, by the process that sent it and its id there.
pub(super) type Key = (usize, InternalOrderId);

enum Request {
    Submit(SubmitOrderRequest),
    Cancel(InternalOrderId),
    /// A native modify: the parent's cancel and the child's submit, which
    /// happen together or not at all.
    Replace(ReplaceOrderRequest),
}

struct Resting {
    /// Whether the venue has refused a cancel of this order.
    cancel_refused: bool,
    side: Side,
    price: f64,
    remaining: f64,
    /// Time priority among orders at the same price.
    sequence: u64,
}

pub(super) struct Venue {
    traded: String,
    plan: VenuePlan,
    safety: Rc<RefCell<SafetyMonitor>>,
    latency_rng: Rng,
    report_rng: Rng,
    reject_rng: Rng,
    cancel_reject_rng: Rng,
    slow_rng: Rng,
    market: Rc<Vec<MarketEvent>>,
    market_cursor: usize,
    best_bid: Option<f64>,
    best_ask: Option<f64>,
    /// Requests in flight, by when they land, then send order, with the
    /// process that sent each.
    arrivals: BTreeMap<(u64, u64), (usize, Request)>,
    /// When the last request naming each order lands.
    landing_ns: BTreeMap<Key, u64>,
    resting: BTreeMap<Key, Resting>,
    filled: BTreeSet<Key>,
    /// Outcomes on their way to the process they belong to, by when they
    /// arrive, then order of occurrence.
    reports: BTreeMap<(u64, u64), (usize, OrderEvent)>,
    last_report_ns: u64,
    sequence: u64,
    /// Signed: buys add, sells subtract.
    pub(super) position: f64,
    pub(super) fills: usize,
    /// Every request and outcome, in order.
    pub(super) log: Vec<String>,
}

impl Venue {
    pub(super) fn new(
        plan: &Plan,
        market: Rc<Vec<MarketEvent>>,
        safety: Rc<RefCell<SafetyMonitor>>,
    ) -> Self {
        let rng = |name: &str| Rng::new(plan.seed, &format!("venue:{name}"));
        Self {
            traded: plan.market.traded_instrument.clone(),
            plan: plan.venue.clone(),
            safety,
            latency_rng: rng("latency"),
            report_rng: rng("report"),
            reject_rng: rng("reject"),
            cancel_reject_rng: rng("cancel_reject"),
            slow_rng: rng("slow"),
            market,
            market_cursor: 0,
            best_bid: None,
            best_ask: None,
            arrivals: BTreeMap::new(),
            landing_ns: BTreeMap::new(),
            resting: BTreeMap::new(),
            filled: BTreeSet::new(),
            reports: BTreeMap::new(),
            last_report_ns: 0,
            sequence: 0,
            position: 0.0,
            fills: 0,
            log: Vec::new(),
        }
    }

    fn now_ns() -> u64 {
        monte_core::clock::simulated_now_ns().expect("the simulation installs a clock")
    }

    pub(super) fn resting_count(&self) -> usize {
        self.resting.len()
    }

    /// The fills `process` has yet to hear of, signed.
    pub(super) fn unreported_quantity(&self, process: usize) -> f64 {
        self.reports
            .values()
            .filter(|(to, _)| *to == process)
            .map(|(_, event)| match event {
                OrderEvent::Filled { side, quantity, .. } => signed(*side, *quantity),
                _ => 0.0,
            })
            .sum()
    }

    /// Apply everything due by now.
    pub(super) fn catch_up(&mut self) {
        let now = Self::now_ns();
        loop {
            let market_at = self
                .market
                .get(self.market_cursor)
                .map(|event| event.at_ns)
                .filter(|at| *at <= now);
            let request_at = self
                .arrivals
                .keys()
                .next()
                .map(|(at, _)| *at)
                .filter(|at| *at <= now);
            match (market_at, request_at) {
                (Some(market), Some(request)) if market <= request => self.apply_market(),
                (Some(_), None) => self.apply_market(),
                (_, Some(_)) => {
                    let ((at_ns, _), (process, request)) =
                        self.arrivals.pop_first().expect("a request is due");
                    self.apply_request(at_ns, process, request);
                }
                (None, None) => return,
            }
        }
    }

    fn send(&mut self, process: usize, request: Request) {
        let now = Self::now_ns();
        self.catch_up();
        self.sequence += 1;
        let (low, high) = self.plan.latency_ms;
        let latency_ns = self.latency_rng.int(low, high) * 1_000_000;
        // Every draw happens for every request, so a rate changes which
        // requests are slow and nothing else.
        let slow = self.slow_rng.bool(self.plan.slow_rate);
        let (low, high) = self.plan.slow_ms;
        let slow_ns = self.slow_rng.int(low, high.max(low)) * 1_000_000;
        let mut arrival_ns = now + latency_ns;
        if slow {
            arrival_ns += slow_ns;
            self.log.push(format!(
                "{now} slow request lands {}ms late",
                slow_ns / 1_000_000
            ));
        }
        let named = match &request {
            Request::Submit(submit) => vec![submit.internal_order_id.clone()],
            Request::Cancel(id) => vec![id.clone()],
            Request::Replace(replace) => {
                let replacement = replace.replacement();
                vec![replacement.parent.clone(), replacement.child.clone()]
            }
        };
        let named: Vec<Key> = named.into_iter().map(|id| (process, id)).collect();
        let arrival_ns = named
            .iter()
            .filter_map(|key| self.landing_ns.get(key))
            .fold(arrival_ns, |at, landing| at.max(*landing));
        for key in named {
            self.landing_ns.insert(key, arrival_ns);
        }
        self.arrivals
            .insert((arrival_ns, self.sequence), (process, request));
    }

    // The process lifecycle, for restarts.

    /// Whether requests a process sent have yet to land, which startup
    /// refuses to start on: one could place an order after it looked.
    pub(super) fn pending_requests(&self) -> usize {
        self.arrivals.len()
    }

    pub(super) fn resting_keys(&self) -> Vec<Key> {
        self.resting.keys().cloned().collect()
    }

    /// Startup's cancels of `orders`, sent now; returns when the last lands.
    /// Their outcomes go to the process that sent each order, which is dead.
    pub(super) fn startup_cancels(&mut self, orders: &[Key]) -> u64 {
        for (process, id) in orders {
            self.log
                .push(format!("{} startup_cancel {process}:{id}", Self::now_ns()));
            self.send(*process, Request::Cancel(id.clone()));
        }
        self.arrivals
            .keys()
            .next_back()
            .map_or(Self::now_ns(), |(at_ns, _)| *at_ns)
    }

    // The market.

    fn apply_market(&mut self) {
        let market = Rc::clone(&self.market);
        let event = &market[self.market_cursor];
        self.market_cursor += 1;
        if event.instrument != self.traded {
            return;
        }
        match &event.kind {
            MarketEventKind::Book(book) => {
                self.best_bid = book.bids.first().map(|(price, _)| *price);
                self.best_ask = book.asks.first().map(|(price, _)| *price);
                // The book moved through a resting order: someone took it.
                if let Some(ask) = self.best_ask {
                    self.fill_reached(event.at_ns, Side::Buy, ask, f64::INFINITY);
                }
                if let Some(bid) = self.best_bid {
                    self.fill_reached(event.at_ns, Side::Sell, bid, f64::INFINITY);
                }
            }
            MarketEventKind::Trade {
                side,
                price,
                quantity,
                best_after,
            } => {
                // An aggressive sell reaches resting buys at or above its
                // price, an aggressive buy resting sells at or below.
                let resting_side = match side {
                    Side::Buy => {
                        self.best_ask = *best_after;
                        Side::Sell
                    }
                    Side::Sell => {
                        self.best_bid = *best_after;
                        Side::Buy
                    }
                };
                self.fill_reached(event.at_ns, resting_side, *price, *quantity);
            }
        }
    }

    /// Fill resting orders on `side` that `price` reaches, best price then
    /// oldest first, up to `quantity` in all.
    fn fill_reached(&mut self, at_ns: u64, side: Side, price: f64, quantity: f64) {
        let mut reached: Vec<(Key, f64, u64)> = self
            .resting
            .iter()
            .filter(|(_, order)| {
                order.side == side
                    && match side {
                        Side::Buy => order.price >= price,
                        Side::Sell => order.price <= price,
                    }
            })
            .map(|(id, order)| (id.clone(), order.price, order.sequence))
            .collect();
        reached.sort_by(|a, b| {
            let by_price = match side {
                Side::Buy => b.1.total_cmp(&a.1),
                Side::Sell => a.1.total_cmp(&b.1),
            };
            by_price.then(a.2.cmp(&b.2))
        });
        let mut left = quantity;
        for (key, _, _) in reached {
            if left <= 0.0 {
                break;
            }
            let order = self.resting.get_mut(&key).expect("reached orders rest");
            let filled = order.remaining.min(left);
            order.remaining -= filled;
            left -= filled;
            let (side, price, gone) = (order.side, order.price, order.remaining <= 0.0);
            if gone {
                self.resting.remove(&key);
                self.filled.insert(key.clone());
            }
            self.fill(
                at_ns,
                &key,
                side,
                price,
                filled,
                FillLiquidity::Passive,
                gone,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn fill(
        &mut self,
        at_ns: u64,
        (process, id): &Key,
        side: Side,
        price: f64,
        quantity: f64,
        liquidity: FillLiquidity,
        left_book: bool,
    ) {
        self.position += signed(side, quantity);
        self.fills += 1;
        self.log.push(format!(
            "{at_ns} fill {process}:{id} {side:?} {price} {quantity} {liquidity:?}"
        ));
        self.report(
            at_ns,
            *process,
            OrderEvent::Filled {
                timestamp: at_ns,
                internal_order_id: id.clone(),
                fill_id: format!("fill-{}", self.sequence),
                liquidity,
                side,
                price,
                quantity,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book,
            },
        );
    }

    // The strategy's requests.

    fn apply_request(&mut self, at_ns: u64, process: usize, request: Request) {
        match request {
            Request::Submit(submit) => {
                let key = (process, submit.internal_order_id.clone());
                self.log_submit(at_ns, &key, &submit);
                if self.reject_rng.bool(self.plan.reject_rate) {
                    return self.reject(
                        at_ns,
                        &key,
                        RejectReason::Reverted("insufficient balance".to_owned()),
                    );
                }
                self.apply_submit(at_ns, key, submit);
            }
            Request::Cancel(id) => self.apply_cancel(at_ns, (process, id)),
            Request::Replace(replace) => self.apply_replace(at_ns, process, replace),
        }
    }

    fn log_submit(&mut self, at_ns: u64, (process, id): &Key, submit: &SubmitOrderRequest) {
        self.log.push(format!(
            "{at_ns} submit {process}:{id} {:?} {} {} post_only={}",
            submit.side, submit.price, submit.quantity, submit.post_only
        ));
    }

    fn apply_submit(&mut self, at_ns: u64, key: Key, submit: SubmitOrderRequest) {
        let (process, id) = key.clone();
        let crossing_price = match submit.side {
            Side::Buy => self.best_ask.filter(|ask| submit.price >= *ask),
            Side::Sell => self.best_bid.filter(|bid| submit.price <= *bid),
        };
        if crossing_price.is_some() && submit.post_only {
            return self.reject(
                at_ns,
                &key,
                RejectReason::PostOnlyWouldCross("post_only order would cross".to_owned()),
            );
        }
        self.sequence += 1;
        self.log.push(format!("{at_ns} accepted {process}:{id}"));
        self.report(
            at_ns,
            process,
            OrderEvent::Accepted {
                timestamp: at_ns,
                internal_order_id: id.clone(),
                venue_order_id: VenueOrderId::from(format!("sim-{}", self.sequence)),
                transaction_hash: None,
            },
        );
        if let Some(price) = crossing_price {
            self.filled.insert(key.clone());
            return self.fill(
                at_ns,
                &key,
                submit.side,
                price,
                submit.quantity,
                FillLiquidity::Aggressive,
                true,
            );
        }
        if submit.time_in_force == TimeInForce::Ioc {
            self.log.push(format!("{at_ns} expired {process}:{id}"));
            return self.report(
                at_ns,
                process,
                OrderEvent::Expired {
                    timestamp: at_ns,
                    internal_order_id: id,
                    transaction_hash: None,
                },
            );
        }
        self.resting.insert(
            key,
            Resting {
                cancel_refused: false,
                side: submit.side,
                price: submit.price,
                remaining: submit.quantity,
                sequence: self.sequence,
            },
        );
        let resting_on_side = self
            .resting
            .values()
            .filter(|order| order.side == submit.side)
            .count();
        self.safety
            .borrow_mut()
            .on_order_rested(at_ns, process, submit.side, resting_on_side);
    }

    fn apply_cancel(&mut self, at_ns: u64, key: Key) {
        let (process, id) = key.clone();
        self.log.push(format!("{at_ns} cancel {process}:{id}"));
        let reason = if let Some(order) = self.resting.get_mut(&key)
            && !order.cancel_refused
            && self.cancel_reject_rng.bool(self.plan.cancel_reject_rate)
        {
            order.cancel_refused = true;
            RejectReason::Reverted("transient cancel refusal".to_owned())
        } else if self.resting.contains_key(&key) {
            self.resting.remove(&key);
            self.log
                .push(format!("{at_ns} cancel_accepted {process}:{id}"));
            return self.report(
                at_ns,
                process,
                OrderEvent::CancelAccepted {
                    timestamp: at_ns,
                    internal_order_id: id,
                    transaction_hash: None,
                },
            );
        } else if self.filled.contains(&key) {
            RejectReason::OrderAlreadyFilled
        } else {
            RejectReason::OrderNotLive("order not live".to_owned())
        };
        self.log.push(format!(
            "{at_ns} cancel_rejected {process}:{id} reason={reason}"
        ));
        self.report(
            at_ns,
            process,
            OrderEvent::CancelRejected {
                timestamp: at_ns,
                internal_order_id: id,
                reason,
                transaction_hash: None,
            },
        );
    }

    fn apply_replace(&mut self, at_ns: u64, process: usize, replace: ReplaceOrderRequest) {
        let replacement = replace.replacement();
        let (parent, child) = (&replacement.parent, &replacement.child);
        self.log.push(format!(
            "{at_ns} replace {process}:{parent} with {process}:{child}"
        ));
        let parent_key = (process, parent.clone());
        if !self.resting.contains_key(&parent_key) {
            return self.report(at_ns, process, replacement.parent_gone(at_ns, None));
        }
        // A fault reverts the whole request: the parent still rests.
        if self.reject_rng.bool(self.plan.reject_rate) {
            self.log
                .push(format!("{at_ns} replace_rejected {process}:{child}"));
            for event in replacement.rejected(
                at_ns,
                RejectReason::Reverted("transaction reverted".to_owned()),
                None,
            ) {
                self.report(at_ns, process, event);
            }
            return;
        }
        self.resting.remove(&parent_key);
        self.report(
            at_ns,
            process,
            OrderEvent::CancelAccepted {
                timestamp: at_ns,
                internal_order_id: parent.clone(),
                transaction_hash: None,
            },
        );
        let key = (process, replace.submit.internal_order_id.clone());
        self.log_submit(at_ns, &key, &replace.submit);
        self.apply_submit(at_ns, key, replace.submit);
    }

    fn reject(&mut self, at_ns: u64, (process, id): &Key, reason: RejectReason) {
        self.log
            .push(format!("{at_ns} rejected {process}:{id} reason={reason}"));
        self.report(
            at_ns,
            *process,
            OrderEvent::Rejected {
                timestamp: at_ns,
                internal_order_id: id.clone(),
                reason,
                transaction_hash: None,
            },
        );
    }

    // Reports.

    /// Queue `event` for `process`, `report_ms` after it happened and after
    /// every earlier report.
    fn report(&mut self, at_ns: u64, process: usize, event: OrderEvent) {
        let (low, high) = self.plan.report_ms;
        let arrival_ns =
            (at_ns + self.report_rng.int(low, high) * 1_000_000).max(self.last_report_ns);
        self.last_report_ns = arrival_ns;
        self.sequence += 1;
        self.reports
            .insert((arrival_ns, self.sequence), (process, event));
    }

    fn poll(&mut self, process: usize) -> Vec<OrderEvent> {
        self.catch_up();
        let now = Self::now_ns();
        let mut events = Vec::new();
        while let Some(entry) = self.reports.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let (to, event) = entry.remove();
            // A dead process's report goes nowhere.
            if to == process {
                events.push(event);
            }
        }
        events
    }
}

fn signed(side: Side, quantity: f64) -> f64 {
    match side {
        Side::Buy => quantity,
        Side::Sell => -quantity,
    }
}

/// One process's view of the venue.
pub(super) struct SimVenue {
    venue: Rc<RefCell<Venue>>,
    book_truth: Rc<RefCell<BookTruthOracle>>,
    safety: Rc<RefCell<SafetyMonitor>>,
    process: usize,
}

impl SimVenue {
    pub(super) fn new(
        venue: Rc<RefCell<Venue>>,
        book_truth: Rc<RefCell<BookTruthOracle>>,
        safety: Rc<RefCell<SafetyMonitor>>,
        process: usize,
    ) -> Self {
        Self {
            venue,
            book_truth,
            safety,
            process,
        }
    }
}

impl ExecutionVenue for SimVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        let now = Venue::now_ns();
        self.safety
            .borrow_mut()
            .on_submit(now, self.process, &request);
        self.venue
            .borrow_mut()
            .send(self.process, Request::Submit(request));
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        let now = Venue::now_ns();
        self.safety
            .borrow_mut()
            .on_cancel(now, self.process, &request.internal_order_id);
        self.venue
            .borrow_mut()
            .send(self.process, Request::Cancel(request.internal_order_id));
        Ok(())
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        let now = Venue::now_ns();
        self.safety
            .borrow_mut()
            .on_replace(now, self.process, &request);
        self.venue
            .borrow_mut()
            .send(self.process, Request::Replace(request));
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        let events = self.venue.borrow_mut().poll(self.process);
        // An empty poll with nothing in flight comes after the strategy has
        // answered every outcome, so a reprice's overlap must be gone.
        let venue = self.venue.borrow();
        if events.is_empty() && venue.arrivals.is_empty() && venue.reports.is_empty() {
            for side in [Side::Buy, Side::Sell] {
                let resting_on_side = venue
                    .resting
                    .values()
                    .filter(|order| order.side == side)
                    .count();
                self.safety.borrow_mut().on_settled(
                    Venue::now_ns(),
                    self.process,
                    side,
                    resting_on_side,
                );
            }
        }
        drop(venue);
        self.safety
            .borrow_mut()
            .on_venue_poll(self.process, &events);
        events
    }
}

impl LiveVenue for SimVenue {
    fn venue_label(&self) -> String {
        "simulated".to_owned()
    }

    fn gas_spent_mon(&self) -> f64 {
        0.0
    }

    fn on_market_data_packet(
        runner: &mut LiveRunner<Self>,
        packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        runner.venue.book_truth.borrow_mut().before_packet(packet);
        Ok(Vec::new())
    }

    fn after_market_data_packet(&self, engine: &StrategyEngine) {
        self.book_truth
            .borrow_mut()
            .after_packet(&engine.market_data);
    }
}
