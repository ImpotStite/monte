//! Fixed exchange history, variable delivery. The oracle consumes public
//! events and readiness only. It never reads the tracker's order state.
use super::*;
use monte_execution::OrderEvent;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Fact {
    Trade(u64),
    Cancel,
}

#[derive(Debug)]
pub(crate) struct Schedule {
    pages: Vec<Vec<Fact>>,
    reconnect: bool,
}

pub(crate) struct Page<'a> {
    facts: &'a [Fact],
    pub reconnect: bool,
    pub last: bool,
}

impl Page<'_> {
    /// Streaming adapters receive individual messages in delivery order.
    pub(crate) fn deliveries(&self) -> impl Iterator<Item = Fact> + '_ {
        self.facts.iter().copied()
    }

    pub(crate) fn trades(&self) -> impl Iterator<Item = u64> + '_ {
        self.facts.iter().filter_map(|fact| match fact {
            Fact::Trade(id) => Some(*id),
            Fact::Cancel => None,
        })
    }

    pub(crate) fn cancellations(&self) -> impl Iterator<Item = ()> + '_ {
        self.facts
            .iter()
            .filter_map(|fact| matches!(fact, Fact::Cancel).then_some(()))
    }

    pub(crate) fn interrupt(&self, driver: &mut driver::RecoveryDriver) {
        if self.reconnect {
            driver.lost().unwrap();
            driver.reply(Reply::Connected).unwrap();
            // Lose one query reply on the replacement connection.
            driver.reply(Reply::Failed).unwrap();
        }
        assert_eq!(driver.step, Some(Step::Read));
    }
}

// Two distinct equal-size executions followed by cancellation of the
// remainder. All six delivery orders, all four partitions into pages,
// duplicate or single delivery, with or without connection loss.
pub(crate) fn schedules() -> Vec<Schedule> {
    use Fact::*;
    let mut cases = Vec::new();
    for first in [1, 2] {
        for cancel_index in 0..3 {
            let mut facts = vec![Trade(first), Trade(3 - first)];
            facts.insert(cancel_index, Cancel);
            for split in 0..4 {
                for duplicate in [false, true] {
                    let mut pages = vec![vec![]];
                    for (i, fact) in facts.iter().enumerate() {
                        let page = pages.last_mut().unwrap();
                        page.push(*fact);
                        if duplicate {
                            page.push(*fact);
                        }
                        if split & (1 << i) != 0 {
                            pages.push(vec![]);
                        }
                    }
                    for reconnect in [false, true] {
                        cases.push(Schedule {
                            pages: pages.clone(),
                            reconnect,
                        });
                    }
                }
            }
        }
    }
    cases
}

impl Schedule {
    pub(crate) fn pages(&self) -> impl Iterator<Item = Page<'_>> {
        self.pages.iter().enumerate().map(|(i, facts)| Page {
            facts,
            reconnect: self.reconnect,
            last: i + 1 == self.pages.len(),
        })
    }

    // A terminal history row already includes every trade. One publication
    // can cover multiple missing executions, and later rows may be duplicates.
    pub(crate) fn replay_cumulative(
        &self,
        unit: f64,
        mut deliver: impl FnMut(&Page<'_>) -> (Vec<OrderEvent>, bool),
    ) {
        let mut accepted = false;
        let mut expired = false;
        let mut filled = 0.;
        let mut terminal = false;
        for page in self.pages() {
            terminal |= page.cancellations().next().is_some();
            let (events, settled) = deliver(&page);
            for event in events {
                assert_eq!(event.internal_order_id().as_str(), "test");
                assert!(!expired, "event after closure: {self:?}");
                match event {
                    OrderEvent::Accepted { .. } => {
                        assert!(!accepted);
                        accepted = true;
                    }
                    OrderEvent::Filled {
                        quantity,
                        side: Side::Buy,
                        left_book: false,
                        ..
                    } => {
                        assert!(accepted && quantity > 0.);
                        filled += quantity;
                    }
                    OrderEvent::Expired { .. } => {
                        assert!(terminal && (filled - 2. * unit).abs() < 1e-12, "{self:?}");
                        expired = true;
                    }
                    other => panic!("unexpected {other:?} for {self:?}"),
                }
            }
            assert_eq!(terminal, expired, "{self:?}");
            assert_eq!(settled, terminal, "{self:?}");
        }
        assert!(expired);
    }

    pub(crate) fn replay(
        &self,
        id: &str,
        quantity: f64,
        already_accepted: bool,
        mut deliver: impl FnMut(&Page<'_>) -> (Vec<OrderEvent>, bool),
    ) {
        let mut accepted = already_accepted;
        let mut closed = false;
        let mut delivered = BTreeSet::new();
        let mut published = BTreeSet::new();
        for page in self.pages() {
            delivered.extend(page.trades());
            let (events, ready) = deliver(&page);
            for event in events {
                assert_eq!(event.internal_order_id().as_str(), id, "{self:?}");
                match event {
                    OrderEvent::Accepted { .. } => {
                        assert!(!accepted, "duplicate acceptance: {self:?}");
                        accepted = true;
                    }
                    OrderEvent::Filled {
                        fill_id,
                        quantity: actual,
                        side: Side::Buy,
                        ..
                    } => {
                        let trade = fill_id.parse::<u64>().unwrap();
                        assert!(
                            accepted && !closed && delivered.contains(&trade),
                            "{self:?}"
                        );
                        assert!(published.insert(trade), "duplicate fill: {self:?}");
                        assert_eq!(actual, quantity, "{self:?}");
                    }
                    OrderEvent::Expired { .. } => {
                        assert!(
                            !closed && page.last && published.len() == 2,
                            "premature expiry: {self:?}"
                        );
                        closed = true;
                    }
                    other => panic!("unexpected {other:?} for {self:?}"),
                }
            }
            assert_eq!(ready, page.last, "incorrect readiness: {self:?}");
        }
        assert!(
            closed && published == BTreeSet::from([1, 2]),
            "incomplete: {self:?}"
        );
    }
}

// Model-level schedules also exercise shutdown, protection and request
// tokens. The two executions offset exactly. An unchanged account balance
// cannot distinguish a correct replay from dropping both executions.
fn offsetting_history() -> [Fill; 2] {
    [("buy", "B"), ("sell", "S")].map(|(order, trade)| Fill {
        order: order.into(),
        venue: format!("venue-{order}").into(),
        trade: trade.into(),
        quantity: 3,
    })
}

fn evidence(complete: bool) -> Snapshot {
    let history = offsetting_history();
    Snapshot {
        orders: history
            .iter()
            .map(|f| {
                (
                    f.order.clone(),
                    Status::Closed(f.venue.clone(), Some(f.quantity)),
                )
            })
            .collect(),
        fills: if complete { history.to_vec() } else { vec![] },
        // Even a successful query may lag the terminal reports.
        history_complete: true,
        book_empty: Some(true),
        position: Some(7),
        ..Default::default()
    }
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Lost,
    Shutdown,
    Invalidate,
    Timeout,
    ProtectionLost,
}

fn run_interruption(policy: Policy, target: Step, fault: Fault) {
    use super::tests::buy;
    let grouped = matches!(policy, Policy::SweepMarket | Policy::SweepSymbol);
    let (mut m, mut actions) = if grouped {
        RecoveryManager::projected(Config {
            policy,
            rearm: true,
            reconnect_ns: 100,
            settle_ns: 100,
        })
    } else {
        let mut sell = buy("sell");
        sell.side = Side::Sell;
        sell.ioc = true;
        sell.key = 1;
        let mut bid = buy("buy");
        bid.cancel_pending = true;
        RecoveryManager::start(
            Config {
                policy,
                rearm: true,
                reconnect_ns: 100,
                settle_ns: 100,
            },
            0,
            7,
            vec![bid, sell],
            vec![],
        )
    };
    let success = |step| match step {
        Step::Connect => Reply::Connected,
        Step::Read if grouped => Reply::Projection(7),
        Step::Read => Reply::Orders(evidence(true)),
        Step::Position if grouped => Reply::Account {
            position: Some(7),
            book_empty: true,
        },
        Step::Position => Reply::Position(7),
        Step::Arm => Reply::Armed,
        Step::Drain => Reply::Drained,
    };
    let mut injected = false;
    let mut accepted = BTreeSet::new();
    let mut filled = BTreeSet::new();
    let mut closed = BTreeSet::new();
    let mut incomplete = true;
    let mut shutdown = false;
    let mut stopping = false;
    let mut checked = false;
    let mut armed = false;
    let mut verified = false;
    let mut swept = false;
    let mut reconnected = false;
    for now in 1..32 {
        let next = actions.pop().expect("missing recovery decision");
        for action in actions.drain(..) {
            match action {
                Action::Accepted(id, venue) => {
                    assert!(
                        offsetting_history()
                            .iter()
                            .any(|f| f.order == id && f.venue == venue)
                    );
                    assert!(accepted.insert(id));
                }
                Action::Filled(fill) => {
                    assert!(offsetting_history().contains(&fill));
                    assert!(accepted.contains(&fill.order));
                    assert!(filled.insert(fill.order));
                }
                Action::Expired(id) if id.as_str() == "sell" => {
                    assert!(filled.contains(&id));
                    assert!(closed.insert(id));
                }
                Action::Cancel(id, CancelOutcome::Accepted) if id.as_str() == "buy" => {
                    assert!(filled.contains(&id));
                    assert!(closed.insert(id));
                }
                Action::CancelMarket => {
                    assert_ne!(policy, Policy::SweepByKey);
                    swept = true;
                }
                Action::CancelByKey(targets) => {
                    assert_eq!(policy, Policy::SweepByKey);
                    let mut expected = BTreeMap::from([(0, vec!["buy".into()])]);
                    // An IOC needs a cancel only until the venue accepts it,
                    // and never before the read that follows a reconnect.
                    if !reconnected && !accepted.contains(&"sell".into()) {
                        expected.insert(1, vec!["sell".into()]);
                    }
                    assert_eq!(targets, expected);
                    swept = true;
                }
                other => panic!("unexpected event {other:?}"),
            }
        }
        let Action::Request(token, step) = next else {
            assert!(injected, "did not reach {target:?}");
            if stopping {
                assert!(matches!(next, Action::Stop(_)));
            } else {
                assert!(verified && checked);
                if !grouped {
                    assert_eq!(closed.len(), 2);
                }
                if shutdown {
                    assert_eq!(next, Action::ShutdownComplete);
                } else {
                    assert!(armed);
                    assert_eq!(next, Action::Resume);
                }
            }
            if policy != Policy::Keep || shutdown || stopping {
                assert!(swept);
            }
            assert!(m.apply(201, Input::Lost).is_empty());
            return;
        };
        if !injected && step == target {
            injected = true;
            reconnected = false;
            verified = false;
            checked = false;
            armed = false;
            let input = match fault {
                Fault::Lost => Input::Lost,
                Fault::Shutdown => {
                    shutdown = true;
                    Input::Shutdown
                }
                Fault::Invalidate => Input::AccountChanged,
                Fault::Timeout => {
                    stopping = true;
                    Input::Tick
                }
                Fault::ProtectionLost => {
                    stopping = true;
                    Input::ProtectionLost
                }
            };
            actions = m.apply(if stopping { 200 } else { now }, input);
            assert!(
                m.apply(
                    if stopping { 200 } else { now },
                    Input::Reply(token, success(step))
                )
                .is_empty(),
                "superseded reply advanced recovery"
            );
            continue;
        }
        let reply = match step {
            Step::Read if incomplete => {
                incomplete = false;
                if grouped {
                    Reply::Failed
                } else {
                    Reply::Orders(evidence(false))
                }
            }
            Step::Read => {
                verified = true;
                success(step)
            }
            Step::Position => {
                assert!(verified);
                if !grouped {
                    assert_eq!(closed.len(), 2);
                }
                checked = true;
                success(step)
            }
            Step::Arm => {
                assert!(checked && !shutdown);
                armed = true;
                Reply::Armed
            }
            Step::Drain => {
                assert!(armed && !shutdown);
                Reply::Drained
            }
            Step::Connect => Reply::Connected,
        };
        reconnected = step == Step::Connect;
        actions = m.apply(now, Input::Reply(token, reply));
    }
    panic!("complete evidence did not converge: {policy:?} {target:?} {fault:?}");
}

#[test]
fn generated_interruptions_at_each_request() {
    for policy in [
        Policy::Keep,
        Policy::SweepByKey,
        Policy::SweepSingleKey,
        Policy::SweepMarket,
        Policy::SweepSymbol,
    ] {
        for step in [
            Step::Connect,
            Step::Read,
            Step::Position,
            Step::Arm,
            Step::Drain,
        ] {
            for fault in [
                Fault::Lost,
                Fault::Shutdown,
                Fault::Invalidate,
                Fault::Timeout,
                Fault::ProtectionLost,
            ] {
                if matches!(fault, Fault::Invalidate) && step == Step::Connect {
                    continue;
                }
                run_interruption(policy, step, fault);
            }
        }
    }
}

// Exercise a non-flat account and an actual survivor. Compute the result
// from exchange executions, independently of which page delivered them.
#[test]
fn generated_mixed_inventory_and_lost_cancel() {
    use super::tests::{buy, connected, reply};
    for bought in [1, 4, 9] {
        for sold in [1, 4, 10] {
            for mask in 0..16 {
                let mut resting = buy("bid");
                resting.cancel_pending = true;
                let mut ask = buy("ask");
                ask.side = Side::Sell;
                let mut manager = connected(Policy::Keep, vec![resting, ask, buy("refused")]);
                let bid = Fill {
                    order: "bid".into(),
                    venue: "B".into(),
                    trade: "T1".into(),
                    quantity: bought,
                };
                let ask = Fill {
                    order: "ask".into(),
                    venue: "S".into(),
                    trade: "T2".into(),
                    quantity: sold,
                };
                let expected = i128::from(bought) - i128::from(sold);
                let mut events = Vec::new();
                // A truncated first page can contain any subset of the
                // executions and acknowledgments. The final page overlaps.
                let mut partial = Snapshot::default();
                for (index, fill) in [&bid, &ask].into_iter().enumerate() {
                    if mask & (1 << index) != 0 {
                        partial.unattributed.push((
                            fill.venue.clone(),
                            VenueFact::Trade {
                                trade: fill.trade.clone(),
                                quantity: fill.quantity,
                                side: None,
                            },
                        ));
                    }
                    if mask & (4 << index) != 0 {
                        partial
                            .orders
                            .push((fill.order.clone(), Status::Accepted(fill.venue.clone())));
                    }
                }
                let mut first = reply(&mut manager, 2, Reply::Orders(partial));
                assert!(matches!(first.pop(), Some(Action::Request(_, Step::Read))));
                events.extend(first);
                manager.apply(3, Input::Lost);
                reply(&mut manager, 4, Reply::Connected);
                let complete = || Snapshot {
                    orders: vec![
                        ("bid".into(), Status::Open("B".into())),
                        ("bid".into(), Status::Reported(bought)),
                        ("ask".into(), Status::Closed("S".into(), Some(sold))),
                        ("refused".into(), Status::Rejected),
                    ],
                    fills: vec![ask.clone(), bid.clone()],
                    book_empty: Some(false),
                    history_complete: true,
                    ..Default::default()
                };
                let mut second = reply(&mut manager, 5, Reply::Orders(complete()));
                assert!(matches!(
                    second.pop(),
                    Some(Action::Request(_, Step::Position))
                ));
                events.extend(second);
                // Stale inventory requires fresh evidence and cannot release
                // the resting order's lost cancel.
                for (now, response, step) in [
                    (6, Reply::Position(expected + 1), Step::Read),
                    (7, Reply::Orders(complete()), Step::Position),
                    (8, Reply::Position(expected), Step::Drain),
                ] {
                    let actions = reply(&mut manager, now, response);
                    assert!(
                        matches!(actions.as_slice(),[Action::Request(_,s)] if *s==step),
                        "{actions:?}"
                    );
                }
                assert_eq!(
                    reply(&mut manager, 9, Reply::Drained),
                    [
                        Action::Cancel("bid".into(), CancelOutcome::Retryable),
                        Action::Resume,
                    ]
                );
                let mut required = vec![
                    Action::Accepted("bid".into(), "B".into()),
                    Action::Filled(bid),
                    Action::Accepted("ask".into(), "S".into()),
                    Action::Filled(ask),
                    Action::Rejected("refused".into()),
                ];
                if sold < 10 {
                    required.push(Action::Expired("ask".into()));
                }
                assert_eq!(events.len(), required.len(), "{events:?}");
                for event in required {
                    assert!(events.contains(&event), "missing {event:?} in {events:?}");
                }
            }
        }
    }
}
