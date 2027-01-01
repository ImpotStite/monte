use super::*;
use proptest::prelude::*;

fn config(policy: Policy) -> Config {
    Config {
        policy,
        rearm: policy == Policy::SweepMarket,
        reconnect_ns: 100,
        settle_ns: 50,
    }
}

pub(super) fn buy(id: &str) -> Order {
    Order {
        id: id.into(),
        side: Side::Buy,
        quantity: 10,
        fills: FillProgress::default(),
        state: OrderState::Uncertain,
        cancel_pending: false,
        key: 0,
        ioc: false,
    }
}

fn fill(id: &str, trade: &str, quantity: u64) -> Fill {
    Fill {
        order: id.into(),
        venue: id.into(),
        trade: trade.into(),
        quantity,
    }
}

pub(super) fn snapshot(position: i128, orders: Vec<(&str, Status)>) -> Snapshot {
    Snapshot {
        position: Some(position),
        history_complete: true,
        book_empty: Some(!orders.iter().any(|(_, s)| matches!(s, Status::Open(_)))),
        orders: orders
            .into_iter()
            .map(|(id, status)| (id.into(), status))
            .collect(),
        fills: vec![],
        unattributed: vec![],
        ..Default::default()
    }
}

pub(super) fn reply(m: &mut RecoveryManager, now: Timestamp, r: Reply) -> Vec<Action> {
    m.apply(now, Input::Reply(m.sequence, r))
}

pub(super) fn connected(policy: Policy, orders: Vec<Order>) -> RecoveryManager {
    let (mut m, actions) = RecoveryManager::start(config(policy), 0, 0, orders, vec![]);
    assert_eq!(actions, [Action::Request(1, Step::Connect)]);
    let actions = reply(&mut m, 1, Reply::Connected);
    assert_eq!(actions.last(), Some(&Action::Request(2, Step::Read)));
    m
}

#[test]
fn missed_fill_replays_once_while_a_second_submit_is_invisible() {
    let mut m = connected(Policy::Keep, vec![buy("a"), buy("b")]);
    let trade = fill("a", "t", 10);
    let mut read = snapshot(10, vec![]);
    read.fills.push(trade.clone());
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(read)),
        [
            Action::Accepted("a".into(), "a".into()),
            Action::Filled(trade.clone()),
            Action::Request(3, Step::Read)
        ]
    );
    assert_eq!(
        m.apply(3, Input::Submit("stale".into())),
        [Action::RefuseSubmit("stale".into())]
    );
    assert_eq!(
        m.apply(3, Input::Cancel("b".into())),
        [Action::RefuseCancel("b".into())]
    );
    let mut read = snapshot(10, vec![("b", Status::Open("b".into()))]);
    read.fills.push(trade);
    assert_eq!(
        reply(&mut m, 4, Reply::Snapshot(read)),
        [
            Action::Accepted("b".into(), "b".into()),
            Action::Request(4, Step::Drain)
        ]
    );
    assert_eq!(reply(&mut m, 5, Reply::Drained), [Action::Resume]);
    assert_eq!(m.ledger.position, 10);
}

#[test]
fn lost_cancel_releases_open_order_or_settles_after_the_final_fill() {
    let mut order = buy("a");
    order.state = OrderState::Accepted("a".into());
    order.cancel_pending = true;
    let mut m = connected(Policy::Keep, vec![order]);
    let read = snapshot(0, vec![("a", Status::Open("a".into()))]);
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(read)),
        [Action::Request(3, Step::Drain)]
    );
    assert!(m.ledger.orders[&Id::from("a")].cancel_pending);
    assert_eq!(
        reply(&mut m, 3, Reply::Drained),
        [
            Action::Cancel("a".into(), CancelOutcome::Retryable),
            Action::Resume
        ]
    );
    assert!(!m.ledger.orders[&Id::from("a")].cancel_pending);

    let mut order = buy("b");
    order.cancel_pending = true;
    let mut m = connected(Policy::Keep, vec![order]);
    let closed = || snapshot(4, vec![("b", Status::Closed("b".into(), Some(4)))]);
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(closed())),
        [
            Action::Accepted("b".into(), "b".into()),
            Action::Request(3, Step::Read)
        ]
    );
    let mut read = closed();
    let trade = fill("b", "t", 4);
    read.fills.push(trade.clone());
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(read)),
        [
            Action::Filled(trade),
            Action::Cancel("b".into(), CancelOutcome::Accepted),
            Action::Request(4, Step::Drain)
        ]
    );
    assert!(
        m.apply(4, Input::Acknowledged("b".into(), "b".into()))
            .is_empty()
    );
    assert!(!m.ledger.orders[&Id::from("b")].active());
}

#[test]
fn shutdown_interrupts_retries_and_invalidates_stale_success() {
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    assert_eq!(
        reply(&mut m, 2, Reply::Failed),
        [Action::Request(3, Step::Read)]
    );
    assert_eq!(
        m.apply(3, Input::Shutdown),
        [Action::CancelMarket, Action::Request(4, Step::Read)]
    );
    assert!(
        m.apply(4, Input::Reply(3, Reply::Snapshot(snapshot(0, vec![]))))
            .is_empty()
    );
    let late = snapshot(0, vec![("a", Status::Open("a".into()))]);
    assert_eq!(
        reply(&mut m, 5, Reply::Snapshot(late)),
        [
            Action::Accepted("a".into(), "a".into()),
            Action::CancelMarket,
            Action::Request(5, Step::Read)
        ]
    );
    let closed = snapshot(0, vec![("a", Status::Closed("a".into(), Some(0)))]);
    assert_eq!(
        reply(&mut m, 6, Reply::Snapshot(closed)),
        [Action::Expired("a".into()), Action::ShutdownComplete]
    );
    assert!(m.apply(7, Input::Lost).is_empty());
}

#[test]
fn lighter_split_keys_cancel_uncertain_iocs_but_not_unsent_or_accepted_ones() {
    let mut other = buy("other");
    other.key = 1;
    let mut ioc = buy("ioc");
    ioc.ioc = true;
    ioc.key = 1;
    let mut accepted = buy("accepted");
    accepted.ioc = true;
    accepted.key = 1;
    accepted.state = OrderState::Accepted("accepted".into());
    let mut queued = buy("queued");
    queued.state = OrderState::Queued;
    let (mut m, actions) = RecoveryManager::start(
        config(Policy::SweepByKey),
        0,
        0,
        vec![queued, buy("a"), other, ioc, accepted],
        vec![],
    );
    assert_eq!(
        actions,
        [
            Action::RefuseSubmit("queued".into()),
            Action::Request(1, Step::Connect)
        ]
    );
    assert_eq!(
        m.apply(0, Input::Cancel("a".into())),
        [Action::CoverCancel("a".into())]
    );
    assert_eq!(m.pending_sweep(), None);
    let targets = BTreeMap::from([(0, vec!["a".into()]), (1, vec!["other".into()])]);
    assert_eq!(
        reply(&mut m, 1, Reply::Connected),
        [
            Action::CancelByKey(targets.clone()),
            Action::Request(2, Step::Read)
        ]
    );
    // A refused IOC cancel must not hold up the first read, even a slow one.
    assert_eq!(m.pending_sweep(), Some(Action::CancelByKey(targets)));
    let mut read = snapshot(0, vec![]);
    read.history_complete = false;
    let targets = BTreeMap::from([
        (0, vec!["a".into()]),
        (1, vec!["ioc".into(), "other".into()]),
    ]);
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(read)),
        [Action::CancelByKey(targets), Action::Request(3, Step::Read)]
    );
    let mut read = snapshot(
        10,
        vec![
            ("a", Status::Closed("a".into(), Some(0))),
            ("other", Status::Rejected),
            ("accepted", Status::Closed("accepted".into(), Some(0))),
        ],
    );
    read.fills.push(fill("ioc", "t", 10));
    let actions = reply(&mut m, 3, Reply::Snapshot(read));
    assert!(actions.contains(&Action::Cancel("a".into(), CancelOutcome::Accepted)));
    assert!(actions.contains(&Action::Rejected("other".into())));
    assert_eq!(m.pending_sweep(), None);
    assert_eq!(m.ledger.position, 10);
    assert_eq!(m.pending, Some(Step::Drain));
}

#[test]
fn hyperliquid_flat_position_does_not_replace_history_or_final_sweep() {
    let mut sell = buy("sell");
    sell.side = Side::Sell;
    let mut m = connected(Policy::SweepMarket, vec![buy("buy"), sell]);
    let mut read = snapshot(0, vec![]);
    read.fills = vec![fill("buy", "x", 10), fill("sell", "y", 10)];
    read.history_complete = false;
    let actions = reply(&mut m, 49, Reply::Snapshot(read));
    assert!(actions.ends_with(&[Action::CancelMarket, Action::Request(3, Step::Read)]));
    let mut read = snapshot(0, vec![]);
    read.position = None;
    read.book_empty = Some(false);
    assert_eq!(
        reply(&mut m, 50, Reply::Snapshot(read)),
        [Action::CancelMarket, Action::Request(4, Step::Read)]
    );
    let mut read = snapshot(0, vec![]);
    read.book_empty = None;
    assert_eq!(
        reply(&mut m, 60, Reply::Snapshot(read)),
        [Action::Request(5, Step::Read)]
    );
    assert_eq!(
        reply(&mut m, 70, Reply::Snapshot(snapshot(0, vec![]))),
        [Action::Request(6, Step::Arm)]
    );
    assert_eq!(
        reply(&mut m, 71, Reply::Armed),
        [Action::Request(7, Step::Drain)]
    );
    assert_eq!(
        m.apply(72, Input::Submit("queued".into())),
        [Action::RefuseSubmit("queued".into())]
    );
    assert_eq!(reply(&mut m, 73, Reply::Drained), [Action::Resume]);
}

#[test]
fn another_disconnect_cannot_reset_the_budget_or_accept_stale_replies() {
    let mut m = connected(Policy::SweepMarket, vec![buy("a")]);
    assert_eq!(
        m.apply(48, Input::Lost),
        [Action::Request(3, Step::Connect)]
    );
    assert!(
        m.apply(49, Input::Reply(2, Reply::Snapshot(snapshot(0, vec![]))))
            .is_empty()
    );
    reply(&mut m, 50, Reply::Connected);
    assert!(matches!(
        m.apply(51, Input::Tick).as_slice(),
        [Action::CancelMarket, Action::Stop(_)]
    ));
    assert!(m.apply(52, Input::Shutdown).is_empty());
}

#[test]
fn conflicting_replay_or_lost_protection_stops_trading() {
    let mut order = buy("a");
    order.fills.execute(order.quantity, 2).unwrap();
    let (mut m, _) = RecoveryManager::start(
        config(Policy::Keep),
        0,
        2,
        vec![order],
        vec![fill("a", "t", 2)],
    );
    assert!(m.apply(1, Input::Trade(fill("a", "t", 2))).is_empty());
    assert!(matches!(
        m.apply(2, Input::Trade(fill("a", "t", 3))).as_slice(),
        [Action::CancelMarket, Action::Stop(_)]
    ));
    let mut m = connected(Policy::SweepMarket, vec![]);
    assert!(matches!(
        m.apply(2, Input::ProtectionLost).as_slice(),
        [Action::CancelMarket, Action::Stop(_)]
    ));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]
    #[test]
    fn replay_is_idempotent_across_disconnects_and_failed_reads(
        steps in proptest::collection::vec(0u8..=14, 1..50)
    ) {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let mut trades = BTreeSet::new();
        for (i, step) in steps.into_iter().enumerate() {
            let now = i as u64 + 1;
            let input = match step {
                0..=9 => Input::Trade(fill("a", &step.to_string(), 1)),
                10 => Input::Lost,
                11 => Input::Reply(m.sequence, Reply::Failed),
                12 => Input::Reply(m.sequence - 1, Reply::Drained),
                13 => Input::Submit("blocked".into()),
                _ if m.pending == Some(Step::Connect) => Input::Reply(m.sequence, Reply::Connected),
                _ => Input::Reply(m.sequence, Reply::Snapshot(Snapshot::default())),
            };
            let actions = m.apply(now, input);
            let fresh = step < 10 && trades.insert(step);
            prop_assert_eq!(actions.iter().filter(|a| matches!(a, Action::Filled(_))).count(), usize::from(fresh));
            prop_assert_eq!(m.ledger.position, trades.len() as i128);
            prop_assert!(!m.done);
        }
        let actions = m.apply(51, Input::Tick);
        prop_assert!(matches!(actions.last(), Some(Action::Stop(_))));
    }
}

#[test]
fn lighter_single_key_sweeps_but_does_not_infer_rejection_from_absence() {
    let (mut m, _) =
        RecoveryManager::start(config(Policy::SweepSingleKey), 0, 0, vec![buy("a")], vec![]);
    assert_eq!(
        reply(&mut m, 1, Reply::Connected),
        [Action::CancelMarket, Action::Request(2, Step::Read)]
    );
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(snapshot(0, vec![]))),
        [Action::CancelMarket, Action::Request(3, Step::Read)]
    );
    assert!(matches!(
        m.apply(51, Input::Tick).last(),
        Some(Action::Stop(_))
    ));
}

#[test]
fn hyperliquid_late_open_invalidates_rearm_and_gets_an_immediate_cancel() {
    let mut m = connected(Policy::SweepMarket, vec![]);
    reply(&mut m, 2, Reply::Snapshot(snapshot(0, vec![])));
    assert_eq!(m.pending, Some(Step::Arm));
    assert_eq!(
        m.apply(3, Input::UnexpectedOpen("late".into())),
        [
            Action::CancelVenueOrder("late".into()),
            Action::Request(4, Step::Read)
        ]
    );
    assert!(m.apply(4, Input::Reply(3, Reply::Armed)).is_empty());
    let mut read = snapshot(0, vec![]);
    read.canceled_untracked.insert("other".into());
    assert_eq!(
        reply(&mut m, 5, Reply::Snapshot(read)),
        [Action::CancelMarket, Action::Request(5, Step::Read)]
    );
    let mut read = snapshot(0, vec![]);
    read.canceled_untracked.insert("late".into());
    assert_eq!(
        reply(&mut m, 6, Reply::Snapshot(read)),
        [Action::Request(6, Step::Arm)]
    );
    assert!(matches!(
        reply(&mut m, 7, Reply::Failed).last(),
        Some(Action::Stop(_))
    ));
}

#[test]
fn terminal_evidence_survives_stale_open_and_missing_history_on_the_next_poll() {
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let closed = snapshot(0, vec![("a", Status::Closed("a".into(), Some(3)))]);
    reply(&mut m, 2, Reply::Snapshot(closed));
    let stale = snapshot(0, vec![("a", Status::Open("a".into()))]);
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(stale)),
        [Action::Request(4, Step::Read)]
    );
    let trade = fill("a", "late", 3);
    assert_eq!(
        m.apply(4, Input::Trade(trade.clone())),
        [
            Action::Filled(trade),
            Action::Expired("a".into()),
            Action::Request(5, Step::Read)
        ]
    );
    assert_eq!(
        reply(&mut m, 5, Reply::Snapshot(snapshot(3, vec![]))),
        [Action::Request(6, Step::Drain)]
    );
}

#[test]
fn never_guess_between_two_candidates_for_one_venue_id() {
    let mut m = connected(Policy::SweepMarket, vec![buy("a"), buy("b")]);
    let read = snapshot(
        0,
        vec![
            ("a", Status::Open("same".into())),
            ("b", Status::Open("same".into())),
        ],
    );
    let actions = reply(&mut m, 2, Reply::Snapshot(read));
    assert!(matches!(actions.last(), Some(Action::Stop(_))));
    assert!(matches!(
        actions.as_slice(),
        [Action::CancelMarket, Action::Stop(_)]
    ));
}

#[test]
fn extended_trade_during_rearm_invalidates_the_position_check() {
    let mut cfg = config(Policy::Keep);
    cfg.rearm = true;
    let (mut m, _) = RecoveryManager::start(cfg, 0, 0, vec![buy("a")], vec![]);
    reply(&mut m, 1, Reply::Connected);
    reply(
        &mut m,
        2,
        Reply::Snapshot(snapshot(0, vec![("a", Status::Open("a".into()))])),
    );
    assert_eq!(m.pending, Some(Step::Arm));
    m.apply(3, Input::Trade(fill("a", "t", 10)));
    assert!(m.apply(4, Input::Reply(3, Reply::Armed)).is_empty());
    reply(&mut m, 5, Reply::Snapshot(snapshot(0, vec![])));
    assert_eq!(m.pending, Some(Step::Read));
    reply(&mut m, 6, Reply::Snapshot(snapshot(10, vec![])));
    assert_eq!(m.pending, Some(Step::Arm));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]
    #[test]
    fn cancel_outcome_and_readiness_follow_independent_evidence(
        policy in prop_oneof![Just(Policy::Keep), Just(Policy::SweepMarket),
            Just(Policy::SweepByKey), Just(Policy::SweepSingleKey)],
        canceled in any::<bool>(),
        history_complete in any::<bool>(),
        position_matches in any::<bool>(),
        book_read in any::<bool>(),
        partial in 0u64..10,
        shutdown in any::<bool>(),
    ) {
        let mut order = buy("a");
        order.cancel_pending = true;
        let mut m = connected(policy, vec![order]);
        if shutdown {
            m.apply(2, Input::Shutdown);
        }
        let status = if canceled {
            Status::Closed("a".into(), Some(partial))
        } else {
            Status::Open("a".into())
        };
        let mut read = snapshot(partial as i128, vec![("a", status)]);
        if partial != 0 {
            read.fills.push(fill("a", "t", partial));
        }
        read.history_complete = history_complete;
        if !position_matches { read.position = Some(-1); }
        if !book_read { read.book_empty = None; }
        let actions = reply(&mut m, 3, Reply::Snapshot(read));
        let can_keep = policy == Policy::Keep && !shutdown;
        prop_assert_eq!(actions.contains(&Action::Cancel("a".into(), CancelOutcome::Accepted)), canceled);
        prop_assert!(!actions.contains(&Action::Cancel("a".into(), CancelOutcome::Retryable)));
        prop_assert_eq!(m.ledger.position, partial as i128);
        let ready = (canceled || can_keep) && history_complete && position_matches && book_read;
        if !ready {
            prop_assert_eq!(m.pending, Some(Step::Read));
            prop_assert!(!m.done);
        } else if shutdown {
            prop_assert_eq!(actions.last(), Some(&Action::ShutdownComplete));
        } else {
            if policy == Policy::SweepMarket {
                prop_assert_eq!(m.pending, Some(Step::Arm));
                reply(&mut m, 4, Reply::Armed);
            }
            let mut expected = vec![];
            if !canceled {
                expected.push(Action::Cancel("a".into(), CancelOutcome::Retryable));
            }
            expected.push(Action::Resume);
            prop_assert_eq!(reply(&mut m, 5, Reply::Drained), expected);
        }
    }
}

#[test]
fn cancellation_during_rearm_or_drain_supersedes_the_open_snapshot() {
    for during_drain in [false, true] {
        let mut order = buy("a");
        order.state = OrderState::Accepted("v".into());
        order.cancel_pending = true;
        let mut m = connected(Policy::Keep, vec![order]);
        m.config.rearm = true;
        let open = snapshot(0, vec![("a", Status::Open("v".into()))]);
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(open)),
            [Action::Request(3, Step::Arm)]
        );
        let stale = if during_drain {
            assert_eq!(
                reply(&mut m, 3, Reply::Armed),
                [Action::Request(4, Step::Drain)]
            );
            Input::Reply(4, Reply::Drained)
        } else {
            Input::Reply(3, Reply::Armed)
        };
        let token = m.sequence + 1;
        assert_eq!(
            m.apply(4, Input::AccountChanged),
            [Action::Request(token, Step::Read)]
        );
        assert!(m.apply(5, stale).is_empty());
        let closed = snapshot(0, vec![("a", Status::Closed("v".into(), Some(0)))]);
        assert_eq!(
            reply(&mut m, 6, Reply::Snapshot(closed)),
            [
                Action::Cancel("a".into(), CancelOutcome::Accepted),
                Action::Request(token + 1, Step::Arm)
            ]
        );
        reply(&mut m, 7, Reply::Armed);
        assert_eq!(reply(&mut m, 8, Reply::Drained), [Action::Resume]);
    }
}

#[test]
fn fully_executed_cancel_waits_for_missing_trades_without_releasing_a_retry() {
    let mut order = buy("a");
    order.state = OrderState::Accepted("a".into());
    order.cancel_pending = true;
    let mut m = connected(Policy::Keep, vec![order]);
    let closed = || snapshot(10, vec![("a", Status::Closed("a".into(), Some(10)))]);
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(closed())),
        [
            Action::Cancel("a".into(), CancelOutcome::PendingFill),
            Action::Request(3, Step::Read)
        ]
    );
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(closed())),
        [Action::Request(4, Step::Read)]
    );
    let trade = fill("a", "t", 10);
    let mut read = closed();
    read.fills.push(trade.clone());
    assert_eq!(
        reply(&mut m, 4, Reply::Snapshot(read)),
        [Action::Filled(trade), Action::Request(5, Step::Drain)]
    );
    assert_eq!(reply(&mut m, 5, Reply::Drained), [Action::Resume]);
}

#[test]
fn generic_snapshot_cannot_resume_or_finish_kuru2_shutdown() {
    for shutdown in [false, true] {
        let mut m = connected(Policy::Kuru2, vec![]);
        if shutdown {
            m.apply(2, Input::Shutdown);
        }
        let actions = reply(&mut m, 3, Reply::Snapshot(snapshot(0, vec![])));
        assert_eq!(
            actions.last(),
            Some(&Action::Stop("missing finalized KURU2 evidence"))
        );
        assert!(m.done);
    }
}

#[test]
fn full_fill_cannot_hide_contradictory_terminal_evidence() {
    for status in [
        Status::Closed("a".into(), Some(0)),
        Status::Closed("other".into(), Some(10)),
        Status::Rejected,
    ] {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let mut read = snapshot(10, vec![("a", status)]);
        read.fills = vec![fill("a", "first", 4), fill("a", "last", 6)];
        assert!(matches!(
            reply(&mut m, 2, Reply::Snapshot(read)).as_slice(),
            [Action::CancelMarket, Action::Stop(_)]
        ));
        assert_eq!(m.ledger.position, 0);
    }
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let mut read = snapshot(10, vec![("a", Status::Closed("a".into(), Some(10)))]);
    let trade = fill("a", "t", 10);
    read.fills = vec![trade.clone(), trade.clone()];
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(read)),
        [
            Action::Accepted("a".into(), "a".into()),
            Action::Filled(trade),
            Action::Request(3, Step::Drain)
        ]
    );
}

#[test]
fn prior_fills_reserve_both_order_ids_across_reconnects() {
    let prior = fill("a", "t", 10);
    let (mut m, _) =
        RecoveryManager::start(config(Policy::Keep), 0, 10, vec![buy("b")], vec![prior]);
    reply(&mut m, 1, Reply::Connected);
    let stale = snapshot(10, vec![("b", Status::Open("a".into()))]);
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(stale)),
        [
            Action::CancelMarket,
            Action::Stop("ambiguous venue order ID")
        ]
    );

    // Several trades and the original acceptance may all agree on one binding.
    let mut order = buy("a");
    order.state = OrderState::Accepted("a".into());
    order.fills.execute(order.quantity, 3).unwrap();
    let (mut m, actions) = RecoveryManager::start(
        config(Policy::Keep),
        0,
        3,
        vec![order],
        vec![fill("a", "x", 1), fill("a", "y", 2)],
    );
    assert_eq!(actions, [Action::Request(1, Step::Connect)]);
    reply(&mut m, 1, Reply::Connected);
    let open = snapshot(3, vec![("a", Status::Open("a".into()))]);
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(open)),
        [Action::Request(3, Step::Drain)]
    );

    let mut order = buy("a");
    order.fills.execute(order.quantity, 1).unwrap();
    let (mut m, _) = RecoveryManager::start(
        config(Policy::Keep),
        0,
        1,
        vec![order],
        vec![fill("a", "x", 1)],
    );
    assert_eq!(
        m.apply(1, Input::Acknowledged("a".into(), "other".into())),
        [
            Action::CancelMarket,
            Action::Stop("conflicting venue order ID")
        ]
    );
}

#[test]
fn split_key_startup_failure_sweeps_all_eligible_orders() {
    for bad_history in [true, false] {
        let mut first = buy("first");
        first.state = OrderState::Accepted("v".into());
        let mut second = buy("second");
        let mut last = buy("last");
        last.key = 1;
        let mut queued = buy("queued");
        queued.state = OrderState::Queued;
        let mut ioc = buy("ioc");
        ioc.ioc = true;
        let prior = if bad_history {
            vec![fill("a", "x", 1), fill("a", "x", 2)]
        } else {
            second.state = OrderState::Accepted("v".into());
            vec![]
        };
        let (m, actions) = RecoveryManager::start(
            config(Policy::SweepByKey),
            0,
            0,
            vec![first, second, queued, ioc, last],
            prior,
        );
        assert!(m.done);
        assert_eq!(
            actions,
            [
                Action::CancelByKey(BTreeMap::from([
                    (0, vec!["first".into(), "ioc".into(), "second".into()]),
                    (1, vec!["last".into()]),
                ])),
                Action::Stop(if bad_history {
                    "conflicting prior fill"
                } else {
                    "ambiguous venue order ID"
                })
            ]
        );
    }
}

#[test]
fn hyperliquid_repeats_sweeps_while_reads_fail() {
    let mut m = connected(Policy::SweepMarket, vec![buy("late")]);
    for now in 2..=4 {
        assert_eq!(
            reply(&mut m, now, Reply::Failed),
            [Action::CancelMarket, Action::Request(now + 1, Step::Read)]
        );
    }
    let read = snapshot(0, vec![("late", Status::Closed("v".into(), Some(0)))]);
    assert_eq!(
        reply(&mut m, 5, Reply::Snapshot(read)),
        [
            Action::Accepted("late".into(), "v".into()),
            Action::Expired("late".into()),
            Action::Request(6, Step::Arm)
        ]
    );
}

#[test]
fn hyperliquid_final_poll_can_settle_before_position_confirmation() {
    let mut m = connected(Policy::SweepMarket, vec![buy("a")]);
    let mut read = snapshot(10, vec![]);
    read.position = None;
    let trade = fill("a", "t", 10);
    read.fills.push(trade.clone());
    assert_eq!(
        reply(&mut m, 51, Reply::Snapshot(read)),
        [
            Action::Accepted("a".into(), "a".into()),
            Action::Filled(trade),
            Action::Request(3, Step::Read)
        ]
    );
    assert_eq!(m.position_deadline, Some(101));
    assert_eq!(
        reply(&mut m, 98, Reply::Snapshot(snapshot(10, vec![]))),
        [Action::Request(4, Step::Arm)]
    );
    reply(&mut m, 99, Reply::Armed);
    assert_eq!(reply(&mut m, 100, Reply::Drained), [Action::Resume]);
}

#[test]
fn hyperliquid_deadline_does_not_extend_unsettled_or_hung_reads() {
    for (now, input) in [
        (51, Input::Tick),
        (51, Input::Reply(2, Reply::Snapshot(snapshot(0, vec![])))),
        (51, Input::Reply(1, Reply::Snapshot(snapshot(0, vec![])))),
        (52, Input::Reply(2, Reply::Snapshot(snapshot(0, vec![])))),
    ] {
        let mut m = connected(Policy::SweepMarket, vec![buy("a")]);
        assert_eq!(
            m.apply(now, input),
            [
                Action::CancelMarket,
                Action::Stop("recovery deadline exceeded")
            ]
        );
        assert_eq!(m.position_deadline, None);
    }
}

#[test]
fn terminal_evidence_is_checked_across_polls_and_during_shutdown() {
    for shutdown in [false, true] {
        for status in [
            Status::Closed("a".into(), Some(0)),
            Status::Closed("other".into(), Some(10)),
            Status::Rejected,
        ] {
            let mut m = connected(Policy::Keep, vec![buy("a")]);
            m.apply(2, Input::Trade(fill("a", "t", 10)));
            if shutdown {
                m.apply(3, Input::Shutdown);
            }
            let read = snapshot(10, vec![("a", status)]);
            assert!(matches!(
                reply(&mut m, 4, Reply::Snapshot(read)).as_slice(),
                [Action::CancelMarket, Action::Stop(_)]
            ));
            assert!(reply(&mut m, 5, Reply::Drained).is_empty());
        }
    }
}

#[test]
fn acceptance_and_rejection_conflict_in_either_order() {
    let ack = || Input::Acknowledged("a".into(), "v".into());
    let rejection = || Reply::Snapshot(snapshot(0, vec![("a", Status::Rejected)]));
    for accepted_first in [false, true] {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let conflict = if accepted_first {
            assert_eq!(
                m.apply(2, ack()),
                [Action::Accepted("a".into(), "v".into())]
            );
            reply(&mut m, 3, rejection())
        } else {
            assert_eq!(
                reply(&mut m, 2, rejection()),
                [
                    Action::Rejected("a".into()),
                    Action::Request(3, Step::Drain)
                ]
            );
            m.apply(3, ack())
        };
        assert!(matches!(
            conflict.as_slice(),
            [Action::CancelMarket, Action::Stop(_)]
        ));
        assert!(reply(&mut m, 4, Reply::Drained).is_empty());
    }
}

#[test]
fn duplicate_reports_cannot_reopen_or_recancel_completed_orders() {
    let mut m = connected(Policy::SweepByKey, vec![buy("a"), buy("b")]);
    let read = || {
        Reply::Snapshot(snapshot(
            0,
            vec![
                ("a", Status::Closed("v".into(), Some(0))),
                ("b", Status::Rejected),
            ],
        ))
    };
    assert_eq!(
        reply(&mut m, 2, read()),
        [
            Action::Accepted("a".into(), "v".into()),
            Action::Expired("a".into()),
            Action::Rejected("b".into()),
            Action::Request(3, Step::Drain)
        ]
    );
    assert!(
        m.apply(3, Input::Acknowledged("a".into(), "v".into()))
            .is_empty()
    );
    assert_eq!(
        m.apply(4, Input::Cancel("a".into())),
        [Action::RefuseCancel("a".into())]
    );
    assert_eq!(
        m.apply(5, Input::Shutdown),
        [Action::Request(4, Step::Read)]
    );
    assert_eq!(reply(&mut m, 6, read()), [Action::ShutdownComplete]);
}

#[test]
fn fill_and_closure_converge_across_stream_and_snapshot_boundaries() {
    for quantity in 1..=10 {
        let trade = fill("a", "t", quantity);
        let closed = || {
            snapshot(
                i128::from(quantity),
                vec![("a", Status::Closed("a".into(), Some(quantity)))],
            )
        };
        let mut expected = vec![
            Action::Accepted("a".into(), "a".into()),
            Action::Filled(trade.clone()),
        ];
        if quantity < 10 {
            expected.push(Action::Expired("a".into()));
        }
        expected.push(Action::Resume);
        for first in [
            None,
            Some(Input::Trade(trade.clone())),
            Some(Input::Reply(2, Reply::Snapshot(closed()))),
        ] {
            let mut m = connected(Policy::Keep, vec![buy("a")]);
            let mut actions = first.map(|input| m.apply(2, input)).unwrap_or_default();
            let mut read = closed();
            read.fills.push(trade.clone());
            actions.extend(reply(&mut m, 3, Reply::Snapshot(read)));
            assert_eq!(m.pending, Some(Step::Drain));
            actions.extend(reply(&mut m, 4, Reply::Drained));
            actions.retain(|action| !matches!(action, Action::Request(..)));
            assert_eq!(actions, expected);
            assert_eq!(m.ledger.position, i128::from(quantity));
        }
    }
}

#[test]
fn hyperliquid_in_flight_poll_can_finish_after_the_retry_budget() {
    let mut m = connected(Policy::SweepMarket, vec![buy("a")]);
    let mut read = snapshot(10, vec![]);
    read.fills.push(fill("a", "t", 10));
    read.position = None;
    assert_eq!(
        reply(&mut m, 55, Reply::Snapshot(read)).last(),
        Some(&Action::Request(3, Step::Read))
    );
    assert_eq!(m.position_deadline, Some(105));
    assert_eq!(
        reply(&mut m, 56, Reply::Snapshot(snapshot(10, vec![]))),
        [Action::Request(4, Step::Arm)]
    );
}

#[test]
fn historical_reports_must_match_prior_fills_even_without_an_outstanding_order() {
    let start = || {
        let (mut m, _) = RecoveryManager::start(
            config(Policy::Keep),
            0,
            10,
            vec![],
            vec![fill("a", "t", 10)],
        );
        reply(&mut m, 1, Reply::Connected);
        m
    };
    for (id, venue) in [("a", "wrong"), ("wrong", "a")] {
        for report in [
            Input::Acknowledged(id.into(), venue.into()),
            Input::Reply(
                2,
                Reply::Snapshot(snapshot(
                    10,
                    vec![(id, Status::Closed(venue.into(), Some(10)))],
                )),
            ),
        ] {
            let mut m = start();
            assert!(matches!(
                m.apply(2, report).as_slice(),
                [Action::CancelMarket, Action::Stop(_)]
            ));
        }
    }
    let mut m = start();
    assert!(
        m.apply(2, Input::Acknowledged("a".into(), "a".into()))
            .is_empty()
    );
    let read = snapshot(10, vec![("a", Status::Closed("a".into(), Some(10)))]);
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(read)),
        [Action::Request(3, Step::Drain)]
    );
    assert_eq!(reply(&mut m, 4, Reply::Drained), [Action::Resume]);
}

#[test]
fn hyperliquid_shutdown_requires_confirmation_for_each_unexpected_order() {
    let mut m = connected(Policy::SweepMarket, vec![]);
    m.apply(2, Input::UnexpectedOpen("a".into()));
    m.apply(3, Input::UnexpectedOpen("b".into()));
    m.apply(4, Input::Shutdown);
    for (now, venue) in [(5, "a"), (6, "b")] {
        let mut read = snapshot(0, vec![]);
        read.canceled_untracked.insert(venue.into());
        let actions = reply(&mut m, now, Reply::Snapshot(read));
        if venue == "a" {
            assert_eq!(
                actions,
                [Action::CancelMarket, Action::Request(6, Step::Read)]
            );
        } else {
            assert_eq!(actions, [Action::ShutdownComplete]);
        }
    }
}

#[test]
fn separate_position_check_requires_fresh_settled_orders_and_current_token() {
    let mut m = connected(Policy::Keep, vec![buy("order")]);
    m.config.rearm = true;
    let read = || {
        Reply::Orders(Snapshot {
            history_complete: true,
            book_empty: Some(false),
            orders: vec![("order".into(), Status::Open("42".into()))],
            ..Snapshot::default()
        })
    };
    assert_eq!(
        reply(&mut m, 2, Reply::Orders(snapshot(0, vec![]))),
        [Action::Request(3, Step::Read)]
    );
    assert_eq!(
        reply(&mut m, 3, read()),
        [
            Action::Accepted("order".into(), "42".into()),
            Action::Request(4, Step::Position),
        ]
    );
    assert_eq!(
        m.apply(4, Input::AccountChanged),
        [Action::Request(5, Step::Read)]
    );
    assert!(m.apply(5, Input::Reply(4, Reply::Position(0))).is_empty());
    assert_eq!(
        reply(&mut m, 6, read()),
        [Action::Request(6, Step::Position)]
    );
    assert_eq!(
        reply(&mut m, 7, Reply::Position(1)),
        [Action::Request(7, Step::Read)]
    );
    assert_eq!(
        reply(&mut m, 8, read()),
        [Action::Request(8, Step::Position)]
    );
    assert_eq!(
        reply(&mut m, 9, Reply::Position(0)),
        [Action::Request(9, Step::Arm)]
    );
    assert_eq!(
        reply(&mut m, 10, Reply::Armed),
        [Action::Request(10, Step::Drain)]
    );
    assert_eq!(reply(&mut m, 11, Reply::Drained), [Action::Resume]);
}

#[test]
fn published_closure_waits_for_accounting_without_another_terminal_event() {
    for total in [None, Some(4)] {
        let mut order = buy("a");
        if let Some(qty) = total {
            order.fills.observe(order.quantity, qty, true).unwrap();
        }
        order.state = OrderState::Closed {
            venue: "a".into(),
            published: true,
        };
        let mut m = connected(Policy::Keep, vec![order]);
        let mut read = snapshot(4, vec![]);
        let trade = fill("a", "t", 4);
        read.fills.push(trade.clone());
        let next = if total.is_some() {
            Step::Drain
        } else {
            Step::Read
        };
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(read)),
            [Action::Filled(trade), Action::Request(3, next)]
        );
        if total.is_none() {
            let closed = snapshot(4, vec![("a", Status::Closed("a".into(), Some(4)))]);
            assert_eq!(
                reply(&mut m, 3, Reply::Snapshot(closed)),
                [Action::Request(4, Step::Drain)]
            );
        }
        assert_eq!(reply(&mut m, 4, Reply::Drained), [Action::Resume]);
    }
}

#[test]
fn same_batch_open_and_terminal_observations_are_order_independent() {
    for reverse in [false, true] {
        for rejected in [false, true] {
            let terminal = if rejected {
                Status::Rejected
            } else {
                Status::Closed("v".into(), Some(0))
            };
            let mut reports = vec![("a", Status::Open("v".into())), ("a", terminal)];
            if reverse {
                reports.reverse();
            }
            let mut m = connected(Policy::Keep, vec![buy("a")]);
            let actions = reply(&mut m, 2, Reply::Snapshot(snapshot(0, reports)));
            if rejected {
                assert!(matches!(
                    actions.as_slice(),
                    [Action::CancelMarket, Action::Stop(_)]
                ));
            } else {
                assert_eq!(
                    actions,
                    [
                        Action::Accepted("a".into(), "v".into()),
                        Action::Expired("a".into()),
                        Action::Request(3, Step::Read),
                    ]
                );
                assert_eq!(
                    reply(&mut m, 3, Reply::Snapshot(snapshot(0, vec![]))),
                    [Action::Request(4, Step::Drain)]
                );
            }
        }
    }
}

#[test]
fn closure_observations_merge_without_losing_the_final_quantity() {
    for first in [None, Some(4)] {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let closed = |qty| snapshot(0, vec![("a", Status::Closed("a".into(), qty))]);
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(closed(first))),
            [
                Action::Accepted("a".into(), "a".into()),
                Action::Request(3, Step::Read)
            ]
        );
        let mut read = closed(if first.is_some() { None } else { Some(4) });
        read.position = Some(4);
        let trade = fill("a", "trade", 4);
        read.fills.push(trade.clone());
        assert_eq!(
            reply(&mut m, 3, Reply::Snapshot(read)),
            [
                Action::Filled(trade),
                Action::Expired("a".into()),
                Action::Request(4, Step::Drain)
            ]
        );
    }
}

#[test]
fn closure_without_size_needs_final_evidence_even_with_a_matching_position() {
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let closed = snapshot(0, vec![("a", Status::Closed("a".into(), None))]);
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(closed)),
        [
            Action::Accepted("a".into(), "a".into()),
            Action::Request(3, Step::Read)
        ]
    );
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(snapshot(0, vec![]))),
        [Action::Request(4, Step::Read)]
    );
    let mut read = snapshot(10, vec![]);
    let trade = fill("a", "trade", 10);
    read.fills.push(trade.clone());
    assert_eq!(
        reply(&mut m, 4, Reply::Snapshot(read)),
        [Action::Filled(trade), Action::Request(5, Step::Drain)]
    );
}

#[test]
fn cumulative_fill_and_final_total_must_agree_in_either_order() {
    for reverse in [false, true] {
        let mut order = buy("a");
        order.cancel_pending = true;
        let mut m = connected(Policy::Keep, vec![order]);
        let mut read = snapshot(
            0,
            vec![
                ("a", Status::Closed("a".into(), Some(0))),
                ("a", Status::Reported(1)),
            ],
        );
        if reverse {
            read.orders.reverse();
        }
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(read)),
            [
                Action::CancelMarket,
                Action::Stop("inconsistent terminal quantity")
            ]
        );
    }
}

#[test]
fn stale_reports_and_duplicate_trades_cannot_erase_a_missing_fill() {
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let open = || ("a", Status::Open("a".into()));
    let mut first = snapshot(3, vec![open(), ("a", Status::Reported(4))]);
    let trade = fill("a", "one", 3);
    first.fills.push(trade.clone());
    assert!(matches!(
        reply(&mut m, 2, Reply::Snapshot(first)).last(),
        Some(Action::Request(_, Step::Read))
    ));
    let mut stale = snapshot(3, vec![open(), ("a", Status::Reported(2))]);
    stale.fills.push(trade);
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(stale)),
        [Action::Request(4, Step::Read)]
    );
    let mut last = snapshot(4, vec![open()]);
    let late = fill("a", "two", 1);
    last.fills.push(late.clone());
    assert_eq!(
        reply(&mut m, 4, Reply::Snapshot(last)),
        [Action::Filled(late), Action::Request(5, Step::Drain)]
    );
}

#[test]
fn rejection_and_positive_cumulative_fills_conflict_before_publication() {
    for reverse in [false, true] {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let mut read = snapshot(0, vec![("a", Status::Rejected), ("a", Status::Reported(1))]);
        if reverse {
            read.orders.reverse();
        }
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(read)),
            [
                Action::CancelMarket,
                Action::Stop("inconsistent terminal quantity")
            ]
        );
    }
}

#[test]
fn an_unattributed_trade_blocks_resume_until_the_same_execution_is_identified() {
    for conflict in [false, true] {
        let mut m = connected(Policy::Keep, vec![buy("a"), buy("b")]);
        let open = || ("b", Status::Open("b".into()));
        let mut page = snapshot(10, vec![]);
        let known = fill("a", "known", 10);
        page.fills.push(known.clone());
        page.unattributed.push((
            "b".into(),
            VenueFact::Trade {
                side: None,
                trade: "pending".into(),
                quantity: 3,
            },
        ));
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(page)),
            [
                Action::Accepted("a".into(), "a".into()),
                Action::Filled(known),
                Action::Request(3, Step::Read)
            ]
        );
        assert_eq!(
            reply(&mut m, 3, Reply::Snapshot(snapshot(10, vec![]))),
            [Action::Request(4, Step::Read)]
        );
        let mut resolved = snapshot(13, vec![open()]);
        let late = fill("b", "pending", if conflict { 4 } else { 3 });
        resolved.fills.push(late.clone());
        let actions = reply(&mut m, 4, Reply::Snapshot(resolved));
        if conflict {
            assert_eq!(
                actions,
                [Action::CancelMarket, Action::Stop("conflicting trade ID")]
            );
        } else {
            assert_eq!(
                actions,
                [
                    Action::Accepted("b".into(), "b".into()),
                    Action::Filled(late),
                    Action::Request(5, Step::Drain)
                ]
            );
        }
    }
}

#[test]
fn pending_trade_contradicts_zero_fill_closure_before_publication() {
    for same_page in [false, true] {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let mut page = snapshot(0, vec![]);
        page.unattributed.push((
            "v".into(),
            VenueFact::Trade {
                side: None,
                trade: "t".into(),
                quantity: 3,
            },
        ));
        if !same_page {
            assert_eq!(
                reply(&mut m, 2, Reply::Snapshot(page)),
                [Action::Request(3, Step::Read)]
            );
            page = snapshot(0, vec![]);
        }
        page.orders
            .push(("a".into(), Status::Closed("v".into(), Some(0))));
        assert!(matches!(
            reply(&mut m, 3, Reply::Snapshot(page)).as_slice(),
            [Action::CancelMarket, Action::Stop(_)]
        ));
    }
}

#[test]
fn binding_resolves_pending_execution_and_closure_without_a_trade_replay() {
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let mut page = snapshot(0, vec![]);
    page.unattributed.push((
        "a".into(),
        VenueFact::Report {
            cumulative: Ok(Some(3)),
            end: Some(OrderEnd::Canceled),
            history: true,
        },
    ));
    page.unattributed.push((
        "a".into(),
        VenueFact::Trade {
            side: None,
            trade: "t".into(),
            quantity: 3,
        },
    ));
    reply(&mut m, 2, Reply::Snapshot(page));
    assert_eq!(
        m.apply(3, Input::Acknowledged("a".into(), "a".into())),
        [
            Action::Accepted("a".into(), "a".into()),
            Action::Filled(fill("a", "t", 3)),
            Action::Expired("a".into()),
            Action::Request(4, Step::Read)
        ]
    );
    assert_eq!(
        reply(&mut m, 4, Reply::Snapshot(snapshot(3, vec![]))),
        [Action::Request(5, Step::Drain)]
    );
}

#[test]
fn late_binding_rejects_invalid_history_before_publishing_a_fill() {
    for via_snapshot in [false, true] {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let mut page = snapshot(0, vec![]);
        page.unattributed.push((
            "a".into(),
            VenueFact::Report {
                cumulative: Err("invalid history"),
                end: None,
                history: true,
            },
        ));
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(page)),
            [Action::Request(3, Step::Read)]
        );
        let trade = fill("a", "t", 10);
        let actions = if via_snapshot {
            let mut page = snapshot(10, vec![]);
            page.fills.push(trade);
            reply(&mut m, 3, Reply::Snapshot(page))
        } else {
            m.apply(3, Input::Trade(trade))
        };
        assert_eq!(
            actions,
            [Action::CancelMarket, Action::Stop("invalid history")]
        );
        assert_eq!(m.ledger.position, 0);
        assert!(!m.tracks_trade("t"));
    }
}

#[test]
fn only_session_evidence_blocks_resume_while_unmatched() {
    for history in [false, true] {
        let mut m = connected(Policy::Keep, vec![]);
        let mut page = snapshot(0, vec![]);
        page.unattributed.push((
            "old".into(),
            VenueFact::Report {
                cumulative: Ok(Some(2)),
                end: None,
                history,
            },
        ));
        let step = if history { Step::Drain } else { Step::Read };
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(page)),
            [Action::Request(3, step)]
        );
    }
}

fn grouped_sweep(rearm: bool) -> RecoveryManager {
    let (mut manager, actions) = RecoveryManager::grouped(100, 50, rearm);
    assert_eq!(actions, [Action::Request(1, Step::Connect)]);
    assert_eq!(
        reply(&mut manager, 1, Reply::Connected),
        [Action::CancelMarket, Action::Request(2, Step::Read)]
    );
    manager
}

fn account(position: Option<i128>, book_empty: bool) -> Reply {
    Reply::Account {
        position,
        book_empty,
    }
}

#[test]
fn grouped_sweep_requires_matching_inventory_and_empty_book_in_one_pass() {
    let mut m = grouped_sweep(true);
    assert_eq!(
        reply(&mut m, 30, Reply::Failed),
        [Action::CancelMarket, Action::Request(3, Step::Read)]
    );
    assert_eq!(
        reply(&mut m, 52, Reply::Projection(-7)),
        [Action::Request(4, Step::Position)]
    );
    assert_eq!(m.deadline(), 102);
    assert_eq!(
        reply(&mut m, 60, account(Some(-7), false)),
        [Action::Request(5, Step::Position)]
    );
    assert_eq!(
        reply(&mut m, 70, account(None, true)),
        [Action::Request(6, Step::Position)]
    );
    assert_eq!(
        reply(&mut m, 80, account(Some(0), true)),
        [Action::Request(7, Step::Position)]
    );
    assert_eq!(
        reply(&mut m, 102, account(Some(-7), true)),
        [Action::Request(8, Step::Arm)]
    );
    assert_eq!(
        reply(&mut m, 103, Reply::Armed),
        [Action::Request(9, Step::Drain)]
    );
    assert_eq!(reply(&mut m, 104, Reply::Drained), [Action::Resume]);
}

#[test]
fn grouped_sweep_socket_loss_invalidates_projection_without_extending_budget() {
    let mut m = grouped_sweep(false);
    reply(&mut m, 2, Reply::Projection(1));
    assert_eq!(m.apply(3, Input::Lost), [Action::Request(4, Step::Connect)]);
    assert!(
        m.apply(4, Input::Reply(3, account(Some(1), true)))
            .is_empty()
    );
    reply(&mut m, 5, Reply::Connected);
    reply(&mut m, 6, Reply::Projection(2));
    assert_eq!(m.deadline(), 52);
    assert_eq!(
        reply(&mut m, 7, account(Some(1), true)),
        [Action::Request(7, Step::Position)]
    );
    assert_eq!(
        reply(&mut m, 8, account(Some(2), true)),
        [Action::Request(8, Step::Drain)]
    );
}

#[test]
fn grouped_sweep_stops_on_incomplete_final_evidence() {
    for evidence in [
        account(None, true),
        account(Some(7), false),
        account(Some(0), true),
    ] {
        let mut m = grouped_sweep(true);
        reply(&mut m, 2, Reply::Projection(7));
        assert_eq!(
            reply(&mut m, 52, evidence),
            [
                Action::CancelMarket,
                Action::Stop("recovery deadline exceeded")
            ]
        );
    }
    let mut m = grouped_sweep(true);
    reply(&mut m, 2, Reply::Failed);
    m.apply(3, Input::Lost);
    reply(&mut m, 4, Reply::Connected);
    assert_eq!(m.deadline(), 51);
    assert_eq!(
        reply(&mut m, 51, Reply::Failed),
        [
            Action::CancelMarket,
            Action::Stop("recovery deadline exceeded")
        ]
    );
}

#[test]
fn accounting_sources_cannot_bypass_each_others_checks() {
    let mut individual = connected(Policy::SweepMarket, vec![buy("a")]);
    let mut grouped = grouped_sweep(false);
    let mut checking = grouped_sweep(true);
    reply(&mut checking, 2, Reply::Projection(0));
    for actions in [
        reply(&mut individual, 3, Reply::Projection(0)),
        reply(&mut grouped, 3, Reply::Snapshot(snapshot(0, vec![]))),
        reply(&mut checking, 3, Reply::Position(0)),
    ] {
        assert!(matches!(
            actions.as_slice(),
            [Action::CancelMarket, Action::Stop(_)]
        ));
    }
}

#[test]
fn venue_sequence_orders_retained_and_current_executions_in_either_direction() {
    for (prior, current, first) in [(1, 2, "z"), (2, 1, "a"), (1, 1, "a")] {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let mut early = snapshot(0, vec![]);
        early.unattributed.push((
            "a".into(),
            VenueFact::Trade {
                trade: "z".into(),
                quantity: 4,
                side: Some(Side::Buy),
            },
        ));
        early.trade_order.insert("z".into(), prior);
        assert_eq!(
            reply(&mut m, 2, Reply::Snapshot(early)),
            [Action::Request(3, Step::Read)]
        );
        let mut late = snapshot(10, vec![]);
        late.fills.push(fill("a", "a", 6));
        late.trade_order.insert("a".into(), current);
        let actions = reply(&mut m, 3, Reply::Snapshot(late));
        assert!(matches!(actions.as_slice(), [
            Action::Accepted(..), Action::Filled(x), Action::Filled(y), Action::Request(4, Step::Drain)
        ] if x.trade == first && x.trade != y.trade));
    }
}

#[test]
fn identity_alone_neither_accepts_nor_proves_an_open_order() {
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let mut page = snapshot(0, vec![]);
    page.bindings.push(("a".into(), "a".into()));
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(page)),
        [Action::Request(3, Step::Read)]
    );
    let mut trade = snapshot(3, vec![]);
    trade.unattributed.push((
        "a".into(),
        VenueFact::Trade {
            trade: "t".into(),
            quantity: 3,
            side: None,
        },
    ));
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(trade)),
        [
            Action::Accepted("a".into(), "a".into()),
            Action::Filled(fill("a", "t", 3)),
            Action::Request(4, Step::Read),
        ]
    );
}

#[test]
fn identity_resolves_a_retained_terminal_report_before_expiry() {
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let mut page = snapshot(0, vec![]);
    page.unattributed.push((
        "v".into(),
        VenueFact::Report {
            cumulative: Ok(Some(0)),
            end: Some(OrderEnd::Canceled),
            history: false,
        },
    ));
    assert_eq!(
        reply(&mut m, 2, Reply::Snapshot(page)),
        [Action::Request(3, Step::Read)]
    );
    let mut link = snapshot(0, vec![]);
    link.bindings.push(("a".into(), "v".into()));
    assert_eq!(
        reply(&mut m, 3, Reply::Snapshot(link)),
        [
            Action::Accepted("a".into(), "v".into()),
            Action::Expired("a".into()),
            Action::Request(4, Step::Drain),
        ]
    );
}

#[test]
fn symbol_sweep_requires_fresh_history_after_a_late_open_or_balance_mismatch() {
    let (mut m, _) = RecoveryManager::projected(config(Policy::SweepSymbol));
    reply(&mut m, 1, Reply::Connected);
    for (balance, empty) in [(1., false), (1.01, true), (f64::NAN, true)] {
        reply(
            &mut m,
            2,
            Reply::SpotProjection {
                balance: 1.,
                tolerance: 0.001,
            },
        );
        let actions = reply(
            &mut m,
            3,
            Reply::SpotAccount {
                balance,
                book_empty: empty,
            },
        );
        assert!(matches!(
            actions.as_slice(),
            [Action::CancelMarket, Action::Request(_, Step::Read)]
        ));
    }
    reply(
        &mut m,
        4,
        Reply::SpotProjection {
            balance: 1.,
            tolerance: 0.001,
        },
    );
    reply(
        &mut m,
        5,
        Reply::SpotAccount {
            balance: 1.0005,
            book_empty: true,
        },
    );
    assert_eq!(reply(&mut m, 6, Reply::Drained), [Action::Resume]);
}

#[test]
fn symbol_sweep_keeps_one_budget_through_position_and_rearm() {
    for late in [true, false] {
        let (mut m, _) = RecoveryManager::projected(Config {
            rearm: true,
            ..config(Policy::SweepSymbol)
        });
        reply(&mut m, 1, Reply::Connected);
        reply(&mut m, 48, Reply::Projection(-7));
        reply(
            &mut m,
            49,
            Reply::Account {
                position: Some(-7),
                book_empty: true,
            },
        );
        assert_eq!(m.pending, Some(Step::Arm));
        let actions = reply(&mut m, if late { 51 } else { 50 }, Reply::Armed);
        if late {
            assert!(matches!(actions.last(), Some(Action::Stop(_))));
        } else {
            assert_eq!(reply(&mut m, 50, Reply::Drained), [Action::Resume]);
        }
    }
}
