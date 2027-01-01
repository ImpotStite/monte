//! The rate-limit backoff as the engine applies it: what a refusal mutes,
//! what it turns into a cancel, and when it stops the strategy.
use super::*;
use monte_core::{InternalOrderId, Side};
use monte_execution::RejectReason;
use monte_signals::SignalRegistry;

const SECOND: Timestamp = 1_000_000_000;
const MS: Timestamp = 1_000_000;
const T0: Timestamp = 1_000 * SECOND;
const INSTRUMENT: &str = "HELLOTRADE.BTCUSDCP";

fn engine() -> StrategyEngine {
    let config = StrategyConfig::from_json(&format!(
        r#"
        {{
          "actors": [
            {{
              "id": "Quoter:q",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "{INSTRUMENT}",
              "quantity": 1,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }}
          ],
          "signals": [
            {{ "id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.BTCUSD" }}
          ],
          "feeds": [{{ "instrument": "{INSTRUMENT}" }}, {{ "instrument": "REF.BTCUSD" }}],
          "pnl_mark_signal": "Midpoint:fair",
          "pnl_monitor_params": {{ "drawdown_reduce": 500, "drawdown_shutdown": 1500 }}
        }}
        "#
    ))
    .unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.5).with_strategy_id("Strategy:s"),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    // The probes in `submits_allowed` are withdrawn by a reject, which the
    // submit reject policy would hold against the next identical probe.
    engine.submit_reject_policy = None;
    // Give the PnL mark a valid two-sided book so order events do not pause
    // the strategy and cancel the orders under test.
    engine
        .on_book_update(
            "REF.BTCUSD",
            BookUpdate::new(0, Side::Buy, 99.0, 0.0, 100.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "REF.BTCUSD",
            BookUpdate::new(0, Side::Sell, 101.0, 0.0, 100.0),
        )
        .unwrap();
    engine.take_mode_changes();
    engine
}

fn submit(side: Side, price: f64) -> OrderIntent {
    OrderIntent::SubmitLimit {
        actor_id: "Quoter:q".into(),
        instrument: INSTRUMENT.into(),
        side,
        price,
        quantity: 1.0,
        post_only: true,
    }
}

fn modify(side: Side, price: f64) -> OrderIntent {
    OrderIntent::ModifyLimit {
        actor_id: "Quoter:q".into(),
        instrument: INSTRUMENT.into(),
        side,
        price,
        quantity: 1.0,
    }
}

fn cancel(id: &InternalOrderId) -> OrderIntent {
    OrderIntent::CancelOrder {
        actor_id: "Quoter:q".into(),
        instrument: INSTRUMENT.into(),
        internal_order_id: id.clone(),
    }
}

fn rate_limited() -> RejectReason {
    RejectReason::RateLimited("HelloTrade error 4029: Rate limit exceeded".to_owned())
}

/// Submit an order at `timestamp` and have the venue accept it.
fn resting(
    engine: &mut StrategyEngine,
    side: Side,
    price: f64,
    timestamp: Timestamp,
) -> InternalOrderId {
    let requests = engine
        .apply_order_intents(vec![submit(side, price)], timestamp)
        .unwrap();
    let id = requests[0].internal_order_id().clone();
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp,
            internal_order_id: id.clone(),
            venue_order_id: format!("v{id}").as_str().into(),
            transaction_hash: None,
        })
        .unwrap();
    id
}

/// Submit an order at `timestamp` and have the venue refuse it over its rate
/// limit.
fn refuse_submit(engine: &mut StrategyEngine, side: Side, price: f64, timestamp: Timestamp) {
    let requests = engine
        .apply_order_intents(vec![submit(side, price)], timestamp)
        .unwrap();
    let id = requests[0].internal_order_id().clone();
    engine
        .on_order_event(OrderEvent::Rejected {
            timestamp,
            internal_order_id: id,
            reason: rate_limited(),
            transaction_hash: None,
        })
        .unwrap();
}

fn submits_allowed(engine: &mut StrategyEngine, side: Side, timestamp: Timestamp) -> bool {
    let requests = engine
        .apply_order_intents(vec![submit(side, 90.0)], timestamp)
        .unwrap();
    // Withdraw it again so the next check starts from the same book.
    for request in &requests {
        engine
            .on_order_event(OrderEvent::Rejected {
                timestamp,
                internal_order_id: request.internal_order_id().clone(),
                reason: RejectReason::PostOnlyWouldCross("x".to_owned()),
                transaction_hash: None,
            })
            .unwrap();
    }
    !requests.is_empty()
}

/// A refused submit mutes the venue's submits on both sides for a second; a
/// cycle comes due when the mute ends.
#[test]
fn a_refused_submit_mutes_the_venue_for_a_second() {
    let mut engine = engine();
    refuse_submit(&mut engine, Side::Sell, 101.0, T0);
    assert!(!submits_allowed(&mut engine, Side::Sell, T0 + 10 * MS));
    assert!(!submits_allowed(&mut engine, Side::Buy, T0 + 999 * MS));
    assert_eq!(
        engine.next_deadline(),
        Some((T0 + SECOND, ActionTriggerType::RateLimitBackoff))
    );
    assert!(submits_allowed(&mut engine, Side::Buy, T0 + SECOND));
    assert!(submits_allowed(&mut engine, Side::Sell, T0 + SECOND));
}

/// The refusals of a burst answer requests sent before the mute began, so
/// they do not lengthen it; a refusal after it ended does.
#[test]
fn a_burst_of_refusals_counts_once() {
    let mut engine = engine();
    let ids: Vec<_> = engine
        .apply_order_intents(
            vec![
                submit(Side::Sell, 101.0),
                submit(Side::Buy, 99.0),
                submit(Side::Sell, 102.0),
            ],
            T0,
        )
        .unwrap()
        .iter()
        .map(|request| request.internal_order_id().clone())
        .collect();
    for (offset, id) in ids.into_iter().enumerate() {
        engine
            .on_order_event(OrderEvent::Rejected {
                timestamp: T0 + offset as Timestamp * MS,
                internal_order_id: id,
                reason: rate_limited(),
                transaction_hash: None,
            })
            .unwrap();
    }
    assert!(submits_allowed(&mut engine, Side::Buy, T0 + SECOND));
    refuse_submit(&mut engine, Side::Buy, 99.0, T0 + SECOND);
    assert!(!submits_allowed(
        &mut engine,
        Side::Buy,
        T0 + 3 * SECOND - 1
    ));
    assert!(submits_allowed(&mut engine, Side::Buy, T0 + 3 * SECOND));
}

#[test]
fn external_hold_does_not_mask_a_rate_limit_stop() {
    let mut engine = engine();
    let mut now = T0;
    for wait_s in [1, 2, 4, 8, 16] {
        refuse_submit(&mut engine, Side::Sell, 101.0, now);
        now += wait_s * SECOND;
    }
    let pending = engine
        .apply_order_intents(vec![submit(Side::Sell, 101.0)], now)
        .unwrap();
    let mut runner = crate::StrategyRunner::new(
        engine,
        monte_execution::RecordingExecutionVenue::new(),
        monte_post_trade::InMemoryPostTradeSink::new(),
    );
    let key = runner.engine.strategy.register_hold("feed");
    runner.hold(key, now).unwrap();
    runner
        .on_order_event(OrderEvent::Rejected {
            timestamp: now + 1,
            internal_order_id: pending[0].internal_order_id().clone(),
            reason: rate_limited(),
            transaction_hash: None,
        })
        .unwrap();
    runner.lift(key, now + 2).unwrap();
    assert_eq!(
        runner.engine.strategy.effective_mode(),
        StrategyMode::Stopped
    );
}

/// Refused after each of the 1, 2, 4, 8 and 16 s mutes, the strategy goes to
/// `Stopped` mode.
#[test]
fn refusals_past_the_last_mute_stop_the_strategy() {
    let mut engine = engine();
    let mut now = T0;
    for wait_s in [1, 2, 4, 8, 16] {
        refuse_submit(&mut engine, Side::Sell, 101.0, now);
        assert_ne!(engine.strategy.state.mode, StrategyMode::Stopped);
        now += wait_s * SECOND;
    }
    refuse_submit(&mut engine, Side::Sell, 101.0, now);
    assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
    // Stopped in an order event's cycle, which evaluates only that order's
    // Actor: a cycle for every Actor comes due at once.
    assert_eq!(
        engine.next_deadline(),
        Some((now, ActionTriggerType::RateLimitBackoff))
    );
    let reason = engine
        .strategy
        .state
        .take_mode_changes()
        .pop()
        .map(|change| change.reason)
        .unwrap_or_default();
    assert!(
        reason.contains("rate limit backoff: HELLOTRADE still refused submits")
            && reason.contains("1s, 2s, 4s, 8s, 16s"),
        "{reason}"
    );
}

/// An operator can set a strategy the backoff stopped back to `Normal`; if the
/// venue then refuses through every mute again, the strategy stops again.
#[test]
fn a_strategy_set_back_to_normal_stops_again() {
    let mut engine = engine();
    let mut now = T0;
    for _ in 0..2 {
        for wait_s in [1, 2, 4, 8, 16] {
            refuse_submit(&mut engine, Side::Sell, 101.0, now);
            assert_ne!(engine.strategy.state.mode, StrategyMode::Stopped);
            now += wait_s * SECOND;
        }
        refuse_submit(&mut engine, Side::Sell, 101.0, now);
        assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
        engine.strategy.state.set_mode(
            StrategyMode::Normal,
            ModeChangeCause::ControlCommand,
            "set by control command",
        );
        // Quiet for twice the last mute, so the venue's backoff starts over.
        now += 2 * 16 * SECOND;
    }
}

/// While submits are muted a modify cannot move the order, so the order is
/// cancelled instead.
#[test]
fn a_modify_while_muted_cancels_the_order() {
    let mut engine = engine();
    let bid = resting(&mut engine, Side::Buy, 99.0, T0);
    refuse_submit(&mut engine, Side::Sell, 101.0, T0 + MS);
    let requests = engine
        .apply_order_intents(vec![modify(Side::Buy, 98.5)], T0 + 2 * MS)
        .unwrap();
    assert!(
        matches!(
            requests.as_slice(),
            [OrderRequest::Cancel(cancel)] if cancel.internal_order_id == bid
        ),
        "{requests:?}"
    );
}

/// A refused cancel delays the venue's cancels and mutes its submits until
/// the order ends. The refused cancel, and any the engine drops meanwhile,
/// are sent once the delay ends, even when no Actor asks for them again.
#[test]
fn a_refused_cancel_delays_cancels_and_mutes_submits_until_the_order_ends() {
    let mut engine = engine();
    let ask = resting(&mut engine, Side::Sell, 101.0, T0);
    let bid = resting(&mut engine, Side::Buy, 99.0, T0);
    engine
        .apply_order_intents(vec![cancel(&ask)], T0 + MS)
        .unwrap();
    engine
        .on_order_event(OrderEvent::CancelRejected {
            timestamp: T0 + 2 * MS,
            internal_order_id: ask.clone(),
            reason: rate_limited(),
            transaction_hash: None,
        })
        .unwrap();

    // Cancels wait 250 ms; the dropped cancel of the bid is owed.
    let held = engine
        .apply_order_intents(vec![cancel(&bid)], T0 + 100 * MS)
        .unwrap();
    assert!(held.is_empty(), "{held:?}");
    assert_eq!(
        engine.next_deadline(),
        Some((T0 + 252 * MS, ActionTriggerType::RateLimitBackoff))
    );
    let cycle = engine
        .on_deadline(T0 + 252 * MS, ActionTriggerType::RateLimitBackoff)
        .unwrap();
    let mut cancelled: Vec<_> = cycle
        .order_requests
        .iter()
        .filter_map(|request| match request {
            OrderRequest::Cancel(cancel) => Some(cancel.internal_order_id.clone()),
            _ => None,
        })
        .collect();
    cancelled.sort();
    let mut expected = vec![ask.clone(), bid.clone()];
    expected.sort();
    assert_eq!(cancelled, expected);

    // Submits stay muted while the refused cancel's order rests, past the
    // cancel delay, and come back once it is cancelled.
    assert!(!submits_allowed(&mut engine, Side::Buy, T0 + 5 * SECOND));
    engine
        .on_order_event(OrderEvent::CancelAccepted {
            timestamp: T0 + 5 * SECOND,
            internal_order_id: ask,
            transaction_hash: None,
        })
        .unwrap();
    // Released in an order event's cycle, which evaluates only that order's
    // Actor: a cycle for every Actor comes due at once.
    assert_eq!(
        engine.next_deadline(),
        Some((T0 + 5 * SECOND, ActionTriggerType::RateLimitBackoff))
    );
    assert!(submits_allowed(&mut engine, Side::Buy, T0 + 5 * SECOND));
}

/// A venue recovering its connection refuses every cancel at once. Each is
/// sent again 250 ms later for as long as that takes, and the strategy runs on.
#[test]
fn a_cancel_refused_while_reconnecting_is_retried_without_stopping() {
    let mut engine = engine();
    let ask = resting(&mut engine, Side::Sell, 101.0, T0);
    let mut now = T0;
    engine.apply_order_intents(vec![cancel(&ask)], now).unwrap();
    for _ in 0..20 {
        let cycle = engine
            .on_order_event(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: ask.clone(),
                reason: RejectReason::Reconnecting("Bybit is recovering its connection".to_owned()),
                transaction_hash: None,
            })
            .unwrap();
        assert!(
            cycle.order_requests.is_empty(),
            "{:?}",
            cycle.order_requests
        );
        now += 250 * MS;
        assert_eq!(
            engine.next_deadline(),
            Some((now, ActionTriggerType::RateLimitBackoff))
        );
        let cycle = engine
            .on_deadline(now, ActionTriggerType::RateLimitBackoff)
            .unwrap();
        assert!(
            matches!(
                cycle.order_requests.as_slice(),
                [OrderRequest::Cancel(cancel)] if cancel.internal_order_id == ask
            ),
            "{:?}",
            cycle.order_requests
        );
    }
    assert_ne!(engine.strategy.state.mode, StrategyMode::Stopped);
}

/// The reject policies leave rate limits to the backoff: a burst of refused
/// submits and cancels neither stops the strategy nor blocks a side for 30 s.
#[test]
fn the_reject_policies_leave_rate_limits_to_the_backoff() {
    let mut engine = engine();
    engine.submit_reject_policy = Some(SubmitRejectPolicy::new(
        crate::submit_reject_policy::SubmitRejectPolicyConfig::minimal_live(),
        0.5,
        BTreeMap::new(),
    ));
    // Six refusals, each after the last mute ended, within the policy's 10 s
    // window would stop the strategy if they counted.
    let mut now = T0;
    for wait_ms in [1_000, 2_000, 1_000, 1_000, 1_000, 1_000] {
        refuse_submit(&mut engine, Side::Sell, 101.0, now);
        now += wait_ms * MS;
        // Reset the backoff so only the policy could stop the strategy.
        engine.rate_limit_backoff = Default::default();
    }
    assert_ne!(engine.strategy.state.mode, StrategyMode::Stopped);
    assert!(submits_allowed(&mut engine, Side::Sell, now));
}

/// A venue's rate limit mutes only that venue: an order on another venue the
/// strategy trades still goes out.
#[test]
fn a_refusal_mutes_only_its_venue() {
    let mut engine = engine();
    refuse_submit(&mut engine, Side::Sell, 101.0, T0);
    let other_venue = OrderIntent::SubmitLimit {
        actor_id: "Quoter:q".into(),
        instrument: "KURU2.CBBTCUSDC".into(),
        side: Side::Buy,
        price: 99.0,
        quantity: 1.0,
        post_only: true,
    };
    let requests = engine
        .apply_order_intents(vec![other_venue, submit(Side::Buy, 99.0)], T0 + MS)
        .unwrap();
    assert!(
        matches!(
            requests.as_slice(),
            [OrderRequest::Submit(request)] if request.instrument.as_str() == "KURU2.CBBTCUSDC"
        ),
        "{requests:?}"
    );
}
