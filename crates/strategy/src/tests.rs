use super::*;
#[path = "hold_tests.rs"]
mod hold_tests;
#[path = "pendle_lob_tests.rs"]
mod pendle_lob_tests;
use crate::feed_indices::FeedIndices;
use crate::pnl_mark::DefaultPnlMarkError;
use monte_actors::{
    Actor, ActorContext, ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, ActorParams,
    Aggressor, InFlightIoc, OrderIntent, Quoter, RestingOrder,
};
use monte_config::{FeedSettings, SignalConfig, StrategyConfig};
use monte_core::{
    ActorId, BookEvent, BookLevel, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId,
};
use monte_execution::{
    BatchSendError, CancelOrderIdentifier, CancelOrderRequest, ExecutionError, ExecutionVenue,
    FillLiquidity, OrderEvent, OrderManager, OrderRequest, RecordingExecutionVenue, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use monte_feed::{BookOrder, BookUpdate, FeedBookLevel, TradeUpdate};
use monte_post_trade::{ActionTriggerType, ActionType, InMemoryPostTradeSink, PostTradeRecord};
use monte_signals::{
    SignalNotification, SignalRegistry, SignalSnapshot, SignalUpdate, SignalValue,
};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Seed every configured feed with an empty book snapshot.
///
/// A strategy evaluates no Actor until each of its feeds has applied one, so a
/// test that builds its book out of incremental updates has to say where the
/// book started. Starting empty keeps the updates below the only source of
/// depth: a snapshot seeds the feed, then its two levels are taken back out,
/// which leaves the feed valid holding nothing. An empty snapshot would not
/// seed it, since that is how a recorder says it has lost the book
/// (`Feed::from_levels`).
fn seed_feeds(engine: &mut StrategyEngine) {
    const SEED_BID: f64 = 1.0;
    const SEED_ASK: f64 = 2.0;
    let instruments = engine.market_data.feeds.keys().cloned().collect::<Vec<_>>();
    for instrument in instruments {
        engine.market_data.on_book_snapshot(BookSnapshot::new(
            0,
            instrument.clone(),
            vec![FeedBookLevel::aggregate(SEED_BID, 1.0)],
            vec![FeedBookLevel::aggregate(SEED_ASK, 1.0)],
        ));
        for (side, price) in [(Side::Buy, SEED_BID), (Side::Sell, SEED_ASK)] {
            engine.market_data.on_book_update(
                instrument.clone(),
                BookUpdate::new(0, side, price, 1.0, 0.0),
            );
        }
    }
}

#[test]
fn first_valid_fair_value_initializes_launch_mark() {
    let mut state = StrategyState::waiting_for_initial_fair_value(DrawdownParams::new(0.0, 0.0));
    let position = -50_000.0;

    assert!(!state.launch_fair_value_initialized);
    assert_eq!(
        mark_at(&mut state, position, position, fair_value(5.0, false), 0),
        None
    );
    assert_eq!(state.mode, StrategyMode::NormalPaused);

    let initial = mark_at(&mut state, position, position, fair_value(5.0, true), 0).unwrap();
    assert!(state.launch_fair_value_initialized);
    assert_eq!(state.starting_position_fair_value, 5.0);
    assert_eq!(initial.pnl, 0.0);
    assert_eq!(initial.mode, StrategyMode::Normal);

    let repriced = mark_at(&mut state, position, position, fair_value(5.50, true), 0).unwrap();
    assert_eq!(repriced.pnl, -25_000.0);
}

#[test]
fn pnl_monitor_enters_reduce_and_shutdown_modes() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    state.quote_pnl = -600.0;

    let reduce = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(reduce.mode, StrategyMode::ReducePosition);
    assert_eq!(reduce.drawdown, 600.0);

    state.quote_pnl = -1600.0;
    let shutdown = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(shutdown.mode, StrategyMode::Stopped);
    assert_eq!(shutdown.drawdown, 1600.0);

    let messages: Vec<String> = state
        .take_mode_changes()
        .iter()
        .map(ModeChange::message)
        .collect();
    assert_eq!(
        messages,
        [
            "strategy mode Normal -> ReducePosition: drawdown 600.0000 reached drawdown_reduce 500",
            "strategy mode ReducePosition -> Stopped: drawdown 1600.0000 reached drawdown_shutdown 1500",
        ]
    );
}

/// A mode change is recorded only when the mode changes, and the record is
/// bounded so a run that never takes them does not grow without limit.
#[test]
fn set_mode_records_only_real_changes_and_keeps_the_latest() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    state.set_mode(
        StrategyMode::Normal,
        ModeChangeCause::ControlCommand,
        "no change",
    );
    assert!(state.take_mode_changes().is_empty());

    for _ in 0..100 {
        state.set_mode(
            StrategyMode::Stopped,
            ModeChangeCause::ControlCommand,
            "stop",
        );
        state.set_mode(
            StrategyMode::Normal,
            ModeChangeCause::ControlCommand,
            "resume",
        );
    }
    let changes = state.take_mode_changes();
    assert_eq!(changes.len(), 64);
    assert_eq!(changes.last().unwrap().reason, "resume");
    assert!(state.take_mode_changes().is_empty());
}

#[test]
fn invalid_fair_value_pauses_and_valid_fair_value_resumes_strategy() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));

    assert_eq!(mark(&mut state, fair_value(100.0, false)), None);
    assert_eq!(state.mode, StrategyMode::NormalPaused);

    let resumed = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(resumed.mode, StrategyMode::Normal);
    assert_eq!(state.mode, StrategyMode::Normal);

    state.quote_pnl = -600.0;
    let reduce = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(reduce.mode, StrategyMode::ReducePosition);

    assert_eq!(mark(&mut state, fair_value(100.0, false)), None);
    assert_eq!(state.mode, StrategyMode::ReducePositionPaused);

    let reduce_resumed = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(reduce_resumed.mode, StrategyMode::ReducePosition);
    assert_eq!(state.mode, StrategyMode::ReducePosition);

    state.mode = StrategyMode::Stopped;
    assert_eq!(mark(&mut state, fair_value(100.0, false)), None);
    assert_eq!(state.mode, StrategyMode::Stopped);
}

#[test]
fn valid_fair_value_waits_resume_delay_before_unpausing_strategy() {
    let mut state =
        flat_state(DrawdownParams::new(500.0, 1500.0).with_pnl_mark_resume_delay_seconds(10.0));

    assert_eq!(
        mark_at(
            &mut state,
            0.0,
            0.0,
            fair_value(100.0, false),
            90_000_000_000
        ),
        None
    );
    assert_eq!(state.mode, StrategyMode::NormalPaused);

    let valid_at_start = mark_at(
        &mut state,
        0.0,
        0.0,
        fair_value(100.0, true),
        100_000_000_000,
    )
    .unwrap();
    assert_eq!(valid_at_start.mode, StrategyMode::NormalPaused);
    assert_eq!(state.mode, StrategyMode::NormalPaused);
    assert_eq!(state.pnl_marks_valid_since, Some(100_000_000_000));

    let valid_before_delay = mark_at(
        &mut state,
        0.0,
        0.0,
        fair_value(100.0, true),
        109_999_999_999,
    )
    .unwrap();
    assert_eq!(valid_before_delay.mode, StrategyMode::NormalPaused);
    assert_eq!(state.mode, StrategyMode::NormalPaused);

    let valid_after_delay = mark_at(
        &mut state,
        0.0,
        0.0,
        fair_value(100.0, true),
        110_000_000_000,
    )
    .unwrap();
    assert_eq!(valid_after_delay.mode, StrategyMode::Normal);
    assert_eq!(state.mode, StrategyMode::Normal);
}

#[test]
fn resume_delay_preserves_paused_reduce_mode_until_elapsed() {
    let mut state =
        flat_state(DrawdownParams::new(500.0, 1500.0).with_pnl_mark_resume_delay_seconds(10.0));
    state.quote_pnl = -600.0;

    assert_eq!(
        mark_at(
            &mut state,
            0.0,
            0.0,
            fair_value(100.0, false),
            90_000_000_000
        ),
        None
    );

    let reduce_before_delay = mark_at(
        &mut state,
        0.0,
        0.0,
        fair_value(100.0, true),
        100_000_000_000,
    )
    .unwrap();
    assert_eq!(reduce_before_delay.mode, StrategyMode::ReducePositionPaused);
    assert_eq!(state.mode, StrategyMode::ReducePositionPaused);

    let reduce_after_delay = mark_at(
        &mut state,
        0.0,
        0.0,
        fair_value(100.0, true),
        110_000_000_000,
    )
    .unwrap();
    assert_eq!(reduce_after_delay.mode, StrategyMode::ReducePosition);
    assert_eq!(state.mode, StrategyMode::ReducePosition);
}

#[test]
fn fills_update_quote_pnl() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));

    state.apply_fill(Fill::new(Side::Buy, 5.0, 10.0, 0.10));
    assert_eq!(state.quote_pnl, -50.10);

    state.apply_fill(Fill::new(Side::Sell, 6.0, 5.0, 0.05));
    assert_close(state.quote_pnl, -20.15);
}

#[test]
fn funding_counts_in_pnl_apart_from_fill_quote() {
    let mut state = flat_state(DrawdownParams::new(0.0, 0.0));
    state.apply_fill(Fill::new(Side::Buy, 100.0, 2.0, 0.0));
    state.apply_funding(-1.5);
    state.apply_funding(0.25);

    assert_eq!(state.quote_pnl, -200.0);
    assert_close(state.funding_quote, -1.25);
    // Long 2 marked at its fill price: the fill nets to zero, the funding
    // does not.
    let metrics = mark_at(&mut state, 2.0, 0.0, fair_value(100.0, true), 0).unwrap();
    assert_close(metrics.pnl, -1.25);
    assert_close(state.pnl_from_position_value(200.0), -1.25);
}

#[test]
fn funding_paid_enters_reduce_and_shutdown_modes() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    assert_eq!(mark(&mut state, fair_value(100.0, true)).unwrap().pnl, 0.0);

    state.apply_funding(-600.0);
    let reduce = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(reduce.mode, StrategyMode::ReducePosition);
    assert_eq!(reduce.drawdown, 600.0);

    state.apply_funding(-1000.0);
    let shutdown = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(shutdown.mode, StrategyMode::Stopped);
    assert_eq!(shutdown.drawdown, 1600.0);
    assert_eq!(state.quote_pnl, 0.0);
}

#[test]
fn funding_received_raises_the_high_water_mark() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    state.apply_funding(300.0);
    let received = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(received.pnl, 300.0);
    assert_eq!(received.high_water_mark, 300.0);

    // Paying it back is a drawdown from that mark.
    state.apply_funding(-300.0);
    let paid = mark(&mut state, fair_value(100.0, true)).unwrap();
    assert_eq!(paid.pnl, 0.0);
    assert_eq!(paid.drawdown, 300.0);
    assert_eq!(paid.mode, StrategyMode::Normal);
}

#[test]
fn runtime_global_gating_blocks_risk_increasing_intents_in_reduce_only() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    state.mode = StrategyMode::ReducePosition;
    let mut runtime = StrategyRuntime::new(state);
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), 500.0);

    assert_eq!(runtime.gate_intent(submit_ioc(Side::Buy), None), None);
    assert_eq!(
        runtime.gate_intent(submit_ioc(Side::Sell), None),
        Some(submit_ioc(Side::Sell)),
    );
    assert_eq!(
        runtime.gate_intent(cancel(Side::Buy), None),
        Some(cancel(Side::Buy)),
    );
}

#[test]
fn runtime_allows_only_cancels_when_stopped_or_paused() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    for mode in [
        StrategyMode::Stopped,
        StrategyMode::NormalPaused,
        StrategyMode::ReducePositionPaused,
    ] {
        state.mode = mode;
        let runtime = StrategyRuntime::new(state.clone());

        assert_eq!(runtime.gate_intent(submit_ioc(Side::Sell), None), None);
        assert_eq!(
            runtime.gate_intent(cancel(Side::Sell), None),
            Some(cancel(Side::Sell))
        );
    }
}

#[test]
fn runtime_price_collar_blocks_out_of_band_orders_and_cancels_modifies() {
    let instrument = InstrumentId::from("KURU2.MONUSDC");
    let state = flat_state(DrawdownParams::new(500.0, 1500.0));
    let runtime =
        StrategyRuntime::new(state).with_max_order_price_deviation_bps(instrument.clone(), 500.0);
    // Symmetric book: microprice = 100.0; 500 bps band is [95.0, 105.0].
    let book = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(99.0, 10.0)],
        vec![BookLevel::new(101.0, 10.0)],
    );

    let submit_limit = |side, price| OrderIntent::SubmitLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: instrument.clone(),
        side,
        price,
        quantity: 10.0,
        post_only: false,
    };
    let submit_ioc_at = |side, limit_price| OrderIntent::SubmitIoc {
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: instrument.clone(),
        side,
        limit_price,
        quantity: 10.0,
    };
    let modify_limit = |side, price| OrderIntent::ModifyLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: instrument.clone(),
        side,
        price,
        quantity: 10.0,
    };

    // Within 500 bps passes for limit, IOC, and modify.
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Buy, 105.0), Some(&book)),
        Some(submit_limit(Side::Buy, 105.0))
    );
    assert_eq!(
        runtime.gate_intent(submit_ioc_at(Side::Sell, 95.0), Some(&book)),
        Some(submit_ioc_at(Side::Sell, 95.0))
    );
    assert_eq!(
        runtime.gate_intent(modify_limit(Side::Sell, 96.0), Some(&book)),
        Some(modify_limit(Side::Sell, 96.0))
    );

    // Inflated buy and low-priced sell are blocked for SubmitLimit and SubmitIoc.
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Buy, 105.01), Some(&book)),
        None
    );
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Sell, 94.99), Some(&book)),
        None
    );
    assert_eq!(
        runtime.gate_intent(submit_ioc_at(Side::Buy, 120.0), Some(&book)),
        None
    );
    assert_eq!(
        runtime.gate_intent(submit_ioc_at(Side::Sell, 1.0), Some(&book)),
        None
    );

    // Out-of-band ModifyLimit converts to Cancel so the stale resting order is pulled.
    assert_eq!(
        runtime.gate_intent(modify_limit(Side::Sell, 50.0), Some(&book)),
        Some(OrderIntent::Cancel {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            side: Side::Sell,
        })
    );

    // Fails closed on empty or crossed book when collar is configured.
    let empty_book = BookEvent::new(instrument.clone(), Vec::new(), Vec::new());
    let crossed_book = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(102.0, 10.0)],
        vec![BookLevel::new(101.0, 10.0)],
    );
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Buy, 100.0), Some(&empty_book)),
        None
    );
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Buy, 100.0), Some(&crossed_book)),
        None
    );
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Buy, 100.0), None),
        None
    );

    // One-sided book falls back to the available side's best price.
    let bid_only_book = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(100.0, 10.0)],
        Vec::new(),
    );
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Sell, 102.0), Some(&bid_only_book)),
        Some(submit_limit(Side::Sell, 102.0))
    );
    assert_eq!(
        runtime.gate_intent(submit_limit(Side::Sell, 10.0), Some(&bid_only_book)),
        None
    );

    // Cancels always pass even with no book.
    let cancel_intent = OrderIntent::Cancel {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: instrument.clone(),
        side: Side::Sell,
    };
    assert_eq!(
        runtime.gate_intent(cancel_intent.clone(), None),
        Some(cancel_intent)
    );

    // ReducePosition still applies the price collar to reducing orders.
    let mut reduce_state = flat_state(DrawdownParams::new(500.0, 1500.0));
    reduce_state.mode = StrategyMode::ReducePosition;
    let mut reduce_runtime = StrategyRuntime::new(reduce_state)
        .with_max_order_price_deviation_bps(instrument.clone(), 500.0);
    reduce_runtime.set_position_for_instrument(&instrument, 100.0);
    assert_eq!(
        reduce_runtime.gate_intent(submit_limit(Side::Sell, 96.0), Some(&book)),
        Some(submit_limit(Side::Sell, 96.0))
    );
    assert_eq!(
        reduce_runtime.gate_intent(submit_limit(Side::Sell, 50.0), Some(&book)),
        None
    );
    assert_eq!(
        reduce_runtime.gate_intent(modify_limit(Side::Sell, 50.0), Some(&book)),
        Some(OrderIntent::Cancel {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            side: Side::Sell,
        })
    );
    // Risk-increasing Buy is blocked by ReducePosition before the collar.
    assert_eq!(
        reduce_runtime.gate_intent(submit_limit(Side::Buy, 100.0), Some(&book)),
        None
    );
}

#[test]
fn runtime_price_collar_excludes_own_resting_orders_from_book_reference() {
    let instrument = InstrumentId::from("KURU2.MONUSDC");
    let state = flat_state(DrawdownParams::new(500.0, 1500.0));
    let mut runtime = StrategyRuntime::new(state)
        .with_max_order_price_deviation_bps(instrument.clone(), 500.0)
        .with_feeds_show_own_orders(true);
    let quoter = Quoter::new(
        ActorParams::new(
            "Quoter:q1",
            instrument.clone(),
            10.0,
            monte_actors::IterationLimits::quoter(1.0, 1.0, 0.0),
            2.0,
            0.0,
            0.0,
        ),
        0.5,
    );
    // Our own resting ask sits at 50.0 (10 qty) and a PendingCancel bid at 99.0 (5 qty),
    // while external depth is 99.0 (15 total -> 10 external) / 101.0 (10 external).
    let slot = ActorSlot::new(Box::new(quoter), "Midpoint:fair", instrument.clone(), 0.01)
        .with_resting_orders(vec![
            RestingOrder {
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q1|sell|1"),
                side: Side::Sell,
                price: 50.0,
                price_slack: 0.0,
                remaining_quantity: 10.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::Resting,
                parent_internal_order_id: None,
                modify_group: None,
            },
            RestingOrder {
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q1|buy|1"),
                side: Side::Buy,
                price: 99.0,
                price_slack: 0.0,
                remaining_quantity: 5.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::PendingCancel,
                parent_internal_order_id: None,
                modify_group: None,
            },
        ]);
    runtime.add_actor(slot);

    let book = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(99.0, 15.0)],
        vec![BookLevel::new(50.0, 10.0), BookLevel::new(101.0, 10.0)],
    );

    // Excluding our own ask at 50.0 and partial PendingCancel bid at 99.0 leaves
    // external BBO 99 (qty 10) / 101 (qty 10) -> microprice 100.0.
    assert_close(
        runtime
            .reference_price_for_book(&instrument, &book)
            .unwrap(),
        100.0,
    );
    // A sell at 52.0 is blocked against the external 100.0 reference (4800 bps > 500 bps).
    assert_eq!(
        runtime.gate_intent(
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                side: Side::Sell,
                price: 52.0,
                quantity: 10.0,
                post_only: false,
            },
            Some(&book),
        ),
        None
    );

    // When all ask levels are ours, falls back to external bid (99.0).
    let ask_all_ours = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(99.0, 15.0)],
        vec![BookLevel::new(50.0, 10.0)],
    );
    assert_close(
        runtime
            .reference_price_for_book(&instrument, &ask_all_ours)
            .unwrap(),
        99.0,
    );

    // When all levels on both sides are ours, returns None and fails closed.
    let all_ours = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(99.0, 5.0)],
        vec![BookLevel::new(50.0, 10.0)],
    );
    assert_eq!(
        runtime.reference_price_for_book(&instrument, &all_ours),
        None
    );
    assert_eq!(
        runtime.gate_intent(
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.0,
                quantity: 10.0,
                post_only: false,
            },
            Some(&all_ours),
        ),
        None
    );

    // Syncing from OrderManager excludes only orders_on_venue_book, so a
    // PendingSubmitAndCancel order (never acked onto book) is NOT subtracted.
    let mut order_manager = OrderManager::new("Strategy:s");
    let submit_reqs = order_manager
        .apply_intents(
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.0,
                quantity: 10.0,
                post_only: false,
            }],
            1,
        )
        .unwrap();
    let order_id = submit_reqs[0].internal_order_id().clone();
    // Cancel while still PendingSubmit -> PendingSubmitAndCancel (not on venue book).
    order_manager
        .apply_intents(
            vec![OrderIntent::CancelOrder {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                internal_order_id: order_id,
            }],
            2,
        )
        .unwrap();
    runtime.sync_resting_orders(&order_manager);
    let external_bid_only = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(99.0, 10.0)],
        Vec::new(),
    );
    assert_close(
        runtime
            .reference_price_for_book(&instrument, &external_bid_only)
            .unwrap(),
        99.0,
    );
}

#[test]
fn configured_reference_is_required_even_without_a_collar() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    let mut slot = ActorSlot::new(
        Box::new(sample_quoter()),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    );
    let id = SignalId::from("Midpoint:risk");
    slot.order_reference_price = Some(id.clone());
    runtime.add_actor(slot);
    let mut values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let orders =
        |values: &BTreeMap<_, _>| runtime.collect_actor_intents_from_snapshots(values, &books());
    assert!(
        runtime
            .gate_intent(quoter_submit(Side::Buy, 99.0), None)
            .is_none()
    );
    assert!(orders(&values).is_empty());
    for invalid in [
        fair_value(100.0, false),
        fair_value(0.0, true),
        fair_value(-1.0, true),
        fair_value(f64::INFINITY, true),
        fair_value(f64::NAN, true),
    ] {
        values.insert(id.clone(), invalid);
        assert!(orders(&values).is_empty());
    }
    values.insert(id, fair_value(100.0, true));
    assert_eq!(orders(&values).len(), 2);
}

fn order_reference_engine(reference: Option<Value>) -> StrategyEngine {
    order_reference_engine_with_mode(reference, "modify")
}

fn order_reference_engine_with_mode(reference: Option<Value>, mode: &str) -> StrategyEngine {
    let mut config = StrategyConfig::from_json(&r#"{
        "actors": [{"type":"Quoter","id":"Quoter:q","instrument":"KURU2.MONUSDC",
            "valuation":"Midpoint:fair","quantity":10,"baseline_edge_bps":100,
            "prop_skew_entry":0,"prop_skew_exit":0,"iterations_widen":1,
            "iterations_max":2,"prop_maintain":0.5,"post_only":true,"price_change_mode":"MODE"}],
        "signals": [
            {"type":"Midpoint","id":"Midpoint:fair","instrument":"COINBASE.MONUSD"},
            {"type":"Midpoint","id":"Midpoint:risk","instrument":"OKX.MONUSDT"}
        ],
        "feeds":[{"instrument":"KURU2.MONUSDC"},{"instrument":"COINBASE.MONUSD"},{"instrument":"OKX.MONUSDT"}],
        "order_reference_price":{"KURU2.MONUSDC":"Midpoint:risk"},
        "max_order_price_deviation_bps":{"KURU2.MONUSDC":500},
        "pnl_monitor_params":{"drawdown_reduce":500,"drawdown_shutdown":1500,"pnl_mark_resume_delay_seconds":0}
    }"#.replace("MODE", mode)).unwrap();
    if let Some(reference) = reference {
        config.order_reference_price = Some(monte_config::PriceSignalConfig::single(
            reference["id"].as_str().unwrap(),
        ));
        config
            .signals
            .push(serde_json::from_value(reference).unwrap());
    }
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let packet = |ts, instrument: &str, bid, ask: Option<f64>| {
        MarketDataPacket::book_snapshot(BookSnapshot::new(
            ts,
            instrument,
            vec![FeedBookLevel::aggregate(bid, 10.0)],
            ask.into_iter().map(|p| FeedBookLevel::aggregate(p, 10.0)),
        ))
    };
    // The traded book would put both quotes far outside the collar.
    engine
        .on_market_data_packet(packet(1, "KURU2.MONUSDC", 98., Some(900.)))
        .unwrap();
    engine
        .on_market_data_packet(packet(2, "COINBASE.MONUSD", 99., Some(101.)))
        .unwrap();
    engine
}

fn reference_packet(ts: u64, ask: Option<f64>) -> MarketDataPacket {
    MarketDataPacket::book_snapshot(BookSnapshot::new(
        ts,
        "OKX.MONUSDT",
        [FeedBookLevel::aggregate(100.0, 10.0)],
        ask.into_iter().map(|p| FeedBookLevel::aggregate(p, 10.0)),
    ))
}

#[test]
fn added_actors_inherit_the_configured_order_reference() {
    for reference in [
        None,
        Some(serde_json::json!({
            "type":"PreviousPacket", "id":"PreviousPacket:risk", "input_signal":"Midpoint:risk"
        })),
    ] {
        let mut engine = order_reference_engine(reference);
        let runtime = &mut engine.strategy;
        let instrument = "KURU2.MONUSDC";
        let quoter = Quoter::new(
            ActorParams::new(
                "Quoter:added",
                instrument,
                10.0,
                monte_actors::IterationLimits::quoter(1.0, 2.0, 0.0),
                100.0,
                0.0,
                0.0,
            ),
            0.5,
        );
        runtime.add_actor(ActorSlot::new(
            Box::new(quoter),
            "Midpoint:fair",
            instrument,
            0.01,
        ));
        let id = runtime.actors()[0].order_reference_price.clone().unwrap();
        assert_eq!(
            runtime.actors()[1].order_reference_price.as_ref(),
            Some(&id)
        );
        let mut values =
            BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
        let books = BTreeMap::from([(
            InstrumentId::from(instrument),
            BookEvent::new(
                instrument,
                vec![BookLevel::new(98.0, 10.0)],
                vec![BookLevel::new(102.0, 10.0)],
            ),
        )]);
        assert!(
            runtime
                .collect_actor_intents_from_snapshots(&values, &books)
                .is_empty()
        );
        values.insert(id, fair_value(100.0, true));
        assert_eq!(
            runtime
                .collect_actor_intents_from_snapshots(&values, &books)
                .len(),
            4
        );
    }
}

fn resting_reference_engine(mode: &str) -> StrategyEngine {
    let mut engine = order_reference_engine_with_mode(None, mode);
    let quotes = engine
        .on_market_data_packet(reference_packet(3, Some(102.)))
        .unwrap();
    assert_eq!(quotes.order_requests.len(), 2);
    engine
        .on_order_events(
            quotes
                .order_requests
                .iter()
                .enumerate()
                .map(|(i, request)| OrderEvent::Accepted {
                    timestamp: 4,
                    internal_order_id: request.internal_order_id().clone(),
                    venue_order_id: VenueOrderId::from(format!("v{i}")),
                    transaction_hash: None,
                })
                .collect(),
        )
        .unwrap();
    engine
}

fn move_reference_engine_fair(
    engine: &mut StrategyEngine,
    ts: u64,
    fair: f64,
) -> StrategyEngineCycle {
    engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            ts,
            "COINBASE.MONUSD",
            [FeedBookLevel::aggregate(fair - 1., 10.)],
            [FeedBookLevel::aggregate(fair + 1., 10.)],
        )))
        .unwrap()
}

fn assert_reference_requotes(engine: &mut StrategyEngine, cancels: &[OrderRequest]) {
    assert_eq!(cancels.len(), 2);
    for (i, request) in cancels.iter().enumerate() {
        let OrderRequest::Cancel(cancel) = request else {
            panic!("{request:?}")
        };
        let cycle = engine
            .on_order_event(OrderEvent::CancelAccepted {
                timestamp: 10 + i as u64,
                internal_order_id: cancel.internal_order_id.clone(),
                transaction_hash: None,
            })
            .unwrap();
        assert!(
            matches!(cycle.order_requests.as_slice(),
            [OrderRequest::Submit(submit)] if submit.side == cancel.side && submit.reference_price == Some(101.0)),
            "{:?}",
            cycle.order_requests
        );
    }
}

#[test]
fn empty_reference_book_cancels_and_holds_until_reseeded() {
    let mut engine = resting_reference_engine("modify");
    let lost = engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            5,
            "OKX.MONUSDT",
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        )))
        .unwrap();
    assert!(!engine.feeds_valid());
    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);
    assert!(
        move_reference_engine_fair(&mut engine, 6, 102.)
            .order_requests
            .is_empty()
    );
    assert!(
        engine
            .on_market_data_packet(reference_packet(7, Some(102.)))
            .unwrap()
            .order_requests
            .is_empty()
    );
    assert_reference_requotes(&mut engine, &lost.order_requests);
}

#[test]
fn unusable_reference_delivers_order_events_without_trading() {
    let mut engine = resting_reference_engine("modify");
    let slot = &mut engine.strategy.actors_mut()[0];
    let probe = OrderEventProbeActor::new(slot.actor.id().clone());
    let events = probe.events.clone();
    slot.actor = Box::new(probe);

    // A one-sided reference still has a seeded feed, so no global hold applies.
    let lost = engine
        .on_market_data_packet(reference_packet(5, None))
        .unwrap();
    assert!(engine.feeds_valid());
    assert_eq!(lost.order_requests.len(), 2);
    let OrderRequest::Cancel(cancel) = &lost.order_requests[0] else {
        panic!("expected a cancel")
    };
    let id = cancel.internal_order_id.clone();
    let fill = OrderEvent::Filled {
        timestamp: 6,
        internal_order_id: id.clone(),
        fill_id: "partial".into(),
        liquidity: FillLiquidity::Passive,
        side: cancel.side,
        price: if cancel.side == Side::Buy { 99. } else { 101. },
        quantity: 1.,
        fee_quote: 0.,
        transaction_hash: None,
        left_book: false,
    };
    let ack = OrderEvent::CancelAccepted {
        timestamp: 7,
        internal_order_id: id,
        transaction_hash: None,
    };
    // The probe tries to submit an IOC from every callback.
    for event in [fill, ack] {
        assert!(
            engine
                .on_order_event(event)
                .unwrap()
                .order_requests
                .is_empty()
        );
    }
    assert!(matches!(
        events.borrow().as_slice(),
        [
            ActorOrderEventKind::Filled { quantity: 1.0, .. },
            ActorOrderEventKind::CancelAccepted,
        ]
    ));
}

#[test]
fn rejected_reference_cancel_reprices_surviving_bid() {
    let mut engine = resting_reference_engine("modify");
    let lost = engine
        .on_market_data_packet(reference_packet(5, None))
        .unwrap();
    let bid = lost
        .order_requests
        .iter()
        .find(|r| matches!(r,OrderRequest::Cancel(c) if c.side==Side::Buy))
        .unwrap();
    assert!(
        move_reference_engine_fair(&mut engine, 6, 98.)
            .order_requests
            .is_empty()
    );
    assert!(
        engine
            .on_market_data_packet(reference_packet(7, Some(102.)))
            .unwrap()
            .order_requests
            .is_empty()
    );
    let cycle = engine
        .on_order_event(OrderEvent::CancelRejected {
            timestamp: 8,
            internal_order_id: bid.internal_order_id().clone(),
            reason: RejectReason::VenueError("refused".into()),
            transaction_hash: None,
        })
        .unwrap();
    assert!(
        matches!(cycle.order_requests.as_slice(),[OrderRequest::Replace(r)] if r.submit.side==Side::Buy && r.submit.price<98.),
        "{:?}",
        cycle.order_requests
    );
}

#[test]
fn blocked_modifies_requote_after_reference_recovers() {
    let mut engine = resting_reference_engine("modify");
    engine
        .on_market_data_packet(reference_packet(5, Some(300.)))
        .unwrap();
    let blocked = move_reference_engine_fair(&mut engine, 6, 102.);
    assert!(
        engine
            .on_market_data_packet(reference_packet(7, Some(102.)))
            .unwrap()
            .order_requests
            .is_empty()
    );
    assert_reference_requotes(&mut engine, &blocked.order_requests);
}

#[test]
fn a_modify_refused_as_not_live_waits_for_the_next_input() {
    // The answers for a modify's two orders can arrive in separate polls.
    for poll_size in [1, 2] {
        let mut engine = resting_reference_engine("modify");
        let modifies = move_reference_engine_fair(&mut engine, 5, 102.).order_requests;
        assert_eq!(modifies.len(), 2);
        for request in &modifies {
            let OrderRequest::Replace(replace) = request else {
                panic!("{request:?}")
            };
            let reason = RejectReason::OrderNotLive("not sent yet".into());
            let events = replace.replacement().rejected(6, reason, None);
            for poll in events.chunks(poll_size) {
                for cycle in engine.on_order_events(poll.to_vec()).unwrap() {
                    assert!(
                        cycle.order_requests.is_empty(),
                        "poll size {poll_size}: {:?}",
                        cycle.order_requests
                    );
                }
            }
        }
        let next = move_reference_engine_fair(&mut engine, 7, 102.).order_requests;
        assert!(next.is_empty(), "nothing changed: {next:?}");
        let next = move_reference_engine_fair(&mut engine, 8, 102.5).order_requests;
        assert!(
            next.len() == 2 && next.iter().all(|r| matches!(r, OrderRequest::Replace(_))),
            "{next:?}"
        );
    }
}

#[test]
fn recovered_reference_requotes_each_side_after_its_cancel_ack() {
    for mode in ["modify", "cancel_and_submit"] {
        for rollback in [false, true] {
            let mut engine = resting_reference_engine(mode);
            let lost = engine
                .on_market_data_packet(reference_packet(5, None))
                .unwrap();
            assert!(
                engine
                    .on_market_data_packet(reference_packet(6, Some(102.)))
                    .unwrap()
                    .order_requests
                    .is_empty()
            );
            if rollback {
                let rejected = lost
                    .order_requests
                    .iter()
                    .map(|request| OrderEvent::CancelRejected {
                        timestamp: 7,
                        internal_order_id: request.internal_order_id().clone(),
                        reason: RejectReason::BatchRolledBack,
                        transaction_hash: None,
                    })
                    .collect();
                let retries: Vec<_> = engine
                    .on_order_events(rejected)
                    .unwrap()
                    .into_iter()
                    .flat_map(|cycle| cycle.order_requests)
                    .collect();
                assert_reference_requotes(&mut engine, &retries);
            } else {
                assert_reference_requotes(&mut engine, &lost.order_requests);
            }
        }
    }
}

#[test]
fn previous_packet_reference_back_inside_collar_retries_blocked_quotes() {
    let mut engine = order_reference_engine(Some(serde_json::json!({
        "type":"PreviousPacket", "id":"PreviousPacket:risk", "input_signal":"Midpoint:risk"
    })));
    for (ts, ask) in [(3, 140.), (4, 102.)] {
        assert!(
            engine
                .on_market_data_packet(reference_packet(ts, Some(ask)))
                .unwrap()
                .order_requests
                .is_empty()
        );
    }
    let cycle = engine
        .on_market_data_packet(reference_packet(5, Some(102.)))
        .unwrap();
    assert_eq!(cycle.order_requests.len(), 2);
    assert!(
        cycle
            .order_requests
            .iter()
            .all(|r| matches!(r,OrderRequest::Submit(s) if s.reference_price==Some(101.)))
    );
}

#[test]
fn previous_packet_reference_cancels_and_recovers_on_quiet_decisions() {
    let mut engine = order_reference_engine(Some(serde_json::json!({
        "type":"PreviousPacket", "id":"PreviousPacket:risk", "input_signal":"Midpoint:risk"
    })));
    let valid = |ts| reference_packet(ts, Some(102.0));
    // PreviousPacket first exposes its price during cleanup.
    assert!(
        engine
            .on_market_data_packet(valid(3))
            .unwrap()
            .order_requests
            .is_empty()
    );
    let submitted = engine.on_market_data_packet(valid(4)).unwrap();
    assert_eq!(submitted.order_requests.len(), 2);
    engine
        .on_order_events(
            submitted
                .order_requests
                .iter()
                .enumerate()
                .map(|(i, request)| OrderEvent::Accepted {
                    timestamp: 5,
                    internal_order_id: request.internal_order_id().clone(),
                    venue_order_id: VenueOrderId::from(format!("v{i}")),
                    transaction_hash: None,
                })
                .collect(),
        )
        .unwrap();

    // Without a collar only changes in usability require a wakeup.
    engine.strategy.max_order_price_deviation_bps.clear();
    engine
        .on_market_data_packet(reference_packet(6, Some(103.0)))
        .unwrap();
    assert!(engine.strategy.reference_wakeups.is_empty());
    let lost = engine
        .on_market_data_packet(reference_packet(7, None))
        .unwrap();
    assert!(lost.order_requests.is_empty());
    let quiet = engine
        .on_market_data_packet(reference_packet(8, None))
        .unwrap();
    assert_eq!(quiet.order_requests.len(), 2);
    engine
        .on_order_events(
            quiet
                .order_requests
                .iter()
                .map(|request| {
                    let OrderRequest::Cancel(cancel) = request else {
                        panic!("{request:?}")
                    };
                    OrderEvent::CancelAccepted {
                        timestamp: 9,
                        internal_order_id: cancel.internal_order_id.clone(),
                        transaction_hash: None,
                    }
                })
                .collect(),
        )
        .unwrap();
    assert!(
        engine
            .on_market_data_packet(valid(10))
            .unwrap()
            .order_requests
            .is_empty()
    );
    let resumed = engine.on_time_clock(11, &[]).unwrap();
    assert_eq!(resumed.order_requests.len(), 2);
    assert!(resumed.order_requests.iter().all(|request|
        matches!(request, OrderRequest::Submit(submit) if submit.reference_price == Some(101.0))));
}

#[test]
fn shared_cleanup_checks_each_reference_once_and_only_wakes_its_users() {
    let mut engine = order_reference_engine(Some(serde_json::json!({
        "type":"PreviousPacket", "id":"PreviousPacket:risk", "input_signal":"Midpoint:risk"
    })));
    let mut other = order_reference_engine(None);
    other.strategy.actors_mut()[0].order_reference_price = None;
    let data = &mut engine.market_data;
    let actors = engine.strategy.actors();
    let mut batch = ValuationBatch::for_actors(
        data,
        actors.iter().chain(actors).chain(other.strategy.actors()),
    );
    data.on_packet_signal_notifications(reference_packet(3, Some(102.0)));
    batch.capture(data);
    data.on_before_end_of_packet();
    data.on_after_packet();
    let changes: Vec<_> = batch.changed_order_references(data).collect();
    assert_eq!(
        changes,
        vec![(&SignalId::from("PreviousPacket:risk"), true)]
    );
    for (id, usability_changed) in changes {
        engine.strategy.wake_order_reference(id, usability_changed);
        other.strategy.wake_order_reference(id, usability_changed);
    }
    assert_eq!(
        engine.strategy.reference_wakeups,
        vec![InstrumentId::from("KURU2.MONUSDC")]
    );
    assert!(other.strategy.reference_wakeups.is_empty());
}

#[test]
fn end_of_packet_reference_becoming_usable_wakes_the_next_decision() {
    let mut engine = order_reference_engine(Some(serde_json::json!({
        "type":"Aggregate", "id":"Aggregate:risk", "input_signal":"Midpoint:risk", "mode":"last"
    })));
    let first = engine
        .on_market_data_packet(reference_packet(3, Some(102.0)))
        .unwrap();
    assert!(first.order_requests.is_empty());
    let quiet = engine
        .on_market_data_packet(reference_packet(4, Some(102.0)))
        .unwrap();
    assert_eq!(quiet.order_requests.len(), 2);
}

#[test]
fn order_reference_controls_collar_and_notional_independently_of_valuation() {
    let mut engine = order_reference_engine(None);
    let risk = reference_packet;
    let blocked = engine.on_market_data_packet(risk(3, Some(300.))).unwrap();
    assert!(blocked.order_requests.is_empty());
    // A change to the reference alone wakes the Quoter.
    let cycle = engine.on_market_data_packet(risk(4, Some(102.))).unwrap();
    assert_eq!(cycle.order_requests.len(), 2);
    let mut acks = vec![];
    for (idx, request) in cycle.order_requests.iter().enumerate() {
        let OrderRequest::Submit(submit) = request else {
            panic!("{request:?}")
        };
        assert_eq!(submit.reference_price, Some(101.));
        assert_eq!(
            submit.price,
            if submit.side == Side::Buy { 99. } else { 101. }
        );
        acks.push(OrderEvent::Accepted {
            timestamp: 5,
            internal_order_id: submit.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(format!("v{idx}")),
            transaction_hash: None,
        });
    }
    engine.on_order_events(acks).unwrap();
    let invalid = engine.on_market_data_packet(risk(6, None)).unwrap();
    assert_eq!(invalid.order_requests.len(), 2);
    let cancels = invalid
        .order_requests
        .iter()
        .map(|request| {
            let OrderRequest::Cancel(cancel) = request else {
                panic!("{request:?}")
            };
            OrderEvent::CancelAccepted {
                timestamp: 7,
                internal_order_id: cancel.internal_order_id.clone(),
                transaction_hash: None,
            }
        })
        .collect::<Vec<_>>();
    for cycle in engine.on_order_events(cancels).unwrap() {
        assert!(cycle.order_requests.is_empty());
    }
    let resumed = engine.on_market_data_packet(risk(8, Some(102.))).unwrap();
    assert_eq!(resumed.order_requests.len(), 2);
    let accepted = resumed
        .order_requests
        .iter()
        .enumerate()
        .map(|(i, request)| OrderEvent::Accepted {
            timestamp: 9,
            internal_order_id: request.internal_order_id().clone(),
            venue_order_id: VenueOrderId::from(format!("resumed{i}")),
            transaction_hash: None,
        })
        .collect();
    engine.on_order_events(accepted).unwrap();
    let moved = engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            10,
            "COINBASE.MONUSD",
            [FeedBookLevel::aggregate(101.0, 10.0)],
            [FeedBookLevel::aggregate(103.0, 10.0)],
        )))
        .unwrap();
    assert!(!moved.order_requests.is_empty());
    for request in &moved.order_requests {
        let OrderRequest::Replace(replace) = request else {
            panic!("{request:?}")
        };
        assert_eq!(replace.submit.reference_price, Some(101.));
    }
}

#[test]
fn strategy_engine_annotates_submit_and_replace_and_cancels_out_of_collar_modify() {
    let config = StrategyConfig::from_json(
        r#"{
            "actors": [
                {
                    "type": "Quoter",
                    "id": "Quoter:q1",
                    "instrument": "KURU2.MONUSDC",
                    "valuation": "Midpoint:ref",
                    "quantity": 10,
                    "baseline_edge_bps": 100,
                    "prop_skew_entry": 0,
                    "prop_skew_exit": 0,
                    "iterations_widen": 1,
                    "iterations_max": 2,
                    "prop_maintain": 0.5,
                    "price_change_mode": "modify",
                    "post_only": true
                }
            ],
            "signals": [
                {
                    "type": "Midpoint",
                    "id": "Midpoint:ref",
                    "instrument": "COINBASE.MONUSD"
                }
            ],
            "feeds": [
                {
                    "type": "KuruBook",
                    "instrument": "KURU2.MONUSDC"
                },
                {
                    "type": "CoinbaseBook",
                    "instrument": "COINBASE.MONUSD"
                }
            ],
            "max_order_price_deviation_bps": {
                "KURU2.MONUSDC": 500
            },
            "pnl_monitor_params": {
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1500,
                "pnl_mark_resume_delay_seconds": 0
            }
        }"#,
    )
    .unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    // Seed traded book: Microprice = (99*10 + 101*30) / (30 + 10) = 100.5.
    engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            100,
            "KURU2.MONUSDC",
            vec![FeedBookLevel::aggregate(99.0, 30.0)],
            vec![FeedBookLevel::aggregate(101.0, 10.0)],
        )))
        .unwrap();
    // Seed reference feed at 100.0 -> Quoter submits bid & ask within collar.
    let submit_cycle = engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            101,
            "COINBASE.MONUSD",
            vec![FeedBookLevel::aggregate(99.5, 10.0)],
            vec![FeedBookLevel::aggregate(100.5, 10.0)],
        )))
        .unwrap();
    assert_eq!(submit_cycle.order_requests.len(), 2);
    let mut accept_events = Vec::new();
    for (idx, request) in submit_cycle.order_requests.iter().enumerate() {
        match request {
            OrderRequest::Submit(submit) => {
                assert_close(submit.reference_price.unwrap(), 100.5);
                accept_events.push(OrderEvent::Accepted {
                    timestamp: 102,
                    internal_order_id: submit.internal_order_id.clone(),
                    venue_order_id: VenueOrderId::from(format!("v{idx}")),
                    transaction_hash: None,
                });
            }
            other => panic!("expected Submit, got {other:?}"),
        }
    }
    engine.on_order_events(accept_events).unwrap();

    // Move reference slightly (+100 bps, still inside 500 bps collar) -> Replace with reference_price.
    let replace_cycle = engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            110,
            "COINBASE.MONUSD",
            vec![FeedBookLevel::aggregate(100.5, 10.0)],
            vec![FeedBookLevel::aggregate(101.5, 10.0)],
        )))
        .unwrap();
    let replaces: Vec<_> = replace_cycle
        .order_requests
        .iter()
        .filter_map(|req| match req {
            OrderRequest::Replace(replace) => Some(replace),
            _ => None,
        })
        .collect();
    assert!(!replaces.is_empty(), "expected Replace requests");
    for replace in &replaces {
        assert_close(replace.submit.reference_price.unwrap(), 100.5);
    }

    // Accept the replacement orders so they are resting again.
    let mut replace_acks = Vec::new();
    for (idx, replace) in replaces.iter().enumerate() {
        replace_acks.push(OrderEvent::CancelAccepted {
            timestamp: 111,
            internal_order_id: replace.cancel.internal_order_id.clone(),
            transaction_hash: None,
        });
        replace_acks.push(OrderEvent::Accepted {
            timestamp: 111,
            internal_order_id: replace.submit.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(format!("v_rep_{idx}")),
            transaction_hash: None,
        });
    }
    engine.on_order_events(replace_acks).unwrap();

    // Spike reference feed to 200.0 (far outside 500 bps collar) -> ModifyLimit converts to Cancel.
    let collar_cycle = engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            120,
            "COINBASE.MONUSD",
            vec![FeedBookLevel::aggregate(199.5, 10.0)],
            vec![FeedBookLevel::aggregate(200.5, 10.0)],
        )))
        .unwrap();
    assert!(!collar_cycle.order_requests.is_empty());
    assert!(
        collar_cycle
            .order_requests
            .iter()
            .all(|req| matches!(req, OrderRequest::Cancel(_))),
        "out-of-collar modify must emit only Cancel requests, got {:?}",
        collar_cycle.order_requests
    );
}

#[test]
fn runtime_cancels_quoter_in_cancel_only_modes_when_book_or_valuation_missing() {
    let cancel_all = vec![OrderIntent::CancelAllForActor {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
    }];
    let empty_books: BTreeMap<InstrumentId, BookEvent> = BTreeMap::new();
    let empty_fair_values: BTreeMap<SignalId, SignalSnapshot> = BTreeMap::new();
    let valid_fair_values =
        BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let accepted = ActorOrderEvent {
        timestamp: 42,
        internal_order_id: InternalOrderId::from("Strategy:test|Quoter:q1|buy|1"),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
        status: ActorOrderStatus::Resting,
        remaining_quantity: 10.0,
        filled_quantity: 0.0,
        event: ActorOrderEventKind::Accepted,
    };

    for mode in [
        StrategyMode::NormalPaused,
        StrategyMode::ReducePositionPaused,
        StrategyMode::NormalOutsideTradingHours,
        StrategyMode::ReducePositionOutsideTradingHours,
        StrategyMode::Stopped,
    ] {
        let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
        state.mode = mode;
        let mut runtime = StrategyRuntime::new(state);
        runtime.add_actor(ActorSlot::new(
            Box::new(sample_quoter()),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        ));
        runtime.add_actor(ActorSlot::new(
            Box::new(sample_aggressor()),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        ));

        for fair_values in [&empty_fair_values, &valid_fair_values] {
            assert_eq!(
                runtime.collect_actor_intents_from_updates(fair_values, &empty_books, &[], true),
                cancel_all,
                "forced update in {mode:?}"
            );
            assert_eq!(
                runtime.collect_actor_intents_from_order_events(
                    fair_values,
                    &empty_books,
                    std::slice::from_ref(&accepted),
                    false,
                ),
                cancel_all,
                "order event in {mode:?}"
            );
        }
    }
}

#[test]
fn runtime_skips_actors_in_trading_modes_when_book_or_valuation_missing() {
    let empty_books: BTreeMap<InstrumentId, BookEvent> = BTreeMap::new();
    let empty_fair_values: BTreeMap<SignalId, SignalSnapshot> = BTreeMap::new();
    let valid_fair_values =
        BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);

    for mode in [StrategyMode::Normal, StrategyMode::ReducePosition] {
        let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
        state.mode = mode;
        let mut runtime = StrategyRuntime::new(state);
        runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), 10.0);
        runtime.add_actor(ActorSlot::new(
            Box::new(sample_quoter()),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        ));

        assert!(
            runtime
                .collect_actor_intents_from_updates(&valid_fair_values, &empty_books, &[], true)
                .is_empty(),
            "missing book in {mode:?}"
        );
        assert!(
            runtime
                .collect_actor_intents_from_updates(&empty_fair_values, &books(), &[], true)
                .is_empty(),
            "missing valuation in {mode:?}"
        );
    }
}

/// A runtime in `ReducePosition` with an Aggressor on `KURU1.MONUSDC`, whose
/// venue sizes orders in 0.001s with a minimum order value of 10.
fn reduce_position_runtime() -> StrategyRuntime {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    state.mode = StrategyMode::ReducePosition;
    let mut runtime = StrategyRuntime::new(state);
    runtime.add_actor(
        ActorSlot::new(
            Box::new(sample_aggressor()),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        )
        .with_order_rules(OrderSizeRules {
            size_units: Some(1_000.0),
            min_notional: 10.0,
            min_quantity: 0.0,
        }),
    );
    runtime
}

fn marks_at(price: f64) -> BTreeMap<InstrumentId, f64> {
    BTreeMap::from([
        (InstrumentId::from("KURU1.MONUSDC"), price),
        (InstrumentId::from("REF.MONUSDC"), price),
    ])
}

#[test]
fn reduce_position_stops_once_flat() {
    let mut runtime = reduce_position_runtime();
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), 0.0);

    runtime.stop_reduce_position_when_flat(false, Some(&marks_at(5.0)));

    assert_eq!(runtime.state.mode, StrategyMode::Stopped);
    assert_eq!(
        runtime
            .state
            .take_mode_changes()
            .iter()
            .map(ModeChange::message)
            .collect::<Vec<_>>(),
        vec!["strategy mode ReducePosition -> Stopped: flat in ReducePosition"],
    );
}

/// A leftover no reducing order can trade counts as flat: under one step of
/// the size grid, or worth less than the venue's minimum at the PnL mark.
#[test]
fn reduce_position_counts_an_untradable_leftover_as_flat() {
    for (position, mark) in [(0.0004, 5.0), (-0.0004, 5.0), (1.999, 5.0), (-1.999, 5.0)] {
        let mut runtime = reduce_position_runtime();
        runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), position);

        runtime.stop_reduce_position_when_flat(false, Some(&marks_at(mark)));

        assert_eq!(
            runtime.state.mode,
            StrategyMode::Stopped,
            "position {position} at {mark}"
        );
    }
}

/// A strategy that stops holding a position says what it holds and why no
/// order can reduce it, so the stop does not read as a missed position.
#[test]
fn reduce_position_names_the_leftover_it_counts_as_flat() {
    let reason = |position: f64| {
        let mut runtime = reduce_position_runtime();
        runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), position);
        runtime.stop_reduce_position_when_flat(false, Some(&marks_at(5.0)));
        runtime
            .state
            .take_mode_changes()
            .iter()
            .map(ModeChange::message)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        reason(1.5),
        vec![
            "strategy mode ReducePosition -> Stopped: flat in ReducePosition: KURU1.MONUSDC \
             position 1.5 is worth 7.50 at 5, under the minimum order (value 10)"
        ],
    );
    assert_eq!(
        reason(-0.0004),
        vec![
            "strategy mode ReducePosition -> Stopped: flat in ReducePosition: KURU1.MONUSDC \
             position -0.0004 is under one size step (0.001)"
        ],
    );
}

#[test]
fn reduce_position_keeps_reducing_a_tradable_position() {
    for position in [2.0, -2.0, 1_000.0] {
        let mut runtime = reduce_position_runtime();
        runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), position);

        runtime.stop_reduce_position_when_flat(false, Some(&marks_at(5.0)));

        assert_eq!(
            runtime.state.mode,
            StrategyMode::ReducePosition,
            "position {position}"
        );
    }
}

/// Every instrument must be flat: a flat leg does not stop a strategy still
/// holding another, which no Actor here can reduce.
#[test]
fn reduce_position_waits_for_every_instrument_to_be_flat() {
    let mut runtime = reduce_position_runtime();
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), 0.0);
    runtime.set_position_for_instrument(&"REF.MONUSDC".into(), 1e-9);

    runtime.stop_reduce_position_when_flat(false, Some(&marks_at(5.0)));

    assert_eq!(runtime.state.mode, StrategyMode::ReducePosition);
}

/// An order that can still fill could move the position off flat, which a
/// strategy in `Stopped` mode would not reduce.
#[test]
fn reduce_position_waits_for_open_orders_before_stopping() {
    let mut runtime = reduce_position_runtime();

    runtime.stop_reduce_position_when_flat(true, Some(&marks_at(5.0)));
    assert_eq!(runtime.state.mode, StrategyMode::ReducePosition);

    runtime.stop_reduce_position_when_flat(false, None);
    assert_eq!(runtime.state.mode, StrategyMode::ReducePosition);
}

#[test]
fn only_reduce_position_stops_when_flat() {
    for mode in [
        StrategyMode::Normal,
        StrategyMode::NormalPaused,
        StrategyMode::ReducePositionPaused,
        StrategyMode::NormalOutsideTradingHours,
        StrategyMode::ReducePositionOutsideTradingHours,
    ] {
        let mut runtime = reduce_position_runtime();
        runtime.state.mode = mode;

        runtime.stop_reduce_position_when_flat(false, Some(&marks_at(5.0)));

        assert_eq!(runtime.state.mode, mode);
    }
}

/// A strategy in `ReducePosition` sells its long down to flat, then moves to
/// `Stopped` at the next cycle, once its sell has filled.
#[test]
fn engine_stops_reduce_position_after_its_reducing_fill() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:engine",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            { "id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC" }
          ],
          "feeds": [
            { "instrument": "KURU1.MONUSDC" },
            { "instrument": "REF.MONUSDC" }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01)
            .with_strategy_id("Strategy:engine")
            .with_starting_position("KURU1.MONUSDC", 400.0),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    engine.strategy.state.set_mode(
        StrategyMode::ReducePosition,
        ModeChangeCause::ControlCommand,
        "operator",
    );
    seed_feeds(&mut engine);
    for (timestamp, instrument, side, price) in [
        (1, "REF.MONUSDC", Side::Buy, 99.0),
        (2, "REF.MONUSDC", Side::Buy, 100.0),
        (3, "KURU1.MONUSDC", Side::Buy, 99.0),
        (4, "KURU1.MONUSDC", Side::Sell, 101.0),
    ] {
        engine
            .on_book_update(
                instrument,
                BookUpdate::new(timestamp, side, price, 0.0, 10_000.0),
            )
            .unwrap();
    }
    // Complete the reference book last so the first quotes see both traded sides.
    let quote_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();

    let [OrderRequest::Submit(sell)] = quote_cycle.order_requests.as_slice() else {
        panic!("expected one submit, got {:?}", quote_cycle.order_requests);
    };
    assert_eq!((sell.side, sell.quantity), (Side::Sell, 400.0));
    assert_eq!(engine.strategy.state.mode, StrategyMode::ReducePosition);
    // The marks pausing it until the reference book was whole.
    engine.take_mode_changes();

    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 6,
            internal_order_id: sell.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-sell-1"),
            transaction_hash: None,
        })
        .unwrap();
    engine
        .on_order_event(OrderEvent::Filled {
            timestamp: 7,
            internal_order_id: sell.internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Sell,
            price: sell.price,
            quantity: 400.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: true,
        })
        .unwrap();
    assert_eq!(
        engine
            .strategy
            .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        0.0
    );

    let cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(8, Side::Sell, 100.5, 101.0, 10_000.0),
        )
        .unwrap();

    assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
    assert_eq!(cycle.metrics.unwrap().mode, StrategyMode::Stopped);
    assert!(cycle.order_requests.is_empty());
    assert_eq!(
        engine
            .take_mode_changes()
            .iter()
            .map(ModeChange::message)
            .collect::<Vec<_>>(),
        vec!["strategy mode ReducePosition -> Stopped: flat in ReducePosition"],
    );

    // The venue takes the closing fill back, so there is a long to sell again.
    let cycle = engine
        .on_order_event(OrderEvent::FillReversed {
            timestamp: 9,
            internal_order_id: sell.internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            side: Side::Sell,
            price: sell.price,
            quantity: 400.0,
            fee_quote: 0.0,
        })
        .unwrap();
    assert_eq!(engine.strategy.state.mode, StrategyMode::ReducePosition);
    assert_eq!(cycle.metrics.unwrap().mode, StrategyMode::ReducePosition);
    let [OrderRequest::Submit(again)] = cycle.order_requests.as_slice() else {
        panic!("expected one submit, got {:?}", cycle.order_requests);
    };
    assert_eq!((again.side, again.quantity), (Side::Sell, 400.0));
}

/// Only a stop for being flat is undone by a reversed fill, and only into the
/// reducing mode the PnL marks and trading hours allow.
#[test]
fn a_reversed_fill_resumes_reducing_only_after_a_flat_stop() {
    let stopped = |marks_valid_since| {
        let mut state =
            flat_state(DrawdownParams::new(10.0, 20.0).with_pnl_mark_resume_delay_seconds(1.0));
        state.set_mode(
            StrategyMode::ReducePosition,
            ModeChangeCause::ControlCommand,
            "operator",
        );
        state.pnl_marks_valid_since = marks_valid_since;
        state.stop_when_flat("flat".to_owned());
        state
    };
    let now = 5_000_000_000;
    for (marks_valid_since, expected) in [
        (Some(1), StrategyMode::ReducePosition),
        (Some(now - 1), StrategyMode::ReducePositionPaused),
        (None, StrategyMode::ReducePositionPaused),
    ] {
        let mut state = stopped(marks_valid_since);
        // Cycles in between leave the reason for the stop alone.
        state.mark_to_position_value_at(100.0, 0.0, 0.0, now);
        state.pnl_marks_valid_since = marks_valid_since;
        state.apply_trading_hours(now);
        state.resume_reducing_after_reversal(now);
        assert_eq!(state.mode, expected);
    }

    // An operator, or a shutdown, confirming the stop makes it final.
    let mut state = stopped(Some(1));
    state.set_mode(
        StrategyMode::Stopped,
        ModeChangeCause::ControlCommand,
        "operator",
    );
    state.resume_reducing_after_reversal(now);
    assert_eq!(state.mode, StrategyMode::Stopped);

    // So does drawdown past the shutdown limit.
    let mut state = stopped(Some(1));
    state.mark_to_position_value_at(100.0, -30.0, 0.0, now);
    state.resume_reducing_after_reversal(now);
    assert_eq!(state.mode, StrategyMode::Stopped);
}

#[test]
fn runtime_collects_reduce_only_aggressor_sell_after_drawdown() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    state.mode = StrategyMode::ReducePosition;

    let mut runtime = StrategyRuntime::new(state);
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), 500.0);
    runtime.add_actor(ActorSlot::new(
        Box::new(sample_aggressor()),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));

    let mut books = books();
    books.insert(
        InstrumentId::from("KURU1.MONUSDC"),
        BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.02, 700.0)],
            vec![BookLevel::new(99.98, 600.0)],
        ),
    );

    assert_eq!(
        runtime.collect_actor_intents(fair_value(100.0, true), &books),
        vec![OrderIntent::SubmitIoc {
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
            limit_price: 100.01,
            quantity: 500.0,
        }]
    );
}

#[test]
fn runtime_blocks_sell_intents_that_would_exceed_max_short_position() {
    let state = flat_state(DrawdownParams::new(500.0, 1500.0)).with_max_short_position(1000.0);

    let mut runtime = StrategyRuntime::new(state);
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), -600.0);
    runtime.add_actor(ActorSlot::new(
        Box::new(sample_aggressor()),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));

    let books = BTreeMap::from([(
        InstrumentId::from("KURU1.MONUSDC"),
        BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.02, 700.0)],
            vec![BookLevel::new(101.0, 600.0)],
        ),
    )]);

    assert!(
        runtime
            .collect_actor_intents(fair_value(100.0, true), &books)
            .is_empty()
    );
}

#[test]
fn blocked_submit_then_cancel_reprice_cancels_all_stale_sells() {
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    for (collar, sell_count) in [(false, 1), (true, 1), (false, 2), (true, 2)] {
        let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
        if !collar {
            state = state.with_max_short_position(1000.0 * (sell_count - 1) as f64);
        }
        let mut runtime = StrategyRuntime::new(state);
        if collar {
            runtime = runtime.with_max_order_price_deviation_bps(instrument.clone(), 100.0);
        }
        runtime.set_position_for_instrument(&instrument, 1000.0);
        let quoter = Quoter::with_price_change_mode(
            ActorParams::new(
                "Quoter:q1",
                instrument.clone(),
                1000.0,
                monte_actors::IterationLimits::quoter(50.0, 100.0, 0.0),
                2.0,
                0.5,
                0.25,
            ),
            0.5,
            monte_actors::QuoterPriceChangeMode::SubmitThenCancel,
        );
        assert!(!monte_actors::Actor::cancel_side_on_blocked_submit(
            &quoter.clone().with_levels(3, None)
        ));
        runtime.add_actor(ActorSlot::new(
            Box::new(quoter),
            "Midpoint:fair",
            instrument.clone(),
            0.01,
        ));
        let mut manager = OrderManager::new("Strategy:test");
        let actor_id = ActorId::from("Quoter:q1");
        let mut sell_ids = Vec::new();
        // Keep a bid on the book to check that the fallback is side-specific.
        for i in 0..=sell_count {
            let side = if i == 0 { Side::Buy } else { Side::Sell };
            let requests = manager
                .apply_intents(
                    [OrderIntent::SubmitLimit {
                        actor_id: actor_id.clone(),
                        instrument: instrument.clone(),
                        side,
                        price: 99.0 + i as f64,
                        quantity: 1000.0,
                        post_only: true,
                    }],
                    10 + i,
                )
                .unwrap();
            let id = requests[0].internal_order_id().clone();
            manager
                .apply_order_event(OrderEvent::Accepted {
                    timestamp: 10 + i,
                    internal_order_id: id.clone(),
                    venue_order_id: VenueOrderId::from(format!("v-{i}")),
                    transaction_hash: None,
                })
                .unwrap();
            if side == Side::Sell {
                sell_ids.push(id);
            }
        }
        if sell_count == 2 {
            // The replacement rested but the venue refused to cancel its predecessor.
            manager
                .apply_intents(
                    [OrderIntent::CancelOrder {
                        actor_id: actor_id.clone(),
                        instrument: instrument.clone(),
                        internal_order_id: sell_ids[0].clone(),
                    }],
                    13,
                )
                .unwrap();
            manager
                .apply_order_event(OrderEvent::CancelRejected {
                    timestamp: 14,
                    internal_order_id: sell_ids[0].clone(),
                    reason: RejectReason::VenueError("rejected".into()),
                    transaction_hash: None,
                })
                .unwrap();
        }
        runtime.sync_resting_orders(&manager);
        let intents = runtime.collect_actor_intents(fair_value(105.0, true), &books());
        assert!(!intents.iter().any(|intent| matches!(
            intent,
            OrderIntent::SubmitLimit {
                side: Side::Sell,
                ..
            }
        )));
        // The bid can independently hit the collar. Apply only the sell fallback.
        let fallback = OrderIntent::CancelAllForSide {
            actor_id,
            instrument: instrument.clone(),
            side: Side::Sell,
        };
        assert!(intents.contains(&fallback), "{intents:?}");
        let requests = manager.apply_intents([fallback], 15).unwrap();
        assert_eq!(requests.len(), sell_ids.len());
        for id in sell_ids {
            assert!(requests.iter().any(|request| matches!(
                request,
                OrderRequest::Cancel(cancel) if cancel.internal_order_id == id
            )));
        }
    }
}

/// The resting sell can still fill until the venue confirms its cancel, so
/// the cancel frees no short capacity for a replacement in the same cycle.
#[test]
fn runtime_short_limit_counts_a_sell_until_its_cancel_is_confirmed() {
    let state = flat_state(DrawdownParams::new(500.0, 1500.0)).with_max_short_position(1000.0);

    let mut runtime = StrategyRuntime::new(state);
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), -900.0);
    runtime.add_actor(
        ActorSlot::new(
            Box::new(StaticIntentActor::new(
                "Actor:test",
                vec![
                    OrderIntent::Cancel {
                        actor_id: ActorId::from("Actor:test"),
                        instrument: InstrumentId::from("KURU1.MONUSDC"),
                        side: Side::Sell,
                    },
                    OrderIntent::SubmitLimit {
                        actor_id: ActorId::from("Actor:test"),
                        instrument: InstrumentId::from("KURU1.MONUSDC"),
                        side: Side::Sell,
                        price: 101.0,
                        quantity: 100.0,
                        post_only: false,
                    },
                ],
            )),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        )
        .with_resting_orders(vec![RestingOrder {
            internal_order_id: InternalOrderId::from("resting-sell"),
            side: Side::Sell,
            price: 100.0,
            price_slack: 0.0,
            remaining_quantity: 100.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }]),
    );

    // 900 short plus the 100 resting sell is already the 1000 limit.
    assert_eq!(
        runtime.collect_actor_intents(fair_value(100.0, true), &books()),
        vec![OrderIntent::Cancel {
            actor_id: ActorId::from("Actor:test"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
        }]
    );
}

/// An unanswered IOC sell can still fill, whichever Actor sent it, so it
/// counts toward the short limit of every Actor on the instrument.
#[test]
fn runtime_short_limit_counts_unanswered_ioc_sells() {
    let state = flat_state(DrawdownParams::new(500.0, 1500.0)).with_max_short_position(1000.0);
    let submit = |quantity| OrderIntent::SubmitLimit {
        actor_id: ActorId::from("Actor:test"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Sell,
        price: 101.0,
        quantity,
        post_only: false,
    };

    let mut runtime = StrategyRuntime::new(state);
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), -600.0);
    runtime.add_actor(ActorSlot::new(
        Box::new(StaticIntentActor::new(
            "Actor:test",
            vec![submit(100.0), submit(1.0)],
        )),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let mut ioc_sender = ActorSlot::new(
        Box::new(StaticIntentActor::new("Actor:ioc", Vec::new())),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    );
    ioc_sender.in_flight_ioc = InFlightIoc {
        buy: 500.0,
        sell: 300.0,
        ..InFlightIoc::default()
    };
    runtime.add_actor(ioc_sender);

    assert_eq!(runtime.working_sell_quantity(), 300.0);
    // 600 short plus 300 in flight plus 100 is exactly the 1000 limit, so
    // one more unit is refused. Buys in flight do not offset sells.
    assert_eq!(
        runtime.collect_actor_intents(fair_value(100.0, true), &books()),
        vec![submit(100.0)]
    );
}

/// A modify in flight lists the old and the new sell, but only one can end
/// up resting, so short capacity counts the larger, not both.
#[test]
fn runtime_short_limit_counts_a_modify_in_flight_once() {
    let state = flat_state(DrawdownParams::new(500.0, 1500.0)).with_max_short_position(1000.0);
    let submit = OrderIntent::SubmitLimit {
        actor_id: ActorId::from("Actor:test"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Sell,
        price: 102.0,
        quantity: 80.0,
        post_only: false,
    };

    let mut runtime = StrategyRuntime::new(state);
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), -800.0);
    runtime.add_actor(
        ActorSlot::new(
            Box::new(StaticIntentActor::new("Actor:test", vec![submit.clone()])),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        )
        .with_resting_orders(vec![
            RestingOrder {
                internal_order_id: InternalOrderId::from("old-sell"),
                side: Side::Sell,
                price: 100.0,
                price_slack: 0.0,
                remaining_quantity: 100.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::PendingCancel,
                parent_internal_order_id: None,
                modify_group: None,
            },
            RestingOrder {
                internal_order_id: InternalOrderId::from("new-sell"),
                side: Side::Sell,
                price: 101.0,
                price_slack: 0.0,
                remaining_quantity: 120.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::PendingSubmit,
                parent_internal_order_id: Some(InternalOrderId::from("old-sell")),
                modify_group: None,
            },
        ]),
    );

    assert_eq!(runtime.working_sell_quantity(), 120.0);
    // 800 short plus 120 working plus 80 more is exactly the 1000 limit.
    assert_eq!(
        runtime.collect_actor_intents(fair_value(100.0, true), &books()),
        vec![submit]
    );
}

#[test]
fn runtime_short_limit_groups_modifies_across_a_missing_parent() {
    let instrument = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
    let actor = ActorId::from("Actor:test");
    let modify = |price, quantity| OrderIntent::ModifyLimit {
        actor_id: actor.clone(),
        instrument: instrument.clone(),
        side: Side::Sell,
        price,
        quantity,
    };
    let submit = OrderIntent::SubmitLimit {
        actor_id: actor.clone(),
        instrument: instrument.clone(),
        side: Side::Sell,
        price: 101.0,
        quantity: 1.0,
        post_only: true,
    };
    let mut manager = OrderManager::new("Strategy:test");
    let mut ids = vec![];
    for (i, intent) in [
        submit.clone(),
        modify(102., 2.),
        modify(103., 1.),
        modify(104., 1.),
    ]
    .into_iter()
    .enumerate()
    {
        let requests = manager.apply_intents([intent], 10 + i as u64).unwrap();
        ids.push(requests[0].internal_order_id().clone());
        if i == 0 || i == 3 {
            manager
                .apply_order_event(OrderEvent::Accepted {
                    timestamp: 10 + i as u64,
                    internal_order_id: ids[i].clone(),
                    venue_order_id: VenueOrderId::from(format!("v-{i}")),
                    transaction_hash: None,
                })
                .unwrap();
        }
    }
    // A and C leave the book. Only B (unanswered) and D (resting)
    // are visible. A separate sell on the same side counts independently.
    for i in [0, 2] {
        manager
            .apply_order_event(OrderEvent::CancelAccepted {
                timestamp: 15,
                internal_order_id: ids[i].clone(),
                transaction_hash: None,
            })
            .unwrap();
    }
    manager.apply_intents([submit], 16).unwrap();
    let state = flat_state(DrawdownParams::new(500., 1500.)).with_max_short_position(3.);
    let mut runtime = StrategyRuntime::new(state);
    let reprice = modify(105., 2.);
    runtime.add_actor(ActorSlot::new(
        Box::new(StaticIntentActor::new("Actor:test", vec![reprice.clone()])),
        "Midpoint:fair",
        instrument.clone(),
        0.01,
    ));
    runtime.sync_resting_orders(&manager);
    assert_eq!(runtime.working_sell_quantity(), 3.);
    let book = BookEvent::new(
        instrument.clone(),
        vec![BookLevel::new(99., 10.)],
        vec![BookLevel::new(101., 10.)],
    );
    assert_eq!(
        runtime.collect_actor_intents(
            fair_value(100., true),
            &BTreeMap::from([(instrument, book)])
        ),
        vec![reprice]
    );

    // D was partially filled before B landed. Keep D's reserve in
    // addition to B until the fill arrives, even past the pruning window.
    manager
        .apply_order_event(OrderEvent::CancelRejected {
            timestamp: 17,
            internal_order_id: ids[3].clone(),
            reason: RejectReason::ModifyFillPending,
            transaction_hash: None,
        })
        .unwrap();
    manager.apply_intents([], 130_000_000_000).unwrap();
    runtime.sync_resting_orders(&manager);
    assert_eq!(runtime.working_sell_quantity(), 4.);
    manager
        .apply_order_event(OrderEvent::Expired {
            timestamp: 130_000_000_001,
            internal_order_id: ids[3].clone(),
            transaction_hash: None,
        })
        .unwrap();
    runtime.sync_resting_orders(&manager);
    assert_eq!(runtime.working_sell_quantity(), 3.);
}

#[test]
fn runtime_short_limit_for_modify_counts_only_added_sell_quantity() {
    let state = flat_state(DrawdownParams::new(500.0, 1500.0)).with_max_short_position(1000.0);

    let mut runtime = StrategyRuntime::new(state);
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), -880.0);
    runtime.add_actor(
        ActorSlot::new(
            Box::new(StaticIntentActor::new(
                "Actor:test",
                vec![OrderIntent::ModifyLimit {
                    actor_id: ActorId::from("Actor:test"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 120.0,
                }],
            )),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        )
        .with_resting_orders(vec![RestingOrder {
            internal_order_id: InternalOrderId::from("resting-sell"),
            side: Side::Sell,
            price: 100.0,
            price_slack: 0.0,
            remaining_quantity: 100.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }]),
    );

    assert_eq!(
        runtime.collect_actor_intents(fair_value(100.0, true), &books()),
        vec![OrderIntent::ModifyLimit {
            actor_id: ActorId::from("Actor:test"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
            price: 101.0,
            quantity: 120.0,
        }]
    );
}

#[test]
fn runtime_short_limit_converts_blocked_modify_to_cancel() {
    let state = flat_state(DrawdownParams::new(500.0, 1500.0)).with_max_short_position(1000.0);

    let mut runtime = StrategyRuntime::new(state);
    // Position -950 plus resting sell 100 already exceeds max_short_position 1000:
    // a ModifyLimit trying to reprice the resting sell is blocked and must cancel it.
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), -950.0);
    runtime.add_actor(
        ActorSlot::new(
            Box::new(StaticIntentActor::new(
                "Actor:test",
                vec![OrderIntent::ModifyLimit {
                    actor_id: ActorId::from("Actor:test"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 100.0,
                }],
            )),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        )
        .with_resting_orders(vec![RestingOrder {
            internal_order_id: InternalOrderId::from("resting-sell"),
            side: Side::Sell,
            price: 100.0,
            price_slack: 0.0,
            remaining_quantity: 100.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }]),
    );

    assert_eq!(
        runtime.collect_actor_intents(fair_value(100.0, true), &books()),
        vec![OrderIntent::Cancel {
            actor_id: ActorId::from("Actor:test"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
        }]
    );
}

#[test]
fn valuation_becoming_valid_with_unchanged_value_wakes_quoter_and_aggressor() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(ActorSlot::new(
        Box::new(sample_quoter()),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    runtime.add_actor(ActorSlot::new(
        Box::new(Aggressor::new(ActorParams::new(
            "Aggressor:a1",
            "KURU1.MONUSDC",
            1000.0,
            monte_actors::IterationLimits::aggressor(100.0),
            1.0,
            0.0,
            0.0,
        ))),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));

    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let crossed_books = BTreeMap::from([(
        InstrumentId::from("KURU1.MONUSDC"),
        BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.02, 700.0)],
            vec![BookLevel::new(100.05, 700.0)],
        ),
    )]);
    let validity_only = [SignalNotification {
        id: SignalId::from("Midpoint:fair"),
        update: SignalUpdate {
            value_dirty: false,
            validity_changed: true,
        },
    }];

    assert_eq!(
        runtime.collect_actor_intents_from_updates(
            &fair_values,
            &crossed_books,
            &validity_only,
            false
        ),
        vec![
            quoter_submit(Side::Buy, 99.98),
            quoter_submit(Side::Sell, 100.02),
            OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.01,
                quantity: 1000.0,
            },
        ]
    );

    // When both value_dirty and validity_changed fire together, each Actor still
    // emits its intents only once.
    let both = [SignalNotification {
        id: SignalId::from("Midpoint:fair"),
        update: SignalUpdate {
            value_dirty: true,
            validity_changed: true,
        },
    }];
    assert_eq!(
        runtime.collect_actor_intents_from_updates(&fair_values, &crossed_books, &both, false),
        vec![
            quoter_submit(Side::Buy, 99.98),
            quoter_submit(Side::Sell, 100.02),
            OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.01,
                quantity: 1000.0,
            },
        ]
    );
}

#[test]
fn actor_value_callbacks_run_before_actor_validity_callbacks() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(ActorSlot::new(
        Box::new(ProbeActor::new("Actor:probe")),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let notifications = [SignalNotification {
        id: SignalId::from("Midpoint:fair"),
        update: SignalUpdate {
            value_dirty: true,
            validity_changed: true,
        },
    }];

    assert_eq!(
        runtime.collect_actor_intents_from_updates(&fair_values, &books(), &notifications, false),
        vec![
            OrderIntent::Cancel {
                actor_id: ActorId::from("Actor:probe"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            },
            OrderIntent::Cancel {
                actor_id: ActorId::from("Actor:probe"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
            },
        ]
    );
}

#[test]
fn single_valuation_merges_split_updates_before_dispatch() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(ActorSlot::new(
        Box::new(ProbeActor::new("Actor:test")),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let id = SignalId::from("Midpoint:fair");
    let fair_values = BTreeMap::from([(id.clone(), fair_value(100.0, false))]);
    let notice = |id, value_dirty, validity_changed| SignalNotification {
        id,
        update: SignalUpdate {
            value_dirty,
            validity_changed,
        },
    };
    let dispatch = |notifications: &[SignalNotification]| {
        let update = runtime.single_valuation_update(notifications).unwrap();
        runtime.collect_actor_intents_from_updates_and_books(
            &fair_values,
            &books(),
            notifications,
            false,
            &[],
            Some(update),
        )
    };
    let mut notifications = [
        notice(id.clone(), false, true),
        notice("Midpoint:other".into(), true, false),
        notice(id, true, false),
    ];
    assert_eq!(dispatch(&notifications[..2]), vec![cancel(Side::Sell)]);
    let both = vec![cancel(Side::Buy), cancel(Side::Sell)];
    assert_eq!(dispatch(&notifications), both);
    notifications.reverse();
    assert_eq!(dispatch(&notifications), both);
}

#[test]
fn actor_valuation_change_filter_ignores_unrelated_clock_notifications() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(ActorSlot::new(
        Box::new(ProbeActor::new("Actor:probe")),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));

    assert!(!runtime.actor_valuation_notifications_changed(&[
        SignalNotification {
            id: SignalId::from("TimeClock:1s"),
            update: SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            },
        },
        SignalNotification {
            id: SignalId::from("Midpoint:fair"),
            update: SignalUpdate::none(),
        },
    ]));

    assert!(
        runtime.actor_valuation_notifications_changed(&[SignalNotification {
            id: SignalId::from("Midpoint:fair"),
            update: SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            },
        }])
    );
}

#[test]
fn best_price_changes_wake_only_actors_trading_that_book() {
    let mut engine = runner_with_two_resting_quotes(true).0.engine;
    engine.strategy.add_actor(ActorSlot::new(
        Box::new(ProbeActor::new("Actor:probe")),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let snapshot = |time, instrument: &str, bid, ask, size| {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            time,
            instrument,
            [FeedBookLevel::aggregate(bid, size)],
            [FeedBookLevel::aggregate(ask, size)],
        ))
    };
    let mut wakes = |updates| {
        let cycle = engine
            .on_market_data_packet(MarketDataPacket::new(updates))
            .unwrap();
        assert!(cycle.signal_notifications.is_empty());
        cycle.order_intents.iter().any(|intent| {
            matches!(intent, OrderIntent::Cancel { actor_id, .. } if actor_id.as_str() == "Actor:probe")
        })
    };
    let traded = "KURU1.MONUSDC";
    // The reference midpoint stays at 100.5 as its spread widens.
    assert!(!wakes(vec![snapshot(3, "REF.MONUSDC", 99.0, 102.0, 50.0)]));
    assert!(!wakes(vec![snapshot(4, traded, 99.0, 101.0, 50.0)]));
    assert!(wakes(vec![snapshot(5, traded, 99.5, 101.0, 50.0)]));
    assert!(wakes(vec![snapshot(6, traded, 99.5, 102.0, 50.0)]));
    assert!(!wakes(vec![
        snapshot(7, traded, 99.0, 103.0, 50.0),
        snapshot(7, traded, 99.5, 102.0, 50.0),
    ]));
}

#[test]
fn a_new_executable_ask_wakes_the_aggressor_at_unchanged_fair_value() {
    let mut engine = runner_with_two_resting_quotes(true).0.engine;
    engine.strategy.add_actor(ActorSlot::new(
        Box::new(sample_aggressor()),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let cycle = engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Sell, 100.0, 0.0, 1000.0),
        )
        .unwrap();
    assert!(cycle.signal_notifications.is_empty());
    assert!(cycle.order_intents.iter().any(|intent| {
        matches!(
            intent,
            OrderIntent::SubmitIoc {
                side: Side::Buy,
                ..
            }
        )
    }));
}

#[test]
fn impulse_wakeups_compare_with_the_packet_start_after_cleanup() {
    let mut config = quoter_with_reference_feed_config("");
    let impulse = SignalId::from("TradeImpactImpulse:impact");
    config.signals.push(SignalConfig {
        id: Some(impulse.clone()),
        signal_type: Some("TradeImpactImpulse".to_owned()),
        params: Map::from_iter([
            ("instrument".to_owned(), Value::from("REF.MONUSDC")),
            ("metric".to_owned(), Value::from("impact_bps")),
            ("power".to_owned(), Value::from(0.0)),
        ]),
    });
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    engine.strategy.add_actor(ActorSlot::new(
        Box::new(ProbeActor::new("Actor:probe")),
        impulse.clone(),
        "KURU1.MONUSDC",
        0.01,
    ));
    let books = ["KURU1.MONUSDC", "REF.MONUSDC"].map(|instrument| {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            1,
            instrument,
            [FeedBookLevel::aggregate(99.0, 1000.0)],
            [FeedBookLevel::aggregate(101.0, 1000.0)],
        ))
    });
    engine
        .on_market_data_packet(MarketDataPacket::new(books.into()))
        .unwrap();
    // Midpoint trades each emit a dirty zero. A nonzero impact resets to
    // zero during cleanup, so the same impact can wake the next packet.
    for (time, price, count, wakes) in [
        (2, 100.0, 1, false),
        (3, 100.0, 2, false),
        (4, 100.5, 1, true),
        (5, 100.5, 1, true),
        (6, 100.0, 1, false),
    ] {
        let updates = (0..count)
            .map(|_| {
                MarketDataUpdate::trade_update(
                    "REF.MONUSDC",
                    TradeUpdate::new(time, Side::Buy, price, 1.0),
                )
            })
            .collect();
        let cycle = engine
            .on_market_data_packet(MarketDataPacket::new(updates))
            .unwrap();
        assert_eq!(cycle.signal_notifications.len(), count);
        assert!(
            cycle
                .signal_notifications
                .iter()
                .all(|n| n.id == impulse && n.update.value_dirty)
        );
        assert_eq!(cycle.order_intents.iter().any(|intent| {
            matches!(intent, OrderIntent::Cancel { actor_id, .. } if actor_id.as_str() == "Actor:probe")
        }), wakes, "packet {time}");
        assert_eq!(
            engine.market_data.signal_snapshot(&impulse),
            Some(fair_value(0.0, true))
        );
    }
}

#[test]
fn valuation_round_trips_skip_actor_callbacks_but_keep_signal_notifications() {
    let mut engine = StrategyEngine::from_config(
        &quoter_with_reference_feed_config(""),
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let snapshot = |time, instrument: &str, mid: Option<f64>| {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            time,
            instrument,
            mid.map(|v| FeedBookLevel::aggregate(v - 1.0, 1000.0)),
            mid.map(|v| FeedBookLevel::aggregate(v + 1.0, 1000.0)),
        ))
    };
    engine
        .on_market_data_packet(MarketDataPacket::new(vec![
            snapshot(1, "KURU1.MONUSDC", Some(100.0)),
            snapshot(1, "REF.MONUSDC", Some(100.0)),
        ]))
        .unwrap();
    // The probe emits a distinct intent for each callback, even if the
    // Quoter already has the desired orders.
    engine.strategy.add_actor(ActorSlot::new(
        Box::new(ProbeActor::new("Actor:probe")),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let mut run = |time, mids: &[Option<f64>]| {
        engine
            .on_market_data_packet(MarketDataPacket::new(
                mids.iter()
                    .map(|&m| snapshot(time, "REF.MONUSDC", m))
                    .collect(),
            ))
            .unwrap()
    };
    for (time, intermediate) in [(2, Some(99.0)), (3, None)] {
        let cycle = run(time, &[intermediate, Some(100.0)]);
        assert_eq!(cycle.signal_notifications.len(), 2);
        assert!(
            cycle
                .signal_notifications
                .iter()
                .all(|n| n.update.has_changes())
        );
        assert!(cycle.order_intents.is_empty());
    }
    // Validity returns to its original state but fair value moves.
    let moved = run(4, &[None, Some(101.0)]);
    let callbacks: Vec<_> = moved
        .order_intents
        .iter()
        .filter_map(|intent| match intent {
            OrderIntent::Cancel { actor_id, side, .. } if actor_id.as_str() == "Actor:probe" => {
                Some(*side)
            }
            _ => None,
        })
        .collect();
    assert_eq!(callbacks, [Side::Buy]);
    assert!(!run(5, &[Some(100.0)]).order_intents.is_empty());
    assert!(!run(6, &[Some(101.0)]).order_intents.is_empty());

    // An empty reference book can pause the Strategy independently of
    // valuation changes. Check the Actor notifications before that gate.
    let data = &mut engine.market_data;
    let id = SignalId::from("Midpoint:fair");
    let mut batch = ValuationBatch::new(data, [&id].into_iter());
    let mut notifications = |time, mids: &[Option<f64>]| {
        batch.capture(data);
        let raw = data.on_packet_signal_notifications(MarketDataPacket::new(
            mids.iter()
                .map(|&m| snapshot(time, "REF.MONUSDC", m))
                .collect(),
        ));
        let filtered = batch.actor_notifications(data, raw.as_slice()).into_owned();
        (raw, filtered)
    };
    assert!(notifications(7, &[None]).1[0].update.validity_changed);
    // The stored number moves from 101 to 99 while both endpoints are invalid.
    let (raw, filtered) = notifications(8, &[Some(99.0), None]);
    assert!(raw.iter().any(|n| n.update.value_dirty));
    assert!(filtered.iter().all(|n| !n.update.has_changes()));
    assert!(notifications(9, &[Some(99.0)]).1[0].update.validity_changed);
}

#[test]
fn actor_end_of_packet_signal_changes_use_dedicated_callback() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(ActorSlot::new(
        Box::new(ProbeActor::new("Actor:probe")),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let notifications = [SignalNotification {
        id: SignalId::from("Midpoint:fair"),
        update: SignalUpdate {
            value_dirty: true,
            validity_changed: false,
        },
    }];

    assert_eq!(
        runtime.collect_actor_intents_from_end_of_packet_updates(
            &fair_values,
            &books(),
            &notifications,
        ),
        vec![OrderIntent::CancelAllForActor {
            actor_id: ActorId::from("Actor:probe"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
        }]
    );
}

/// A runtime with one `sample_quoter` whose ask is priced against
/// `Midpoint:ask`, and the snapshots for fair value 100 and ask valuation
/// `ask_value`.
fn side_valuation_runtime(
    ask_value: f64,
    ask_valid: bool,
    resting_orders: Vec<RestingOrder>,
) -> (StrategyRuntime, BTreeMap<SignalId, SignalSnapshot>) {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(
        ActorSlot::new(
            Box::new(sample_quoter()),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        )
        .with_side_valuations(None, Some(SignalId::from("Midpoint:ask")))
        .with_resting_orders(resting_orders),
    );
    let fair_values = BTreeMap::from([
        (SignalId::from("Midpoint:fair"), fair_value(100.0, true)),
        (
            SignalId::from("Midpoint:ask"),
            fair_value(ask_value, ask_valid),
        ),
    ]);
    (runtime, fair_values)
}

fn quoter_submit(side: Side, price: f64) -> OrderIntent {
    OrderIntent::SubmitLimit {
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side,
        price,
        quantity: 1000.0,
        post_only: false,
    }
}

#[test]
fn edge_signal_alone_maintains_reprices_pulls_and_restores_quotes() {
    let mut config = starting_position_config(&[quoter_config_json("Quoter:q1", "KURU1.MONUSDC")]);
    let edge = SignalId::from("Midpoint:edge");
    let mut signal = config.signals[0].clone();
    signal.id = Some(edge.clone());
    config.signals.push(signal);
    let monte_config::ActorConfig::Quoter(actor) = &mut config.actors[0] else {
        unreachable!()
    };
    actor.baseline_edge_bps = monte_config::EdgeConfig::Signal(edge.clone());
    actor.post_only = false;
    let mut runtime =
        StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01)).unwrap();
    runtime.state = flat_state(DrawdownParams::new(500.0, 1500.0));
    runtime.actors_mut()[0].resting_orders = [(Side::Buy, 99.98), (Side::Sell, 100.02)]
        .map(|(side, price)| RestingOrder {
            internal_order_id: InternalOrderId::from(format!("resting-{price}")),
            side,
            price,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        })
        .to_vec();

    let mut values = BTreeMap::from([
        (SignalId::from("Midpoint:fair"), fair_value(100.0, true)),
        (edge.clone(), fair_value(2.5, true)),
    ]);
    let update = |runtime: &StrategyRuntime,
                  values: &BTreeMap<SignalId, SignalSnapshot>,
                  validity_changed: bool| {
        let notifications = [SignalNotification {
            id: edge.clone(),
            update: SignalUpdate {
                value_dirty: !validity_changed,
                validity_changed,
            },
        }];
        assert_eq!(runtime.single_valuation_update(&notifications), None);
        assert!(runtime.actor_valuation_notifications_changed(&notifications));
        runtime.collect_actor_intents_from_updates(values, &books(), &notifications, false)
    };
    assert!(!runtime.holds_quotes(&values));
    assert!(update(&runtime, &values, false).is_empty());
    values.insert(edge.clone(), fair_value(6.0, true));
    let repriced = update(&runtime, &values, false);
    assert!(repriced.contains(&quoter_submit(Side::Buy, 99.94)));
    assert!(repriced.contains(&quoter_submit(Side::Sell, 100.06)));

    for snapshot in [
        None,
        Some(fair_value(f64::NAN, true)),
        Some(fair_value(f64::INFINITY, true)),
        Some(fair_value(6.0, false)),
    ] {
        values.remove(&edge);
        if let Some(snapshot) = snapshot {
            values.insert(edge.clone(), snapshot);
        }
        assert!(matches!(
            update(&runtime, &values, true).as_slice(),
            [OrderIntent::CancelAllForActor { .. }]
        ));
    }
    runtime.actors_mut()[0].resting_orders.clear();
    values.insert(edge.clone(), fair_value(6.0, true));
    assert_eq!(
        update(&runtime, &values, true),
        vec![
            quoter_submit(Side::Buy, 99.94),
            quoter_submit(Side::Sell, 100.06)
        ]
    );
}

/// A Quoter resting `levels` accepted quotes per side around fair value 100,
/// at 101 bps when `edge` is the midpoint of `reference_packet`'s book.
fn edge_signal_engine(mode: &str, levels: usize, edge: &str) -> StrategyEngine {
    let json = r#"{
        "actors": [{"type":"Quoter","id":"Quoter:q","instrument":"KURU2.MONUSDC",
            "valuation":"Midpoint:fair","quantity":10,"baseline_edge_bps":"EDGE",
            "prop_skew_entry":0,"prop_skew_exit":0,"iterations_widen":1,
            "iterations_max":4,"prop_maintain":0.1,"post_only":true,"price_change_mode":"MODE",
            "num_levels":LEVELS,"level_spacing":0.1}],
        "signals": [
            {"type":"Midpoint","id":"Midpoint:fair","instrument":"COINBASE.MONUSD"},
            {"type":"Midpoint","id":"Midpoint:edge","instrument":"OKX.MONUSDT"},
            {"type":"Accumulator","id":"Accumulator:edge","input_signal":"Midpoint:edge",
                "snap_signal":"Midpoint:edge","invalid_as_zero":false},
            {"type":"PreviousPacket","id":"PreviousPacket:edge","input_signal":"Midpoint:edge"},
            {"type":"TimeClock","id":"TimeClock:1","interval_seconds":1},
            {"type":"Expression","id":"Expression:clock","expression":"101 + 99 * s0",
                "signals":["TimeClock:1"]}
        ],
        "feeds":[{"instrument":"KURU2.MONUSDC"},{"instrument":"COINBASE.MONUSD"},
            {"instrument":"OKX.MONUSDT"}],
        "pnl_monitor_params":{"drawdown_reduce":500,"drawdown_shutdown":1500,
            "pnl_mark_resume_delay_seconds":0}
    }"#
    .replace("MODE", mode)
    .replace("EDGE", edge)
    .replace("LEVELS", &levels.to_string());
    let mut engine = StrategyEngine::from_config(
        &StrategyConfig::from_json(&json).unwrap(),
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            1,
            "KURU2.MONUSDC",
            [FeedBookLevel::aggregate(90., 10.)],
            [FeedBookLevel::aggregate(110., 10.)],
        )))
        .unwrap();
    move_reference_engine_fair(&mut engine, 2, 100.);
    let mut quote = || {
        engine
            .on_market_data_packet(reference_packet(3, Some(102.)))
            .unwrap()
            .order_requests
    };
    let mut quotes = quote();
    if edge == "PreviousPacket:edge" {
        // Its first value appears in cleanup, so the next packet quotes.
        assert!(quotes.is_empty());
        quotes = quote();
    }
    assert_eq!(quotes.len(), 2 * levels, "{mode}");
    for (i, request) in quotes.iter().enumerate() {
        engine
            .on_order_event(OrderEvent::Accepted {
                timestamp: 4,
                internal_order_id: request.internal_order_id().clone(),
                venue_order_id: VenueOrderId::from(format!("v{i}")),
                transaction_hash: None,
            })
            .unwrap();
    }
    engine
}

fn answer_cancel(
    engine: &mut StrategyEngine,
    id: &InternalOrderId,
    accepted: bool,
) -> Vec<OrderRequest> {
    let event = if accepted {
        OrderEvent::CancelAccepted {
            timestamp: 7,
            internal_order_id: id.clone(),
            transaction_hash: None,
        }
    } else {
        OrderEvent::CancelRejected {
            timestamp: 7,
            internal_order_id: id.clone(),
            reason: RejectReason::VenueError("refused".into()),
            transaction_hash: None,
        }
    };
    engine
        .on_order_event(event)
        .unwrap()
        .order_requests
        .to_vec()
}

#[test]
fn a_refused_cancel_is_retried_while_the_edge_signal_is_invalid() {
    for (mode, levels) in [
        ("modify", 1),
        ("cancel_and_submit", 1),
        ("cancel_then_submit", 1),
        ("submit_then_cancel", 1),
        ("cancel_and_submit", 2),
    ] {
        let mut engine = edge_signal_engine(mode, levels, "Midpoint:edge");

        // The edge's book loses its ask, so every quote is canceled. The venue refuses
        // one cancel, and nothing else happens.
        let cancels = engine
            .on_market_data_packet(reference_packet(5, None))
            .unwrap()
            .order_requests;
        assert_eq!(cancels.len(), 2 * levels, "{mode}");
        let refused = cancels[0].internal_order_id().clone();
        let retry = engine
            .on_order_event(OrderEvent::CancelRejected {
                timestamp: 6,
                internal_order_id: refused.clone(),
                reason: RejectReason::VenueError("refused".into()),
                transaction_hash: None,
            })
            .unwrap()
            .order_requests;
        assert!(
            matches!(retry.as_slice(), [OrderRequest::Cancel(cancel)]
                if cancel.internal_order_id == refused),
            "{mode} with {levels} level(s): {retry:?}"
        );
    }
}

#[test]
fn quotes_return_when_the_edge_signal_recovers_before_its_cancels_are_accepted() {
    for (mode, levels) in [
        ("modify", 1),
        ("cancel_and_submit", 1),
        ("cancel_then_submit", 1),
        ("submit_then_cancel", 1),
        ("cancel_and_submit", 2),
    ] {
        let mut engine = edge_signal_engine(mode, levels, "Midpoint:edge");
        let mut packet = |ts, ask| {
            let cycle = engine.on_market_data_packet(reference_packet(ts, ask));
            cycle.unwrap().order_requests
        };
        let cancels = packet(5, None);
        assert_eq!(cancels.len(), 2 * levels, "{mode}");
        let mut submits = packet(6, Some(102.));
        for cancel in &cancels {
            submits.extend(answer_cancel(&mut engine, cancel.internal_order_id(), true));
        }
        assert_eq!(submits.len(), 2 * levels, "{mode}: {submits:?}");
        assert!(
            submits.iter().all(|r| matches!(r, OrderRequest::Submit(_))),
            "{mode}: {submits:?}"
        );
    }
}

#[test]
fn a_refused_cancel_reprices_the_quote_once_the_edge_signal_has_recovered() {
    let mut engine = edge_signal_engine("modify", 1, "Midpoint:edge");
    let mut packet = |ts, ask| {
        let cycle = engine.on_market_data_packet(reference_packet(ts, ask));
        cycle.unwrap().order_requests
    };
    let cancels = packet(5, None);
    // The edge returns at 150 bps, while both cancels are unanswered.
    assert!(packet(6, Some(200.)).is_empty());
    let refused = cancels[0].internal_order_id();
    let requests = answer_cancel(&mut engine, refused, false);
    assert!(
        matches!(requests.as_slice(), [OrderRequest::Replace(replace)]
            if &replace.cancel.internal_order_id == refused),
        "{requests:?}"
    );
}

#[test]
fn a_modify_to_a_new_edge_refused_as_not_live_is_not_resent() {
    // The answers for a modify's two orders can arrive in separate polls.
    for poll_size in [1, 2] {
        let mut engine = edge_signal_engine("modify", 1, "Midpoint:edge");
        let modifies = engine
            .on_market_data_packet(reference_packet(5, Some(200.)))
            .unwrap()
            .order_requests;
        assert_eq!(modifies.len(), 2);
        for request in &modifies {
            let OrderRequest::Replace(replace) = request else {
                panic!("{request:?}")
            };
            let reason = RejectReason::OrderNotLive("not sent yet".into());
            let events = replace.replacement().rejected(6, reason, None);
            for poll in events.chunks(poll_size) {
                let cycles = engine.on_order_events(poll.to_vec()).unwrap();
                assert!(
                    cycles.iter().all(|cycle| cycle.order_requests.is_empty()),
                    "poll size {poll_size}"
                );
            }
        }
    }
}

#[test]
fn quotes_return_when_the_edge_signal_recovers_before_its_cancels_roll_back() {
    let mut engine = edge_signal_engine("cancel_and_submit", 1, "Midpoint:edge");
    let mut packet = |ts, ask| {
        let cycle = engine.on_market_data_packet(reference_packet(ts, ask));
        cycle.unwrap().order_requests
    };
    let cancels = packet(5, None);
    assert!(packet(6, Some(102.)).is_empty());
    let rolled_back = cancels
        .iter()
        .map(|cancel| OrderEvent::CancelRejected {
            timestamp: 7,
            internal_order_id: cancel.internal_order_id().clone(),
            reason: RejectReason::BatchRolledBack,
            transaction_hash: None,
        })
        .collect();
    let retries: Vec<_> = engine
        .on_order_events(rolled_back)
        .unwrap()
        .into_iter()
        .flat_map(|cycle| cycle.order_requests)
        .collect();
    assert_eq!(retries.len(), 2, "{retries:?}");
    for retry in &retries {
        assert!(matches!(retry, OrderRequest::Cancel(_)), "{retry:?}");
        let requests = answer_cancel(&mut engine, retry.internal_order_id(), true);
        assert!(
            matches!(requests.as_slice(), [OrderRequest::Submit(_)]),
            "{requests:?}"
        );
    }
}

fn submit_prices(requests: &[OrderRequest]) -> Vec<f64> {
    requests
        .iter()
        .filter_map(|request| match request {
            OrderRequest::Submit(submit) => Some(submit.price),
            _ => None,
        })
        .collect()
}

#[test]
fn an_edge_signal_change_during_cleanup_reprices_and_pulls_quotes_at_the_next_packet() {
    let mut engine = edge_signal_engine("cancel_and_submit", 1, "PreviousPacket:edge");
    let mut packet = |ts, ask| {
        let cycle = engine.on_market_data_packet(reference_packet(ts, ask));
        cycle.unwrap().order_requests
    };
    // The midpoint moves from 101 to 200, but cleanup exposes it only after
    // this packet's decisions.
    assert!(packet(5, Some(300.)).is_empty());
    let requests = packet(6, Some(300.));
    assert_eq!(submit_prices(&requests), [98.0, 102.0], "{requests:?}");
    assert!(packet(7, Some(300.)).is_empty(), "woken once per change");

    assert!(packet(8, None).is_empty());
    let requests = packet(9, None);
    assert!(
        requests.len() == 2
            && requests
                .iter()
                .all(|r| matches!(r, OrderRequest::Cancel(_))),
        "{requests:?}"
    );
}

#[test]
fn an_edge_signal_reset_by_time_clock_cleanup_reprices_quotes_at_the_next_packet() {
    let mut engine = edge_signal_engine("cancel_and_submit", 1, "Expression:clock");
    let ticked = engine.on_time_clock(5, &[1_000_000_000]).unwrap();
    assert_eq!(submit_prices(&ticked.order_requests), [98.0, 102.0]);
    let reset = engine
        .on_market_data_packet(reference_packet(6, Some(102.)))
        .unwrap();
    assert_eq!(submit_prices(&reset.order_requests), [98.9, 101.1]);
}

#[test]
fn an_edge_signal_change_at_end_of_packet_reprices_and_pulls_quotes() {
    // The `Accumulator` adds the reference midpoint at the end of each packet,
    // so its second packet raises the edge from 101 to 202 bps.
    let mut engine = edge_signal_engine("cancel_and_submit", 1, "Accumulator:edge");
    let mut packet = |ts, ask| {
        let cycle = engine.on_market_data_packet(reference_packet(ts, ask));
        cycle.unwrap().order_requests
    };
    let requests = packet(5, Some(102.));
    assert_eq!(submit_prices(&requests), [97.9, 102.1], "{requests:?}");
    // Without a midpoint the sum is invalid, so both new quotes are canceled.
    let requests = packet(6, None);
    assert!(
        requests.len() == 2
            && requests
                .iter()
                .all(|r| matches!(r, OrderRequest::Cancel(_))),
        "{requests:?}"
    );
}

#[test]
fn a_side_valuation_change_alone_wakes_the_quoter_and_prices_its_side() {
    let (runtime, fair_values) = side_valuation_runtime(101.0, true, vec![]);
    let notifications = [SignalNotification {
        id: SignalId::from("Midpoint:ask"),
        update: SignalUpdate {
            value_dirty: true,
            validity_changed: false,
        },
    }];

    assert_eq!(runtime.single_valuation_update(&notifications), None);
    assert!(runtime.actor_valuation_notifications_changed(&notifications));
    assert_eq!(
        runtime.collect_actor_intents_from_updates(&fair_values, &books(), &notifications, false),
        vec![
            quoter_submit(Side::Buy, 99.98),
            quoter_submit(Side::Sell, 101.03),
        ]
    );
}

#[test]
fn a_side_valuation_turning_invalid_cancels_only_its_side() {
    let bid = RestingOrder {
        internal_order_id: InternalOrderId::from("resting-buy"),
        side: Side::Buy,
        price: 99.98,
        price_slack: 0.0,
        remaining_quantity: 1000.0,
        filled_quantity: 0.0,
        status: ActorOrderStatus::Resting,
        parent_internal_order_id: None,
        modify_group: None,
    };
    let ask = RestingOrder {
        internal_order_id: InternalOrderId::from("resting-sell"),
        side: Side::Sell,
        price: 101.03,
        price_slack: 0.0,
        remaining_quantity: 1000.0,
        filled_quantity: 0.0,
        status: ActorOrderStatus::Resting,
        parent_internal_order_id: None,
        modify_group: None,
    };
    let (runtime, fair_values) = side_valuation_runtime(101.0, false, vec![bid, ask]);
    // Only validity changed, which for `valuation` would go to
    // `on_signal_valid_update` alone.
    let notifications = [SignalNotification {
        id: SignalId::from("Midpoint:ask"),
        update: SignalUpdate {
            value_dirty: false,
            validity_changed: true,
        },
    }];

    assert_eq!(
        runtime.collect_actor_intents_from_updates(&fair_values, &books(), &notifications, false),
        vec![OrderIntent::CancelOrder {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            internal_order_id: InternalOrderId::from("resting-sell"),
        }]
    );
}

#[test]
fn a_side_valuation_without_a_snapshot_cancels_its_side() {
    let (runtime, mut fair_values) = side_valuation_runtime(101.0, true, vec![]);
    fair_values.remove(&SignalId::from("Midpoint:ask"));

    assert_eq!(
        runtime.collect_actor_intents_from_snapshots(&fair_values, &books()),
        vec![quoter_submit(Side::Buy, 99.98)]
    );
}

#[test]
fn runtime_routes_order_events_to_owner_actor() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(ActorSlot::new(
        Box::new(OrderEventProbeActor::new("Actor:probe")),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let event = ActorOrderEvent {
        timestamp: 42,
        internal_order_id: InternalOrderId::from("Strategy:test|Actor:probe|buy|1"),
        actor_id: ActorId::from("Actor:probe"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
        status: ActorOrderStatus::Resting,
        remaining_quantity: 10.0,
        filled_quantity: 0.0,
        event: ActorOrderEventKind::Accepted,
    };

    assert_eq!(
        runtime.collect_actor_intents_from_order_events(
            &fair_values,
            &books(),
            std::slice::from_ref(&event),
            false
        ),
        vec![OrderIntent::SubmitIoc {
            actor_id: ActorId::from("Actor:probe"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
            limit_price: 100.0,
            quantity: 1.0,
        }]
    );

    let mut other_actor_event = event;
    other_actor_event.actor_id = ActorId::from("Actor:other");
    assert!(
        runtime
            .collect_actor_intents_from_order_events(
                &fair_values,
                &books(),
                std::slice::from_ref(&other_actor_event),
                false
            )
            .is_empty()
    );
}

#[test]
fn runtime_wakes_all_actors_after_fill_order_event() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.add_actor(ActorSlot::new(
        Box::new(StaticIntentActor::new(
            "Actor:kuru",
            vec![OrderIntent::Cancel {
                actor_id: ActorId::from("Actor:kuru"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }],
        )),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    runtime.add_actor(ActorSlot::new(
        Box::new(StaticIntentActor::new(
            "Actor:crystal",
            vec![OrderIntent::Cancel {
                actor_id: ActorId::from("Actor:crystal"),
                instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
                side: Side::Sell,
            }],
        )),
        "Midpoint:fair",
        "CRYSTAL.MONUSDC",
        0.01,
    ));
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let books = BTreeMap::from([
        (
            InstrumentId::from("KURU1.MONUSDC"),
            BookEvent::new(
                "KURU1.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 1000.0)],
            ),
        ),
        (
            InstrumentId::from("CRYSTAL.MONUSDC"),
            BookEvent::new(
                "CRYSTAL.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 1000.0)],
            ),
        ),
    ]);
    let event = ActorOrderEvent {
        timestamp: 42,
        internal_order_id: InternalOrderId::from("Strategy:test|Actor:kuru|buy|1"),
        actor_id: ActorId::from("Actor:kuru"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
        status: ActorOrderStatus::Filled,
        remaining_quantity: 0.0,
        filled_quantity: 10.0,
        event: ActorOrderEventKind::Filled {
            fill_id: "fill-1".to_owned(),
            price: 99.0,
            quantity: 10.0,
            fee_quote: 0.01,
        },
    };

    assert_eq!(
        runtime.collect_actor_intents_from_order_events(
            &fair_values,
            &books,
            std::slice::from_ref(&event),
            false
        ),
        vec![
            OrderIntent::Cancel {
                actor_id: ActorId::from("Actor:kuru"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            },
            OrderIntent::Cancel {
                actor_id: ActorId::from("Actor:crystal"),
                instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
                side: Side::Sell,
            },
        ]
    );
}

#[test]
fn quoter_replenishes_fully_filled_side_on_fill_wakeup() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    runtime.apply_fill(
        &InstrumentId::from("KURU1.MONUSDC"),
        Fill::new(Side::Buy, 99.98, 1000.0, 0.0),
    );
    runtime.add_actor(
        ActorSlot::new(
            Box::new(sample_quoter()),
            "Midpoint:fair",
            "KURU1.MONUSDC",
            0.01,
        )
        .with_resting_orders(vec![RestingOrder {
            internal_order_id: InternalOrderId::from("resting-sell"),
            side: Side::Sell,
            price: 100.02,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }]),
    );
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let event = ActorOrderEvent {
        timestamp: 42,
        internal_order_id: InternalOrderId::from("Strategy:test|Quoter:q1|buy|1"),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
        status: ActorOrderStatus::Filled,
        remaining_quantity: 0.0,
        filled_quantity: 1000.0,
        event: ActorOrderEventKind::Filled {
            fill_id: "fill-1".to_owned(),
            price: 99.98,
            quantity: 1000.0,
            fee_quote: 0.0,
        },
    };

    assert_eq!(
        runtime.collect_actor_intents_from_order_events(
            &fair_values,
            &books(),
            std::slice::from_ref(&event),
            false
        ),
        vec![OrderIntent::SubmitLimit {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            price: 99.97,
            quantity: 1000.0,
            post_only: false,
        }]
    );
}

#[test]
fn market_data_engine_processes_snapshot_packets() {
    let configs = [SignalConfig {
        id: Some(SignalId::from("Midpoint:spot")),
        signal_type: Some("Midpoint".to_owned()),
        params: Map::from_iter([(
            "instrument".to_owned(),
            Value::String("KURU1.MONUSDC".to_owned()),
        )]),
    }];
    let mut engine = MarketDataEngine::from_signal_configs(
        &configs,
        vec![InstrumentId::from("KURU1.MONUSDC")],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    let cycles = engine.on_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
        123,
        "KURU1.MONUSDC",
        vec![FeedBookLevel::new(
            99.0,
            vec![BookOrder::new("bid-1", 4.0), BookOrder::new("bid-2", 6.0)],
        )],
        vec![BookLevel::new(101.0, 11.0)],
    )));

    assert_eq!(cycles.len(), 1);
    assert_eq!(cycles[0].timestamp(), 123);
    assert_eq!(
        engine.signal_snapshot(&SignalId::from("Midpoint:spot")),
        Some(SignalSnapshot {
            value: SignalValue::Number(100.0),
            is_valid: true,
        })
    );
    assert_eq!(
        engine
            .aggregate_books()
            .get(&InstrumentId::from("KURU1.MONUSDC"))
            .unwrap()
            .best_bid(),
        Some(BookLevel::new(99.0, 10.0))
    );
    assert_eq!(
        engine
            .feeds
            .get(&InstrumentId::from("KURU1.MONUSDC"))
            .unwrap()
            .buy_book()
            .levels()[0]
            .orders(),
        vec![BookOrder::new("bid-1", 4.0), BookOrder::new("bid-2", 6.0)]
    );
}

#[test]
fn market_data_engine_processes_each_update_in_a_packet() {
    let configs = [SignalConfig {
        id: Some(SignalId::from("Midpoint:spot")),
        signal_type: Some("Midpoint".to_owned()),
        params: Map::from_iter([(
            "instrument".to_owned(),
            Value::String("KURU1.MONUSDC".to_owned()),
        )]),
    }];
    let mut engine = MarketDataEngine::from_signal_configs(
        &configs,
        vec![InstrumentId::from("KURU1.MONUSDC")],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    let packet = MarketDataPacket::new(vec![
        MarketDataUpdate::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(7, Side::Buy, 99.0, 0.0, 10.0),
        ),
        MarketDataUpdate::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(7, Side::Sell, 101.0, 0.0, 10.0),
        ),
        MarketDataUpdate::trade_update("KURU1.MONUSDC", TradeUpdate::new(7, Side::Buy, 100.0, 1.0)),
    ]);

    let cycles = engine.on_packet(packet);
    assert_eq!(cycles.len(), 3);
    assert!(cycles.iter().all(|cycle| cycle.timestamp() == 7));
    assert!(matches!(cycles[0], MarketDataEngineCycle::Book { .. }));
    assert!(matches!(cycles[1], MarketDataEngineCycle::Book { .. }));
    assert!(matches!(cycles[2], MarketDataEngineCycle::Trade { .. }));
    assert_eq!(
        engine.signal_snapshot(&SignalId::from("Midpoint:spot")),
        Some(SignalSnapshot {
            value: SignalValue::Number(100.0),
            is_valid: true,
        })
    );
}

#[test]
fn market_data_engine_cleans_supported_feed_books_on_trade_with_synthetic_book_cycle() {
    let instrument = InstrumentId::from("BYBIT.MONUSDTP");
    let signal_id = SignalId::from("BookField:ask_quantity");
    let configs = [SignalConfig {
        id: Some(signal_id.clone()),
        signal_type: Some("BookField".to_owned()),
        params: Map::from_iter([
            (
                "instrument".to_owned(),
                Value::String(instrument.to_string()),
            ),
            ("side".to_owned(), Value::String("ask".to_owned())),
            ("field".to_owned(), Value::String("quantity".to_owned())),
            ("level".to_owned(), Value::from(0)),
        ]),
    }];
    let mut engine = MarketDataEngine::from_signal_configs(
        &configs,
        vec![instrument.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    engine.on_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
        1,
        instrument.clone(),
        vec![FeedBookLevel::aggregate(100.0, 2.0)],
        vec![FeedBookLevel::aggregate(101.0, 3.0)],
    )));
    assert_eq!(
        engine.signal_snapshot(&signal_id),
        Some(SignalSnapshot {
            value: SignalValue::Number(3.0),
            is_valid: true,
        })
    );

    let (cycles, cycle_feeds) = on_packet_with_feeds(
        &mut engine,
        MarketDataPacket::trade_update(
            instrument.clone(),
            TradeUpdate::new(2, Side::Buy, 101.0, 1.25),
        ),
    );

    assert_eq!(cycles.len(), 2);
    let MarketDataEngineCycle::Trade {
        signal_notifications,
        ..
    } = &cycles[0]
    else {
        panic!("expected trade cycle, got {:?}", cycles[0]);
    };
    assert_eq!(cycle_feeds[0].sell_book().quantity_at(101.0), 1.75);
    assert!(signal_notifications.is_empty());
    let MarketDataEngineCycle::Book {
        update,
        signal_notifications,
    } = &cycles[1]
    else {
        panic!("expected synthetic book cycle, got {:?}", cycles[1]);
    };
    assert!(update.is_synthetic);
    assert!(update.update.is_none());
    assert_eq!(update.timestamp, 2);
    assert_eq!(cycle_feeds[1].sell_book().quantity_at(101.0), 1.75);
    assert_eq!(signal_notifications.len(), 1);
    assert_eq!(
        engine.signal_snapshot(&signal_id),
        Some(SignalSnapshot {
            value: SignalValue::Number(1.75),
            is_valid: true,
        })
    );
    assert_eq!(
        engine
            .feeds
            .get(&instrument)
            .unwrap()
            .sell_book()
            .quantity_at(101.0),
        1.75
    );
}

#[test]
fn market_data_engine_does_not_clean_unsupported_feed_books_on_trade() {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = MarketDataEngine::from_signal_configs(
        &[],
        vec![instrument.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    engine.on_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
        1,
        instrument.clone(),
        vec![FeedBookLevel::aggregate(100.0, 2.0)],
        vec![FeedBookLevel::aggregate(101.0, 3.0)],
    )));

    let (cycles, cycle_feeds) = on_packet_with_feeds(
        &mut engine,
        MarketDataPacket::trade_update(
            instrument.clone(),
            TradeUpdate::new(2, Side::Buy, 101.0, 1.25),
        ),
    );

    assert_eq!(cycles.len(), 1);
    let MarketDataEngineCycle::Trade { .. } = &cycles[0] else {
        panic!("expected trade cycle, got {:?}", cycles[0]);
    };
    assert_eq!(cycle_feeds[0].sell_book().quantity_at(101.0), 3.0);
    assert_eq!(
        engine
            .feeds
            .get(&instrument)
            .unwrap()
            .sell_book()
            .quantity_at(101.0),
        3.0
    );
}

/// Apply `packet` as `MarketDataEngine::on_packet` does, also returning the
/// feed as each cycle left it.
fn on_packet_with_feeds(
    engine: &mut MarketDataEngine,
    packet: MarketDataPacket,
) -> (Vec<MarketDataEngineCycle>, Vec<monte_feed::Feed>) {
    let mut cycles = Vec::new();
    let mut feeds = Vec::new();
    for update in packet.into_updates() {
        engine.on_update_observing(update, &mut cycles, &mut |feed| feeds.push(feed.clone()));
    }
    (cycles, feeds)
}

/// An order-keyed book with a stale bid at 0.0215 and a stale ask at 0.0211:
/// the market has moved to 0.0213 and their cancels were missed.
fn engine_with_stale_orders(instrument: &InstrumentId) -> MarketDataEngine {
    let mut engine = MarketDataEngine::from_signal_configs(
        &[],
        vec![instrument.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    engine.on_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
        1,
        instrument.clone(),
        vec![
            FeedBookLevel::new(0.0215, vec![BookOrder::new("b1", 10.0)]),
            FeedBookLevel::new(0.0212, vec![BookOrder::new("b2", 7.0)]),
        ],
        vec![
            FeedBookLevel::new(0.0211, vec![BookOrder::new("a1", 3.0)]),
            FeedBookLevel::new(0.0214, vec![BookOrder::new("a2", 4.0)]),
        ],
    )));
    engine
}

fn best_prices(engine: &MarketDataEngine, instrument: &InstrumentId) -> (f64, f64) {
    let feed = &engine.feeds[instrument];
    (
        feed.best_bid().unwrap().price,
        feed.best_ask().unwrap().price,
    )
}

/// On an order-by-order venue a trade removes every order it crosses, in
/// replay and live alike. The trade cycle already shows the repaired book, and
/// a synthetic book cycle tells book subscribers.
#[test]
fn market_data_engine_removes_orders_a_trade_crosses_on_order_by_order_venues() {
    let instrument = InstrumentId::from("KURU2.MONUSDC");
    let mut engine = engine_with_stale_orders(&instrument);
    engine.record_stale_order_removals();

    let (cycles, cycle_feeds) = on_packet_with_feeds(
        &mut engine,
        MarketDataPacket::trade_update(
            instrument.clone(),
            TradeUpdate::new(2, Side::Sell, 0.0213, 1.0),
        ),
    );

    assert_eq!(cycles.len(), 2);
    let MarketDataEngineCycle::Trade { .. } = &cycles[0] else {
        panic!("expected trade cycle, got {:?}", cycles[0]);
    };
    assert!(!cycle_feeds[0].is_crossed());
    let MarketDataEngineCycle::Book { update, .. } = &cycles[1] else {
        panic!("expected synthetic book cycle, got {:?}", cycles[1]);
    };
    assert!(update.is_synthetic);
    assert_eq!(best_prices(&engine, &instrument), (0.0212, 0.0214));
    let removals = engine.take_stale_order_removals();
    assert_eq!(removals.len(), 1);
    assert_eq!(
        removals[0].message(),
        "feed KURU2.MONUSDC removed 1 stale bid (10 at 0.0215) and 1 stale ask (3 at 0.0211) crossed by a trade at 0.0213"
    );
    assert!(engine.take_stale_order_removals().is_empty());
}

/// A trade on a level venue names no order and no level, so it cannot prove
/// which side is stale: the book is left crossed for the crossed-book hold.
/// A level the venue itself sends does prove it; see
/// `market_data_engine_removes_levels_a_level_update_crosses`.
#[test]
fn market_data_engine_leaves_level_venue_books_to_the_crossed_book_hold() {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = engine_with_stale_orders(&instrument);
    engine.record_stale_order_removals();

    engine.on_packet(MarketDataPacket::trade_update(
        instrument.clone(),
        TradeUpdate::new(2, Side::Sell, 0.0213, 1.0),
    ));

    assert_eq!(best_prices(&engine, &instrument), (0.0215, 0.0211));
    assert!(engine.take_stale_order_removals().is_empty());
}

/// A level book with a bid at 0.0215 whose removal was missed, which the
/// market has since left behind.
fn engine_with_a_stale_level(instrument: &InstrumentId) -> MarketDataEngine {
    let mut engine = MarketDataEngine::from_signal_configs(
        &[],
        vec![instrument.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    engine.on_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
        1,
        instrument.clone(),
        vec![
            FeedBookLevel::aggregate(0.0215, 10.0),
            FeedBookLevel::aggregate(0.0212, 7.0),
        ],
        vec![FeedBookLevel::aggregate(0.0216, 4.0)],
    )));
    engine
}

/// A level venue never sends a book that crosses, so an ask arriving under a
/// resting bid proves the bid is gone and the feed drops it. This is what
/// repairs a level book that missed a removal; without it the book stays
/// crossed until the venue happens to touch that price again.
#[test]
fn market_data_engine_removes_levels_a_level_update_crosses() {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = engine_with_a_stale_level(&instrument);
    engine.record_stale_order_removals();

    let (cycles, cycle_feeds) = on_packet_with_feeds(
        &mut engine,
        MarketDataPacket::book_update(
            instrument.clone(),
            BookUpdate::new(2, Side::Sell, 0.0213, 0.0, 5.0),
        ),
    );

    assert_eq!(cycles.len(), 1);
    let MarketDataEngineCycle::Book { .. } = &cycles[0] else {
        panic!("expected book cycle, got {:?}", cycles[0]);
    };
    // The cycle already shows the repaired book, not a crossed one.
    assert!(!cycle_feeds[0].is_crossed());
    assert_eq!(best_prices(&engine, &instrument), (0.0212, 0.0213));
    let removals = engine.take_stale_order_removals();
    assert_eq!(
        removals.iter().map(|r| r.message()).collect::<Vec<_>>(),
        [
            "feed COINBASE.MONUSD removed 1 stale bid level (10 at 0.0215) crossed by an ask resting at 0.0213"
        ]
    );
}

/// Strict, like the order-by-order rule: a level at the arriving price is
/// locked, not crossed, and stays.
#[test]
fn market_data_engine_leaves_a_locked_level_book_alone() {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = engine_with_a_stale_level(&instrument);
    engine.record_stale_order_removals();

    engine.on_packet(MarketDataPacket::book_update(
        instrument.clone(),
        BookUpdate::new(2, Side::Sell, 0.0215, 0.0, 5.0),
    ));

    assert_eq!(best_prices(&engine, &instrument), (0.0215, 0.0215));
    assert!(engine.take_stale_order_removals().is_empty());
}

/// A delta that empties a level leaves nothing resting, so it proves nothing
/// about the other side.
#[test]
fn market_data_engine_reads_no_crossing_from_an_emptied_level() {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = engine_with_a_stale_level(&instrument);
    engine.record_stale_order_removals();

    engine.on_packet(MarketDataPacket::book_update(
        instrument.clone(),
        BookUpdate::new(2, Side::Sell, 0.0213, 5.0, 0.0),
    ));

    assert_eq!(best_prices(&engine, &instrument), (0.0215, 0.0216));
    assert!(engine.take_stale_order_removals().is_empty());
}

/// A crossing the batch cannot explain is still dropped: the stale bid is on
/// no delta in the batch, so applying the whole batch leaves it crossing the
/// ask the batch rests.
#[test]
fn market_data_engine_uncrosses_what_a_batch_leaves_crossed() {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = engine_with_a_stale_level(&instrument);
    engine.record_stale_order_removals();

    engine.on_packet(MarketDataPacket::multi_level_book_update(
        instrument.clone(),
        monte_feed::MultiLevelBookUpdate::new(
            2,
            vec![
                BookUpdate::new(2, Side::Sell, 0.0213, 0.0, 5.0),
                BookUpdate::new(2, Side::Sell, 0.0216, 4.0, 0.0),
            ],
        ),
    ));

    assert_eq!(best_prices(&engine, &instrument), (0.0212, 0.0213));
    let removals = engine.take_stale_order_removals();
    assert_eq!(removals.len(), 1);
    assert_eq!(removals[0].bids.len(), 1);
}

/// An order-by-order venue keeps repairing from orders and trades: its level
/// path must not drop whole levels, which would take every order on them.
#[test]
fn market_data_engine_leaves_order_by_order_levels_to_the_order_rule() {
    let instrument = InstrumentId::from("KURU2.MONUSDC");
    let mut engine = engine_with_stale_orders(&instrument);
    engine.record_stale_order_removals();

    engine.on_packet(MarketDataPacket::book_update(
        instrument.clone(),
        BookUpdate::new(2, Side::Sell, 0.0213, 0.0, 5.0),
    ));

    assert_eq!(best_prices(&engine, &instrument), (0.0215, 0.0211));
    assert!(engine.take_stale_order_removals().is_empty());
}

/// A batch is one venue message and the venue's book does not cross, so a
/// batch that raises a bid through an ask carries that ask's removal too.
/// Judging the book only once the batch is fully applied lets the venue's own
/// cancel clear the crossing, so nothing is reported stale and the result does
/// not depend on the order the venue listed the changes in.
#[test]
fn market_data_engine_lets_a_batch_cancel_the_levels_its_own_bid_crosses() {
    for bid_first in [true, false] {
        let instrument = InstrumentId::from("COINBASE.MONUSD");
        let mut engine = MarketDataEngine::from_signal_configs(
            &[],
            vec![instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        engine.on_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            1,
            instrument.clone(),
            vec![FeedBookLevel::aggregate(100.0, 1.0)],
            vec![
                FeedBookLevel::aggregate(101.0, 1.0),
                FeedBookLevel::aggregate(102.0, 1.0),
                FeedBookLevel::aggregate(103.0, 1.0),
            ],
        )));
        engine.record_stale_order_removals();

        let add_bid = BookUpdate::new(2, Side::Buy, 102.0, 0.0, 1.0);
        let cancel_101 = BookUpdate::new(2, Side::Sell, 101.0, 1.0, 0.0);
        let cancel_102 = BookUpdate::new(2, Side::Sell, 102.0, 1.0, 0.0);
        let updates = match bid_first {
            true => vec![add_bid, cancel_101, cancel_102],
            false => vec![cancel_101, cancel_102, add_bid],
        };
        engine.on_packet(MarketDataPacket::multi_level_book_update(
            instrument.clone(),
            monte_feed::MultiLevelBookUpdate::new(2, updates),
        ));

        assert_eq!(
            best_prices(&engine, &instrument),
            (102.0, 103.0),
            "{bid_first}"
        );
        assert!(
            engine.take_stale_order_removals().is_empty(),
            "the batch's own cancels cleared it, so nothing is stale (bid_first={bid_first})"
        );
    }
}

/// Evidence is read back from the book, not from the deltas: a level an
/// earlier delta in the batch filled and a later one emptied rests nowhere and
/// proves nothing.
#[test]
fn market_data_engine_reads_no_crossing_from_a_level_the_batch_undid() {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = engine_with_a_stale_level(&instrument);
    engine.record_stale_order_removals();

    engine.on_packet(MarketDataPacket::multi_level_book_update(
        instrument.clone(),
        monte_feed::MultiLevelBookUpdate::new(
            2,
            vec![
                BookUpdate::new(2, Side::Sell, 0.0213, 0.0, 5.0),
                BookUpdate::new(2, Side::Sell, 0.0213, 5.0, 0.0),
            ],
        ),
    ));

    assert_eq!(best_prices(&engine, &instrument), (0.0215, 0.0216));
    assert!(engine.take_stale_order_removals().is_empty());
}

/// Build a level book and apply one batch, returning the resulting prices
/// each side and how many removals it reported.
fn level_batch_outcome(
    bids: &[f64],
    asks: &[f64],
    batch: &[(Side, f64)],
) -> (Vec<f64>, Vec<f64>, usize) {
    let instrument = InstrumentId::from("COINBASE.MONUSD");
    let mut engine = MarketDataEngine::from_signal_configs(
        &[],
        vec![instrument.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    engine.on_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
        1,
        instrument.clone(),
        bids.iter()
            .map(|p| FeedBookLevel::aggregate(*p, 1.0))
            .collect::<Vec<_>>(),
        asks.iter()
            .map(|p| FeedBookLevel::aggregate(*p, 1.0))
            .collect::<Vec<_>>(),
    )));
    engine.record_stale_order_removals();
    engine.on_packet(MarketDataPacket::multi_level_book_update(
        instrument.clone(),
        monte_feed::MultiLevelBookUpdate::new(
            2,
            batch
                .iter()
                .map(|(side, price)| BookUpdate::new(2, *side, *price, 0.0, 1.0))
                .collect::<Vec<_>>(),
        ),
    ));
    let feed = &engine.feeds[&instrument];
    let prices = |levels: &std::collections::VecDeque<FeedBookLevel>| {
        levels.iter().map(|l| l.price).collect::<Vec<_>>()
    };
    (
        prices(feed.buy_book().levels()),
        prices(feed.sell_book().levels()),
        engine.take_stale_order_removals().len(),
    )
}

/// A batch that moves both sides still drops only the level the move leaves
/// behind, whichever way the market went and whichever order the venue listed
/// the changes in. Evidence only ever comes from a level the batch itself
/// rests, so a stale level never gets to remove a fresh one.
#[test]
fn market_data_engine_removes_the_stale_side_when_a_batch_moves_both() {
    // The market moves up and leaves a stale ask at 99 under it.
    for batch in [
        [(Side::Buy, 100.0), (Side::Sell, 101.0)],
        [(Side::Sell, 101.0), (Side::Buy, 100.0)],
    ] {
        let (bids, asks, removals) = level_batch_outcome(&[98.0], &[99.0, 102.0], &batch);
        assert_eq!(
            (bids, asks, removals),
            (vec![100.0, 98.0], vec![101.0, 102.0], 1)
        );
    }
    // The market crashes and leaves a stale bid at 100 above it.
    for batch in [
        [(Side::Buy, 97.0), (Side::Sell, 98.0)],
        [(Side::Sell, 98.0), (Side::Buy, 97.0)],
    ] {
        let (bids, asks, removals) = level_batch_outcome(&[100.0], &[101.0], &batch);
        assert_eq!((bids, asks, removals), (vec![97.0], vec![98.0, 101.0], 1));
    }
}

/// A batch whose own levels cross says both sides at once, so neither is
/// evidence. Removing on it would take the levels the batch just rested:
/// everything on the other side from the touch up to the crossing price, here
/// the asks at 101 and 102 but not the one at 104. What was left would no
/// longer cross, so the crossed-book hold would not catch it, and the book
/// would look healthy with its levels nearest the touch gone — which is where
/// a strategy prices. Nothing is removed and the book is left to that hold.
#[test]
fn market_data_engine_trusts_no_side_of_a_batch_that_crosses_itself() {
    for batch in [
        [(Side::Buy, 103.0), (Side::Sell, 102.0)],
        [(Side::Sell, 102.0), (Side::Buy, 103.0)],
    ] {
        let (bids, asks, removals) = level_batch_outcome(&[100.0], &[101.0, 104.0], &batch);
        assert_eq!(
            (bids, asks, removals),
            (vec![103.0, 100.0], vec![101.0, 102.0, 104.0], 0),
            "every level survives and the book stays crossed"
        );
    }
}

/// A newly resting order removes the other side's orders that cross it, in
/// the same cycle, and its own side is left alone.
#[test]
fn market_data_engine_removes_orders_a_new_resting_order_crosses() {
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let mut engine = engine_with_stale_orders(&instrument);
    engine.record_stale_order_removals();

    let (cycles, cycle_feeds) = on_packet_with_feeds(
        &mut engine,
        MarketDataPacket::single(MarketDataUpdate::crystal_order_update(
            instrument.clone(),
            monte_engine::CrystalSourceEventType::OrderPlaced,
            monte_feed::OrderBookUpdate::new(
                BookUpdate::new(2, Side::Buy, 0.0213, 0.0, 5.0),
                "b3",
                5.0,
            ),
        )),
    );

    assert_eq!(cycles.len(), 1);
    let MarketDataEngineCycle::Book { .. } = &cycles[0] else {
        panic!("expected book cycle, got {:?}", cycles[0]);
    };
    assert_eq!(cycle_feeds[0].best_ask().unwrap().price, 0.0214);
    // The stale bid at 0.0215 crosses nothing that is resting now.
    assert_eq!(best_prices(&engine, &instrument), (0.0215, 0.0214));
    let removals = engine.take_stale_order_removals();
    assert_eq!(removals.len(), 1);
    assert_eq!(
        removals[0].evidence,
        monte_feed::CrossingEvidence::RestingOrder {
            side: Side::Buy,
            price: 0.0213
        }
    );
}

/// A fill's trade price is applied with the maker's book change, so the book
/// cycle for the fill already shows the repaired book.
#[test]
fn market_data_engine_removes_orders_a_fill_crosses_in_the_fill_book_cycle() {
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let mut engine = engine_with_stale_orders(&instrument);

    let (cycles, cycle_feeds) = on_packet_with_feeds(
        &mut engine,
        MarketDataPacket::single(MarketDataUpdate::crystal_maker_order_filled(
            instrument.clone(),
            monte_engine::CrystalTradeOrderUpdate {
                order_book_update: monte_feed::OrderBookUpdate::new(
                    BookUpdate::new(2, Side::Buy, 0.0212, 7.0, 6.0),
                    "b2",
                    6.0,
                ),
                trade_update: TradeUpdate::new(2, Side::Sell, 0.0212, 1.0),
                order_id: 2,
                maker: String::new(),
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 0,
                price: 0.0212,
                filled_size_raw: 0,
                filled_size: 1.0,
                remaining_size_raw: 0,
                remaining_size: 6.0,
                notional: 0.0212,
                received_size_raw: None,
                fee_quote: None,
            },
        )),
    );

    assert_eq!(cycles.len(), 2);
    let MarketDataEngineCycle::Book { .. } = &cycles[0] else {
        panic!("expected book cycle, got {:?}", cycles[0]);
    };
    assert_eq!(cycle_feeds[0].best_bid().unwrap().price, 0.0212);
    assert_eq!(cycle_feeds[0].best_ask().unwrap().price, 0.0214);
    assert!(matches!(cycles[1], MarketDataEngineCycle::Trade { .. }));
    // Nothing asked to keep a record, so none piles up.
    assert!(engine.take_stale_order_removals().is_empty());
}

/// A fill can print below the bid it fills. The fill proves the book at
/// the maker's resting price, so the maker's own order stays; only a bid above
/// that price is stale.
#[test]
fn market_data_engine_judges_a_fill_by_its_makers_resting_price() {
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let mut engine = engine_with_stale_orders(&instrument);

    engine.on_packet(MarketDataPacket::single(
        MarketDataUpdate::crystal_maker_order_filled(
            instrument.clone(),
            monte_engine::CrystalTradeOrderUpdate {
                order_book_update: monte_feed::OrderBookUpdate::new(
                    BookUpdate::new(2, Side::Buy, 0.0212, 7.0, 6.0),
                    "b2",
                    6.0,
                ),
                trade_update: TradeUpdate::new(2, Side::Sell, 0.0210, 1.0),
                order_id: 2,
                maker: String::new(),
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 21000,
                price: 0.0210,
                filled_size_raw: 1,
                filled_size: 1.0,
                remaining_size_raw: 6,
                remaining_size: 6.0,
                notional: 0.0210,
                received_size_raw: None,
                fee_quote: None,
            },
        ),
    ));

    let feed = &engine.feeds[&instrument];
    assert_eq!(feed.best_bid().unwrap().price, 0.0212);
    assert_eq!(feed.buy_book().quantity_at(0.0212), 6.0);
}

#[test]
#[should_panic(expected = "MarketDataPacket updates must share a timestamp")]
fn market_data_packet_rejects_mixed_timestamps() {
    MarketDataPacket::new(vec![
        MarketDataUpdate::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 1.0),
        ),
        MarketDataUpdate::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(2, Side::Buy, 99.0, 1.0, 2.0),
        ),
    ]);
}

fn quoter_config_json(id: &str, instrument: &str) -> String {
    format!(
        r#"{{
          "id": "{id}",
          "type": "Quoter",
          "valuation": "Midpoint:fair",
          "instrument": "{instrument}",
          "quantity": 1000,
          "iterations_widen": 50,
          "iterations_max": 100,
          "baseline_edge_bps": 2,
          "prop_skew_entry": 0.5,
          "prop_skew_exit": 0.25,
          "prop_maintain": 0.3,
          "post_only": true
        }}"#
    )
}

fn starting_position_config(actors: &[String]) -> StrategyConfig {
    StrategyConfig::from_json(&format!(
        r#"{{
          "actors": [{}],
          "signals": [{{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "KURU1.MONUSDC"}}],
          "feeds": [{{"instrument": "KURU1.MONUSDC"}}, {{"instrument": "CRYSTAL.MONUSDC"}}],
          "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
        }}"#,
        actors.join(",")
    ))
    .unwrap()
}

#[test]
fn the_runtime_starts_at_the_positions_its_build_options_give() {
    let config = starting_position_config(&[
        quoter_config_json("Quoter:kuru", "KURU1.MONUSDC"),
        quoter_config_json("Quoter:crystal", "CRYSTAL.MONUSDC"),
    ]);
    let options = RuntimeBuildOptions::new(0.01).with_starting_position("KURU1.MONUSDC", -500.0);

    let runtime = StrategyRuntime::from_config(&config, &options).unwrap();

    assert_eq!(
        runtime.positions_by_instrument(),
        &BTreeMap::from([(InstrumentId::from("KURU1.MONUSDC"), -500.0)])
    );
    assert_eq!(
        runtime.starting_positions_by_instrument(),
        runtime.positions_by_instrument()
    );
    assert_eq!(
        runtime.position_for_instrument(&InstrumentId::from("CRYSTAL.MONUSDC")),
        0.0
    );
}

#[test]
fn correcting_inventory_with_a_cash_adjustment_preserves_marked_pnl() {
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let config = starting_position_config(&[quoter_config_json("Quoter:kuru", "KURU1.MONUSDC")]);
    let options = RuntimeBuildOptions::new(0.01).with_starting_position(instrument.clone(), 100.0);
    let mut runtime = StrategyRuntime::from_config(&config, &options).unwrap();
    let mark = 20.0;
    let marks = BTreeMap::from([(instrument.clone(), mark)]);
    let starting = runtime.starting_position_value(&marks).unwrap();
    let before = runtime
        .state
        .mark_to_position_value_at(mark, starting, starting, 1)
        .unwrap();

    // The caller books the cash leg once, even if a snapshot is repeated.
    for timestamp in [2, 3] {
        let change = 105.0 - runtime.position_for_instrument(&instrument);
        runtime.state.quote_pnl -= change * mark;
        assert!(runtime.set_position_for_instrument(&instrument, 105.0));
        let value = runtime.position_value(&marks).unwrap();
        assert_eq!(value, 2100.0);
        assert_eq!(runtime.starting_position_value(&marks), Some(starting));
        assert_eq!(runtime.state.quote_pnl, -100.0);
        let after = runtime
            .state
            .mark_to_position_value_at(mark, value, starting, timestamp);
        assert_eq!(after, Some(before));
    }

    runtime.apply_fill(&instrument, Fill::new(Side::Sell, mark, 2.0, 0.5));
    assert_eq!(runtime.position_for_instrument(&instrument), 103.0);
    assert_eq!(runtime.state.quote_pnl, -60.5);
}

#[test]
fn position_correction_requires_a_finite_quantity_but_not_a_mark() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let other = InstrumentId::from("CRYSTAL.MONUSDC");
    let state = runtime.state.clone();
    assert!(runtime.set_position_for_instrument(&other, 7.0));
    assert!(runtime.set_position_for_instrument(&instrument, -4.0));
    assert_eq!(runtime.position_value(&BTreeMap::new()), None);
    for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(!runtime.set_position_for_instrument(&instrument, invalid));
        assert_eq!(runtime.position_for_instrument(&instrument), -4.0);
    }
    assert!(runtime.set_position_for_instrument(&instrument, 0.0));
    assert_eq!(runtime.position_for_instrument(&instrument), 0.0);
    assert_eq!(runtime.position_for_instrument(&other), 7.0);
    assert!(runtime.starting_positions_by_instrument().is_empty());
    assert_eq!(runtime.state, state);
}

#[test]
fn inventory_adjustment_preserves_a_fill_in_either_order() {
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let config = starting_position_config(&[quoter_config_json("Quoter:kuru", "KURU1.MONUSDC")]);
    let options = RuntimeBuildOptions::new(0.01).with_starting_position(instrument.clone(), 100.0);
    for adjust_first in [true, false] {
        let mut runtime = StrategyRuntime::from_config(&config, &options).unwrap();
        let mut expected = runtime.state.clone();
        let fill = Fill::new(Side::Buy, 20.0, 10.0, 0.5);
        expected.apply_fill(fill);
        if adjust_first {
            assert!(runtime.adjust_position_for_instrument(&instrument, 5.0));
        }
        runtime.apply_fill(&instrument, fill);
        if !adjust_first {
            assert!(runtime.adjust_position_for_instrument(&instrument, 5.0));
        }
        assert_eq!(runtime.position_for_instrument(&instrument), 115.0);
        assert_eq!(
            runtime.starting_positions_by_instrument()[&instrument],
            100.0
        );
        assert_eq!(runtime.state, expected);
    }
}

#[test]
fn zero_inventory_adjustment_does_not_require_a_new_mark() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let other = InstrumentId::from("CRYSTAL.MONUSDC");
    assert!(runtime.set_position_for_instrument(&instrument, 2.0));
    let marks = BTreeMap::from([(instrument, 20.0)]);
    let traded = runtime.traded_instruments();

    for delta in [0.0, -0.0] {
        assert!(runtime.adjust_position_for_instrument(&other, delta));
        assert_eq!(runtime.traded_instruments(), traded);
        assert_eq!(runtime.position_value(&marks), Some(40.0));
    }
}

#[test]
fn inventory_adjustments_accumulate_and_reject_non_finite_results() {
    let mut runtime = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let other = InstrumentId::from("CRYSTAL.MONUSDC");
    for expected in [-2.0, -4.0] {
        assert!(runtime.adjust_position_for_instrument(&other, -2.0));
        assert_eq!(runtime.position_for_instrument(&other), expected);
    }
    assert!(runtime.adjust_position_for_instrument(&instrument, f64::MAX));
    let positions = runtime.positions_by_instrument().clone();
    for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MAX] {
        assert!(!runtime.adjust_position_for_instrument(&instrument, invalid));
        assert_eq!(runtime.positions_by_instrument(), &positions);
    }
    assert_eq!(runtime.position_for_instrument(&other), -4.0);
}

#[test]
fn a_non_finite_starting_position_is_rejected() {
    let config = starting_position_config(&[quoter_config_json("Quoter:kuru", "KURU1.MONUSDC")]);
    let options = RuntimeBuildOptions::new(0.01).with_starting_position("KURU1.MONUSDC", f64::NAN);

    let error = StrategyRuntime::from_config(&config, &options)
        .err()
        .unwrap();

    assert!(matches!(
        error,
        StrategyBuildError::InvalidField {
            field: "starting_positions",
            ..
        }
    ));
}

/// OKX's AAVE swap takes 0.1 contracts of 0.1 AAVE, which floating point
/// multiplies to a hair above 0.01.
#[test]
fn the_venues_own_minimum_quantity_is_accepted() {
    let quoter = quoter_config_json("Quoter:kuru", "KURU1.MONUSDC")
        .replace("\"quantity\": 1000", "\"quantity\": 0.01");
    let minimum = 0.1 * 0.1;
    let options = RuntimeBuildOptions::new(0.01).with_order_rules(
        "KURU1.MONUSDC",
        monte_actors::OrderSizeRules {
            size_units: Some(1.0 / minimum),
            min_notional: 0.0,
            min_quantity: minimum,
        },
    );
    StrategyRuntime::from_config(&starting_position_config(&[quoter]), &options).unwrap();
}

/// A strategy in `ReducePosition` holding `position` on `instrument`, whose
/// venue has a minimum order value of 5, built from `actors`.
fn reducing_under_a_minimum_of_5(
    instrument: &str,
    actors: &[String],
    position: f64,
) -> StrategyRuntime {
    let options = RuntimeBuildOptions::new(0.01)
        .with_order_rules(
            instrument,
            OrderSizeRules {
                size_units: None,
                min_notional: 5.0,
                min_quantity: 0.0,
            },
        )
        .with_starting_position(instrument, position);
    let mut runtime =
        StrategyRuntime::from_config(&starting_position_config(actors), &options).unwrap();
    runtime.state.mode = StrategyMode::ReducePosition;
    runtime
}

fn aggressor_config_json(id: &str, instrument: &str) -> String {
    format!(
        r#"{{
          "id": "{id}",
          "type": "Aggressor",
          "valuation": "Midpoint:fair",
          "instrument": "{instrument}",
          "quantity": 1000,
          "iterations_max": 100,
          "baseline_edge_bps": 2,
          "prop_skew_entry": 0.5,
          "prop_skew_exit": 0.25
        }}"#
    )
}

#[test]
fn aftermath_reducing_bid_uses_the_same_mark_as_flatness() {
    let instrument = "AFPERPS.SUIUSDCP";
    let config = starting_position_config(&[quoter_config_json("Quoter:q", instrument)]);
    let options = RuntimeBuildOptions::new(0.01)
        .with_order_rules(
            instrument,
            OrderSizeRules {
                size_units: Some(1000.0),
                min_quantity: 0.001,
                min_notional: 1.0,
            },
        )
        .with_starting_position(instrument, -0.01);
    let mut runtime = StrategyRuntime::from_config(&config, &options).unwrap();
    runtime.state.mode = StrategyMode::ReducePosition;
    let id = InstrumentId::from(instrument);
    let books = BTreeMap::from([(
        id.clone(),
        BookEvent::new(
            instrument,
            vec![BookLevel::new(99.98, 1.0)],
            vec![BookLevel::new(100.02, 1.0)],
        ),
    )]);
    let fair = BTreeMap::from([(
        SignalId::from("Midpoint:fair"),
        SignalSnapshot {
            value: SignalValue::Number(100.0),
            is_valid: true,
        },
    )]);
    // A lower mark must not permanently raise the minimum quantity.
    for mark in [99.99, 100.01, 100.0, 99.99] {
        let marks = BTreeMap::from([(id.clone(), mark)]);
        runtime.update_minimum_marks(Some(&marks));
        let intents = runtime.collect_actor_intents_from_updates(&fair, &books, &[], true);
        if mark >= 100.0 {
            assert!(runtime.untradable_leftovers(&marks).is_none());
            assert!(
                matches!(intents.as_slice(), [OrderIntent::SubmitLimit {
                    side: Side::Buy, price, quantity: 0.01, ..
                }] if *price < 100.0),
                "{intents:?}"
            );
        } else {
            assert!(runtime.untradable_leftovers(&marks).is_some());
            assert!(intents.is_empty());
        }
    }
}

#[test]
fn aftermath_aggressor_needs_a_valid_mark_even_with_a_high_bid() {
    let instrument = "AFPERPS.SUIUSDCP";
    let actor = aggressor_config_json("Aggressor:a", instrument);
    let mut runtime = reducing_under_a_minimum_of_5(instrument, &[actor], 0.05);
    let id = InstrumentId::from(instrument);
    let books = BTreeMap::from([(
        id.clone(),
        BookEvent::new(
            instrument,
            vec![BookLevel::new(102.0, 700.0)],
            vec![BookLevel::new(103.0, 600.0)],
        ),
    )]);
    let fair = BTreeMap::from([(
        SignalId::from("Midpoint:fair"),
        SignalSnapshot {
            value: SignalValue::Number(100.0),
            is_valid: true,
        },
    )]);
    for mark in [Some(100.0), None, Some(0.0), Some(99.99)] {
        let marks = mark.map(|price| BTreeMap::from([(id.clone(), price)]));
        runtime.update_minimum_marks(marks.as_ref());
        let intents = runtime.collect_actor_intents_from_updates(&fair, &books, &[], true);
        assert_eq!(intents.len(), usize::from(mark == Some(100.0)), "{mark:?}");
    }
}

/// Crystal's minimum order value covers only resting orders, so an Aggressor
/// sells a leftover worth less. Elsewhere the minimum covers IOC orders too.
#[test]
fn an_aggressor_trades_under_a_minimum_that_covers_only_resting_orders() {
    for (instrument, expected) in [("CRYSTAL.MONUSDC", vec![0.04]), ("KURU1.MONUSDC", vec![])] {
        let runtime = reducing_under_a_minimum_of_5(
            instrument,
            &[aggressor_config_json("Aggressor:a", instrument)],
            0.04,
        );
        let books = BTreeMap::from([(
            InstrumentId::from(instrument),
            BookEvent::new(
                instrument,
                vec![BookLevel::new(102.0, 700.0)],
                vec![BookLevel::new(103.0, 600.0)],
            ),
        )]);
        let fair_values = BTreeMap::from([(
            SignalId::from("Midpoint:fair"),
            SignalSnapshot {
                value: SignalValue::Number(100.0),
                is_valid: true,
            },
        )]);
        let quantities: Vec<f64> = runtime
            .collect_actor_intents_from_updates(&fair_values, &books, &[], true)
            .into_iter()
            .map(|intent| match intent {
                OrderIntent::SubmitIoc { quantity, .. } => quantity,
                other => panic!("unexpected intent {other:?}"),
            })
            .collect();
        assert_eq!(quantities, expected, "{instrument}");
    }
}

/// A leftover worth less than Crystal's minimum is flat only if no Aggressor
/// can trade it. Float residue always is.
#[test]
fn a_leftover_an_aggressor_can_trade_is_not_flat() {
    let crystal = "CRYSTAL.MONUSDC";
    let quoter = || quoter_config_json("Quoter:q", crystal);
    let aggressor = || aggressor_config_json("Aggressor:a", crystal);
    for (actors, position, expected) in [
        (vec![quoter()], 0.04, StrategyMode::Stopped),
        (vec![aggressor()], 0.04, StrategyMode::ReducePosition),
        (
            vec![quoter(), aggressor()],
            0.04,
            StrategyMode::ReducePosition,
        ),
        (vec![quoter(), aggressor()], 1e-13, StrategyMode::Stopped),
    ] {
        let mut runtime = reducing_under_a_minimum_of_5(crystal, &actors, position);
        let marks = BTreeMap::from([(InstrumentId::from(crystal), 100.0)]);
        runtime.stop_reduce_position_when_flat(false, Some(&marks));
        assert_eq!(runtime.state.mode, expected, "{position} with {actors:?}");
    }
}

/// A configured order size is sent as it is, never rounded, so one off the
/// venue's size grid fails the build instead of every order.
#[test]
fn a_configured_quantity_off_the_venue_grid_is_refused() {
    let config = starting_position_config(&[quoter_config_json("Quoter:kuru", "KURU1.MONUSDC")]);
    let rules = |size_units| monte_actors::OrderSizeRules {
        size_units: Some(size_units),
        min_notional: 0.0,
        min_quantity: 0.0,
    };

    let on_grid = RuntimeBuildOptions::new(0.01).with_order_rules("KURU1.MONUSDC", rules(1.0));
    let runtime = StrategyRuntime::from_config(&config, &on_grid).unwrap();
    assert_eq!(runtime.actors()[0].order_rules, rules(1.0));

    let under_minimum = RuntimeBuildOptions::new(0.01).with_order_rules(
        "KURU1.MONUSDC",
        monte_actors::OrderSizeRules {
            min_quantity: 2000.0,
            ..rules(1.0)
        },
    );
    assert!(matches!(
        StrategyRuntime::from_config(&config, &under_minimum)
            .err()
            .unwrap(),
        StrategyBuildError::InvalidField {
            field: "quantity",
            ..
        }
    ));

    // 1000 is not a whole number of 3-unit lots, nor at least one 1e4 lot.
    for size_units in [1.0 / 3.0, 1e-4] {
        let off_grid =
            RuntimeBuildOptions::new(0.01).with_order_rules("KURU1.MONUSDC", rules(size_units));
        let error = StrategyRuntime::from_config(&config, &off_grid)
            .err()
            .unwrap();
        assert!(
            matches!(
                error,
                StrategyBuildError::InvalidField {
                    field: "quantity",
                    ..
                }
            ),
            "{error}"
        );
    }
}

fn quoter_levels_config(levels: &str) -> StrategyConfig {
    let quoter = quoter_config_json("Quoter:levels", "KURU1.MONUSDC").replace(
        "\"prop_maintain\": 0.3",
        &format!("\"prop_maintain\": 0.3, {levels}"),
    );
    starting_position_config(&[quoter])
}

#[test]
fn a_quoter_side_valuation_builds_and_is_snapshotted() {
    let quoter = quoter_config_json("Quoter:side", "KURU1.MONUSDC").replace(
        "\"valuation\": \"Midpoint:fair\",",
        "\"valuation\": \"Midpoint:fair\", \"ask_valuation\": \"Midpoint:ask\",",
    );
    let config = StrategyConfig::from_json(&format!(
        r#"{{
          "actors": [{quoter}],
          "signals": [
            {{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "KURU1.MONUSDC"}},
            {{"id": "Midpoint:ask", "type": "Midpoint", "instrument": "OKX.MONUSDT"}}
          ],
          "feeds": [{{"instrument": "KURU1.MONUSDC"}}, {{"instrument": "OKX.MONUSDT"}}],
          "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
        }}"#
    ))
    .unwrap();

    let engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    let slot = &engine.strategy.actors()[0];
    assert_eq!(slot.bid_valuation, None);
    assert_eq!(slot.ask_valuation, Some(SignalId::from("Midpoint:ask")));
    assert!(
        engine
            .fair_value_signal_ids()
            .any(|signal_id| signal_id == &SignalId::from("Midpoint:ask"))
    );
}

#[test]
fn an_aggressor_is_refused_a_side_valuation() {
    let aggressor = r#"{
      "id": "Aggressor:side",
      "type": "Aggressor",
      "valuation": "Midpoint:fair",
      "instrument": "KURU1.MONUSDC",
      "quantity": 1000,
      "iterations_max": 100,
      "baseline_edge_bps": 1,
      "prop_skew_entry": 0.3,
      "prop_skew_exit": 0.15
    }"#;
    let mut config = starting_position_config(&[aggressor.to_owned()]);
    // Config validation refuses it too; the runtime build checks on its own.
    let monte_config::ActorConfig::Aggressor(aggressor) = &mut config.actors[0] else {
        panic!("expected an Aggressor");
    };
    aggressor.ask_valuation = Some(SignalId::from("Midpoint:fair"));

    let error = StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01))
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("only a Quoter takes ask_valuation")
    );
}

#[test]
fn quoter_levels_build_on_a_multiple_of_the_tick_size() {
    let config = quoter_levels_config(r#""num_levels": 3, "level_spacing": 0.05"#);
    let runtime = StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01)).unwrap();
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);

    let buy_prices: Vec<f64> = runtime
        .collect_actor_intents_from_snapshots(&fair_values, &books())
        .iter()
        .filter_map(|intent| match intent {
            OrderIntent::SubmitLimit {
                side: Side::Buy,
                price,
                ..
            } => Some(*price),
            _ => None,
        })
        .collect();
    assert_eq!(buy_prices, vec![99.95, 99.9, 99.85]);
}

#[test]
fn quoter_level_spacing_must_be_a_multiple_of_the_tick_size() {
    let config = quoter_levels_config(r#""num_levels": 3, "level_spacing": 0.015"#);

    let error = StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01))
        .err()
        .unwrap();

    assert_eq!(
        error.to_string(),
        "Quoter:levels.level_spacing: must be a multiple of the tick size 0.01"
    );
}

#[test]
fn from_config_builds_runtime_with_actor_valuations() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:json",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            },
            {
              "id": "Aggressor:json",
              "type": "Aggressor",
              "valuation": "Midpoint:fair",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_max": 100,
              "baseline_edge_bps": 1,
              "prop_skew_entry": 0.3,
              "prop_skew_exit": 0.15
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "OKX.MONUSDT"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "OKX.MONUSDT"
            }
          ],
          "max_short_position": 10000,
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500
          }
        }
        "#,
    )
    .unwrap();

    let runtime = StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01)).unwrap();
    assert!(runtime.positions_by_instrument().is_empty());
    assert_eq!(runtime.state.max_short_position, Some(10_000.0));
    assert_eq!(
        runtime.state.drawdown_params.pnl_mark_resume_delay_ns,
        10_000_000_000
    );
    assert!(!runtime.state.launch_fair_value_initialized);
    assert_eq!(runtime.actors().len(), 2);
    assert_eq!(
        runtime.actors()[0].valuation,
        SignalId::from("Midpoint:fair")
    );

    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    assert_eq!(
        runtime.collect_actor_intents_from_snapshots(&fair_values, &books()),
        vec![
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:json"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
                post_only: false,
            },
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:json"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 100.02,
                quantity: 1000.0,
                post_only: false,
            },
        ]
    );
}

/// The builder checks position limits itself, since a config can reach it
/// without validation: limits that would make every side skew or stop at
/// once are refused.
#[test]
fn builder_refuses_invalid_iteration_limits_without_validation() {
    let quoter = |quantity: &str, iterations_widen: &str, iterations_max: &str| {
        let json = format!(
            r#"{{
              "actors": [{{
                "id": "Quoter:q1",
                "type": "Quoter",
                "valuation": "Midpoint:fair",
                "instrument": "KURU1.MONUSDC",
                "quantity": {quantity},
                "iterations_widen": {iterations_widen},
                "iterations_max": {iterations_max},
                "baseline_edge_bps": 10,
                "prop_skew_entry": 0,
                "prop_skew_exit": 0,
                "prop_maintain": 0.3
              }}],
              "signals": [{{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC"}}],
              "feeds": [{{"instrument": "KURU1.MONUSDC"}}, {{"instrument": "REF.MONUSDC"}}],
              "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
            }}"#
        );
        // Deserialize without `from_json`, which would validate first.
        let config: StrategyConfig = serde_json::from_str(&json).unwrap();
        StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01))
            .err()
            .map(|error| error.to_string())
    };
    assert_eq!(quoter("1000", "50", "100"), None);
    assert_eq!(quoter("1000", "100", "100"), None);
    for (quantity, iterations_widen, iterations_max, expected) in [
        ("0", "50", "100", "quantity"),
        ("1000", "0", "100", "iterations_widen"),
        ("1000", "101", "100", "iterations_max"),
    ] {
        let error = quoter(quantity, iterations_widen, iterations_max).expect("must be refused");
        assert!(error.contains(expected), "{error}");
    }
}

/// Checks that the build refuses `iterations_max_with_inflights` below
/// `iterations_max`, and `global_reduce_only` without a global position.
///
/// A config can be built without validation, so the build checks it too.
#[test]
fn runtime_refuses_invalid_aggressor_params() {
    let aggressor = |param: &str| {
        let json = format!(
            r#"{{
              "actors": [{{
                "id": "Aggressor:a1",
                "type": "Aggressor",
                "valuation": "Midpoint:fair",
                "instrument": "KURU1.MONUSDC",
                "quantity": 1000,
                "iterations_max": 100,
                {param}
                "baseline_edge_bps": 10,
                "prop_skew_entry": 0,
                "prop_skew_exit": 0
              }}],
              "signals": [{{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC"}}],
              "feeds": [{{"instrument": "KURU1.MONUSDC"}}, {{"instrument": "REF.MONUSDC"}}],
              "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
            }}"#
        );
        // Deserialize without `from_json`, which would validate first.
        let config: StrategyConfig = serde_json::from_str(&json).unwrap();
        StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01))
            .err()
            .map(|error| error.to_string())
    };
    assert_eq!(aggressor(""), None);
    assert_eq!(aggressor(r#""iterations_max_with_inflights": 120,"#), None);
    let error = aggressor(r#""iterations_max_with_inflights": 90,"#).expect("must be refused");
    assert!(error.contains("iterations_max_with_inflights"), "{error}");
    assert_eq!(aggressor(r#""global_reduce_only": false,"#), None);
    let error = aggressor(r#""global_reduce_only": true,"#).expect("must be refused");
    assert!(
        error.contains("requires global_position_projector"),
        "{error}"
    );
}

/// With `global_reduce_only` the global position is an order size, so it must
/// be in the traded instrument's units.
#[test]
fn runtime_refuses_global_reduce_only_on_another_instruments_output() {
    let build = |global_reduce_only: bool, output_index: usize| {
        let json = format!(
            r#"{{
              "actors": [{{
                "id": "Aggressor:a1",
                "type": "Aggressor",
                "valuation": "Midpoint:fair",
                "instrument": "KURU1.MONUSDC",
                "quantity": 1000,
                "iterations_max": 100,
                "baseline_edge_bps": 10,
                "prop_skew_entry": 0,
                "prop_skew_exit": 0,
                "global_iterations_max": 10,
                "prop_skew_global_entry": 0,
                "prop_skew_global_exit": 0,
                "global_position_projector": "LinearProjector:net",
                "global_position_projector_output_index": {output_index},
                "global_reduce_only": {global_reduce_only}
              }}],
              "global_position_projectors": [{{
                "id": "LinearProjector:net",
                "type": "LinearProjector",
                "instruments": ["REF.MONUSDC", "KURU1.MONUSDC"],
                "weights": [1, 100]
              }}],
              "signals": [{{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC"}}],
              "feeds": [{{"instrument": "KURU1.MONUSDC"}}, {{"instrument": "REF.MONUSDC"}}],
              "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
            }}"#
        );
        let config = StrategyConfig::from_json(&json).unwrap();
        StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01))
            .err()
            .map(|error| error.to_string())
    };
    assert_eq!(build(true, 1), None);
    assert_eq!(build(false, 0), None);
    let error = build(true, 0).expect("must be refused");
    assert!(
        error.contains("must be KURU1.MONUSDC's output with global_reduce_only"),
        "{error}"
    );
}

#[test]
fn linear_projector_uses_initial_positions_and_fill_updates() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:global",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 10,
              "prop_skew_entry": 0,
              "prop_skew_exit": 0,
              "prop_maintain": 0.3,
              "global_iterations_widen": 1,
              "global_iterations_max": 2,
              "prop_skew_global_entry": 1,
              "prop_skew_global_exit": 1,
              "global_position_projector": "LinearProjector:mon_bigmon",
              "global_position_projector_output_index": 0
            }
          ],
          "global_position_projectors": [
            {
              "id": "LinearProjector:mon_bigmon",
              "type": "LinearProjector",
              "instruments": ["KURU1.MONUSDC", "EXCH.BIGMONUSD"],
              "weights": [1, 100]
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "REF.MONUSDC"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "REF.MONUSDC"
            }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500
          }
        }
        "#,
    )
    .unwrap();

    let options = RuntimeBuildOptions::new(0.01)
        .with_starting_position("KURU1.MONUSDC", 1000.0)
        .with_starting_position("EXCH.BIGMONUSD", -9.0);
    let mut runtime = StrategyRuntime::from_config(&config, &options).unwrap();
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    assert_eq!(
        runtime.position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        1000.0
    );
    assert_eq!(
        runtime.position_for_instrument(&InstrumentId::from("EXCH.BIGMONUSD")),
        -9.0
    );

    assert_eq!(
        runtime.collect_actor_intents_from_snapshots(&fair_values, &books()),
        vec![
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:global"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.89,
                quantity: 1000.0,
                post_only: false,
            },
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:global"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 100.09,
                quantity: 1000.0,
                post_only: false,
            },
        ]
    );

    runtime.apply_fill(
        &InstrumentId::from("EXCH.BIGMONUSD"),
        Fill::new(Side::Buy, 1.0, 1.0, 0.0),
    );
    assert_eq!(
        runtime.position_for_instrument(&InstrumentId::from("EXCH.BIGMONUSD")),
        -8.0
    );

    assert_eq!(
        runtime.collect_actor_intents_from_snapshots(&fair_values, &books()),
        vec![
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:global"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.88,
                quantity: 1000.0,
                post_only: false,
            },
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:global"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 100.08,
                quantity: 1000.0,
                post_only: false,
            },
        ]
    );
}

#[test]
fn multi_instrument_quoters_use_linear_projector_for_global_skew() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:kuru",
              "type": "Quoter",
              "valuation": "Midpoint:coinbase_mon",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 3,
              "prop_skew_entry": 0.1,
              "prop_skew_exit": 0,
              "prop_maintain": 0.1,
              "global_iterations_widen": 5,
              "global_iterations_max": 10,
              "prop_skew_global_entry": 0.2,
              "prop_skew_global_exit": 0.1,
              "global_position_projector": "LinearProjector:mon_venues",
              "global_position_projector_output_index": 0
            },
            {
              "id": "Quoter:crystal",
              "type": "Quoter",
              "valuation": "Midpoint:coinbase_mon",
              "instrument": "CRYSTAL.MONUSDC",
              "post_only": true,
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 5,
              "prop_skew_entry": 0.1,
              "prop_skew_exit": 0,
              "prop_maintain": 0.1,
              "global_iterations_widen": 5,
              "global_iterations_max": 10,
              "prop_skew_global_entry": 0.2,
              "prop_skew_global_exit": 0.1,
              "global_position_projector": "LinearProjector:mon_venues",
              "global_position_projector_output_index": 1
            }
          ],
          "global_position_projectors": [
            {
              "id": "LinearProjector:mon_venues",
              "type": "LinearProjector",
              "instruments": ["KURU1.MONUSDC", "CRYSTAL.MONUSDC"],
              "weights": [1, 1]
            }
          ],
          "signals": [
            {
              "id": "Midpoint:coinbase_mon",
              "type": "Midpoint",
              "instrument": "COINBASE.MONUSDC"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "CRYSTAL.MONUSDC"
            },
            {
              "instrument": "COINBASE.MONUSDC"
            }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500
          }
        }
        "#,
    )
    .unwrap();

    let mut runtime =
        StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01)).unwrap();
    let fair_values = BTreeMap::from([(
        SignalId::from("Midpoint:coinbase_mon"),
        fair_value(100.0, true),
    )]);
    let books = BTreeMap::from([
        (
            InstrumentId::from("KURU1.MONUSDC"),
            BookEvent::new(
                "KURU1.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 1000.0)],
            ),
        ),
        (
            InstrumentId::from("CRYSTAL.MONUSDC"),
            BookEvent::new(
                "CRYSTAL.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 1000.0)],
            ),
        ),
    ]);

    let initial_intents = runtime.collect_actor_intents_from_snapshots(&fair_values, &books);
    assert_submit_intent(
        &initial_intents[0],
        "Quoter:kuru",
        "KURU1.MONUSDC",
        Side::Buy,
        99.97,
        1000.0,
    );
    assert_submit_intent(
        &initial_intents[1],
        "Quoter:kuru",
        "KURU1.MONUSDC",
        Side::Sell,
        100.03,
        1000.0,
    );
    assert_submit_intent(
        &initial_intents[2],
        "Quoter:crystal",
        "CRYSTAL.MONUSDC",
        Side::Buy,
        99.95,
        1000.0,
    );
    assert_submit_intent(
        &initial_intents[3],
        "Quoter:crystal",
        "CRYSTAL.MONUSDC",
        Side::Sell,
        100.05,
        1000.0,
    );

    runtime.apply_fill(
        &InstrumentId::from("KURU1.MONUSDC"),
        Fill::new(Side::Buy, 99.97, 1000.0, 0.0),
    );

    let skewed_intents = runtime.collect_actor_intents_from_snapshots(&fair_values, &books);
    assert_eq!(
        runtime.position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        1000.0
    );
    assert_eq!(
        runtime.position_for_instrument(&InstrumentId::from("CRYSTAL.MONUSDC")),
        0.0
    );
    assert_submit_intent(
        &skewed_intents[0],
        "Quoter:kuru",
        "KURU1.MONUSDC",
        Side::Buy,
        99.96,
        1000.0,
    );
    assert_submit_intent(
        &skewed_intents[1],
        "Quoter:kuru",
        "KURU1.MONUSDC",
        Side::Sell,
        100.03,
        1000.0,
    );
    assert_submit_intent(
        &skewed_intents[2],
        "Quoter:crystal",
        "CRYSTAL.MONUSDC",
        Side::Buy,
        99.94,
        1000.0,
    );
    assert_submit_intent(
        &skewed_intents[3],
        "Quoter:crystal",
        "CRYSTAL.MONUSDC",
        Side::Sell,
        100.05,
        1000.0,
    );
}

#[test]
fn engine_uses_strategy_pnl_mark_signal() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:json",
              "type": "Quoter",
              "valuation": "Midpoint:actor",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {
              "id": "Midpoint:actor",
              "type": "Midpoint",
              "instrument": "OKX.MONUSDT"
            },
            {
              "id": "Midpoint:pnl",
              "type": "Midpoint",
              "instrument": "COINBASE.MONUSD"
            }
          ],
          "feeds": [
            {
              "instrument": "COINBASE.MONUSD"
            },
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "OKX.MONUSDT"
            }
          ],
          "max_short_position": 10000,
          "pnl_mark_signal": "Midpoint:pnl",
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();

    let strategy_pnl_engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    // The configured mark, not the Actor's valuation, marks every instrument.
    assert!(!strategy_pnl_engine.pnl_mark_signals.is_empty());
    assert!(
        strategy_pnl_engine
            .pnl_mark_signals
            .values()
            .all(|signal| signal == &SignalId::from("Midpoint:pnl"))
    );
}

/// With no `pnl_mark_signal`, a Quoter priced off a reference still marks its
/// position to the book it trades.
#[test]
fn an_unset_pnl_mark_reads_the_traded_book_not_the_valuation() {
    let mut config = quoter_with_reference_feed_config("");
    config.pnl_mark_signal = None;
    let build = |config: &StrategyConfig| {
        StrategyEngine::from_config(
            config,
            &RuntimeBuildOptions::new(0.01),
            &SignalRegistry::with_builtins(),
        )
    };
    let traded = InstrumentId::from("KURU1.MONUSDC");
    let mut engine = build(&config).unwrap();
    for (instrument, bid, ask) in [
        ("REF.MONUSDC", 199.0, 201.0),
        ("KURU1.MONUSDC", 99.0, 101.0),
    ] {
        engine
            .on_market_data_packet(MarketDataPacket::new(vec![
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    1,
                    instrument,
                    [FeedBookLevel::aggregate(bid, 10.0)],
                    [FeedBookLevel::aggregate(ask, 10.0)],
                )),
            ]))
            .unwrap();
    }
    assert_eq!(
        engine.pnl_mark_values(),
        Some(BTreeMap::from([(traded.clone(), 100.0)]))
    );

    // Without a book it can count on, that mark would leave the strategy
    // paused, so the build is refused.
    let refused = Some(StrategyEngineBuildError::DefaultPnlMark(
        DefaultPnlMarkError::NeedsBook(traded.clone()),
    ));
    let mut no_feed = config.clone();
    no_feed
        .feeds
        .retain(|feed| feed.params["instrument"] != "KURU1.MONUSDC");
    assert_eq!(build(&no_feed).err(), refused);
    let mut book_not_needed = config;
    book_not_needed.feed_settings.insert(
        traded,
        FeedSettings {
            requires_book: false,
            ..FeedSettings::default()
        },
    );
    assert_eq!(build(&book_not_needed).err(), refused);
}

/// A feed still named by a renamed venue's old prefix is the traded book.
#[test]
fn an_unset_pnl_mark_accepts_a_feed_under_its_old_venue_name() {
    let mut config = quoter_on_with_reference_feed_config("KURU.MONUSDC", "");
    config.pnl_mark_signal = None;
    assert_eq!(config.feeds[0].params["instrument"], "KURU.MONUSDC");
    let engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    assert_eq!(
        engine.pnl_mark_signals,
        BTreeMap::from([(
            InstrumentId::from("KURU1.MONUSDC"),
            SignalId::from("Microprice:pnl_mark_KURU1_MONUSDC"),
        )])
    );
}

#[test]
fn engine_accepts_instrument_pnl_mark_signal_map() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:kuru",
              "type": "Quoter",
              "valuation": "Midpoint:kuru",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            },
            {
              "id": "Quoter:crystal",
              "type": "Quoter",
              "valuation": "Midpoint:crystal",
              "instrument": "CRYSTAL.MONUSDC",
              "post_only": true,
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {
              "id": "Midpoint:kuru",
              "type": "Midpoint",
              "instrument": "KURU1.MONUSDC"
            },
            {
              "id": "Midpoint:crystal",
              "type": "Midpoint",
              "instrument": "CRYSTAL.MONUSDC"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "CRYSTAL.MONUSDC"
            }
          ],
          "pnl_mark_signal": {
            "KURU1.MONUSDC": "Midpoint:kuru",
            "CRYSTAL.MONUSDC": "Midpoint:crystal"
          },
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();

    let engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    assert_eq!(
        engine.pnl_mark_signals,
        BTreeMap::from([
            (
                InstrumentId::from("KURU1.MONUSDC"),
                SignalId::from("Midpoint:kuru"),
            ),
            (
                InstrumentId::from("CRYSTAL.MONUSDC"),
                SignalId::from("Midpoint:crystal"),
            ),
        ])
    );
}

fn quoter_config(actor_id: &str) -> StrategyConfig {
    let config = serde_json::json!({
        "actors": [{
            "id": actor_id,
            "type": "Quoter",
            "valuation": "Midpoint:fair",
            "instrument": "KURU1.MONUSDC",
            "quantity": 1000,
            "iterations_widen": 50,
            "iterations_max": 100,
            "baseline_edge_bps": 2,
            "prop_skew_entry": 0.5,
            "prop_skew_exit": 0.25,
            "prop_maintain": 0.3
        }],
        "signals": [{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC"}],
        "feeds": [{"instrument": "KURU1.MONUSDC"}, {"instrument": "REF.MONUSDC"}],
        "pnl_mark_signal": "Midpoint:fair",
        "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
        }
    });
    StrategyConfig::from_json(&config.to_string()).unwrap()
}

pub(crate) fn runner_engine() -> StrategyEngine {
    let config = quoter_config("Quoter:runner");
    StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:runner"),
        &SignalRegistry::with_builtins(),
    )
    .unwrap()
}

#[test]
fn engine_processes_book_events_through_valuation_and_strategy() {
    let config = quoter_config("Quoter:engine");
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    seed_feeds(&mut engine);

    let empty_fair_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();

    assert!(empty_fair_cycle.signal_notifications.is_empty());
    assert!(empty_fair_cycle.metrics.is_none());
    assert_eq!(
        empty_fair_cycle.order_intents,
        vec![OrderIntent::CancelAllForActor {
            actor_id: ActorId::from("Quoter:engine"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
        }]
    );
    assert!(empty_fair_cycle.order_requests.is_empty());

    let fair_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert_eq!(fair_cycle.signal_notifications.len(), 1);
    assert_eq!(fair_cycle.metrics.unwrap().pnl, 0.0);
    assert!(fair_cycle.order_intents.is_empty());
    assert!(fair_cycle.order_requests.is_empty());
    assert!(engine.strategy.state.launch_fair_value_initialized);

    // The first traded bid wakes the Quoter with the settled reference.
    let quote_cycle = engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert!(quote_cycle.signal_notifications.is_empty());
    assert_eq!(
        quote_cycle.order_intents,
        vec![
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:engine"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
                post_only: false,
            },
            OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:engine"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 100.02,
                quantity: 1000.0,
                post_only: false,
            },
        ]
    );
    assert_eq!(quote_cycle.order_requests.len(), 2);
    assert!(matches!(
        quote_cycle.order_requests[0],
        OrderRequest::Submit(_)
    ));
    assert!(matches!(
        quote_cycle.order_requests[1],
        OrderRequest::Submit(_)
    ));
    assert_eq!(quote_cycle.action_records.len(), 2);
    assert_eq!(quote_cycle.action_records[0].actor_type, "Quoter");
    assert_eq!(
        quote_cycle.action_records[0].action_type,
        ActionType::Submit
    );
    assert_eq!(quote_cycle.action_records[0].fair_value, 100.0);
    let slot = engine
        .strategy
        .actor_slot(
            &ActorId::from("Quoter:engine"),
            &InstrumentId::from("KURU1.MONUSDC"),
        )
        .unwrap();
    assert_eq!(slot.resting_orders.len(), 2);
    assert!(slot.resting_orders.iter().any(|order| {
        order.side == Side::Buy && order.status == ActorOrderStatus::PendingSubmit
    }));
    assert!(slot.resting_orders.iter().any(|order| {
        order.side == Side::Sell && order.status == ActorOrderStatus::PendingSubmit
    }));

    let complete_kuru_cycle = engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert!(complete_kuru_cycle.signal_notifications.is_empty());
    assert!(complete_kuru_cycle.order_intents.is_empty());
    assert!(complete_kuru_cycle.order_requests.is_empty());

    let maintain_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(6, Side::Sell, 101.01, 101.0, 10_000.0),
        )
        .unwrap();

    assert!(maintain_cycle.order_intents.is_empty());
    assert!(maintain_cycle.order_requests.is_empty());
    assert!(maintain_cycle.action_records.is_empty());

    let idle_cycle = engine
        .on_trade_update("KURU1.MONUSDC", TradeUpdate::new(7, Side::Buy, 100.0, 1.0))
        .unwrap();

    assert!(idle_cycle.signal_notifications.is_empty());
    assert!(idle_cycle.order_intents.is_empty());
    assert!(idle_cycle.order_requests.is_empty());
    assert!(idle_cycle.action_records.is_empty());
}

#[test]
fn engine_submit_reject_policy_suppresses_immediate_matching_resubmit() {
    let (mut engine, same_price_cycle, buy_price) =
        requote_after_buy_reject(RejectReason::Reverted("transaction reverted".to_owned()));

    assert!(same_price_cycle.order_intents.iter().any(|intent| matches!(
        intent,
        OrderIntent::SubmitLimit {
            side: Side::Buy,
            price,
            ..
        } if *price == buy_price
    )));
    assert!(same_price_cycle.order_requests.is_empty());

    let changed_price_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(8, Side::Buy, 100.10, 0.0, 10_000.0),
        )
        .unwrap();

    assert!(changed_price_cycle.order_requests.iter().any(|request| matches!(
        request,
        OrderRequest::Submit(request) if request.side == Side::Buy && request.price != buy_price
    )));
}

/// A modify whose parent had already left the book rejects the new order, but
/// nothing was wrong with it, so the same quote may go straight back out.
#[test]
fn engine_submit_reject_policy_ignores_a_modify_of_an_order_already_gone() {
    let (_, same_price_cycle, buy_price) =
        requote_after_buy_reject(RejectReason::ReplacedOrderGone);

    assert!(same_price_cycle.order_requests.iter().any(|request| matches!(
        request,
        OrderRequest::Submit(request) if request.side == Side::Buy && request.price == buy_price
    )));
}

/// When the submit reject policy stops the strategy, the mode change says
/// so, with the rejects that crossed its threshold and the last reason.
#[test]
fn submit_reject_policy_stop_records_why() {
    let options = RuntimeBuildOptions::new(0.01)
        .with_strategy_id("Strategy:engine")
        .with_submit_reject_policy(SubmitRejectPolicyConfig {
            actor_reject_threshold: 1,
            ..SubmitRejectPolicyConfig::minimal_live()
        });
    let (mut engine, _, _) = requote_after_buy_reject_with(
        RejectReason::Reverted("transaction reverted".to_owned()),
        options,
    );

    assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
    let changes = engine.take_mode_changes();
    let stop = changes
        .iter()
        .find(|change| change.to == StrategyMode::Stopped)
        .expect("a change to Stopped");
    assert_eq!(
        stop.message(),
        format!(
            "strategy mode {:?} -> Stopped: submit reject policy: 1 rejects for Quoter:engine \
             on KURU1.MONUSDC within 10s (threshold 1); last: transaction reverted",
            stop.from
        )
    );
    assert!(engine.take_mode_changes().is_empty());
}

/// Quote, reject the bid with `reason`, then requote the same bid price.
fn requote_after_buy_reject(reason: RejectReason) -> (StrategyEngine, StrategyEngineCycle, f64) {
    requote_after_buy_reject_with(
        reason,
        RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:engine"),
    )
}

fn requote_after_buy_reject_with(
    reason: RejectReason,
    options: RuntimeBuildOptions,
) -> (StrategyEngine, StrategyEngineCycle, f64) {
    let (mut engine, reject_cycle, buy_price) = reject_buy_quote(reason, options);
    if engine.strategy.state.mode != StrategyMode::Stopped {
        assert!(reject_cycle.order_intents.is_empty());
        assert!(reject_cycle.order_requests.is_empty());
    }

    let same_price_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(7, Side::Buy, 100.0001, 0.0, 10_000.0),
        )
        .unwrap();
    (engine, same_price_cycle, buy_price)
}

/// Quote both sides, then reject the bid with `reason`. Returns the reject's
/// cycle and the bid's price.
fn reject_buy_quote(
    reason: RejectReason,
    options: RuntimeBuildOptions,
) -> (StrategyEngine, StrategyEngineOrderEventCycle, f64) {
    let (mut engine, buy_order_id, buy_price) = quote_with_ask_resting(options);
    let reject_cycle = engine
        .on_order_event(OrderEvent::Rejected {
            timestamp: 6,
            internal_order_id: buy_order_id,
            reason,
            transaction_hash: None,
        })
        .unwrap();
    (engine, reject_cycle, buy_price)
}

/// A Quoter of 1000 with `drawdown_reduce` 500 and `drawdown_shutdown` 1500
/// quotes both sides around 100, and the venue accepts its ask (venue order
/// ID `ask`). Returns the pending bid's ID and price.
fn quote_with_ask_resting(options: RuntimeBuildOptions) -> (StrategyEngine, InternalOrderId, f64) {
    let config = quoter_config("Quoter:engine");
    let mut engine =
        StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins()).unwrap();
    seed_feeds(&mut engine);

    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    // Complete the reference book last so the first quotes see both traded sides.
    let quote_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    let buy_request = quote_cycle
        .order_requests
        .iter()
        .find_map(|request| match request {
            OrderRequest::Submit(request) if request.side == Side::Buy => Some(request),
            _ => None,
        })
        .unwrap();
    let buy_order_id = buy_request.internal_order_id.clone();
    let buy_price = buy_request.price;
    let sell_order_id = quote_cycle
        .order_requests
        .iter()
        .find_map(|request| match request {
            OrderRequest::Submit(request) if request.side == Side::Sell => {
                Some(request.internal_order_id.clone())
            }
            _ => None,
        })
        .unwrap();
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 6,
            internal_order_id: sell_order_id,
            venue_order_id: VenueOrderId::from("ask"),
            transaction_hash: None,
        })
        .unwrap();
    (engine, buy_order_id, buy_price)
}

/// A fill that takes drawdown past `drawdown_shutdown` stops the strategy and
/// cancels the rest of its orders in the fill's own cycle, rather than leaving
/// them resting until a valuation next moves.
#[test]
fn a_fill_past_drawdown_shutdown_cancels_the_rest_at_once() {
    let (mut engine, buy_order_id, buy_price) =
        quote_with_ask_resting(RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:engine"));
    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);

    // Fill at the order's limit price with a fee that takes drawdown past drawdown_shutdown.
    let fill_cycle = engine
        .on_order_event(OrderEvent::Filled {
            timestamp: 7,
            internal_order_id: buy_order_id,
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Buy,
            price: buy_price,
            quantity: 1000.0,
            fee_quote: 2000.0,
            transaction_hash: None,
            left_book: true,
        })
        .unwrap();

    assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
    assert_eq!(
        fill_cycle.metrics.as_ref().map(|metrics| metrics.mode),
        Some(StrategyMode::Stopped)
    );
    assert!(matches!(
        fill_cycle.order_requests.as_slice(),
        [OrderRequest::Cancel(cancel)] if cancel.venue_order_id == Some(VenueOrderId::from("ask"))
    ));
    assert_eq!(
        fill_cycle.action_records[0].trigger_type,
        ActionTriggerType::Fill
    );
}

/// A reject that stops the strategy cancels the other Actors' orders in its
/// own cycle. Only the rejected order's Actor handles the reject, and the
/// next cycle sees no change of mode to evaluate the rest for, so without
/// this the ask rested until the reference feed next moved.
#[test]
fn submit_reject_policy_stop_cancels_the_other_side_at_once() {
    let options = RuntimeBuildOptions::new(0.01)
        .with_strategy_id("Strategy:engine")
        .with_submit_reject_policy(SubmitRejectPolicyConfig {
            actor_reject_threshold: 1,
            ..SubmitRejectPolicyConfig::minimal_live()
        });
    let (engine, reject_cycle, _) = reject_buy_quote(
        RejectReason::Reverted("transaction reverted".to_owned()),
        options,
    );

    assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
    assert!(matches!(
        reject_cycle.order_requests.as_slice(),
        [OrderRequest::Cancel(cancel)] if cancel.venue_order_id == Some(VenueOrderId::from("ask"))
    ));
    assert_eq!(
        reject_cycle.action_records[0].trigger_type,
        ActionTriggerType::Rejected
    );
}

#[test]
fn submit_reject_policy_rewrites_blocked_modify_to_cancel() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:engine",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "HYPERLIQUID.MONUSDCP",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3,
              "price_change_mode": "modify",
              "post_only": true
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "REF.MONUSDC"
            }
          ],
          "feeds": [
            { "instrument": "HYPERLIQUID.MONUSDCP" },
            { "instrument": "REF.MONUSDC" }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();
    // Single reject triggers the 5 s identical-order hold without blocking the
    // whole side (threshold 3), exercising the filter's ModifyLimit -> Cancel
    // backstop through the real OrderEvent::Rejected path.
    let options = RuntimeBuildOptions::new(0.01)
        .with_strategy_id("Strategy:engine")
        .with_submit_reject_policy(SubmitRejectPolicyConfig {
            side_reject_threshold: 3,
            actor_reject_threshold: 10,
            ..SubmitRejectPolicyConfig::minimal_live()
        });
    let mut engine =
        StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins()).unwrap();
    seed_feeds(&mut engine);

    engine
        .on_book_update(
            "HYPERLIQUID.MONUSDCP",
            BookUpdate::new(1_000, Side::Buy, 99.00, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "HYPERLIQUID.MONUSDCP",
            BookUpdate::new(1_100, Side::Sell, 101.00, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1_200, Side::Buy, 99.99, 0.0, 10_000.0),
        )
        .unwrap();
    let open = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2_000, Side::Sell, 100.01, 0.0, 10_000.0),
        )
        .unwrap();
    let bid_id = open
        .order_requests
        .iter()
        .find_map(|r| match r {
            OrderRequest::Submit(s) if s.side == Side::Buy => Some(s.internal_order_id.clone()),
            _ => None,
        })
        .unwrap();
    engine
        .on_order_event(OrderEvent::Accepted {
            internal_order_id: bid_id.clone(),
            venue_order_id: VenueOrderId::from("hl-bid"),
            timestamp: 2_500,
            transaction_hash: None,
        })
        .unwrap();

    // Fair value drops cleanly to 99.51: Quoter issues a ModifyLimit for the
    // resting bid.
    let moved = engine
        .on_market_data_packet(MarketDataPacket::new(vec![
            MarketDataUpdate::book_snapshot(BookSnapshot::new(
                3_100,
                InstrumentId::from("REF.MONUSDC"),
                vec![FeedBookLevel::aggregate(99.50, 10_000.0)],
                vec![FeedBookLevel::aggregate(99.52, 10_000.0)],
            )),
        ]))
        .unwrap();
    let modify_id = moved
        .order_requests
        .iter()
        .find_map(|r| match r {
            OrderRequest::Replace(m) if m.submit.side == Side::Buy => {
                Some(m.submit.internal_order_id.clone())
            }
            _ => None,
        })
        .expect("expected Replace request on buy side");

    // Reject the modify through the real order-event path (parent cancel
    // rejected so it stays resting, child rejected so the identical order
    // enters its 5 s hold).
    engine
        .on_order_events(vec![
            OrderEvent::CancelRejected {
                internal_order_id: bid_id.clone(),
                reason: RejectReason::PostOnlyWouldCross("post-only would cross".to_owned()),
                timestamp: 3_500,
                transaction_hash: None,
            },
            OrderEvent::Rejected {
                internal_order_id: modify_id,
                reason: RejectReason::PostOnlyWouldCross("post-only would cross".to_owned()),
                timestamp: 3_500,
                transaction_hash: None,
            },
        ])
        .unwrap();

    // Next signal update (midpoint 99.5125 -> same desired bid 99.49) retries
    // the same ModifyLimit within the 5 s hold; the policy filter rewrites it
    // into a Cancel of the stale resting bid.
    let retried = engine
        .on_market_data_packet(MarketDataPacket::new(vec![
            MarketDataUpdate::book_snapshot(BookSnapshot::new(
                4_000,
                InstrumentId::from("REF.MONUSDC"),
                vec![FeedBookLevel::aggregate(99.505, 10_000.0)],
                vec![FeedBookLevel::aggregate(99.52, 10_000.0)],
            )),
        ]))
        .unwrap();
    assert!(
        retried
            .order_requests
            .iter()
            .any(|r| matches!(r, OrderRequest::Cancel(c) if c.internal_order_id == bid_id)),
        "expected stale bid to be canceled when held ModifyLimit is retried, got {:?}",
        retried.order_requests
    );
}

#[test]
fn submit_then_cancel_cancels_stale_order_during_side_block_and_requotes_on_deadline() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:engine",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3,
              "price_change_mode": "submit_then_cancel",
              "post_only": true
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "REF.MONUSDC"
            }
          ],
          "feeds": [
            { "instrument": "KURU1.MONUSDC" },
            { "instrument": "REF.MONUSDC" }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();
    let side_cooldown_ns = 30_000_000_000;
    let options = RuntimeBuildOptions::new(0.01)
        .with_strategy_id("Strategy:engine")
        .with_submit_reject_policy(SubmitRejectPolicyConfig {
            side_reject_threshold: 1,
            side_cooldown_ns,
            actor_reject_threshold: 10,
            ..SubmitRejectPolicyConfig::minimal_live()
        });
    let mut engine =
        StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins()).unwrap();
    seed_feeds(&mut engine);

    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(1_000, Side::Buy, 99.00, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(1_100, Side::Sell, 101.00, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1_200, Side::Buy, 99.99, 0.0, 10_000.0),
        )
        .unwrap();
    let open = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2_000, Side::Sell, 100.01, 0.0, 10_000.0),
        )
        .unwrap();
    let bid_id = open
        .order_requests
        .iter()
        .find_map(|r| match r {
            OrderRequest::Submit(s) if s.side == Side::Buy => Some(s.internal_order_id.clone()),
            _ => None,
        })
        .unwrap();
    engine
        .on_order_event(OrderEvent::Accepted {
            internal_order_id: bid_id.clone(),
            venue_order_id: VenueOrderId::from("bid-1"),
            timestamp: 2_500,
            transaction_hash: None,
        })
        .unwrap();

    // Fair value drops: submit_then_cancel sends a replacement SubmitLimit
    // while leaving bid-1 resting.
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(3_000, Side::Buy, 99.50, 0.0, 10_000.0),
        )
        .unwrap();
    let moved = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(3_100, Side::Sell, 99.52, 0.0, 10_000.0),
        )
        .unwrap();
    let replacement_id = moved
        .order_requests
        .iter()
        .find_map(|r| match r {
            OrderRequest::Submit(s) if s.side == Side::Buy => Some(s.internal_order_id.clone()),
            _ => None,
        })
        .expect("expected replacement SubmitLimit on buy side");

    // Rejecting the replacement trips the buy-side block.
    let reject_ts = 3_500;
    engine
        .on_order_event(OrderEvent::Rejected {
            internal_order_id: replacement_id,
            reason: RejectReason::PostOnlyWouldCross("post-only would cross".to_owned()),
            timestamp: reject_ts,
            transaction_hash: None,
        })
        .unwrap();

    // On the next signal move while the buy side is blocked, the Quoter sees
    // `submits_muted_on(Side::Buy)` and cancels the stale resting bid.
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(3_600, Side::Buy, 99.40, 0.0, 10_000.0),
        )
        .unwrap();
    let adverse = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(3_700, Side::Sell, 99.42, 0.0, 10_000.0),
        )
        .unwrap();
    assert!(
        adverse
            .order_requests
            .iter()
            .any(|r| matches!(r, OrderRequest::Cancel(c) if c.internal_order_id == bid_id)),
        "expected stale bid to be canceled when buy side is blocked, got {:?}",
        adverse.order_requests
    );

    let unblock_ts = reject_ts + side_cooldown_ns;
    assert_eq!(
        engine.next_deadline(),
        Some((unblock_ts, ActionTriggerType::SubmitRejectCooldown))
    );

    engine
        .on_order_event(OrderEvent::CancelAccepted {
            internal_order_id: bid_id,
            timestamp: 4_000,
            transaction_hash: None,
        })
        .unwrap();

    // When the side block ends, the scheduled deadline cycle re-quotes the buy
    // side without needing another signal update.
    let resumed = engine
        .on_deadline(unblock_ts, ActionTriggerType::SubmitRejectCooldown)
        .unwrap();
    assert!(
        resumed
            .order_requests
            .iter()
            .any(|r| matches!(r, OrderRequest::Submit(s) if s.side == Side::Buy)),
        "expected buy side to re-quote when side block expires, got {:?}",
        resumed.order_requests
    );
    assert_eq!(engine.next_deadline(), None);
}

#[test]
fn engine_action_records_carry_only_the_actors_instrument_position() {
    let config = quoter_config("Quoter:engine");
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    seed_feeds(&mut engine);

    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 98.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Sell, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();

    engine.strategy.apply_fill(
        &InstrumentId::from("KURU1.MONUSDC"),
        Fill::new(Side::Sell, 100.0, 1000.0, 0.0),
    );
    engine.strategy.apply_fill(
        &InstrumentId::from("CRYSTAL.MONUSDC"),
        Fill::new(Side::Buy, 100.0, 2000.0, 0.0),
    );

    let quote_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();

    assert_eq!(
        engine
            .strategy
            .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        -1000.0
    );
    assert_eq!(
        engine
            .strategy
            .position_for_instrument(&InstrumentId::from("CRYSTAL.MONUSDC")),
        2000.0
    );
    assert!(!quote_cycle.action_records.is_empty());
    for record in &quote_cycle.action_records {
        assert_eq!(record.instrument, InstrumentId::from("KURU1.MONUSDC"));
        assert_eq!(record.position_instr, -1000.0);
    }
}

fn seeded_packet_probe() -> (StrategyEngine, SignalId) {
    let packet_signal = SignalId::from("TradePacketAccumulatorImpulse:signed");
    let accumulator_signal = SignalId::from("Accumulator:signed");
    let fair_signal = SignalId::from("Expression:eop_fair");
    let configs = [
        SignalConfig {
            id: Some(packet_signal.clone()),
            signal_type: Some("TradePacketAccumulatorImpulse".to_owned()),
            params: Map::from_iter([
                (
                    "instrument".to_owned(),
                    Value::String("KURU1.MONUSDC".to_owned()),
                ),
                (
                    "attr".to_owned(),
                    Value::String("signed_quantity".to_owned()),
                ),
            ]),
        },
        SignalConfig {
            id: Some(accumulator_signal.clone()),
            signal_type: Some("Accumulator".to_owned()),
            params: Map::from_iter([
                (
                    "input_signal".to_owned(),
                    Value::String(packet_signal.to_string()),
                ),
                (
                    "snap_signal".to_owned(),
                    Value::String(packet_signal.to_string()),
                ),
            ]),
        },
        SignalConfig {
            id: Some(fair_signal.clone()),
            signal_type: Some("Expression".to_owned()),
            params: Map::from_iter([
                ("expression".to_owned(), Value::String("s0+s1".to_owned())),
                (
                    "signals".to_owned(),
                    Value::Array(vec![
                        Value::String(accumulator_signal.to_string()),
                        Value::String(packet_signal.to_string()),
                    ]),
                ),
            ]),
        },
    ];
    let market_data = MarketDataEngine::from_signal_configs(
        &configs,
        vec![InstrumentId::from("KURU1.MONUSDC")],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut strategy = StrategyRuntime::new(flat_state(DrawdownParams::new(500.0, 1500.0)));
    strategy.add_actor(ActorSlot::new(
        Box::new(EopFairValueProbeActor::new("Actor:eop")),
        fair_signal.clone(),
        "KURU1.MONUSDC",
        0.01,
    ));
    let feed_indices = FeedIndices::new(&market_data, |_| true);
    let feeds_crossed = vec![false; market_data.feeds.len()];
    let mut engine = StrategyEngine {
        market_data,
        strategy,
        order_manager: OrderManager::new("Strategy:test"),
        prod_strategy_id: 0,
        pnl_mark_signals: BTreeMap::from([(
            InstrumentId::from("KURU1.MONUSDC"),
            fair_signal.clone(),
        )]),
        redemption_prices: BTreeMap::new(),
        resting_order_sync: crate::RestingOrderSync::Full,
        own_resting_order_instruments: Vec::new(),
        own_resting_orders_dirty: true,
        held_for_unseeded_feeds: false,
        feed_indices,
        feeds_crossed,
        crossed_feeds: BTreeSet::new(),
        feeds_seen_valid: false,
        feed_invalid_since_seen_valid: false,
        submit_reject_policy: None,
        cancel_recovery: Default::default(),
        rate_limit_backoff: Default::default(),
        last_deadline_ns: None,
        action_snapshots: None,
        valuation_batch: Default::default(),
        valuation_actor_count: 0,
        fair_values_scratch: BTreeMap::new(),
        intent_scratch: Vec::new(),
        #[cfg(feature = "profiling")]
        profile: StrategyEngineProfile::default(),
    };

    engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            1,
            "KURU1.MONUSDC",
            vec![FeedBookLevel::aggregate(99.0, 10.0)],
            vec![FeedBookLevel::aggregate(101.0, 10.0)],
        )))
        .unwrap();

    (engine, fair_signal)
}

#[test]
fn engine_routes_end_of_packet_actor_decisions_before_impulse_reset() {
    let (mut engine, fair_signal) = seeded_packet_probe();
    let cycle = engine
        .on_market_data_packet(MarketDataPacket::trade_update(
            "KURU1.MONUSDC",
            TradeUpdate::new(2, Side::Buy, 100.0, 3.0),
        ))
        .unwrap();

    assert_eq!(cycle.action_records.len(), 2);
    let first = &cycle.action_records[0];
    let tail = &cycle.action_records[1];
    assert_eq!(first.trigger_type, ActionTriggerType::MarketData);
    assert_eq!(tail.trigger_type, ActionTriggerType::EndOfPacket);
    assert_eq!(first.fair_value, 3.0);
    assert_eq!(tail.fair_value, 6.0);
    assert_eq!(tail.action_type, ActionType::Cancel);
    assert_eq!(tail.side, Side::Buy);

    let mut runner = StrategyRunner::new(
        seeded_packet_probe().0,
        RecordingExecutionVenue::new(),
        InMemoryPostTradeSink::new(),
    );
    let deferred = runner
        .on_market_data_packet(MarketDataPacket::trade_update(
            "KURU1.MONUSDC",
            TradeUpdate::new(2, Side::Buy, 100.0, 3.0),
        ))
        .unwrap();
    assert_eq!(deferred, cycle);
    assert_eq!(
        engine.market_data.signal_snapshot(&fair_signal),
        Some(SignalSnapshot {
            value: SignalValue::Number(3.0),
            is_valid: true,
        })
    );
}

#[test]
fn engine_warmup_updates_market_data_without_trading() {
    let config = quoter_config("Quoter:engine");
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    seed_feeds(&mut engine);

    for packet in [
        MarketDataPacket::book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 10_000.0),
        ),
        MarketDataPacket::book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Sell, 101.0, 0.0, 10_000.0),
        ),
        MarketDataPacket::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        ),
        MarketDataPacket::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        ),
    ] {
        let cycle = engine
            .on_market_data_packet_with_start_time(packet, 5)
            .unwrap();
        assert!(cycle.order_intents.is_empty());
        assert!(cycle.order_requests.is_empty());
        assert!(cycle.action_records.is_empty());
        assert!(cycle.metrics.is_none());
    }

    assert_eq!(
        engine
            .market_data
            .signal_snapshot(&SignalId::from("Midpoint:fair")),
        Some(SignalSnapshot {
            value: SignalValue::Number(100.0),
            is_valid: true,
        })
    );
    assert!(!engine.strategy.state.launch_fair_value_initialized);

    let quote_cycle = engine
        .on_market_data_packet_with_start_time(
            MarketDataPacket::book_update(
                "KURU1.MONUSDC",
                BookUpdate::new(5, Side::Buy, 99.0, 10_000.0, 10_000.0),
            ),
            5,
        )
        .unwrap();

    assert!(engine.strategy.state.launch_fair_value_initialized);
    assert_eq!(quote_cycle.order_requests.len(), 2);
    assert!(matches!(
        quote_cycle.order_requests[0],
        OrderRequest::Submit(_)
    ));
    assert!(matches!(
        quote_cycle.order_requests[1],
        OrderRequest::Submit(_)
    ));
}

#[test]
fn engine_time_clock_updates_clocked_valuation_and_trades_after_start() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:clocked",
              "type": "Quoter",
              "valuation": "EMA:clocked",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "REF.MONUSDC"
            },
            {
              "id": "TimeClock:1s",
              "type": "TimeClock",
              "interval_seconds": 1.0
            },
            {
              "id": "Constant:length",
              "type": "Constant",
              "value": 10
            },
            {
              "id": "EMA:clocked",
              "type": "EMA",
              "input": "Midpoint:fair",
              "clock": "TimeClock:1s",
              "length": "Constant:length"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "REF.MONUSDC"
            }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    seed_feeds(&mut engine);
    let start_ns = 1_000_000_000;

    for packet in [
        MarketDataPacket::book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 10_000.0),
        ),
        MarketDataPacket::book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Sell, 101.0, 0.0, 10_000.0),
        ),
        MarketDataPacket::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        ),
        MarketDataPacket::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        ),
    ] {
        let cycle = engine
            .on_market_data_packet_with_start_time(packet, start_ns)
            .unwrap();
        assert!(cycle.order_requests.is_empty());
        assert!(cycle.metrics.is_none());
    }
    assert!(
        !engine
            .market_data
            .signal_snapshot(&SignalId::from("EMA:clocked"))
            .unwrap()
            .is_valid
    );

    let clock_cycle = engine
        .on_time_clock_with_start_time(start_ns, &[1_000_000_000], start_ns)
        .unwrap();

    assert!(clock_cycle.metrics.is_some());
    assert_eq!(clock_cycle.order_requests.len(), 2);
    assert_eq!(
        engine
            .market_data
            .signal_snapshot(&SignalId::from("EMA:clocked")),
        Some(SignalSnapshot {
            value: SignalValue::Number(100.0),
            is_valid: true,
        })
    );
    assert_eq!(
        engine
            .market_data
            .signal_snapshot(&SignalId::from("TimeClock:1s")),
        Some(SignalSnapshot {
            value: SignalValue::Number(0.0),
            is_valid: true,
        })
    );
}

#[test]
fn engine_applies_order_events_to_execution_and_strategy_state() {
    let config = quoter_config("Quoter:engine");
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:engine"),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    seed_feeds(&mut engine);

    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    // Complete the reference book last so the first quotes see both traded sides.
    let quote_cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();

    let (buy_order_id, buy_price) = match &quote_cycle.order_requests[0] {
        OrderRequest::Submit(request) => {
            assert_eq!(request.order_type, OrderType::Limit);
            assert_eq!(request.time_in_force, TimeInForce::Gtc);
            (request.internal_order_id.clone(), request.price)
        }
        OrderRequest::Replace(_) => panic!("expected submit request"),
        OrderRequest::Cancel(_) => panic!("expected submit request"),
    };
    assert_eq!(
        buy_order_id,
        InternalOrderId::from("Strategy:engine|Quoter:engine|buy|1")
    );

    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 6,
            internal_order_id: buy_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-buy-1"),
            transaction_hash: None,
        })
        .unwrap();
    let fill_cycle = engine
        .on_order_event(OrderEvent::Filled {
            timestamp: 7,
            internal_order_id: buy_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Buy,
            price: buy_price,
            quantity: 100.0,
            fee_quote: 0.10,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    assert!(matches!(
        fill_cycle.applied_order_event,
        Some(OrderEvent::Filled { .. })
    ));
    assert!(fill_cycle.order_intents.is_empty());
    assert!(fill_cycle.order_requests.is_empty());
    let fill_record = fill_cycle.fill_record.unwrap();
    assert_eq!(fill_record.actor_type, "Quoter");
    assert_eq!(fill_record.fill_id, "fill-1");
    assert_eq!(fill_record.transaction_hash, None);
    assert_eq!(fill_record.remaining_quantity, 900.0);
    assert_close(
        fill_record.fill_edge_bps.unwrap(),
        (100.5 / buy_price - 1.0) * 10_000.0,
    );
    assert_eq!(
        engine
            .strategy
            .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        100.0
    );
    assert_close(engine.strategy.state.quote_pnl, -(buy_price * 100.0 + 0.10));
    assert_close(
        fill_cycle.metrics.unwrap().pnl,
        100.0 * (100.5 - buy_price) - 0.10,
    );

    let duplicate_fill_cycle = engine
        .on_order_event(OrderEvent::Filled {
            timestamp: 8,
            internal_order_id: buy_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Buy,
            price: buy_price,
            quantity: 100.0,
            fee_quote: 0.10,
            transaction_hash: None,
            left_book: false,
        })
        .unwrap();

    assert!(duplicate_fill_cycle.applied_order_event.is_none());
    assert!(duplicate_fill_cycle.order_intents.is_empty());
    assert!(duplicate_fill_cycle.order_requests.is_empty());
    assert!(duplicate_fill_cycle.fill_record.is_none());
    assert_eq!(
        engine
            .strategy
            .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        100.0
    );
    assert_close(engine.strategy.state.quote_pnl, -(buy_price * 100.0 + 0.10));

    let stale_cancel_reject_cycle = engine
        .on_order_event(OrderEvent::CancelRejected {
            timestamp: 9,
            internal_order_id: buy_order_id.clone(),
            reason: RejectReason::OrderAlreadyFilled,
            transaction_hash: Some("0xcancel".to_owned()),
        })
        .unwrap();

    assert!(stale_cancel_reject_cycle.applied_order_event.is_none());
    assert!(matches!(
        stale_cancel_reject_cycle.response_order_event,
        Some(OrderEvent::CancelRejected { .. })
    ));
    assert!(stale_cancel_reject_cycle.order_intents.is_empty());
    assert!(stale_cancel_reject_cycle.order_requests.is_empty());

    // The venue cancels the trade: position, cash and fee go back, once.
    for applied in [true, false] {
        let cycle = engine
            .on_order_event(OrderEvent::FillReversed {
                timestamp: 9,
                internal_order_id: buy_order_id.clone(),
                fill_id: "fill-1".to_owned(),
                side: Side::Buy,
                price: buy_price,
                quantity: 100.0,
                fee_quote: 0.10,
            })
            .unwrap();
        assert_eq!(cycle.applied_order_event.is_some(), applied);
        assert!(cycle.fill_record.is_none());
        assert_close(cycle.metrics.unwrap().pnl, 0.0);
        assert_close(engine.strategy.state.quote_pnl, 0.0);
        assert_eq!(
            engine
                .strategy
                .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
            0.0
        );
    }
}

#[test]
fn runner_dispatches_requests_and_writes_post_trade_records() {
    let engine = runner_engine();
    let mut runner = StrategyRunner::new(
        engine,
        RecordingExecutionVenue::new(),
        InMemoryPostTradeSink::new(),
    );
    seed_feeds(&mut runner.engine);

    runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    runner
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    runner
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    // Complete the reference book last so the first quotes see both traded sides.
    let quote_cycle = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();

    assert_eq!(quote_cycle.order_requests.len(), 2);
    assert_eq!(runner.venue.requests().len(), 2);
    assert_eq!(runner.post_trade_sink.records().len(), 2);
    assert!(matches!(
        runner.post_trade_sink.records()[0],
        PostTradeRecord::Action(_)
    ));

    let buy_request = match &runner.venue.requests()[0] {
        OrderRequest::Submit(request) => request.clone(),
        OrderRequest::Replace(_) => panic!("expected submit request"),
        OrderRequest::Cancel(_) => panic!("expected submit request"),
    };
    runner.venue.push_event(OrderEvent::Accepted {
        timestamp: 6,
        internal_order_id: buy_request.internal_order_id.clone(),
        venue_order_id: VenueOrderId::from("venue-buy-1"),
        transaction_hash: None,
    });
    runner.venue.push_event(OrderEvent::Filled {
        timestamp: 7,
        internal_order_id: buy_request.internal_order_id,
        fill_id: "fill-1".to_owned(),
        liquidity: FillLiquidity::Unknown,
        side: Side::Buy,
        price: buy_request.price,
        quantity: 100.0,
        fee_quote: 0.10,
        transaction_hash: None,
        left_book: false,
    });

    let cycles = runner.poll_venue().unwrap();

    assert_eq!(cycles.len(), 2);
    assert!(cycles[0].fill_record.is_none());
    assert!(cycles[1].fill_record.is_some());
    assert_eq!(runner.post_trade_sink.records().len(), 3);
    assert!(matches!(
        runner.post_trade_sink.records()[2],
        PostTradeRecord::Fill(_)
    ));
    assert_eq!(
        runner
            .engine
            .strategy
            .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        100.0
    );
}

#[test]
fn runner_shutdown_cancels_open_orders_and_records_shutdown_actions() {
    let mut runner = runner_with_two_pending_quotes(
        RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:runner"),
    );

    let submit_requests = runner
        .venue
        .requests()
        .iter()
        .map(|request| match request {
            OrderRequest::Submit(request) => request.clone(),
            _ => panic!("expected submit request"),
        })
        .collect::<Vec<_>>();
    for (index, request) in submit_requests.iter().enumerate() {
        runner.venue.push_event(OrderEvent::Accepted {
            timestamp: 6 + index as u64,
            internal_order_id: request.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        });
    }
    runner.poll_venue().unwrap();

    let shutdown_cycle = runner.request_shutdown_cancels(10).unwrap();

    assert_eq!(runner.engine.strategy.state.mode, StrategyMode::Stopped);
    assert!(
        runner
            .engine
            .take_mode_changes()
            .iter()
            .any(|change| change.to == StrategyMode::Stopped
                && change.reason == "shutdown requested")
    );
    assert_eq!(shutdown_cycle.order_requests.len(), 2);
    assert!(
        shutdown_cycle
            .order_requests
            .iter()
            .all(|request| matches!(request, OrderRequest::Cancel(_)))
    );
    assert_eq!(shutdown_cycle.action_records.len(), 2);
    assert!(shutdown_cycle.action_records.iter().all(|record| {
        record.action_type == ActionType::Cancel
            && record.trigger_type == ActionTriggerType::Shutdown
    }));
    assert_eq!(runner.venue.requests().len(), 4);
    assert_eq!(runner.post_trade_sink.records().len(), 4);
}

#[test]
fn stopped_runner_cancels_late_accepted_venue_order_id_submit() {
    let mut runner = runner_with_two_pending_quotes(
        RuntimeBuildOptions::new(0.01)
            .with_strategy_id("Strategy:runner")
            .with_cancel_identifier_for_instrument(
                "KURU1.MONUSDC",
                CancelOrderIdentifier::VenueOrderId,
            ),
    );
    let submit_request = match &runner.venue.requests()[0] {
        OrderRequest::Submit(request) => request.clone(),
        _ => panic!("expected submit request"),
    };

    let shutdown_cycle = runner.request_shutdown_cancels(6).unwrap();
    assert_eq!(runner.engine.strategy.state.mode, StrategyMode::Stopped);
    assert!(shutdown_cycle.order_requests.is_empty());
    assert_eq!(runner.venue.requests().len(), 2);

    runner.venue.push_event(OrderEvent::Accepted {
        timestamp: 7,
        internal_order_id: submit_request.internal_order_id,
        venue_order_id: VenueOrderId::from("late-venue-order"),
        transaction_hash: None,
    });
    let cycles = runner.poll_venue().unwrap();

    assert_eq!(cycles.len(), 1);
    assert_eq!(cycles[0].order_requests.len(), 1);
    let cancel_request = match &cycles[0].order_requests[0] {
        OrderRequest::Cancel(request) => request,
        _ => panic!("expected cancel request"),
    };
    assert_eq!(
        cancel_request.venue_order_id,
        Some(VenueOrderId::from("late-venue-order"))
    );
    assert_eq!(cycles[0].action_records.len(), 1);
    assert_eq!(cycles[0].action_records[0].action_type, ActionType::Cancel);
    assert_eq!(
        cycles[0].action_records[0].trigger_type,
        ActionTriggerType::Accepted
    );
    assert_eq!(runner.venue.requests().len(), 3);
}

/// A batch run's strategies share one book map, and it holds only the
/// instruments their Actors quote, so a crossed reference feed has no book in
/// it. The crossed-book hold still has to fire, which it does because the
/// shared cycle asks the shared engine's feeds rather than the map.
#[test]
fn a_shared_cycle_holds_for_a_crossed_feed_the_shared_books_omit() {
    let config = quoter_with_reference_feed_config("");
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:shared");
    let registry = SignalRegistry::with_builtins();
    let mut engine = StrategyEngine::from_config(&config, &options, &registry).unwrap();
    // The engine a batch run shares with its other strategies, which is the one
    // applying the updates; each strategy's own engine stays unseeded. Another
    // strategy's feed, built first and never seeded, puts this strategy's
    // feeds at other indices there than in its own engine, and does not hold
    // this strategy back.
    let mut shared = MarketDataEngine::from_signal_configs(
        &config.signals,
        ["OTHER.MONUSDC", "REF.MONUSDC", "KURU1.MONUSDC"].map(InstrumentId::from),
        &registry,
    )
    .unwrap();
    assert_ne!(
        shared.feeds.index_of(&InstrumentId::from("KURU1.MONUSDC")),
        engine
            .market_data
            .feeds
            .index_of(&InstrumentId::from("KURU1.MONUSDC"))
    );
    for instrument in ["KURU1.MONUSDC", "REF.MONUSDC"] {
        shared.on_book_snapshot(BookSnapshot::new(
            1,
            instrument,
            [FeedBookLevel::aggregate(99.0, 10_000.0)],
            [FeedBookLevel::aggregate(101.0, 10_000.0)],
        ));
    }
    let shared_cycle = |engine: &mut StrategyEngine, timestamp, shared: &MarketDataEngine| {
        let fair_values = shared.signal_snapshots_for(engine.fair_value_signal_ids());
        let books = shared.aggregate_books_for(engine.actor_instruments());
        assert_eq!(
            books.keys().collect::<Vec<_>>(),
            vec![&InstrumentId::from("KURU1.MONUSDC")],
            "the shared map holds a book only for the instrument the Quoter quotes"
        );
        engine
            .on_shared_market_data_cycle(
                timestamp,
                0,
                &[],
                &fair_values,
                &books,
                SharedFeeds::for_batch(shared),
            )
            .unwrap()
    };

    let quotes = shared_cycle(&mut engine, 2, &shared);
    assert_eq!(quotes.order_requests.len(), 2, "the Quoter is quoting");
    assert!(engine.crossed_feeds().is_empty());

    // A snapshot whose bid sits above its ask crosses the reference feed, which
    // no Actor quotes and which therefore has no book in the shared map.
    shared.on_book_snapshot(BookSnapshot::new(
        3,
        "REF.MONUSDC",
        [FeedBookLevel::aggregate(101.5, 10_000.0)],
        [FeedBookLevel::aggregate(101.0, 10_000.0)],
    ));

    let crossed = shared_cycle(&mut engine, 4, &shared);

    assert_eq!(
        engine
            .crossed_feeds()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        ["REF.MONUSDC"]
    );
    assert!(
        crossed
            .order_requests
            .iter()
            .all(|request| matches!(request, OrderRequest::Cancel(_))),
        "the crossed feed cancels rather than requotes, got {:?}",
        crossed.order_requests
    );
    assert_eq!(crossed.order_requests.len(), 2);

    // It counts as missing from the first cycle that saw it crossed.
    shared_cycle(&mut engine, 5, &shared);
    assert_eq!(
        engine.missing_books_since(),
        BTreeMap::from([(InstrumentId::from("REF.MONUSDC"), 4)])
    );

    // Return to the all-valid fast path. It must clear the prior crossing,
    // including when another strategy's previously invalid feed recovers.
    for instrument in ["REF.MONUSDC", "OTHER.MONUSDC"] {
        shared.on_book_snapshot(BookSnapshot::new(
            5,
            instrument,
            [FeedBookLevel::aggregate(99.0, 10_000.0)],
            [FeedBookLevel::aggregate(101.0, 10_000.0)],
        ));
    }
    shared_cycle(&mut engine, 6, &shared);
    assert!(engine.crossed_feeds().is_empty());
    assert!(engine.missing_books_since().is_empty());
}

#[test]
fn batch_validity_does_not_approve_a_missing_reference_feed() {
    let config = quoter_with_reference_feed_config("");
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:shared");
    let registry = SignalRegistry::with_builtins();
    let mut engine = StrategyEngine::from_config(&config, &options, &registry).unwrap();
    let mut shared = MarketDataEngine::from_signal_configs(
        &[],
        [InstrumentId::from("KURU1.MONUSDC")],
        &registry,
    )
    .unwrap();
    shared.on_book_snapshot(BookSnapshot::new(
        1,
        "KURU1.MONUSDC",
        [FeedBookLevel::aggregate(99.0, 10_000.0)],
        [FeedBookLevel::aggregate(101.0, 10_000.0)],
    ));
    let books = shared.aggregate_books();
    engine
        .on_shared_time_clock_cycle(
            2,
            0,
            &[],
            &BTreeMap::new(),
            &books,
            SharedFeeds::for_batch(&shared),
        )
        .unwrap();
    assert!(engine.held_for_unseeded_feeds);
}

/// [`quoter_with_reference_feed_config`] with the traded feed's settings
/// saying whether the strategy needs its book.
fn quoter_config_requiring_traded_book(requires_book: bool) -> StrategyConfig {
    let mut config = quoter_with_reference_feed_config("");
    config.feed_settings.insert(
        InstrumentId::from("KURU1.MONUSDC"),
        FeedSettings {
            requires_book,
            ..FeedSettings::default()
        },
    );
    config
}

/// A runner whose Quoter has a bid and an ask resting, on a traded feed
/// whose book the strategy needs or not. Both feeds hold a two-sided book
/// before the Quoter first runs, so it quotes the same way either way.
fn runner_with_two_resting_quotes(
    requires_book: bool,
) -> (
    StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink>,
    Vec<InternalOrderId>,
) {
    let options = RuntimeBuildOptions::new(0.01)
        .with_strategy_id("Strategy:runner")
        .with_cancel_identifier_for_instrument(
            "KURU1.MONUSDC",
            CancelOrderIdentifier::VenueOrderId,
        );
    let engine = StrategyEngine::from_config(
        &quoter_config_requiring_traded_book(requires_book),
        &options,
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut runner = StrategyRunner::new(
        engine,
        RecordingExecutionVenue::new(),
        InMemoryPostTradeSink::new(),
    );
    for instrument in ["KURU1.MONUSDC", "REF.MONUSDC"] {
        runner
            .engine
            .market_data
            .on_book_snapshot(BookSnapshot::new(
                0,
                instrument,
                [FeedBookLevel::aggregate(99.0, 10_000.0)],
                [FeedBookLevel::aggregate(101.0, 10_000.0)],
            ));
    }
    let quote_cycle = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert_eq!(quote_cycle.order_requests.len(), 2);
    let quotes = runner
        .venue
        .requests()
        .iter()
        .map(|request| request.internal_order_id().clone())
        .collect::<Vec<_>>();
    for (index, id) in quotes.iter().enumerate() {
        runner.venue.push_event(OrderEvent::Accepted {
            timestamp: 6,
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        });
    }
    runner.poll_venue().unwrap();
    (runner, quotes)
}

/// A runner whose Quoter is on a traded feed whose book the strategy needs
/// or not, with the reference feed seeded and nothing yet on the traded one.
fn runner_with_reference_book(
    requires_book: bool,
) -> StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink> {
    let config = quoter_config_requiring_traded_book(requires_book);
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:runner");
    let engine =
        StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins()).unwrap();
    let mut runner = StrategyRunner::new(
        engine,
        RecordingExecutionVenue::new(),
        InMemoryPostTradeSink::new(),
    );
    runner
        .engine
        .market_data
        .on_book_snapshot(BookSnapshot::new(
            1,
            "REF.MONUSDC",
            [FeedBookLevel::aggregate(99.0, 10_000.0)],
            [FeedBookLevel::aggregate(101.0, 10_000.0)],
        ));
    runner
}

/// The Quoter's submits in `requests`.
fn submits(requests: &[OrderRequest]) -> usize {
    (requests.iter())
        .filter(|request| matches!(request, OrderRequest::Submit(_)))
        .count()
}

/// An Actor quoting a book whose settings say `requires_book: false` waits
/// for that book's first frame, without holding the strategy. A snapshot
/// with no levels, which is how the book looks before a sole maker's first
/// quote, is enough for it to quote, where a book the strategy needs stays
/// unseeded and holds every Actor.
#[test]
fn an_actor_waits_for_the_first_frame_of_a_book_the_strategy_does_not_need() {
    let traded = InstrumentId::from("KURU1.MONUSDC");
    for requires_book in [true, false] {
        let mut runner = runner_with_reference_book(requires_book);

        let unseen = runner
            .on_book_update(
                "REF.MONUSDC",
                BookUpdate::new(2, Side::Buy, 100.0, 0.0, 10_000.0),
            )
            .unwrap();

        if requires_book {
            assert!(!runner.engine.feeds_valid());
            assert_eq!(runner.engine.unseeded_feeds(), [&traded]);
        } else {
            assert!(runner.engine.feeds_valid());
            assert!(runner.engine.unseeded_feeds().is_empty());
        }
        assert!(
            unseen.order_requests.is_empty(),
            "no frame of the traded book yet"
        );

        // The first frame must wake the Actor even if the reference stays quiet.
        let seen_empty = runner
            .engine
            .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
                3,
                "KURU1.MONUSDC",
                Vec::<FeedBookLevel>::new(),
                Vec::<FeedBookLevel>::new(),
            )))
            .unwrap();

        if requires_book {
            assert!(!runner.engine.feeds_valid());
            assert_eq!(runner.engine.unseeded_feeds(), [&traded]);
            assert!(seen_empty.order_requests.is_empty(), "still unseeded");
        } else {
            assert!(runner.engine.feeds_valid());
            assert_eq!(
                submits(&seen_empty.order_requests),
                2,
                "the Quoter quotes the empty book, got {:?}",
                seen_empty.order_requests
            );
        }
    }
}

/// An application that builds the engine from a config with no Actors and
/// adds its own afterwards gets the same: the Actor waits for its book's
/// first frame, then quotes it empty. Nothing about a book the strategy does
/// not need is read from the Actors when the engine is built.
#[test]
fn an_actor_added_after_the_engine_is_built_quotes_an_empty_book_not_needed() {
    let config = quoter_config_requiring_traded_book(false);
    let mut bare = config.clone();
    bare.actors.clear();
    bare.pnl_mark_signal = Some(monte_config::PnlMarkSignalConfig::single("Midpoint:fair"));
    let options = RuntimeBuildOptions::new(0.01)
        .with_strategy_id("Strategy:runner")
        .with_starting_position("KURU1.MONUSDC", 0.0);
    let mut engine =
        StrategyEngine::from_config(&bare, &options, &SignalRegistry::with_builtins()).unwrap();
    let mut with_actors = StrategyRuntime::from_config(&config, &options).unwrap();
    with_actors.state = engine.strategy.state.clone();
    engine.strategy = with_actors;
    let mut runner = StrategyRunner::new(
        engine,
        RecordingExecutionVenue::new(),
        InMemoryPostTradeSink::new(),
    );
    runner
        .engine
        .market_data
        .on_book_snapshot(BookSnapshot::new(
            1,
            "REF.MONUSDC",
            [FeedBookLevel::aggregate(99.0, 10_000.0)],
            [FeedBookLevel::aggregate(101.0, 10_000.0)],
        ));

    let unseen = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert!(
        unseen.order_requests.is_empty(),
        "no frame of the traded book yet"
    );

    runner
        .engine
        .market_data
        .on_book_snapshot(BookSnapshot::new(
            3,
            "KURU1.MONUSDC",
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ));
    let seen_empty = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(4, Side::Sell, 100.5, 0.0, 10_000.0),
        )
        .unwrap();
    assert_eq!(
        submits(&seen_empty.order_requests),
        2,
        "the Quoter quotes the empty book, got {:?}",
        seen_empty.order_requests
    );
}

/// In a batch run the shared book map holds no book with no levels, and the
/// shared engine applies the updates. An Actor quoting a book its strategy
/// does not need still quotes it empty once the shared engine shows a frame
/// of it, and still waits before.
#[test]
fn a_shared_cycle_quotes_an_empty_book_the_strategy_does_not_need() {
    let config = quoter_config_requiring_traded_book(false);
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:shared");
    let registry = SignalRegistry::with_builtins();
    let mut engine = StrategyEngine::from_config(&config, &options, &registry).unwrap();
    let mut shared = MarketDataEngine::from_signal_configs(
        &config.signals,
        ["OTHER.MONUSDC", "REF.MONUSDC", "KURU1.MONUSDC"].map(InstrumentId::from),
        &registry,
    )
    .unwrap();
    shared.on_book_snapshot(BookSnapshot::new(
        1,
        "REF.MONUSDC",
        [FeedBookLevel::aggregate(99.0, 10_000.0)],
        [FeedBookLevel::aggregate(101.0, 10_000.0)],
    ));
    let shared_cycle = |engine: &mut StrategyEngine,
                        timestamp,
                        notifications: &[SignalNotification],
                        shared: &MarketDataEngine| {
        let fair_values = shared.signal_snapshots_for(engine.fair_value_signal_ids());
        let books = shared.aggregate_books_for(engine.actor_instruments());
        assert!(books.is_empty(), "the traded book has no levels");
        engine
            .on_shared_market_data_cycle(
                timestamp,
                0,
                notifications,
                &fair_values,
                &books,
                SharedFeeds::for_batch(shared),
            )
            .unwrap()
    };

    let unseen = shared_cycle(&mut engine, 2, &[], &shared);
    assert!(
        unseen.order_requests.is_empty(),
        "no frame of the traded book yet"
    );

    shared.on_book_snapshot(BookSnapshot::new(
        3,
        "KURU1.MONUSDC",
        Vec::<FeedBookLevel>::new(),
        Vec::<FeedBookLevel>::new(),
    ));
    let seen_empty = shared_cycle(&mut engine, 3, &[], &shared);

    assert_eq!(
        submits(&seen_empty.order_requests),
        2,
        "the Quoter quotes the empty book, got {:?}",
        seen_empty.order_requests
    );

    // A fill, applied against the same shared map, reaches the Quoter, which
    // requotes the empty book.
    let quotes = (seen_empty.order_requests.iter())
        .filter_map(|request| match request {
            OrderRequest::Submit(submit) => Some(submit.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let bid = quotes.iter().find(|quote| quote.side == Side::Buy).unwrap();
    let mut events = (quotes.iter().enumerate())
        .map(|(index, quote)| OrderEvent::Accepted {
            timestamp: 5,
            internal_order_id: quote.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        })
        .collect::<Vec<_>>();
    events.push(OrderEvent::Filled {
        timestamp: 6,
        internal_order_id: bid.internal_order_id.clone(),
        fill_id: "fill-1".to_owned(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: bid.price,
        quantity: bid.quantity,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: true,
    });
    let fair_values = shared.signal_snapshots_for(engine.fair_value_signal_ids());
    let books = shared.aggregate_books_for(engine.actor_instruments());
    let cycles = engine
        .on_order_events_with_context(events, &fair_values, &books)
        .unwrap();
    let after_fill = &cycles.last().unwrap().order_requests;
    assert!(
        submits(after_fill) >= 1,
        "the Quoter saw the fill and requoted, got {after_fill:?}"
    );
}

/// A reference book whose settings say `requires_book: false`, which no
/// Actor quotes, holds nothing back even before it shows any book: the
/// strategy's Signals fall back from it.
#[test]
fn a_reference_book_the_strategy_does_not_need_is_not_waited_for() {
    let reference = InstrumentId::from("REF.MONUSDC");
    for requires_book in [true, false] {
        let mut config = quoter_with_reference_feed_config("");
        config.feed_settings.insert(
            reference.clone(),
            FeedSettings {
                requires_book,
                ..FeedSettings::default()
            },
        );
        let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:runner");
        let mut engine =
            StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins())
                .unwrap();
        engine.market_data.on_book_snapshot(BookSnapshot::new(
            1,
            "KURU1.MONUSDC",
            [FeedBookLevel::aggregate(99.0, 10_000.0)],
            [FeedBookLevel::aggregate(101.0, 10_000.0)],
        ));

        assert_eq!(engine.feeds_valid(), !requires_book);
        let unseeded = engine.unseeded_feeds();
        if requires_book {
            assert_eq!(unseeded, [&reference]);
        } else {
            assert!(unseeded.is_empty(), "{unseeded:?}");
        }
    }
}

/// A crossed book on a feed whose settings say `requires_book: false` neither
/// holds the Actors nor cancels: the quotes stay, and the feed is not listed
/// as crossed.
#[test]
fn a_crossed_book_the_strategy_does_not_need_cancels_nothing() {
    let (mut runner, _quotes) = runner_with_two_resting_quotes(false);

    let crossed = runner
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(7, Side::Buy, 101.5, 0.0, 10_000.0),
        )
        .unwrap();

    assert!(runner.engine.feeds_valid());
    assert!(runner.engine.crossed_feeds().is_empty());
    assert!(
        !(crossed.order_requests.iter()).any(|request| matches!(request, OrderRequest::Cancel(_))),
        "nothing is cancelled for the crossing, got {:?}",
        crossed.order_requests
    );
}

/// A feed whose book the strategy does not need still holds it while stale
/// or gapped: those say the feed itself stopped or lost messages, which the
/// live runtime cancels open orders for and holds through until the feed
/// recovers.
#[test]
fn a_stale_or_gapped_feed_holds_the_strategy_though_its_book_is_not_needed() {
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    for gapped in [false, true] {
        let (mut runner, _quotes) = runner_with_two_resting_quotes(false);
        let market_data = &mut runner.engine.market_data;
        if gapped {
            assert!(market_data.set_feed_gapped(&instrument, true));
        } else {
            assert!(market_data.set_feed_stale(&instrument, true));
        }

        let moved = runner
            .on_book_update(
                "REF.MONUSDC",
                BookUpdate::new(7, Side::Buy, 100.5, 0.0, 10_000.0),
            )
            .unwrap();

        assert!(!runner.engine.feeds_valid());
        assert_eq!(runner.engine.unseeded_feeds(), [&instrument]);
        assert!(
            moved.order_requests.is_empty(),
            "no Actor runs while the feed is held, got {:?}",
            moved.order_requests
        );
    }
}

/// Every feed goes silent, so no cycle runs during the hold. The first update
/// back moves neither a best price nor a Signal, and still restores the quotes
/// the hold canceled.
#[test]
fn an_update_that_moves_nothing_restores_quotes_after_every_feed_was_held() {
    let (mut runner, quotes) = runner_with_two_resting_quotes(true);
    let feeds = ["KURU1.MONUSDC", "REF.MONUSDC"].map(InstrumentId::from);
    for feed in &feeds {
        assert!(runner.engine.market_data.set_feed_stale(feed, true));
    }
    let held = runner
        .cancel_all_for_invalid_feed(7, ActionTriggerType::StaleFeed)
        .unwrap();
    assert_eq!(held.order_requests.len(), 2);
    for id in &quotes {
        runner.venue.push_event(OrderEvent::CancelAccepted {
            timestamp: 8,
            internal_order_id: id.clone(),
            transaction_hash: None,
        });
    }
    runner.poll_venue().unwrap();
    assert!(!runner.engine.order_manager.has_open_orders());

    for feed in &feeds {
        assert!(runner.engine.market_data.set_feed_stale(feed, false));
    }
    let back = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(9, Side::Buy, 90.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert_eq!(submits(&back.order_requests), 2);
}

/// A fill still reaches its Actor while a book the strategy does not need
/// (`requires_book: false`) has been emptied, so the Actor requotes; were
/// the book needed, emptying it would cancel every order, and the fill
/// would send nothing.
#[test]
fn a_fill_reaches_its_actor_while_a_book_the_strategy_does_not_need_is_empty() {
    for requires_book in [true, false] {
        let (mut runner, quotes) = runner_with_two_resting_quotes(requires_book);
        // A snapshot with no levels unseeds the traded feed; the next cycle
        // sees it invalid.
        runner
            .engine
            .market_data
            .on_book_snapshot(BookSnapshot::new(
                7,
                "KURU1.MONUSDC",
                Vec::<FeedBookLevel>::new(),
                Vec::<FeedBookLevel>::new(),
            ));
        let emptied = runner
            .on_book_update(
                "REF.MONUSDC",
                BookUpdate::new(8, Side::Buy, 100.0, 10_000.0, 20_000.0),
            )
            .unwrap();
        assert_eq!(runner.engine.feeds_valid(), !requires_book);
        assert_eq!(
            (emptied.order_requests.iter())
                .filter(|request| matches!(request, OrderRequest::Cancel(_)))
                .count(),
            if requires_book { 2 } else { 0 },
            "emptying a book cancels both quotes only if it is needed, got {:?}",
            emptied.order_requests
        );
        let bid = runner
            .venue
            .requests()
            .iter()
            .find_map(|request| match request {
                OrderRequest::Submit(submit) if submit.side == Side::Buy => Some(submit.clone()),
                _ => None,
            })
            .unwrap();
        assert!(quotes.contains(&bid.internal_order_id));
        let sent_before = runner.venue.requests().len();

        runner.venue.push_event(OrderEvent::Filled {
            timestamp: 9,
            internal_order_id: bid.internal_order_id.clone(),
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: bid.price,
            quantity: bid.quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: true,
        });
        runner.poll_venue().unwrap();

        let after_fill = &runner.venue.requests()[sent_before..];
        let submits = (after_fill.iter())
            .filter(|request| matches!(request, OrderRequest::Submit(_)))
            .count();
        let cancels = (after_fill.iter())
            .filter(|request| matches!(request, OrderRequest::Cancel(_)))
            .count();
        if requires_book {
            assert_eq!(
                (submits, cancels),
                (0, 0),
                "both quotes were already cancelled, got {after_fill:?}"
            );
        } else {
            assert!(
                submits >= 1,
                "the Quoter saw the fill and requoted, got {after_fill:?}"
            );
        }
    }
}

/// A failed batch leaves the quotes live. Retry until sent, then wait for the acks.
#[test]
fn a_refused_cancel_for_an_unusable_book_is_sent_again_on_the_next_cycle() {
    for crossed in [false, true] {
        let (runner, quotes) = runner_with_two_resting_quotes(true);
        let mut runner = StrategyRunner::new(
            runner.engine,
            RefusingVenue {
                inner: runner.venue,
                refuse: true,
            },
            runner.post_trade_sink,
        );
        let (bids, asks) = if crossed {
            (
                vec![FeedBookLevel::aggregate(102.0, 10_000.0)],
                vec![FeedBookLevel::aggregate(101.0, 10_000.0)],
            )
        } else {
            (Vec::new(), Vec::new())
        };
        runner
            .engine
            .market_data
            .on_book_snapshot(BookSnapshot::new(7, "KURU1.MONUSDC", bids, asks));
        let reference =
            |timestamp| BookUpdate::new(timestamp, Side::Buy, 100.0, 10_000.0, 20_000.0);
        assert!(
            runner.on_book_update("REF.MONUSDC", reference(8)).is_err(),
            "crossed {crossed}: the venue refused the cancels"
        );
        assert!(!runner.engine.feeds_valid());

        runner.venue.refuse = false;
        let sent_before = runner.venue.inner.requests().len();
        runner.on_book_update("REF.MONUSDC", reference(9)).unwrap();
        runner.on_book_update("REF.MONUSDC", reference(10)).unwrap();
        let cancelled: Vec<_> = (runner.venue.inner.requests()[sent_before..].iter())
            .filter(|request| matches!(request, OrderRequest::Cancel(_)))
            .map(|request| request.internal_order_id().clone())
            .collect();
        assert_eq!(
            cancelled, quotes,
            "crossed {crossed}: the next cycle cancels both quotes once, and the one after sends nothing"
        );
    }
}

struct RefusingVenue {
    inner: RecordingExecutionVenue,
    refuse: bool,
}

impl ExecutionVenue for RefusingVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.inner.submit(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.inner.cancel(request)
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.inner.replace(request)
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.inner.poll()
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        if self.refuse {
            return Err(BatchSendError {
                error: ExecutionError::new("the command queue is full"),
                sent_internal_order_ids: Vec::new(),
            });
        }
        self.inner.send_batch(requests)
    }
}

/// A crossed book stops the strategy: the quotes cannot be cancelled before
/// their acks, so each is cancelled as its ack arrives rather than quoted
/// against, until the book uncrosses.
#[test]
fn a_crossed_book_cancels_each_quote_as_it_is_acknowledged() {
    let mut runner = runner_with_two_pending_quotes(
        RuntimeBuildOptions::new(0.01)
            .with_strategy_id("Strategy:runner")
            .with_cancel_identifier_for_instrument(
                "KURU1.MONUSDC",
                CancelOrderIdentifier::VenueOrderId,
            ),
    );
    let submits = runner
        .venue
        .requests()
        .iter()
        .map(|request| request.internal_order_id().clone())
        .collect::<Vec<_>>();

    // A bid above the 101 ask crosses the traded book.
    let crossed = runner
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(6, Side::Buy, 101.5, 0.0, 10_000.0),
        )
        .unwrap();
    assert!(
        crossed.order_requests.is_empty(),
        "pending quotes cannot be cancelled yet"
    );
    assert!(!runner.engine.feeds_valid());
    assert_eq!(
        runner
            .engine
            .crossed_feeds()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        ["KURU1.MONUSDC"]
    );

    for (index, id) in submits.iter().enumerate() {
        runner.venue.push_event(OrderEvent::Accepted {
            timestamp: 7,
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        });
    }
    let cancels = runner
        .poll_venue()
        .unwrap()
        .into_iter()
        .flat_map(|cycle| cycle.order_requests)
        .map(|request| match request {
            OrderRequest::Cancel(cancel) => cancel.internal_order_id,
            other => panic!("expected only cancels while crossed, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(cancels, submits);

    // Uncrossing releases the hold and the strategy quotes again.
    runner
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(8, Side::Buy, 101.5, 10_000.0, 0.0),
        )
        .unwrap();
    for id in &submits {
        runner.venue.push_event(OrderEvent::CancelAccepted {
            timestamp: 9,
            internal_order_id: id.clone(),
            transaction_hash: None,
        });
    }
    runner.poll_venue().unwrap();
    let requote = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(10, Side::Buy, 100.1, 100.0, 10_000.0),
        )
        .unwrap();
    assert!(runner.engine.feeds_valid());
    assert!(
        requote
            .order_requests
            .iter()
            .any(|request| matches!(request, OrderRequest::Submit(_)))
    );
}

/// The same crash end to end: a Quoter in `modify` mode reprices both quotes,
/// the strategy shuts down while the modifies are in flight, and then the
/// venue confirms them. Nothing can be canceled until the new orders are
/// acknowledged, and then they are.
#[test]
fn shutdown_during_modifies_cancels_the_new_orders_once_acknowledged() {
    // KURU2 takes a post-only modify Quoter and cancels by an ID only the ack
    // provides.
    let mut runner = runner_with_quotes_on(
        "KURU2.MONUSDC",
        RuntimeBuildOptions::new(0.01)
            .with_strategy_id("Strategy:runner")
            .with_cancel_identifier_for_instrument(
                "KURU2.MONUSDC",
                CancelOrderIdentifier::VenueOrderId,
            ),
        r#""price_change_mode": "modify", "post_only": true,"#,
    );
    let parents = runner
        .venue
        .requests()
        .iter()
        .map(|request| request.internal_order_id().clone())
        .collect::<Vec<_>>();
    for (index, parent) in parents.iter().enumerate() {
        runner.venue.push_event(OrderEvent::Accepted {
            timestamp: 6,
            internal_order_id: parent.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        });
    }
    runner.poll_venue().unwrap();

    let reprice = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(7, Side::Buy, 100.2, 100.0, 10_000.0),
        )
        .unwrap();
    let replacements = reprice
        .order_requests
        .iter()
        .map(|request| match request {
            OrderRequest::Replace(replace) => replace.replacement(),
            other => panic!("expected a replace, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(replacements.len(), 2);
    assert!(reprice.action_records.iter().all(|record| {
        record.action_type == ActionType::Modify && record.parent_internal_order_id.is_some()
    }));

    let shutdown_cycle = runner.request_shutdown_cancels(8).unwrap();
    assert!(shutdown_cycle.order_requests.is_empty());

    for replacement in &replacements {
        for event in replacement.accepted(9, VenueOrderId::from("venue-new"), None) {
            runner.venue.push_event(event);
        }
    }
    let cycles = runner.poll_venue().unwrap();
    let canceled = cycles
        .iter()
        .flat_map(|cycle| &cycle.order_requests)
        .map(|request| match request {
            OrderRequest::Cancel(cancel) => cancel.internal_order_id.clone(),
            other => panic!("expected a cancel, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        canceled,
        replacements
            .iter()
            .map(|replacement| replacement.child.clone())
            .collect::<Vec<_>>()
    );
}

/// On Hyperliquid a modify Quoter reprices again while its last modify is
/// unanswered: the venue applies the new modify to the order the last one
/// left. Elsewhere it waits for the answer.
#[test]
fn a_modify_quoter_pipelines_reprices_only_where_the_venue_allows_it() {
    for (instrument, pipelines) in [("HYPERLIQUID.MONUSDCP", true), ("CRYSTAL.MONUSDC", false)] {
        let mut runner = runner_with_quotes_on(
            instrument,
            RuntimeBuildOptions::new(0.01)
                .with_feeds_show_own_orders(true)
                .with_strategy_id("Strategy:runner")
                .with_cancel_identifier_for_instrument(
                    instrument,
                    cancel_identifier_for_instrument(&InstrumentId::from(instrument)),
                ),
            r#""price_change_mode": "modify", "post_only": true,"#,
        );
        let quotes = runner
            .venue
            .requests()
            .iter()
            .map(|request| request.internal_order_id().clone())
            .collect::<Vec<_>>();
        for (index, quote) in quotes.iter().enumerate() {
            runner.venue.push_event(OrderEvent::Accepted {
                timestamp: 6,
                internal_order_id: quote.clone(),
                venue_order_id: VenueOrderId::from(format!("venue-{index}")),
                transaction_hash: None,
            });
        }
        runner.poll_venue().unwrap();

        let before = runner
            .engine
            .strategy
            .own_venue_book_orders
            .clone()
            .unwrap();
        let first = runner
            .on_book_update(
                "REF.MONUSDC",
                BookUpdate::new(7, Side::Buy, 100.2, 100.0, 10_000.0),
            )
            .unwrap();
        let first_children = first
            .order_requests
            .iter()
            .map(|request| match request {
                OrderRequest::Replace(replace) => replace.submit.internal_order_id.clone(),
                other => panic!("{instrument}: expected a replace, got {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(first_children.len(), 2, "{instrument}");

        // Fair moves on before the venue answers.
        let second = runner
            .on_book_update(
                "REF.MONUSDC",
                BookUpdate::new(8, Side::Buy, 100.6, 100.2, 10_000.0),
            )
            .unwrap();
        // Neither the resting parent nor the unacknowledged child changes
        // the venue-visible quantity while the modifies are in flight.
        assert_eq!(
            runner.engine.strategy.own_venue_book_orders.as_ref(),
            Some(&before)
        );
        let second_parents = second
            .order_requests
            .iter()
            .filter_map(|request| match request {
                OrderRequest::Replace(replace) => Some(replace.cancel.internal_order_id.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        if pipelines {
            assert!(
                !second_parents.is_empty(),
                "{instrument}: expected a pipelined modify"
            );
            assert!(
                second_parents
                    .iter()
                    .all(|parent| first_children.contains(parent)),
                "{instrument}: a pipelined modify names the new order of the last one"
            );

            // The second request lands first. The earlier price survives.
            // Requote immediately, even without a third market update.
            let OrderRequest::Replace(latest) = &second.order_requests[0] else {
                panic!("expected pipelined modify");
            };
            let earlier = &latest.cancel.internal_order_id;
            let original = first
                .order_requests
                .iter()
                .find_map(|req| match req {
                    OrderRequest::Replace(r) if &r.submit.internal_order_id == earlier => {
                        Some(r.cancel.internal_order_id.clone())
                    }
                    _ => None,
                })
                .unwrap();
            let mut updates = vec![OrderEvent::CancelAccepted {
                timestamp: 9,
                internal_order_id: original,
                transaction_hash: None,
            }];
            for (i, id) in [&latest.submit.internal_order_id, earlier]
                .into_iter()
                .enumerate()
            {
                updates.push(OrderEvent::Accepted {
                    timestamp: 10 + i as u64,
                    internal_order_id: id.clone(),
                    venue_order_id: VenueOrderId::from(format!("modify-{i}")),
                    transaction_hash: None,
                });
            }
            updates.push(OrderEvent::Expired {
                timestamp: 12,
                internal_order_id: latest.submit.internal_order_id.clone(),
                transaction_hash: None,
            });
            runner.on_order_events(updates).unwrap();
            let runtime = &mut runner.engine.strategy;
            let incremental = runtime.own_venue_book_orders.take();
            runtime.sync_own_venue_book_orders(&runner.engine.order_manager);
            assert_eq!(incremental, runtime.own_venue_book_orders);
            let cycle = runner
                .on_order_event(OrderEvent::CancelRejected {
                    timestamp: 13,
                    internal_order_id: earlier.clone(),
                    reason: RejectReason::ModifyOvertaken,
                    transaction_hash: None,
                })
                .unwrap();
            assert!(
                cycle.order_requests.iter().any(|request| matches!(
                    request, OrderRequest::Replace(r) if &r.cancel.internal_order_id == earlier
                        && r.submit.price == latest.submit.price
                        && r.submit.quantity == latest.submit.quantity
                )),
                "missing corrective modify: {:?}",
                cycle.order_requests
            );
        } else {
            assert!(
                second.order_requests.is_empty(),
                "{instrument}: {:?}",
                second.order_requests
            );
        }
    }
}

fn runner_with_two_pending_quotes(
    options: RuntimeBuildOptions,
) -> StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink> {
    runner_with_quotes(options, "")
}

/// A Quoter on KURU1.MONUSDC valued off a reference feed the Quoter does not
/// quote. `quoter_fields` adds JSON fields to the Quoter's config.
fn quoter_with_reference_feed_config(quoter_fields: &str) -> StrategyConfig {
    quoter_on_with_reference_feed_config("KURU1.MONUSDC", quoter_fields)
}

/// [`quoter_with_reference_feed_config`] with the Quoter on `instrument`.
fn quoter_on_with_reference_feed_config(instrument: &str, quoter_fields: &str) -> StrategyConfig {
    StrategyConfig::from_json(&format!(
        r#"
        {{
          "actors": [
            {{
              "id": "Quoter:runner",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "{instrument}",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              {quoter_fields}
              "prop_maintain": 0.3
            }}
          ],
          "signals": [
            {{
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "REF.MONUSDC"
            }}
          ],
          "feeds": [
            {{
              "instrument": "{instrument}"
            }},
            {{
              "instrument": "REF.MONUSDC"
            }}
          ],
          "pnl_mark_signal": "Midpoint:fair",
          "pnl_monitor_params": {{
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }}
        }}
        "#,
    ))
    .unwrap()
}

/// A runner whose Quoter has just sent its first bid and ask.
fn runner_with_quotes(
    options: RuntimeBuildOptions,
    quoter_fields: &str,
) -> StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink> {
    runner_with_quotes_on("KURU1.MONUSDC", options, quoter_fields)
}

/// [`runner_with_quotes`] with the Quoter on `instrument`.
fn runner_with_quotes_on(
    instrument: &str,
    options: RuntimeBuildOptions,
    quoter_fields: &str,
) -> StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink> {
    let config = quoter_on_with_reference_feed_config(instrument, quoter_fields);
    let engine =
        StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins()).unwrap();
    let mut runner = StrategyRunner::new(
        engine,
        RecordingExecutionVenue::new(),
        InMemoryPostTradeSink::new(),
    );
    seed_feeds(&mut runner.engine);

    runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    runner
        .on_book_update(
            instrument,
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        )
        .unwrap();
    runner
        .on_book_update(
            instrument,
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    // Complete the reference book last so the first quotes see both traded sides.
    let quote_cycle = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Sell, 101.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert_eq!(quote_cycle.order_requests.len(), 2);
    runner
}

fn flat_state(drawdown_params: DrawdownParams) -> StrategyState {
    StrategyState::new(100.0, 0.0, drawdown_params)
}

/// Mark a flat one-instrument strategy's PnL monitor the way the engine does.
fn mark(state: &mut StrategyState, fair_value: SignalSnapshot) -> Option<StrategyMetrics> {
    mark_at(state, 0.0, 0.0, fair_value, 0)
}

/// Mark a one-instrument strategy's PnL monitor the way the engine does: an
/// invalid fair value pauses it, and a valid one values the position.
fn mark_at(
    state: &mut StrategyState,
    position: f64,
    starting_position: f64,
    fair_value: SignalSnapshot,
    timestamp: monte_core::Timestamp,
) -> Option<StrategyMetrics> {
    let Some(value) = fair_value.value.as_f64().filter(|_| fair_value.is_valid) else {
        state.mark_invalid_pnl_marks();
        return None;
    };
    state.mark_to_position_value_at(
        value,
        position * value,
        starting_position * value,
        timestamp,
    )
}

fn fair_value(value: f64, is_valid: bool) -> SignalSnapshot {
    SignalSnapshot {
        value: SignalValue::Number(value),
        is_valid,
    }
}

fn books() -> BTreeMap<InstrumentId, BookEvent> {
    BTreeMap::from([(
        InstrumentId::from("KURU1.MONUSDC"),
        BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(99.0, 1000.0)],
            vec![BookLevel::new(101.0, 1000.0)],
        ),
    )])
}

fn sample_quoter() -> Quoter {
    Quoter::new(
        ActorParams::new(
            "Quoter:q1",
            "KURU1.MONUSDC",
            1000.0,
            monte_actors::IterationLimits::quoter(50.0, 100.0, 0.0),
            2.0,
            0.5,
            0.25,
        ),
        0.5,
    )
}

fn sample_aggressor() -> Aggressor {
    Aggressor::new(ActorParams::new(
        "Aggressor:a1",
        "KURU1.MONUSDC",
        1000.0,
        monte_actors::IterationLimits::aggressor(100.0),
        1.0,
        0.5,
        0.25,
    ))
}

struct ProbeActor {
    id: ActorId,
}

impl ProbeActor {
    fn new(id: impl Into<ActorId>) -> Self {
        Self { id: id.into() }
    }
}

impl Actor for ProbeActor {
    fn id(&self) -> &ActorId {
        &self.id
    }

    fn on_signal_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        vec![OrderIntent::Cancel {
            actor_id: self.id.clone(),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
        }]
    }

    fn on_signal_valid_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        vec![OrderIntent::Cancel {
            actor_id: self.id.clone(),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Sell,
        }]
    }

    fn on_end_of_packet_signal_changed(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        vec![OrderIntent::CancelAllForActor {
            actor_id: self.id.clone(),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
        }]
    }

    fn on_order_event(&self, _ctx: &ActorContext, event: &ActorOrderEvent) -> Vec<OrderIntent> {
        if matches!(event.event, ActorOrderEventKind::Filled { .. }) {
            vec![OrderIntent::SubmitIoc {
                actor_id: self.id.clone(),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.0,
                quantity: 1.0,
            }]
        } else {
            Vec::new()
        }
    }
}

struct OrderEventProbeActor {
    id: ActorId,
    events: std::rc::Rc<std::cell::RefCell<Vec<ActorOrderEventKind>>>,
}

impl OrderEventProbeActor {
    fn new(id: impl Into<ActorId>) -> Self {
        Self {
            id: id.into(),
            events: Default::default(),
        }
    }
}

impl Actor for OrderEventProbeActor {
    fn id(&self) -> &ActorId {
        &self.id
    }

    fn on_signal_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }

    fn on_signal_valid_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }

    fn on_order_event(&self, _ctx: &ActorContext, event: &ActorOrderEvent) -> Vec<OrderIntent> {
        self.events.borrow_mut().push(event.event.clone());
        vec![OrderIntent::SubmitIoc {
            actor_id: self.id.clone(),
            instrument: event.instrument.clone(),
            side: Side::Sell,
            limit_price: 100.0,
            quantity: 1.0,
        }]
    }
}

struct StaticIntentActor {
    id: ActorId,
    intents: Vec<OrderIntent>,
}

impl StaticIntentActor {
    fn new(id: impl Into<ActorId>, intents: Vec<OrderIntent>) -> Self {
        Self {
            id: id.into(),
            intents,
        }
    }
}

impl Actor for StaticIntentActor {
    fn id(&self) -> &ActorId {
        &self.id
    }

    fn on_signal_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        self.intents.clone()
    }

    fn on_signal_valid_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }
}

struct EopFairValueProbeActor {
    id: ActorId,
}

impl EopFairValueProbeActor {
    fn new(id: impl Into<ActorId>) -> Self {
        Self { id: id.into() }
    }
}

impl Actor for EopFairValueProbeActor {
    fn id(&self) -> &ActorId {
        &self.id
    }

    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.fair_value_number().unwrap_or_default() <= 0.0 {
            return Vec::new();
        }
        vec![OrderIntent::SubmitLimit {
            actor_id: self.id.clone(),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            price: 99.0,
            quantity: 1.0,
            post_only: true,
        }]
    }

    fn on_signal_valid_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }

    fn on_end_of_packet_signal_changed(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        let side = if ctx.fair_value_number().unwrap_or_default() > 5.0 {
            Side::Buy
        } else {
            Side::Sell
        };
        vec![OrderIntent::Cancel {
            actor_id: self.id.clone(),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side,
        }]
    }
}

fn submit_ioc(side: Side) -> OrderIntent {
    OrderIntent::SubmitIoc {
        actor_id: ActorId::from("Actor:test"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side,
        limit_price: 100.0,
        quantity: 1.0,
    }
}

fn cancel(side: Side) -> OrderIntent {
    OrderIntent::Cancel {
        actor_id: ActorId::from("Actor:test"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side,
    }
}

fn assert_submit_intent(
    intent: &OrderIntent,
    expected_actor_id: &str,
    expected_instrument: &str,
    expected_side: Side,
    expected_price: f64,
    expected_quantity: f64,
) {
    match intent {
        OrderIntent::SubmitLimit {
            actor_id,
            instrument,
            side,
            price,
            quantity,
            ..
        } => {
            assert_eq!(actor_id, &ActorId::from(expected_actor_id));
            assert_eq!(instrument, &InstrumentId::from(expected_instrument));
            assert_eq!(*side, expected_side);
            assert_close(*price, expected_price);
            assert_close(*quantity, expected_quantity);
        }
        _ => panic!("expected submit limit intent, got {intent:?}"),
    }
}

fn assert_close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-9,
        "expected {expected}, got {actual}"
    );
}

#[test]
fn strategy_quotes_only_once_every_feed_has_applied_a_snapshot() {
    let config = quoter_config("Quoter:engine");
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    // Neither feed has had a snapshot, so each holds only what these updates
    // add.
    for update in [
        (
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 98.0, 0.0, 10_000.0),
        ),
        (
            "REF.MONUSDC",
            BookUpdate::new(2, Side::Sell, 100.0, 0.0, 10_000.0),
        ),
        (
            "KURU1.MONUSDC",
            BookUpdate::new(3, Side::Buy, 99.0, 0.0, 10_000.0),
        ),
        (
            "KURU1.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 0.0, 10_000.0),
        ),
    ] {
        engine.on_book_update(update.0, update.1).unwrap();
    }

    let unseeded = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Buy, 100.0, 0.0, 10_000.0),
        )
        .unwrap();
    assert!(!engine.feeds_valid());
    assert_eq!(
        engine.unseeded_feeds(),
        vec![
            &InstrumentId::from("KURU1.MONUSDC"),
            &InstrumentId::from("REF.MONUSDC"),
        ]
    );
    // A fair value is available and the book looks quotable, but the depth the
    // Quoter would price against is only what arrived after launch.
    assert_eq!(unseeded.metrics.unwrap().pnl, 0.0);
    assert!(unseeded.order_intents.is_empty());
    assert!(unseeded.order_requests.is_empty());

    engine.market_data.on_book_snapshot(BookSnapshot::new(
        6,
        InstrumentId::from("KURU1.MONUSDC"),
        vec![FeedBookLevel::aggregate(99.0, 10_000.0)],
        vec![FeedBookLevel::aggregate(101.0, 10_000.0)],
    ));
    // The quoted feed is seeded, but a reference feed counts too: a fair value
    // read off a book that is missing its resting depth is the same hazard.
    assert!(!engine.feeds_valid());
    let still_held = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(7, Side::Sell, 100.5, 0.0, 10_000.0),
        )
        .unwrap();
    assert!(still_held.order_intents.is_empty());

    engine.market_data.on_book_snapshot(BookSnapshot::new(
        8,
        InstrumentId::from("REF.MONUSDC"),
        vec![FeedBookLevel::aggregate(99.0, 10_000.0)],
        vec![FeedBookLevel::aggregate(101.0, 10_000.0)],
    ));
    assert!(engine.feeds_valid());
    assert!(engine.unseeded_feeds().is_empty());

    // Releasing the hold evaluates every Actor: this update is on the quoted
    // feed and moves no Signal, so without it the strategy would wait for the
    // reference feed to move.
    let seeded = engine
        .on_book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(9, Side::Buy, 99.5, 0.0, 1_000.0),
        )
        .unwrap();
    assert_eq!(seeded.order_intents.len(), 2);
    assert_submit_intent(
        &seeded.order_intents[0],
        "Quoter:engine",
        "KURU1.MONUSDC",
        Side::Buy,
        99.98,
        1000.0,
    );
    assert_submit_intent(
        &seeded.order_intents[1],
        "Quoter:engine",
        "KURU1.MONUSDC",
        Side::Sell,
        100.02,
        1000.0,
    );
}

/// A Quoter whose venue cancels by venue order ID, so a submit it has not
/// acknowledged cannot be cancelled. Its bid, at about 100.47, waits for
/// its acknowledgement when the fair value falls to 100; the venue then
/// reports the bid accepted and filled, as one transaction does that places
/// an order crossing the book. Returns the two events.
fn bid_accepted_and_filled_after_the_fair_value_fell() -> (StrategyEngine, [OrderEvent; 2]) {
    let options = RuntimeBuildOptions::new(0.01)
        .with_strategy_id("Strategy:engine")
        .with_cancel_identifier(CancelOrderIdentifier::VenueOrderId);
    let (mut engine, bid_id, bid_price) = quote_with_ask_resting(options);
    let fell = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(7, Side::Buy, 100.0, 10_000.0, 0.0),
        )
        .unwrap();
    assert!(
        fell.order_requests
            .iter()
            .all(|request| request.internal_order_id() != &bid_id),
        "an unacknowledged bid cannot be cancelled"
    );
    let events = [
        OrderEvent::Accepted {
            timestamp: 8,
            internal_order_id: bid_id.clone(),
            venue_order_id: VenueOrderId::from("bid"),
            transaction_hash: None,
        },
        OrderEvent::Filled {
            timestamp: 8,
            internal_order_id: bid_id,
            fill_id: "fill-1".to_owned(),
            liquidity: FillLiquidity::Unknown,
            side: Side::Buy,
            price: bid_price,
            quantity: 1000.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: true,
        },
    ];
    (engine, events)
}

fn buy_submit_prices(requests: &[OrderRequest]) -> Vec<f64> {
    requests
        .iter()
        .filter_map(|request| match request {
            OrderRequest::Submit(submit) if submit.side == Side::Buy => Some(submit.price),
            _ => None,
        })
        .collect()
}

/// Handled one at a time, the acknowledgement alone runs the Quoter, which
/// cancels the bid the fill that follows has already ended, and bids again
/// as if it had bought nothing.
#[test]
fn an_accept_handled_alone_acts_on_an_order_its_fill_already_ended() {
    let (mut engine, [accepted, filled]) = bid_accepted_and_filled_after_the_fair_value_fell();
    let bid_id = accepted.internal_order_id().clone();

    let accepted_cycle = engine.on_order_event(accepted).unwrap();
    engine.on_order_event(filled).unwrap();

    assert!(accepted_cycle.order_requests.iter().any(|request| matches!(
        request,
        OrderRequest::Cancel(cancel) if cancel.internal_order_id == bid_id
    )));
    assert_eq!(
        buy_submit_prices(&accepted_cycle.order_requests),
        vec![99.98]
    );
}

/// Polled together, the acknowledgement and the fill are both applied before
/// the Quoter runs, once: it leaves the filled bid alone and bids again
/// skewed for the 1000 it bought, below the 99.98 it bids flat.
#[test]
fn an_accept_and_fill_polled_together_run_the_actors_once_after_both() {
    let (mut engine, events) = bid_accepted_and_filled_after_the_fair_value_fell();
    let bid_id = events[0].internal_order_id().clone();

    let cycles = engine.on_order_events(events.to_vec()).unwrap();

    assert_eq!(cycles.len(), 2);
    assert_eq!(
        cycles[0].applied_order_event.as_ref(),
        Some(&events[0]),
        "each event keeps its own cycle for its response"
    );
    assert!(cycles[0].order_requests.is_empty());
    assert!(cycles[0].action_records.is_empty());
    let requests = &cycles[1].order_requests;
    assert!(
        requests
            .iter()
            .all(|request| request.internal_order_id() != &bid_id),
        "{requests:?}"
    );
    assert_eq!(buy_submit_prices(requests), vec![99.97]);
    assert_eq!(
        engine
            .strategy
            .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        1000.0
    );
    assert!(
        cycles[1]
            .action_records
            .iter()
            .all(|record| record.trigger_type == ActionTriggerType::Fill)
    );
}

#[test]
fn shared_actor_notifications_match_per_case_decisions() {
    let shared = &runner_with_two_resting_quotes(true).0.engine.market_data;
    let mut ordinary = runner_with_two_resting_quotes(true).0.engine;
    let mut batch = runner_with_two_resting_quotes(true).0.engine;
    let mut snapshots = shared.signal_snapshots_for(ordinary.fair_value_signal_ids());
    let books = shared.aggregate_books_for(ordinary.actor_instruments());
    let feeds = SharedFeeds::for_batch(shared);
    snapshots.insert(SignalId::from("Midpoint:fair"), fair_value(105.0, true));
    let marks = ordinary.pnl_mark_values_from(&snapshots).unwrap();
    let feeds = feeds.with_pnl_marks(&marks);
    let mut last_metrics = None;
    for (time, id) in [(10, "TimeClock:1s"), (11, "Midpoint:fair")] {
        let notifications = [SignalNotification {
            id: SignalId::from(id),
            update: SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            },
        }];
        let cached = feeds
            .with_actor_notifications(&ordinary.strategy, &notifications)
            .with_cached_metrics(last_metrics.as_ref());
        assert!(feeds.all_valid());
        let expected = ordinary
            .on_shared_market_data_cycle(time, 0, &notifications, &snapshots, &books, feeds)
            .unwrap();
        let actual = batch
            .on_shared_market_data_cycle(time, 0, &notifications, &snapshots, &books, cached)
            .unwrap();
        last_metrics = actual.metrics;
        assert!(last_metrics.is_some());
        assert_eq!(batch.strategy.state, ordinary.strategy.state);
        assert_eq!(actual, expected);
        assert_eq!(actual.order_requests.is_empty(), time == 10);
        if time == 10 {
            assert!(batch.stable_after_batch_cycle());
            batch.strategy.state.mode = StrategyMode::Stopped;
            assert!(!batch.stable_after_batch_cycle());
            batch.strategy.state.mode = StrategyMode::Normal;
        }
    }
}

#[test]
fn incomplete_pnl_marks_pause_trading_and_restart_the_resume_delay() {
    let shared = &runner_with_two_resting_quotes(true).0.engine.market_data;
    let mut engine = runner_with_two_resting_quotes(true).0.engine;
    let snapshots = shared.signal_snapshots_for(engine.fair_value_signal_ids());
    let books = shared.aggregate_books_for(engine.actor_instruments());
    let marks = engine.pnl_mark_values_from(&snapshots).unwrap();
    assert_eq!(marks.len(), 1);
    engine
        .strategy
        .state
        .drawdown_params
        .pnl_mark_resume_delay_ns = 5;
    engine
        .strategy
        .set_position_for_instrument(&"REF.MONUSDC".into(), 1.0);
    let mut incomplete = marks.clone();
    incomplete.insert(InstrumentId::from("CRYSTAL.MONUSDC"), 1.0);
    let mut complete = marks.clone();
    complete.insert(InstrumentId::from("REF.MONUSDC"), 1.0);

    // Exercise both single-mark mismatches, then interrupt recovery with
    // multiple marks that still leave one position uncovered.
    for (at, values, expected_mode) in [
        (10, &marks, StrategyMode::NormalPaused),
        (11, &marks, StrategyMode::NormalPaused),
        (12, &complete, StrategyMode::NormalPaused),
        (13, &incomplete, StrategyMode::NormalPaused),
        (14, &complete, StrategyMode::NormalPaused),
        (18, &complete, StrategyMode::NormalPaused),
        (19, &complete, StrategyMode::Normal),
    ] {
        let feeds = SharedFeeds::for_batch(shared).with_pnl_marks(values);
        let cycle = engine
            .on_shared_market_data_cycle(at, 0, &[], &snapshots, &books, feeds)
            .unwrap();
        assert_eq!(
            cycle.metrics.is_some(),
            values.contains_key(&InstrumentId::from("REF.MONUSDC")),
            "at {at}"
        );
        assert_eq!(engine.strategy.state.mode, expected_mode, "at {at}");
        if at == 10 {
            engine
                .strategy
                .set_position_for_instrument(&"KURU1.MONUSDC".into(), 2.0);
        }
    }
}

#[test]
fn borrowed_batch_marks_preserve_independent_inventory_and_cycle_outputs() {
    let shared = &runner_with_two_resting_quotes(true).0.engine.market_data;
    let mut ordinary = runner_with_two_resting_quotes(true).0.engine;
    let mut borrowed = runner_with_two_resting_quotes(true).0.engine;
    let snapshots = shared.signal_snapshots_for(ordinary.fair_value_signal_ids());
    let books = shared.aggregate_books_for(ordinary.actor_instruments());
    let marks = ordinary.pnl_mark_values_from(&snapshots).unwrap();
    let feeds = SharedFeeds::for_batch(shared);
    for (time, position) in [(10, 0.0), (11, 10.0), (12, -10.0)] {
        for engine in [&mut ordinary, &mut borrowed] {
            engine
                .strategy
                .set_position_for_instrument(&"KURU1.MONUSDC".into(), position);
        }
        let mut expected = ordinary
            .on_shared_market_data_cycle(time, 0, &[], &snapshots, &books, feeds)
            .unwrap();
        let actual = borrowed
            .on_shared_market_data_cycle(
                time,
                0,
                &[],
                &snapshots,
                &books,
                feeds.with_pnl_marks(&marks),
            )
            .unwrap();
        assert_eq!(expected.pnl_mark_values.take().as_ref(), Some(&marks));
        assert_eq!(actual, expected);
    }
}

#[test]
fn pnl_mark_values_from_rejects_non_finite_marks() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:kuru",
              "type": "Quoter",
              "valuation": "Midpoint:kuru",
              "instrument": "KURU1.MONUSDC",
              "post_only": true,
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            },
            {
              "id": "Quoter:crystal",
              "type": "Quoter",
              "valuation": "Midpoint:crystal",
              "instrument": "CRYSTAL.MONUSDC",
              "post_only": true,
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {
              "id": "Midpoint:kuru",
              "type": "Midpoint",
              "instrument": "KURU1.MONUSDC"
            },
            {
              "id": "Midpoint:crystal",
              "type": "Midpoint",
              "instrument": "CRYSTAL.MONUSDC"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "CRYSTAL.MONUSDC"
            }
          ],
          "pnl_mark_signal": {
            "KURU1.MONUSDC": "Midpoint:kuru",
            "CRYSTAL.MONUSDC": "Midpoint:crystal"
          },
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();

    let engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    let valid_marks = BTreeMap::from([
        (SignalId::from("Midpoint:kuru"), fair_value(100.0, true)),
        (SignalId::from("Midpoint:crystal"), fair_value(200.0, true)),
    ]);
    assert_eq!(
        engine.pnl_mark_values_from(&valid_marks),
        Some(BTreeMap::from([
            (InstrumentId::from("KURU1.MONUSDC"), 100.0),
            (InstrumentId::from("CRYSTAL.MONUSDC"), 200.0),
        ]))
    );

    for bad_value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let one_bad = BTreeMap::from([
            (SignalId::from("Midpoint:kuru"), fair_value(bad_value, true)),
            (SignalId::from("Midpoint:crystal"), fair_value(200.0, true)),
        ]);
        assert!(
            engine.pnl_mark_values_from(&one_bad).is_none(),
            "expected non-finite PnL mark {bad_value} to be rejected"
        );
    }
}

#[test]
fn mark_to_position_value_at_pauses_and_preserves_risk_state_on_non_finite_inputs() {
    let mut state = flat_state(DrawdownParams::new(10.0, 20.0));
    let initial = state
        .mark_to_position_value_at(100.0, 5.0, 0.0, 1)
        .expect("finite mark should succeed");
    assert_eq!(initial.high_water_mark, 5.0);
    assert_eq!(initial.mode, StrategyMode::Normal);

    for (fair_value, position_value, starting_position_value) in [
        (f64::NAN, 5.0, 0.0),
        (100.0, f64::NAN, 0.0),
        (100.0, f64::INFINITY, 0.0),
        (100.0, f64::NEG_INFINITY, 0.0),
        (100.0, 5.0, f64::INFINITY),
    ] {
        assert!(
            state
                .mark_to_position_value_at(fair_value, position_value, starting_position_value, 2)
                .is_none()
        );
        assert_eq!(state.mode, StrategyMode::NormalPaused);
        assert_eq!(state.high_water_mark, 5.0);
        assert_eq!(state.pnl_marks_valid_since, None);
    }

    // A subsequent finite mark resumes normally instead of tripping drawdown shutdown
    // against a poisoned high-water mark.
    let recovered = state
        .mark_to_position_value_at(100.0, 5.0, 0.0, 3)
        .expect("finite mark after invalid mark should succeed");
    assert_eq!(recovered.mode, StrategyMode::Normal);
    assert_eq!(recovered.high_water_mark, 5.0);
    assert_eq!(recovered.drawdown, 0.0);
}

#[test]
fn rejecting_a_shared_cancel_rechecks_the_survivor_while_reducing() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut runner = runner_with_quotes_on(
        instrument,
        RuntimeBuildOptions::new(0.01).with_starting_position(instrument, 400.0),
        r#""price_change_mode": "modify", "post_only": true,"#,
    );
    let bid = runner
        .venue
        .requests()
        .iter()
        .find_map(|request| match request {
            OrderRequest::Submit(s) if s.side == Side::Buy => Some(s.internal_order_id.clone()),
            _ => None,
        })
        .unwrap();
    let engine = &mut runner.engine;
    let accepted = |id: &InternalOrderId, timestamp| OrderEvent::Accepted {
        timestamp,
        internal_order_id: id.clone(),
        venue_order_id: VenueOrderId::from(format!("v-{timestamp}")),
        transaction_hash: None,
    };
    let manager = &mut engine.order_manager;
    manager.apply_order_event(accepted(&bid, 6)).unwrap();
    let modify = |price| OrderIntent::ModifyLimit {
        actor_id: ActorId::from("Quoter:runner"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        price,
        quantity: 1000.,
    };
    let b = manager.apply_intents([modify(100.1)], 7).unwrap()[0]
        .internal_order_id()
        .clone();
    let c = manager.apply_intents([modify(100.2)], 8).unwrap()[0]
        .internal_order_id()
        .clone();
    manager.apply_order_event(accepted(&c, 9)).unwrap();
    manager.apply_order_event(accepted(&b, 10)).unwrap();
    engine.strategy.state.set_mode(
        StrategyMode::ReducePosition,
        ModeChangeCause::ControlCommand,
        "operator",
    );
    let cancel = OrderIntent::CancelOrder {
        actor_id: ActorId::from("Quoter:runner"),
        instrument: InstrumentId::from(instrument),
        internal_order_id: c.clone(),
    };
    assert_eq!(manager.apply_intents([cancel], 11).unwrap().len(), 1);
    for id in [bid, c] {
        manager
            .apply_order_event(OrderEvent::CancelAccepted {
                timestamp: 12,
                internal_order_id: id,
                transaction_hash: None,
            })
            .unwrap();
    }
    // The first rejection restores the survivor. The next is for
    // its standalone retry, after the replacement link has cleared.
    for timestamp in [13, 14] {
        let refusal = OrderEvent::CancelRejected {
            timestamp,
            internal_order_id: b.clone(),
            reason: RejectReason::VenueError("transient refusal".to_owned()),
            transaction_hash: None,
        };
        let cycle = engine.on_order_event(refusal.clone()).unwrap();
        assert_eq!(cycle.applied_order_event, Some(refusal));
        assert!(
            cycle.order_requests.iter().any(|request| matches!(request,
                OrderRequest::Cancel(cancel) if cancel.internal_order_id == b
            )),
            "{:?}",
            cycle.order_requests
        );
    }
}

#[test]
fn cancel_only_modes_retry_venue_error_cancel_rejection() {
    for mode in [
        StrategyMode::Stopped,
        StrategyMode::NormalPaused,
        StrategyMode::NormalOutsideTradingHours,
    ] {
        let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:engine");
        let (mut engine, bid_id, _) = quote_with_ask_resting(options);
        engine
            .on_order_event(OrderEvent::Accepted {
                timestamp: 7,
                internal_order_id: bid_id.clone(),
                venue_order_id: VenueOrderId::from("bid-venue"),
                transaction_hash: None,
            })
            .unwrap();

        engine
            .strategy
            .state
            .drawdown_params
            .pnl_mark_resume_delay_ns = 1_000_000_000;
        engine
            .strategy
            .state
            .set_mode(mode, ModeChangeCause::ControlCommand, "cancel-only test");
        let cancel_requests = engine
            .order_manager
            .apply_intents(
                vec![OrderIntent::CancelAllForActor {
                    actor_id: ActorId::from("Quoter:engine"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                }],
                8,
            )
            .unwrap();
        assert!(
            cancel_requests.iter().any(|request| matches!(
                request,
                OrderRequest::Cancel(cancel) if cancel.internal_order_id == bid_id
            )),
            "initial cancel request for {mode:?}: {cancel_requests:?}"
        );
        assert_eq!(
            engine.order_manager.live_order(&bid_id).unwrap().status,
            monte_execution::OrderStatus::PendingCancel
        );

        let retry_cycle = engine
            .on_order_event(OrderEvent::CancelRejected {
                timestamp: 9,
                internal_order_id: bid_id.clone(),
                reason: RejectReason::VenueError("Hyperliquid: transient error".to_owned()),
                transaction_hash: None,
            })
            .unwrap();

        assert!(
            matches!(
                retry_cycle.order_requests.as_slice(),
                [OrderRequest::Cancel(cancel)] if cancel.internal_order_id == bid_id
            ),
            "VenueError cancel rejection in {mode:?} must immediately retry cancel: {:?}",
            retry_cycle.order_requests
        );
        assert_eq!(
            engine.order_manager.live_order(&bid_id).unwrap().status,
            monte_execution::OrderStatus::PendingCancel
        );
    }
}

/// One poll can hold several fills of an order. Each keeps whether we were
/// canceling it when that fill was applied.
#[test]
fn each_fill_of_a_group_records_whether_its_order_was_being_canceled() {
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:engine");
    let (mut engine, bid_id, _) = quote_with_ask_resting(options);
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 7,
            internal_order_id: bid_id.clone(),
            venue_order_id: VenueOrderId::from("bid-venue"),
            transaction_hash: None,
        })
        .unwrap();
    engine.request_shutdown_cancels(1_000_000_000).unwrap();
    let order = engine.order_manager.live_order(&bid_id).unwrap().clone();
    let fill = |timestamp, fill_id: &str| OrderEvent::Filled {
        timestamp,
        internal_order_id: bid_id.clone(),
        fill_id: fill_id.to_owned(),
        liquidity: monte_execution::FillLiquidity::Passive,
        side: order.side,
        price: order.price,
        quantity: order.quantity / 4.0,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    };
    let cycles = engine
        .on_order_events(vec![
            fill(1_001_000_000, "canceling"),
            OrderEvent::CancelRejected {
                timestamp: 1_002_000_000,
                internal_order_id: bid_id.clone(),
                reason: RejectReason::RateLimited("busy".to_owned()),
                transaction_hash: None,
            },
            fill(1_003_000_000, "resting"),
        ])
        .unwrap();
    let flags: Vec<bool> = cycles
        .iter()
        .map(|cycle| cycle.filled_while_canceling)
        .collect();
    for cycle in &cycles {
        if let Some(record) = &cycle.fill_record {
            assert_eq!(record.while_canceling, Some(cycle.filled_while_canceling));
        }
    }
    assert_eq!(flags, [true, false, false]);
}

#[test]
fn stopped_rate_limited_cancel_rejection_still_respects_backoff() {
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:engine");
    let (mut engine, bid_id, _) = quote_with_ask_resting(options);
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 7,
            internal_order_id: bid_id.clone(),
            venue_order_id: VenueOrderId::from("bid-venue"),
            transaction_hash: None,
        })
        .unwrap();

    engine.request_shutdown_cancels(1_000_000_000).unwrap();

    let reject_ts = 1_001_000_000;
    let reject_cycle = engine
        .on_order_event(OrderEvent::CancelRejected {
            timestamp: reject_ts,
            internal_order_id: bid_id.clone(),
            reason: RejectReason::RateLimited("Hyperliquid: Rate limited".to_owned()),
            transaction_hash: None,
        })
        .unwrap();

    assert!(
        reject_cycle.order_requests.is_empty(),
        "rate-limited cancel rejection must wait for backoff: {:?}",
        reject_cycle.order_requests
    );
    let (deadline_ns, trigger) = engine
        .next_deadline()
        .expect("rate-limit backoff deadline should be scheduled");
    assert_eq!(trigger, ActionTriggerType::RateLimitBackoff);
    assert!(deadline_ns > reject_ts);

    let deadline_cycle = engine.on_deadline(deadline_ns, trigger).unwrap();
    assert!(
        matches!(
            deadline_cycle.order_requests.as_slice(),
            [OrderRequest::Cancel(cancel)] if cancel.internal_order_id == bid_id
        ),
        "backoff deadline must send the owed cancel: {:?}",
        deadline_cycle.order_requests
    );
}

#[test]
fn stopped_already_filled_cancel_rejection_does_not_retry_cancel() {
    let options = RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:engine");
    let (mut engine, bid_id, _) = quote_with_ask_resting(options);
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 7,
            internal_order_id: bid_id.clone(),
            venue_order_id: VenueOrderId::from("bid-venue"),
            transaction_hash: None,
        })
        .unwrap();

    engine.request_shutdown_cancels(8).unwrap();

    let reject_cycle = engine
        .on_order_event(OrderEvent::CancelRejected {
            timestamp: 9,
            internal_order_id: bid_id.clone(),
            reason: RejectReason::OrderAlreadyFilled,
            transaction_hash: None,
        })
        .unwrap();

    assert!(
        reject_cycle.order_requests.is_empty(),
        "OrderAlreadyFilled moves order to PendingFill and must not resend cancel: {:?}",
        reject_cycle.order_requests
    );
    assert_eq!(
        engine.order_manager.live_order(&bid_id).unwrap().status,
        monte_execution::OrderStatus::PendingFill
    );
}

#[test]
fn runtime_reevaluates_only_rejected_actor_on_cancel_rejected_when_stopped() {
    let mut state = flat_state(DrawdownParams::new(500.0, 1500.0));
    state.set_mode(
        StrategyMode::Stopped,
        ModeChangeCause::ControlCommand,
        "operator stop",
    );
    let mut runtime = StrategyRuntime::new(state);
    runtime.add_actor(ActorSlot::new(
        Box::new(StaticIntentActor::new(
            "Actor:kuru",
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Actor:kuru"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }],
        )),
        "Midpoint:fair",
        "KURU1.MONUSDC",
        0.01,
    ));
    runtime.add_actor(ActorSlot::new(
        Box::new(StaticIntentActor::new(
            "Actor:crystal",
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Actor:crystal"),
                instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
            }],
        )),
        "Midpoint:fair",
        "CRYSTAL.MONUSDC",
        0.01,
    ));
    let fair_values = BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value(100.0, true))]);
    let books = BTreeMap::from([
        (
            InstrumentId::from("KURU1.MONUSDC"),
            BookEvent::new(
                "KURU1.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 1000.0)],
            ),
        ),
        (
            InstrumentId::from("CRYSTAL.MONUSDC"),
            BookEvent::new(
                "CRYSTAL.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 1000.0)],
            ),
        ),
    ]);
    let event = ActorOrderEvent {
        timestamp: 42,
        internal_order_id: InternalOrderId::from("Strategy:test|Actor:kuru|buy|1"),
        actor_id: ActorId::from("Actor:kuru"),
        instrument: InstrumentId::from("KURU1.MONUSDC"),
        side: Side::Buy,
        status: ActorOrderStatus::Resting,
        remaining_quantity: 10.0,
        filled_quantity: 0.0,
        event: ActorOrderEventKind::CancelRejected {
            reason: "Hyperliquid: transient error".to_owned(),
        },
    };

    assert_eq!(
        runtime.collect_actor_intents_from_order_events(
            &fair_values,
            &books,
            std::slice::from_ref(&event),
            false
        ),
        vec![OrderIntent::CancelAllForActor {
            actor_id: ActorId::from("Actor:kuru"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
        }]
    );
}

/// A runner whose Quoter's bid and ask orders are resting, after which a lost
/// diff empties the quoted book: the feed is unseeded and holds no levels.
fn runner_with_resting_orders_and_emptied_book() -> (
    StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink>,
    Vec<InternalOrderId>,
) {
    let mut runner = runner_with_two_pending_quotes(RuntimeBuildOptions::new(0.01));
    let order_ids = runner
        .venue
        .requests()
        .iter()
        .map(|request| request.internal_order_id().clone())
        .collect::<Vec<_>>();
    for (index, id) in order_ids.iter().enumerate() {
        runner.venue.push_event(OrderEvent::Accepted {
            timestamp: 6 + index as u64,
            internal_order_id: id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{index}")),
            transaction_hash: None,
        });
    }
    runner.poll_venue().unwrap();
    let unseed_cycle = runner
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            10,
            "KURU1.MONUSDC",
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        )))
        .unwrap();
    assert_eq!(unseed_cycle.order_requests.len(), 2);
    assert_eq!(sent_cancel_ids(&runner), order_ids);
    assert!(!runner.engine.feeds_valid());
    (runner, order_ids)
}

fn sent_cancel_ids(
    runner: &StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink>,
) -> Vec<InternalOrderId> {
    runner
        .venue
        .requests()
        .iter()
        .filter_map(|request| match request {
            OrderRequest::Cancel(cancel) => Some(cancel.internal_order_id.clone()),
            _ => None,
        })
        .collect()
}

fn recorded_cancel_ids(
    runner: &StrategyRunner<RecordingExecutionVenue, InMemoryPostTradeSink>,
) -> Vec<InternalOrderId> {
    runner
        .post_trade_sink
        .records()
        .iter()
        .filter_map(|record| match record {
            PostTradeRecord::Action(action) if action.action_type == ActionType::Cancel => {
                action.internal_order_id.clone()
            }
            _ => None,
        })
        .collect()
}

/// Losing the book cancels both quotes before the subsequent pause. Each
/// cancel sent to the venue writes exactly one action record for that order,
/// with an empty BBO, so a simulation's cancel count matches its actions.
#[test]
fn runner_records_each_cancel_sent_while_the_quoted_book_is_empty() {
    let (mut runner, order_ids) = runner_with_resting_orders_and_emptied_book();

    let pause_cycle = runner
        .on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
            11,
            "REF.MONUSDC",
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        )))
        .unwrap();

    assert_eq!(
        runner.engine.strategy.state.mode,
        StrategyMode::NormalPaused
    );
    assert!(pause_cycle.order_requests.is_empty());
    let sent = sent_cancel_ids(&runner);
    assert_eq!(sent, order_ids);
    assert_eq!(recorded_cancel_ids(&runner), sent);
    for record in runner.post_trade_sink.records() {
        if let PostTradeRecord::Action(action) = record
            && action.action_type == ActionType::Cancel
        {
            assert_eq!(action.trigger_type, ActionTriggerType::UnseededFeed);
            assert_eq!(action.bbo, monte_post_trade::BboRecord::default());
        }
    }

    // The orders are pending cancel: no second cancel, and no new order while
    // the feeds are invalid.
    let follow_up = runner
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(12, Side::Buy, 100.0, 0.0, 1.0),
        )
        .unwrap();
    assert!(follow_up.order_requests.is_empty());
    assert_eq!(sent_cancel_ids(&runner).len(), 2);
}

/// A resting order filled while its book is empty still writes its fill record,
/// so a simulation's strategy and post-trade fill counts agree, without repeating the cancels.
#[test]
fn runner_records_a_fill_while_the_quoted_book_is_empty() {
    let (mut runner, order_ids) = runner_with_resting_orders_and_emptied_book();
    let fills_before = runner
        .post_trade_sink
        .records()
        .iter()
        .filter(|record| matches!(record, PostTradeRecord::Fill(_)))
        .count();
    assert_eq!(fills_before, 0);
    let bid = runner
        .engine
        .order_manager
        .orders()
        .get(&order_ids[0])
        .cloned()
        .unwrap();
    assert_eq!(bid.side, Side::Buy);

    runner.venue.push_event(OrderEvent::Filled {
        timestamp: 11,
        internal_order_id: bid.internal_order_id.clone(),
        fill_id: "fill-1".to_owned(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: bid.price,
        quantity: 400.0,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    });
    runner.poll_venue().unwrap();

    let fills = runner
        .post_trade_sink
        .records()
        .iter()
        .filter_map(|record| match record {
            PostTradeRecord::Fill(fill) => Some(fill),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].internal_order_id, bid.internal_order_id);
    assert_eq!(fills[0].bbo, monte_post_trade::BboRecord::default());
    assert_eq!(
        runner
            .engine
            .strategy
            .position_for_instrument(&InstrumentId::from("KURU1.MONUSDC")),
        400.0
    );
    // The fill neither requotes nor repeats a pending cancel.
    let submits = runner
        .venue
        .requests()
        .iter()
        .filter(|request| matches!(request, OrderRequest::Submit(_)))
        .count();
    assert_eq!(submits, order_ids.len());
    assert_eq!(sent_cancel_ids(&runner), order_ids);
    assert_eq!(recorded_cancel_ids(&runner), sent_cancel_ids(&runner));
    for record in runner.post_trade_sink.records() {
        if let PostTradeRecord::Action(action) = record
            && action.action_type == ActionType::Cancel
        {
            assert_eq!(action.trigger_type, ActionTriggerType::UnseededFeed);
            assert_eq!(action.bbo, monte_post_trade::BboRecord::default());
        }
    }
}

#[test]
fn actor_instrument_with_only_scalar_signal_waits_for_book_while_scalar_only_ref_seeds() {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:ext",
              "type": "Quoter",
              "valuation": "Expression:fair",
              "instrument": "EXT_MIX.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {
              "id": "ExternalScalar:local",
              "type": "ExternalScalar",
              "instrument": "EXT_MIX.MONUSDC",
              "key": "fair"
            },
            {
              "id": "ExternalScalar:macro",
              "type": "ExternalScalar",
              "instrument": "EXT_MACRO.BIAS",
              "key": "bias"
            },
            {
              "id": "Expression:fair",
              "type": "Expression",
              "expression": "s0 + s1",
              "signals": ["ExternalScalar:local", "ExternalScalar:macro"]
            }
          ],
          "feeds": [
            { "instrument": "EXT_MIX.MONUSDC" },
            { "instrument": "EXT_MACRO.BIAS" }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    let actor_inst = InstrumentId::from("EXT_MIX.MONUSDC");
    let macro_inst = InstrumentId::from("EXT_MACRO.BIAS");

    assert!(!engine.market_data.feeds[&actor_inst].seed_on_scalar());
    assert!(engine.market_data.feeds[&macro_inst].seed_on_scalar());

    // Leading None on scalar-only reference feed must not seed it.
    engine
        .on_market_data_packet(MarketDataPacket::scalar_update(
            monte_feed::ScalarUpdate::new(1, macro_inst.clone(), "bias", None),
        ))
        .unwrap();
    assert!(!engine.market_data.feed_is_valid(&macro_inst));

    // Finite scalar on the scalar-only reference feed seeds it.
    engine
        .on_market_data_packet(MarketDataPacket::scalar_update(
            monte_feed::ScalarUpdate::new(2, macro_inst.clone(), "bias", Some(0.5)),
        ))
        .unwrap();
    assert!(engine.market_data.feed_is_valid(&macro_inst));

    // Finite scalar on the actor's instrument must NOT seed it before a book
    // snapshot arrives, even though no book-subscribed signal watches it.
    let cycle = engine
        .on_market_data_packet(MarketDataPacket::scalar_update(
            monte_feed::ScalarUpdate::new(3, actor_inst.clone(), "fair", Some(100.0)),
        ))
        .unwrap();
    assert!(!engine.market_data.feed_is_valid(&actor_inst));
    assert!(!engine.feeds_valid());
    assert!(cycle.order_intents.is_empty());

    // Once the actor's book snapshot arrives, all feeds become valid and quoting starts.
    let seeded = engine
        .on_market_data_packet(MarketDataPacket::new(vec![
            monte_engine::MarketDataUpdate::book_snapshot(BookSnapshot::new(
                4,
                actor_inst.clone(),
                vec![FeedBookLevel::aggregate(99.5, 10_000.0)],
                vec![FeedBookLevel::aggregate(101.5, 10_000.0)],
            )),
        ]))
        .unwrap();
    assert!(engine.market_data.feed_is_valid(&actor_inst));
    assert!(engine.feeds_valid());
    assert_eq!(seeded.order_intents.len(), 2);
}

#[test]
fn group_fill_applies_inventory_and_fee_once_and_records_ambiguous_attribution() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut runner = runner_with_quotes_on(
        instrument,
        RuntimeBuildOptions::new(0.01),
        r#""price_change_mode": "modify", "post_only": true,"#,
    );
    let bid = runner
        .venue
        .requests()
        .iter()
        .find_map(|request| match request {
            OrderRequest::Submit(s) if s.side == Side::Buy => Some(s.internal_order_id.clone()),
            _ => None,
        })
        .unwrap();
    let engine = &mut runner.engine;
    let manager = &mut engine.order_manager;
    manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 6,
            internal_order_id: bid,
            venue_order_id: "v1".into(),
            transaction_hash: None,
        })
        .unwrap();
    let [a, _, b] = [99.4, 99.3, 99.4].map(|price| {
        manager
            .apply_intents(
                [OrderIntent::ModifyLimit {
                    actor_id: ActorId::from("Quoter:runner"),
                    instrument: InstrumentId::from(instrument),
                    side: Side::Buy,
                    price,
                    quantity: 1000.,
                }],
                7,
            )
            .unwrap()[0]
            .internal_order_id()
            .clone()
    });
    let group = vec![a, b];
    let trade = monte_execution::GroupFill {
        candidates: group.clone(),
        venue_order_id: "88".into(),
        fill_id: "t1".into(),
        liquidity: FillLiquidity::Passive,
        side: Side::Buy,
        price: 99.4,
        quantity: 10.,
        fee_quote: 0.01,
        transaction_hash: None,
    }
    .into_event(8);
    let mut events = vec![trade.clone(), trade];
    events.extend(group.iter().map(|id| OrderEvent::Expired {
        timestamp: 9,
        internal_order_id: id.clone(),
        transaction_hash: None,
    }));
    let cycles = engine.on_order_events(events).unwrap();
    let record = cycles[0].fill_record.as_ref().unwrap();
    assert_eq!(record.group_members.as_deref(), Some(group.as_slice()));
    assert_eq!(record.group_venue_order_id.as_ref().unwrap().as_str(), "88");
    assert!(!group.contains(&record.internal_order_id));
    assert_eq!(record.position_instr_after_fill, 10.);
    assert!(cycles[1].fill_record.is_none());
    assert_close(engine.strategy.state.quote_pnl, -994.01);
    assert_eq!(
        engine
            .strategy
            .position_for_instrument(&InstrumentId::from(instrument)),
        10.
    );
}

#[test]
fn batch_quote_hold_requires_current_orders_position_mode_and_valuation() {
    let order = |side, price| RestingOrder {
        internal_order_id: InternalOrderId::from(format!("resting-{price}")),
        side,
        price,
        price_slack: 0.0,
        remaining_quantity: 500.0,
        filled_quantity: 500.0,
        status: ActorOrderStatus::Resting,
        parent_internal_order_id: None,
        modify_group: None,
    };
    let (mut runtime, mut values) = side_valuation_runtime(
        100.0,
        true,
        vec![order(Side::Buy, 99.98), order(Side::Sell, 100.02)],
    );
    assert!(runtime.holds_quotes(&values));
    // Each side holds against its own valuation, and only while it is valid.
    let ask = SignalId::from("Midpoint:ask");
    for (value, is_valid, holds) in [
        (100.001, true, true),
        (100.001, false, false),
        (101.0, true, false),
        (100.0, true, true),
    ] {
        values.insert(ask.clone(), fair_value(value, is_valid));
        assert_eq!(runtime.holds_quotes(&values), holds, "{value} {is_valid}");
    }
    values.remove(&ask);
    assert!(!runtime.holds_quotes(&values));
    runtime.actors_mut()[0].ask_valuation = None;
    assert!(runtime.holds_quotes(&values));
    let id = SignalId::from("Midpoint:fair");
    values.insert(id.clone(), fair_value(100.001, true));
    assert!(runtime.holds_quotes(&values));
    values.insert(id.clone(), fair_value(100.001, false));
    assert!(!runtime.holds_quotes(&values));
    values.insert(id.clone(), fair_value(101.0, true));
    assert!(!runtime.holds_quotes(&values));
    values.insert(id, fair_value(100.0, true));
    assert!(runtime.holds_quotes(&values));
    runtime.state.mode = StrategyMode::Stopped;
    assert!(!runtime.holds_quotes(&values));
    runtime.state.mode = StrategyMode::Normal;
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), 100_000.0);
    assert!(!runtime.holds_quotes(&values));
    runtime.set_position_for_instrument(&"KURU1.MONUSDC".into(), 0.0);
    assert!(runtime.holds_quotes(&values));
    runtime.sync_resting_orders(&OrderManager::new("test"));
    assert!(!runtime.holds_quotes(&values));
}

fn unchanged_batch_cycle(engine: &mut StrategyEngine, at: u64) -> StrategyEngineCycle {
    let shared = &runner_with_two_resting_quotes(true).0.engine.market_data;
    let fair_values = shared.signal_snapshots_for(engine.fair_value_signal_ids());
    let books = shared.aggregate_books_for(engine.actor_instruments());
    let notification = SignalNotification {
        id: SignalId::from("Midpoint:fair"),
        update: SignalUpdate {
            value_dirty: true,
            validity_changed: false,
        },
    };
    let cycle = engine
        .on_shared_market_data_cycle(at, 0, &[notification], &fair_values, &books, shared)
        .unwrap();
    assert!(cycle.order_intents.is_empty());
    cycle
}

#[test]
fn empty_batch_prunes_ended_orders_on_the_retention_boundary() {
    let mut engine = runner_with_two_resting_quotes(true).0.engine;
    let manager = &mut engine.order_manager;
    let requests = manager
        .apply_intents([quoter_submit(Side::Buy, 90.0)], 7)
        .unwrap();
    let id = requests[0].internal_order_id().clone();
    manager
        .apply_order_event(OrderEvent::Rejected {
            timestamp: 8,
            internal_order_id: id.clone(),
            reason: RejectReason::Reverted("reverted".into()),
            transaction_hash: None,
        })
        .unwrap();
    let due = 8 + monte_execution::PRUNED_ORDER_RETENTION_NS;
    for at in [due - 1, due] {
        let cycle = unchanged_batch_cycle(&mut engine, at);
        assert!(cycle.order_requests.is_empty());
        assert!(cycle.action_records.is_empty());
        assert_eq!(engine.order_manager.live_order(&id).is_some(), at < due);
    }
}

#[test]
fn empty_batch_retries_rolled_back_and_rate_limited_cancels() {
    for reason in [
        RejectReason::BatchRolledBack,
        RejectReason::RateLimited("wait".into()),
    ] {
        let (runner, ids) = runner_with_two_resting_quotes(true);
        let mut engine = runner.engine;
        let id = &ids[0];
        let event = OrderEvent::CancelRejected {
            timestamp: 7,
            internal_order_id: id.clone(),
            reason,
            transaction_hash: None,
        };
        engine
            .cancel_recovery
            .record_event(&event, &engine.order_manager);
        let order = engine.order_manager.live_order(id).unwrap();
        engine
            .rate_limit_backoff
            .record_event(&event, order, 7, false);
        let cycle = unchanged_batch_cycle(&mut engine, 250_000_007);
        assert!(matches!(cycle.order_requests.as_slice(),
            [OrderRequest::Cancel(request)] if &request.internal_order_id == id));
        assert_eq!(cycle.action_records.len(), 1);
    }
}

#[cfg(feature = "profiling")]
#[test]
fn empty_batch_skips_order_processing_after_submit_backoff() {
    let (runner, ids) = runner_with_two_resting_quotes(true);
    let mut engine = runner.engine;
    let id = &ids[0];
    let event = OrderEvent::Rejected {
        timestamp: 7,
        internal_order_id: id.clone(),
        reason: RejectReason::RateLimited("wait".into()),
        transaction_hash: None,
    };
    let order = engine.order_manager.live_order(id).unwrap();
    engine
        .rate_limit_backoff
        .record_event(&event, order, 7, false);
    let due = engine.rate_limit_backoff.next_deadline_ns().unwrap();
    unchanged_batch_cycle(&mut engine, due);

    engine.set_profiling_enabled(true);
    let cycle = unchanged_batch_cycle(&mut engine, due + 1);
    assert!(cycle.order_requests.is_empty());
    assert_eq!(engine.profile.collect_cycle.count, 1);
    assert_eq!(engine.profile.order_manager_apply_intents.count, 0);
}

#[test]
fn missing_valuation_does_not_block_a_protective_cancel() {
    let mut runner = runner_with_two_pending_quotes(
        RuntimeBuildOptions::new(0.01)
            .with_strategy_id("Strategy:runner")
            .with_cancel_identifier(CancelOrderIdentifier::VenueOrderId),
    );
    let id = runner.venue.requests()[0].internal_order_id().clone();
    let gap = runner
        .cancel_all_for_invalid_feed(6, ActionTriggerType::FeedGap)
        .unwrap();
    assert!(gap.order_requests.is_empty());
    let cycle = runner
        .on_order_event_with_context(
            OrderEvent::Accepted {
                timestamp: 7,
                internal_order_id: id.clone(),
                venue_order_id: "77".into(),
                transaction_hash: None,
            },
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .unwrap();
    assert!(
        matches!(runner.venue.requests().last(), Some(OrderRequest::Cancel(c)) if c.internal_order_id == id)
    );
    assert_eq!(cycle.action_records.len(), 1);
    let record = &cycle.action_records[0];
    assert_eq!(record.internal_order_id.as_ref(), Some(&id));
    assert!(!record.fair_value_is_valid);
    assert!(!record.top_level_signals[0].is_valid);
}

#[test]
fn feed_gap_cancels_keep_their_decision_context() {
    let mut runner = runner_with_two_pending_quotes(
        RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:runner"),
    );
    #[cfg(feature = "profiling")]
    runner.engine.set_profiling_enabled(true);
    let cycle = runner
        .cancel_all_for_invalid_feed(6, ActionTriggerType::FeedGap)
        .unwrap();
    assert_eq!(cycle.action_records.len(), 2);
    assert_eq!(runner.venue.requests().len(), 4);
    for record in cycle.action_records {
        assert_eq!(record.action_type, ActionType::Cancel);
        assert_eq!(record.trigger_type, ActionTriggerType::FeedGap);
        assert_eq!(record.fair_value, 100.5);
        assert!(record.price.is_some());
    }
    #[cfg(feature = "profiling")]
    {
        let profile = &runner.engine.profile;
        assert_eq!(profile.action_snapshot_capture.count, 1);
        assert_eq!(profile.action_records_after_send.count, 1);
        assert_eq!(profile.action_records, profile.action_records_after_send);
    }
}
