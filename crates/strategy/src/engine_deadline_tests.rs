use super::*;
use crate::{DrawdownParams, RuntimeBuildOptions, StrategyState};
use monte_core::{Side, VenueOrderId};
use monte_engine::{BookSnapshot, live_feed_health::FeedSilence};
use monte_execution::OrderRequest;
use monte_feed::{BookUpdate, FeedBookLevel};
use monte_signals::SignalRegistry;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const RESUME_DELAY_NS: Timestamp = 5_000_000_000;

/// A quoter on KURU valued off REF's midpoint, which is also its PnL mark,
/// with a 5 s resume delay.
fn engine() -> StrategyEngine {
    engine_with_trading_hours(None)
}

/// [`engine`], with `trading_hours` set to this JSON when given.
fn engine_with_trading_hours(trading_hours: Option<&str>) -> StrategyEngine {
    let mut config_json: serde_json::Value = serde_json::from_str(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:test",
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
            {"id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC"}
          ],
          "feeds": [{"instrument": "KURU1.MONUSDC"}, {"instrument": "REF.MONUSDC"}],
          "pnl_mark_signal": "Midpoint:fair",
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 5
          }
        }
        "#,
    )
    .unwrap();
    if let Some(trading_hours) = trading_hours {
        config_json["trading_hours"] = serde_json::from_str(trading_hours).unwrap();
    }
    let config = StrategyConfig::from_json(&config_json.to_string()).unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    // Seeded empty, as a recorder's first snapshot can be, then built up.
    for instrument in ["KURU1.MONUSDC", "REF.MONUSDC"] {
        engine.market_data.on_book_snapshot(BookSnapshot::new(
            0,
            instrument,
            vec![FeedBookLevel::aggregate(1.0, 1.0)],
            vec![FeedBookLevel::aggregate(2.0, 1.0)],
        ));
        for (side, price) in [(Side::Buy, 1.0), (Side::Sell, 2.0)] {
            engine
                .market_data
                .on_book_update(instrument, BookUpdate::new(0, side, price, 1.0, 0.0));
        }
    }
    for (instrument, side, price) in [
        ("REF.MONUSDC", Side::Buy, 99.0),
        ("REF.MONUSDC", Side::Sell, 101.0),
        ("KURU1.MONUSDC", Side::Buy, 99.0),
        ("KURU1.MONUSDC", Side::Sell, 101.0),
    ] {
        engine
            .on_market_data_packet(MarketDataPacket::book_update(
                instrument,
                BookUpdate::new(1, side, price, 0.0, 10_000.0),
            ))
            .unwrap();
    }
    engine
}

fn ref_ask(
    engine: &mut StrategyEngine,
    timestamp: Timestamp,
    quantity: f64,
) -> StrategyEngineCycle {
    engine
        .on_market_data_packet(MarketDataPacket::book_update(
            "REF.MONUSDC",
            BookUpdate::new(timestamp, Side::Sell, 101.0, quantity, 10_000.0),
        ))
        .unwrap()
}

fn submits(cycle: &StrategyEngineCycle) -> usize {
    cycle
        .order_requests
        .iter()
        .filter(|request| matches!(request, OrderRequest::Submit(_)))
        .count()
}

/// Paused from the start, while REF's book was one-sided, and valid since its
/// ask arrived at 1 ns; a packet at 3 s that moves nothing leaves it paused.
fn paused_with_marks_valid_since_1ns() -> StrategyEngine {
    let mut engine = engine();
    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    assert_eq!(engine.strategy.state.pnl_marks_valid_since, Some(1));

    let cycle = ref_ask(&mut engine, 3_000_000_000, 10_000.0);
    assert_eq!(submits(&cycle), 0);
    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    engine
}

#[test]
fn a_deadline_cycle_resumes_a_paused_strategy_at_its_deadline() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let deadline_ns = 1 + RESUME_DELAY_NS;
    assert_eq!(engine.next_deadline_ns(), Some(deadline_ns));

    let cycle = engine
        .on_deadline(deadline_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();

    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);
    assert!(submits(&cycle) > 0, "the resumed strategy quotes");
    assert!(cycle.action_records.iter().all(|record| record.trigger_type
        == ActionTriggerType::PnlMarkResume
        && record.timestamp == deadline_ns));
    assert_eq!(engine.market_data.now_ns(), deadline_ns);
    assert_eq!(engine.next_deadline_ns(), None);
}

/// A deadline cycle before the resume deadline, such as a live feed hold
/// released, neither resumes nor uses up the deadline still to come.
#[test]
fn an_earlier_deadline_cycle_leaves_the_resume_pending() {
    let mut engine = paused_with_marks_valid_since_1ns();

    engine
        .on_deadline(4_000_000_000, ActionTriggerType::FeedHoldReleased)
        .unwrap();

    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    assert_eq!(engine.next_deadline_ns(), Some(1 + RESUME_DELAY_NS));
}

/// Once a deadline cycle has run for a deadline it is not reported again, even
/// while the state still holds it, so a cycle that could not clear it is never
/// run for it over and over.
#[test]
fn a_deadline_is_not_reported_once_a_cycle_ran_for_it() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let deadline_ns = 1 + RESUME_DELAY_NS;

    engine.serve_deadline(deadline_ns);

    assert_eq!(
        engine.strategy.state.pnl_mark_resume_deadline_ns(),
        Some(deadline_ns)
    );
    assert_eq!(engine.next_deadline_ns(), None);
}

const SECOND_NS: Timestamp = 1_000_000_000;

/// Trading hours from 10 s to 20 s past midnight UTC: the engine's packets,
/// at a few nanoseconds past the Unix epoch, start outside them.
const TEN_TO_TWENTY_SECONDS: &str =
    r#"{"time_zone": "UTC", "start": "00:00:10", "end": "00:00:20"}"#;

fn cancels(cycle: &StrategyEngineCycle) -> usize {
    cycle
        .order_requests
        .iter()
        .filter(|request| matches!(request, OrderRequest::Cancel(_)))
        .count()
}

#[test]
fn trading_hours_hold_orders_until_they_open_and_cancel_when_they_close() {
    let mut engine = engine_with_trading_hours(Some(TEN_TO_TWENTY_SECONDS));
    assert_eq!(
        engine.strategy.state.mode,
        StrategyMode::NormalOutsideTradingHours
    );
    // The marks have been valid since 1 ns, so the resume delay has run out by
    // 6 s; outside trading hours that changes nothing.
    let cycle = ref_ask(&mut engine, 6 * SECOND_NS, 10_000.0);
    assert_eq!(submits(&cycle), 0);
    assert_eq!(
        engine.strategy.state.mode,
        StrategyMode::NormalOutsideTradingHours
    );
    assert_eq!(
        engine.next_deadline(),
        Some((10 * SECOND_NS, ActionTriggerType::TradingHours))
    );

    let open = 10 * SECOND_NS;
    let trigger = engine.deadline_trigger_at(open);
    let cycle = engine.on_deadline(open, trigger).unwrap();
    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);
    assert!(submits(&cycle) > 0, "the strategy quotes once they open");
    assert!(
        cycle
            .action_records
            .iter()
            .all(|record| record.trigger_type == ActionTriggerType::TradingHours)
    );
    assert_eq!(
        engine.next_deadline(),
        Some((20 * SECOND_NS, ActionTriggerType::TradingHours))
    );
    // The venue acknowledges the orders, so they can be cancelled.
    for request in cycle.order_requests.clone() {
        let OrderRequest::Submit(submit) = request else {
            continue;
        };
        engine
            .on_order_event(OrderEvent::Accepted {
                timestamp: 11 * SECOND_NS,
                internal_order_id: submit.internal_order_id.clone(),
                venue_order_id: VenueOrderId::from(submit.internal_order_id.as_str()),
                transaction_hash: None,
            })
            .unwrap();
    }

    let close = 20 * SECOND_NS;
    let cycle = engine
        .on_deadline(close, engine.deadline_trigger_at(close))
        .unwrap();
    assert_eq!(
        engine.strategy.state.mode,
        StrategyMode::NormalOutsideTradingHours
    );
    assert_eq!(submits(&cycle), 0);
    assert!(cancels(&cycle) > 0, "closing cancels the resting orders");
    assert_eq!(
        engine
            .strategy
            .state
            .take_mode_changes()
            .iter()
            .map(|change| (change.to, change.reason.as_str()))
            .collect::<Vec<_>>(),
        vec![
            // Paused while REF's book was one-sided, before the first cycle
            // looked at the trading hours.
            (StrategyMode::NormalPaused, "PnL marks invalid"),
            (
                StrategyMode::NormalOutsideTradingHours,
                "outside trading hours"
            ),
            (StrategyMode::Normal, "inside trading hours"),
            (
                StrategyMode::NormalOutsideTradingHours,
                "outside trading hours"
            ),
        ]
    );
    // The next day's window.
    assert_eq!(
        engine.next_deadline_ns(),
        Some(86_400 * SECOND_NS + 10 * SECOND_NS)
    );
}

/// Trading hours that open before the PnL marks have been valid for the
/// resume delay open paused, and the resume follows at its own deadline.
#[test]
fn trading_hours_opening_before_the_resume_delay_open_paused() {
    let mut engine = engine_with_trading_hours(Some(
        r#"{"time_zone": "UTC", "start": "00:00:03", "end": "00:00:20"}"#,
    ));
    let open = 3 * SECOND_NS;
    let cycle = engine
        .on_deadline(open, engine.deadline_trigger_at(open))
        .unwrap();
    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    assert_eq!(submits(&cycle), 0);
    assert_eq!(
        engine.next_deadline(),
        Some((1 + RESUME_DELAY_NS, ActionTriggerType::PnlMarkResume))
    );
}

/// An operator setting `Normal` or `ReducePosition` outside trading hours
/// gets the outside-trading-hours mode at the next cycle; `Stopped` stays.
#[test]
fn modes_set_outside_trading_hours_wait_for_them() {
    let mut engine = engine_with_trading_hours(Some(TEN_TO_TWENTY_SECONDS));
    for (set, expected) in [
        (
            StrategyMode::Normal,
            StrategyMode::NormalOutsideTradingHours,
        ),
        (
            StrategyMode::ReducePosition,
            StrategyMode::ReducePositionOutsideTradingHours,
        ),
        (StrategyMode::Stopped, StrategyMode::Stopped),
    ] {
        engine.strategy.state.set_mode(
            set,
            ModeChangeCause::ControlCommand,
            "set by control command",
        );
        let cycle = engine.on_manual_control(2 * SECOND_NS).unwrap();
        assert_eq!(engine.strategy.state.mode, expected, "set {set:?}");
        assert_eq!(submits(&cycle), 0, "set {set:?}");
    }
    // Stopped stays Stopped when trading hours open.
    engine
        .on_deadline(10 * SECOND_NS, ActionTriggerType::TradingHours)
        .unwrap();
    assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
}

#[test]
fn drawdown_outside_trading_hours_reduces_without_trading() {
    let mut state = StrategyState::new(100.0, 0.0, DrawdownParams::new(50.0, 0.0))
        .with_trading_hours(serde_json::from_str(TEN_TO_TWENTY_SECONDS).unwrap());
    state.apply_trading_hours(SECOND_NS);
    assert_eq!(state.mode, StrategyMode::NormalOutsideTradingHours);

    state.mark_to_position_value_at(100.0, -60.0, 0.0, 2 * SECOND_NS);
    state.apply_trading_hours(2 * SECOND_NS);
    assert_eq!(state.mode, StrategyMode::ReducePositionOutsideTradingHours);

    state.apply_trading_hours(10 * SECOND_NS);
    assert_eq!(state.mode, StrategyMode::ReducePosition);
}

/// A Quoter whose submits a venue refused over its rate limit quotes again in
/// the cycle that comes due when the mute ends, though no packet arrives to
/// prompt it.
#[test]
fn a_deadline_cycle_quotes_again_when_a_rate_limit_mute_ends() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    let cycle = engine
        .on_deadline(resumed_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();
    assert!(submits(&cycle) > 0);
    for request in &cycle.order_requests {
        engine
            .on_order_event(OrderEvent::Rejected {
                timestamp: resumed_ns,
                internal_order_id: request.internal_order_id().clone(),
                reason: monte_execution::RejectReason::RateLimited("rate limited".to_owned()),
                transaction_hash: None,
            })
            .unwrap();
    }
    let mute_end_ns = resumed_ns + 1_000_000_000;
    assert_eq!(
        engine.next_deadline(),
        Some((mute_end_ns, ActionTriggerType::RateLimitBackoff))
    );

    let cycle = engine
        .on_deadline(mute_end_ns, ActionTriggerType::RateLimitBackoff)
        .unwrap();

    assert!(submits(&cycle) > 0, "the Quoter quotes again");
    assert!(
        cycle
            .action_records
            .iter()
            .all(|record| record.trigger_type == ActionTriggerType::RateLimitBackoff)
    );
    assert_eq!(engine.next_deadline_ns(), None);
}

fn accept_all_submits(
    engine: &mut StrategyEngine,
    cycle: &StrategyEngineCycle,
    timestamp: Timestamp,
) {
    for request in cycle.order_requests.clone() {
        let OrderRequest::Submit(submit) = request else {
            continue;
        };
        engine
            .on_order_event(OrderEvent::Accepted {
                timestamp,
                internal_order_id: submit.internal_order_id.clone(),
                venue_order_id: VenueOrderId::from(submit.internal_order_id.as_str()),
                transaction_hash: None,
            })
            .unwrap();
    }
}

fn empty_snapshot(timestamp: Timestamp, instrument: &str) -> MarketDataPacket {
    MarketDataPacket::book_snapshot(BookSnapshot::new(
        timestamp,
        instrument,
        Vec::<FeedBookLevel>::new(),
        Vec::<FeedBookLevel>::new(),
    ))
}

/// An empty snapshot on a feed the strategy needs cancels every resting
/// order, which would otherwise rest at the old prices while no Actor runs,
/// and a later stop has nothing left to cancel.
#[test]
fn manual_stop_cancels_resting_orders_while_feed_is_unseeded() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    let quote_cycle = engine
        .on_deadline(resumed_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();
    assert_eq!(submits(&quote_cycle), 2);
    accept_all_submits(&mut engine, &quote_cycle, resumed_ns + 1);

    // An empty snapshot on the quoted feed unseeds it without invalidating the
    // reference feed's PnL mark, so the strategy stays in `Normal`.
    let unseed_cycle = engine
        .on_market_data_packet(empty_snapshot(resumed_ns + 2, "KURU1.MONUSDC"))
        .unwrap();
    assert!(!engine.feeds_valid());
    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);
    assert_eq!(submits(&unseed_cycle), 0);
    assert_eq!(cancels(&unseed_cycle), 2);
    assert!(
        unseed_cycle
            .action_records
            .iter()
            .all(|record| record.trigger_type == ActionTriggerType::UnseededFeed)
    );

    // Orders are now PendingCancel, so neither a later packet nor the stop
    // re-cancels them.
    let still_unseeded = engine
        .on_market_data_packet(empty_snapshot(resumed_ns + 3, "KURU1.MONUSDC"))
        .unwrap();
    assert_eq!(cancels(&still_unseeded), 0);
    engine.strategy.state.set_mode(
        StrategyMode::Stopped,
        ModeChangeCause::ControlCommand,
        "set by control command",
    );
    let stop_cycle = engine.on_manual_control(resumed_ns + 4).unwrap();
    assert_eq!(engine.strategy.state.mode, StrategyMode::Stopped);
    assert_eq!(submits(&stop_cycle), 0);
    assert_eq!(cancels(&stop_cycle), 0);
}

/// A trading-hours close boundary while a feed is unseeded quotes nothing:
/// the feed emptying already cancelled the resting orders.
#[test]
fn trading_hours_close_cancels_resting_orders_while_feed_is_unseeded() {
    let mut engine = engine_with_trading_hours(Some(TEN_TO_TWENTY_SECONDS));
    let open = 10 * SECOND_NS;
    let open_cycle = engine
        .on_deadline(open, engine.deadline_trigger_at(open))
        .unwrap();
    assert_eq!(submits(&open_cycle), 2);
    accept_all_submits(&mut engine, &open_cycle, 11 * SECOND_NS);

    let unseed_cycle = engine
        .on_market_data_packet(empty_snapshot(15 * SECOND_NS, "KURU1.MONUSDC"))
        .unwrap();
    assert!(!engine.feeds_valid());
    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);
    assert_eq!(cancels(&unseed_cycle), 2, "the empty feed cancels them");

    let close = 20 * SECOND_NS;
    let close_cycle = engine
        .on_deadline(close, engine.deadline_trigger_at(close))
        .unwrap();
    assert_eq!(
        engine.strategy.state.mode,
        StrategyMode::NormalOutsideTradingHours
    );
    assert_eq!(submits(&close_cycle), 0);
    assert_eq!(cancels(&close_cycle), 0, "already cancelled");
}

/// Switching to `ReducePosition` while a feed is unseeded leaves no order
/// live: the feed emptying already cancelled them, and nothing requotes.
#[test]
fn manual_reduce_position_cancels_resting_orders_while_feed_is_unseeded() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    let quote_cycle = engine
        .on_deadline(resumed_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();
    assert_eq!(submits(&quote_cycle), 2);
    accept_all_submits(&mut engine, &quote_cycle, resumed_ns + 1);

    let unseed_cycle = engine
        .on_market_data_packet(empty_snapshot(resumed_ns + 2, "KURU1.MONUSDC"))
        .unwrap();
    assert!(!engine.feeds_valid());
    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);
    assert_eq!(cancels(&unseed_cycle), 2, "the empty feed cancels them");

    engine.strategy.state.set_mode(
        StrategyMode::ReducePosition,
        ModeChangeCause::ControlCommand,
        "set by control command",
    );
    let reduce_cycle = engine.on_manual_control(resumed_ns + 3).unwrap();
    assert_eq!(engine.strategy.state.mode, StrategyMode::ReducePosition);
    assert_eq!(submits(&reduce_cycle), 0);
    assert_eq!(cancels(&reduce_cycle), 0, "already cancelled");
}

/// An empty book snapshot on the PnL-mark feed both unseeds the feed and pauses
/// the strategy; resting orders must be cancelled in that cycle.
#[test]
fn invalid_pnl_mark_pause_cancels_resting_orders_when_empty_snapshot_unseeds_feed() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    let quote_cycle = engine
        .on_deadline(resumed_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();
    assert_eq!(submits(&quote_cycle), 2);
    accept_all_submits(&mut engine, &quote_cycle, resumed_ns + 1);

    let pause_cycle = engine
        .on_market_data_packet(empty_snapshot(resumed_ns + 2, "REF.MONUSDC"))
        .unwrap();
    assert!(!engine.feeds_valid());
    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    assert_eq!(submits(&pause_cycle), 0);
    assert_eq!(cancels(&pause_cycle), 2);
    assert_eq!(pause_cycle.action_records.len(), 2);
    assert!(
        pause_cycle
            .action_records
            .iter()
            .all(|record| record.trigger_type == ActionTriggerType::MarketData)
    );
}

/// An Actor that keeps what it learns of its orders, as a ledger would, and
/// counts the times it is asked to evaluate.
struct LedgerActor {
    id: ActorId,
    fills: Arc<Mutex<Vec<f64>>>,
    evaluations: Arc<AtomicUsize>,
}

impl monte_actors::Actor for LedgerActor {
    fn id(&self) -> &ActorId {
        &self.id
    }

    fn on_signal_update(&self, _ctx: &monte_actors::ActorContext) -> Vec<OrderIntent> {
        self.evaluations.fetch_add(1, Ordering::SeqCst);
        Vec::new()
    }

    fn on_signal_valid_update(&self, _ctx: &monte_actors::ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }

    fn on_order_event(
        &self,
        _ctx: &monte_actors::ActorContext,
        event: &ActorOrderEvent,
    ) -> Vec<OrderIntent> {
        if let ActorOrderEventKind::Filled { quantity, .. } = &event.event {
            self.fills.lock().unwrap().push(*quantity);
        }
        // Whatever it returns while quoting is held is dropped.
        vec![OrderIntent::SubmitIoc {
            actor_id: self.id.clone(),
            instrument: event.instrument.clone(),
            side: Side::Sell,
            limit_price: 100.0,
            quantity: 1.0,
        }]
    }
}

/// The engine's quoted Actor swapped for a [`LedgerActor`] of the same id.
fn install_ledger_actor(engine: &mut StrategyEngine) -> (Arc<Mutex<Vec<f64>>>, Arc<AtomicUsize>) {
    let fills = Arc::new(Mutex::new(Vec::new()));
    let evaluations = Arc::new(AtomicUsize::new(0));
    let slot = &mut engine.strategy.actors_mut()[0];
    slot.actor = Box::new(LedgerActor {
        id: slot.actor.id().clone(),
        fills: Arc::clone(&fills),
        evaluations: Arc::clone(&evaluations),
    });
    (fills, evaluations)
}

/// Quotes, accepts the quotes, installs a [`LedgerActor`], and returns what
/// a fill of the first quote needs.
fn quoted_with_ledger_actor() -> (
    StrategyEngine,
    (Arc<Mutex<Vec<f64>>>, Arc<AtomicUsize>),
    OrderEvent,
) {
    let mut engine = paused_with_marks_valid_since_1ns();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    let quote_cycle = engine
        .on_deadline(resumed_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();
    assert_eq!(submits(&quote_cycle), 2);
    accept_all_submits(&mut engine, &quote_cycle, resumed_ns + 1);
    let submit = quote_cycle
        .order_requests
        .iter()
        .find_map(|request| match request {
            OrderRequest::Submit(submit) => Some(submit.clone()),
            _ => None,
        })
        .unwrap();
    let ledger = install_ledger_actor(&mut engine);
    let fill = OrderEvent::Filled {
        timestamp: resumed_ns + 10,
        internal_order_id: submit.internal_order_id,
        fill_id: "fill-1".to_owned(),
        liquidity: monte_execution::FillLiquidity::Passive,
        side: submit.side,
        price: submit.price,
        quantity: 1.0,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    };
    (engine, ledger, fill)
}

/// While a feed the strategy needs is crossed, nothing quotes and every order
/// is cancelled, but a fill still reaches the Actor that placed the order: it
/// may be the only place that keeps it.
#[test]
fn a_fill_while_a_needed_feed_is_crossed_still_reaches_its_actor() {
    let (mut engine, (fills, evaluations), fill) = quoted_with_ledger_actor();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    // A bid above the 101 ask crosses the quoted book.
    engine
        .on_market_data_packet(MarketDataPacket::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(resumed_ns + 5, Side::Buy, 101.5, 0.0, 10_000.0),
        ))
        .unwrap();
    assert!(!engine.feeds_valid());
    let evaluated = evaluations.load(Ordering::SeqCst);

    let cycle = engine.on_order_event(fill).unwrap();

    assert_eq!(
        *fills.lock().unwrap(),
        [1.0],
        "the Actor learns of the fill"
    );
    assert_eq!(
        evaluations.load(Ordering::SeqCst),
        evaluated,
        "the Actor is not woken to quote"
    );
    assert!(
        cycle
            .order_requests
            .iter()
            .all(|request| matches!(request, OrderRequest::Cancel(_))),
        "only cancels go out while the feed is held, got {:?}",
        cycle.order_requests
    );
}

/// The same when the feed has no levels, which leaves its book unseeded and
/// an Actor with no book to run against.
#[test]
fn a_fill_while_a_needed_feed_is_unseeded_still_reaches_its_actor() {
    let (mut engine, (fills, evaluations), fill) = quoted_with_ledger_actor();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    engine
        .on_market_data_packet(empty_snapshot(resumed_ns + 5, "KURU1.MONUSDC"))
        .unwrap();
    assert!(!engine.feeds_valid());
    let evaluated = evaluations.load(Ordering::SeqCst);

    let cycle = engine.on_order_event(fill).unwrap();

    assert_eq!(
        *fills.lock().unwrap(),
        [1.0],
        "the Actor learns of the fill"
    );
    assert_eq!(
        evaluations.load(Ordering::SeqCst),
        evaluated,
        "the Actor is not woken to quote"
    );
    assert!(
        cycle
            .order_requests
            .iter()
            .all(|request| matches!(request, OrderRequest::Cancel(_))),
        "only cancels go out while the feed is held, got {:?}",
        cycle.order_requests
    );
}

/// The internal order IDs of a cycle's cancels and of its cancel action records.
fn cancel_ids(cycle: &StrategyEngineCycle) -> (Vec<String>, Vec<String>) {
    let requests = cycle
        .order_requests
        .iter()
        .filter_map(|request| match request {
            OrderRequest::Cancel(cancel) => Some(cancel.internal_order_id.to_string()),
            _ => None,
        })
        .collect();
    let records = cycle
        .action_records
        .iter()
        .filter(|record| record.action_type == monte_post_trade::ActionType::Cancel)
        .filter_map(|record| record.internal_order_id.as_ref().map(ToString::to_string))
        .collect();
    (requests, records)
}

/// Losing the quoted book must still record each cancel without a BBO.
#[test]
fn cancels_while_the_quoted_book_is_empty_each_write_an_action_record() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let resumed_ns = 1 + RESUME_DELAY_NS;
    let quote_cycle = engine
        .on_deadline(resumed_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();
    assert_eq!(submits(&quote_cycle), 2);
    accept_all_submits(&mut engine, &quote_cycle, resumed_ns + 1);

    let unseed_cycle = engine
        .on_market_data_packet(empty_snapshot(resumed_ns + 2, "KURU1.MONUSDC"))
        .unwrap();
    assert_eq!(submits(&unseed_cycle), 0);
    assert_eq!(unseed_cycle.action_records.len(), 2);
    let (requested, recorded) = cancel_ids(&unseed_cycle);
    assert_eq!(requested.len(), 2);
    assert_eq!(recorded, requested);
    for record in &unseed_cycle.action_records {
        assert_eq!(record.bbo, monte_post_trade::BboRecord::default());
    }
}

const MATURING: &str = "PENDLELOB.143.PT_AAA_14JAN2027_AAAAAA";
const MATURITY: Timestamp = 1_799_884_800_000_000_000;

fn maturing_book(instrument: &str, timestamp: Timestamp) -> MarketDataPacket {
    MarketDataPacket::book_snapshot(BookSnapshot::new(
        timestamp,
        instrument,
        vec![FeedBookLevel::aggregate(0.98, 10_000.0)],
        vec![FeedBookLevel::aggregate(0.99, 10_000.0)],
    ))
}

/// One Quoter on a maturing market and two on KURU, one of them valued off
/// the maturing market, a second before its maturity.
fn engine_before_maturity() -> (StrategyEngine, FeedSilence) {
    let quoter = |id: &str, valuation: &str, instrument: &str| {
        serde_json::json!({
            "id": id, "type": "Quoter", "valuation": valuation, "instrument": instrument,
            "quantity": 100, "iterations_widen": 50, "iterations_max": 100,
            "baseline_edge_bps": 2, "prop_skew_entry": 0.5, "prop_skew_exit": 0.25,
            "prop_maintain": 0.3
        })
    };
    let config = serde_json::json!({
        "actors": [
            quoter("Quoter:maturing", "Midpoint:maturing", MATURING),
            quoter("Quoter:other", "Midpoint:other", "KURU1.MONUSDC"),
            quoter("Quoter:priced_off", "Midpoint:maturing", "KURU1.MONUSDC"),
        ],
        "signals": [
            {"id": "Midpoint:maturing", "type": "Midpoint", "instrument": MATURING},
            {"id": "Midpoint:other", "type": "Midpoint", "instrument": "KURU1.MONUSDC"}
        ],
        "feeds": [{"instrument": MATURING}, {"instrument": "KURU1.MONUSDC"}],
        "pnl_mark_signal": {
            MATURING: "Midpoint:maturing",
            "KURU1.MONUSDC": "Midpoint:other"
        },
        "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
        }
    });
    let config = StrategyConfig::from_json(&config.to_string()).unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.0001),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut silence = FeedSilence::new(Default::default(), BTreeMap::new());
    let mut submitted = 0;
    for instrument in [MATURING, "KURU1.MONUSDC"] {
        let at = MATURITY - 1_000_000_000;
        let packet = maturing_book(instrument, at);
        silence.heard_direct(&engine.market_data, packet.instrument(), &packet, at);
        submitted += submits(&engine.on_market_data_packet(packet).unwrap());
    }
    assert_eq!(submitted, 6, "each Quoter has a bid and an ask");
    (engine, silence)
}

fn actors_of(cycle: &StrategyEngineCycle, submits: bool) -> BTreeSet<String> {
    (cycle.order_requests.iter())
        .filter_map(|request| match request {
            OrderRequest::Submit(request) if submits => Some(request.actor_id.to_string()),
            OrderRequest::Cancel(request) if !submits => Some(request.actor_id.to_string()),
            _ => None,
        })
        .collect()
}

/// A matured market ends its own Actor and the one it prices, and no other.
#[test]
fn maturity_stops_only_the_actors_that_depend_on_the_market() {
    let (mut engine, mut silence) = engine_before_maturity();
    // Half a minute of silence, which would hold any other feed.
    let after = MATURITY + 40_000_000_000;
    let kuru = maturing_book("KURU1.MONUSDC", after);
    silence.heard_direct(&engine.market_data, kuru.instrument(), &kuru, after);
    assert_eq!(silence.hold_silent(&mut engine.market_data, after), []);
    assert!(engine.feeds_valid());

    let cycle = engine.on_market_data_packet(kuru).unwrap();
    assert_eq!(
        actors_of(&cycle, false),
        ["Quoter:priced_off".to_owned()].into()
    );
    assert_eq!(engine.strategy.effective_mode(), StrategyMode::Normal);

    // The book of the other market moves, and only its own Quoter follows.
    let moved = MarketDataPacket::book_snapshot(BookSnapshot::new(
        after + 1,
        "KURU1.MONUSDC",
        vec![FeedBookLevel::aggregate(1.08, 10_000.0)],
        vec![FeedBookLevel::aggregate(1.09, 10_000.0)],
    ));
    let cycle = engine.on_market_data_packet(moved).unwrap();
    assert_eq!(actors_of(&cycle, true), ["Quoter:other".to_owned()].into());
}

/// An emptied book no longer holds the strategy once its market has matured.
#[test]
fn an_empty_book_of_a_matured_market_does_not_hold_the_strategy() {
    let (mut engine, mut silence) = engine_before_maturity();
    let none = Vec::<FeedBookLevel>::new;
    let empty = BookSnapshot::new(MATURITY, MATURING, none(), none());
    engine
        .on_market_data_packet(MarketDataPacket::book_snapshot(empty))
        .unwrap();
    assert!(!engine.feeds_valid());
    assert_eq!(engine.unseeded_feeds(), [&InstrumentId::from(MATURING)]);
    silence.end_matured(&mut engine.market_data, MATURITY);
    assert!(engine.feeds_valid());
    assert!(engine.unseeded_feeds().is_empty());
}
