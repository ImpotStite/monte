use super::*;
use crate::RuntimeBuildOptions;
use monte_core::{Side, VenueOrderId};
use monte_engine::BookSnapshot;
use monte_execution::{OrderEvent, OrderRequest};
use monte_feed::{BookUpdate, FeedBookLevel};
use monte_signals::{SignalRegistry, SignalValue};

const QUOTED: &str = "KURU1.MONUSDC";
const WHOLE: &str = "Microprice:whole";
const WITHOUT_OURS: &str = "Microprice:without_ours";
const MIDPOINT_WITHOUT_OURS: &str = "Midpoint:without_ours";
const BEST_BID_WITHOUT_OURS: &str = "BookField:best_bid_without_ours";
const DEPTH_PRICE_WITHOUT_OURS: &str = "PriceForNotional:without_ours";

/// A quoter on KURU valued off REF's midpoint, with two microprices of
/// KURU's book, one whole and one without our orders, and the midpoint, best
/// bid and depth price without them.
fn engine(feeds_show_own_orders: bool) -> StrategyEngine {
    let config = StrategyConfig::from_json(&format!(
        r#"
        {{
          "actors": [
            {{
              "id": "Quoter:test",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "{QUOTED}",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }}
          ],
          "signals": [
            {{ "id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC" }},
            {{ "id": "{WHOLE}", "type": "Microprice", "instrument": "{QUOTED}" }},
            {{
              "id": "{WITHOUT_OURS}",
              "type": "Microprice",
              "instrument": "{QUOTED}",
              "exclude_own_orders": true
            }},
            {{
              "id": "{MIDPOINT_WITHOUT_OURS}",
              "type": "Midpoint",
              "instrument": "{QUOTED}",
              "exclude_own_orders": true
            }},
            {{
              "id": "{BEST_BID_WITHOUT_OURS}",
              "type": "BookField",
              "instrument": "{QUOTED}",
              "side": "bid",
              "field": "price",
              "level": 0,
              "exclude_own_orders": true
            }},
            {{
              "id": "{DEPTH_PRICE_WITHOUT_OURS}",
              "type": "PriceForNotional",
              "instrument": "{QUOTED}",
              "target_notional": 100000,
              "exclude_own_orders": true
            }}
          ],
          "feeds": [
            {{ "instrument": "{QUOTED}" }},
            {{ "instrument": "REF.MONUSDC" }}
          ],
          "pnl_monitor_params": {{
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }}
        }}
        "#
    ))
    .unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01)
            .with_strategy_id("Strategy:own_orders")
            .with_feeds_show_own_orders(feeds_show_own_orders),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    for instrument in [QUOTED, "REF.MONUSDC"] {
        engine.market_data.on_book_snapshot(BookSnapshot::new(
            0,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(99.0, 10_000.0)],
            vec![FeedBookLevel::aggregate(101.0, 10_000.0)],
        ));
    }
    engine
}

fn value(engine: &StrategyEngine, id: &str) -> f64 {
    let snapshot = engine
        .market_data
        .signal_snapshot(&SignalId::from(id))
        .unwrap();
    assert!(snapshot.is_valid, "{id} is invalid");
    match snapshot.value {
        SignalValue::Number(value) => value,
        other => panic!("expected a number, got {other:?}"),
    }
}

/// Quotes off REF, then has the venue accept the bid and its book show it,
/// alone at the best bid, returning the bid's price.
fn rest_our_bid_alone_at_the_best_bid(engine: &mut StrategyEngine) -> f64 {
    let cycle = engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(1, Side::Buy, 99.5, 0.0, 10.0),
        )
        .unwrap();
    let bid = cycle
        .order_requests
        .iter()
        .find_map(|request| match request {
            OrderRequest::Submit(submit) if submit.side == Side::Buy => Some(submit.clone()),
            _ => None,
        })
        .expect("the quoter bids");
    assert!(bid.price > 99.0, "the bid {} improves the book", bid.price);
    engine
        .on_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: bid.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from("venue-bid-1"),
            transaction_hash: None,
        })
        .unwrap();
    engine
        .on_book_update(
            QUOTED,
            BookUpdate::new(3, Side::Buy, bid.price, 0.0, bid.quantity),
        )
        .unwrap();
    bid.price
}

#[test]
fn live_microprice_prices_the_book_without_our_resting_bid() {
    let mut engine = engine(true);
    let bid = rest_our_bid_alone_at_the_best_bid(&mut engine);

    // Whole, our 1,000 lead the bid: (bid * 10,000 + 101 * 1,000) / 11,000.
    let whole = (bid * 10_000.0 + 101.0 * 1_000.0) / 11_000.0;
    assert!((value(&engine, WHOLE) - whole).abs() < 1e-9);
    // Without them, the market's best bid is 99 x 10,000, as at the start.
    assert!((value(&engine, WITHOUT_OURS) - 100.0).abs() < 1e-9);
}

#[test]
fn our_best_bid_moves_no_price_read_without_it() {
    let mut live = engine(true);
    rest_our_bid_alone_at_the_best_bid(&mut live);
    assert_eq!(value(&live, MIDPOINT_WITHOUT_OURS), 100.0);
    assert_eq!(value(&live, BEST_BID_WITHOUT_OURS), 99.0);
    assert!((value(&live, DEPTH_PRICE_WITHOUT_OURS) - 100.0).abs() < 1e-9);
}

#[test]
fn our_cancelled_bid_counts_again_as_soon_as_the_cancel_is_confirmed() {
    let mut engine = engine(true);
    let bid = rest_our_bid_alone_at_the_best_bid(&mut engine);
    let cycle = engine.request_shutdown_cancels(4).unwrap();
    let cancel = cycle
        .order_requests
        .iter()
        .find_map(|request| match request {
            OrderRequest::Cancel(cancel) if cancel.side == Side::Buy => Some(cancel.clone()),
            _ => None,
        })
        .expect("the bid is cancelled");
    // A cancel the venue has not confirmed leaves our bid on its book.
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(5, Side::Sell, 101.0, 10_000.0, 9_000.0),
        )
        .unwrap();
    assert!((value(&engine, WITHOUT_OURS) - 100.0).abs() < 1e-9);

    engine
        .on_order_event(OrderEvent::CancelAccepted {
            timestamp: 6,
            internal_order_id: cancel.internal_order_id.clone(),
            transaction_hash: None,
        })
        .unwrap();
    // Gone from our orders before the venue's book drops it: the next packet
    // prices the level it still shows as someone else's.
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(7, Side::Sell, 101.0, 9_000.0, 10_000.0),
        )
        .unwrap();
    assert!((value(&engine, WITHOUT_OURS) - value(&engine, WHOLE)).abs() < 1e-12);
    // Our 1,000 at the bid are worth the whole 100,000 it sells.
    let depth_price = (bid + 101.0) / 2.0;
    assert!((value(&engine, DEPTH_PRICE_WITHOUT_OURS) - depth_price).abs() < 1e-9);
}

#[test]
fn a_packet_after_no_order_change_skips_the_handoff() {
    let mut engine = engine(true);
    rest_our_bid_alone_at_the_best_bid(&mut engine);
    assert!(!engine.own_resting_orders_dirty);
    // Taking our bid out of the handed-over orders behind the engine's back
    // shows whether the next packet hands them over again.
    engine.market_data.set_own_resting_orders(
        &InstrumentId::from(QUOTED),
        monte_signals::OwnRestingOrders::default(),
    );
    engine
        .on_book_update(
            "REF.MONUSDC",
            BookUpdate::new(4, Side::Sell, 101.0, 10_000.0, 9_000.0),
        )
        .unwrap();
    assert!((value(&engine, WITHOUT_OURS) - value(&engine, WHOLE)).abs() < 1e-12);
}

#[test]
fn a_simulation_book_without_our_orders_is_priced_whole() {
    let mut engine = engine(false);
    rest_our_bid_alone_at_the_best_bid(&mut engine);
    assert!((value(&engine, WITHOUT_OURS) - value(&engine, WHOLE)).abs() < 1e-12);
}

#[test]
fn book_packet_with_dirty_own_orders_propagates_once_matching_simulation() {
    // An EMA over Microprice(exclude_own_orders: true) distinguishes a single
    // propagation against the updated book from two propagations (stale book +
    // updated book).
    let build = |feeds_show_own_orders: bool| {
        let config = StrategyConfig::from_json(&format!(
            r#"
            {{
              "actors": [
                {{
                  "id": "Quoter:test",
                  "type": "Quoter",
                  "valuation": "Midpoint:fair",
                  "instrument": "{QUOTED}",
                  "quantity": 1000,
                  "iterations_widen": 50,
                  "iterations_max": 100,
                  "baseline_edge_bps": 2,
                  "prop_skew_entry": 0.5,
                  "prop_skew_exit": 0.25,
                  "prop_maintain": 0.3
                }}
              ],
              "signals": [
                {{ "id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC" }},
                {{
                  "id": "{WITHOUT_OURS}",
                  "type": "Microprice",
                  "instrument": "{QUOTED}",
                  "exclude_own_orders": true
                }},
                {{ "id": "Constant:one", "type": "Constant", "value": 1.0 }},
                {{ "id": "Constant:len", "type": "Constant", "value": 3.0 }},
                {{
                  "id": "EMA:microprice",
                  "type": "EMA",
                  "input": "{WITHOUT_OURS}",
                  "clock": "Constant:one",
                  "length": "Constant:len"
                }}
              ],
              "feeds": [
                {{ "instrument": "{QUOTED}" }},
                {{ "instrument": "REF.MONUSDC" }}
              ],
              "pnl_monitor_params": {{
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1500,
                "pnl_mark_resume_delay_seconds": 0
              }}
            }}
            "#
        ))
        .unwrap();
        let mut engine = StrategyEngine::from_config(
            &config,
            &RuntimeBuildOptions::new(0.01)
                .with_strategy_id("Strategy:own_orders_parity")
                .with_feeds_show_own_orders(feeds_show_own_orders),
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        for instrument in [QUOTED, "REF.MONUSDC"] {
            engine.market_data.on_book_snapshot(BookSnapshot::new(
                0,
                InstrumentId::from(instrument),
                vec![FeedBookLevel::aggregate(99.0, 10_000.0)],
                vec![FeedBookLevel::aggregate(101.0, 10_000.0)],
            ));
        }
        engine
    };

    let mut live = build(true);
    let mut sim = build(false);

    // Live: place and accept our bid on QUOTED, then receive a book update on
    // QUOTED that shows BOTH our bid at `bid_price` and a new market bid at
    // 99.5 (while our bid shares 99.0 or leads at `bid_price`).
    let bid_price = rest_our_bid_alone_at_the_best_bid(&mut live);
    // Now cancel our bid (confirmed) and simultaneously receive the venue book
    // update removing our bid and raising the market bid to 100.0.
    let cancel_cycle = live.request_shutdown_cancels(4).unwrap();
    let cancel = cancel_cycle
        .order_requests
        .iter()
        .find_map(|request| match request {
            OrderRequest::Cancel(cancel) if cancel.side == Side::Buy => Some(cancel.clone()),
            _ => None,
        })
        .expect("bid is cancelled");
    live.on_order_event(OrderEvent::CancelAccepted {
        timestamp: 5,
        internal_order_id: cancel.internal_order_id,
        transaction_hash: None,
    })
    .unwrap();
    assert!(live.own_resting_orders_dirty);

    // Single book packet on QUOTED removes our bid and adds market bid 100 x 10,000.
    let packet = MarketDataPacket::new(vec![
        monte_engine::MarketDataUpdate::book_update(
            QUOTED,
            BookUpdate::new(6, Side::Buy, bid_price, 1_000.0, 0.0),
        ),
        monte_engine::MarketDataUpdate::book_update(
            QUOTED,
            BookUpdate::new(6, Side::Buy, 100.0, 0.0, 10_000.0),
        ),
    ]);
    let live_cycle = live.on_market_data_packet(packet).unwrap();
    // Simulation sees only the market bid 100 x 10,000.
    sim.on_book_update(QUOTED, BookUpdate::new(6, Side::Buy, 100.0, 0.0, 10_000.0))
        .unwrap();

    // If live had propagated against the stale book before applying `packet`,
    // EMA:microprice would have sampled the stale `WHOLE` value first and
    // diverged from simulation!
    let microprice_updates = live_cycle
        .signal_notifications
        .iter()
        .filter(|n| n.id == SignalId::from(WITHOUT_OURS))
        .count();
    assert_eq!(microprice_updates, 1);
    assert!(
        (value(&live, "EMA:microprice") - value(&sim, "EMA:microprice")).abs() < 1e-12,
        "live={} sim={}",
        value(&live, "EMA:microprice"),
        value(&sim, "EMA:microprice"),
    );
}

fn check_sync(engine: &mut StrategyEngine) {
    engine.sync_resting_orders_if_dirty();
    let runtime = &mut engine.strategy;
    let manager = &engine.order_manager;
    for slot in runtime.actors() {
        let actor = slot.actor.id();
        assert_eq!(
            slot.resting_orders,
            manager.resting_orders_for(actor, &slot.instrument)
        );
        assert_eq!(
            slot.in_flight_ioc,
            manager.in_flight_ioc_for(actor, &slot.instrument)
        );
    }
    let incremental = runtime.own_venue_book_orders.take();
    runtime.sync_own_venue_book_orders(manager);
    assert_eq!(incremental, runtime.own_venue_book_orders);
}

#[test]
fn incremental_sync_matches_full_across_actors_fills_iocs_and_rollback() {
    let mut engine = engine(true);
    let params = monte_actors::ActorParams::new(
        "Quoter:other",
        QUOTED,
        10.0,
        monte_actors::IterationLimits::quoter(1.0, 1.0, 0.0),
        2.0,
        0.0,
        0.0,
    );
    engine.strategy.add_actor(ActorSlot::new(
        Box::new(monte_actors::Quoter::new(params, 0.5)),
        "Midpoint:fair",
        QUOTED,
        0.01,
    ));
    check_sync(&mut engine);
    let submit = |actor: &str| OrderIntent::SubmitLimit {
        actor_id: actor.into(),
        instrument: QUOTED.into(),
        side: Side::Buy,
        price: 99.0,
        quantity: 3.0,
        post_only: true,
    };
    let values = engine.signal_snapshots();
    let books = engine.aggregate_books();
    let requests = engine
        .apply_order_intents(vec![submit("Quoter:test"), submit("Quoter:other")], 1)
        .unwrap();
    assert!(matches!(engine.resting_order_sync, RestingOrderSync::Full));
    check_sync(&mut engine);
    for (i, request) in requests.iter().enumerate() {
        engine
            .apply_order_event(
                OrderEvent::Accepted {
                    timestamp: 2 + i as u64,
                    internal_order_id: request.internal_order_id().clone(),
                    venue_order_id: format!("v{i}").into(),
                    transaction_hash: None,
                },
                &values,
                &books,
            )
            .unwrap();
        check_sync(&mut engine);
    }

    let cancel = OrderIntent::Cancel {
        actor_id: "Quoter:test".into(),
        instrument: QUOTED.into(),
        side: Side::Buy,
    };
    let unsent = engine
        .apply_order_intents(vec![cancel, submit("Quoter:test")], 4)
        .unwrap();
    assert!(matches!(
        engine.resting_order_sync,
        RestingOrderSync::One {
            refresh_book: false,
            ..
        }
    ));
    check_sync(&mut engine);
    engine.revert_unsent_requests(&unsent);
    assert!(matches!(engine.resting_order_sync, RestingOrderSync::Full));
    check_sync(&mut engine);

    engine
        .apply_order_event(
            OrderEvent::Filled {
                timestamp: 5,
                internal_order_id: requests[0].internal_order_id().clone(),
                fill_id: "fill".into(),
                liquidity: monte_execution::FillLiquidity::Passive,
                side: Side::Buy,
                price: 99.0,
                quantity: 1.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            },
            &values,
            &books,
        )
        .unwrap();
    // A subsequent request must not erase the fill's pending book refresh.
    let ioc = engine
        .apply_order_intents(
            vec![OrderIntent::SubmitIoc {
                actor_id: "Quoter:test".into(),
                instrument: QUOTED.into(),
                side: Side::Sell,
                limit_price: 100.0,
                quantity: 1.0,
            }],
            6,
        )
        .unwrap();
    assert!(matches!(
        engine.resting_order_sync,
        RestingOrderSync::One {
            refresh_book: true,
            ..
        }
    ));
    check_sync(&mut engine);
    assert_eq!(engine.strategy.actors()[0].in_flight_ioc.sell, 1.0);
    engine
        .apply_order_event(
            OrderEvent::Rejected {
                timestamp: 7,
                internal_order_id: ioc[0].internal_order_id().clone(),
                reason: monte_execution::RejectReason::VenueError("rejected".into()),
                transaction_hash: None,
            },
            &values,
            &books,
        )
        .unwrap();
    check_sync(&mut engine);
    assert_eq!(engine.strategy.actors()[0].in_flight_ioc.sell, 0.0);
}
