mod delayed_trade_reference;
mod latency_trace;
mod maker_rewards;
mod matching_clocks;
mod pendle_lob_queue;
mod shuffled_trades;

use super::*;
use crate::util::opposite_side;
use monte_actors::OrderIntent;
use monte_core::{
    ActorId, InstrumentId, InternalOrderId, OrderId, OrderType, Side, TimeInForce, Timestamp,
    VenueOrderId,
};
use monte_engine::{BookSnapshot, CrystalSourceEventType, KuruTradeOrderUpdate, MarketDataUpdate};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, Gateway, GenericCancel, GenericOrder,
    GenericReplace, ORDER_ALREADY_FILLED_REASON, OrderEvent, OrderManager, OrderRequest,
    REPLACED_ORDER_GONE_REASON, ReplaceOrderRequest, SubmitOrderRequest,
};
use monte_feed::{
    BookOrder, BookUpdate, CrossingEvidence, FeedBookLevel, MultiLevelBookUpdate, OrderBookUpdate,
    OrderKeyedBook, TradeUpdate,
};

#[test]
fn multi_instrument_simulator_routes_requests_by_instrument() {
    let mut simulator = MultiInstrumentOrderBookExchangeSimulator::new(vec![
        (
            InstrumentId::from("KURU1.MONUSDC"),
            OrderBookExchangeSimulatorConfig::new(1, 0),
        ),
        (
            InstrumentId::from("CRYSTAL.MONUSDC"),
            OrderBookExchangeSimulatorConfig::new(0, 0),
        ),
    ])
    .unwrap();

    simulator
        .submit(submit_request("kuru-1", "KURU1.MONUSDC", Side::Buy))
        .unwrap();
    simulator
        .submit(submit_request("crystal-1", "CRYSTAL.MONUSDC", Side::Sell))
        .unwrap();
    simulator.advance_to(1_000_001);

    let events = simulator.poll();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].timestamp(), 1);
    assert_eq!(events[1].timestamp(), 1_000_001);
    assert!(events.iter().any(|event| matches!(
        event,
        OrderEvent::Accepted {
            internal_order_id,
            ..
        } if internal_order_id == &InternalOrderId::from("kuru-1")
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        OrderEvent::Accepted {
            internal_order_id,
            ..
        } if internal_order_id == &InternalOrderId::from("crystal-1")
    )));
    assert_eq!(
        simulator
            .order_log()
            .iter()
            .filter(|record| record.event == "submit_requested")
            .count(),
        2,
    );
    assert!(
        simulator
            .submit(submit_request("missing-1", "COINBASE.MONUSDC", Side::Buy))
            .unwrap_err()
            .message()
            .contains("no simulator configured for instrument COINBASE.MONUSDC")
    );
}

#[test]
fn submit_accepts_when_market_data_reaches_submit_latency() {
    let mut simulator = simulator(5, 0);
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1_000,
            GenericOrder::new(local_order_id.clone(), Side::Buy, 100.0, 10.0),
        )
        .unwrap();

    simulator.advance_to(5_000_999);
    assert!(simulator.poll_order_events().is_empty());

    simulator.advance_to(5_001_000);
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Accepted {
            timestamp: 5_001_000,
            internal_order_id: local_order_id,
            venue_order_id: VenueOrderId::from("sim-1"),
            transaction_hash: None,
        }]
    );
}

#[test]
fn submitted_order_reanchors_when_attached_real_order_cancels() {
    let mut simulator = simulator(0, 0);
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        "KURU1.MONUSDC",
        vec![FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("real-a", 3.0), BookOrder::new("real-b", 4.0)],
        )],
        Vec::<FeedBookLevel>::new(),
    ));
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1,
            GenericOrder::new(local_order_id.clone(), Side::Buy, 100.0, 5.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    assert_eq!(
        simulator
            .live_order(&local_order_id)
            .unwrap()
            .attached_behind_order_id,
        Some(OrderId::from("real-b"))
    );

    simulator.on_order_book_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &OrderBookUpdate::new(
            BookUpdate::new(2, Side::Buy, 100.0, 7.0, 3.0),
            "real-b",
            0.0,
        ),
    );
    assert_eq!(
        simulator
            .live_order(&local_order_id)
            .unwrap()
            .attached_behind_order_id,
        Some(OrderId::from("real-a"))
    );

    simulator.on_order_book_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &OrderBookUpdate::new(
            BookUpdate::new(3, Side::Buy, 100.0, 3.0, 0.0),
            "real-a",
            0.0,
        ),
    );
    assert_eq!(
        simulator
            .live_order(&local_order_id)
            .unwrap()
            .attached_behind_order_id,
        None
    );
}

#[test]
fn front_order_fills_from_trade_without_creating_market_data() {
    let mut simulator = simulator(0, 0);
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1,
            GenericOrder::new(local_order_id.clone(), Side::Sell, 101.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2, Side::Buy, 101.0, 4.0),
    );

    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Filled {
            timestamp: 2,
            internal_order_id: local_order_id.clone(),
            fill_id: "sim-fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 101.0,
            quantity: 4.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }]
    );
    assert_eq!(
        simulator
            .live_order(&local_order_id)
            .unwrap()
            .remaining_size,
        6.0
    );
}

/// A taker printing at a worse price would have met our better one first,
/// but only for the size it traded.
#[test]
fn passive_order_fills_when_trade_prints_through_its_price() {
    let mut simulator = simulator(0, 0);
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1,
            GenericOrder::new(local_order_id.clone(), Side::Sell, 100.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2, Side::Buy, 101.0, 4.0),
    );

    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Filled {
            timestamp: 2,
            internal_order_id: local_order_id.clone(),
            fill_id: "sim-fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 100.0,
            quantity: 4.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }]
    );
    assert_eq!(
        simulator
            .live_order(&local_order_id)
            .unwrap()
            .remaining_size,
        6.0
    );
}

#[test]
fn trade_through_fills_best_price_first_up_to_the_trade_quantity() {
    let mut simulator = simulator(0, 0);
    simulator
        .submit_order(1, GenericOrder::new("ask-1", Side::Sell, 100.5, 3.0))
        .unwrap();
    simulator
        .submit_order(1, GenericOrder::new("ask-2", Side::Sell, 100.0, 3.0))
        .unwrap();
    simulator
        .submit_order(1, GenericOrder::new("ask-3", Side::Sell, 100.0, 3.0))
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_events();

    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2, Side::Buy, 101.0, 4.0),
    );
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("ask-2".to_owned(), 3.0), ("ask-3".to_owned(), 1.0)]
    );

    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(3, Side::Buy, 101.0, 4.0),
    );
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("ask-3".to_owned(), 2.0), ("ask-1".to_owned(), 2.0)]
    );
}

/// A print fills our better price and the price it printed at out of one
/// quantity, so it cannot fill more of ours than it traded.
#[test]
fn trade_through_and_same_price_fills_share_the_trade_quantity() {
    let mut simulator = simulator(0, 0);
    simulator
        .submit_order(1, GenericOrder::new("ask-through", Side::Sell, 100.0, 10.0))
        .unwrap();
    simulator
        .submit_order(1, GenericOrder::new("ask-at", Side::Sell, 101.0, 10.0))
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2, Side::Buy, 101.0, 4.0),
    );
    assert_eq!(
        filled_quantities(&simulator.poll_order_events()),
        vec![("ask-through".to_owned(), 4.0)]
    );
}

/// The same holds for an order-identified trade, and the real order it names
/// still gives up everything the trade really took from it.
#[test]
fn order_trade_through_leaves_nothing_for_our_order_at_the_trade_price() {
    let mut simulator = simulator(0, 0);
    simulator
        .submit_order(1, GenericOrder::new("sim-through", Side::Sell, 99.0, 10.0))
        .unwrap();
    simulator
        .submit_order(1, GenericOrder::new("sim-at", Side::Sell, 100.0, 10.0))
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();
    add_real_order(&mut simulator, 2, Side::Sell, 100.0, "A", 3.0);

    simulator.on_market_data_update(&kuru_trade_order_update(3, Side::Buy, 100.0, 4.0, "A", 0.0));
    assert_eq!(
        filled_quantities(&simulator.poll_order_events()),
        vec![("sim-through".to_owned(), 4.0)]
    );
    assert!(simulator.real_queue(Side::Sell, 100.0).is_empty());
}

#[test]
fn fill_event_waits_for_positive_fill_delta() {
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(0, 0).with_fill_delta_vs_md_ms(5),
    );
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1,
            GenericOrder::new(local_order_id.clone(), Side::Sell, 101.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2, Side::Buy, 101.0, 10.0),
    );

    assert!(simulator.poll_order_events().is_empty());
    assert!(simulator.live_order(&local_order_id).is_none());
    assert_eq!(simulator.fill_log()[0].timestamp, 2);

    simulator.advance_to(5_000_001);
    assert!(simulator.poll_order_events().is_empty());

    simulator.advance_to(5_000_002);
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Filled {
            timestamp: 5_000_002,
            internal_order_id: local_order_id,
            fill_id: "sim-fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 101.0,
            quantity: 10.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }]
    );
}

#[test]
fn negative_fill_delta_requires_request_latencies_at_least_lookahead() {
    assert!(
        OrderBookExchangeSimulatorConfig::new(4, 5)
            .with_fill_delta_vs_md_ms(-5)
            .validate()
            .unwrap_err()
            .to_string()
            .contains("submit_ms")
    );
    assert!(
        OrderBookExchangeSimulatorConfig::new(5, 4)
            .with_fill_delta_vs_md_ms(-5)
            .validate()
            .unwrap_err()
            .to_string()
            .contains("cancel_ms")
    );
    assert!(
        OrderBookExchangeSimulatorConfig::new(5, 5)
            .with_fill_delta_vs_md_ms(-5)
            .validate()
            .is_ok()
    );
}

/// With no latency, a replay can leave a response queued after its last wakeup
/// at that time. It must not hide work that comes later.
#[test]
fn work_left_queued_does_not_hide_the_next() {
    let instrument = "BYBIT.BTCUSDTP";
    let mut venue = MultiInstrumentOrderBookExchangeSimulator::new([(
        InstrumentId::from(instrument),
        OrderBookExchangeSimulatorConfig::new(0, 0),
    )])
    .unwrap();
    venue
        .submit(submit_request("left", instrument, Side::Buy))
        .unwrap();
    venue.advance_to(1);
    assert_eq!(venue.next_work_after(0), Some(1));
    assert_eq!(venue.next_work_after(1), None);

    let mut later = submit_request("later", instrument, Side::Buy);
    later.timestamp = 5;
    venue.submit(later).unwrap();
    assert_eq!(venue.next_work_timestamp(), Some(1));
    assert_eq!(venue.next_work_after(1), Some(5));
    assert_eq!(venue.next_work_after(5), None);
}

#[test]
fn batch_poll_checks_every_instrument_and_preserves_future_responses() {
    let mut venue = MultiInstrumentOrderBookExchangeSimulator::new([
        (
            InstrumentId::from("BYBIT.ETHUSDTP"),
            OrderBookExchangeSimulatorConfig::new(0, 0).on_venue_time(3),
        ),
        (
            InstrumentId::from("BYBIT.BTCUSDTP"),
            OrderBookExchangeSimulatorConfig::new(0, 0).on_venue_time(5),
        ),
    ])
    .unwrap();
    assert!(!venue.has_pollable_events(None));
    for instrument in ["BYBIT.ETHUSDTP", "BYBIT.BTCUSDTP"] {
        venue
            .submit(submit_request(instrument, instrument, Side::Buy))
            .unwrap();
    }
    assert_eq!(venue.next_work_timestamp(), Some(1));
    venue.advance_to(1);
    assert_eq!(venue.next_work_timestamp(), Some(3_000_001));
    assert!(venue.has_pollable_events(None));
    assert!(!venue.has_pollable_events(Some(3_000_000)));
    assert!(venue.has_pollable_events(Some(3_000_001)));
    assert_eq!(venue.poll_until(3_000_001).len(), 1);
    assert_eq!(venue.next_work_timestamp(), Some(5_000_001));
    assert!(!venue.has_pollable_events(Some(5_000_000)));
    assert!(venue.has_pollable_events(Some(5_000_001)));
    assert_eq!(venue.poll().len(), 1);
    assert_eq!(venue.next_work_timestamp(), None);
    assert!(!venue.has_pollable_events(None));
}

#[test]
fn on_venue_time_every_response_reaches_the_strategy_after_the_response_latency() {
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(0, 0).on_venue_time(3),
    );
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1,
            GenericOrder::new(local_order_id.clone(), Side::Sell, 101.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(1);
    assert!(simulator.poll_events_until(3_000_000).is_empty());
    assert_eq!(
        simulator.poll_events_until(3_000_001),
        vec![OrderEvent::Accepted {
            timestamp: 3_000_001,
            internal_order_id: local_order_id.clone(),
            venue_order_id: VenueOrderId::from("sim-1"),
            transaction_hash: None,
        }]
    );

    // The venue fills the order at 10, which the strategy hears of at
    // 3_000_010; its queue state changes at 10.
    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(10, Side::Buy, 101.0, 10.0),
    );
    assert!(simulator.live_order(&local_order_id).is_none());
    assert_eq!(simulator.fill_log()[0].timestamp, 10);
    assert!(!simulator.has_events_until(3_000_009));
    assert!(simulator.has_events_until(3_000_010));
    assert!(simulator.poll_events_until(3_000_009).is_empty());
    let events = simulator.poll_events_until(3_000_010);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].timestamp(), 3_000_010);
    assert!(matches!(events[0], OrderEvent::Filled { .. }));
}

#[test]
fn a_fill_is_counted_once_the_strategy_receives_it() {
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let config = OrderBookExchangeSimulatorConfig::new(0, 0);
    for config in [config.on_venue_time(3), config.with_fill_delta_vs_md_ms(3)] {
        let mut simulator = OrderBookExchangeSimulator::new(instrument.clone(), config);
        simulator
            .submit_order(1, GenericOrder::new("local-1", Side::Sell, 101.0, 10.0))
            .unwrap();
        simulator.on_trade_update(&instrument, &TradeUpdate::new(10, Side::Buy, 101.0, 10.0));
        for (timestamp, fills) in [(3_000_009, 0), (3_000_010, 1)] {
            simulator.advance_to(timestamp);
            simulator.poll_events_until(timestamp);
            assert_eq!(simulator.fill_count(), fills);
        }
    }
}

#[test]
fn a_metered_instrument_pays_gas_for_its_own_requests_in_each_batch() {
    let kuru = InstrumentId::from("KURU1.MONUSDC");
    let mut simulator = MultiInstrumentOrderBookExchangeSimulator::new(vec![
        (kuru.clone(), OrderBookExchangeSimulatorConfig::new(0, 0)),
        (
            InstrumentId::from("CRYSTAL.MONUSDC"),
            OrderBookExchangeSimulatorConfig::new(0, 0),
        ),
    ])
    .unwrap()
    // One call per request, its limit 100 per request in the batch.
    .with_gas_limits(
        kuru.clone(),
        Box::new(|requests| vec![100 * requests.len() as u64; requests.len()]),
    )
    .unwrap();

    simulator
        .send_batch(&[
            OrderRequest::Submit(submit_request("kuru-1", "KURU1.MONUSDC", Side::Buy)),
            OrderRequest::Submit(submit_request("crystal-1", "CRYSTAL.MONUSDC", Side::Sell)),
            OrderRequest::Submit(submit_request("kuru-2", "KURU1.MONUSDC", Side::Sell)),
        ])
        .unwrap();

    // The Crystal request is neither metered nor counted toward Kuru's batch.
    assert_eq!(simulator.gas()[&kuru], SimulatedGas { calls: 2, gas: 400 });
    assert_eq!(simulator.gas().len(), 1);
    assert_eq!(simulator.submitted_order_count(), 3);

    // A send that fails ends the batch: only what was sent pays.
    let error = simulator
        .send_batch(&[
            OrderRequest::Submit(submit_request("kuru-3", "KURU1.MONUSDC", Side::Buy)),
            OrderRequest::Submit(submit_request("lost", "OKX.MONUSDT", Side::Buy)),
            OrderRequest::Submit(submit_request("kuru-4", "KURU1.MONUSDC", Side::Buy)),
        ])
        .unwrap_err();
    assert_eq!(error.sent_internal_order_ids.len(), 1);
    assert_eq!(simulator.gas()[&kuru], SimulatedGas { calls: 3, gas: 500 });
    assert!(
        MultiInstrumentOrderBookExchangeSimulator::new(vec![(
            kuru,
            OrderBookExchangeSimulatorConfig::new(0, 0)
        )])
        .unwrap()
        .with_gas_limits(InstrumentId::from("CRYSTAL.MONUSDC"), Box::new(|_| vec![]))
        .is_err()
    );
}

#[test]
fn only_a_supported_instrument_simulates_on_venue_time() {
    let on_venue_time = |instrument: &str| {
        MultiInstrumentOrderBookExchangeSimulator::new(vec![(
            InstrumentId::from(instrument),
            OrderBookExchangeSimulatorConfig::new(0, 0).on_venue_time(0),
        )])
    };
    assert!(on_venue_time("HYPERLIQUID.BTCUSDCP").is_ok());
    assert!(on_venue_time("LIGHTER.BTCUSDCP").is_ok());
    assert!(on_venue_time("BINANCE.BTCUSDT").is_ok());
    assert!(on_venue_time("COINBASE.BTCUSD").is_ok());
    for instrument in ["HELLOTRADE.BTCUSDCP", "CRYSTAL.MONUSDC", "KURU2.MONUSDC"] {
        assert!(
            on_venue_time(instrument)
                .err()
                .unwrap()
                .message()
                .contains("cannot run on venue time"),
            "{instrument}"
        );
    }
}

#[test]
fn fill_event_timestamp_allows_negative_fill_delta_after_acceptance() {
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(5, 5).with_fill_delta_vs_md_ms(-5),
    );
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            0,
            GenericOrder::new(local_order_id.clone(), Side::Sell, 101.0, 10.0),
        )
        .unwrap();

    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(5_000_002, Side::Buy, 101.0, 10.0),
    );

    assert_eq!(simulator.fill_log()[0].timestamp, 5_000_002);
    assert!(simulator.poll_events_until(4_999_999).is_empty());
    assert_eq!(
        simulator.poll_events_until(5_000_000),
        vec![
            OrderEvent::Accepted {
                timestamp: 5_000_000,
                internal_order_id: local_order_id.clone(),
                venue_order_id: VenueOrderId::from("sim-1"),
                transaction_hash: None,
            },
            OrderEvent::Filled {
                timestamp: 5_000_000,
                internal_order_id: local_order_id,
                fill_id: "sim-fill-1".to_owned(),
                liquidity: FillLiquidity::Passive,
                side: Side::Sell,
                price: 101.0,
                quantity: 10.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            }
        ]
    );
    assert!(simulator.poll_order_events().is_empty());
}

#[test]
fn same_price_trade_is_eaten_by_simulated_orders_before_traded_real_order() {
    let mut simulator = simulator(0, 0);
    let order_1 = InternalOrderId::from("sim-o1");
    let order_2 = InternalOrderId::from("sim-o2");
    simulator
        .submit_order(
            1,
            GenericOrder::new(order_1.clone(), Side::Sell, 100.0, 2.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();
    add_real_order(&mut simulator, 2, Side::Sell, 100.0, "A", 3.0);
    simulator
        .submit_order(
            3,
            GenericOrder::new(order_2.clone(), Side::Sell, 100.0, 2.0),
        )
        .unwrap();
    simulator.advance_to(3);
    simulator.poll_order_events();
    add_real_order(&mut simulator, 4, Side::Sell, 100.0, "B", 2.0);
    add_real_order(&mut simulator, 5, Side::Sell, 100.0, "C", 4.0);

    simulator.on_market_data_update(&kuru_trade_order_update(6, Side::Buy, 100.0, 2.0, "A", 1.0));
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Filled {
            timestamp: 6,
            internal_order_id: order_1.clone(),
            fill_id: "sim-fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 100.0,
            quantity: 2.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }]
    );
    assert!(simulator.live_order(&order_1).is_none());

    simulator.on_order_book_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &OrderBookUpdate::new(BookUpdate::new(7, Side::Sell, 100.0, 7.0, 5.0), "B", 0.0),
    );
    simulator.on_market_data_update(&kuru_trade_order_update(8, Side::Buy, 100.0, 1.0, "A", 0.0));
    assert!(simulator.poll_order_events().is_empty());
    simulator.on_market_data_update(&kuru_trade_order_update(8, Side::Buy, 100.0, 3.0, "C", 1.0));

    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Filled {
            timestamp: 8,
            internal_order_id: order_2.clone(),
            fill_id: "sim-fill-2".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 100.0,
            quantity: 1.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }]
    );
    assert_eq!(simulator.live_order(&order_2).unwrap().remaining_size, 1.0);
}

#[test]
fn crossing_submit_matches_resting_orders_at_resting_price_and_caps_liquidity() {
    let mut simulator = simulator(0, 0);
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        "KURU1.MONUSDC",
        Vec::<FeedBookLevel>::new(),
        vec![FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("real-a", 3.0)],
        )],
    ));

    let first = InternalOrderId::from("first");
    simulator
        .submit_order(1, GenericOrder::new(first.clone(), Side::Buy, 101.0, 2.0))
        .unwrap();
    simulator.advance_to(1);
    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::Accepted {
                timestamp: 1,
                internal_order_id: first.clone(),
                venue_order_id: VenueOrderId::from("sim-1"),
                transaction_hash: None,
            },
            OrderEvent::Filled {
                timestamp: 1,
                internal_order_id: first.clone(),
                fill_id: "sim-fill-1".to_owned(),
                liquidity: FillLiquidity::Aggressive,
                side: Side::Buy,
                price: 100.0,
                quantity: 2.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            },
        ]
    );
    assert!(simulator.live_order(&first).is_none());

    simulator.on_order_book_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &OrderBookUpdate::new(
            BookUpdate::new(2, Side::Sell, 100.0, 3.0, 3.0),
            "real-a",
            3.0,
        ),
    );

    let second = InternalOrderId::from("second");
    simulator
        .submit_order(3, GenericOrder::new(second.clone(), Side::Buy, 101.0, 2.0))
        .unwrap();
    simulator.advance_to(3);
    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::Accepted {
                timestamp: 3,
                internal_order_id: second.clone(),
                venue_order_id: VenueOrderId::from("sim-2"),
                transaction_hash: None,
            },
            OrderEvent::Filled {
                timestamp: 3,
                internal_order_id: second.clone(),
                fill_id: "sim-fill-2".to_owned(),
                liquidity: FillLiquidity::Aggressive,
                side: Side::Buy,
                price: 100.0,
                quantity: 1.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            },
        ]
    );
    assert_eq!(simulator.live_order(&second).unwrap().remaining_size, 1.0);
    assert!(simulator.real_queue(Side::Sell, 100.0).is_empty());

    simulator.on_order_book_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &OrderBookUpdate::new(
            BookUpdate::new(4, Side::Sell, 100.0, 3.0, 3.0),
            "real-a",
            3.0,
        ),
    );
    assert!(simulator.real_queue(Side::Sell, 100.0).is_empty());

    let third = InternalOrderId::from("third");
    simulator
        .submit_order(5, GenericOrder::new(third.clone(), Side::Buy, 101.0, 1.0))
        .unwrap();
    simulator.advance_to(5);
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Accepted {
            timestamp: 5,
            internal_order_id: third.clone(),
            venue_order_id: VenueOrderId::from("sim-3"),
            transaction_hash: None,
        }]
    );
    assert_eq!(simulator.live_order(&third).unwrap().remaining_size, 1.0);
}

#[test]
fn post_only_submit_rejects_instead_of_crossing_resting_liquidity() {
    let mut simulator = simulator(0, 0);
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        "KURU1.MONUSDC",
        Vec::<FeedBookLevel>::new(),
        vec![FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("real-a", 3.0)],
        )],
    ));

    let local_order_id = InternalOrderId::from("post-only-1");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: local_order_id.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 101.0,
            quantity: 2.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(1);

    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Rejected {
            timestamp: 1,
            internal_order_id: local_order_id.clone(),
            reason: RejectReason::PostOnlyWouldCrossRestingLiquidity.execution_reason(),
            transaction_hash: None,
        }]
    );
    assert!(simulator.live_order(&local_order_id).is_none());
    assert!(simulator.fill_log().is_empty());
    assert_eq!(
        simulator.real_queue(Side::Sell, 100.0),
        vec![OrderId::from("real-a")]
    );
}

#[test]
fn trade_removes_stale_real_orders_so_post_only_bids_rest() {
    // A book snapshot can carry an order whose removal was missed: here an ask
    // at 50 under a market trading near 100. The strategy's feed drops it at
    // the first trade, so the simulator must too, or every post-only bid above
    // 50 is rejected for crossing it.
    let mut simulator = crystal_simulator();
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        CRYSTAL,
        vec![FeedBookLevel::new(99.0, vec![BookOrder::new("bid", 1.0)])],
        vec![
            FeedBookLevel::new(50.0, vec![BookOrder::new("stale-ask", 1.0)]),
            FeedBookLevel::new(101.0, vec![BookOrder::new("ask", 1.0)]),
        ],
    ));
    simulator
        .submit(post_only_bid("before-trade", 1, 100.0))
        .unwrap();
    simulator.advance_to(1);
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Rejected {
            timestamp: 1,
            internal_order_id: InternalOrderId::from("before-trade"),
            reason: RejectReason::PostOnlyWouldCrossRestingLiquidity.execution_reason(),
            transaction_hash: None,
        }]
    );

    simulator.on_market_data_update(&MarketDataUpdate::trade_update(
        CRYSTAL,
        TradeUpdate::new(2, Side::Buy, 101.0, 0.5),
    ));
    assert!(simulator.real_queue(Side::Sell, 50.0).is_empty());
    assert_eq!(
        simulator.real_queue(Side::Sell, 101.0),
        vec![OrderId::from("ask")]
    );
    assert_eq!(
        simulator.real_queue(Side::Buy, 99.0),
        vec![OrderId::from("bid")]
    );

    simulator
        .submit(post_only_bid("after-trade", 3, 100.0))
        .unwrap();
    simulator.advance_to(3);
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Accepted {
            timestamp: 3,
            internal_order_id: InternalOrderId::from("after-trade"),
            venue_order_id: VenueOrderId::from("sim-1"),
            transaction_hash: None,
        }]
    );
}

#[test]
fn resting_order_removes_stale_real_orders_on_the_other_side() {
    let mut simulator = crystal_simulator();
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        CRYSTAL,
        vec![
            FeedBookLevel::new(150.0, vec![BookOrder::new("stale-bid", 1.0)]),
            FeedBookLevel::new(99.0, vec![BookOrder::new("bid", 1.0)]),
        ],
        vec![FeedBookLevel::new(101.0, vec![BookOrder::new("ask", 1.0)])],
    ));
    simulator.on_market_data_update(&MarketDataUpdate::crystal_order_update(
        CRYSTAL,
        CrystalSourceEventType::OrderPlaced,
        OrderBookUpdate::new(
            BookUpdate::new(2, Side::Sell, 102.0, 0.0, 2.0),
            "new-ask",
            2.0,
        ),
    ));

    assert!(simulator.real_queue(Side::Buy, 150.0).is_empty());
    assert_eq!(
        simulator.real_queue(Side::Buy, 99.0),
        vec![OrderId::from("bid")]
    );
    assert_eq!(
        simulator.real_queue(Side::Sell, 102.0),
        vec![OrderId::from("new-ask")]
    );
}

/// The simulator looks up crossed orders by level-key range; it must find
/// exactly the orders a scan with `CrossingEvidence::crosses` finds:
/// orders at the evidence's own price stay, negative and zero prices sort
/// below positive ones, and nothing crosses a NaN.
#[test]
fn crossed_order_lookup_matches_a_full_scan() {
    let mut simulator = crystal_simulator();
    let level = |price: f64, id: &str| FeedBookLevel::new(price, vec![BookOrder::new(id, 1.0)]);
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        CRYSTAL,
        vec![
            level(150.0, "b150"),
            level(100.0, "b100"),
            level(99.9, "b99.9"),
            level(1.0, "b1"),
            level(-1.0, "b-1"),
            level(f64::NAN, "bNaN"),
        ],
        vec![
            level(-1.0, "a-1"),
            level(-0.0, "a-0"),
            level(0.5, "a0.5"),
            level(100.0, "a100"),
            level(100.1, "a100.1"),
            level(500.0, "a500"),
            level(f64::NAN, "aNaN"),
        ],
    ));
    for evidence in [
        CrossingEvidence::Trade { price: 100.0 },
        CrossingEvidence::RestingOrder {
            side: Side::Buy,
            price: 100.0,
        },
        CrossingEvidence::RestingOrder {
            side: Side::Sell,
            price: 100.0,
        },
        CrossingEvidence::Trade { price: 0.1 },
        CrossingEvidence::Trade { price: 1_000.0 },
        CrossingEvidence::Trade { price: f64::NAN },
    ] {
        let mut scanned = simulator
            .resting_orders()
            .filter(|(_, side, price)| evidence.crosses(*side, *price))
            .map(|(order_id, ..)| order_id.clone())
            .collect::<Vec<_>>();
        let mut looked_up = simulator.orders_crossed_by(evidence);
        scanned.sort();
        looked_up.sort();
        assert_eq!(looked_up, scanned, "{evidence}");
    }
}

#[test]
fn post_only_submit_reports_crossing_simulated_only_liquidity() {
    let mut simulator = simulator(0, 0);
    let passive_order_id = InternalOrderId::from("passive-sell");
    simulator
        .submit_order(
            1,
            GenericOrder::new(passive_order_id.clone(), Side::Sell, 100.0, 3.0),
        )
        .unwrap();
    simulator.advance_to(1);
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Accepted {
            timestamp: 1,
            internal_order_id: passive_order_id.clone(),
            venue_order_id: VenueOrderId::from("sim-1"),
            transaction_hash: None,
        }]
    );
    add_real_order(&mut simulator, 2, Side::Sell, 100.0, "real-a", 3.0);

    simulator.on_market_data_update(&kuru_trade_order_update(
        3,
        Side::Buy,
        100.0,
        3.0,
        "real-a",
        0.0,
    ));
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Filled {
            timestamp: 3,
            internal_order_id: passive_order_id,
            fill_id: "sim-fill-1".to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Sell,
            price: 100.0,
            quantity: 3.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        }]
    );
    assert_eq!(
        simulator.real_queue(Side::Sell, 100.0),
        vec![OrderId::from("real-a")]
    );

    let post_only_order_id = InternalOrderId::from("post-only-1");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 4,
            internal_order_id: post_only_order_id.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 101.0,
            quantity: 1.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(4);

    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Rejected {
            timestamp: 4,
            internal_order_id: post_only_order_id,
            reason: RejectReason::PostOnlyWouldCrossSimulatedLiquidity.execution_reason(),
            transaction_hash: None,
        }]
    );
}

#[test]
fn post_only_ioc_is_rejected_before_scheduling() {
    let mut simulator = simulator(0, 0);
    let request = SubmitOrderRequest {
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        post_only: true,
        ..submit_request("ioc", "KURU1.MONUSDC", Side::Buy)
    };
    let error = simulator.submit(request).unwrap_err();
    assert!(error.message().contains("cannot be post_only"));
    assert_eq!(simulator.submitted_order_count(), 0);
}

#[test]
fn ioc_submit_crosses_real_liquidity_and_expires_unfilled_remainder() {
    let mut simulator = simulator(0, 0);
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        "KURU1.MONUSDC",
        Vec::<FeedBookLevel>::new(),
        vec![FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("real-a", 3.0)],
        )],
    ));

    let local_order_id = InternalOrderId::from("ioc-1");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: local_order_id.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 101.0,
            quantity: 5.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(1);

    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::Accepted {
                timestamp: 1,
                internal_order_id: local_order_id.clone(),
                venue_order_id: VenueOrderId::from("sim-1"),
                transaction_hash: None,
            },
            OrderEvent::Filled {
                timestamp: 1,
                internal_order_id: local_order_id.clone(),
                fill_id: "sim-fill-1".to_owned(),
                liquidity: FillLiquidity::Aggressive,
                side: Side::Buy,
                price: 100.0,
                quantity: 3.0,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            },
            OrderEvent::Expired {
                timestamp: 1,
                internal_order_id: local_order_id.clone(),
                transaction_hash: None,
            },
        ]
    );
    assert!(simulator.live_order(&local_order_id).is_none());
    assert!(simulator.real_queue(Side::Sell, 100.0).is_empty());
    assert_eq!(simulator.fill_log()[0].remaining_size, 2.0);
    assert!(
        simulator
            .order_log()
            .iter()
            .any(|record| record.event == "expired"
                && record.local_order_id == local_order_id
                && record.remaining_size == Some(2.0))
    );
}

#[test]
fn cancel_accepts_when_market_data_reaches_cancel_latency() {
    let mut simulator = simulator(0, 5);
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1,
            GenericOrder::new(local_order_id.clone(), Side::Buy, 100.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    simulator
        .cancel_order(10, GenericCancel::new(local_order_id.clone(), None))
        .unwrap();
    simulator.advance_to(5_000_009);
    assert!(simulator.poll_order_events().is_empty());

    simulator.advance_to(5_000_010);
    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::CancelAccepted {
            timestamp: 5_000_010,
            internal_order_id: local_order_id.clone(),
            transaction_hash: None,
        }]
    );
    assert!(simulator.live_order(&local_order_id).is_none());
}

/// A live venue refuses a cancel of a filled order as already filled, so the
/// order manager waits for the fill rather than taking the order as resting.
#[test]
fn cancel_of_a_filled_order_is_rejected_as_already_filled() {
    let mut simulator = simulator_with_resting_bid(0);
    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2, Side::Sell, 100.0, 10.0),
    );
    simulator.poll_order_events();

    simulator
        .cancel_order(
            3,
            GenericCancel::new(InternalOrderId::from("local-1"), None),
        )
        .unwrap();
    simulator
        .cancel_order(
            3,
            GenericCancel::new(InternalOrderId::from("local-9"), None),
        )
        .unwrap();
    let events = simulator.poll_order_events();
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::CancelRejected { internal_order_id: filled, reason: filled_reason, .. },
                OrderEvent::CancelRejected { internal_order_id: unknown, reason: unknown_reason, .. },
            ] if filled.as_str() == "local-1"
                && filled_reason == ORDER_ALREADY_FILLED_REASON
                && unknown.as_str() == "local-9"
                && unknown_reason == "unknown_simulated_order"
        ),
        "{events:?}"
    );
}

/// `local-1`, submitted at 0 and gone from the venue at 5 ms or soon after,
/// with the strategy still at 3 ms: early fills run the venue 5 ms ahead.
fn simulator_ahead_of_an_ended_order(filled: bool) -> OrderBookExchangeSimulator {
    const MS: Timestamp = 1_000_000;
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(5, 6).with_fill_delta_vs_md_ms(-5),
    );
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        "KURU1.MONUSDC",
        Vec::<FeedBookLevel>::new(),
        vec![FeedBookLevel::new(
            101.0,
            vec![BookOrder::new("real-a", 3.0)],
        )],
    ));
    let price = if filled { 100.0 } else { 101.0 };
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 0,
            price,
            quantity: 10.0,
            post_only: true,
            ..submit_request("local-1", "KURU1.MONUSDC", Side::Buy)
        })
        .unwrap();
    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(7 * MS, Side::Sell, 100.0, 10.0),
    );
    assert!(simulator.live_order(&"local-1".into()).is_none());
    assert!(simulator.poll_events_until(3 * MS).is_empty());
    simulator
}

#[test]
fn cancel_of_an_order_not_yet_known_to_have_ended_is_refused_on_arrival() {
    const MS: Timestamp = 1_000_000;
    for (filled, expected) in [
        (true, monte_execution::RejectReason::OrderAlreadyFilled),
        (
            false,
            RejectReason::UnknownSimulatedOrder.execution_reason(),
        ),
    ] {
        let mut simulator = simulator_ahead_of_an_ended_order(filled);
        simulator
            .cancel_order(3 * MS, GenericCancel::new("local-1", None))
            .unwrap();
        assert!(simulator.poll_events_until(4 * MS).is_empty());

        simulator.advance_to(10 * MS);
        let events = simulator.poll_events_until(9 * MS);
        assert!(
            matches!(
                events.last(),
                Some(OrderEvent::CancelRejected { timestamp, reason, .. })
                    if *timestamp == 9 * MS && *reason == expected
            ),
            "{events:?}"
        );
        assert!(
            events[..events.len() - 1]
                .iter()
                .all(|event| event.timestamp() == 5 * MS)
        );
    }
}

#[test]
fn replace_of_an_order_not_yet_known_to_have_ended_is_refused_on_arrival() {
    const MS: Timestamp = 1_000_000;
    let mut simulator = simulator_ahead_of_an_ended_order(true);
    simulator
        .replace(replace_request(3 * MS, 99.5, false))
        .unwrap();
    assert!(simulator.poll_events_until(4 * MS).is_empty());

    simulator.advance_to(10 * MS);
    let events = simulator.poll_events_until(9 * MS);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled { .. },
                OrderEvent::Rejected { timestamp, internal_order_id, reason, .. },
            ] if *timestamp == 9 * MS
                && internal_order_id.as_str() == "local-2"
                && reason == REPLACED_ORDER_GONE_REASON
        ),
        "{events:?}"
    );
}

/// A resting bid `local-1` at 100 for 10, accepted at 1.
fn simulator_with_resting_bid(cancel_latency_to_md_ms: u64) -> OrderBookExchangeSimulator {
    let mut simulator = simulator(0, cancel_latency_to_md_ms);
    simulator
        .submit_order(
            1,
            GenericOrder::new(InternalOrderId::from("local-1"), Side::Buy, 100.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();
    simulator
}

/// Replace `local-1` with `local-2` at `price` for 4.
fn replace_request(timestamp: Timestamp, price: f64, post_only: bool) -> ReplaceOrderRequest {
    ReplaceOrderRequest {
        cancel: CancelOrderRequest {
            timestamp,
            internal_order_id: InternalOrderId::from("local-1"),
            venue_order_id: Some(VenueOrderId::from("sim-1")),
            actor_id: ActorId::from("Actor:test"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
        },
        submit: SubmitOrderRequest {
            timestamp,
            internal_order_id: InternalOrderId::from("local-2"),
            price,
            quantity: 4.0,
            post_only,
            ..submit_request("local-2", "KURU1.MONUSDC", Side::Buy)
        },
    }
}

#[test]
fn replace_accepts_when_market_data_reaches_modify_latency() {
    let mut simulator = simulator_with_resting_bid(5);
    let parent = InternalOrderId::from("local-1");
    let child = InternalOrderId::from("local-2");

    simulator
        .replace_order(
            10,
            GenericReplace::new(
                GenericCancel::new(parent.clone(), Some(VenueOrderId::from("sim-1"))),
                GenericOrder::new(child.clone(), Side::Buy, 99.5, 4.0),
            ),
        )
        .unwrap();
    simulator.advance_to(5_000_009);
    assert!(simulator.poll_order_events().is_empty());

    simulator.advance_to(5_000_010);
    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::CancelAccepted {
                timestamp: 5_000_010,
                internal_order_id: parent.clone(),
                transaction_hash: None,
            },
            OrderEvent::Accepted {
                timestamp: 5_000_010,
                internal_order_id: child.clone(),
                venue_order_id: VenueOrderId::from("sim-1"),
                transaction_hash: None,
            },
        ]
    );
    assert!(simulator.live_order(&parent).is_none());
    let order = simulator.live_order(&child).unwrap();
    assert_eq!(order.price, 99.5);
    assert_eq!(order.size, 4.0);
    assert_eq!(order.remaining_size, 4.0);
}

#[test]
fn replace_of_a_filled_order_rejects_only_the_new_order() {
    let mut simulator = simulator_with_resting_bid(5);
    simulator.replace(replace_request(10, 99.5, false)).unwrap();
    // The parent fills while the replace is in flight.
    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2_000_000, Side::Sell, 100.0, 10.0),
    );
    simulator.advance_to(5_000_010);
    let events = simulator.poll_order_events();
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Filled { internal_order_id: filled, quantity, .. },
                OrderEvent::Rejected { internal_order_id: rejected, reason, .. },
            ] if filled.as_str() == "local-1"
                && *quantity == 10.0
                && rejected.as_str() == "local-2"
                && reason == REPLACED_ORDER_GONE_REASON
        ),
        "{events:?}"
    );
    assert!(
        simulator
            .live_order(&InternalOrderId::from("local-2"))
            .is_none()
    );
}

/// A Crystal bid print is sized in quote, so 300 MON at 0.02108 normalizes to
/// 6.324 / 0.02108 = 299.99999999999994. Trading through our bid for 300, it
/// fills all 300 and says so, or the order manager keeps the order open on
/// the 5.7e-14 left and the modify it was waiting on never resolves.
#[test]
fn fill_leaving_only_float_noise_reports_the_whole_order() {
    let mut simulator = simulator(0, 0);
    let local_order_id = InternalOrderId::from("local-1");
    simulator
        .submit_order(
            1,
            GenericOrder::new(local_order_id.clone(), Side::Buy, 0.021083, 300.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    let trade_size = 6.324 / 0.02108;
    assert!(trade_size < 300.0);
    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(2, Side::Sell, 0.02108, trade_size),
    );

    let events = simulator.poll_order_events();
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Filled { internal_order_id, quantity, .. }]
                if internal_order_id == &local_order_id && *quantity == 300.0
        ),
        "{events:?}"
    );
    assert!(simulator.live_order(&local_order_id).is_none());
}

#[test]
fn post_only_replace_that_would_cross_leaves_the_parent_resting() {
    let mut simulator = simulator_with_resting_bid(0);
    simulator.on_book_snapshot(&BookSnapshot::new(
        2,
        "KURU1.MONUSDC",
        Vec::<FeedBookLevel>::new(),
        vec![FeedBookLevel::new(
            101.0,
            vec![BookOrder::new("real-a", 3.0)],
        )],
    ));

    simulator.replace(replace_request(3, 101.0, true)).unwrap();
    simulator.advance_to(3);

    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::CancelRejected {
                timestamp: 3,
                internal_order_id: InternalOrderId::from("local-1"),
                reason: monte_execution::RejectReason::BatchRolledBack,
                transaction_hash: None,
            },
            OrderEvent::Rejected {
                timestamp: 3,
                internal_order_id: InternalOrderId::from("local-2"),
                reason: RejectReason::PostOnlyWouldCrossRestingLiquidity.execution_reason(),
                transaction_hash: None,
            },
        ]
    );
    assert_eq!(
        simulator
            .live_order(&InternalOrderId::from("local-1"))
            .unwrap()
            .price,
        100.0
    );
}

#[test]
fn cancel_of_the_new_order_before_its_replace_arrives_cancels_both() {
    let mut simulator =
        OrderBookExchangeSimulator::new("KURU1.MONUSDC", explicit_latencies(5, 0, 1));
    simulator
        .submit_order(
            1,
            GenericOrder::new(InternalOrderId::from("local-1"), Side::Buy, 100.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();
    simulator.replace(replace_request(10, 99.5, true)).unwrap();
    simulator
        .cancel_order(
            20,
            GenericCancel::new(InternalOrderId::from("local-2"), None),
        )
        .unwrap();

    simulator.advance_to(5_000_010);
    let events = simulator.poll_order_events();
    assert_eq!(
        events,
        vec![
            OrderEvent::CancelAccepted {
                timestamp: 1_000_020,
                internal_order_id: InternalOrderId::from("local-1"),
                transaction_hash: None,
            },
            OrderEvent::CancelAccepted {
                timestamp: 1_000_020,
                internal_order_id: InternalOrderId::from("local-2"),
                transaction_hash: None,
            },
        ]
    );
    assert!(
        simulator
            .live_order(&InternalOrderId::from("local-1"))
            .is_none()
    );
    assert!(
        simulator
            .live_order(&InternalOrderId::from("local-2"))
            .is_none()
    );
}

const CRYSTAL: &str = "CRYSTAL.WBTCUSDC";

fn crystal_simulator() -> OrderBookExchangeSimulator {
    OrderBookExchangeSimulator::new(CRYSTAL, OrderBookExchangeSimulatorConfig::new(0, 0))
}

fn post_only_bid(internal_order_id: &str, timestamp: Timestamp, price: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp,
        post_only: true,
        price,
        ..submit_request(internal_order_id, CRYSTAL, Side::Buy)
    }
}

fn simulator(
    submit_latency_to_md_ms: u64,
    cancel_latency_to_md_ms: u64,
) -> OrderBookExchangeSimulator {
    OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(submit_latency_to_md_ms, cancel_latency_to_md_ms),
    )
}

fn submit_request(
    internal_order_id: impl Into<InternalOrderId>,
    instrument: impl Into<InstrumentId>,
    side: Side,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: internal_order_id.into(),
        actor_id: ActorId::from("Actor:test"),
        instrument: instrument.into(),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 100.0,
        quantity: 1.0,
        post_only: false,
        reference_price: None,
    }
}

fn add_real_order(
    simulator: &mut OrderBookExchangeSimulator,
    timestamp: Timestamp,
    side: Side,
    price: f64,
    order_id: &str,
    quantity: f64,
) {
    simulator.on_order_book_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &OrderBookUpdate::new(
            BookUpdate::new(timestamp, side, price, 0.0, quantity),
            order_id,
            quantity,
        ),
    );
}

fn kuru_trade_order_update(
    timestamp: Timestamp,
    taker_side: Side,
    price: f64,
    quantity: f64,
    order_id: &str,
    order_qty_after: f64,
) -> MarketDataUpdate {
    let maker_side = opposite_side(taker_side);
    MarketDataUpdate::kuru_trade_order(
        "KURU1.MONUSDC",
        KuruTradeOrderUpdate {
            order_book_update: OrderBookUpdate::new(
                BookUpdate::new(timestamp, maker_side, price, 0.0, order_qty_after),
                order_id,
                order_qty_after,
            ),
            trade_update: TradeUpdate::new(timestamp, taker_side, price, quantity),
            order_id: order_id.parse().unwrap_or(0),
            maker: "maker".to_owned(),
            taker: "taker".to_owned(),
            maker_side,
            taker_side,
            price_raw: price.to_string(),
            price,
            filled_size_raw: quantity.to_string(),
            filled_size: quantity,
            remaining_size_raw: order_qty_after.to_string(),
            remaining_size: order_qty_after,
            notional: price * quantity,
        },
    )
}

#[test]
fn venue_priority_change_moves_real_order_behind_simulated_order() {
    let mut simulator = simulator(0, 0);
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let mut real = OrderBookUpdate::new(
        BookUpdate::new(1, Side::Sell, 100.0, 0.0, 10.0),
        "real",
        10.0,
    );
    real.queue_sequence = Some(1);
    simulator.on_order_book_update(&instrument, &real);
    let local = InternalOrderId::from("local");
    simulator
        .submit_order(2, GenericOrder::new(local.clone(), Side::Sell, 100.0, 1.0))
        .unwrap();
    simulator.advance_to(2);
    assert_eq!(
        simulator
            .live_order(&local)
            .unwrap()
            .attached_behind_order_id,
        Some(OrderId::from("real"))
    );
    // A reduction keeps the venue sequence, and our order remains behind it.
    real.book_update.timestamp = 3;
    real.order_qty_after = 5.0;
    simulator.on_order_book_update(&instrument, &real);
    assert_eq!(
        simulator
            .live_order(&local)
            .unwrap()
            .attached_behind_order_id,
        Some(OrderId::from("real"))
    );
    // A subsequent increase loses priority: our already-resting order is ahead.
    real.book_update.timestamp = 4;
    real.order_qty_after = 20.0;
    real.queue_sequence = Some(2);
    simulator.on_order_book_update(&instrument, &real);
    assert_eq!(
        simulator
            .live_order(&local)
            .unwrap()
            .attached_behind_order_id,
        None
    );
}

const HELLOTRADE: &str = "HELLOTRADE.BTCUSDCP";

fn hellotrade_simulator() -> OrderBookExchangeSimulator {
    OrderBookExchangeSimulator::new(HELLOTRADE, OrderBookExchangeSimulatorConfig::new(0, 0))
}

fn hellotrade_image(
    simulator: &mut OrderBookExchangeSimulator,
    timestamp: Timestamp,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
) {
    let levels = |levels: &[(f64, f64)]| {
        levels
            .iter()
            .map(|(price, quantity)| FeedBookLevel::aggregate(*price, *quantity))
            .collect::<Vec<_>>()
    };
    simulator.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        timestamp,
        HELLOTRADE,
        levels(bids),
        levels(asks),
    )));
}

fn hellotrade_trade(
    simulator: &mut OrderBookExchangeSimulator,
    timestamp: Timestamp,
    taker_side: Side,
    price: f64,
    quantity: f64,
) {
    simulator.on_market_data_update(&MarketDataUpdate::trade_update(
        HELLOTRADE,
        TradeUpdate::new(timestamp, taker_side, price, quantity),
    ));
}

fn filled_quantities(events: &[OrderEvent]) -> Vec<(String, f64)> {
    events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                internal_order_id,
                quantity,
                ..
            } => Some((internal_order_id.to_string(), *quantity)),
            _ => None,
        })
        .collect()
}

fn ahead(simulator: &OrderBookExchangeSimulator, local_order_id: &str) -> Option<f64> {
    simulator
        .live_order(&InternalOrderId::from(local_order_id))
        .and_then(|order| order.level_queue.as_ref())
        .and_then(crate::simulator::LevelQueuePosition::ahead)
}

/// An order joins behind the level, moves up as the level is canceled and
/// traded, and fills once a trade gets past what is ahead of it.
#[test]
fn hellotrade_order_queues_behind_its_level() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(&mut simulator, 1, &[(100.0, 5.0)], &[(101.0, 1.0)]);
    simulator
        .submit_order(2, GenericOrder::new("bid", Side::Buy, 100.0, 1.0))
        .unwrap();
    simulator.advance_to(2);
    assert_eq!(ahead(&simulator, "bid"), Some(5.0));

    // Nothing has joined behind us: the whole cancel was ahead.
    hellotrade_image(&mut simulator, 3, &[(100.0, 4.0)], &[(101.0, 1.0)]);
    assert_eq!(ahead(&simulator, "bid"), Some(4.0));

    // 2 joins behind us, then 3 is canceled: (4/6)^2 of it was ahead.
    hellotrade_image(&mut simulator, 4, &[(100.0, 6.0)], &[(101.0, 1.0)]);
    hellotrade_image(&mut simulator, 5, &[(100.0, 3.0)], &[(101.0, 1.0)]);
    let expected = 4.0 - 3.0 * 4.0 / 9.0;
    assert!((ahead(&simulator, "bid").unwrap() - expected).abs() < 1e-9);

    // A trade the size of the queue ahead does not reach us; the image that
    // follows it is not a cancel.
    hellotrade_trade(&mut simulator, 6, Side::Sell, 100.0, 2.0);
    hellotrade_image(&mut simulator, 6, &[(100.0, 1.0)], &[(101.0, 1.0)]);
    assert!((ahead(&simulator, "bid").unwrap() - (expected - 2.0)).abs() < 1e-9);
    assert!(filled_quantities(&simulator.poll_events()).is_empty());

    hellotrade_trade(&mut simulator, 7, Side::Sell, 100.0, 1.0);
    let fills = filled_quantities(&simulator.poll_events());
    assert_eq!(fills.len(), 1);
    assert!((fills[0].1 - (1.0 - (expected - 2.0))).abs() < 1e-9);
}

/// A taker printing at a worse price would have met our better one first,
/// but only for the size it traded.
#[test]
fn hellotrade_trade_through_fills_up_to_the_trade_quantity() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(&mut simulator, 1, &[(99.0, 5.0)], &[(101.0, 5.0)]);
    simulator
        .submit_order(2, GenericOrder::new("ask-1", Side::Sell, 100.5, 0.001))
        .unwrap();
    simulator
        .submit_order(2, GenericOrder::new("ask-2", Side::Sell, 100.0, 0.001))
        .unwrap();
    simulator.advance_to(2);
    simulator.poll_events();

    hellotrade_trade(&mut simulator, 3, Side::Buy, 101.0, 0.00000001);
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("ask-2".to_owned(), 0.00000001)]
    );

    hellotrade_trade(&mut simulator, 4, Side::Buy, 101.0, 0.0015);
    let fills = filled_quantities(&simulator.poll_events());
    assert_eq!(fills[0].0, "ask-2");
    assert!((fills[0].1 - 0.00099999).abs() < 1e-12);
    assert_eq!(fills[1].0, "ask-1");
    assert!((fills[1].1 - 0.00050001).abs() < 1e-12);
}

/// A taker that printed through our prices took what rested on them on the
/// way, whether or not it had the quantity left to fill our order there.
#[test]
fn hellotrade_trade_through_clears_the_quantity_ahead() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(
        &mut simulator,
        1,
        &[(100.0, 5.0), (99.0, 4.0), (98.0, 1.0)],
        &[(101.0, 1.0)],
    );
    simulator
        .submit_order(2, GenericOrder::new("top", Side::Buy, 100.0, 10.0))
        .unwrap();
    simulator
        .submit_order(2, GenericOrder::new("next", Side::Buy, 99.0, 10.0))
        .unwrap();
    simulator.advance_to(2);
    simulator.poll_events();
    assert_eq!(ahead(&simulator, "top"), Some(5.0));
    assert_eq!(ahead(&simulator, "next"), Some(4.0));

    // The print at 98.5 only has the quantity to fill the better order.
    hellotrade_trade(&mut simulator, 3, Side::Sell, 98.5, 1.0);
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("top".to_owned(), 1.0)]
    );
    assert_eq!(ahead(&simulator, "top"), Some(0.0));
    assert_eq!(ahead(&simulator, "next"), Some(0.0));

    // The next image's quantity joined behind us, so the trade that takes it
    // reaches our order.
    hellotrade_image(
        &mut simulator,
        4,
        &[(100.0, 2.0), (99.0, 4.0), (98.0, 1.0)],
        &[(101.0, 1.0)],
    );
    assert_eq!(ahead(&simulator, "top"), Some(0.0));
    hellotrade_trade(&mut simulator, 5, Side::Sell, 100.0, 2.0);
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("top".to_owned(), 2.0)]
    );
}

/// An order at a better price than any level is at the front; one beyond
/// the deepest level shown waits to see its level before it has a place.
#[test]
fn hellotrade_order_places_by_what_the_image_shows() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(
        &mut simulator,
        1,
        &[(100.0, 5.0), (99.0, 5.0)],
        &[(101.0, 1.0)],
    );
    simulator
        .submit_order(2, GenericOrder::new("front", Side::Buy, 100.5, 1.0))
        .unwrap();
    simulator
        .submit_order(2, GenericOrder::new("deep", Side::Buy, 98.0, 1.0))
        .unwrap();
    simulator.advance_to(2);
    assert_eq!(ahead(&simulator, "front"), Some(0.0));
    assert_eq!(ahead(&simulator, "deep"), None);

    hellotrade_image(
        &mut simulator,
        3,
        &[(100.0, 5.0), (98.0, 7.0)],
        &[(101.0, 1.0)],
    );
    assert_eq!(ahead(&simulator, "deep"), Some(7.0));
    // Others joining our level go behind us.
    hellotrade_image(
        &mut simulator,
        4,
        &[(100.5, 3.0), (98.0, 7.0)],
        &[(101.0, 1.0)],
    );
    assert_eq!(ahead(&simulator, "front"), Some(0.0));
    // A level emptied inside the image puts an order at the front.
    hellotrade_image(
        &mut simulator,
        5,
        &[(100.5, 3.0), (97.0, 1.0)],
        &[(101.0, 1.0)],
    );
    assert_eq!(ahead(&simulator, "deep"), Some(0.0));
}

#[test]
fn hellotrade_post_only_and_crossing_orders_use_the_levels() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(
        &mut simulator,
        1,
        &[(99.0, 1.0)],
        &[(101.0, 0.5), (102.0, 2.0)],
    );
    simulator
        .submit(SubmitOrderRequest {
            post_only: true,
            price: 101.0,
            ..submit_request("post-only", HELLOTRADE, Side::Buy)
        })
        .unwrap();
    simulator
        .submit(SubmitOrderRequest {
            price: 102.0,
            ..submit_request("taker", HELLOTRADE, Side::Buy)
        })
        .unwrap();
    simulator.advance_to(1);
    let events = simulator.poll_events();
    assert!(events.iter().any(|event| matches!(
        event,
        OrderEvent::Rejected { internal_order_id, reason, .. }
            if internal_order_id.as_str() == "post-only"
                && reason == RejectReason::PostOnlyWouldCrossRestingLiquidity.id()
    )));
    let fills = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                price, quantity, ..
            } => Some((*price, *quantity)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(fills, vec![(101.0, 0.5), (102.0, 0.5)]);

    // What we took stays taken while the image still shows it.
    hellotrade_image(
        &mut simulator,
        2,
        &[(99.0, 1.0)],
        &[(101.0, 0.5), (102.0, 2.0)],
    );
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 2,
            post_only: true,
            price: 101.0,
            ..submit_request("post-only-2", HELLOTRADE, Side::Buy)
        })
        .unwrap();
    simulator.advance_to(2);
    assert!(simulator.poll_events().iter().any(|event| matches!(
        event,
        OrderEvent::Rejected { reason, .. }
            if reason == RejectReason::PostOnlyWouldCrossSimulatedLiquidity.id()
    )));
}

/// Binance has printed trades with a zero price and size. One taken at face
/// value would clear every level priced better, which is all of one side.
#[test]
fn a_level_trade_with_no_price_or_quantity_leaves_the_book_alone() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(&mut simulator, 1, &[(100.0, 5.0)], &[(101.0, 1.0)]);
    simulator
        .submit_order(2, GenericOrder::new("bid", Side::Buy, 100.0, 1.0))
        .unwrap();
    simulator.advance_to(2);
    simulator.poll_events();

    hellotrade_trade(&mut simulator, 3, Side::Sell, 0.0, 0.0);
    assert_eq!(ahead(&simulator, "bid"), Some(5.0));
    assert!(filled_quantities(&simulator.poll_events()).is_empty());

    // The bids it would have cleared still reject a post-only sell.
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 3,
            post_only: true,
            price: 100.0,
            ..submit_request("post-only", HELLOTRADE, Side::Sell)
        })
        .unwrap();
    simulator.advance_to(3);
    assert!(simulator.poll_events().iter().any(|event| matches!(
        event,
        OrderEvent::Rejected { reason, .. }
            if reason == RejectReason::PostOnlyWouldCrossRestingLiquidity.id()
    )));
}

#[test]
fn cancel_ahead_exponent_must_be_positive_and_finite() {
    let validate = |cancel_ahead_exponent| {
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_level_queue_model(crate::LevelQueueModel::Power {
                cancel_ahead_exponent,
            })
            .validate()
    };
    for exponent in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        let error = validate(exponent).unwrap_err().to_string();
        assert!(error.contains("cancel_ahead_exponent"), "{error}");
    }
    assert!(validate(1.0).is_ok());
}

#[test]
fn level_queue_models_differ_on_unexplained_cancellations_and_preserve_fifo() {
    let run_scenario = |model: crate::LevelQueueModel| -> (f64, f64) {
        let config = OrderBookExchangeSimulatorConfig::new(0, 0).with_level_queue_model(model);
        let mut sim = OrderBookExchangeSimulator::new(BYBIT, config);
        // Seed book: 40 bid at 100, ask at 101.
        level_changes(
            &mut sim,
            1,
            &[(Side::Buy, 100.0, 40.0), (Side::Sell, 101.0, 10.0)],
        );
        // Submit earlier bid o1 for 5 at 100 -> joins behind 40.
        sim.submit(SubmitOrderRequest {
            price: 100.0,
            quantity: 5.0,
            ..submit_request("o1", BYBIT, Side::Buy)
        })
        .unwrap();
        sim.advance_to(2);
        let _ = sim.poll_events();
        // Book grows to 60 (+20), then later bid o2 for 5 joins behind 60.
        level_changes(&mut sim, 3, &[(Side::Buy, 100.0, 60.0)]);
        sim.submit(SubmitOrderRequest {
            price: 100.0,
            quantity: 5.0,
            ..submit_request("o2", BYBIT, Side::Buy)
        })
        .unwrap();
        sim.advance_to(4);
        let _ = sim.poll_events();
        // Book grows to 100 (+40), then unexplained cancel of 70 (100 -> 30).
        level_changes(&mut sim, 5, &[(Side::Buy, 100.0, 100.0)]);
        level_changes(&mut sim, 6, &[(Side::Buy, 100.0, 30.0)]);
        // Sell trade of 30 prints at 100.
        level_trade(&mut sim, 7, Side::Sell, 100.0, 30.0);
        sim.advance_to(8);
        let mut o1 = 0.0;
        let mut o2 = 0.0;
        for event in sim.poll_events() {
            if let OrderEvent::Filled {
                internal_order_id,
                quantity,
                ..
            } = event
            {
                if internal_order_id.as_str() == "o1" {
                    o1 += quantity;
                } else if internal_order_id.as_str() == "o2" {
                    o2 += quantity;
                }
            }
        }
        (o1, o2)
    };

    // Under RiskAverse, both orders clamp to 30 ahead -> trade of 30 fills 0 on both.
    let (ra_o1, ra_o2) = run_scenario(crate::LevelQueueModel::RiskAverse);
    assert_eq!((ra_o1, ra_o2), (0.0, 0.0));

    // Under Power(2), o1 advances to 40 - 70*(0.4)^2 = 28.8 -> fills 1.2; o2 is at 30 -> fills 0.
    let (pw_o1, pw_o2) = run_scenario(crate::LevelQueueModel::Power {
        cancel_ahead_exponent: 2.0,
    });
    assert!((pw_o1 - 1.2).abs() < 1e-9, "pw_o1={pw_o1}");
    assert_eq!(
        pw_o2, 0.0,
        "later order must not fill ahead of earlier order"
    );
}

const BYBIT: &str = "BYBIT.BTCUSDTP";
const COINBASE: &str = "COINBASE.BTCUSD";
const MS: Timestamp = 1_000_000;

fn level_simulator(instrument: &str) -> OrderBookExchangeSimulator {
    OrderBookExchangeSimulator::new(instrument, OrderBookExchangeSimulatorConfig::new(0, 0))
}

/// One venue message changing each `(side, price, quantity)` level.
fn level_changes(
    simulator: &mut OrderBookExchangeSimulator,
    timestamp: Timestamp,
    changes: &[(Side, f64, f64)],
) {
    let instrument = simulator.instrument().clone();
    simulator.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        instrument,
        MultiLevelBookUpdate::new(
            timestamp,
            changes
                .iter()
                .map(|(side, price, quantity)| {
                    BookUpdate::new(timestamp, *side, *price, 0.0, *quantity)
                })
                .collect(),
        ),
    ));
}

fn level_trade(
    simulator: &mut OrderBookExchangeSimulator,
    timestamp: Timestamp,
    taker_side: Side,
    price: f64,
    quantity: f64,
) {
    let instrument = simulator.instrument().clone();
    simulator.on_market_data_update(&MarketDataUpdate::trade_update(
        instrument,
        TradeUpdate::new(timestamp, taker_side, price, quantity),
    ));
}

/// A bid for 2 at 100 behind 5, on a book of a bid at 100 and an ask at 101.
fn bid_behind_five(instrument: &str) -> OrderBookExchangeSimulator {
    let mut simulator = OrderBookExchangeSimulator::new(instrument, explicit_latencies(0, 0, 0));
    level_changes(
        &mut simulator,
        MS,
        &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 1.0)],
    );
    simulator
        .submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100.0, 2.0))
        .unwrap();
    simulator.advance_to(2 * MS);
    simulator.poll_events();
    assert_eq!(ahead(&simulator, "bid"), Some(5.0));
    simulator
}

#[test]
fn level_deltas_count_each_trade_once_in_either_arrival_order() {
    for instrument in [
        "ATLAS.BTCUSDTP",
        "ATLAS.ZROUSDT",
        "BINANCE.BTCUSDT",
        "BINANCE.BTCUSDTP",
        "BITGET.BTCUSDTP",
        "KUCOIN.BTCUSDTP",
        "LIGHTER.BTCUSDCP",
    ] {
        let mut simulator = bid_behind_five(instrument);
        // BBO shows two gone before the print.
        level_changes(&mut simulator, 3 * MS, &[(Side::Buy, 100.0, 3.0)]);
        level_trade(&mut simulator, 9 * MS, Side::Sell, 100.0, 2.0);
        assert_eq!(ahead(&simulator, "bid"), Some(3.0));

        // The next print precedes the depth change. An intervening ask
        // update leaves the bid intact.
        level_trade(&mut simulator, 20 * MS, Side::Sell, 100.0, 2.0);
        level_changes(&mut simulator, 25 * MS, &[(Side::Sell, 101.0, 2.0)]);
        level_changes(&mut simulator, 40 * MS, &[(Side::Buy, 100.0, 1.0)]);
        assert_eq!(ahead(&simulator, "bid"), Some(1.0));
        assert!(filled_quantities(&simulator.poll_events()).is_empty());

        level_trade(&mut simulator, 41 * MS, Side::Sell, 100.0, 2.0);
        let fills = filled_quantities(&simulator.poll_events());
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].1, 1.0);
    }
}

/// An Arcus trade and the book update it causes carry one engine time, and
/// either can arrive first.
#[test]
fn arcus_pairs_a_trade_with_its_book_change_by_engine_time() {
    let instrument = "ARCUS.BTCUSDGP";
    let bid_drop = |quantity: f64, received: Timestamp, engine: Timestamp| {
        let change = BookUpdate::new(received, Side::Buy, 100.0, 0.0, quantity);
        let update = MultiLevelBookUpdate::new(received, vec![change]);
        let mut update = MarketDataUpdate::multi_level_book_update(instrument, update);
        update.header.venue_timestamp_ns = Some(engine);
        update
    };
    let sell = |quantity: f64, received: Timestamp, engine: Timestamp| {
        let trade = TradeUpdate::new(received, Side::Sell, 100.0, quantity);
        let mut update = MarketDataUpdate::trade_update(instrument, trade);
        update.header.venue_timestamp_ns = Some(engine);
        update
    };

    for book_first in [true, false] {
        let mut simulator = bid_behind_five(instrument);
        // A trade takes 2 of the 5 ahead, 20 ms apart on the two channels.
        let (book_at, trade_at) = if book_first { (10, 30) } else { (30, 10) };
        let mut events = [
            (book_at, bid_drop(3.0, book_at * MS, 9 * MS)),
            (trade_at, sell(2.0, trade_at * MS, 9 * MS)),
        ];
        events.sort_by_key(|(at, _)| *at);
        for (_, event) in &events {
            simulator.on_market_data_update(event);
        }
        assert_eq!(ahead(&simulator, "bid"), Some(3.0), "{book_first}");

        // A trade the book has not shown yet takes the rest and part of ours.
        simulator.on_market_data_update(&sell(4.0, 40 * MS, 39 * MS));
        let fills = filled_quantities(&simulator.poll_events());
        assert_eq!(fills, [("bid".into(), 1.0)], "{book_first}");
    }

    // A cancel just before an unrelated trade is not that trade's book change.
    let mut simulator = bid_behind_five(instrument);
    simulator.on_market_data_update(&bid_drop(3.0, 10 * MS, 9 * MS));
    let canceled = ahead(&simulator, "bid").unwrap();
    simulator.on_market_data_update(&sell(2.0, 12 * MS, 11 * MS));
    assert_eq!(ahead(&simulator, "bid"), Some(canceled - 2.0));
}

#[test]
fn atlas_book_lead_includes_the_last_nanosecond() {
    for instrument in ["ATLAS.BTCUSDTP", "ATLAS.ZROUSDT"] {
        for (lead, expected) in [(15 * MS, 3.0), (15 * MS + 1, 1.0)] {
            let mut simulator = bid_behind_five(instrument);
            level_changes(&mut simulator, 3 * MS, &[(Side::Buy, 100.0, 3.0)]);
            level_trade(&mut simulator, 3 * MS + lead, Side::Sell, 100.0, 2.0);
            assert_eq!(ahead(&simulator, "bid"), Some(expected));
        }
    }
}

fn seed_kalshi(s: &mut OrderBookExchangeSimulator, side: Side, price: f64, quantity: f64) {
    let level = vec![FeedBookLevel::aggregate(price, quantity)];
    let (bids, asks) = match side {
        Side::Buy => (level, vec![]),
        Side::Sell => (vec![], level),
    };
    s.on_book_snapshot(&BookSnapshot::new(MS, s.instrument().clone(), bids, asks));
}

#[test]
fn kalshi_waits_for_first_snapshot_before_matching() {
    for recorder in [false, true] {
        let mut s = level_simulator("KALSHI.TEST");
        level_changes(&mut s, MS, &[(Side::Buy, 0.51, 100.)]);
        s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 0.50, 2.))
            .unwrap();
        level_trade(&mut s, 3 * MS, Side::Sell, 0.50, 1.);
        level_changes(&mut s, 4 * MS, &[(Side::Sell, 0.49, 5.)]);
        assert!(filled_quantities(&s.poll_events()).is_empty());
        assert_eq!(ahead(&s, "bid"), None);

        let book = BookSnapshot::new(
            5 * MS,
            "KALSHI.TEST",
            vec![FeedBookLevel::aggregate(0.50, 3.)],
            Vec::<FeedBookLevel>::new(),
        );
        s.on_market_data_update(&if recorder {
            MarketDataUpdate::recorder_book_snapshot(book)
        } else {
            MarketDataUpdate::book_snapshot(book)
        });
        assert_eq!(ahead(&s, "bid"), Some(3.));
        level_trade(&mut s, 6 * MS, Side::Sell, 0.50, 4.);
        assert_eq!(
            filled_quantities(&s.poll_events()),
            vec![("bid".into(), 1.)]
        );
    }
}

#[test]
fn kalshi_small_amend_deducts_fractional_fills_without_subtracting_large_balances() {
    for trade_ms in [6, 12] {
        let config = OrderBookExchangeSimulatorConfig::new(0, 10).with_fill_delta_vs_md_ms(20);
        let mut s = OrderBookExchangeSimulator::new("KALSHI.TEST", config);
        seed_kalshi(&mut s, Side::Buy, 0.40, 1.);
        s.submit_generic(2 * MS, GenericOrder::new("parent", Side::Buy, 0.50, 5000.))
            .unwrap();
        if trade_ms < 10 {
            level_trade(&mut s, trade_ms * MS, Side::Sell, 0.50, 0.03);
        }
        s.advance_to(10 * MS);
        s.replace_generic(
            10 * MS,
            GenericReplace::new(
                GenericCancel::new("parent", None),
                GenericOrder::new("child", Side::Buy, 0.51, 0.04),
            ),
            true,
        )
        .unwrap();
        if trade_ms > 10 {
            level_trade(&mut s, trade_ms * MS, Side::Sell, 0.50, 0.03);
        }
        level_trade(&mut s, 35 * MS, Side::Sell, 0.51, 0.01);
        s.advance_to(60 * MS);
        assert_eq!(
            filled_quantities(&s.poll_events()),
            vec![("parent".into(), 0.03), ("child".into(), 0.04 - 0.03)]
        );
    }
}

fn amend_with_parent_fill(
    instrument: &str,
    config: OrderBookExchangeSimulatorConfig,
    trade_ms: u64,
    requested: f64,
) -> OrderBookExchangeSimulator {
    let mut s = OrderBookExchangeSimulator::new(instrument, config);
    s.on_book_snapshot(&BookSnapshot::new(
        MS,
        instrument,
        vec![FeedBookLevel::aggregate(0.40, 15.)],
        vec![FeedBookLevel::aggregate(0.60, 3.)],
    ));
    s.submit_generic(2 * MS, GenericOrder::new("parent", Side::Buy, 0.50, 10.))
        .unwrap();
    s.advance_to(3 * MS);
    if trade_ms < 10 {
        level_trade(&mut s, trade_ms * MS, Side::Sell, 0.50, 3.);
    }
    s.poll_events_until(10 * MS);
    s.replace_generic(
        10 * MS,
        GenericReplace::new(
            GenericCancel::new("parent", None),
            GenericOrder::new("child", Side::Buy, 0.51, requested),
        ),
        true,
    )
    .unwrap();
    if trade_ms >= 10 {
        level_trade(&mut s, trade_ms * MS, Side::Sell, 0.50, 3.);
    }
    s.advance_to(20 * MS);
    s
}

#[test]
fn kalshi_amend_only_deducts_parent_fills_unknown_at_send() {
    let config = OrderBookExchangeSimulatorConfig::new(0, 10);
    for (config, trade_ms, expected) in [
        (config, 6, 5.),
        (config, 12, 2.),
        (config.with_fill_delta_vs_md_ms(20), 6, 2.),
        (config.with_fill_delta_vs_md_ms(20), 12, 2.),
        (config.on_venue_time(5), 6, 2.),
        (config.on_venue_time(5), 4, 5.),
    ] {
        let mut s = amend_with_parent_fill("KALSHI.TEST", config, trade_ms, 5.);
        assert_eq!(
            s.live_order(&"child".into()).unwrap().remaining_size,
            expected
        );
        s.advance_to(35 * MS);
        s.poll_events_until(35 * MS);
        level_trade(&mut s, 40 * MS, Side::Sell, 0.51, 10.);
        s.advance_to(65 * MS);
        assert_eq!(
            filled_quantities(&s.poll_events()),
            vec![("child".into(), expected)]
        );
        assert!(s.live_order(&"child".into()).is_none());
    }
}

#[test]
fn kalshi_unreported_fill_follows_amends_until_receipt() {
    let config = OrderBookExchangeSimulatorConfig::new(0, 10).with_fill_delta_vs_md_ms(30);
    let mut s = amend_with_parent_fill("KALSHI.TEST", config, 12, 5.);
    // The parent fill reaches the sender at 42 ms.
    for (at, parent, child, expected) in [(21, "child", "second", 3.), (43, "second", "third", 6.)]
    {
        s.advance_to(at * MS);
        s.poll_events_until(at * MS);
        s.replace_generic(
            at * MS,
            GenericReplace::new(
                GenericCancel::new(parent, None),
                GenericOrder::new(child, Side::Buy, 0.51, 6.),
            ),
            true,
        )
        .unwrap();
        s.advance_to((at + 10) * MS);
        assert_eq!(
            s.live_order(&child.into()).unwrap().remaining_size,
            expected
        );
    }
}

#[test]
fn kalshi_amend_at_or_below_filled_count_never_rests_a_child() {
    let config = OrderBookExchangeSimulatorConfig::new(0, 10);
    let mut exact = amend_with_parent_fill("KALSHI.TEST", config, 12, 3.);
    assert!(exact.live_order(&"parent".into()).is_none());
    assert!(exact.live_order(&"child".into()).is_none());
    assert!(matches!(
        exact.poll_events().last(),
        Some(OrderEvent::Expired { .. })
    ));

    let mut below = amend_with_parent_fill("KALSHI.TEST", config, 12, 2.);
    assert_eq!(
        below.live_order(&"parent".into()).unwrap().remaining_size,
        7.
    );
    assert!(below.live_order(&"child".into()).is_none());
    assert!(matches!(
        below.poll_events().last(),
        Some(OrderEvent::Rejected {
            reason: monte_execution::RejectReason::InvalidSize(_),
            ..
        })
    ));
}

#[test]
fn qfex_refuses_to_modify_a_partially_filled_order() {
    let instrument = "QFEX.AAPLUSDP";
    let config = OrderBookExchangeSimulatorConfig::new(0, 10);
    // Filled before the modify is sent, then while it is in flight.
    for trade_ms in [6, 12] {
        let mut s = amend_with_parent_fill(instrument, config, trade_ms, 7.);
        let parent = s.live_order(&"parent".into()).unwrap();
        assert_eq!((parent.price, parent.remaining_size), (0.50, 7.));
        assert!(s.live_order(&"child".into()).is_none());
        let events = s.poll_events();
        assert!(
            matches!(
                &events[events.len() - 2..],
                [
                    OrderEvent::CancelRejected {
                        reason: monte_execution::RejectReason::BatchRolledBack,
                        ..
                    },
                    OrderEvent::Rejected {
                        reason: monte_execution::RejectReason::VenueError(_),
                        ..
                    },
                ]
            ),
            "filled at {trade_ms} ms: {events:?}"
        );
    }

    // An unfilled order can be modified: the trade lands after the modify.
    let s = amend_with_parent_fill(instrument, config, 25, 7.);
    assert!(s.live_order(&"parent".into()).is_none());
    assert!(s.live_order(&"child".into()).is_some());
}

/// QFEX cancels the new order of an unanswered modify by the client order ID
/// it shares with its parent, so a refused modify leaves the cancel to end the
/// parent. OKX holds the cancel back, so there the parent keeps resting.
#[test]
fn a_cancel_of_a_refused_qfex_modify_ends_the_parent() {
    // The modify is refused at 20 ms, for a partial fill, then for crossing
    // the ask. The cancel is sent before that, or after it but before the
    // refusal reaches the strategy at 26 ms.
    let config = OrderBookExchangeSimulatorConfig::new(0, 10);
    for (instrument, trade, price, reply_ms, cancel_ms, ends) in [
        ("QFEX.AAPLUSDP", true, 0.51, 0, 15, true),
        ("QFEX.AAPLUSDP", false, 0.60, 0, 15, true),
        ("QFEX.AAPLUSDP", true, 0.51, 6, 15, true),
        ("QFEX.AAPLUSDP", true, 0.51, 6, 25, true),
        ("QFEX.AAPLUSDP", false, 0.60, 6, 25, true),
        ("OKX.BTCUSDTP", false, 0.60, 0, 15, false),
    ] {
        let config = if reply_ms > 0 {
            config.on_venue_time(reply_ms)
        } else {
            config
        };
        let mut s = OrderBookExchangeSimulator::new(instrument, config);
        s.on_book_snapshot(&BookSnapshot::new(
            MS,
            instrument,
            vec![FeedBookLevel::aggregate(0.40, 15.)],
            vec![FeedBookLevel::aggregate(0.60, 3.)],
        ));
        // The order manager must accept every event the simulator emits.
        let mut manager = OrderManager::new("Strategy:test");
        let actor_id = ActorId::from("Quoter:q1");
        let request = |manager: &mut OrderManager, intent, at| {
            manager.apply_intents([intent], at).unwrap().remove(0)
        };
        let deliver = |s: &mut OrderBookExchangeSimulator, manager: &mut OrderManager, at| {
            s.advance_to(at);
            let events = s.poll_events_until(at);
            for event in &events {
                manager.apply_order_event(event.clone()).unwrap();
            }
            events
        };

        let submit = OrderIntent::SubmitLimit {
            actor_id: actor_id.clone(),
            instrument: instrument.into(),
            side: Side::Buy,
            price: 0.50,
            quantity: 10.,
            post_only: true,
        };
        let OrderRequest::Submit(submit) = request(&mut manager, submit, 2 * MS) else {
            panic!("expected a submit");
        };
        let parent = submit.internal_order_id.clone();
        s.submit_generic(2 * MS, GenericOrder::from(&submit))
            .unwrap();
        deliver(&mut s, &mut manager, 9 * MS);

        let modify = OrderIntent::ModifyLimit {
            actor_id: actor_id.clone(),
            instrument: instrument.into(),
            side: Side::Buy,
            price,
            quantity: 10.,
        };
        let OrderRequest::Replace(modify) = request(&mut manager, modify, 10 * MS) else {
            panic!("expected a modify");
        };
        let child = modify.submit.internal_order_id.clone();
        s.replace_generic(10 * MS, GenericReplace::from(&modify), true)
            .unwrap();
        if trade {
            level_trade(&mut s, 12 * MS, Side::Sell, 0.50, 3.);
        }

        let cancel = OrderIntent::Cancel {
            actor_id,
            instrument: instrument.into(),
            side: Side::Buy,
        };
        deliver(&mut s, &mut manager, cancel_ms * MS);
        let OrderRequest::Cancel(cancel) = request(&mut manager, cancel, cancel_ms * MS) else {
            panic!("expected a cancel");
        };
        assert_eq!(cancel.internal_order_id, child);
        s.cancel_generic(cancel_ms * MS, GenericCancel::from(&cancel))
            .unwrap();

        let arrives_ms = cancel_ms + 10;
        deliver(&mut s, &mut manager, (arrives_ms - 1) * MS);
        assert!(s.live_order(&parent).is_some());
        assert!(s.live_order(&child).is_none());
        s.advance_to(arrives_ms * MS);
        assert_eq!(
            s.live_order(&parent).is_none(),
            ends,
            "{instrument} at {price}, canceled at {cancel_ms} ms"
        );
        let mut events = deliver(&mut s, &mut manager, (arrives_ms + reply_ms) * MS);
        // With delayed replies, the refusal can still be on its way.
        events.retain(|event| {
            !matches!(
                event,
                OrderEvent::CancelRejected { .. } | OrderEvent::Rejected { .. }
            )
        });
        if ends {
            // The refusal left the parent resting with no cancel of its own.
            assert!(
                matches!(
                    &events[..],
                    [OrderEvent::Expired { timestamp, internal_order_id, .. }]
                        if *timestamp == (arrives_ms + reply_ms) * MS
                            && *internal_order_id == parent
                ),
                "{events:?}"
            );
        } else {
            assert!(events.is_empty(), "{events:?}");
        }
    }
}

#[test]
fn a_modify_that_names_a_total_deducts_fills_in_flight() {
    let config = OrderBookExchangeSimulatorConfig::new(0, 10);
    for (instrument, trade_ms, expected) in [
        ("BINANCE.BTCUSDTP", 6, 10.),
        ("BINANCE.BTCUSDTP", 12, 7.),
        ("OKX.BTCUSDTP", 6, 10.),
        ("OKX.BTCUSDTP", 12, 7.),
        ("OKX.BTCUSDT", 12, 7.),
        ("BASED.BTCUSDP", 6, 10.),
        ("BASED.BTCUSDP", 12, 7.),
        // Spot cancels and places a separate order.
        ("BINANCE.BTCUSDT", 12, 10.),
    ] {
        let mut s = amend_with_parent_fill(instrument, config, trade_ms, 10.);
        s.advance_to(35 * MS);
        s.poll_events_until(35 * MS);
        level_trade(&mut s, 40 * MS, Side::Sell, 0.51, 50.);
        s.advance_to(65 * MS);
        assert_eq!(
            filled_quantities(&s.poll_events()),
            vec![("child".into(), expected)],
            "{instrument} filled at {trade_ms} ms"
        );
    }
}

#[test]
fn fractional_fills_exhaust_a_large_modify_without_leaving_a_resting_order() {
    let config = OrderBookExchangeSimulatorConfig::new(0, 10);
    let instrument = "BINANCE.XRPUSDTP";
    let mut s = OrderBookExchangeSimulator::new(instrument, config);
    s.on_book_snapshot(&BookSnapshot::new(
        MS,
        instrument,
        vec![FeedBookLevel::aggregate(0.40, 15.)],
        vec![FeedBookLevel::aggregate(0.60, 3.)],
    ));
    s.submit_generic(
        2 * MS,
        GenericOrder::new("parent", Side::Buy, 0.50, 1_100_000.),
    )
    .unwrap();
    s.advance_to(3 * MS);
    s.replace_generic(
        10 * MS,
        GenericReplace::new(
            GenericCancel::new("parent", None),
            GenericOrder::new("child", Side::Buy, 0.51, 1_000_000.),
        ),
        true,
    )
    .unwrap();
    // Exactly 1,000,000 in decimal. Sequential subtraction leaves about 1.16e-9.
    for i in 0..24 {
        level_trade(&mut s, 12 * MS + i * 1000, Side::Sell, 0.50, 1_000.2);
    }
    level_trade(&mut s, 13 * MS, Side::Sell, 0.50, 975_995.2);
    s.advance_to(20 * MS);
    assert!(s.live_order(&"parent".into()).is_none());
    assert!(s.live_order(&"child".into()).is_none());
    assert!(matches!(
        s.poll_events().last(),
        Some(OrderEvent::Rejected {
            reason: monte_execution::RejectReason::InvalidSize(_),
            ..
        })
    ));
}

#[test]
fn a_modify_total_already_filled_ends_the_order_as_its_venue_does() {
    let config = OrderBookExchangeSimulatorConfig::new(0, 10);
    for requested in [3., 2.] {
        for instrument in ["BINANCE.BTCUSDTP", "BASED.BTCUSDP"] {
            let mut s = amend_with_parent_fill(instrument, config, 12, requested);
            assert!(s.live_order(&"parent".into()).is_none(), "{instrument}");
            assert!(s.live_order(&"child".into()).is_none(), "{instrument}");
            let events = s.poll_events();
            assert!(
                matches!(
                    &events[events.len() - 2..],
                    [
                        OrderEvent::CancelAccepted { internal_order_id: parent, .. },
                        OrderEvent::Rejected {
                            internal_order_id: child,
                            reason: monte_execution::RejectReason::InvalidSize(_),
                            ..
                        },
                    ] if parent.as_str() == "parent" && child.as_str() == "child"
                ),
                "{instrument} asked for {requested}: {events:?}"
            );
        }

        let mut okx = amend_with_parent_fill("OKX.BTCUSDTP", config, 12, requested);
        assert!(okx.live_order(&"parent".into()).is_none());
        assert!(okx.live_order(&"child".into()).is_none());
        let events = okx.poll_events();
        assert!(
            matches!(
                events.last(),
                Some(OrderEvent::Expired { internal_order_id, .. })
                    if internal_order_id.as_str() == "child"
            ),
            "OKX asked for {requested}: {events:?}"
        );
    }
}

#[test]
fn kalshi_perp_wire_rounding_cannot_bypass_queue_priority() {
    let mut s = level_simulator("KALSHI.PERP.BTCUSDP");
    let wire = 4.4948 / 0.0001;
    assert!(wire < 44_948.0);
    s.on_book_snapshot(&BookSnapshot::new(
        MS,
        s.instrument().clone(),
        vec![FeedBookLevel::aggregate(wire, 5.)],
        Vec::<FeedBookLevel>::new(),
    ));
    s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 44_948., 2.))
        .unwrap();
    level_trade(&mut s, 3 * MS, Side::Sell, wire, 1.);
    level_changes(&mut s, 4 * MS, &[(Side::Buy, wire, 4.)]);
    assert_eq!(ahead(&s, "bid"), Some(4.));
    assert!(filled_quantities(&s.poll_events()).is_empty());
    // A genuinely lower tick still trades through.
    level_trade(&mut s, 5 * MS, Side::Sell, 44_947., 1.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 1.)]
    );
}

#[test]
fn kalshi_empty_levels_beyond_the_last_bid_have_zero_ahead() {
    let mut s = level_simulator("KALSHI.TEST");
    seed_kalshi(&mut s, Side::Buy, 0.50, 1.);
    s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 0.49, 2.))
        .unwrap();
    level_changes(&mut s, 3 * MS, &[(Side::Buy, 0.49, 5.)]);
    assert_eq!(ahead(&s, "bid"), Some(0.));
    level_changes(&mut s, 4 * MS, &[(Side::Buy, 0.50, 0.)]);
    level_trade(&mut s, 5 * MS, Side::Sell, 0.49, 1.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 1.)]
    );
}

#[test]
fn kalshi_empty_seed_resumes_deltas_after_a_gap() {
    let mut s = level_simulator("KALSHI.TEST");
    let empty = |ts| {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            ts,
            "KALSHI.TEST",
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ))
    };
    s.on_market_data_update(&empty(MS));
    s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 0.50, 2.))
        .unwrap();
    level_changes(&mut s, 3 * MS, &[(Side::Sell, 0.50, 1.)]);
    assert!(filled_quantities(&s.poll_events()).is_empty());
    let mut seed = empty(4 * MS);
    seed.header.source_event_type =
        monte_feed::SourceEventType::Generic(monte_feed::GenericSourceEventType::EmptyBookSeed);
    s.on_market_data_update(&seed);
    level_changes(&mut s, 5 * MS, &[(Side::Sell, 0.50, 1.)]);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 1.)]
    );
}

#[test]
fn kalshi_minute_image_does_not_restore_spent_depth_but_a_venue_seed_does() {
    for recorder in [true, false] {
        let mut s = level_simulator("KALSHI.TEST");
        seed_kalshi(&mut s, Side::Sell, 0.51, 5.);
        level_trade(&mut s, 2 * MS, Side::Buy, 0.51, 5.);
        let book = BookSnapshot::new(
            3 * MS,
            "KALSHI.TEST",
            Vec::<FeedBookLevel>::new(),
            vec![FeedBookLevel::aggregate(0.51, 5.)],
        );
        s.on_market_data_update(&if recorder {
            MarketDataUpdate::recorder_book_snapshot(book)
        } else {
            MarketDataUpdate::book_snapshot(book)
        });
        s.submit(SubmitOrderRequest {
            timestamp: 4 * MS,
            price: 0.51,
            time_in_force: TimeInForce::Ioc,
            order_type: OrderType::Ioc,
            ..submit_request("ioc", "KALSHI.TEST", Side::Buy)
        })
        .unwrap();
        s.advance_to(4 * MS);
        assert_eq!(filled_quantities(&s.poll_events()).is_empty(), recorder);
    }
}

#[test]
fn kalshi_book_lead_includes_five_milliseconds() {
    for (lead, expected) in [(5 * MS, 3.), (5 * MS + 1, 1.)] {
        let mut s = level_simulator("KALSHI.PERP.XRPUSDP");
        seed_kalshi(&mut s, Side::Buy, 100., 5.);
        s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
            .unwrap();
        level_changes(&mut s, 3 * MS, &[(Side::Buy, 100., 3.)]);
        level_trade(&mut s, 3 * MS + lead, Side::Sell, 100., 2.);
        assert_eq!(ahead(&s, "bid"), Some(expected));
    }
}

#[test]
fn bybit_off_book_prints_do_not_consume_the_queue() {
    for (block_trade, rpi) in [(Some(true), None), (None, Some(true))] {
        let mut simulator = bid_behind_five(BYBIT);
        simulator.on_market_data_update(&MarketDataUpdate::public_trade_update(
            BYBIT,
            monte_feed::PublicTradeUpdate::Bybit(monte_feed::BybitTradeUpdate {
                trade_update: TradeUpdate::new(3 * MS, Side::Sell, 100., 10.),
                block_trade,
                rpi,
            }),
        ));
        assert_eq!(ahead(&simulator, "bid"), Some(5.0));
        assert!(filled_quantities(&simulator.poll_events()).is_empty());
    }
}

fn off_book_trade(
    simulator: &mut OrderBookExchangeSimulator,
    trade_update: TradeUpdate,
    block: bool,
) {
    let instrument = simulator.instrument().clone();
    let trade = if instrument.as_str().starts_with("OKX.") {
        monte_feed::PublicTradeUpdate::Okx(monte_feed::OkxTradeUpdate {
            trade_update,
            count: None,
            rpi: Some(true),
        })
    } else if !instrument.as_str().starts_with("BYBIT.") {
        monte_feed::PublicTradeUpdate::Rpi(trade_update)
    } else {
        monte_feed::PublicTradeUpdate::Bybit(monte_feed::BybitTradeUpdate {
            trade_update,
            block_trade: Some(block),
            rpi: Some(!block),
        })
    };
    simulator.on_market_data_update(&MarketDataUpdate::public_trade_update(instrument, trade));
}

/// An RPI print fills orders priced better than it, best first and up to its
/// size, and never one at its own price.
#[test]
fn rpi_prints_fill_only_better_priced_orders() {
    for instrument in [
        BYBIT,
        "OKX.BTCUSDTP",
        "BINANCE.BTCUSDTP",
        "BITGET.BTCUSDTP",
        "KUCOIN.BTCUSDTP",
    ] {
        for (resting, taker, best, middle, at_print) in [
            (Side::Buy, Side::Sell, 100.75, 100.5, 100.25),
            (Side::Sell, Side::Buy, 100.25, 100.5, 100.75),
        ] {
            let mut simulator =
                OrderBookExchangeSimulator::new(instrument, explicit_latencies(0, 0, 0));
            level_changes(
                &mut simulator,
                MS,
                &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 5.0)],
            );
            // Worst first, so that price and not arrival decides who fills.
            for (id, price) in [("at", at_print), ("middle", middle), ("best", best)] {
                simulator
                    .submit_order(2 * MS, GenericOrder::new(id, resting, price, 2.0))
                    .unwrap();
            }
            simulator.advance_to(2 * MS);
            simulator.poll_events();

            // Three units fill all of the best order and half of the next.
            let print = |ts, size| TradeUpdate::new(ts * MS, taker, at_print, size);
            off_book_trade(&mut simulator, print(3, 3.0), false);
            let fills = simulator
                .poll_events()
                .iter()
                .filter_map(|event| match event {
                    OrderEvent::Filled {
                        internal_order_id,
                        price,
                        quantity,
                        ..
                    } => Some((internal_order_id.to_string(), *price, *quantity)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                fills,
                [("best".into(), best, 2.0), ("middle".into(), middle, 1.0)]
            );

            // A larger print still leaves the order at its own price alone.
            off_book_trade(&mut simulator, print(4, 10.0), false);
            assert_eq!(
                filled_quantities(&simulator.poll_events()),
                [("middle".into(), 1.0)]
            );
        }
    }
}

#[test]
fn off_book_prints_through_an_order_leave_visible_depth_alone() {
    for (instrument, block) in [(BYBIT, false), (BYBIT, true), ("KUCOIN.BTCUSDTP", false)] {
        let mut simulator = bid_behind_five(instrument);
        let print = TradeUpdate::new(3 * MS, Side::Sell, 99.5, 1.0);
        off_book_trade(&mut simulator, print, block);
        // The taker of an RPI order would have met our bid first. A block
        // trade was negotiated away from the book, so it fills nothing.
        let expected = if block {
            vec![]
        } else {
            vec![("bid".to_owned(), 1.0)]
        };
        assert_eq!(filled_quantities(&simulator.poll_events()), expected);
        let expected_ahead = if block { 5.0 } else { 0.0 };
        assert_eq!(ahead(&simulator, "bid"), Some(expected_ahead));

        // The visible five units are still there for an IOC to take.
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 4 * MS,
                price: 100.0,
                quantity: 9.0,
                time_in_force: TimeInForce::Ioc,
                order_type: OrderType::Ioc,
                ..submit_request("ioc", instrument, Side::Sell)
            })
            .unwrap();
        simulator.advance_to(4 * MS);
        let taken: f64 = filled_quantities(&simulator.poll_events())
            .iter()
            .filter(|(id, _)| id == "ioc")
            .map(|(_, quantity)| quantity)
            .sum();
        assert_eq!(taken, 5.0);
    }
}

/// An RPI print's taker took everything ahead of the orders it passed, so the
/// next trade at their price reaches them, including one the print had no size
/// left to fill. A book message still showing the level puts nothing back.
#[test]
fn rpi_prints_clear_the_queue_ahead_of_orders_they_pass() {
    for (instrument, shown_after) in [BYBIT, "KUCOIN.BTCUSDTP"]
        .into_iter()
        .flat_map(|name| [None, Some(3.0), Some(5.0)].map(|shown| (name, shown)))
    {
        let mut simulator = bid_behind_five(instrument);
        simulator
            .submit_order(2 * MS, GenericOrder::new("later", Side::Buy, 100.0, 2.0))
            .unwrap();
        simulator.advance_to(2 * MS);
        simulator.poll_events();

        let print = TradeUpdate::new(3 * MS, Side::Sell, 99.5, 1.0);
        off_book_trade(&mut simulator, print, false);
        assert_eq!(
            filled_quantities(&simulator.poll_events()),
            [("bid".to_owned(), 1.0)]
        );
        if let Some(quantity) = shown_after {
            level_changes(&mut simulator, 200 * MS, &[(Side::Buy, 100.0, quantity)]);
        }
        assert_eq!(ahead(&simulator, "bid"), Some(0.0));
        assert_eq!(ahead(&simulator, "later"), Some(0.0));

        simulator.on_trade_update(
            &InstrumentId::from(instrument),
            &TradeUpdate::new(400 * MS, Side::Sell, 100.0, 3.0),
        );
        assert_eq!(
            filled_quantities(&simulator.poll_events()),
            [("bid".to_owned(), 1.0), ("later".to_owned(), 2.0)]
        );
    }
}

/// KuCoin's book can show a sweep before its trades. The RPI part fills an
/// order it passes, and the late ordinary trade, which took what was ahead of
/// that order, must not fill it again.
#[test]
fn a_late_trade_ahead_of_an_rpi_print_does_not_fill_the_order_again() {
    for rpi_first in [true, false] {
        let mut simulator = bid_behind_five("KUCOIN.BTCUSDTP");
        level_changes(&mut simulator, 3 * MS, &[(Side::Buy, 100.0, 0.0)]);
        let rpi = TradeUpdate::new(4 * MS, Side::Sell, 99.5, 1.0);
        if rpi_first {
            off_book_trade(&mut simulator, rpi, false);
        }
        level_trade(&mut simulator, 5 * MS, Side::Sell, 100.0, 5.0);
        if !rpi_first {
            off_book_trade(
                &mut simulator,
                TradeUpdate {
                    timestamp: 6 * MS,
                    ..rpi
                },
                false,
            );
        }
        assert_eq!(
            filled_quantities(&simulator.poll_events()),
            [("bid".to_owned(), 1.0)],
            "rpi_first: {rpi_first}"
        );
    }
}

#[test]
fn kalshi_only_book_trades_consume_the_queue_in_either_message_order() {
    for instrument in ["KALSHI.KXBTC-26DEC31-T100000", "KALSHI.PERP.XRPUSDP"] {
        for book_first in [true, false] {
            let mut simulator = level_simulator(instrument);
            seed_kalshi(&mut simulator, Side::Buy, 0.5, 5.0);
            simulator
                .submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 0.5, 2.0))
                .unwrap();
            simulator.on_market_data_update(&MarketDataUpdate::public_trade_update(
                instrument,
                monte_feed::PublicTradeUpdate::KalshiBlock(TradeUpdate::new(
                    3 * MS,
                    Side::Sell,
                    0.5,
                    10.0,
                )),
            ));
            assert_eq!(ahead(&simulator, "bid"), Some(5.0));

            // One match removes three contracts, reported on both channels.
            if book_first {
                level_changes(&mut simulator, 4 * MS, &[(Side::Buy, 0.5, 2.0)]);
            }
            level_trade(&mut simulator, 5 * MS, Side::Sell, 0.5, 3.0);
            if !book_first {
                level_changes(&mut simulator, 6 * MS, &[(Side::Buy, 0.5, 2.0)]);
            }
            assert_eq!(ahead(&simulator, "bid"), Some(2.0));
            assert!(filled_quantities(&simulator.poll_events()).is_empty());
            level_trade(&mut simulator, 7 * MS, Side::Sell, 0.5, 3.0);
            let fills = filled_quantities(&simulator.poll_events());
            assert_eq!(fills.len(), 1);
            assert_eq!(fills[0].1, 1.0);
        }
    }
}

/// A venue that sends changes moves an order's queue only by the changes to
/// its own level, and a change that follows a trade is not a cancel.
#[test]
fn level_changes_move_the_queue_of_their_own_level() {
    for instrument in [
        BYBIT,
        "BASED.BTCUSDTP",
        "CDC.BTCUSD",
        "CDC.BTCUSDP",
        "KUCOIN.BTCUSDT",
        "TRAVIX.BTCUSDCP",
    ] {
        check_level_changes(instrument);
    }
}

fn check_level_changes(instrument: &str) {
    let mut simulator = bid_behind_five(instrument);
    level_changes(&mut simulator, 3 * MS, &[(Side::Sell, 101.0, 2.0)]);
    assert_eq!(ahead(&simulator, "bid"), Some(5.0));

    // 3 joins behind us, then 4 is canceled: (5/8)^2 of it was ahead.
    level_changes(&mut simulator, 4 * MS, &[(Side::Buy, 100.0, 8.0)]);
    level_changes(&mut simulator, 5 * MS, &[(Side::Buy, 100.0, 4.0)]);
    let expected = 5.0 - 4.0 * 25.0 / 64.0;
    assert!((ahead(&simulator, "bid").unwrap() - expected).abs() < 1e-9);

    level_trade(&mut simulator, 6 * MS, Side::Sell, 100.0, 2.0);
    level_changes(&mut simulator, 7 * MS, &[(Side::Buy, 100.0, 2.0)]);
    assert!((ahead(&simulator, "bid").unwrap() - (expected - 2.0)).abs() < 1e-9);
    assert!(filled_quantities(&simulator.poll_events()).is_empty());

    level_trade(&mut simulator, 8 * MS, Side::Sell, 100.0, 2.0);
    let fills = filled_quantities(&simulator.poll_events());
    assert_eq!(fills.len(), 1);
    assert!((fills[0].1 - (2.0 - (expected - 2.0))).abs() < 1e-9);
}

/// A level a change leaves resting proves nothing on the other side rests
/// through it, as the strategy's feed reads it: the stale ask goes, and a
/// post-only bid priced at it rests.
#[test]
fn a_level_change_removes_the_levels_it_crosses() {
    let mut simulator = level_simulator(BYBIT);
    level_changes(
        &mut simulator,
        MS,
        &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 1.0)],
    );
    level_changes(&mut simulator, 2 * MS, &[(Side::Buy, 101.5, 1.0)]);
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 3 * MS,
            post_only: true,
            price: 101.0,
            ..submit_request("bid", BYBIT, Side::Buy)
        })
        .unwrap();
    simulator.advance_to(3 * MS);
    let events = simulator.poll_events();
    assert!(
        events
            .iter()
            .any(|event| matches!(event, OrderEvent::Accepted { .. })),
        "{events:?}"
    );
    assert_eq!(ahead(&simulator, "bid"), Some(0.0));
}

/// A trade takes its levels until a change shows them, or for a second if
/// none comes: the book had already shown it.
#[test]
fn a_trade_takes_a_changed_level_until_a_change_shows_it() {
    let mut simulator = level_simulator(BYBIT);
    level_changes(
        &mut simulator,
        MS,
        &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 4.0)],
    );
    level_trade(&mut simulator, 2 * MS, Side::Sell, 100.0, 3.0);
    let join = |simulator: &mut OrderBookExchangeSimulator, id: &str, timestamp| {
        simulator
            .submit_order(timestamp, GenericOrder::new(id, Side::Buy, 100.0, 1.0))
            .unwrap();
        simulator.advance_to(timestamp);
        ahead(simulator, id)
    };
    assert_eq!(join(&mut simulator, "soon", 3 * MS), Some(2.0));
    // An unrelated message a second later: the trade was in the book.
    level_changes(&mut simulator, 1_003 * MS, &[(Side::Sell, 101.0, 3.0)]);
    assert_eq!(join(&mut simulator, "late", 1_004 * MS), Some(5.0));
}

/// On a venue whose book leads its trades, a drop the book shows and a trade
/// then explains took the front of the queue, not a share of it. Read as a
/// cancel and then a trade, the trade would take the 6 from the 3.96 left
/// ahead and fill the whole bid.
#[test]
fn a_trade_the_book_already_showed_takes_the_front_of_the_queue() {
    let mut simulator = bid_behind_five(COINBASE);
    level_changes(&mut simulator, 3 * MS, &[(Side::Buy, 100.0, 12.0)]);
    // The book shows 6 gone, then the trade that took it.
    level_changes(&mut simulator, 4 * MS, &[(Side::Buy, 100.0, 6.0)]);
    let canceled_ahead = 6.0 * 25.0 / 144.0;
    assert!((ahead(&simulator, "bid").unwrap() - (5.0 - canceled_ahead)).abs() < 1e-9);
    level_trade(&mut simulator, 20 * MS, Side::Sell, 100.0, 6.0);
    let fills = filled_quantities(&simulator.poll_events());
    assert_eq!(fills.len(), 1);
    assert!((fills[0].1 - 1.0).abs() < 1e-9, "{fills:?}");
    assert_eq!(ahead(&simulator, "bid"), Some(0.0));
}

/// A drop the book showed before an order of ours joined was never behind
/// it, so the trade that explains it moves the order nowhere.
#[test]
fn a_shown_trade_from_before_an_order_joined_does_not_move_it() {
    let mut simulator = level_simulator(COINBASE);
    level_changes(
        &mut simulator,
        MS,
        &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 1.0)],
    );
    level_changes(&mut simulator, 2 * MS, &[(Side::Buy, 100.0, 3.0)]);
    simulator
        .submit_order(3 * MS, GenericOrder::new("bid", Side::Buy, 100.0, 1.0))
        .unwrap();
    simulator.advance_to(3 * MS);
    simulator.poll_events();
    level_trade(&mut simulator, 10 * MS, Side::Sell, 100.0, 2.0);
    assert_eq!(ahead(&simulator, "bid"), Some(3.0));
    assert!(filled_quantities(&simulator.poll_events()).is_empty());
    // Past the book lead, a trade is new and takes the front of the queue.
    level_changes(&mut simulator, 50 * MS, &[(Side::Buy, 100.0, 2.0)]);
    let ahead_after_cancel = ahead(&simulator, "bid").unwrap();
    level_trade(&mut simulator, 200 * MS, Side::Sell, 100.0, 1.0);
    assert!((ahead(&simulator, "bid").unwrap() - (ahead_after_cancel - 1.0)).abs() < 1e-9);
}

fn kraken_bid_level(
    s: &mut OrderBookExchangeSimulator,
    received: Timestamp,
    at: Timestamp,
    qty: f64,
) {
    let mut m = MarketDataUpdate::multi_level_book_update(
        s.instrument().clone(),
        MultiLevelBookUpdate::new(
            received * MS,
            vec![BookUpdate::new(received * MS, Side::Buy, 100., 0., qty)],
        ),
    );
    m.header.venue_timestamp_ns = Some(at * MS);
    s.on_market_data_update(&m);
}

fn kraken_sell(s: &mut OrderBookExchangeSimulator, received: Timestamp, at: Timestamp, qty: f64) {
    let mut t = MarketDataUpdate::trade_update(
        s.instrument().clone(),
        TradeUpdate::new(received * MS, Side::Sell, 100., qty),
    );
    t.header.venue_timestamp_ns = Some(at * MS);
    s.on_market_data_update(&t);
}

fn kraken_bid_with_five_ahead() -> OrderBookExchangeSimulator {
    let mut s = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut s,
        MS,
        &[
            (Side::Buy, 99., 1.),
            (Side::Buy, 100., 5.),
            (Side::Sell, 105., 3.),
        ],
    );
    s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 3.))
        .unwrap();
    kraken_bid_level(&mut s, 3, 3, 8.);
    assert_eq!(ahead(&s, "bid"), Some(5.));
    s.poll_events();
    s
}

#[test]
fn kraken_futures_later_cancel_cannot_expose_a_bid_to_an_earlier_sell() {
    let mut s = kraken_bid_with_five_ahead();
    kraken_bid_level(&mut s, 4, 4, 5.);
    kraken_bid_level(&mut s, 5, 5, 0.);
    kraken_sell(&mut s, 26, 4, 3.);
    assert_eq!(filled_quantities(&s.poll_events()), vec![]);
    kraken_sell(&mut s, 27, 5, 5.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 3.)]
    );
}

#[test]
fn kraken_futures_delayed_prints_consume_queue_depth_in_order() {
    let mut s = kraken_bid_with_five_ahead();
    kraken_bid_level(&mut s, 4, 4, 5.);
    kraken_bid_level(&mut s, 4, 4, 0.);
    kraken_sell(&mut s, 26, 4, 3.);
    assert_eq!(filled_quantities(&s.poll_events()), vec![]);
    kraken_sell(&mut s, 26, 4, 5.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 3.)]
    );
}

#[test]
fn kraken_futures_equal_timestamp_join_after_reduction_cannot_fill() {
    let mut s = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut s,
        MS,
        &[
            (Side::Buy, 99., 1.),
            (Side::Buy, 100., 5.),
            (Side::Sell, 105., 3.),
        ],
    );
    kraken_bid_level(&mut s, 4, 4, 2.);
    s.submit_order(4 * MS, GenericOrder::new("late", Side::Buy, 101., 3.))
        .unwrap();
    kraken_sell(&mut s, 26, 4, 3.);
    assert_eq!(filled_quantities(&s.poll_events()), vec![]);
}

#[test]
fn kraken_futures_delayed_prints_respect_better_orders() {
    let mut s = kraken_bid_with_five_ahead();
    s.submit_order(3 * MS, GenericOrder::new("better", Side::Buy, 101., 3.))
        .unwrap();
    kraken_bid_level(&mut s, 4, 4, 5.);
    kraken_bid_level(&mut s, 4, 4, 0.);
    kraken_sell(&mut s, 26, 4, 3.);
    kraken_sell(&mut s, 26, 4, 5.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("better".into(), 3.), ("bid".into(), 3.)]
    );
}

/// Two Kraken Futures buys arrived together 52.314412 ms after the
/// matching ask reductions in the BTC recording on 2026-12-20. An ask
/// joining in between should see those quantities leave only once.
#[test]
fn kraken_futures_late_print_does_not_trade_through_a_new_order() {
    let mut sim = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 46662., 1.), (Side::Sell, 46666., 0.0883)],
    );
    level_changes(&mut sim, 2 * MS, &[(Side::Sell, 46666., 0.0878)]);
    level_changes(&mut sim, 2 * MS, &[(Side::Sell, 46666., 0.051)]);
    sim.submit_order(3 * MS, GenericOrder::new("late", Side::Sell, 46665., 0.001))
        .unwrap();
    sim.advance_to(3 * MS);
    assert_eq!(ahead(&sim, "late"), Some(0.));
    sim.poll_events();
    for size in [0.0005, 0.0368] {
        level_trade(&mut sim, 2 * MS + 52_314_412, Side::Buy, 46666., size);
    }
    assert_eq!(filled_quantities(&sim.poll_events()), vec![]);
}

#[test]
fn kraken_futures_unrelated_reduction_does_not_leave_phantom_liquidity() {
    let mut sim = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 46631., 0.7174), (Side::Sell, 46635., 1.)],
    );
    let mut reduction = MarketDataUpdate::multi_level_book_update(
        sim.instrument().clone(),
        MultiLevelBookUpdate::new(
            2 * MS,
            vec![BookUpdate::new(2 * MS, Side::Buy, 46631., 0.7174, 0.696)],
        ),
    );
    reduction.header.venue_timestamp_ns = Some(1_797_734_857_206_493_301);
    sim.on_market_data_update(&reduction);
    for size in [0.0001, 0.6959] {
        let mut trade = MarketDataUpdate::trade_update(
            sim.instrument().clone(),
            TradeUpdate::new(2 * MS + 20_635_896, Side::Sell, 46631., size),
        );
        trade.header.venue_timestamp_ns = Some(1_797_734_857_208_666_294);
        sim.on_market_data_update(&trade);
    }
    sim.submit_order(24 * MS, GenericOrder::new("bid", Side::Buy, 46631., 0.001))
        .unwrap();
    sim.advance_to(24 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(0.));
}

#[test]
fn kraken_futures_retains_overlapping_reductions_by_venue_time() {
    let mut sim = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 100., 6.), (Side::Sell, 103., 1.)],
    );
    sim.submit_order(2 * MS, GenericOrder::new("early", Side::Buy, 101., 1.))
        .unwrap();
    for (at, before, after) in [(3, 6., 5.), (5, 5., 2.)] {
        let mut reduction = MarketDataUpdate::multi_level_book_update(
            sim.instrument().clone(),
            MultiLevelBookUpdate::new(
                at * MS,
                vec![BookUpdate::new(at * MS, Side::Buy, 100., before, after)],
            ),
        );
        reduction.header.venue_timestamp_ns = Some(at * MS);
        sim.on_market_data_update(&reduction);
        if at == 3 {
            sim.submit_order(4 * MS, GenericOrder::new("late", Side::Buy, 102., 1.))
                .unwrap();
        }
    }
    for (at, qty, id) in [(3, 1., "early"), (5, 3., "late")] {
        let mut trade = MarketDataUpdate::trade_update(
            sim.instrument().clone(),
            TradeUpdate::new((at + 20) * MS, Side::Sell, 100., qty),
        );
        trade.header.venue_timestamp_ns = Some(at * MS);
        sim.on_market_data_update(&trade);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![(id.to_string(), 1.)]
        );
    }
    sim.submit_order(26 * MS, GenericOrder::new("bid", Side::Buy, 100., 1.))
        .unwrap();
    sim.advance_to(26 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(2.));
}

#[test]
fn kraken_futures_delayed_trades_preserve_the_queue_of_a_later_join() {
    let mut simulator = level_simulator("KRAKEN.BTCUSDP");
    let price = 46_666.0;
    level_changes(
        &mut simulator,
        MS,
        &[(Side::Buy, 46_665.0, 1.0), (Side::Sell, price, 0.0883)],
    );
    level_changes(&mut simulator, 2 * MS, &[(Side::Sell, price, 0.0878)]);
    level_changes(&mut simulator, 2 * MS, &[(Side::Sell, price, 0.051)]);
    simulator
        .submit_order(3 * MS, GenericOrder::new("ask", Side::Sell, price, 0.001))
        .unwrap();
    simulator.advance_to(3 * MS);
    for size in [0.0005, 0.0368] {
        level_trade(&mut simulator, 2 * MS + 52_314_412, Side::Buy, price, size);
    }
    assert_eq!(ahead(&simulator, "ask"), Some(0.051));
    // A later, unrelated trade still takes the front of the queue.
    level_trade(&mut simulator, 100 * MS, Side::Buy, price, 0.01);
    assert!((ahead(&simulator, "ask").unwrap() - 0.041).abs() < 1e-9);
}

#[test]
fn kraken_futures_repeated_level() {
    let mut s = kraken_bid_with_five_ahead();
    let mut m = MarketDataUpdate::multi_level_book_update(
        s.instrument().clone(),
        MultiLevelBookUpdate::new(
            4 * MS,
            vec![
                BookUpdate::new(4 * MS, Side::Buy, 100., 8., 0.),
                BookUpdate::new(4 * MS, Side::Buy, 100., 0., 8.),
            ],
        ),
    );
    m.header.venue_timestamp_ns = Some(4 * MS);
    s.on_market_data_update(&m);
    kraken_sell(&mut s, 5, 4, 8.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 3.)]
    );
}

#[test]
fn kraken_futures_trade_first_stale_level() {
    let mut s = kraken_bid_with_five_ahead();
    kraken_sell(&mut s, 4, 4, 3.);
    kraken_sell(&mut s, 4, 4, 5.);
    kraken_bid_level(&mut s, 4, 4, 5.);
    s.submit_order(5 * MS, GenericOrder::new("late", Side::Buy, 100., 1.))
        .unwrap();
    s.advance_to(5 * MS);
    assert_eq!(ahead(&s, "late"), Some(0.));
}

#[test]
fn delayed_image_trade_cannot_fill_a_new_better_bid() {
    let mut sim = level_simulator("UPBIT.BTCKRW");
    for (t, size) in [(1, 5.), (2, 3.)] {
        sim.on_book_snapshot(&BookSnapshot::new(
            t * MS,
            sim.instrument().clone(),
            vec![FeedBookLevel::aggregate(100., size)],
            vec![FeedBookLevel::aggregate(102., 5.)],
        ));
    }
    sim.submit_order(3 * MS, GenericOrder::new("late", Side::Buy, 101., 2.))
        .unwrap();
    sim.advance_to(3 * MS);
    sim.poll_events();
    level_trade(&mut sim, 32 * MS, Side::Sell, 100., 2.);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
    level_trade(&mut sim, 33 * MS, Side::Sell, 100., 1.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("late".into(), 1.)]
    );
}

fn bids_at_and_above_print() -> OrderBookExchangeSimulator {
    let mut sim = level_simulator(COINBASE);
    level_changes(
        &mut sim,
        MS,
        &[
            (Side::Buy, 99., 5.),
            (Side::Buy, 100., 1.),
            (Side::Sell, 102., 5.),
        ],
    );
    sim.submit_order(2 * MS, GenericOrder::new("at", Side::Buy, 100., 2.))
        .unwrap();
    sim.submit_order(2 * MS, GenericOrder::new("better", Side::Buy, 101., 1.))
        .unwrap();
    sim.advance_to(2 * MS);
    sim.poll_events();
    assert_eq!(ahead(&sim, "at"), Some(1.));
    sim
}

#[test]
fn split_print_shares_volume_between_better_and_at_price_orders() {
    for size in [2., 3.] {
        let mut sim = bids_at_and_above_print();
        level_changes(&mut sim, 3 * MS, &[(Side::Buy, 100., 0.)]);
        level_trade(&mut sim, 4 * MS, Side::Sell, 100., size);
        // One unit goes to our better bid and one to the real bid ahead.
        let mut expected = vec![("better".into(), 1.)];
        if size == 3. {
            expected.push(("at".into(), 1.));
        }
        assert_eq!(filled_quantities(&sim.poll_events()), expected);
        assert_eq!(ahead(&sim, "at"), Some(0.));
    }
}

#[test]
fn split_print_is_independent_of_an_unrelated_ask_between_drops() {
    for extra_ask in [false, true] {
        let mut sim = bids_at_and_above_print();
        level_changes(&mut sim, 3 * MS, &[(Side::Buy, 100., 2.)]);
        level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 1.)]);
        if extra_ask {
            sim.submit_order(5 * MS, GenericOrder::new("ask", Side::Sell, 103., 1.))
                .unwrap();
        }
        level_changes(&mut sim, 6 * MS, &[(Side::Buy, 100., 0.)]);
        level_trade(&mut sim, 7 * MS, Side::Sell, 100., 2.);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("better".into(), 1.)],
            "extra_ask={extra_ask}"
        );
    }
}

#[test]
fn split_print_excludes_volume_from_before_an_order_joined() {
    let mut sim = level_simulator(COINBASE);
    level_changes(
        &mut sim,
        MS,
        &[
            (Side::Buy, 99., 5.),
            (Side::Buy, 100., 1.),
            (Side::Sell, 102., 5.),
        ],
    );
    sim.submit_order(2 * MS, GenericOrder::new("better", Side::Buy, 101., 1.))
        .unwrap();
    level_changes(&mut sim, 3 * MS, &[(Side::Buy, 100., 0.)]);
    sim.submit_order(4 * MS, GenericOrder::new("late", Side::Buy, 100., 1.))
        .unwrap();
    // The better bid fills from the drop. The later bid can take all
    // the remaining volume because it joined an empty level.
    level_trade(&mut sim, 5 * MS, Side::Sell, 100., 2.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("better".into(), 1.), ("late".into(), 1.)]
    );
}

#[test]
fn delayed_drops_keep_their_own_order_cutoffs() {
    for instrument in [COINBASE, "ATLAS.BTCUSDTP", "KUCOIN.BTCUSDTP"] {
        let mut sim = level_simulator(instrument);
        level_changes(
            &mut sim,
            MS,
            &[(Side::Buy, 100., 6.), (Side::Sell, 103., 1.)],
        );
        level_changes(&mut sim, 2 * MS, &[(Side::Buy, 100., 4.)]);
        sim.submit_order(3 * MS, GenericOrder::new("first", Side::Buy, 101., 5.))
            .unwrap();
        level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 3.)]);
        sim.submit_order(5 * MS, GenericOrder::new("second", Side::Buy, 102., 5.))
            .unwrap();
        sim.advance_to(5 * MS);
        sim.poll_events();
        // The first two units predate both orders, the third only the second.
        // Only the unexplained fourth unit can reach the newer, better bid.
        level_trade(&mut sim, 6 * MS, Side::Sell, 100., 4.);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("first".into(), 1.), ("second".into(), 1.)],
            "{instrument}"
        );
    }
}

#[test]
fn a_later_drop_does_not_extend_an_earlier_order_cutoff() {
    let mut sim = level_simulator("ATLAS.BTCUSDTP");
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 100., 6.), (Side::Sell, 103., 1.)],
    );
    level_changes(&mut sim, 2 * MS, &[(Side::Buy, 100., 4.)]);
    sim.submit_order(3 * MS, GenericOrder::new("bid", Side::Buy, 101., 2.))
        .unwrap();
    level_changes(&mut sim, 12 * MS, &[(Side::Buy, 100., 3.)]);
    level_trade(&mut sim, 18 * MS, Side::Sell, 100., 1.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 1.)]
    );
}

fn invalidate_level_book(sim: &mut OrderBookExchangeSimulator) {
    sim.on_book_snapshot(&BookSnapshot::new(
        3 * MS,
        sim.instrument().clone(),
        Vec::<FeedBookLevel>::new(),
        Vec::<FeedBookLevel>::new(),
    ));
}

#[test]
fn level_gap_suspends_matching_until_a_fresh_image() {
    for instrument in [
        "CDC.BTCUSD",
        "BASED.BTCUSDTP",
        "TRAVIX.BTCUSDCP",
        "KUCOIN.BTCUSDTP",
        "BINANCE.BTCUSDT",
        "UPBIT.BTCKRW",
    ] {
        let mut sim = bid_behind_five(instrument);
        invalidate_level_book(&mut sim);
        level_changes(&mut sim, 4 * MS, &[(Side::Sell, 99., 3.)]);
        level_trade(&mut sim, 5 * MS, Side::Sell, 99., 1.);
        assert!(
            filled_quantities(&sim.poll_events()).is_empty(),
            "{instrument}"
        );
        assert_eq!(ahead(&sim, "bid"), None);
        sim.on_book_snapshot(&BookSnapshot::new(
            6 * MS,
            sim.instrument().clone(),
            vec![FeedBookLevel::aggregate(100., 5.)],
            vec![FeedBookLevel::aggregate(101., 1.)],
        ));
        level_trade(&mut sim, 7 * MS, Side::Sell, 100., 1.);
        assert_eq!(ahead(&sim, "bid"), Some(4.), "{instrument}");
        assert!(filled_quantities(&sim.poll_events()).is_empty());
    }
}

/// A market data update received at `at`, which the venue stamped `venue`.
fn timed_at(mut update: MarketDataUpdate, venue: Timestamp) -> MarketDataUpdate {
    update.header.venue_timestamp_ns = Some(venue);
    update
}

fn two_sided_image(instrument: &str, at: Timestamp, quantity: f64) -> MarketDataUpdate {
    let levels = |price| match quantity {
        0. => vec![],
        _ => vec![FeedBookLevel::aggregate(price, quantity)],
    };
    MarketDataUpdate::book_snapshot(BookSnapshot::new(
        at,
        instrument,
        levels(100.),
        levels(101.),
    ))
}

/// On receive time and on venue time, a trade from before the new book fills
/// nothing and takes nothing from the queue. One from after it fills.
#[test]
fn a_trade_missed_while_the_book_was_lost_fills_nothing() {
    use monte_engine::MarketDataPacket;
    const EXTENDED: &str = "EXTENDED.BTCUSDCP";
    for instrument in [
        EXTENDED,
        "LIGHTER.BTCUSDCP",
        "HYPERLIQUID.BTCUSDCP",
        COINBASE,
        BYBIT,
    ] {
        for (side, through, at_touch) in [(Side::Buy, 99., 100.), (Side::Sell, 102., 101.)] {
            let trade = |at, venue, price| {
                let taker = opposite_side(side);
                let trade = TradeUpdate::new(at, taker, price, 5.);
                timed_at(MarketDataUpdate::trade_update(instrument, trade), venue)
            };
            let before: Vec<_> = [
                timed_at(two_sided_image(instrument, 10 * MS, 5.), 9 * MS),
                two_sided_image(instrument, 20 * MS, 0.),
                // Its venue time can be from before the loss: a venue may send
                // an old image, then the changes since.
                timed_at(two_sided_image(instrument, 500 * MS, 5.), 15 * MS),
                // A later book message, so venue time moves past the trades.
                timed_at(two_sided_image(instrument, 501 * MS, 5.), 500 * MS),
            ]
            .map(MarketDataPacket::single)
            .into();
            let late: Vec<_> = [
                trade(503 * MS, 300 * MS, through),
                trade(504 * MS, 499 * MS, at_touch),
            ]
            .map(MarketDataPacket::single)
            .into();
            let fresh = [MarketDataPacket::single(trade(600 * MS, 599 * MS, through))];
            for venue_time in [false, true] {
                let packets: Vec<_> = before.iter().chain(&late).chain(&fresh).cloned().collect();
                let packets = if venue_time {
                    crate::venue_time_packets(&packets, |_| true)
                } else {
                    packets
                };
                let name = format!("{instrument} {side:?} venue time {venue_time}");
                let mut sim =
                    OrderBookExchangeSimulator::new(instrument, explicit_latencies(0, 0, 0));
                for packet in &packets[..before.len()] {
                    sim.on_market_data_packet(packet);
                }
                let at = packets[before.len() - 1].timestamp();
                sim.submit_order(at, GenericOrder::new("order", side, at_touch, 2.))
                    .unwrap();
                sim.advance_to(at);
                sim.poll_events();
                assert_eq!(ahead(&sim, "order"), Some(5.), "{name}");
                let (late, fresh) = packets[before.len()..].split_at(late.len());
                for packet in late {
                    sim.on_market_data_packet(packet);
                    assert!(filled_quantities(&sim.poll_events()).is_empty(), "{name}");
                    assert_eq!(ahead(&sim, "order"), Some(5.), "{name}");
                }
                sim.on_market_data_packet(&fresh[0]);
                let fills = filled_quantities(&sim.poll_events());
                assert_eq!(fills, [("order".into(), 2.)], "{name}");
            }
        }
    }
}

/// Cases that share a book take over when it was reseeded with it.
#[test]
fn cases_sharing_a_reseeded_book_ignore_the_same_trades() {
    use monte_engine::MarketDataPacket;
    let pair = "ONDO.BTCUSDP";
    let make = || OrderBookExchangeSimulator::new(pair, explicit_latencies(0, 0, 0));
    assert!(make().can_share_depth());
    let mut cases = [make(), make()];
    let trade = |at, venue| {
        let trade = TradeUpdate::new(at, Side::Sell, 99., 5.);
        timed_at(MarketDataUpdate::trade_update(pair, trade), venue)
    };
    for (update, filled) in [
        (two_sided_image(pair, 10 * MS, 5.), false),
        (two_sided_image(pair, 20 * MS, 0.), false),
        (two_sided_image(pair, 500 * MS, 5.), false),
        (trade(503 * MS, 300 * MS), false),
        (trade(600 * MS, 599 * MS), true),
    ] {
        let [a, b] = &mut cases;
        OrderBookExchangeSimulator::replay_level_batch(
            &mut [a, b],
            &MarketDataPacket::single(update.clone()),
        );
        if update.timestamp() == 500 * MS {
            assert!(cases[0].shares_depth_with(&cases[1]));
        }
        for sim in &mut cases {
            assert_eq!(!filled_quantities(&sim.poll_events()).is_empty(), filled);
            if update.timestamp() == 500 * MS {
                sim.submit_order(501 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
                    .unwrap();
            }
        }
    }
}

/// Shadow live handles each packet some time after the recorder received it.
/// The cutoff is still when the new book was received, as in replay: of two
/// trades handled after it, only the one from before that is skipped.
#[test]
fn shadow_live_skips_the_same_missed_trades_as_replay() {
    use monte_engine::MarketDataPacket;
    let pair = "EXTENDED.BTCUSDCP";
    for delay in [0, 30 * MS, 5_000 * MS] {
        let config = explicit_latencies(0, 0, 0);
        let mut sim =
            MultiInstrumentOrderBookExchangeSimulator::new([(pair.into(), config)]).unwrap();
        let handle = |sim: &mut MultiInstrumentOrderBookExchangeSimulator, update| {
            let packet = MarketDataPacket::single(update);
            sim.on_market_data_packet_at(&packet, packet.timestamp() + delay);
            filled_quantities(&sim.poll())
        };
        for (at, quantity) in [(10 * MS, 5.), (20 * MS, 0.), (500 * MS, 5.)] {
            handle(&mut sim, two_sided_image(pair, at, quantity));
        }
        sim.submit(SubmitOrderRequest {
            timestamp: 501 * MS + delay,
            internal_order_id: "bid".into(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: pair.into(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 100.,
            quantity: 2.,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
        let trade = |at, venue| {
            let trade = TradeUpdate::new(at, Side::Sell, 99., 5.);
            timed_at(MarketDataUpdate::trade_update(pair, trade), venue)
        };
        assert!(
            handle(&mut sim, trade(510 * MS, 499 * MS)).is_empty(),
            "{delay}"
        );
        let fills = handle(&mut sim, trade(535 * MS, 520 * MS));
        assert_eq!(fills, [("bid".into(), 2.)], "{delay}");
    }
}

/// A snapshot applied directly sets the cutoff too.
#[test]
fn a_direct_snapshot_reseeds_a_lost_book() {
    let pair = "EXTENDED.BTCUSDCP";
    let mut sim = level_simulator(pair);
    for (at, quantity) in [(10 * MS, 5.), (20 * MS, 0.), (500 * MS, 5.)] {
        let update = two_sided_image(pair, at, quantity);
        sim.on_book_snapshot(update.as_book_snapshot().unwrap());
    }
    sim.submit_order(501 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    for (venue, filled) in [(300 * MS, vec![]), (502 * MS, vec![("bid".into(), 2.)])] {
        let trade = TradeUpdate::new(503 * MS, Side::Sell, 99., 5.);
        sim.on_market_data_update(&timed_at(
            MarketDataUpdate::trade_update(pair, trade),
            venue,
        ));
        assert_eq!(filled_quantities(&sim.poll_events()), filled);
    }
}

/// Without a loss, a trade that trails the book still fills, however late.
#[test]
fn a_late_trade_fills_if_the_book_was_never_lost() {
    let pair = "EXTENDED.BTCUSDCP";
    let mut sim = level_simulator(pair);
    sim.on_market_data_update(&timed_at(two_sided_image(pair, 500 * MS, 5.), 499 * MS));
    sim.submit_order(501 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    let trade = TradeUpdate::new(503 * MS, Side::Sell, 99., 5.);
    sim.on_market_data_update(&timed_at(
        MarketDataUpdate::trade_update(pair, trade),
        300 * MS,
    ));
    assert_eq!(filled_quantities(&sim.poll_events()), [("bid".into(), 2.)]);
}

#[test]
fn level_gap_can_recover_from_deltas_without_a_periodic_image() {
    for instrument in ["ATLAS.BTCUSDTP", COINBASE, BYBIT] {
        let mut sim = bid_behind_five(instrument);
        invalidate_level_book(&mut sim);
        level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 0.)]);
        level_trade(&mut sim, 5 * MS, Side::Sell, 99., 1.);
        assert!(
            filled_quantities(&sim.poll_events()).is_empty(),
            "{instrument}"
        );
        level_changes(&mut sim, 6 * MS, &[(Side::Sell, 101., 1.)]);
        level_trade(&mut sim, 7 * MS, Side::Sell, 99., 1.);
        assert_eq!(ahead(&sim, "bid"), None);
        level_changes(&mut sim, 8 * MS, &[(Side::Buy, 100., 5.)]);
        level_trade(&mut sim, 9 * MS, Side::Sell, 100., 1.);
        assert_eq!(ahead(&sim, "bid"), Some(4.), "{instrument}");
        assert!(filled_quantities(&sim.poll_events()).is_empty());
    }
}

#[test]
fn an_older_print_does_not_consume_a_later_same_price_reduction() {
    let mut sim = level_simulator(COINBASE);
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 100., 6.), (Side::Sell, 101., 1.)],
    );
    level_changes(&mut sim, 2 * MS, &[(Side::Buy, 100., 3.)]);
    sim.submit_order(3 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 6.)]);
    level_changes(&mut sim, 5 * MS, &[(Side::Buy, 100., 3.)]);
    // The provisional cancel removes the three units that joined behind us.
    assert_eq!(ahead(&sim, "bid"), Some(3.));
    level_trade(&mut sim, 6 * MS, Side::Sell, 100., 3.);
    assert_eq!(ahead(&sim, "bid"), Some(3.));
    level_trade(&mut sim, 7 * MS, Side::Sell, 100., 3.);
    assert_eq!(ahead(&sim, "bid"), Some(0.));
    assert!(filled_quantities(&sim.poll_events()).is_empty());
}

#[test]
fn kraken_futures_reseed() {
    let mut s = kraken_bid_with_five_ahead();
    s.on_book_snapshot(&BookSnapshot::new(
        4 * MS,
        s.instrument().clone(),
        Vec::<FeedBookLevel>::new(),
        Vec::<FeedBookLevel>::new(),
    ));
    s.on_book_snapshot(&BookSnapshot::new(
        5 * MS,
        s.instrument().clone(),
        vec![FeedBookLevel::aggregate(100., 8.)],
        vec![FeedBookLevel::aggregate(105., 3.)],
    ));
    kraken_sell(&mut s, 6, 6, 1.);
    assert_eq!(filled_quantities(&s.poll_events()), vec![]);
}

#[test]
fn kraken_futures_trade_first_ioc() {
    let mut s = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut s,
        MS,
        &[
            (Side::Buy, 99., 1.),
            (Side::Buy, 100., 8.),
            (Side::Sell, 105., 3.),
        ],
    );
    kraken_sell(&mut s, 4, 3, 3.);
    kraken_sell(&mut s, 4, 3, 5.);
    kraken_bid_level(&mut s, 4, 3, 5.);
    s.submit(SubmitOrderRequest {
        timestamp: 5 * MS,
        internal_order_id: InternalOrderId::from("ioc"),
        actor_id: ActorId::from("Aggressor:a"),
        instrument: s.instrument().clone(),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: 100.,
        quantity: 5.,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    kraken_bid_level(&mut s, 6, 3, 0.);
    assert_eq!(filled_quantities(&s.poll_events()), vec![]);
}
#[test]
fn kraken_futures_holds_aggression_and_matches_at_release() {
    for cancel in [false, true] {
        let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
        config.kraken_futures = Some(KrakenFuturesRules {
            tick_size: 1.,
            price_precision: 0,
            maker_protection_millis: 20,
        });
        let mut s = OrderBookExchangeSimulator::new("KRAKEN.MONUSDP", config);
        level_changes(&mut s, MS, &[(Side::Buy, 99., 1.), (Side::Sell, 100., 2.)]);
        s.submit_order(2 * MS, GenericOrder::new("cross", Side::Buy, 100., 2.))
            .unwrap();
        s.advance_to(2 * MS);
        level_changes(
            &mut s,
            7 * MS,
            &[(Side::Sell, 100., if cancel { 1. } else { 0. })],
        );
        if cancel {
            s.cancel_order(8 * MS, GenericCancel::new("cross", None))
                .unwrap();
        }
        s.advance_to(21 * MS);
        assert!(s.poll_events().is_empty());
        s.advance_to(22 * MS);
        let events = s.poll_events();
        if cancel {
            assert_eq!(filled_quantities(&events), vec![("cross".into(), 1.)]);
            assert!(matches!(
                events.last(),
                Some(OrderEvent::CancelAccepted { .. })
            ));
        } else {
            assert!(filled_quantities(&events).is_empty());
            assert!(s.live_order(&"cross".into()).is_some());
        }
    }
}

#[test]
fn kraken_futures_quotes_compare_at_exchange_precision() {
    let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
    config.kraken_futures = Some(KrakenFuturesRules {
        tick_size: 0.00001,
        price_precision: 5,
        maker_protection_millis: 20,
    });
    let mut s = OrderBookExchangeSimulator::new("KRAKEN.MONUSDP", config);
    level_changes(
        &mut s,
        MS,
        &[(Side::Buy, 0.00849, 81732.), (Side::Sell, 0.00850, 100.)],
    );
    s.submit_order(
        2 * MS,
        GenericOrder::new("bid", Side::Buy, 283. * 0.00003, 100.),
    )
    .unwrap();
    s.advance_to(2 * MS);
    assert_eq!(ahead(&s, "bid"), Some(81732.));
    level_trade(&mut s, 3 * MS, Side::Sell, 0.00849, 100.);
    assert!(filled_quantities(&s.poll_events()).is_empty());
}

#[test]
fn a_trade_already_shown_in_an_image_takes_the_front_of_the_queue() {
    check_image_lead("HYPERLIQUID.BTCUSDCP", 100_000, 1.0);
    check_image_lead("UPBIT.BTCKRW", 60 * MS, 1.0);
    // After expiry the earlier drop stays a cancel and the print fills both units.
    check_image_lead("UPBIT.BTCKRW", 60 * MS + 1, 2.0);
}

fn check_image_lead(instrument: &str, lead: Timestamp, expected_fill: f64) {
    let mut simulator = level_simulator(instrument);
    let image = |simulator: &mut OrderBookExchangeSimulator, timestamp, bid: f64| {
        simulator.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
            timestamp,
            instrument,
            vec![FeedBookLevel::aggregate(100.0, bid)],
            vec![FeedBookLevel::aggregate(101.0, 1.0)],
        )));
    };
    image(&mut simulator, MS, 5.0);
    simulator
        .submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100.0, 2.0))
        .unwrap();
    simulator.advance_to(2 * MS);
    simulator.poll_events();
    image(&mut simulator, 3 * MS, 12.0);
    image(&mut simulator, 4 * MS, 6.0);
    level_trade(&mut simulator, 4 * MS + lead, Side::Sell, 100.0, 6.0);
    let fills = filled_quantities(&simulator.poll_events());
    assert_eq!(fills.len(), 1);
    assert!((fills[0].1 - expected_fill).abs() < 1e-9, "{fills:?}");
}

/// An image showing the asks at or through a bid of ours fills it at its
/// price: the seller resting there would have traded with it on the way in.
/// It fills only what those levels hold, and a later image still showing
/// them fills nothing more.
#[test]
fn an_image_priced_through_an_order_fills_it_up_to_the_quantity_shown() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(&mut simulator, 1, &[(100.0, 5.0)], &[(101.0, 1.0)]);
    simulator
        .submit_order(2, GenericOrder::new("bid", Side::Buy, 100.0, 3.0))
        .unwrap();
    simulator.advance_to(2);
    simulator.poll_events();

    hellotrade_image(
        &mut simulator,
        3,
        &[(99.0, 4.0)],
        &[(99.5, 0.5), (100.0, 1.0), (100.5, 2.0)],
    );
    let events = simulator.poll_events();
    let fills = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                price,
                quantity,
                liquidity,
                ..
            } => Some((*price, *quantity, *liquidity)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        fills,
        vec![
            (100.0, 1.0, FillLiquidity::Passive),
            (100.0, 0.5, FillLiquidity::Passive)
        ]
    );

    hellotrade_image(
        &mut simulator,
        4,
        &[(99.0, 4.0)],
        &[(99.5, 0.5), (100.0, 1.0), (100.5, 2.0)],
    );
    assert!(filled_quantities(&simulator.poll_events()).is_empty());
    // A level growing past what we took is a new seller crossing us.
    hellotrade_image(
        &mut simulator,
        5,
        &[(99.0, 4.0)],
        &[(99.5, 0.75), (100.0, 1.0), (100.5, 2.0)],
    );
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("bid".to_owned(), 0.25)]
    );
}

/// The better order of ours fills first, from the level nearest its price,
/// leaving the deeper one for an order of ours the nearer one does not cross.
#[test]
fn a_book_cross_fills_the_best_order_from_the_level_nearest_it() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(&mut simulator, 1, &[(99.0, 5.0)], &[(101.0, 1.0)]);
    simulator
        .submit_order(2, GenericOrder::new("worse", Side::Buy, 99.8, 1.0))
        .unwrap();
    simulator
        .submit_order(2, GenericOrder::new("better", Side::Buy, 100.0, 1.0))
        .unwrap();
    simulator.advance_to(2);
    simulator.poll_events();

    hellotrade_image(
        &mut simulator,
        3,
        &[(99.0, 5.0)],
        &[(99.5, 1.0), (99.9, 1.0)],
    );
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("better".to_owned(), 1.0), ("worse".to_owned(), 1.0)]
    );
}

/// A venue that sends changes fills the same way: an ask change through a
/// bid of ours removes the stale real bids and fills ours.
#[test]
fn a_level_change_priced_through_an_order_fills_it() {
    let mut simulator = bid_behind_five(BYBIT);
    level_changes(&mut simulator, 3 * MS, &[(Side::Sell, 99.9, 1.5)]);
    assert_eq!(
        filled_quantities(&simulator.poll_events()),
        vec![("bid".to_owned(), 1.5)]
    );
    assert_eq!(ahead(&simulator, "bid"), Some(0.0));
}

/// With `fill_on_book_cross` off, an ask change through a bid of ours leaves it
/// resting until a trade reaches it. Only the fill no trade explains is counted
/// as a book cross.
#[test]
fn without_book_cross_fills_an_order_waits_for_a_trade() {
    for fill_on_book_cross in [true, false] {
        let mut simulator = OrderBookExchangeSimulator::new(
            BYBIT,
            explicit_latencies(0, 0, 0).with_fill_on_book_cross(fill_on_book_cross),
        );
        level_changes(
            &mut simulator,
            MS,
            &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 1.0)],
        );
        simulator
            .submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100.0, 2.0))
            .unwrap();
        simulator.advance_to(2 * MS);
        simulator.poll_events();

        level_changes(&mut simulator, 3 * MS, &[(Side::Sell, 99.9, 1.5)]);
        let crossed = if fill_on_book_cross { 1.5 } else { 0.0 };
        let filled = |events: &[OrderEvent]| -> f64 {
            filled_quantities(events)
                .iter()
                .map(|(_, quantity)| quantity)
                .sum()
        };
        assert_eq!(filled(&simulator.poll_events()), crossed);
        assert_eq!(
            simulator.live_order(&"bid".into()).unwrap().remaining_size,
            2.0 - crossed
        );

        level_trade(&mut simulator, 4 * MS, Side::Sell, 99.9, 3.0);
        assert_eq!(filled(&simulator.poll_events()), 2.0 - crossed);
        assert_eq!(
            simulator.book_cross_fills(),
            Some(BookCrossFills {
                count: usize::from(fill_on_book_cross),
                quantity: crossed,
            })
        );
    }
}

/// A book cross fill still on its way to the strategy is not counted yet, as
/// in `fill_count`. Venues that keep no price levels report none.
#[test]
fn book_cross_fills_count_once_the_strategy_receives_them() {
    let mut simulator = OrderBookExchangeSimulator::new(
        BYBIT,
        explicit_latencies(0, 0, 0).with_fill_delta_vs_md_ms(5),
    );
    level_changes(
        &mut simulator,
        MS,
        &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 1.0)],
    );
    simulator
        .submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100.0, 2.0))
        .unwrap();
    level_changes(&mut simulator, 3 * MS, &[(Side::Sell, 99.9, 1.5)]);
    simulator.poll_events();
    assert_eq!(simulator.fill_count(), 0);
    assert_eq!(
        simulator.book_cross_fills(),
        Some(BookCrossFills::default())
    );

    simulator.advance_to(8 * MS);
    simulator.poll_events();
    assert_eq!(simulator.fill_count(), 1);
    assert_eq!(
        simulator.book_cross_fills(),
        Some(BookCrossFills {
            count: 1,
            quantity: 1.5,
        })
    );

    for instrument in ["KURU2.MONUSDC", "PENDLELOB.PTAPRUSD28JAN2027USDC"] {
        let config = OrderBookExchangeSimulatorConfig::new(0, 0);
        let simulator = OrderBookExchangeSimulator::new(instrument, config);
        assert_eq!(simulator.book_cross_fills(), None, "{instrument}");
    }
}

/// A bid of ours with a cancel in flight, then an ask coming to rest through
/// it; returns what filled.
fn cross_while_canceling(instrument: &str) -> Vec<(String, f64)> {
    let mut simulator =
        OrderBookExchangeSimulator::new(instrument, OrderBookExchangeSimulatorConfig::new(0, 5));
    level_changes(
        &mut simulator,
        MS,
        &[(Side::Buy, 100.0, 5.0), (Side::Sell, 101.0, 1.0)],
    );
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 2 * MS,
            internal_order_id: InternalOrderId::from("bid"),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 100.0,
            quantity: 2.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(2 * MS);
    let accepted = simulator.poll_events();
    assert!(
        matches!(
            accepted.as_slice(),
            [OrderEvent::Accepted { internal_order_id, .. }]
                if *internal_order_id == InternalOrderId::from("bid")
        ),
        "bid must be resting before canceling: {accepted:?}"
    );
    simulator
        .cancel_order(3 * MS, GenericCancel::new("bid", None))
        .unwrap();
    level_changes(&mut simulator, 4 * MS, &[(Side::Sell, 99.9, 1.5)]);
    filled_quantities(&simulator.poll_events())
}

/// On Lighter, an ask coming to rest through a bid of ours whose cancel is
/// already in flight fills nothing: we were racing it, and a post-only ask
/// would have been refused on meeting ours.
#[test]
fn on_lighter_a_change_through_an_order_being_canceled_fills_nothing() {
    assert!(cross_while_canceling("LIGHTER.BTCUSDCP").is_empty());
}

/// Elsewhere the cross fills the order, cancel or not.
#[test]
fn elsewhere_a_change_through_an_order_being_canceled_fills_it() {
    assert_eq!(cross_while_canceling(BYBIT), vec![("bid".to_owned(), 1.5)]);
}

/// A book whose own levels cross says nothing about which side is stale, so
/// it fills nothing: the ask would have met the real bid ahead of ours first.
#[test]
fn a_book_crossing_itself_fills_nothing() {
    let mut simulator = hellotrade_simulator();
    hellotrade_image(&mut simulator, 1, &[(100.0, 5.0)], &[(101.0, 1.0)]);
    simulator
        .submit_order(2, GenericOrder::new("bid", Side::Buy, 100.0, 1.0))
        .unwrap();
    simulator.advance_to(2);
    simulator.poll_events();
    hellotrade_image(&mut simulator, 3, &[(100.0, 5.0)], &[(99.5, 1.0)]);
    assert!(filled_quantities(&simulator.poll_events()).is_empty());
}

/// A simulator for `instrument` with a resting bid `local-1` for 10 at 99,
/// on a book of a bid at 100 and an ask at 101 where it is a level venue.
fn resting_bid_on(instrument: &str, alo_ms: u64) -> OrderBookExchangeSimulator {
    let mut simulator =
        OrderBookExchangeSimulator::new(instrument, explicit_latencies(alo_ms, 0, alo_ms.min(1)));
    simulator.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        MS,
        instrument,
        vec![FeedBookLevel::aggregate(100.0, 5.0)],
        vec![FeedBookLevel::aggregate(101.0, 1.0)],
    )));
    simulator
        .submit_order(MS, GenericOrder::new("local-1", Side::Buy, 99.0, 10.0))
        .unwrap();
    simulator.advance_to(MS);
    simulator.poll_events();
    simulator
}

/// Replace `parent` with `child` at `price` for 10.
fn replace_on(
    instrument: &str,
    timestamp: Timestamp,
    parent: &str,
    child: &str,
    price: f64,
) -> ReplaceOrderRequest {
    ReplaceOrderRequest {
        cancel: CancelOrderRequest {
            timestamp,
            internal_order_id: InternalOrderId::from(parent),
            venue_order_id: None,
            actor_id: ActorId::from("Actor:test"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
        },
        submit: SubmitOrderRequest {
            timestamp,
            internal_order_id: InternalOrderId::from(child),
            price,
            quantity: 10.0,
            post_only: true,
            ..submit_request(child, instrument, Side::Buy)
        },
    }
}

fn canceled(internal_order_id: &str, timestamp: Timestamp) -> OrderEvent {
    OrderEvent::CancelAccepted {
        timestamp,
        internal_order_id: InternalOrderId::from(internal_order_id),
        transaction_hash: None,
    }
}

/// KURU2 and Hyperliquid cancel the order a modify replaces even when the
/// post-only replacement would cross and does not rest (KURU2's in-place
/// replace deletes the old order; Hyperliquid measured on testnet).
#[test]
fn a_replace_that_would_cross_cancels_the_parent_on_kuru2_and_hyperliquid() {
    for instrument in ["KURU2.MONUSDC", "HYPERLIQUID.MONUSDCP"] {
        let mut simulator = resting_bid_on(instrument, 0);
        if instrument.starts_with("KURU2.") {
            // An order-by-order venue crosses real orders, not levels.
            simulator.on_book_snapshot(&BookSnapshot::new(
                MS,
                instrument,
                vec![FeedBookLevel::new(
                    100.0,
                    vec![BookOrder::new("real-b", 5.0)],
                )],
                vec![FeedBookLevel::new(
                    101.0,
                    vec![BookOrder::new("real-a", 1.0)],
                )],
            ));
        }
        simulator
            .replace(replace_on(instrument, 2 * MS, "local-1", "local-2", 101.0))
            .unwrap();
        simulator.advance_to(2 * MS);

        assert_eq!(
            simulator.poll_order_events(),
            vec![
                canceled("local-1", 2 * MS),
                OrderEvent::Rejected {
                    timestamp: 2 * MS,
                    internal_order_id: InternalOrderId::from("local-2"),
                    reason: RejectReason::PostOnlyWouldCrossRestingLiquidity.execution_reason(),
                    transaction_hash: None,
                },
            ],
            "{instrument}"
        );
        assert!(
            simulator
                .live_order(&InternalOrderId::from("local-1"))
                .is_none(),
            "{instrument}"
        );
    }
}

/// On Hyperliquid a modify can name the new order of a modify still on its
/// way; both reach the book in the order sent.
#[test]
fn a_hyperliquid_replace_can_name_the_new_order_of_a_pending_replace() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut simulator = resting_bid_on(instrument, 5);
    simulator
        .replace(replace_on(instrument, 10 * MS, "local-1", "local-2", 99.5))
        .unwrap();
    simulator
        .replace(replace_on(instrument, 11 * MS, "local-2", "local-3", 99.4))
        .unwrap();
    simulator.advance_to(20 * MS);

    let events = simulator.poll_order_events();
    let kinds: Vec<_> = events
        .iter()
        .map(|event| match event {
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            } => format!("canceled {internal_order_id}"),
            OrderEvent::Accepted {
                internal_order_id, ..
            } => format!("accepted {internal_order_id}"),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(
        kinds,
        [
            "canceled local-1",
            "accepted local-2",
            "canceled local-2",
            "accepted local-3"
        ]
    );
    assert_eq!(
        simulator
            .live_order(&InternalOrderId::from("local-3"))
            .unwrap()
            .price,
        99.4
    );
    assert!(
        simulator
            .live_order(&InternalOrderId::from("local-2"))
            .is_none()
    );
}

/// Elsewhere the order a modify names must be on the book when it is sent.
#[test]
fn a_replace_of_a_pending_replace_is_refused_where_the_venue_does_not_pipeline() {
    let instrument = "CRYSTAL.MONUSDC";
    let mut simulator = resting_bid_on(instrument, 5);
    simulator
        .replace(replace_on(instrument, 10 * MS, "local-1", "local-2", 99.5))
        .unwrap();
    simulator
        .replace(replace_on(instrument, 11 * MS, "local-2", "local-3", 99.4))
        .unwrap();

    assert_eq!(
        simulator.poll_order_events(),
        vec![OrderEvent::Rejected {
            timestamp: 11 * MS,
            internal_order_id: InternalOrderId::from("local-3"),
            reason: monte_execution::RejectReason::ReplacedOrderGone,
            transaction_hash: None,
        }]
    );
}

/// A cancel of the last new order in a chain of pending modifies cancels the
/// chain: none of them reaches the book, and the resting order goes too.
#[test]
fn a_cancel_of_a_pending_replace_chain_cancels_every_order_in_it() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let mut simulator = resting_bid_on(instrument, 5);
    simulator
        .replace(replace_on(instrument, 10 * MS, "local-1", "local-2", 99.5))
        .unwrap();
    simulator
        .replace(replace_on(instrument, 11 * MS, "local-2", "local-3", 99.4))
        .unwrap();
    simulator
        .cancel_order(
            12 * MS,
            GenericCancel::new(InternalOrderId::from("local-3"), None),
        )
        .unwrap();
    simulator.advance_to(20 * MS);

    assert_eq!(
        simulator.poll_order_events(),
        vec![
            canceled("local-1", 13 * MS),
            canceled("local-2", 13 * MS),
            canceled("local-3", 13 * MS),
        ]
    );
    for order in ["local-1", "local-2", "local-3"] {
        assert!(
            simulator
                .live_order(&InternalOrderId::from(order))
                .is_none(),
            "{order}"
        );
    }
}

#[test]
fn accepted_replace_drops_pending_cancel_for_parent() {
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(0, 1),
    );
    let parent = InternalOrderId::from("local-1");
    let child = InternalOrderId::from("local-2");
    simulator
        .submit_order(1, GenericOrder::new(parent.clone(), Side::Buy, 100.0, 10.0))
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    // Replace activates at 1ms + 10; cancel on parent would be due at 1ms + 20.
    simulator.replace(replace_request(10, 99.5, false)).unwrap();
    simulator
        .cancel_order(20, GenericCancel::new(parent.clone(), None))
        .unwrap();

    simulator.advance_to(10 * MS);
    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::CancelAccepted {
                timestamp: MS + 10,
                internal_order_id: parent.clone(),
                transaction_hash: None,
            },
            OrderEvent::Accepted {
                timestamp: MS + 10,
                internal_order_id: child.clone(),
                venue_order_id: VenueOrderId::from("sim-1"),
                transaction_hash: None,
            },
        ]
    );
    assert!(simulator.live_order(&parent).is_none());
    assert!(simulator.live_order(&child).is_some());
}

#[test]
fn rejected_post_only_replace_dropping_parent_clears_pending_cancels_for_both() {
    let instrument = "KURU2.MONUSDC";
    let mut simulator =
        OrderBookExchangeSimulator::new(instrument, OrderBookExchangeSimulatorConfig::new(0, 1));
    let parent = InternalOrderId::from("local-1");
    let child = InternalOrderId::from("local-2");
    simulator
        .submit_order(1, GenericOrder::new(parent.clone(), Side::Buy, 100.0, 10.0))
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();
    simulator.on_book_snapshot(&BookSnapshot::new(
        2,
        instrument,
        Vec::<FeedBookLevel>::new(),
        vec![FeedBookLevel::new(
            101.0,
            vec![BookOrder::new("real-a", 3.0)],
        )],
    ));

    let mut req = replace_on(instrument, 10, "local-1", "local-2", 101.0);
    req.submit.post_only = true;
    simulator.replace(req).unwrap();
    simulator
        .cancel_order(20, GenericCancel::new(parent.clone(), None))
        .unwrap();
    simulator
        .cancel_order(21, GenericCancel::new(child.clone(), None))
        .unwrap();

    simulator.advance_to(10 * MS);
    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::CancelAccepted {
                timestamp: MS + 10,
                internal_order_id: parent.clone(),
                transaction_hash: None,
            },
            OrderEvent::Rejected {
                timestamp: MS + 10,
                internal_order_id: child.clone(),
                reason: RejectReason::PostOnlyWouldCrossRestingLiquidity.execution_reason(),
                transaction_hash: None,
            },
        ]
    );
    assert!(simulator.live_order(&parent).is_none());
    assert!(simulator.live_order(&child).is_none());
}

#[test]
fn rejected_post_only_replace_keeping_parent_clears_pending_cancel_for_child() {
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(0, 1),
    );
    let parent = InternalOrderId::from("local-1");
    let child = InternalOrderId::from("local-2");
    simulator
        .submit_order(1, GenericOrder::new(parent.clone(), Side::Buy, 100.0, 10.0))
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();
    simulator.on_book_snapshot(&BookSnapshot::new(
        2,
        "KURU1.MONUSDC",
        Vec::<FeedBookLevel>::new(),
        vec![FeedBookLevel::new(
            101.0,
            vec![BookOrder::new("real-a", 3.0)],
        )],
    ));

    simulator.replace(replace_request(10, 101.0, true)).unwrap();
    simulator
        .cancel_order(20, GenericCancel::new(child.clone(), None))
        .unwrap();

    simulator.advance_to(10 * MS);
    assert_eq!(
        simulator.poll_order_events(),
        vec![
            OrderEvent::CancelRejected {
                timestamp: MS + 10,
                internal_order_id: parent.clone(),
                reason: monte_execution::RejectReason::BatchRolledBack,
                transaction_hash: None,
            },
            OrderEvent::Rejected {
                timestamp: MS + 10,
                internal_order_id: child.clone(),
                reason: RejectReason::PostOnlyWouldCrossRestingLiquidity.execution_reason(),
                transaction_hash: None,
            },
        ]
    );
    assert!(simulator.live_order(&parent).is_some());
    assert!(simulator.live_order(&child).is_none());
}

#[test]
fn rejected_replace_with_gone_parent_clears_pending_cancel_for_child() {
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(0, 2),
    );
    let parent = InternalOrderId::from("local-1");
    let child = InternalOrderId::from("local-2");
    simulator
        .submit_order(1, GenericOrder::new(parent.clone(), Side::Buy, 100.0, 10.0))
        .unwrap();
    simulator.advance_to(1);
    simulator.poll_order_events();

    simulator.replace(replace_request(10, 99.5, false)).unwrap();
    simulator
        .cancel_order(20, GenericCancel::new(child.clone(), None))
        .unwrap();

    // Parent fills before the replace activates.
    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(MS, Side::Sell, 100.0, 10.0),
    );
    simulator.advance_to(10 * MS);
    let events = simulator.poll_order_events();
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Filled { internal_order_id: filled, quantity, .. },
                OrderEvent::Rejected { internal_order_id: rejected, reason, .. },
            ] if *filled == parent
                && *quantity == 10.0
                && *rejected == child
                && *reason == REPLACED_ORDER_GONE_REASON
        ),
        "{events:?}"
    );
    assert!(simulator.live_order(&child).is_none());
}

#[test]
fn replaced_order_uses_unified_order_sequence_for_same_price_queue_priority() {
    let mut simulator = OrderBookExchangeSimulator::new(
        "KURU1.MONUSDC",
        OrderBookExchangeSimulatorConfig::new(5, 1),
    );
    let parent = InternalOrderId::from("parent");
    let replaced = InternalOrderId::from("replaced");
    let later = InternalOrderId::from("later");

    simulator
        .submit_order(1, GenericOrder::new(parent.clone(), Side::Buy, 99.0, 10.0))
        .unwrap();
    simulator.advance_to(5 * MS + 1);
    simulator.poll_order_events();

    // Advance request sequence far ahead of the order sequence without adding resting orders.
    for i in 0..10 {
        let t = (10 + i * 2) * MS;
        let tmp = InternalOrderId::from(format!("tmp-{i}"));
        simulator
            .submit_order(t, GenericOrder::new(tmp.clone(), Side::Buy, 98.0, 1.0))
            .unwrap();
        simulator
            .cancel_order(t + 1, GenericCancel::new(tmp, None))
            .unwrap();
        simulator.advance_to(t + 2 * MS);
        simulator.poll_order_events();
    }

    // Both reach 100.0 at 55 ms. The earlier replace must have priority.
    simulator
        .replace_order(
            50 * MS,
            GenericReplace::new(
                GenericCancel::new(parent, Some(VenueOrderId::from("sim-1"))),
                GenericOrder::new(replaced.clone(), Side::Buy, 100.0, 10.0),
            ),
        )
        .unwrap();
    simulator
        .submit_order(
            50 * MS,
            GenericOrder::new(later.clone(), Side::Buy, 100.0, 10.0),
        )
        .unwrap();
    simulator.advance_to(60 * MS);
    simulator.poll_order_events();

    let replaced_seq = simulator.live_order(&replaced).unwrap().sequence;
    let later_seq = simulator.live_order(&later).unwrap().sequence;
    assert!(
        replaced_seq < later_seq,
        "earlier accepted replaced order ({replaced_seq}) must sort ahead of later submitted order ({later_seq})"
    );

    // A trade for 10 at 100.0 must fill `replaced` (accepted earlier), not `later`.
    simulator.on_trade_update(
        &InstrumentId::from("KURU1.MONUSDC"),
        &TradeUpdate::new(70 * MS, Side::Sell, 100.0, 10.0),
    );
    let events = simulator.poll_order_events();
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Filled { internal_order_id, quantity, .. }]
                if *internal_order_id == replaced && *quantity == 10.0
        ),
        "{events:?}"
    );
    assert!(simulator.live_order(&replaced).is_none());
    assert_eq!(simulator.live_order(&later).unwrap().remaining_size, 10.0);
}

#[test]
fn clmm_post_only_uses_the_snapped_edge_on_submit_and_replace() {
    use monte_feed::{BookCurves, ClmmGrid, CurveRange, LevelCurve};
    for inverted in [false, true] {
        for side in [Side::Buy, Side::Sell] {
            let instrument = "UNIV4.143.MONUSDC_500";
            let mut sim = level_simulator(instrument);
            let price = |tick: f64| libm::pow(1.0001, if inverted { -tick } else { tick });
            let below = (side == Side::Buy) ^ inverted;
            let spot = price(0.25);
            let bid = price(if inverted { 1.0 } else { 0.0 });
            let ask = price(if inverted { 0.0 } else { 1.0 });
            let level = |far| {
                let mut curve = CurveRange::new(spot, far);
                curve.grid = Some(ClmmGrid {
                    tick: 0,
                    tick_spacing: 10,
                    inverted,
                    token0_decimals: 6,
                    token1_decimals: 6,
                });
                LevelCurve { price: far, curve }
            };
            sim.on_book_snapshot(
                &BookSnapshot::new(
                    1,
                    instrument,
                    [monte_core::BookLevel::new(bid, 10.0)],
                    [monte_core::BookLevel::new(ask, 10.0)],
                )
                .with_curves(BookCurves {
                    bids: vec![level(bid)],
                    asks: vec![level(ask)],
                }),
            );
            // IOC-executable limits inside the tick snap to passive edges.
            let mut maker = post_only_bid("parent", 2, price(if below { 0.75 } else { 0.15 }));
            maker.instrument = instrument.into();
            maker.side = side;
            sim.submit(maker).unwrap();
            sim.advance_to(2);
            assert!(matches!(
                sim.poll_order_events().as_slice(),
                [OrderEvent::Accepted { .. }]
            ));

            let mut replace = replace_on(
                instrument,
                3,
                "parent",
                "child",
                price(if below { 0.8 } else { 0.1 }),
            );
            replace.cancel.side = side;
            replace.submit.side = side;
            sim.replace(replace).unwrap();
            sim.advance_to(3);
            assert!(matches!(
                sim.poll_order_events().as_slice(),
                [
                    OrderEvent::CancelAccepted { .. },
                    OrderEvent::Accepted { .. }
                ]
            ));

            // A lower edge at currentTick crosses. An upper edge there rests.
            let mut crossed = post_only_bid("cross", 4, price(if below { 10.5 } else { 0.0 }));
            crossed.instrument = instrument.into();
            crossed.side = side;
            sim.submit(crossed).unwrap();
            sim.advance_to(4);
            assert!(matches!(
                sim.poll_order_events().as_slice(),
                [OrderEvent::Rejected {
                    reason: monte_execution::RejectReason::PostOnlyWouldCross(_),
                    ..
                }]
            ));
        }
    }
}

#[test]
fn clmm_fee_changes_preserve_net_bid_depletion_on_images_and_deltas() {
    use monte_feed::{BookCurves, CurveRange, LevelCurve};
    let instrument = "UNIV4.143.MONUSDC_500";
    let image = |timestamp, quantity, pips| {
        let mut curve = CurveRange::new(100.0, 99.0);
        curve.swap_fee_pips = Some(pips);
        BookSnapshot::new(
            timestamp,
            instrument,
            [monte_core::BookLevel::new(99.0, quantity)],
            Vec::<FeedBookLevel>::new(),
        )
        .with_curves(BookCurves {
            bids: vec![LevelCurve { price: 99.0, curve }],
            asks: vec![],
        })
    };
    for delta in [true, false] {
        for first in [100.0, 60.0] {
            let mut sim = level_simulator(instrument);
            sim.on_book_snapshot(&image(1, 100.0, 500));
            let sell = |sim: &mut OrderBookExchangeSimulator, timestamp, quantity| {
                sim.submit(SubmitOrderRequest {
                    timestamp,
                    quantity,
                    price: 99.0,
                    time_in_force: TimeInForce::Ioc,
                    order_type: OrderType::Ioc,
                    ..submit_request(format!("sell-{timestamp}"), instrument, Side::Sell)
                })
                .unwrap();
                sim.advance_to(timestamp);
                sim.poll_order_events()
                    .into_iter()
                    .map(|e| match e {
                        OrderEvent::Filled { quantity, .. } => quantity,
                        _ => 0.0,
                    })
                    .sum::<f64>()
            };
            assert_eq!(sell(&mut sim, 2, first), first);
            let gross = 99.95 / 0.999;
            let update = image(3, gross, 1000);
            if delta {
                let curve = update.curves.unwrap().bids[0].curve;
                sim.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
                    instrument,
                    MultiLevelBookUpdate::new(
                        3,
                        vec![
                            BookUpdate::new(3, Side::Buy, 99.0, 100.0, gross)
                                .with_curve(Some(curve)),
                        ],
                    ),
                ));
            } else {
                sim.on_book_snapshot(&update);
            }
            let second = sell(&mut sim, 4, 200.0);
            assert!((first * 0.9995 + second * 0.999 - 99.95).abs() < 1e-10);
        }
    }
}

#[test]
fn clmm_iocs_walk_the_curve_to_an_inside_tick_limit_and_pay_directional_fees_once() {
    use monte_feed::{BookCurves, CurveRange, LevelCurve};
    let instrument = "UNIV4.143.MONUSDC_3000";
    let fees = monte_execution::FeeBps::new(-30.0, 30.0)
        .unwrap()
        .with_pool_input_fee();
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig::new(0, 0).with_fees(fees),
    );
    let level = |near, price, pips| {
        let mut curve = CurveRange::new(near, price);
        curve.swap_fee_pips = Some(pips);
        LevelCurve { price, curve }
    };
    simulator.on_book_snapshot(
        &BookSnapshot::new(
            1,
            instrument,
            [monte_core::BookLevel::new(99.0, 10.0)],
            [
                monte_core::BookLevel::new(101.0, 10.0),
                monte_core::BookLevel::new(102.0, 10.0),
            ],
        )
        .with_curves(BookCurves {
            bids: vec![level(100.0, 99.0, 3125)],
            asks: vec![level(100.0, 101.0, 3499), level(101.0, 102.0, 3499)],
        }),
    );
    for (timestamp, side, limit, expected) in [
        (2, Side::Buy, 101.5_f64, 2),
        (3, Side::Buy, 101.5, 0),
        (4, Side::Sell, 99.0, 1),
    ] {
        simulator
            .submit(SubmitOrderRequest {
                timestamp,
                internal_order_id: InternalOrderId::from(format!("ioc-{timestamp}")),
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from(instrument),
                side,
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                price: limit,
                quantity: 30.0,
                post_only: false,
                reference_price: None,
            })
            .unwrap();
        simulator.advance_to(timestamp);
        let fills: Vec<_> = simulator
            .poll_order_events()
            .into_iter()
            .filter_map(|e| match e {
                OrderEvent::Filled {
                    price,
                    quantity,
                    fee_quote,
                    ..
                } => Some((price, quantity, fee_quote)),
                _ => None,
            })
            .collect();
        assert_eq!(fills.len(), expected, "{fills:?}");
        for (i, (price, qty, fee)) in fills.into_iter().enumerate() {
            let (near, far, rate) = match (side, i) {
                (Side::Buy, 0) => (100.0, 101.0, 3499.0 / 996501.0),
                (Side::Buy, _) => (101.0, limit, 3499.0 / 996501.0),
                (Side::Sell, _) => (100.0, 99.0, 0.003125),
            };
            assert!((price - (near * far).sqrt()).abs() < 1e-10);
            if i == 0 {
                assert_eq!(qty, 10.0);
            } else {
                assert!((5.0..5.1).contains(&qty));
            }
            assert!((fee - price * qty * rate).abs() < 1e-10);
        }
    }
}

/// `fill_on_book_cross` applies to plain level books. CLMM pools have no trade
/// fills, so their resting range orders still fill when the curve crosses them.
#[test]
fn clmm_resting_orders_fill_with_book_cross_fills_off() {
    let instrument = "UNIV4.143.MONUSDC_500";
    for fill_on_book_cross in [true, false] {
        let mut simulator = OrderBookExchangeSimulator::new(
            instrument,
            OrderBookExchangeSimulatorConfig::new(0, 0).with_fill_on_book_cross(fill_on_book_cross),
        );
        let bid_price = 99.0;
        simulator.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(instrument),
            timestamp: 1,
            bids: vec![monte_core::BookLevel::new(bid_price, 50.0).into()],
            asks: vec![monte_core::BookLevel::new(100.0, 50.0).into()],
            curves: None,
        });
        let id = InternalOrderId::from("clmm-resting");
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 2,
                internal_order_id: id.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from(instrument),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: bid_price,
                quantity: 5.0,
                post_only: true,
                reference_price: None,
            })
            .unwrap();
        simulator.advance_to(2);
        let _ = simulator.poll_order_events();

        simulator.on_trade_update(
            &InstrumentId::from(instrument),
            &TradeUpdate::new(3, Side::Sell, bid_price, 5.0),
        );
        assert!(
            simulator.poll_order_events().is_empty(),
            "CLMM fills come from the curve, not the trade print"
        );
        simulator.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(instrument),
            timestamp: 4,
            bids: vec![monte_core::BookLevel::new(98.0, 50.0).into()],
            asks: vec![monte_core::BookLevel::new(bid_price, 5.0).into()],
            curves: None,
        });
        let events = simulator.poll_order_events();
        assert!(
            matches!(
                events.as_slice(),
                [OrderEvent::Filled {
                    internal_order_id,
                    price,
                    quantity,
                    ..
                }] if *internal_order_id == id
                    && (*price - bid_price).abs() < 1e-9
                    && (*quantity - 5.0).abs() < 1e-9
            ),
            "fill_on_book_cross={fill_on_book_cross}: {events:?}"
        );
    }
}

#[test]
fn clmm_ioc_separates_fee_and_resting_limit_fills_without_queue_ahead() {
    let instrument = "UNIV4.143.MONUSDC_500";
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(-5.0, 5.0).unwrap()),
    );
    let ask_price = 100.0;
    let bid_price = 99.0;
    simulator.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: 1,
        bids: vec![monte_core::BookLevel::new(bid_price, 50.0).into()],
        asks: vec![monte_core::BookLevel::new(ask_price, 50.0).into()],
        curves: None,
    });

    let ioc = InternalOrderId::from("clmm-ioc-1");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 2,
            internal_order_id: ioc.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: ask_price,
            quantity: 10.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(2);
    let events = simulator.poll_order_events();
    let fill = events.iter().find_map(|e| match e {
        OrderEvent::Filled {
            price,
            quantity,
            fee_quote,
            ..
        } => Some((*price, *quantity, *fee_quote)),
        _ => None,
    });
    let (price, qty, fee) = fill.expect("expected IOC fill");
    assert!((price - 100.0).abs() < 1e-9, "pre-fee price={price}");
    assert!((qty - 10.0).abs() < 1e-9);
    assert!(
        (fee - 0.5).abs() < 1e-6,
        "5 bps on $1000 = $0.50, got {fee}"
    );

    let crossed = InternalOrderId::from("clmm-lim-crossed");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 3,
            internal_order_id: crossed.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 100.0,
            quantity: 5.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(3);
    let crossed_events = simulator.poll_order_events();
    assert!(
        matches!(
            crossed_events.as_slice(),
            [OrderEvent::Rejected {
                internal_order_id,
                reason: monte_execution::RejectReason::PostOnlyWouldCross(_),
                ..
            }] if *internal_order_id == crossed
        ),
        "{crossed_events:?}"
    );

    // Resting post-only buy at pre-fee 99.0 joins with zero FIFO queue ahead
    // and fills once a sell swap takes the pool below it: from the book that
    // follows the swap's print, not from the print,
    // booking price=99.0 and fee_quote=-5 bps (no double-counting).
    let lim = InternalOrderId::from("clmm-lim-1");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 4,
            internal_order_id: lim.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.0,
            quantity: 5.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(4);
    let _ = simulator.poll_order_events();

    simulator.on_trade_update(
        &InstrumentId::from(instrument),
        &TradeUpdate::new(5, Side::Sell, bid_price, 5.0),
    );
    let print_events = simulator.poll_order_events();
    assert!(print_events.is_empty(), "{print_events:?}");
    simulator.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: 5,
        bids: vec![monte_core::BookLevel::new(98.0, 50.0).into()],
        asks: vec![monte_core::BookLevel::new(bid_price, 5.0).into()],
        curves: None,
    });
    let lim_events = simulator.poll_order_events();
    assert!(
        matches!(
            lim_events.as_slice(),
            [OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                fee_quote,
                ..
            }] if *internal_order_id == lim
                && (*price - 99.0).abs() < 1e-9
                && (*quantity - 5.0).abs() < 1e-9
                && (*fee_quote - (-99.0 * 5.0 * 0.0005)).abs() < 1e-6
        ),
        "{lim_events:?}"
    );
}

#[test]
fn pendle_amm_ioc_walks_fee_inclusive_levels_and_rejects_passive_orders() {
    let instrument = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C";
    assert!(OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        instrument
    )));
    assert!(OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"
    )));

    let mut simulator = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 0.0).unwrap()),
    );
    simulator.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: 1,
        bids: vec![
            monte_core::BookLevel::new(0.9942, 150.0).into(),
            monte_core::BookLevel::new(0.9939, 300.0).into(),
        ],
        asks: vec![
            monte_core::BookLevel::new(0.9945, 100.0).into(),
            monte_core::BookLevel::new(0.9948, 200.0).into(),
        ],
        curves: None,
    });

    // IOC buy walks multiple fee-inclusive marginal levels without de-grossing
    // and without double-charging fees; remainder beyond limit_price expires.
    let ioc_buy = InternalOrderId::from("pendle-ioc-buy");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 2,
            internal_order_id: ioc_buy.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.9948,
            quantity: 350.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(2);
    let buy_events = simulator.poll_order_events();
    let fills: Vec<(f64, f64, f64)> = buy_events
        .iter()
        .filter_map(|e| match e {
            OrderEvent::Filled {
                price,
                quantity,
                fee_quote,
                ..
            } => Some((*price, *quantity, *fee_quote)),
            _ => None,
        })
        .collect();
    assert_eq!(fills.len(), 2, "{buy_events:?}");
    assert!((fills[0].0 - 0.9945).abs() < 1e-12);
    assert!((fills[0].1 - 100.0).abs() < 1e-9);
    assert_eq!(fills[0].2, 0.0);
    assert!((fills[1].0 - 0.9948).abs() < 1e-12);
    assert!((fills[1].1 - 200.0).abs() < 1e-9);
    assert_eq!(fills[1].2, 0.0);
    assert!(
        buy_events
            .iter()
            .any(|e| matches!(e, OrderEvent::Expired { internal_order_id, .. } if *internal_order_id == ioc_buy)),
        "unfilled IOC remainder must expire: {buy_events:?}"
    );

    // A second IOC at the same pool state cannot re-consume the exhausted ask levels.
    let ioc_repeat = InternalOrderId::from("pendle-ioc-repeat");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 2,
            internal_order_id: ioc_repeat.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.9948,
            quantity: 50.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(2);
    let repeat_events = simulator.poll_order_events();
    assert!(
        !repeat_events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "exhausted AMM levels must not double-fill before pool redraw: {repeat_events:?}"
    );
    assert!(
        repeat_events.iter().any(|e| matches!(
            e,
            OrderEvent::Expired { internal_order_id, .. } if *internal_order_id == ioc_repeat
        )),
        "{repeat_events:?}"
    );

    // Passive GTC and PostOnly orders must be rejected on Pendle AMM.
    for (id_str, post_only) in [("pendle-gtc", false), ("pendle-post-only", true)] {
        let id = InternalOrderId::from(id_str);
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 3,
                internal_order_id: id.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from(instrument),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 0.9940,
                quantity: 10.0,
                post_only,
                reference_price: None,
            })
            .unwrap();
        simulator.advance_to(3);
        let events = simulator.poll_order_events();
        assert!(
            matches!(
                events.as_slice(),
                [OrderEvent::Rejected {
                    internal_order_id,
                    reason: monte_execution::RejectReason::InvalidOrder(reason),
                    ..
                }] if *internal_order_id == id && reason == "passive_order_unsupported"
            ),
            "{events:?}"
        );
    }

    // Public trades on Pendle AMM are a no-op; IOC sell still walks bid levels.
    simulator.on_trade_update(
        &InstrumentId::from(instrument),
        &TradeUpdate::new(4, Side::Sell, 0.9942, 50.0),
    );
    assert!(simulator.poll_order_events().is_empty());

    let ioc_sell = InternalOrderId::from("pendle-ioc-sell");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 5,
            internal_order_id: ioc_sell.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Sell,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.9942,
            quantity: 50.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(5);
    let sell_events = simulator.poll_order_events();
    assert!(
        sell_events.iter().any(|e| matches!(
            e,
            OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                fee_quote,
                ..
            } if *internal_order_id == ioc_sell
                && (*price - 0.9942).abs() < 1e-12
                && (*quantity - 50.0).abs() < 1e-9
                && *fee_quote == 0.0
        )),
        "{sell_events:?}"
    );

    // Next-block MultiLevelBookUpdate redraw replenishes liquidity at new prices.
    simulator.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        instrument,
        MultiLevelBookUpdate::new(
            6,
            vec![
                BookUpdate::new(6, Side::Sell, 0.9945, 100.0, 0.0),
                BookUpdate::new(6, Side::Sell, 0.9948, 200.0, 0.0),
                BookUpdate::new(6, Side::Sell, 0.9946, 0.0, 120.0),
            ],
        ),
    ));
    let ioc_redraw = InternalOrderId::from("pendle-ioc-redraw");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 7,
            internal_order_id: ioc_redraw.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.9946,
            quantity: 60.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(7);
    let redraw_events = simulator.poll_order_events();
    assert!(
        redraw_events.iter().any(|e| matches!(
            e,
            OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                fee_quote,
                ..
            } if *internal_order_id == ioc_redraw
                && (*price - 0.9946).abs() < 1e-12
                && (*quantity - 60.0).abs() < 1e-9
                && *fee_quote == 0.0
        )),
        "{redraw_events:?}"
    );

    // At maturity, an empty BookSnapshot clears the book so IOC swaps expire with 0 fills.
    simulator.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: 8,
        bids: vec![],
        asks: vec![],
        curves: None,
    });
    let ioc_expired = InternalOrderId::from("pendle-ioc-expired");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 9,
            internal_order_id: ioc_expired.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.9999,
            quantity: 10.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(9);
    let expired_events = simulator.poll_order_events();
    assert!(
        !expired_events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "expired market must not fill: {expired_events:?}"
    );

    // Explicit non-zero taker fee override applies cleanly on top of level prices.
    let mut fee_sim = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 2.0).unwrap()),
    );
    fee_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: 1,
        bids: vec![],
        asks: vec![monte_core::BookLevel::new(0.995, 100.0).into()],
        curves: None,
    });
    let ioc_fee = InternalOrderId::from("pendle-ioc-fee");
    fee_sim
        .submit(SubmitOrderRequest {
            timestamp: 2,
            internal_order_id: ioc_fee.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.995,
            quantity: 100.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    fee_sim.advance_to(2);
    let fee_events = fee_sim.poll_order_events();
    assert!(
        fee_events.iter().any(|e| matches!(
            e,
            OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                fee_quote,
                ..
            } if *internal_order_id == ioc_fee
                && (*price - 0.995).abs() < 1e-12
                && (*quantity - 100.0).abs() < 1e-9
                && (*fee_quote - 0.995 * 100.0 * 0.0002).abs() < 1e-9
        )),
        "{fee_events:?}"
    );
}

#[test]
fn pendle_amm_rejects_malformed_instrument_id() {
    assert!(OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"
    )));
    assert!(OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"
    )));
    assert!(!OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        "PENDLE.143.INVALID"
    )));
}

#[test]
fn pendle_amm_carries_consumed_depth_across_time_decay_and_py_index_without_blocking_swaps_or_mints()
 {
    let pt_inst = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C";
    let t0: Timestamp = 1_793_308_500_000_000_000;
    let t1: Timestamp = t0 + 60_000_000_000;
    let t2: Timestamp = t1 + 12_000_000_000;
    let t3: Timestamp = t2 + 12_000_000_000;
    let t4: Timestamp = t3 + 12_000_000_000;

    // Real Monad sUSDe quiet-minute time-decay progression for top PT ask.
    let ask_t0 = 0.989_238_274_143_622;
    let ask_t1 = 0.989_238_356_628_191;
    let ask_t2 = 0.989_238_373_125_105; // +12s NewInterestIndex redraw (same implied rate)
    let ask_t3 = 0.989_238_389_622_019; // +12s Mint (+50% depth at same implied rate)
    let ask_t4 = 0.989_100_000_000_000; // +12s genuine opposite Swap (distinct price)

    let mut sim =
        OrderBookExchangeSimulator::new(pt_inst, OrderBookExchangeSimulatorConfig::new(0, 0));
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t0,
        bids: vec![monte_core::BookLevel::new(0.988_5, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(ask_t0, 100.0).into()],
        curves: None,
    });

    // Exhaust the top ask at t0.
    let submit_buy = |sim: &mut OrderBookExchangeSimulator, ts: Timestamp, id: &str, qty: f64| {
        sim.submit(SubmitOrderRequest {
            timestamp: ts,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(pt_inst),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.995,
            quantity: qty,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
        sim.advance_to(ts);
        sim.poll_order_events()
            .into_iter()
            .filter_map(|e| match e {
                OrderEvent::Filled { quantity, .. } => Some(quantity),
                _ => None,
            })
            .sum::<f64>()
    };

    assert!((submit_buy(&mut sim, t0 + 1, "b0", 100.0) - 100.0).abs() < 1e-9);

    // Pure 60s time-decay redraw must NOT replenish already-consumed depth.
    sim.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        pt_inst,
        MultiLevelBookUpdate::new(
            t1,
            vec![
                BookUpdate::new(t1, Side::Sell, ask_t0, 100.0, 0.0),
                BookUpdate::new(t1, Side::Sell, ask_t1, 0.0, 100.0),
            ],
        ),
    ));
    assert_eq!(
        submit_buy(&mut sim, t1 + 1, "b1", 100.0),
        0.0,
        "pure time-decay redraw must carry consumed depth"
    );

    // NewInterestIndex redraw with unchanged implied rate must also carry consumed depth.
    sim.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        pt_inst,
        MultiLevelBookUpdate::new(
            t2,
            vec![
                BookUpdate::new(t2, Side::Sell, ask_t1, 100.0, 0.0),
                BookUpdate::new(t2, Side::Sell, ask_t2, 0.0, 100.0),
            ],
        ),
    ));
    assert_eq!(
        submit_buy(&mut sim, t2 + 1, "b2", 100.0),
        0.0,
        "NewInterestIndex redraw must carry consumed depth"
    );

    // Mint adds 50 fresh PT at the time-decayed price: only the +50 increment is fillable.
    sim.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        pt_inst,
        MultiLevelBookUpdate::new(
            t3,
            vec![
                BookUpdate::new(t3, Side::Sell, ask_t2, 100.0, 0.0),
                BookUpdate::new(t3, Side::Sell, ask_t3, 0.0, 150.0),
            ],
        ),
    ));
    assert!(
        (submit_buy(&mut sim, t3 + 1, "b3", 100.0) - 50.0).abs() < 1e-9,
        "Mint must expose only the newly added liquidity"
    );

    // A genuine swap moves the ask beyond constant-rate drift: full liquidity is available.
    sim.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        pt_inst,
        MultiLevelBookUpdate::new(
            t4,
            vec![
                BookUpdate::new(t4, Side::Sell, ask_t3, 150.0, 0.0),
                BookUpdate::new(t4, Side::Sell, ask_t4, 0.0, 120.0),
            ],
        ),
    ));
    assert!(
        (submit_buy(&mut sim, t4 + 1, "b4", 100.0) - 100.0).abs() < 1e-9,
        "real swap price move must not inherit stale consumption"
    );

    // YT mirror: pure 60s time-decay on bids (1 - ask_pt) also carries consumed depth.
    let yt_inst = "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C";
    let mut yt_sim =
        OrderBookExchangeSimulator::new(yt_inst, OrderBookExchangeSimulatorConfig::new(0, 0));
    let yt_bid_t0 = 1.0 - ask_t0;
    let yt_bid_t1 = 1.0 - ask_t1;
    yt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(yt_inst),
        timestamp: t0,
        bids: vec![monte_core::BookLevel::new(yt_bid_t0, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(1.0 - 0.988_5, 100.0).into()],
        curves: None,
    });
    yt_sim
        .submit(SubmitOrderRequest {
            timestamp: t0 + 1,
            internal_order_id: InternalOrderId::from("yt-s0"),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(yt_inst),
            side: Side::Sell,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.005,
            quantity: 100.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    yt_sim.advance_to(t0 + 1);
    assert!(yt_sim.poll_order_events().iter().any(
        |e| matches!(e, OrderEvent::Filled { quantity, .. } if (*quantity - 100.0).abs() < 1e-9)
    ));
    yt_sim.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        yt_inst,
        MultiLevelBookUpdate::new(
            t1,
            vec![
                BookUpdate::new(t1, Side::Buy, yt_bid_t0, 100.0, 0.0),
                BookUpdate::new(t1, Side::Buy, yt_bid_t1, 0.0, 100.0),
            ],
        ),
    ));
    yt_sim
        .submit(SubmitOrderRequest {
            timestamp: t1 + 1,
            internal_order_id: InternalOrderId::from("yt-s1"),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(yt_inst),
            side: Side::Sell,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.005,
            quantity: 100.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    yt_sim.advance_to(t1 + 1);
    assert!(
        !yt_sim
            .poll_order_events()
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "YT pure time-decay redraw must carry consumed depth"
    );
}

#[test]
fn pendle_amm_invalidates_at_maturity_without_new_snapshot() {
    let instrument = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C";
    let expiry_ns: Timestamp = 1_801_094_400_000_000_000;
    let pre_expiry: Timestamp = expiry_ns - 60_000_000_000;

    let mut sim =
        OrderBookExchangeSimulator::new(instrument, OrderBookExchangeSimulatorConfig::new(0, 0));
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: pre_expiry,
        bids: vec![monte_core::BookLevel::new(0.9990, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(0.9995, 100.0).into()],
        curves: None,
    });

    // No snapshot arrives at maturity; advancing past expiry must clear the book.
    let post_expiry = expiry_ns + 10_000_000_000;
    sim.advance_to(post_expiry);
    sim.submit(SubmitOrderRequest {
        timestamp: post_expiry,
        internal_order_id: InternalOrderId::from("post-expiry-ioc"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: 0.9999,
        quantity: 50.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(post_expiry);
    let events = sim.poll_order_events();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "stale pre-expiry book must not fill after maturity: {events:?}"
    );
}

#[test]
fn pendle_amm_lost_book_blocks_partial_diffs_while_empty_recorder_seed_accepts_first_mint() {
    let instrument = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C";
    let t0: Timestamp = 1_793_308_500_000_000_000;

    // 1. Generic empty BookSnapshot signals a lost book: partial diffs must be
    // ignored until a fresh non-empty snapshot reseeds the book.
    let mut sim =
        OrderBookExchangeSimulator::new(instrument, OrderBookExchangeSimulatorConfig::new(0, 0));
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: t0,
        bids: vec![monte_core::BookLevel::new(0.9900, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(0.9910, 100.0).into()],
        curves: None,
    });
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: t0 + 1_000_000_000,
        bids: vec![],
        asks: vec![],
        curves: None,
    });
    sim.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        instrument,
        MultiLevelBookUpdate::new(
            t0 + 2_000_000_000,
            vec![BookUpdate::new(
                t0 + 2_000_000_000,
                Side::Sell,
                0.9910,
                0.0,
                100.0,
            )],
        ),
    ));
    sim.submit(SubmitOrderRequest {
        timestamp: t0 + 3_000_000_000,
        internal_order_id: InternalOrderId::from("ioc-during-lost-book"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: 0.9950,
        quantity: 50.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t0 + 3_000_000_000);
    let lost_events = sim.poll_order_events();
    assert!(
        !lost_events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "partial diff during lost book must not allow fills: {lost_events:?}"
    );

    // Reseeding with a non-empty snapshot restores execution.
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: t0 + 4_000_000_000,
        bids: vec![monte_core::BookLevel::new(0.9900, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(0.9910, 100.0).into()],
        curves: None,
    });
    sim.submit(SubmitOrderRequest {
        timestamp: t0 + 5_000_000_000,
        internal_order_id: InternalOrderId::from("ioc-after-reseed"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(instrument),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: 0.9950,
        quantity: 50.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t0 + 5_000_000_000);
    assert!(
        sim.poll_order_events().iter().any(
            |e| matches!(e, OrderEvent::Filled { quantity, .. } if (*quantity - 50.0).abs() < 1e-9)
        ),
        "non-empty snapshot must restore execution"
    );

    // 2. Empty RecorderBookSnapshot represents a seeded pool awaiting its first
    // Mint: subsequent MultiLevelBookUpdate diffs must activate liquidity.
    let mut fresh =
        OrderBookExchangeSimulator::new(instrument, OrderBookExchangeSimulatorConfig::new(0, 0));
    fresh.on_market_data_update(&MarketDataUpdate::recorder_book_snapshot(BookSnapshot {
        instrument: InstrumentId::from(instrument),
        timestamp: t0,
        bids: vec![],
        asks: vec![],
        curves: None,
    }));
    fresh.on_market_data_update(&MarketDataUpdate::multi_level_book_update(
        instrument,
        MultiLevelBookUpdate::new(
            t0 + 1_000_000_000,
            vec![BookUpdate::new(
                t0 + 1_000_000_000,
                Side::Sell,
                0.9910,
                0.0,
                100.0,
            )],
        ),
    ));
    fresh
        .submit(SubmitOrderRequest {
            timestamp: t0 + 2_000_000_000,
            internal_order_id: InternalOrderId::from("ioc-after-first-mint"),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: InstrumentId::from(instrument),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.9950,
            quantity: 50.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    fresh.advance_to(t0 + 2_000_000_000);
    assert!(
        fresh.poll_order_events().iter().any(
            |e| matches!(e, OrderEvent::Filled { quantity, .. } if (*quantity - 50.0).abs() < 1e-9)
        ),
        "empty recorder seed must accept first Mint liquidity"
    );
}

#[test]
fn pendle_lob_apy_queue_survives_time_decay_matches_trades_and_handles_ioc_and_expiry() {
    let pt_inst = "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C";
    let yt_inst = "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C";
    assert!(OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        pt_inst
    )));
    assert!(OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        yt_inst
    )));
    assert!(!OrderBookExchangeSimulator::simulates(&InstrumentId::from(
        "PENDLELOB.143.INVALID"
    )));

    // Real timestamps and prices from the Monad sUSDe PENDLELOB fixture
    // across Pendle's ~3-minute backend clock refresh (+138.9 s).
    let t1: Timestamp = 1_797_428_032_000_000_000;
    let t_mid: Timestamp = 1_797_428_120_000_000_000;
    let t2: Timestamp = 1_797_428_170_920_000_000;
    let expiry_ns: Timestamp = 1_801_094_400_000_000_000;

    let bid_t1 = 0.994_179_737_792_323; // 5.149% APY at t1
    let ask_t1 = 0.994_597_191_936_952; // 4.770% APY at t1
    let bid_t2 = 0.994_180_022_700_931; // same 5.149% APY at t2 (+2.85e-7)
    let ask_t2 = 0.994_597_456_466_263; // same 4.770% APY at t2 (+2.65e-7)
    let deep_ask_t1 = 0.994_900_000_000_000;

    let mut sim = OrderBookExchangeSimulator::new(
        pt_inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t1,
        bids: vec![monte_core::BookLevel::new(bid_t1, 1_000.0).into()],
        asks: vec![
            monte_core::BookLevel::new(ask_t1, 1_000.0).into(),
            monte_core::BookLevel::new(deep_ask_t1, 500.0).into(),
        ],
        curves: None,
    });

    // 1. Passive post_only Quoter joins behind 1,000 PT on the 4.770% APY ask.
    let q_ask = InternalOrderId::from("lob-q-ask");
    sim.submit(SubmitOrderRequest {
        timestamp: t1 + 1,
        internal_order_id: q_ask.clone(),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(pt_inst),
        side: Side::Sell,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: ask_t1,
        quantity: 200.0,
        post_only: true,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t1 + 1);
    let _ = sim.poll_order_events();

    // Post-only order crossing real ask rests: posting on Pendle takes nothing.
    let crossing_po = InternalOrderId::from("lob-crossing-po");
    sim.submit(SubmitOrderRequest {
        timestamp: t1 + 2,
        internal_order_id: crossing_po.clone(),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(pt_inst),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: ask_t1,
        quantity: 10.0,
        post_only: true,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t1 + 2);
    assert!(matches!(
        sim.poll_order_events().as_slice(),
        [OrderEvent::Accepted { internal_order_id, .. }] if *internal_order_id == crossing_po
    ));

    // 2. Pendle backend clock refresh shifts prices by ~3e-7 at unchanged sizes.
    // Must NOT treat the 1,000 PT ahead as canceled.
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t2,
        bids: vec![monte_core::BookLevel::new(bid_t2, 1_000.0).into()],
        asks: vec![
            monte_core::BookLevel::new(ask_t2, 1_000.0).into(),
            monte_core::BookLevel::new(deep_ask_t1 + 0.000_000_25, 500.0).into(),
        ],
        curves: None,
    });
    assert!(sim.poll_order_events().is_empty());

    // 3. Small 100 PT buy print at 4.770% APY at t2+1s (higher raw f64 price
    // than ask_t1 purely from time decay) must NOT false trade-through the 1,000 PT queue.
    sim.on_trade_update(
        &InstrumentId::from(pt_inst),
        &TradeUpdate::new(t2 + 1_000_000_000, Side::Buy, ask_t2, 100.0),
    );
    assert!(
        sim.poll_order_events().is_empty(),
        "100 PT print at same APY bucket must not bypass 1,000 PT queue ahead"
    );

    // 4. Larger 1,050 PT buy print at the same 4.770% APY clears the remaining
    // 900 PT ahead and fills 150 PT of our resting ask at the price of its rate then (0 maker fee).
    sim.on_trade_update(
        &InstrumentId::from(pt_inst),
        &TradeUpdate::new(t2 + 2_000_000_000, Side::Buy, ask_t2, 1_050.0),
    );
    let fill_events = sim.poll_order_events();
    assert!(
        matches!(
            fill_events.as_slice(),
            [OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                fee_quote,
                ..
            }] if *internal_order_id == q_ask
                && (*price - ask_t2).abs() < 1e-8
                && (*quantity - 150.0).abs() < 1e-9
                && *fee_quote == 0.0
        ),
        "{fill_events:?}"
    );

    // 5. Trade-through at a strictly lower APY (higher PT price) fills the remaining 50 PT.
    sim.on_trade_update(
        &InstrumentId::from(pt_inst),
        &TradeUpdate::new(t2 + 3_000_000_000, Side::Buy, deep_ask_t1, 100.0),
    );
    let through_events = sim.poll_order_events();
    assert!(
        matches!(
            through_events.as_slice(),
            [OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                ..
            }] if *internal_order_id == q_ask
                && (*price - ask_t2).abs() < 1e-7
                && (*quantity - 50.0).abs() < 1e-9
        ),
        "{through_events:?}"
    );

    // 6. Aggressive IOC buy walks fresh snapshot at exact real accountingAsset
    // price, charges explicit taker fee (5 bps), and does not double-fill after
    // a subsequent clock-refresh snapshot at the same APY bucket.
    let t3 = t2 + 10_000_000_000;
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t3,
        bids: vec![monte_core::BookLevel::new(bid_t2, 500.0).into()],
        asks: vec![monte_core::BookLevel::new(ask_t2, 300.0).into()],
        curves: None,
    });
    let ioc = InternalOrderId::from("lob-ioc-buy");
    sim.submit(SubmitOrderRequest {
        timestamp: t3 + 1,
        internal_order_id: ioc.clone(),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(pt_inst),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: ask_t2,
        quantity: 300.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t3 + 1);
    let ioc_events = sim.poll_order_events();
    assert!(
        ioc_events.iter().any(|e| matches!(
            e,
            OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                fee_quote,
                ..
            } if *internal_order_id == ioc
                && (*price - ask_t2).abs() < 1e-12
                && (*quantity - 300.0).abs() < 1e-9
                && (*fee_quote - ask_t2 * 300.0 * 0.0005).abs() < 1e-9
        )),
        "{ioc_events:?}"
    );

    // Repeating snapshot at same APY bucket must keep aggressed liquidity deducted.
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t3 + 60_000_000_000,
        bids: vec![monte_core::BookLevel::new(bid_t2 + 1e-7, 500.0).into()],
        asks: vec![monte_core::BookLevel::new(ask_t2 + 1e-7, 300.0).into()],
        curves: None,
    });
    let ioc_repeat = InternalOrderId::from("lob-ioc-repeat");
    sim.submit(SubmitOrderRequest {
        timestamp: t3 + 60_000_000_001,
        internal_order_id: ioc_repeat.clone(),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(pt_inst),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: ask_t2 + 2e-7,
        quantity: 100.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t3 + 60_000_000_001);
    assert!(
        !sim.poll_order_events()
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "exhausted APY bucket must not double-fill across clock refresh"
    );

    // 7. At expiry, snapshot clears book and IOC expires with 0 fills.
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: expiry_ns,
        bids: vec![monte_core::BookLevel::new(0.9999, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(0.99995, 100.0).into()],
        curves: None,
    });
    let ioc_exp = InternalOrderId::from("lob-ioc-expired");
    sim.submit(SubmitOrderRequest {
        timestamp: expiry_ns + 1,
        internal_order_id: ioc_exp,
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(pt_inst),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: 0.99999,
        quantity: 10.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(expiry_ns + 1);
    assert!(
        !sim.poll_order_events()
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "matured PENDLELOB market must not fill"
    );

    // 8. YT duality: resting YT bid survives time decay and fills on YT sell trade.
    let mut yt_sim = OrderBookExchangeSimulator::new(
        yt_inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 20.0).unwrap()),
    );
    let yt_bid_t1 = 1.0 - ask_t1;
    let yt_bid_t2 = 1.0 - ask_t2;
    yt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(yt_inst),
        timestamp: t1,
        bids: vec![monte_core::BookLevel::new(yt_bid_t1, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(1.0 - bid_t1, 100.0).into()],
        curves: None,
    });
    let yt_q = InternalOrderId::from("lob-yt-bid");
    yt_sim
        .submit(SubmitOrderRequest {
            timestamp: t_mid,
            internal_order_id: yt_q.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(yt_inst),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: yt_bid_t1,
            quantity: 50.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    yt_sim.advance_to(t_mid);
    let _ = yt_sim.poll_order_events();
    // YT sell print of 125 at yt_bid_t2 (same 4.770% APY) clears 100 ahead and fills 25 YT.
    yt_sim.on_trade_update(
        &InstrumentId::from(yt_inst),
        &TradeUpdate::new(t2, Side::Sell, yt_bid_t2, 125.0),
    );
    let yt_events = yt_sim.poll_order_events();
    assert!(
        matches!(
            yt_events.as_slice(),
            [OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                fee_quote,
                ..
            }] if *internal_order_id == yt_q
                && (*price - yt_bid_t2).abs() < 1e-7
                && (*quantity - 25.0).abs() < 1e-9
                && *fee_quote == 0.0
        ),
        "{yt_events:?}"
    );
}

#[test]
fn pendle_lob_ioc_preserves_exact_price_depth_within_apy_bucket() {
    let inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let mut sim = OrderBookExchangeSimulator::new(
        inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    let t = 1_797_428_124_904_301_372;
    let best_bid = 0.994_670_457_507_056_8;
    let second_bid = 0.994_669_792_428_207_7;
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t,
        bids: vec![
            monte_core::BookLevel::new(best_bid, 4_641.410_221).into(),
            monte_core::BookLevel::new(second_bid, 13_704.485_804).into(),
        ],
        asks: vec![monte_core::BookLevel::new(0.994_734_227_537_310_7, 500.0).into()],
        curves: None,
    });

    // IOC sell limited to best_bid fills only best_bid's slice; worse bid in the
    // same APY bucket is not eligible and the remainder expires.
    sim.submit(SubmitOrderRequest {
        timestamp: t + 1,
        internal_order_id: InternalOrderId::from("sell-best-only"),
        actor_id: ActorId::from("Aggressor:a"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: best_bid,
        quantity: 10_000.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t + 1);
    let events = sim.poll_order_events();
    let filled: f64 = events
        .iter()
        .map(|e| match e {
            OrderEvent::Filled {
                price, quantity, ..
            } => {
                assert!((*price - best_bid).abs() < 1e-12, "{events:?}");
                *quantity
            }
            _ => 0.0,
        })
        .sum();
    assert!((filled - 4_641.410_221).abs() < 1e-7, "{events:?}");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, OrderEvent::Expired { .. })),
        "{events:?}"
    );

    // A second IOC sell limited to second_bid fills at second_bid's exact price,
    // not best_bid's.
    sim.submit(SubmitOrderRequest {
        timestamp: t + 2,
        internal_order_id: InternalOrderId::from("sell-second"),
        actor_id: ActorId::from("Aggressor:a"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: second_bid,
        quantity: 1_000.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t + 2);
    let second_events = sim.poll_order_events();
    assert!(
        second_events.iter().any(|e| matches!(
            e,
            OrderEvent::Filled {
                price,
                quantity,
                ..
            } if (*price - second_bid).abs() < 1e-9 && (*quantity - 1_000.0).abs() < 1e-9
        )),
        "{second_events:?}"
    );
}

#[test]
fn pendle_lob_taker_pays_the_annual_fee_for_the_time_left() {
    let inst = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
    config.taker_fee_per_year_bps = Some(20.0);
    let mut sim = OrderBookExchangeSimulator::new(inst, config);
    let expiry = 1_799_884_800_000_000_000;
    let t = expiry - 73 * 86_400 * 1_000_000_000;
    let ask = 0.014;
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(0.013, 5_000.0).into()],
        asks: vec![monte_core::BookLevel::new(ask, 5_000.0).into()],
        curves: None,
    });
    sim.submit(SubmitOrderRequest {
        timestamp: t,
        internal_order_id: InternalOrderId::from("buy"),
        actor_id: ActorId::from("Aggressor:a"),
        instrument: InstrumentId::from(inst),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: ask,
        quantity: 1_000.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t);
    let events = sim.poll_order_events();
    let fee = events
        .iter()
        .find_map(|event| match event {
            OrderEvent::Filled { fee_quote, .. } => Some(*fee_quote),
            _ => None,
        })
        .unwrap();
    // A fifth of a year at 0.2 % a year, on the 986 USDat that the PT is worth.
    let expected = 986.0 * (1.0 - libm::pow(1.002, -0.2));
    assert!((fee - expected).abs() < 1e-9, "{fee} {expected}");
}

/// The purchase a taker made on Monad on 24 December 2026: 518.459262 YT for
/// 1.934734 USDat and a fee of 0.057666.
#[test]
fn pendle_lob_taker_fill_settles_in_whole_token_units() {
    let inst = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
    config.taker_fee_per_year_bps = Some(20.159_293_506_563_09);
    let mut sim = OrderBookExchangeSimulator::new(inst, config);
    let t = 1_798_128_840_000_000_000;
    let years = (1_799_884_800 - 1_798_128_840) as f64 / (365.0 * 86_400.0);
    let ask = -libm::expm1(-0.067_144_497_629_330_39 * years);
    let quantity = 518.459_262;
    // The quantity tells the simulator that the market has 6 decimals.
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(0.0036, 5_000.0).into()],
        asks: vec![monte_core::BookLevel::new(ask, quantity).into()],
        curves: None,
    });
    sim.submit(SubmitOrderRequest {
        timestamp: t,
        internal_order_id: InternalOrderId::from("buy"),
        actor_id: ActorId::from("Aggressor:a"),
        instrument: InstrumentId::from(inst),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: ask,
        quantity,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t);
    let events = sim.poll_order_events();
    let fills: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                price,
                quantity,
                fee_quote,
                ..
            } => Some((*price, *quantity, *fee_quote)),
            _ => None,
        })
        .collect();
    let [(price, filled, fee)] = fills[..] else {
        panic!("{events:?}");
    };
    assert_eq!(filled, quantity);
    let paid_units = price * filled * 1e6;
    assert!((paid_units - 1_934_734.0).abs() < 1e-4, "{paid_units}");
    assert!((fee * 1e6 - 57_666.0).abs() < 1e-4, "{fee}");
}

#[test]
fn pendle_lob_rejects_subunit_six_decimal_fills_on_pt_and_yt() {
    let t = 1_798_128_840_000_000_000;
    let cases = [
        (
            "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8",
            0.968_65,
            0.968_75,
        ),
        (
            "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8",
            0.031_25,
            0.031_35,
        ),
    ];

    for (inst, bid, ask) in cases {
        let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
        config.taker_fee_per_year_bps = Some(20.0);
        let mut sim = OrderBookExchangeSimulator::new(inst, config);
        // Fractional 6-decimal sizes mark the market as 6-decimal.
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(inst),
            timestamp: t,
            bids: vec![monte_core::BookLevel::new(bid, 100.123_456).into()],
            asks: vec![monte_core::BookLevel::new(ask, 100.123_456).into()],
            curves: None,
        });

        // Aggressive IOC buy and sell with sub-unit quantity (1e-7 < 1e-6) must
        // produce zero fills and leave resting book depth intact.
        for (id, side, limit) in [("ioc_buy", Side::Buy, ask), ("ioc_sell", Side::Sell, bid)] {
            sim.submit(SubmitOrderRequest {
                timestamp: t,
                internal_order_id: InternalOrderId::from(id),
                actor_id: ActorId::from("Aggressor:a"),
                instrument: InstrumentId::from(inst),
                side,
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                price: limit,
                quantity: 1e-7,
                post_only: false,
                reference_price: None,
            })
            .unwrap();
            sim.advance_to(t);
            let events = sim.poll_order_events();
            assert!(
                !events
                    .iter()
                    .any(|e| matches!(e, OrderEvent::Filled { .. })),
                "{inst} {id} must not fill sub-unit quantity: {events:?}"
            );
            assert!(
                events
                    .iter()
                    .any(|e| matches!(e, OrderEvent::Expired { .. })),
                "{inst} {id} must expire unfilled: {events:?}"
            );
        }

        // Positive control: a full-sized IOC still fills the entire resting level
        // (proving rejected sub-unit IOCs did not consume any book liquidity).
        sim.submit(SubmitOrderRequest {
            timestamp: t,
            internal_order_id: InternalOrderId::from("full_buy"),
            actor_id: ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from(inst),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: ask,
            quantity: 100.123_456,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
        sim.advance_to(t);
        let filled_full: f64 = sim
            .poll_order_events()
            .into_iter()
            .filter_map(|e| match e {
                OrderEvent::Filled { quantity, .. } => Some(quantity),
                _ => None,
            })
            .sum();
        assert!(
            (filled_full - 100.123_456).abs() < 1e-9,
            "{inst} {filled_full}"
        );

        // Passive buy and sell with sub-unit quantity (1e-7 < 1e-6) must not
        // fill even when traded through.
        let mut passive_sim = OrderBookExchangeSimulator::new(inst, config);
        passive_sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(inst),
            timestamp: t,
            bids: vec![monte_core::BookLevel::new(bid, 100.123_456).into()],
            asks: vec![monte_core::BookLevel::new(ask, 100.123_456).into()],
            curves: None,
        });
        for (id, side, price, qty) in [
            ("rest_buy", Side::Buy, bid + 0.000_02, 1e-7),
            ("rest_sell", Side::Sell, ask - 0.000_02, 1e-7),
            ("ctrl_buy", Side::Buy, bid + 0.000_02, 10.0),
            ("ctrl_sell", Side::Sell, ask - 0.000_02, 10.0),
        ] {
            passive_sim
                .submit(SubmitOrderRequest {
                    timestamp: t,
                    internal_order_id: InternalOrderId::from(id),
                    actor_id: ActorId::from("Quoter:q"),
                    instrument: InstrumentId::from(inst),
                    side,
                    order_type: OrderType::Limit,
                    time_in_force: TimeInForce::Gtc,
                    price,
                    quantity: qty,
                    post_only: true,
                    reference_price: None,
                })
                .unwrap();
        }
        passive_sim.advance_to(t);
        let accepted: Vec<_> = passive_sim
            .poll_order_events()
            .into_iter()
            .filter_map(|e| match e {
                OrderEvent::Accepted {
                    internal_order_id, ..
                } => Some(internal_order_id.as_str().to_owned()),
                _ => None,
            })
            .collect();
        assert_eq!(
            accepted,
            vec!["rest_buy", "rest_sell", "ctrl_buy", "ctrl_sell"],
            "{inst} all resting orders must be accepted"
        );
        // Trade through all resting orders: normal 10.0 controls fill while
        // sub-unit 1e-7 orders do not.
        for (trade_side, trade_price) in [(Side::Sell, bid), (Side::Buy, ask)] {
            let mut update = monte_feed::MarketDataUpdate::trade_update(
                InstrumentId::from(inst),
                TradeUpdate::new(t + 1_000_000_000, trade_side, trade_price, 50.0),
            );
            update.header.venue_timestamp_ns = Some(t);
            passive_sim.on_market_data_update(&update);
        }
        let passive_fills: Vec<_> = passive_sim
            .poll_order_events()
            .into_iter()
            .filter_map(|e| match e {
                OrderEvent::Filled {
                    internal_order_id,
                    quantity,
                    ..
                } => Some((internal_order_id.as_str().to_owned(), quantity)),
                _ => None,
            })
            .collect();
        assert_eq!(
            passive_fills,
            vec![
                ("ctrl_buy".to_owned(), 10.0),
                ("ctrl_sell".to_owned(), 10.0),
            ],
            "{inst} only full-unit resting controls must fill: {passive_fills:?}"
        );
    }

    // Sub-unit notional with >= 1 unit base quantity (YT price 0.003 * 1e-4 =
    // 3e-7 < 1e-6) must also produce zero fills on IOC buy and passive sell.
    {
        let yt = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
        let mut sim =
            OrderBookExchangeSimulator::new(yt, OrderBookExchangeSimulatorConfig::new(0, 0));
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(yt),
            timestamp: t,
            bids: vec![monte_core::BookLevel::new(0.0029, 100.123_456).into()],
            asks: vec![monte_core::BookLevel::new(0.003, 100.123_456).into()],
            curves: None,
        });
        sim.submit(SubmitOrderRequest {
            timestamp: t,
            internal_order_id: InternalOrderId::from("yt_sub_notional_ioc"),
            actor_id: ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from(yt),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.003,
            quantity: 1e-4,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
        sim.advance_to(t);
        let events = sim.poll_order_events();
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, OrderEvent::Filled { .. })),
            "YT sub-unit notional IOC must not fill: {events:?}"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, OrderEvent::Expired { .. }))
        );

        // Sub-unit-notional slice (1e-4 YT at 0.003 -> 3e-7 < 1e-6) ahead of a
        // fillable slice (100.123_456 at 0.004): IOC skips the unfillable slice
        // and fills the fillable slice behind it.
        let mut dust_sim =
            OrderBookExchangeSimulator::new(yt, OrderBookExchangeSimulatorConfig::new(0, 0));
        dust_sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(yt),
            timestamp: t,
            bids: vec![monte_core::BookLevel::new(0.0029, 100.123_456).into()],
            asks: vec![
                monte_core::BookLevel::new(0.003, 1e-4).into(),
                monte_core::BookLevel::new(0.004, 100.123_456).into(),
            ],
            curves: None,
        });
        dust_sim
            .submit(SubmitOrderRequest {
                timestamp: t,
                internal_order_id: InternalOrderId::from("skip_dust"),
                actor_id: ActorId::from("Aggressor:a"),
                instrument: InstrumentId::from(yt),
                side: Side::Buy,
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                price: 0.004,
                quantity: 10.0,
                post_only: false,
                reference_price: None,
            })
            .unwrap();
        dust_sim.advance_to(t);
        let fills: Vec<_> = dust_sim
            .poll_order_events()
            .into_iter()
            .filter_map(|e| match e {
                OrderEvent::Filled { quantity, .. } => Some(quantity),
                _ => None,
            })
            .collect();
        assert_eq!(fills, vec![10.0]);
    }

    // Positive control: an 18-decimal market still executes 1e-7 fills.
    let inst_18 = "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C";
    let mut sim_18 =
        OrderBookExchangeSimulator::new(inst_18, OrderBookExchangeSimulatorConfig::new(0, 0));
    sim_18.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst_18),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(0.96, 50.107_227_046_711_88).into()],
        asks: vec![monte_core::BookLevel::new(0.97, 50.107_227_046_711_88).into()],
        curves: None,
    });
    sim_18
        .submit(SubmitOrderRequest {
            timestamp: t,
            internal_order_id: InternalOrderId::from("buy_18"),
            actor_id: ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from(inst_18),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.97,
            quantity: 1e-7,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    sim_18.advance_to(t);
    let filled_18: f64 = sim_18
        .poll_order_events()
        .into_iter()
        .filter_map(|e| match e {
            OrderEvent::Filled { quantity, .. } => Some(quantity),
            _ => None,
        })
        .sum();
    assert_eq!(filled_18, 1e-7);
}

/// `0.015 - 0.01` is just under 0.005 in `f64`. The remainder must still sell
/// its 5,000 units to the second bid, which rounding makes it do at par.
#[test]
fn pendle_lob_fills_a_remainder_with_float_noise_at_par() {
    let inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let t = 1_799_800_000_000_000_000;
    let config = OrderBookExchangeSimulatorConfig::new(0, 0).with_pendle_lob_pt_decimals(6);
    let mut sim = OrderBookExchangeSimulator::new(inst, config);
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t,
        bids: vec![
            monte_core::BookLevel::new(0.99992, 0.01).into(),
            monte_core::BookLevel::new(0.9999, 0.005).into(),
        ],
        asks: vec![monte_core::BookLevel::new(0.99995, 100.0).into()],
        curves: None,
    });
    sim.submit(SubmitOrderRequest {
        timestamp: t,
        internal_order_id: InternalOrderId::from("sell"),
        actor_id: ActorId::from("Aggressor:a"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: 0.9999,
        quantity: 0.015,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t);
    let events = sim.poll_order_events();
    let fills: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                price, quantity, ..
            } => Some((*price, *quantity)),
            _ => None,
        })
        .collect();
    let [(_, first), (price, second)] = fills[..] else {
        panic!("{events:?}");
    };
    assert_eq!(first, 0.01);
    assert!(second < 0.005, "the remainder must carry float noise");
    assert!((first + second - 0.015).abs() < 1e-12);
    assert_eq!(price, 1.0);
}

#[test]
fn pendle_lob_uses_configured_pt_decimals_over_displayed_quantities() {
    let t = 1_798_128_840_000_000_000;
    let run_buy = |inst: &str, pt_decimals: u8, ask: f64, displayed_qty: f64| -> (f64, f64) {
        let mut config =
            OrderBookExchangeSimulatorConfig::new(0, 0).with_pendle_lob_pt_decimals(pt_decimals);
        config.taker_fee_per_year_bps = Some(500.0);
        let mut sim = OrderBookExchangeSimulator::new(inst, config);
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(inst),
            timestamp: t,
            bids: vec![monte_core::BookLevel::new(ask - 0.001, displayed_qty).into()],
            asks: vec![monte_core::BookLevel::new(ask, displayed_qty).into()],
            curves: None,
        });
        sim.submit(SubmitOrderRequest {
            timestamp: t,
            internal_order_id: InternalOrderId::from("buy"),
            actor_id: ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from(inst),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: ask,
            quantity: 10.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
        sim.advance_to(t);
        let events = sim.poll_order_events();
        let fills: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                OrderEvent::Filled {
                    price, fee_quote, ..
                } => Some((*price, *fee_quote)),
                _ => None,
            })
            .collect();
        let [fill] = fills[..] else {
            panic!("{events:?}");
        };
        fill
    };

    // (a) 18-decimal market whose displayed quantities happen to fit in 6
    // decimals must NOT apply 6-decimal whole-unit rounding.
    let ask_18 = 0.990_546_345_678_912_3;
    let (price_18, fee_18) = run_buy(
        "PENDLELOB.1.PT_STRCX_28JAN2027_9BF15C",
        18,
        ask_18,
        100.123_456,
    );
    assert_eq!(price_18, ask_18);
    assert!(
        ((fee_18 * 1e6) - (fee_18 * 1e6).floor()).abs() > 1e-3,
        "18-decimal fee must not be floored to 6-decimal units: {fee_18}"
    );

    // (b) 6-decimal market whose displayed quantities are whole integers MUST
    // still settle price and fee in whole 1e-6 token units.
    let ask_6 = 0.968_653_468_776_940_1;
    let (price_6, fee_6) = run_buy("PENDLELOB.1.PT_USD3_28JAN2027_88C5D8", 6, ask_6, 1_000.0);
    // Maker sells 10 PT at ask_6 -> maker proceeds floor(9.686534687769401 * 1e6) = 9_686_534.
    assert!(
        (price_6 * 10.0 * 1e6 - 9_686_534.0).abs() < 1e-4,
        "{price_6}"
    );
    assert!(
        ((fee_6 * 1e6) - (fee_6 * 1e6).round()).abs() < 1e-6,
        "6-decimal fee must settle in whole 1e-6 units: {fee_6}"
    );
}

#[test]
fn pendle_lob_cached_snapshot_does_not_replenish_consumed_liquidity() {
    let inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let mut sim = OrderBookExchangeSimulator::new(
        inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    let t0 = 1_797_428_029_942_380_504;
    let t_cached = 1_797_428_124_904_301_400; // ~95 s later, same cached price
    let t_refreshed = 1_797_428_170_942_380_504; // ~141 s later, refreshed clock
    let bid_cached = 0.994_670_457_507_056_8;
    let bid_refreshed = 0.994_670_866_434_497;
    let ask_cached = 0.994_734_227_537_310_7;
    let ask_refreshed = 0.994_734_632;

    let image = |timestamp, bid, ask| BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp,
        bids: vec![monte_core::BookLevel::new(bid, 4_641.410_221).into()],
        asks: vec![monte_core::BookLevel::new(ask, 500.0).into()],
        curves: None,
    };

    sim.on_book_snapshot(&image(t0, bid_cached, ask_cached));
    sim.submit(SubmitOrderRequest {
        timestamp: t0 + 1,
        internal_order_id: InternalOrderId::from("first"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: bid_cached,
        quantity: 4_641.410_221,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t0 + 1);
    let first = sim.poll_order_events();
    assert!(
        first
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { quantity, .. } if (*quantity - 4_641.410_221).abs() < 1e-7)),
        "{first:?}"
    );

    // Repeating the identical cached image ~95 s later must not shift the bucket
    // or replenish the already-consumed bid.
    sim.on_book_snapshot(&image(t_cached, bid_cached, ask_cached));
    sim.submit(SubmitOrderRequest {
        timestamp: t_cached + 1,
        internal_order_id: InternalOrderId::from("again-cached"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: bid_cached,
        quantity: 4_641.410_221,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t_cached + 1);
    let second = sim.poll_order_events();
    assert!(
        !second
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "cached snapshot must not replenish consumed bid: {second:?}"
    );

    // Once Pendle refreshes its pricing clock ~141 s later, the refreshed bid
    // remains in the same APY bucket (7100) and still carries over consumed qty.
    sim.on_book_snapshot(&image(t_refreshed, bid_refreshed, ask_refreshed));
    sim.submit(SubmitOrderRequest {
        timestamp: t_refreshed + 1,
        internal_order_id: InternalOrderId::from("again-refreshed"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: bid_cached,
        quantity: 4_641.410_221,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t_refreshed + 1);
    let third = sim.poll_order_events();
    assert!(
        !third.iter().any(|e| matches!(e, OrderEvent::Filled { .. })),
        "clock-refreshed snapshot must not replenish consumed bid: {third:?}"
    );
}

#[test]
fn pendle_lob_post_only_same_bucket_does_not_fill_on_unchanged_ask() {
    let inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let mut sim = OrderBookExchangeSimulator::new(
        inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    let t = 1_797_428_029_942_380_504;
    let bid = 0.994_670_457_507_056_8;
    let ask = 0.994_734_227_537_310_7;
    let image = |timestamp, ask_px| BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp,
        bids: vec![monte_core::BookLevel::new(bid, 4_641.410_221).into()],
        asks: vec![monte_core::BookLevel::new(ask_px, 500.0).into()],
        curves: None,
    };

    sim.on_book_snapshot(&image(t, ask));
    let quote_price = ask - 1e-9;
    sim.submit(SubmitOrderRequest {
        timestamp: t + 1,
        internal_order_id: InternalOrderId::from("po-buy"),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(inst),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: quote_price,
        quantity: 1.0,
        post_only: true,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t + 1);
    let accepted = sim.poll_order_events();
    assert!(
        accepted
            .iter()
            .any(|e| matches!(e, OrderEvent::Accepted { .. }))
            && !accepted
                .iter()
                .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "{accepted:?}"
    );

    // Repeating the identical snapshot 1 s later must not passively fill a
    // resting bid strictly below the unchanged ask, even in the same APY bucket.
    sim.on_book_snapshot(&image(t + 1_000_000_000, ask));
    let unchanged = sim.poll_order_events();
    assert!(
        !unchanged
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "unchanged ask strictly above bid must not fill: {unchanged:?}"
    );

    // A maker crossing our bid waits for a taker, as we do. Pendle never
    // matches two resting orders.
    sim.on_book_snapshot(&image(t + 2_000_000_000, quote_price - 1e-9));
    let crossed = sim.poll_order_events();
    assert!(crossed.is_empty(), "{crossed:?}");
    sim.on_trade_update(
        &InstrumentId::from(inst),
        &TradeUpdate::new(t + 3_000_000_000, Side::Sell, quote_price - 1e-7, 1.0),
    );
    let printed = sim.poll_order_events();
    assert!(
        printed.iter().any(|e| matches!(
            e,
            OrderEvent::Filled {
                price,
                quantity,
                ..
            } if (0.0..1e-6).contains(&(*price - quote_price)) && (*quantity - 1.0).abs() < 1e-9
        )),
        "a sell printed below the resting bid should fill it: {printed:?}"
    );
}

#[test]
fn pendle_lob_invalidates_at_maturity_without_new_snapshot() {
    let inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let expiry = 1_799_884_800_000_000_000;
    let t = expiry - 1_000_000_000;
    let bid = 0.994_670_457_507_056_8;
    let ask = 0.999_999_999;

    // 1. IOC submitted at expiry with no new snapshot expires unfilled.
    let mut sim = OrderBookExchangeSimulator::new(
        inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(bid, 4_641.410_221).into()],
        asks: vec![monte_core::BookLevel::new(ask, 500.0).into()],
        curves: None,
    });
    sim.submit(SubmitOrderRequest {
        timestamp: expiry,
        internal_order_id: InternalOrderId::from("expired-ioc"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(inst),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: ask,
        quantity: 1.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(expiry);
    let events = sim.poll_order_events();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "IOC at maturity must not fill against pre-expiry snapshot: {events:?}"
    );

    // 2. Pending replace activating at expiry with no new snapshot must not fill.
    let mut rep_sim = OrderBookExchangeSimulator::new(
        inst,
        OrderBookExchangeSimulatorConfig::new(500, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    rep_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(bid, 4_641.410_221).into()],
        asks: vec![monte_core::BookLevel::new(ask, 500.0).into()],
        curves: None,
    });
    let parent_id = InternalOrderId::from("parent-bid");
    rep_sim
        .submit(SubmitOrderRequest {
            timestamp: t + 1,
            internal_order_id: parent_id.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(inst),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: bid,
            quantity: 1.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    rep_sim.advance_to(t + 600_000_000);
    let _ = rep_sim.poll_order_events();
    // Submit crossing replace 100 ms before expiry with 500 ms latency -> activates at expiry + 400 ms.
    rep_sim
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: expiry - 100_000_000,
                internal_order_id: parent_id,
                venue_order_id: None,
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from(inst),
                side: Side::Buy,
            },
            submit: SubmitOrderRequest {
                timestamp: expiry - 100_000_000,
                internal_order_id: InternalOrderId::from("child-crossing"),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from(inst),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: ask,
                quantity: 1.0,
                post_only: false,
                reference_price: None,
            },
        })
        .unwrap();
    rep_sim.advance_to(expiry + 500_000_000);
    let rep_events = rep_sim.poll_order_events();
    assert!(
        !rep_events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "replace activating past maturity must not fill: {rep_events:?}"
    );
}

#[test]
fn pendle_lob_extreme_near_expiry_prices_preserve_monotonic_order_and_never_invert_trade_through() {
    let pt_inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let yt_inst = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    let expiry: Timestamp = 1_799_884_800_000_000_000;
    let one_day_ns: Timestamp = 86_400 * 1_000_000_000;
    let t = expiry - one_day_ns;

    // 1. PT: deep OTM bid at 0.14 (expm1(ln_rate) overflows f64 at T = 1 day)
    // must NOT be traded through when the market trades at 0.99.
    let mut pt_sim = OrderBookExchangeSimulator::new(
        pt_inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    pt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(0.985, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(0.995, 100.0).into()],
        curves: None,
    });
    pt_sim
        .submit(SubmitOrderRequest {
            timestamp: t + 1,
            internal_order_id: InternalOrderId::from("deep-pt-bid"),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(pt_inst),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 0.14,
            quantity: 10.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    pt_sim
        .submit(SubmitOrderRequest {
            timestamp: t + 2,
            internal_order_id: InternalOrderId::from("above-par-ask"),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(pt_inst),
            side: Side::Sell,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 1.05,
            quantity: 10.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    pt_sim.advance_to(t + 2);
    let _ = pt_sim.poll_order_events();
    pt_sim.on_trade_update(
        &InstrumentId::from(pt_inst),
        &TradeUpdate::new(t + 3, Side::Sell, 0.99, 50.0),
    );
    pt_sim.on_trade_update(
        &InstrumentId::from(pt_inst),
        &TradeUpdate::new(t + 4, Side::Buy, 0.99, 50.0),
    );
    let pt_events = pt_sim.poll_order_events();
    assert!(
        !pt_events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "deep PT bid or above-par ask must not falsely trade through: {pt_events:?}"
    );

    // 2. YT: deep OTM ask at 0.86 (expm1 overflows f64 at T = 1 day) must NOT
    // be traded through when the market trades at 0.01.
    let mut yt_sim = OrderBookExchangeSimulator::new(
        yt_inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 20.0).unwrap()),
    );
    yt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(yt_inst),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(0.005, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(0.015, 100.0).into()],
        curves: None,
    });
    yt_sim
        .submit(SubmitOrderRequest {
            timestamp: t + 1,
            internal_order_id: InternalOrderId::from("deep-yt-ask"),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(yt_inst),
            side: Side::Sell,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 0.86,
            quantity: 10.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    yt_sim.advance_to(t + 1);
    let _ = yt_sim.poll_order_events();
    yt_sim.on_trade_update(
        &InstrumentId::from(yt_inst),
        &TradeUpdate::new(t + 2, Side::Buy, 0.01, 50.0),
    );
    let yt_events = yt_sim.poll_order_events();
    assert!(
        !yt_events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "deep YT ask at 0.86 must not falsely trade through at 0.01: {yt_events:?}"
    );
}

#[test]
fn pendle_lob_tight_spread_does_not_phantom_fill_across_clock_refresh_time_decay() {
    let pt_inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let yt_inst = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    let expiry: Timestamp = 1_799_884_800_000_000_000;
    let t0: Timestamp = 1_797_428_029_000_000_000;
    let t1: Timestamp = t0 + 141 * 1_000_000_000;
    let ratio = (expiry - t1) as f64 / (expiry - t0) as f64;

    // Tight 1.2e-7 spread on PT; 141 s of time decay shifts both prices up by ~3e-7
    // so refreshed bid_t1 > original ask_t0 while remaining strictly below ask_t1.
    let bid_t0 = 0.994_734_100_0;
    let ask_t0 = 0.994_734_220_0;
    let bid_t1 = libm::exp(libm::log(bid_t0) * ratio);
    let ask_t1 = libm::exp(libm::log(ask_t0) * ratio);
    assert!(bid_t1 > ask_t0 && bid_t1 < ask_t1);

    let mut pt_sim = OrderBookExchangeSimulator::new(
        pt_inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    pt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t0,
        bids: vec![monte_core::BookLevel::new(bid_t0, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(ask_t0, 100.0).into()],
        curves: None,
    });
    pt_sim
        .submit(SubmitOrderRequest {
            timestamp: t0 + 1,
            internal_order_id: InternalOrderId::from("tight-pt-sell"),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(pt_inst),
            side: Side::Sell,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: ask_t0,
            quantity: 10.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    pt_sim.advance_to(t0 + 1);
    let _ = pt_sim.poll_order_events();

    // Pure clock refresh with unchanged maker APYs must NOT fill our resting PT sell.
    pt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(pt_inst),
        timestamp: t1,
        bids: vec![monte_core::BookLevel::new(bid_t1, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(ask_t1, 100.0).into()],
        curves: None,
    });
    let refreshed = pt_sim.poll_order_events();
    assert!(
        !refreshed
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "pure time decay across clock refresh must not phantom-fill resting PT sell: {refreshed:?}"
    );

    // Mirror on YT: resting YT buy at yt_bid_t0 must NOT fill when yt_ask drifts
    // downward on clock refresh while staying strictly above yt_bid_t1.
    let yt_bid_t0 = 1.0 - ask_t0;
    let yt_ask_t0 = 1.0 - bid_t0;
    let yt_bid_t1 = 1.0 - ask_t1;
    let yt_ask_t1 = 1.0 - bid_t1;
    assert!(yt_ask_t1 < yt_bid_t0 && yt_ask_t1 > yt_bid_t1);

    let mut yt_sim = OrderBookExchangeSimulator::new(
        yt_inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 20.0).unwrap()),
    );
    yt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(yt_inst),
        timestamp: t0,
        bids: vec![monte_core::BookLevel::new(yt_bid_t0, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(yt_ask_t0, 100.0).into()],
        curves: None,
    });
    yt_sim
        .submit(SubmitOrderRequest {
            timestamp: t0 + 1,
            internal_order_id: InternalOrderId::from("tight-yt-buy"),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(yt_inst),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: yt_bid_t0,
            quantity: 10.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    yt_sim.advance_to(t0 + 1);
    let _ = yt_sim.poll_order_events();
    yt_sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(yt_inst),
        timestamp: t1,
        bids: vec![monte_core::BookLevel::new(yt_bid_t1, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(yt_ask_t1, 100.0).into()],
        curves: None,
    });
    let yt_refreshed = yt_sim.poll_order_events();
    assert!(
        !yt_refreshed
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "pure time decay across clock refresh must not phantom-fill resting YT buy: {yt_refreshed:?}"
    );
}

#[test]
fn pendle_lob_cached_bid_retains_consumed_depth_when_large_opposite_side_changes() {
    let inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let mut sim = OrderBookExchangeSimulator::new(
        inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    let t0 = 1_797_428_029_942_380_504;
    let t_cached = 1_797_428_124_904_301_400; // ~95 s later, cached clock
    let bid = 0.994_670_457_507_056_8;

    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t0,
        bids: vec![monte_core::BookLevel::new(bid, 4_641.410_221).into()],
        asks: vec![monte_core::BookLevel::new(0.994_734_227_537_310_7, 10_000.0).into()],
        curves: None,
    });
    sim.submit(SubmitOrderRequest {
        timestamp: t0 + 1,
        internal_order_id: InternalOrderId::from("sell-1"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: bid,
        quantity: 4_641.410_221,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t0 + 1);
    assert!(
        sim.poll_order_events()
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. }))
    );

    // Opposite side replaces its 10,000 PT ask (> 50% of book quantity), while
    // the already-consumed bid stays bit-identical at t + 95 s.
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t_cached,
        bids: vec![monte_core::BookLevel::new(bid, 4_641.410_221).into()],
        asks: vec![monte_core::BookLevel::new(0.994_900_0, 10_000.0).into()],
        curves: None,
    });
    sim.submit(SubmitOrderRequest {
        timestamp: t_cached + 1,
        internal_order_id: InternalOrderId::from("sell-2"),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: InstrumentId::from(inst),
        side: Side::Sell,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price: bid,
        quantity: 4_641.410_221,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t_cached + 1);
    let second = sim.poll_order_events();
    assert!(
        !second
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "unchanged cached bid must not double-fill when opposite side moves: {second:?}"
    );
}

#[test]
fn pendle_lob_same_bucket_orders_fill_better_exact_price_first() {
    let inst = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    let mut sim = OrderBookExchangeSimulator::new(
        inst,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    let t = 1_797_428_124_904_301_372;
    let worse_bid = 0.994_669_792_428_207_7;
    let better_bid = 0.994_670_457_507_056_8;
    sim.on_book_snapshot(&BookSnapshot {
        instrument: InstrumentId::from(inst),
        timestamp: t,
        bids: vec![monte_core::BookLevel::new(0.994_600_0, 100.0).into()],
        asks: vec![monte_core::BookLevel::new(0.994_734_227_537_310_7, 500.0).into()],
        curves: None,
    });

    // Submit worse bid FIRST, better bid SECOND (both map to APY bucket 7101).
    let worse_id = InternalOrderId::from("buy-worse");
    let better_id = InternalOrderId::from("buy-better");
    sim.submit(SubmitOrderRequest {
        timestamp: t + 1,
        internal_order_id: worse_id,
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(inst),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: worse_bid,
        quantity: 50.0,
        post_only: true,
        reference_price: None,
    })
    .unwrap();
    sim.submit(SubmitOrderRequest {
        timestamp: t + 2,
        internal_order_id: better_id.clone(),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: InstrumentId::from(inst),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: better_bid,
        quantity: 50.0,
        post_only: true,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(t + 2);
    let _ = sim.poll_order_events();

    // Only 50 PT are sold through both orders: better_bid must fill first.
    sim.on_trade_update(
        &InstrumentId::from(inst),
        &TradeUpdate::new(t + 1_000_000_000, Side::Sell, 0.994_669_0, 50.0),
    );
    let fills: Vec<_> = sim
        .poll_order_events()
        .into_iter()
        .filter(|e| matches!(e, OrderEvent::Filled { .. }))
        .collect();
    assert!(
        matches!(
            fills.as_slice(),
            [OrderEvent::Filled {
                internal_order_id,
                price,
                quantity,
                ..
            }] if *internal_order_id == better_id
                && (*price - better_bid).abs() < 1e-8
                && (*quantity - 50.0).abs() < 1e-9
        ),
        "higher exact price within same APY bucket must fill first: {fills:?}"
    );
}

const PENDLE_YT: &str = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
const PENDLE_EXPIRY: u64 = 1_799_884_800;
const SEC: u64 = 1_000_000_000;

/// The price of a `YT` at `apy`, `at` seconds.
fn pendle_yt_price(apy: f64, at: u64) -> f64 {
    let years = (PENDLE_EXPIRY - at) as f64 / (365.0 * 86_400.0);
    1.0 - libm::pow(1.0 + apy, -years)
}

/// A level of a market with 6 decimals, as Pendle shows it: `quantity` priced
/// at `clock`, its proceeds rounded to a whole unit.
fn pendle_yt_level(apy: f64, clock: u64, quantity: f64) -> monte_feed::FeedBookLevel {
    let pt = ((1.0 - pendle_yt_price(apy, clock)) * quantity * 1e6).round() / 1e6;
    monte_core::BookLevel::new(1.0 - pt / quantity, quantity).into()
}

fn pendle_simulator(instrument: &str) -> OrderBookExchangeSimulator {
    let config = OrderBookExchangeSimulatorConfig::new(0, 0)
        .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap());
    OrderBookExchangeSimulator::new(instrument, config)
}

fn pendle_image(
    sim: &mut OrderBookExchangeSimulator,
    received: u64,
    bids: Vec<monte_feed::FeedBookLevel>,
    asks: Vec<monte_feed::FeedBookLevel>,
) {
    sim.on_book_snapshot(&BookSnapshot {
        instrument: sim.instrument().clone(),
        timestamp: received * SEC,
        bids,
        asks,
        curves: None,
    });
}

fn pendle_rest(sim: &mut OrderBookExchangeSimulator, at: u64, side: Side, price: f64) {
    sim.submit(SubmitOrderRequest {
        timestamp: at * SEC,
        internal_order_id: InternalOrderId::from("ours"),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: sim.instrument().clone(),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: 1_000.0,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(at * SEC);
    let _ = sim.poll_order_events();
}

/// The price and quantity of our fills from a print of block time `block`.
fn pendle_print(
    sim: &mut OrderBookExchangeSimulator,
    (block, received): (u64, u64),
    side: Side,
    price: f64,
    quantity: f64,
) -> Vec<(f64, f64)> {
    let print = TradeUpdate::new(received * SEC, side, price, quantity);
    let mut print = MarketDataUpdate::trade_update(sim.instrument().clone(), print);
    print.header.venue_timestamp_ns = Some(block * SEC);
    sim.on_market_data_update(&print);
    let fills = sim
        .poll_order_events()
        .into_iter()
        .filter_map(|event| match event {
            OrderEvent::Filled {
                price, quantity, ..
            } => Some((price, quantity)),
            _ => None,
        });
    fills.collect()
}

/// With 6 decimals, small levels are rounded by more than a refresh moves
/// them, so each refreshed image seemed to repeat the last one. The clock then
/// stayed at the first image, and our order got a rate from long ago.
#[test]
fn pendle_lob_small_levels_do_not_hold_the_clock_across_refreshes() {
    let mut sim = pendle_simulator(PENDLE_YT);
    let start = PENDLE_EXPIRY - 86_400;
    let mut clock = start;
    for refresh in 0..8 {
        clock = start + refresh * 180;
        // Each level is one refresh of drift, 0.2 %, below the one before.
        let apy = |i: i32| 0.07 * libm::pow(0.998, f64::from(i));
        let bids = (0..12)
            .map(|i| pendle_yt_level(apy(i), clock, 30.123_457 + f64::from(i) * 7.3))
            .collect();
        pendle_image(
            &mut sim,
            clock + 3,
            bids,
            vec![pendle_yt_level(0.09, clock, 5_000.0)],
        );
    }
    let bid = pendle_yt_price(0.071, clock);
    pendle_rest(&mut sim, clock + 4, Side::Buy, bid);
    let block = clock + 60;
    let expected = pendle_yt_price(0.071, block);
    let fills = pendle_print(&mut sim, (block, block + 1), Side::Sell, expected, 1_000.0);
    assert_eq!(fills.len(), 1, "{fills:?}");
    // One token unit of settlement on 1000 YT, and at most one refresh.
    let slack = 1e-9 + expected * 200.0 / (PENDLE_EXPIRY - block) as f64;
    assert!(
        (fills[0].0 - expected).abs() <= slack,
        "{fills:?} {expected}"
    );
}

/// The price of a tiny level is rounded so much that any print fitted it. A
/// taker who bought from a hidden, cheaper maker then filled our ask.
#[test]
fn pendle_lob_a_tiny_level_does_not_claim_a_larger_print() {
    let mut sim = pendle_simulator(PENDLE_YT);
    let clock = PENDLE_EXPIRY - 20 * 86_400;
    let asks = vec![
        pendle_yt_level(0.0730, clock, 0.02),
        pendle_yt_level(0.0750, clock, 5_000.123_456),
    ];
    pendle_image(
        &mut sim,
        clock + 3,
        vec![pendle_yt_level(0.06, clock, 5_000.0)],
        asks,
    );
    pendle_rest(
        &mut sim,
        clock + 4,
        Side::Sell,
        pendle_yt_price(0.0710, clock),
    );
    let block = clock + 10;
    let hidden = pendle_yt_price(0.0702, block);
    let fills = pendle_print(&mut sim, (block, block + 2), Side::Buy, hidden, 186.08);
    assert_eq!(fills, [], "our ask is worse than the print");
    let reached = pendle_yt_price(0.0711, block);
    let fills = pendle_print(&mut sim, (block, block + 3), Side::Buy, reached, 186.08);
    assert_eq!(fills.len(), 1, "{fills:?}");
}

/// The block of a print can be older than the image we priced our order on.
/// A `YT` bid or a `PT` ask then filled past its limit, which stopped the
/// backtest in the last hours before maturity.
#[test]
fn pendle_lob_an_older_block_does_not_fill_past_the_limit_of_an_improving_order() {
    let clock = PENDLE_EXPIRY - 3_600;
    let block = clock - 3;
    let bid = pendle_yt_price(0.08, clock);
    // A print at our rate, then one that trades through it.
    for apy in [0.08, 0.075] {
        let print = pendle_yt_price(apy, block);
        let levels = |apy| vec![pendle_yt_level(apy, clock, 50_000.0)];

        let mut yt = pendle_simulator(PENDLE_YT);
        pendle_image(&mut yt, clock, levels(0.07), levels(0.09));
        pendle_rest(&mut yt, clock, Side::Buy, bid);
        let fills = pendle_print(&mut yt, (block, clock + 1), Side::Sell, print, 1_000.0);
        assert_eq!(fills.len(), 1, "{apy} {fills:?}");
        // At most a token unit of settlement past the limit.
        assert!(fills[0].0 <= bid + 1.000_001e-9, "{apy} {fills:?} {bid}");

        // The same orders on PT, whose price is what is left of 1.
        let pt_levels = |apy| {
            let mut levels = levels(apy);
            levels[0].price = 1.0 - levels[0].price;
            levels
        };
        let mut pt = pendle_simulator(&PENDLE_YT.replace("YT_", "PT_"));
        pendle_image(&mut pt, clock, pt_levels(0.09), pt_levels(0.07));
        pendle_rest(&mut pt, clock, Side::Sell, 1.0 - bid);
        let fills = pendle_print(&mut pt, (block, clock + 1), Side::Buy, 1.0 - print, 1_000.0);
        assert_eq!(fills.len(), 1, "{apy} {fills:?}");
        assert!(
            fills[0].0 >= 1.0 - bid - 1.000_001e-9,
            "{apy} {fills:?} {bid}"
        );
    }
}

fn explicit_latencies(
    alo_ms: u64,
    non_alo_ms: u64,
    cancel_ms: u64,
) -> OrderBookExchangeSimulatorConfig {
    OrderBookExchangeSimulatorConfig::with_latency_model(LatencyModel::ConstantReceive {
        request: RequestLatency {
            alo_submit_ms: alo_ms,
            non_alo_submit_ms: non_alo_ms,
            cancel_ms,
        },
        fill_delta_vs_md_ms: 0,
    })
}

#[test]
fn request_totals_distinguish_alo_non_alo_and_cancel_on_both_clocks() {
    let instrument = "QFEX.AAPLUSDP";
    let config = explicit_latencies(5, 505, 3);
    for config in [config, config.on_venue_time(0)] {
        let mut sim = OrderBookExchangeSimulator::new(instrument, config);
        sim.on_book_snapshot(&BookSnapshot::new(
            0,
            instrument,
            vec![FeedBookLevel::aggregate(99.0, 1.0)],
            vec![FeedBookLevel::aggregate(101.0, 1.0)],
        ));
        for (id, post_only) in [("regular", false), ("alo", true)] {
            sim.submit(SubmitOrderRequest {
                timestamp: MS,
                post_only,
                ..submit_request(id, instrument, Side::Buy)
            })
            .unwrap();
        }
        sim.advance_to(6 * MS);
        assert!(matches!(sim.poll_order_events().as_slice(),
            [OrderEvent::Accepted { internal_order_id, timestamp, .. }]
                if *internal_order_id == InternalOrderId::from("alo") && *timestamp == 6 * MS));
        let cancel = sim
            .cancel_generic(7 * MS, GenericCancel::new("alo", None))
            .unwrap();
        assert_eq!(cancel.visible_timestamp, 10 * MS);
        sim.advance_to(505 * MS);
        assert_eq!(sim.poll_order_events(), vec![canceled("alo", 10 * MS)]);
        sim.advance_to(506 * MS);
        assert!(sim.live_order(&InternalOrderId::from("regular")).is_some());
    }
}

#[test]
fn a_faster_alo_modify_waits_for_its_non_alo_parent() {
    let instrument = "HYPERLIQUID.MONUSDCP";
    let config = explicit_latencies(1, 5, 2);
    let mut sim = OrderBookExchangeSimulator::new(instrument, config);
    sim.on_book_snapshot(&BookSnapshot::new(
        0,
        instrument,
        vec![FeedBookLevel::aggregate(99.0, 1.0)],
        vec![FeedBookLevel::aggregate(101.0, 1.0)],
    ));
    sim.submit_order(0, GenericOrder::new("one", Side::Buy, 99.0, 10.0))
        .unwrap();
    sim.advance_to(5 * MS);
    sim.poll_order_events();
    let mut first = replace_on(instrument, 10 * MS, "one", "two", 99.5);
    first.submit.post_only = false;
    sim.replace(first).unwrap();
    sim.replace(replace_on(instrument, 11 * MS, "two", "three", 99.4))
        .unwrap();
    sim.advance_to(14 * MS);
    assert!(sim.poll_order_events().is_empty());
    sim.advance_to(15 * MS);
    assert!(sim.live_order(&InternalOrderId::from("three")).is_some());
}

#[test]
fn modify_uses_the_slower_of_submit_and_cancel() {
    let simulator =
        OrderBookExchangeSimulator::new("BYBIT.BTCUSDTP", explicit_latencies(3, 50, 10));
    assert_eq!(simulator.modify_arrival(0, true), 10 * MS);
    assert_eq!(simulator.modify_arrival(0, false), 50 * MS);
}

#[test]
fn request_totals_validate_lookahead() {
    for (alo, non_alo, field) in [(3, 4, "alo_submit_ms"), (4, 3, "non_alo_submit_ms")] {
        let config = explicit_latencies(alo, non_alo, 4).with_fill_delta_vs_md_ms(-4);
        assert!(config.validate().unwrap_err().to_string().contains(field));
    }
}

#[test]
fn lighter_unreported_rejection_routes_cancel_and_replace_on_original_key() {
    const MS: Timestamp = 1_000_000;
    const INSTRUMENT: &str = "LIGHTER.BTCUSDCP";
    for (split_maker_taker, advance_before_poll) in [(false, false), (true, false), (true, true)] {
        let mut simulator = OrderBookExchangeSimulator::new(
            INSTRUMENT,
            OrderBookExchangeSimulatorConfig {
                split_maker_taker,
                ..explicit_latencies(5, 145, 6)
            },
        );
        simulator.on_book_snapshot(&BookSnapshot {
            instrument: INSTRUMENT.into(),
            timestamp: 0,
            bids: vec![],
            asks: vec![monte_core::BookLevel::new(100.0, 10.0).into()],
            curves: None,
        });
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 0,
                post_only: true,
                ..submit_request("parent", INSTRUMENT, Side::Buy)
            })
            .unwrap();
        simulator.advance_to(5 * MS);
        assert!(simulator.poll_events_until(3 * MS).is_empty());

        // The venue rejected the crossing bid at 5 ms. The strategy has only
        // reached 3 ms and sent a taker request due at 147 ms.
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 2 * MS,
                ..submit_request("taker", INSTRUMENT, Side::Buy)
            })
            .unwrap();
        let parent = GenericCancel::new("parent", None);
        let replace = GenericReplace::new(
            parent.clone(),
            GenericOrder::new("child", Side::Buy, 99.0, 1.0),
        );
        let expected = if split_maker_taker { 9 } else { 147 } * MS;
        let cancel = simulator.cancel_generic(3 * MS, parent.clone()).unwrap();
        assert_eq!(cancel.visible_timestamp, expected);
        if split_maker_taker {
            assert!(
                simulator
                    .replace_generic(3 * MS, replace.clone(), false)
                    .is_err()
            );
        }
        let modify = simulator.replace_generic(3 * MS, replace, true).unwrap();
        assert_eq!(modify.visible_timestamp, expected);
        // The venue may already have rejected the cancel when the strategy
        // receives the original rejection. Both polling orders must agree.
        if advance_before_poll {
            simulator.advance_to(expected);
        }
        assert!(matches!(
            simulator.poll_events_until(5 * MS).as_slice(),
            [OrderEvent::Rejected { .. }]
        ));
        // Once delivered, the same parent is rejected locally.
        simulator.cancel_generic(6 * MS, parent).unwrap();
        assert!(matches!(
            simulator.poll_events_until(6 * MS).as_slice(),
            [OrderEvent::CancelRejected { timestamp, .. }] if *timestamp == 6 * MS
        ));
        if !advance_before_poll {
            simulator.advance_to(expected - 1);
            assert!(simulator.poll_events().is_empty());
            simulator.advance_to(expected);
        }
        let events = simulator.poll_events();
        assert!(
            matches!(
                events.as_slice(),
                [
                    ..,
                    OrderEvent::CancelRejected { timestamp, .. },
                    OrderEvent::Rejected { internal_order_id, timestamp: modified, .. },
                ] if *timestamp == expected && *modified == expected
                    && internal_order_id.as_str() == "child"
            ),
            "{events:?}"
        );
    }
}

#[test]
fn lighter_duplicate_taker_submit_preserves_live_maker_route() {
    check_lighter_duplicate_route(false);
}

#[test]
fn lighter_maker_arriving_before_an_earlier_duplicate_taker_uses_maker_key() {
    check_lighter_duplicate_route(true);
}

fn check_lighter_duplicate_route(taker_sent_first: bool) {
    const MS: Timestamp = 1_000_000;
    let instrument = "LIGHTER.BTCUSDCP";
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig {
            split_maker_taker: true,
            ..explicit_latencies(5, 145, 6)
        },
    );
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        instrument,
        vec![FeedBookLevel::aggregate(99.0, 1.0)],
        vec![FeedBookLevel::aggregate(101.0, 1.0)],
    ));
    let taker = GenericOrder::new("maker", Side::Buy, 100.0, 1.0);
    if taker_sent_first {
        simulator.submit_generic(0, taker.clone()).unwrap();
    }
    simulator
        .submit(SubmitOrderRequest {
            timestamp: MS,
            post_only: true,
            ..submit_request("maker", instrument, Side::Buy)
        })
        .unwrap();
    simulator.advance_to(6 * MS);
    if !taker_sent_first {
        simulator.submit_generic(6 * MS, taker).unwrap();
    }
    simulator.advance_to(151 * MS);
    assert!(matches!(
        simulator.poll_events().as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Rejected { reason, .. }]
            if *reason == RejectReason::DuplicateSimulatedOrder.execution_reason()
    ));

    // The taker key is busy until 297 ms. The maker can still cancel at 159 ms.
    simulator
        .submit_generic(152 * MS, GenericOrder::new("next", Side::Buy, 100.0, 1.0))
        .unwrap();
    let cancel = simulator
        .cancel_generic(153 * MS, GenericCancel::new("maker", None))
        .unwrap();
    assert_eq!(cancel.visible_timestamp, 159 * MS);
    simulator.advance_to(159 * MS);
    assert!(matches!(
        simulator.poll_events().as_slice(),
        [OrderEvent::CancelAccepted { .. }]
    ));
}

#[test]
fn lighter_polling_unknown_cancel_does_not_erase_a_later_submit() {
    const MS: Timestamp = 1_000_000;
    let mut simulator =
        OrderBookExchangeSimulator::new("LIGHTER.BTCUSDCP", explicit_latencies(5, 145, 6));
    let cancel = GenericCancel::new("later", None);
    simulator.cancel_generic(0, cancel.clone()).unwrap();
    let submit = simulator
        .submit_generic(MS, GenericOrder::new("later", Side::Buy, 100.0, 1.0))
        .unwrap();
    assert!(matches!(
        simulator.poll_events_until(MS).as_slice(),
        [OrderEvent::CancelRejected { .. }]
    ));
    let queued = simulator.cancel_generic(2 * MS, cancel).unwrap();
    assert_eq!(queued.visible_timestamp, submit.visible_timestamp);
    simulator.advance_to(submit.visible_timestamp);
    assert!(matches!(
        simulator.poll_events().as_slice(),
        [
            OrderEvent::Accepted { .. },
            OrderEvent::CancelAccepted { .. }
        ]
    ));
}

#[test]
fn lighter_split_keys_keep_taker_route_until_delayed_fill_is_delivered() {
    const MS: Timestamp = 1_000_000;
    let instrument = "LIGHTER.BTCUSDCP";
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig {
            split_maker_taker: true,
            ..explicit_latencies(5, 145, 6).with_fill_delta_vs_md_ms(10)
        },
    );
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        instrument,
        vec![FeedBookLevel::aggregate(99.0, 1.0)],
        vec![FeedBookLevel::aggregate(100.0, 1.0)],
    ));
    simulator
        .submit_generic(0, GenericOrder::new("filled", Side::Buy, 100.0, 1.0))
        .unwrap();
    simulator.advance_to(145 * MS);
    assert!(matches!(
        simulator.poll_events().as_slice(),
        [OrderEvent::Accepted { .. }]
    ));

    let earlier = simulator
        .submit_generic(146 * MS, GenericOrder::new("next", Side::Buy, 99.0, 1.0))
        .unwrap();
    let cancel = GenericCancel::new("filled", None);
    let queued = simulator.cancel_generic(147 * MS, cancel.clone()).unwrap();
    assert_eq!(queued.visible_timestamp, earlier.visible_timestamp);
    simulator.advance_to(155 * MS);
    assert!(matches!(
        simulator.poll_events().as_slice(),
        [OrderEvent::Filled { .. }]
    ));

    // Neither a delivered fill nor an unpolled local rejection establishes a route.
    for at in [156, 157] {
        simulator.cancel_generic(at * MS, cancel.clone()).unwrap();
    }
    assert_eq!(simulator.poll_events().len(), 2);
}

#[test]
fn lighter_cancel_waits_behind_a_slower_ioc_on_the_same_key() {
    check_lighter_cancel_timing(false);
}

#[test]
fn lighter_split_keys_cancel_passes_a_slower_ioc() {
    check_lighter_cancel_timing(true);
}

#[test]
fn lighter_split_keys_pending_taker_gtc_cancel_waits_for_placement() {
    const MS: u64 = 1_000_000;
    let instrument = InstrumentId::from("LIGHTER.BTCUSDCP");
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument.clone(),
        OrderBookExchangeSimulatorConfig {
            split_maker_taker: true,
            ..explicit_latencies(50, 190, 50)
        },
    );
    simulator.on_book_snapshot(&BookSnapshot {
        instrument: instrument.clone(),
        timestamp: 0,
        bids: vec![monte_core::BookLevel::new(99.0, 10.0).into()],
        asks: vec![monte_core::BookLevel::new(101.0, 10.0).into()],
        curves: None,
    });

    let id = InternalOrderId::from("lighter-taker-gtc");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 0,
            internal_order_id: id.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.0,
            quantity: 1.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();
    // The raw cancel time is 60 ms. It must wait for the original
    // non-post-only placement on the taker key at 190 ms.
    simulator
        .cancel_order(10 * MS, GenericCancel::new(id.clone(), None))
        .unwrap();
    simulator.advance_to(189 * MS);
    assert!(simulator.poll_order_events().is_empty());
    simulator.advance_to(190 * MS);
    assert!(matches!(
        simulator.poll_order_events().as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::CancelAccepted { internal_order_id, timestamp, .. }]
            if *internal_order_id == id && *timestamp == 190 * MS
    ));
    assert!(simulator.live_order(&id).is_none());
}

fn check_lighter_cancel_timing(split_maker_taker: bool) {
    const MS: u64 = 1_000_000;
    let instrument = InstrumentId::from("LIGHTER.BTCUSDCP");
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument.clone(),
        OrderBookExchangeSimulatorConfig {
            split_maker_taker,
            ..explicit_latencies(50, 190, 50)
        },
    );
    simulator.on_book_snapshot(&BookSnapshot {
        instrument: instrument.clone(),
        timestamp: 0,
        bids: vec![monte_core::BookLevel::new(99.0, 10.0).into()],
        asks: vec![monte_core::BookLevel::new(101.0, 10.0).into()],
        curves: None,
    });

    // Post-only submit: visible at 50 ms.
    let po = InternalOrderId::from("lighter-po-1");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 0,
            internal_order_id: po.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.0,
            quantity: 1.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    simulator.advance_to(49 * MS);
    assert!(simulator.poll_order_events().is_empty());
    simulator.advance_to(50 * MS);
    assert!(matches!(
        simulator.poll_order_events().as_slice(),
        [OrderEvent::Accepted { internal_order_id, timestamp, .. }]
            if *internal_order_id == po && *timestamp == 50 * MS
    ));

    // IOC submit at t = 100 ms: 190 ms -> 290 ms.
    let ioc = InternalOrderId::from("lighter-ioc-1");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 100 * MS,
            internal_order_id: ioc.clone(),
            actor_id: ActorId::from("Aggressor:a1"),
            instrument: instrument.clone(),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 101.0,
            quantity: 1.0,
            post_only: false,
            reference_price: None,
        })
        .unwrap();

    // Cancel sent 10 ms after the IOC (t = 110 ms): raw visibility is 160 ms,
    // but single-key FIFO holds it behind the IOC until 290 ms.
    simulator
        .cancel(CancelOrderRequest {
            timestamp: 110 * MS,
            internal_order_id: po.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            venue_order_id: None,
            side: Side::Buy,
        })
        .unwrap();

    if split_maker_taker {
        simulator.advance_to(159 * MS);
        assert!(simulator.poll_order_events().is_empty());
        simulator.advance_to(160 * MS);
        assert!(
            matches!(simulator.poll_order_events().as_slice(),[OrderEvent::CancelAccepted{internal_order_id,timestamp,..}] if *internal_order_id==po && *timestamp==160*MS)
        );
        simulator.advance_to(289 * MS);
        assert!(simulator.poll_order_events().is_empty());
        simulator.advance_to(290 * MS);
        assert!(
            matches!(simulator.poll_order_events().as_slice(),[OrderEvent::Accepted{..},OrderEvent::Filled{internal_order_id,..}] if *internal_order_id==ioc)
        );
        return;
    }
    simulator.advance_to(289 * MS);
    assert!(simulator.poll_order_events().is_empty());

    simulator.advance_to(290 * MS);
    let events = simulator.poll_order_events();
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { internal_order_id: ioc_acc, timestamp: t1, .. },
                OrderEvent::Filled { internal_order_id: ioc_fill, timestamp: t2, .. },
                OrderEvent::CancelAccepted { internal_order_id: po_cxl, timestamp: t3, .. },
            ] if *ioc_acc == ioc && *ioc_fill == ioc && *po_cxl == po
                && *t1 == 290 * MS && *t2 == 290 * MS && *t3 == 290 * MS
        ),
        "{events:?}"
    );
}

#[test]
fn a_slow_lighter_cancel_delays_the_post_only_submit_behind_it() {
    const MS: u64 = 1_000_000;
    let instrument = InstrumentId::from("LIGHTER.BTCUSDCP");
    for account_type in [
        crate::LighterAccountType::Standard,
        crate::LighterAccountType::Plus,
    ] {
        let mut simulator = OrderBookExchangeSimulator::new(
            instrument.clone(),
            explicit_latencies(50, 350, 350).with_lighter_account_type(account_type),
        );
        simulator.on_book_snapshot(&BookSnapshot {
            instrument: instrument.clone(),
            timestamp: 0,
            bids: vec![monte_core::BookLevel::new(99.0, 10.0).into()],
            asks: vec![monte_core::BookLevel::new(101.0, 10.0).into()],
            curves: None,
        });

        // Initial post-only order lands at 50 ms.
        let po1 = InternalOrderId::from("lighter-std-po-1");
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 0,
                internal_order_id: po1.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 99.0,
                quantity: 1.0,
                post_only: true,
                reference_price: None,
            })
            .unwrap();
        simulator.advance_to(50 * MS);
        assert!(matches!(
            simulator.poll_order_events().as_slice(),
            [OrderEvent::Accepted { internal_order_id, timestamp, .. }]
                if *internal_order_id == po1 && *timestamp == 50 * MS
        ));

        // Reprice at t = 100 ms: cancel (350 ms, so at 450 ms) followed by
        // post-only submit (raw 150 ms, clamped by FIFO to 450 ms after cancel).
        simulator
            .cancel(CancelOrderRequest {
                timestamp: 100 * MS,
                internal_order_id: po1.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                venue_order_id: None,
                side: Side::Buy,
            })
            .unwrap();
        let po2 = InternalOrderId::from("lighter-std-po-2");
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 100 * MS,
                internal_order_id: po2.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 98.0,
                quantity: 1.0,
                post_only: true,
                reference_price: None,
            })
            .unwrap();

        simulator.advance_to(449 * MS);
        assert!(simulator.poll_order_events().is_empty());

        simulator.advance_to(450 * MS);
        let events = simulator.poll_order_events();
        assert!(
            matches!(
                events.as_slice(),
                [
                    OrderEvent::CancelAccepted { internal_order_id: cxl, timestamp: t1, .. },
                    OrderEvent::Accepted { internal_order_id: acc, timestamp: t2, .. },
                ] if *cxl == po1 && *acc == po2 && *t1 == 450 * MS && *t2 == 450 * MS
            ),
            "{account_type:?}: {events:?}"
        );
    }
}

#[test]
fn multi_simulator_rejects_lighter_account_type_on_other_venues() {
    let error = MultiInstrumentOrderBookExchangeSimulator::new([(
        InstrumentId::from("HYPERLIQUID.BTCUSDCP"),
        OrderBookExchangeSimulatorConfig::new(50, 50)
            .with_lighter_account_type(crate::LighterAccountType::Standard),
    )])
    .err()
    .expect("non-Lighter account_type must be rejected");
    assert!(
        error.to_string().contains("account_type"),
        "unexpected error: {error}"
    );
}

#[test]
fn lighter_non_post_only_gtc_takes_the_non_alo_latency_and_gone_cancel_does_not_block_fifo() {
    const MS: u64 = 1_000_000;
    let instrument = InstrumentId::from("LIGHTER.BTCUSDCP");
    for (account_type, expected_bump_ms) in [
        (crate::LighterAccountType::Premium, 140),
        (crate::LighterAccountType::Standard, 300),
    ] {
        let mut simulator = OrderBookExchangeSimulator::new(
            instrument.clone(),
            explicit_latencies(50, 50 + expected_bump_ms, 50)
                .with_lighter_account_type(account_type),
        );
        simulator.on_book_snapshot(&BookSnapshot {
            instrument: instrument.clone(),
            timestamp: 0,
            bids: vec![monte_core::BookLevel::new(99.0, 10.0).into()],
            asks: vec![monte_core::BookLevel::new(101.0, 10.0).into()],
            curves: None,
        });

        // Canceling an unknown order must reject immediately without advancing FIFO.
        simulator
            .cancel(CancelOrderRequest {
                timestamp: 0,
                internal_order_id: InternalOrderId::from("unknown"),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                venue_order_id: None,
                side: Side::Buy,
            })
            .unwrap();
        assert!(matches!(
            simulator.poll_order_events().as_slice(),
            [OrderEvent::CancelRejected { .. }]
        ));

        // Post-only submit right after the gone-order cancel still lands at 50 ms.
        let po = InternalOrderId::from("po-after-gone");
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 0,
                internal_order_id: po.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 99.0,
                quantity: 1.0,
                post_only: true,
                reference_price: None,
            })
            .unwrap();
        simulator.advance_to(50 * MS);
        assert!(matches!(
            simulator.poll_order_events().as_slice(),
            [OrderEvent::Accepted { internal_order_id, timestamp, .. }]
                if *internal_order_id == po && *timestamp == 50 * MS
        ));

        // Non-post-only GTC at t = 100 ms takes the non-ALO latency.
        let gtc = InternalOrderId::from("non-po-gtc");
        simulator
            .submit(SubmitOrderRequest {
                timestamp: 100 * MS,
                internal_order_id: gtc.clone(),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: instrument.clone(),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 99.0,
                quantity: 1.0,
                post_only: false,
                reference_price: None,
            })
            .unwrap();
        let expected_ts = (150 + expected_bump_ms) * MS;
        simulator.advance_to(expected_ts - MS);
        assert!(simulator.poll_order_events().is_empty());
        simulator.advance_to(expected_ts);
        assert!(matches!(
            simulator.poll_order_events().as_slice(),
            [OrderEvent::Accepted { internal_order_id, timestamp, .. }]
                if *internal_order_id == gtc && *timestamp == expected_ts
        ));
    }
}

#[test]
fn non_lighter_venue_does_not_fifo_clamp_faster_cancel_behind_slower_submit() {
    const MS: u64 = 1_000_000;
    let instrument = InstrumentId::from(BYBIT);
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument.clone(),
        OrderBookExchangeSimulatorConfig::new(200, 50),
    );
    simulator.on_book_snapshot(&BookSnapshot {
        instrument: instrument.clone(),
        timestamp: 0,
        bids: vec![monte_core::BookLevel::new(99.0, 10.0).into()],
        asks: vec![monte_core::BookLevel::new(101.0, 10.0).into()],
        curves: None,
    });

    let slow_submit = InternalOrderId::from("bybit-slow");
    simulator
        .submit(SubmitOrderRequest {
            timestamp: 0,
            internal_order_id: slow_submit.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.0,
            quantity: 1.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
    simulator
        .cancel(CancelOrderRequest {
            timestamp: 10 * MS,
            internal_order_id: slow_submit.clone(),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            venue_order_id: None,
            side: Side::Buy,
        })
        .unwrap();

    // Cancel arrives at 60 ms (not clamped to 200 ms) and cancels the pending submit.
    simulator.advance_to(60 * MS);
    assert!(matches!(
        simulator.poll_order_events().as_slice(),
        [OrderEvent::CancelAccepted { internal_order_id, timestamp, .. }]
            if *internal_order_id == slow_submit && *timestamp == 60 * MS
    ));
}

#[test]
fn kraken_futures_print_survives_an_older_add_and_minute_image() {
    for image in [false, true] {
        let mut s = level_simulator("KRAKEN.BTCUSDP");
        level_changes(&mut s, MS, &[(Side::Buy, 99., 1.), (Side::Sell, 105., 3.)]);
        kraken_sell(&mut s, 4, 3, 8.);
        kraken_bid_level(&mut s, 5, 1, 0.);
        kraken_bid_level(&mut s, 6, 2, 8.);
        if image {
            s.on_book_snapshot(&BookSnapshot::new(
                7 * MS,
                s.instrument().clone(),
                vec![FeedBookLevel::aggregate(100., 8.)],
                vec![FeedBookLevel::aggregate(105., 3.)],
            ));
        }
        s.submit_order(8 * MS, GenericOrder::new("sell", Side::Sell, 100., 1.))
            .unwrap();
        s.advance_to(9 * MS);
        assert!(filled_quantities(&s.poll_events()).is_empty());
    }
}

#[test]
fn kraken_futures_delayed_through_trade_preserves_later_at_price_trade() {
    let mut s = level_simulator("KRAKEN.BTCUSDP");
    level_changes(&mut s, MS, &[(Side::Buy, 99., 2.), (Side::Sell, 105., 3.)]);
    s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 3.))
        .unwrap();
    let mut drop = MarketDataUpdate::multi_level_book_update(
        s.instrument().clone(),
        MultiLevelBookUpdate::new(
            3 * MS,
            vec![BookUpdate::new(3 * MS, Side::Buy, 99., 2., 1.)],
        ),
    );
    drop.header.venue_timestamp_ns = Some(3 * MS);
    s.on_market_data_update(&drop);
    kraken_bid_level(&mut s, 4, 4, 2.);
    kraken_bid_level(&mut s, 5, 5, 0.);
    let mut through = MarketDataUpdate::trade_update(
        s.instrument().clone(),
        TradeUpdate::new(6 * MS, Side::Sell, 99., 1.),
    );
    through.header.venue_timestamp_ns = Some(3 * MS);
    s.on_market_data_update(&through);
    kraken_sell(&mut s, 7, 5, 2.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 1.), ("bid".into(), 2.)]
    );
}

#[test]
fn kraken_futures_release_cancels_own_maker_and_spent_depth_does_not_hold() {
    let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
    config.kraken_futures = Some(KrakenFuturesRules {
        tick_size: 1.,
        price_precision: 0,
        maker_protection_millis: 20,
    });
    let mut s = OrderBookExchangeSimulator::new("KRAKEN.MONUSDP", config);
    level_changes(&mut s, MS, &[(Side::Buy, 98., 1.), (Side::Sell, 100., 2.)]);
    s.submit_order(2 * MS, GenericOrder::new("buy", Side::Buy, 100., 2.))
        .unwrap();
    s.advance_to(2 * MS);
    s.submit_order(3 * MS, GenericOrder::new("maker", Side::Sell, 99., 1.))
        .unwrap();
    s.advance_to(22 * MS);
    assert!(s.live_order(&"maker".into()).is_none());
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("buy".into(), 2.)]
    );
    s.submit_order(23 * MS, GenericOrder::new("next", Side::Buy, 100., 1.))
        .unwrap();
    s.advance_to(23 * MS);
    assert!(s.live_order(&"next".into()).is_some());
}

/// PENDLELOB tokens with 6 decimals, whose sizes and prices Pendle rounds.
mod pendle_lob_six_decimals {
    use super::*;

    const PT: &str = "PENDLELOB.143.PT_EARNAUSD_28JAN2027_DC66FC";
    const EXPIRY: Timestamp = 1_801_094_400_000_000_000;
    const SEC: Timestamp = 1_000_000_000;
    /// A Pendle price refresh.
    const T: Timestamp = 1_797_030_000_000_000_000;
    const RATE: f64 = 0.077_18;

    fn price(rate: f64, timestamp: Timestamp) -> f64 {
        libm::pow(
            1.0 + rate,
            -((EXPIRY - timestamp) as f64) / (365.0 * 86400e9),
        )
    }

    fn simulator() -> OrderBookExchangeSimulator {
        OrderBookExchangeSimulator::new(
            PT,
            OrderBookExchangeSimulatorConfig::new(0, 0)
                .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
        )
    }

    /// `level` at our rate, and two worse makers.
    fn image(sim: &mut OrderBookExchangeSimulator, timestamp: Timestamp, level: (f64, f64)) {
        let bids = [
            level,
            (price(0.08, T), 50_000.0),
            (price(0.09, T), 70_000.0),
        ];
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(PT),
            timestamp,
            bids: bids
                .map(|(price, size)| monte_core::BookLevel::new(price, size).into())
                .to_vec(),
            asks: vec![monte_core::BookLevel::new(price(0.05, T), 1_000.0).into()],
            curves: None,
        });
    }

    fn join(sim: &mut OrderBookExchangeSimulator, timestamp: Timestamp, price: f64) {
        sim.submit(SubmitOrderRequest {
            timestamp,
            internal_order_id: InternalOrderId::from("ours"),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(PT),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price,
            quantity: 50.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
        sim.advance_to(timestamp);
        sim.poll_order_events();
    }

    fn filled(sim: &mut OrderBookExchangeSimulator) -> f64 {
        sim.poll_order_events()
            .into_iter()
            .filter_map(|event| match event {
                OrderEvent::Filled { quantity, .. } => Some(quantity),
                _ => None,
            })
            .sum()
    }

    fn sell(sim: &mut OrderBookExchangeSimulator, block: Timestamp, price: f64, size: f64) {
        let mut update = monte_feed::MarketDataUpdate::trade_update(
            InstrumentId::from(PT),
            TradeUpdate::new(block + SEC, Side::Sell, price, size),
        );
        update.header.venue_timestamp_ns = Some(block);
        sim.on_market_data_update(&update);
    }

    #[test]
    fn a_routed_yt_fill_prints_at_its_level() {
        // Monad block 129,993,182: a maker selling YT at 7.718 % is filled, and
        // rounding puts the print 7.7e-8 below the price of that rate.
        const BLOCK: Timestamp = 1_797_030_019_000_000_000;
        let mut sim = simulator();
        let level = price(RATE, T);
        image(&mut sim, T + 3 * SEC, (level, 1_000.0));
        join(&mut sim, T + 4 * SEC, level);
        sell(&mut sim, BLOCK, 0.990_463_853_379_768_6, 663.518_036);
        assert_eq!(filled(&mut sim), 0.0, "1,000 PT were ahead");
        sell(&mut sim, BLOCK, 0.990_463_853_379_768_6, 663.518_036);
        assert_eq!(filled(&mut sim), 50.0);
    }

    fn check_partial_fill(moved: f64) {
        let mut sim = simulator();
        let level = price(RATE, T);
        image(&mut sim, T + 3 * SEC, (level, 5_153.872_772));
        join(&mut sim, T + 4 * SEC, level);
        image(&mut sim, T + 60 * SEC, (level, 5_153.872_772));
        let print = |block| price(RATE, block);
        sell(&mut sim, T + 88 * SEC, print(T + 88 * SEC), 159.961_202);
        // Still the prices of `T`: only the size of our level changed.
        image(&mut sim, T + 92 * SEC, (level + moved, 4_993.911_570));
        sell(&mut sim, T + 95 * SEC, print(T + 95 * SEC), 2_268.731_566);
        assert_eq!(filled(&mut sim), 0.0, "4,993 PT were ahead");
    }

    #[test]
    fn control_queue_survives_a_partial_fill() {
        check_partial_fill(0.0);
    }

    /// The level is a ratio of two whole amounts, so a new size moves its last
    /// digits. HyperEVM did this 17 times in 2.4 hours on one market.
    #[test]
    fn queue_survives_a_partial_fill_that_moves_the_last_digit() {
        check_partial_fill(f64::EPSILON / 2.0);
    }

    #[test]
    fn queue_survives_a_partial_fill_that_moves_a_rounded_price() {
        check_partial_fill(1e-8);
    }

    /// A level of about one token is rounded by more than the gap to a better
    /// price, which still goes first.
    #[test]
    fn a_better_price_does_not_queue_behind_a_tiny_level() {
        let tiny = (price(RATE, T), 1.000_001);
        let ours = price(RATE - 0.000_05, T);
        for shown_first in [true, false] {
            let mut sim = simulator();
            let first = if shown_first {
                tiny
            } else {
                (price(0.079, T), 500.123_457)
            };
            image(&mut sim, T + 3 * SEC, first);
            join(&mut sim, T + 4 * SEC, ours);
            image(&mut sim, T + 5 * SEC, tiny);
            let block = T + 10 * SEC;
            sell(&mut sim, block, price(RATE, block), 0.5);
            assert_eq!(filled(&mut sim), 0.5, "shown first: {shown_first}");
        }
    }

    /// Near maturity, a refresh moves a level by as much as the gap to the next
    /// one: that is a new price, not the old one of its neighbor.
    #[test]
    fn a_refresh_onto_the_price_of_a_close_level_keeps_the_queue() {
        let start = EXPIRY - 196_992 * SEC;
        let refresh = start + 180 * SEC;
        let mut sim = simulator();
        for timestamp in [start, refresh] {
            let bids = [
                (0.094_48, 385.0),
                (0.094_51, 426.0),
                (0.094_54, 142.0),
                (0.094_57, 463.0),
                (0.094_60, 461.0),
            ];
            sim.on_book_snapshot(&BookSnapshot {
                instrument: InstrumentId::from(PT),
                timestamp,
                bids: bids
                    .map(|(rate, size)| {
                        monte_core::BookLevel::new(price(rate, timestamp), size).into()
                    })
                    .to_vec(),
                asks: vec![monte_core::BookLevel::new(price(0.05, timestamp), 1_000.0).into()],
                curves: None,
            });
            if timestamp == start {
                join(&mut sim, start + SEC, price(0.094_51, start));
            }
        }
        let block = refresh + SEC;
        sell(&mut sim, block, price(0.094_48, block), 385.0);
        sell(&mut sim, block, price(0.094_51, block), 105.0);
        assert_eq!(filled(&mut sim), 0.0, "426 PT were ahead");
    }

    #[test]
    fn an_order_at_the_rate_of_a_rounded_level_joins_its_queue() {
        let mut sim = simulator();
        let ours = price(RATE, T);
        image(&mut sim, T + 3 * SEC, (ours - 5e-9, 5_153.872_772));
        join(&mut sim, T + 4 * SEC, ours);
        let block = T + 10 * SEC;
        sell(&mut sim, block, price(RATE, block), 159.961_202);
        assert_eq!(filled(&mut sim), 0.0, "5,153 PT were ahead");
        // It still pays its own rate, not the rounded one.
        sell(&mut sim, block, price(RATE, block), 5_100.0);
        let events = sim.poll_order_events();
        let [
            OrderEvent::Filled {
                price: paid,
                quantity,
                ..
            },
        ] = events.as_slice()
        else {
            panic!("{events:?}")
        };
        // The total is rounded up to a whole unit.
        let extra = (paid - price(RATE, block)) * quantity;
        assert!((-1e-12..1e-6).contains(&extra), "{paid}");
    }
}

mod pendle_lob_priority {
    use super::*;

    const PT: &str = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
    const YT: &str = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    const EXPIRY: Timestamp = 1_799_884_800_000_000_000;
    const T: Timestamp = 1_797_428_124_904_301_372;
    const SEC: Timestamp = 1_000_000_000;

    fn simulator() -> OrderBookExchangeSimulator {
        OrderBookExchangeSimulator::new(
            PT,
            OrderBookExchangeSimulatorConfig::new(0, 0)
                .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
        )
    }

    fn image(sim: &mut OrderBookExchangeSimulator, timestamp: Timestamp, bid: f64, ask: f64) {
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(PT),
            timestamp,
            bids: vec![monte_core::BookLevel::new(bid, 1000.0).into()],
            asks: vec![monte_core::BookLevel::new(ask, 50.0).into()],
            curves: None,
        });
    }

    fn join(sim: &mut OrderBookExchangeSimulator, timestamp: Timestamp, id: &str, price: f64) {
        sim.submit(SubmitOrderRequest {
            timestamp,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(PT),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price,
            quantity: 50.0,
            post_only: true,
            reference_price: None,
        })
        .unwrap();
        sim.advance_to(timestamp);
        let events = sim.poll_order_events();
        assert!(
            matches!(events.as_slice(), [OrderEvent::Accepted {internal_order_id, ..}]
            if *internal_order_id == InternalOrderId::from(id)),
            "{events:?}"
        );
    }

    fn sell(sim: &mut OrderBookExchangeSimulator, timestamp: Timestamp, price: f64) {
        sim.on_trade_update(
            &InstrumentId::from(PT),
            &TradeUpdate::new(timestamp, Side::Sell, price, 50.0),
        );
    }

    fn fills(sim: &mut OrderBookExchangeSimulator) -> Vec<(InternalOrderId, f64)> {
        sim.poll_order_events()
            .into_iter()
            .map(|event| match event {
                OrderEvent::Filled {
                    internal_order_id,
                    quantity,
                    ..
                } => (internal_order_id, quantity),
                other => panic!("unexpected event {other:?}"),
            })
            .collect()
    }

    fn crossing(
        id: &str,
        side: Side,
        order_type: OrderType,
        post_only: bool,
    ) -> SubmitOrderRequest {
        let mut request = submit_request(id, PT, side);
        request.timestamp = T + 1;
        request.order_type = order_type;
        request.time_in_force = match order_type {
            OrderType::Ioc => TimeInForce::Ioc,
            OrderType::Limit => TimeInForce::Gtc,
        };
        // Through the best 0.9946 bid and the best 0.99475 ask.
        request.price = if side == Side::Buy { 0.995 } else { 0.994 };
        request.quantity = 20.0;
        request.post_only = post_only;
        request
    }

    /// Posting on Pendle only signs an offer. It takes no liquidity, even at a
    /// price that crosses the book, and waits for a taker.
    #[test]
    fn a_limit_order_through_the_book_waits_for_a_taker() {
        for side in [Side::Buy, Side::Sell] {
            for post_only in [false, true] {
                let mut sim = simulator();
                image(&mut sim, T, 0.9946, 0.99475);
                sim.submit(crossing("maker", side, OrderType::Limit, post_only))
                    .unwrap();
                sim.advance_to(T + 1);
                let events = sim.poll_order_events();
                assert!(
                    matches!(events.as_slice(), [OrderEvent::Accepted { .. }]),
                    "{side:?} {post_only}: {events:?}"
                );
                // Neither do later images of the crossed book fill it.
                image(&mut sim, T + SEC, 0.9946, 0.99475);
                assert!(fills(&mut sim).is_empty());
                // A taker reaches our better price first.
                let (taker, price) = match side {
                    Side::Buy => (Side::Sell, 0.9946),
                    Side::Sell => (Side::Buy, 0.99475),
                };
                sim.on_trade_update(
                    &InstrumentId::from(PT),
                    &TradeUpdate::new(T + 2 * SEC, taker, price, 50.0),
                );
                let events = sim.poll_order_events();
                let [
                    OrderEvent::Filled {
                        price, quantity, ..
                    },
                ] = events.as_slice()
                else {
                    panic!("{side:?} {post_only}: {events:?}")
                };
                let ours = if side == Side::Buy { 0.995 } else { 0.994 };
                assert_eq!(*quantity, 20.0);
                assert!((price - ours).abs() < 1e-7, "{price}");
            }
        }
    }

    #[test]
    fn a_replacement_through_the_book_waits_for_a_taker() {
        for post_only in [false, true] {
            let mut sim = simulator();
            image(&mut sim, T, 0.9946, 0.99475);
            join(&mut sim, T + 1, "parent", 0.9945);
            sim.replace_generic(
                T + 2,
                GenericReplace::new(
                    GenericCancel::new("parent", None),
                    GenericOrder::new("child", Side::Buy, 0.995, 20.0),
                ),
                post_only,
            )
            .unwrap();
            sim.advance_to(T + 2);
            let events = sim.poll_order_events();
            assert!(
                events
                    .iter()
                    .any(|event| matches!(event, OrderEvent::Accepted { .. }))
                    && !events.iter().any(|event| matches!(
                        event,
                        OrderEvent::Filled { .. } | OrderEvent::Rejected { .. }
                    )),
                "{post_only}: {events:?}"
            );
            sell(&mut sim, T + SEC, 0.9946);
            assert_eq!(fills(&mut sim), [(InternalOrderId::from("child"), 20.0)]);
        }
    }

    fn simulator_joining(queue: LevelQueueModel) -> OrderBookExchangeSimulator {
        OrderBookExchangeSimulator::new(
            PT,
            OrderBookExchangeSimulatorConfig::new(0, 0)
                .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap())
                .with_level_queue_model(queue),
        )
    }

    /// Pendle publishes no rule for orders at one rate, so a taker of 50 from a
    /// level of 1,000 either misses ours or fills it.
    #[test]
    fn an_order_joins_its_rate_behind_or_in_front_as_configured() {
        for (queue, filled) in [
            (LevelQueueModel::default(), 0.0),
            (LevelQueueModel::RiskAverse, 0.0),
            (LevelQueueModel::PendleFront, 50.0),
        ] {
            let mut sim = simulator_joining(queue);
            image(&mut sim, T, 0.9946, 0.99475);
            join(&mut sim, T + 1, "ours", 0.9946);
            // The level growing or shrinking leaves an order in front there.
            for (at, size) in [(1, 1500.0), (2, 800.0)] {
                sim.on_book_snapshot(&BookSnapshot {
                    instrument: InstrumentId::from(PT),
                    timestamp: T + at * SEC,
                    bids: vec![monte_core::BookLevel::new(0.9946, size).into()],
                    asks: vec![monte_core::BookLevel::new(0.99475, 50.0).into()],
                    curves: None,
                });
            }
            sell(&mut sim, T + 3 * SEC, 0.9946);
            let total: f64 = fills(&mut sim).iter().map(|(_, quantity)| quantity).sum();
            assert_eq!(total, filled, "{queue:?}");
        }
    }

    #[test]
    fn an_order_joins_a_level_that_comes_into_view_as_configured() {
        for (queue, filled) in [
            (LevelQueueModel::default(), 0.0),
            (LevelQueueModel::RiskAverse, 0.0),
            (LevelQueueModel::PendleFront, 50.0),
        ] {
            let mut sim = simulator_joining(queue);
            image(&mut sim, T, 0.9946, 0.99475);
            // The feed is lost, so nothing is known about the level.
            sim.on_book_snapshot(&BookSnapshot {
                instrument: InstrumentId::from(PT),
                timestamp: T + 1,
                bids: vec![],
                asks: vec![],
                curves: None,
            });
            join(&mut sim, T + 2, "ours", 0.9946);
            image(&mut sim, T + SEC, 0.9946, 0.99475);
            sell(&mut sim, T + 2 * SEC, 0.9946);
            let total: f64 = fills(&mut sim).iter().map(|(_, quantity)| quantity).sum();
            assert_eq!(total, filled, "{queue:?}");
        }
    }

    /// Only the place at one rate is in doubt: a better rate always goes first.
    #[test]
    fn control_an_order_in_front_still_waits_for_better_rates_and_older_orders_of_ours() {
        let mut sim = simulator_joining(LevelQueueModel::PendleFront);
        image(&mut sim, T, 0.9946, 0.99475);
        join(&mut sim, T + 1, "worse", 0.9945);
        join(&mut sim, T + 2, "first", 0.9946);
        join(&mut sim, T + 3, "second", 0.9946);
        sell(&mut sim, T + SEC, 0.9946);
        assert_eq!(fills(&mut sim), [(InternalOrderId::from("first"), 50.0)]);
        sell(&mut sim, T + 2 * SEC, 0.9946);
        assert_eq!(fills(&mut sim), [(InternalOrderId::from("second"), 50.0)]);
        sell(&mut sim, T + 3 * SEC, 0.9946);
        assert!(fills(&mut sim).is_empty());
    }

    #[test]
    #[should_panic(expected = "level_queue_model pendle_front is only supported on PENDLELOB")]
    fn pendle_front_is_refused_elsewhere() {
        let _ = OrderBookExchangeSimulator::new(
            "KRAKEN.BTCUSDP",
            OrderBookExchangeSimulatorConfig::new(0, 0)
                .with_level_queue_model(LevelQueueModel::PendleFront),
        );
    }

    /// An IOC stands for a call to the router, so it takes the book at once.
    #[test]
    fn control_an_ioc_through_the_book_takes_it() {
        for (side, price) in [(Side::Buy, 0.99475), (Side::Sell, 0.9946)] {
            let mut sim = simulator();
            image(&mut sim, T, 0.9946, 0.99475);
            sim.submit(crossing("taker", side, OrderType::Ioc, false))
                .unwrap();
            sim.advance_to(T + 1);
            let events = sim.poll_order_events();
            assert!(
                events.iter().any(|event| matches!(
                    event,
                    OrderEvent::Filled { price: paid, quantity, .. }
                        if *paid == price && *quantity == 20.0
                )),
                "{side:?}: {events:?}"
            );
        }
    }

    #[test]
    fn a_resting_order_fills_at_its_rate_when_the_trade_settles() {
        let price = |t: Timestamp| libm::pow(1.071, -((EXPIRY - t) as f64) / (365.0 * 86400e9));
        let t = EXPIRY - 22 * 86400 * SEC;
        for through in [false, true] {
            let mut sim = simulator();
            image(&mut sim, t, price(t), 0.99999);
            join(&mut sim, t + 1, "maker", price(t));
            let later = t + 5 * 86400 * SEC;
            image(&mut sim, later, price(later), 0.99999);
            let print = price(later) - if through { 1e-4 } else { 0.0 };
            sim.on_trade_update(
                &InstrumentId::from(PT),
                &TradeUpdate::new(later, Side::Sell, print, 2000.0),
            );
            let events = sim.poll_order_events();
            let [OrderEvent::Filled { price: filled, .. }] = events.as_slice() else {
                panic!("{events:?}")
            };
            assert!((filled - price(later)).abs() < 1e-8, "{filled}");
        }
    }

    /// Bids and asks at these APYs, each side priced at its own time.
    fn rates(
        sim: &mut OrderBookExchangeSimulator,
        received: Timestamp,
        bids: (Timestamp, &[f64]),
        asks: (Timestamp, &[f64]),
    ) {
        let levels = |(clock, apys): (Timestamp, &[f64])| {
            apys.iter()
                .map(|&apy| monte_core::BookLevel::new(price_at(apy, clock), 1000.0).into())
                .collect()
        };
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(PT),
            timestamp: received,
            bids: levels(bids),
            asks: levels(asks),
            curves: None,
        });
    }

    fn price_at(apy: f64, t: Timestamp) -> f64 {
        libm::pow(1.0 + apy, -((EXPIRY - t) as f64) / (365.0 * 86400e9))
    }

    #[test]
    fn a_resting_order_keeps_its_rate_when_its_level_changes() {
        let t = EXPIRY - 22 * 86400 * SEC;
        let asks = [0.07, 0.069, 0.068];
        let mut sim = simulator();
        rates(&mut sim, t, (t, &[0.071, 0.072, 0.073]), (t, &asks));
        join(&mut sim, t + 1, "maker", price_at(0.071, t));
        // Another maker of the same 0.001% bucket is all that is left there.
        let later = t + 180 * SEC;
        rates(
            &mut sim,
            later,
            (later, &[0.070_995, 0.072, 0.073]),
            (later, &asks),
        );
        sell(&mut sim, later, price_at(0.0715, later));
        let events = sim.poll_order_events();
        let [OrderEvent::Filled { price, .. }] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert!((price - price_at(0.071, later)).abs() < 1e-9, "{price}");
    }

    /// The order manager checks each fill against the submitted price, and an
    /// error there stops the backtest.
    #[test]
    fn the_order_manager_accepts_the_fill_of_an_order_that_waited() {
        let t = EXPIRY - 22 * 86400 * SEC;
        for (instrument, side) in [
            (PT, Side::Buy),
            (PT, Side::Sell),
            (YT, Side::Buy),
            (YT, Side::Sell),
        ] {
            let price = |apy, at| {
                let pt = price_at(apy, at);
                if instrument == PT { pt } else { 1.0 - pt }
            };
            let levels = |apys: [f64; 3]| {
                apys.map(|apy| monte_core::BookLevel::new(price(apy, t), 100.0).into())
                    .to_vec()
            };
            // Makers who buy PT want the higher rates, and so do YT sellers.
            let high = levels([0.071, 0.072, 0.073]);
            let low = levels([0.07, 0.069, 0.068]);
            let (bids, asks) = if instrument == PT {
                (high, low)
            } else {
                (low, high)
            };
            let mut sim = OrderBookExchangeSimulator::new(
                instrument,
                OrderBookExchangeSimulatorConfig::new(0, 0)
                    .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
            );
            sim.on_book_snapshot(&BookSnapshot {
                instrument: InstrumentId::from(instrument),
                timestamp: t,
                bids,
                asks,
                curves: None,
            });
            let apy = if (instrument == PT) == (side == Side::Buy) {
                0.071
            } else {
                0.07
            };
            let mut manager = monte_execution::OrderManager::new("Strategy:test");
            let intent = monte_actors::OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from(instrument),
                side,
                price: price(apy, t),
                quantity: 50.0,
                post_only: true,
            };
            for request in manager.apply_intents([intent], t + 1).unwrap() {
                let OrderRequest::Submit(request) = request else {
                    panic!("{request:?}")
                };
                sim.submit(request).unwrap();
            }
            sim.advance_to(t + 1);
            let later = t + 3 * 3600 * SEC;
            sim.on_trade_update(
                &InstrumentId::from(instrument),
                &TradeUpdate::new(later, opposite_side(side), price(apy, later), 150.0),
            );
            let events = sim.poll_order_events();
            assert!(matches!(events.last(), Some(OrderEvent::Filled { .. })));
            for event in events {
                manager
                    .apply_order_event(event)
                    .unwrap_or_else(|error| panic!("{instrument} {side:?}: {error}"));
            }
        }
    }

    #[test]
    fn our_orders_rank_by_their_own_rate_when_a_level_changes() {
        let t = EXPIRY - 22 * 86400 * SEC;
        let asks = [0.07, 0.069, 0.068];
        let mut sim = simulator();
        rates(&mut sim, t, (t, &[0.071, 0.072, 0.073]), (t, &asks));
        join(&mut sim, t + 1, "worse", price_at(0.071, t));
        join(&mut sim, t + 2, "better", price_at(0.070_997, t));
        // The public level of the worse one moves past the better one.
        let later = t + 180 * SEC;
        rates(
            &mut sim,
            later,
            (later, &[0.070_995, 0.072, 0.073]),
            (later, &asks),
        );
        sell(&mut sim, later, price_at(0.0715, later));
        assert_eq!(fills(&mut sim), [(InternalOrderId::from("better"), 50.0)]);
    }

    #[test]
    fn asks_compare_at_the_time_of_the_asks() {
        let t = EXPIRY - 22 * 86400 * SEC;
        let bids = [0.071, 0.072, 0.073];
        let asks = [0.07, 0.069, 0.068];
        let mut sim = simulator();
        rates(&mut sim, t, (t, &bids), (t, &asks));
        // The second order asks for a little less, in the same bucket.
        for (id, apy) in [("worse", 0.069), ("better", 0.069_002)] {
            let mut request = submit_request(id, PT, Side::Sell);
            request.timestamp = t + 1;
            request.price = price_at(apy, t);
            request.quantity = 50.0;
            sim.submit(request).unwrap();
        }
        sim.advance_to(t + 1);
        let _ = sim.poll_order_events();
        // Pendle refreshes the bids only.
        let later = t + 180 * SEC;
        rates(&mut sim, later, (later, &bids), (t, &asks));
        sim.on_trade_update(
            &InstrumentId::from(PT),
            &TradeUpdate::new(later, Side::Buy, price_at(0.0685, later), 50.0),
        );
        assert_eq!(fills(&mut sim), [(InternalOrderId::from("better"), 50.0)]);
    }

    #[test]
    fn a_replacement_needs_a_price_below_1() {
        for (price, accepted) in [(1.2, false), (0.99, true)] {
            let mut sim = simulator();
            image(&mut sim, T, 0.9946, 0.99475);
            join(&mut sim, T + 1, "parent", 0.9945);
            sim.replace_generic(
                T + 2,
                GenericReplace::new(
                    GenericCancel::new("parent", None),
                    GenericOrder::new("child", Side::Buy, price, 50.0),
                ),
                false,
            )
            .unwrap();
            sim.advance_to(T + 2);
            let events = sim.poll_order_events();
            assert_eq!(
                events
                    .iter()
                    .any(|event| matches!(event, OrderEvent::Accepted { .. })),
                accepted,
                "{price}: {events:?}"
            );
        }
    }

    #[test]
    fn a_resting_order_needs_a_price_below_1() {
        for (price, accepted) in [(1.0, false), (1.2, false), (0.99, true)] {
            let mut sim = simulator();
            image(&mut sim, T, 0.9946, 0.99475);
            let mut request = submit_request("maker", PT, Side::Buy);
            request.timestamp = T + 1;
            request.price = price;
            sim.submit(request).unwrap();
            sim.advance_to(T + 1);
            let events = sim.poll_order_events();
            assert_eq!(
                matches!(events.as_slice(), [OrderEvent::Accepted { .. }]),
                accepted,
                "{price}: {events:?}"
            );
        }
    }

    fn check_delay(delay: Timestamp) {
        let mut sim = simulator();
        let block = EXPIRY - 86400 * SEC;
        // Snapshot one second before the block. Both prices represent exactly 5% APY.
        let bid = libm::pow(1.05, -86401.0 / 31536000.0);
        image(&mut sim, block - SEC, bid, 0.99999);
        join(&mut sim, block - SEC + 1, "behind-1000", bid);
        let print = |size| {
            let mut update = MarketDataUpdate::trade_update(
                InstrumentId::from(PT),
                TradeUpdate::new(
                    block + delay,
                    Side::Sell,
                    libm::pow(1.05, -1.0 / 365.0),
                    size,
                ),
            );
            update.header.venue_timestamp_ns = Some(block);
            update
        };
        sim.on_market_data_update(&print(50.0));
        assert!(
            fills(&mut sim).is_empty(),
            "50 PT cannot exhaust 1000 PT ahead"
        );
        // The first print must consume depth, not just get discarded.
        sim.on_market_data_update(&print(975.0));
        assert_eq!(
            fills(&mut sim),
            vec![(InternalOrderId::from("behind-1000"), 25.0)]
        );
    }

    #[test]
    fn control_prompt_print() {
        check_delay(0);
    }
    #[test]
    fn delayed_print_preserves_queue() {
        check_delay(10 * SEC);
    }

    fn check_print(worse_first: bool) {
        let mut sim = simulator();
        image(&mut sim, T, 0.9946000, 0.9947342275373107);
        // Same pair as pendle_lob_same_bucket_orders_fill_better_exact_price_first.
        let mut bids = [
            ("worse", 0.9946697924282077),
            ("better", 0.9946704575070568),
        ];
        if !worse_first {
            bids.reverse();
        }
        join(&mut sim, T + 1, bids[0].0, bids[0].1);
        join(&mut sim, T + 2, bids[1].0, bids[1].1);
        sell(&mut sim, T + SEC, 0.9946701);
        assert_eq!(
            fills(&mut sim),
            vec![(InternalOrderId::from("better"), 50.0)]
        );
    }

    #[test]
    fn control_better_first() {
        check_print(false);
    }
    #[test]
    fn same_bucket_print_respects_exact_limits() {
        check_print(true);
    }

    #[test]
    fn print_above_bid_does_not_fill_it_even_with_volume_left() {
        let mut sim = simulator();
        image(&mut sim, T, 0.9946000, 0.9947342275373107);
        join(&mut sim, T + 1, "worse", 0.9946697924282077);
        sell(&mut sim, T + SEC, 0.9946701);
        assert!(fills(&mut sim).is_empty());
    }

    #[test]
    fn print_reaching_both_bids_fills_best_first() {
        let mut sim = simulator();
        image(&mut sim, T, 0.9946000, 0.9947342275373107);
        join(&mut sim, T + 1, "worse", 0.9946697924282077);
        join(&mut sim, T + 2, "better", 0.9946704575070568);
        sell(&mut sim, T + SEC, 0.99466979);
        assert_eq!(
            fills(&mut sim),
            vec![(InternalOrderId::from("better"), 50.0)]
        );
    }

    fn check_refresh(elapsed: Timestamp) {
        let mut sim = simulator();
        let project = |p: f64| libm::pow(p, (EXPIRY - T - elapsed) as f64 / (EXPIRY - T) as f64);
        image(&mut sim, T, 0.9946, 0.99475);
        join(&mut sim, T + 1, "old", 0.9946701);
        let refresh = T + elapsed;
        image(&mut sim, refresh, project(0.9946), project(0.99475));
        join(&mut sim, refresh + 1, "new", 0.9946702);
        // A 50 PT sell prints through both bids.
        sell(&mut sim, refresh + SEC, 0.9946690);
        let best = if project(0.9946701) > 0.9946702 {
            "old"
        } else {
            "new"
        };
        assert_eq!(fills(&mut sim), vec![(InternalOrderId::from(best), 50.0)]);
    }

    #[test]
    fn control_before_priority_changes() {
        check_refresh(10 * SEC);
    }
    #[test]
    fn a_print_compares_bids_at_same_time() {
        check_refresh(140 * SEC);
    }

    #[test]
    fn better_bid_does_not_wait_behind_worse_real_depth() {
        let mut sim = simulator();
        let worse = 0.9946697924282077;
        image(&mut sim, T, worse, 0.9947342275373107);
        join(&mut sim, T + 1, "better", 0.9946704575070568);
        // The historical sell reaches the worse bid one second later.
        let print = libm::pow(worse, (EXPIRY - T - SEC) as f64 / (EXPIRY - T) as f64);
        sell(&mut sim, T + SEC, print);
        assert_eq!(
            fills(&mut sim),
            vec![(InternalOrderId::from("better"), 50.0)]
        );
    }

    #[test]
    fn nonmarketable_print_does_not_advance_queue() {
        let mut sim = simulator();
        // Off the APY grid, so the receive time stands in for its clock.
        let worse = 0.99467013;
        image(&mut sim, T, worse, 0.99475);
        join(&mut sim, T + 1, "maker", worse);
        sell(&mut sim, T + SEC, 0.9946702);
        let print = libm::pow(worse, (EXPIRY - T - 2 * SEC) as f64 / (EXPIRY - T) as f64);
        sim.on_trade_update(
            &InstrumentId::from(PT),
            &TradeUpdate::new(T + 2 * SEC, Side::Sell, print, 1000.0),
        );
        assert!(fills(&mut sim).is_empty());
    }

    #[test]
    fn trade_through_clears_only_better_depth_and_printed_size() {
        let mut sim = simulator();
        let worse = 0.99467013;
        let better = 0.99467035;
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(PT),
            timestamp: T,
            bids: vec![
                monte_core::BookLevel::new(better, 100.).into(),
                monte_core::BookLevel::new(worse, 100.).into(),
            ],
            asks: vec![monte_core::BookLevel::new(0.99475, 50.).into()],
            curves: None,
        });
        join(&mut sim, T + 1, "maker", better);
        let print = libm::pow(worse, (EXPIRY - T - SEC) as f64 / (EXPIRY - T) as f64);
        sim.on_trade_update(
            &InstrumentId::from(PT),
            &TradeUpdate::new(T + SEC, Side::Sell, print, 10.0),
        );
        assert_eq!(fills(&mut sim), vec![(InternalOrderId::from("maker"), 10.)]);
        sim.cancel_order(T + SEC + 1, GenericCancel::new("maker", None))
            .unwrap();
        sim.advance_to(T + SEC + 1);
        let _ = sim.poll_order_events();
        let mut req = submit_request("ioc", PT, Side::Sell);
        req.price = 0.9946702;
        req.quantity = 50.;
        req.timestamp = T + SEC + 1;
        req.post_only = false;
        req.order_type = OrderType::Ioc;
        req.time_in_force = TimeInForce::Ioc;
        sim.submit(req.clone()).unwrap();
        sim.advance_to(T + SEC + 1);
        let events = sim.poll_order_events();
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, OrderEvent::Filled { .. })),
            "{events:?}"
        );
        req.internal_order_id = "sweep".into();
        req.price = worse;
        req.quantity = 100.;
        req.timestamp += 1;
        sim.submit(req).unwrap();
        sim.advance_to(T + SEC + 2);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("sweep".into(), 90.)]
        );
    }
    #[test]
    fn full_image_removes_vanished_deepest_bid() {
        let mut sim = simulator();
        let low = 0.9945;
        sim.on_book_snapshot(&BookSnapshot {
            instrument: InstrumentId::from(PT),
            timestamp: T,
            bids: vec![
                monte_core::BookLevel::new(0.9946, 1000.).into(),
                monte_core::BookLevel::new(low, 1000.).into(),
            ],
            asks: vec![monte_core::BookLevel::new(0.99475, 50.).into()],
            curves: None,
        });
        image(&mut sim, T + SEC, 0.9946, 0.99475);
        join(&mut sim, T + SEC + 1, "deep", low);
        let print = libm::pow(low, (EXPIRY - T - 2 * SEC) as f64 / (EXPIRY - T) as f64);
        sell(&mut sim, T + 2 * SEC, print);
        assert_eq!(fills(&mut sim), vec![(InternalOrderId::from("deep"), 50.)]);
    }
    /// Each level's consumption follows it through a clock refresh.
    #[test]
    fn refresh_preserves_consumption_per_slice() {
        let mut sim = simulator();
        let best: f64 = 0.9946697924282077;
        let worse: f64 = 0.9946704575070568;
        let project = |p: f64, elapsed: u64| {
            libm::pow(p, (EXPIRY - T - elapsed) as f64 / (EXPIRY - T) as f64)
        };
        let book = |elapsed: u64| BookSnapshot {
            instrument: InstrumentId::from(PT),
            timestamp: T + elapsed,
            bids: vec![monte_core::BookLevel::new(project(0.9946, elapsed), 1000.).into()],
            asks: vec![
                monte_core::BookLevel::new(project(best, elapsed), 50.).into(),
                monte_core::BookLevel::new(project(worse, elapsed), 60.).into(),
            ],
            curves: None,
        };
        let buy = |sim: &mut OrderBookExchangeSimulator, id: &str, at: Timestamp, size: f64| {
            let mut req = submit_request(id, PT, Side::Buy);
            req.price = 0.9947;
            req.quantity = size;
            req.timestamp = at;
            req.post_only = false;
            req.order_type = OrderType::Ioc;
            req.time_in_force = TimeInForce::Ioc;
            sim.submit(req).unwrap();
            sim.advance_to(at);
            filled_quantities(&sim.poll_events())
                .iter()
                .map(|(_, quantity)| quantity)
                .sum::<f64>()
        };
        sim.on_book_snapshot(&book(SEC));
        assert_eq!(buy(&mut sim, "first", T + SEC + 1, 70.), 70.);
        sim.on_book_snapshot(&book(140 * SEC));
        assert_eq!(buy(&mut sim, "rest", T + 140 * SEC + 1, 100.), 40.);
    }

    const DAY: Timestamp = 86_400 * SEC;

    /// PT price at `apy` when `left` nanoseconds remain, rounded like a book
    /// or a fill of `size` tokens with 6 decimals.
    fn price(apy: f64, left: Timestamp, size: f64) -> f64 {
        let exact = libm::pow(1.0 + apy, -(left as f64) / (365 * DAY) as f64);
        (exact * size * 1e6).floor() / (size * 1e6)
    }

    fn book(at: Timestamp, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BookSnapshot {
        let levels = |side: &[(f64, f64)]| -> Vec<FeedBookLevel> {
            side.iter()
                .map(|&(price, size)| monte_core::BookLevel::new(price, size).into())
                .collect()
        };
        BookSnapshot::new(at, PT, levels(bids), levels(asks))
    }

    fn rest(sim: &mut OrderBookExchangeSimulator, at: Timestamp, side: Side, price: f64) {
        let mut req = submit_request("rest", PT, side);
        req.price = price;
        req.quantity = 5.0;
        req.timestamp = at;
        req.post_only = true;
        sim.submit(req).unwrap();
        sim.advance_to(at);
        assert!(matches!(
            sim.poll_order_events().as_slice(),
            [OrderEvent::Accepted { .. }]
        ));
    }

    /// A fill of `size` at `apy`, settled at `block` and received 1 s later.
    fn fill(
        sim: &mut OrderBookExchangeSimulator,
        block: Timestamp,
        side: Side,
        apy: f64,
        size: f64,
    ) {
        let mut update = MarketDataUpdate::trade_update(
            InstrumentId::from(PT),
            TradeUpdate::new(block + SEC, side, price(apy, EXPIRY - block, size), size),
        );
        update.header.venue_timestamp_ns = Some(block);
        sim.on_market_data_update(&update);
    }

    /// The image was priced before we received it, so the print of the bid's
    /// own maker rate looks slightly above it.
    #[test]
    fn both_sides_fill_when_their_own_level_prints() {
        let clock = EXPIRY - 22 * DAY;
        for age in [0, 2, 90, 170] {
            for (side, taker, apy) in [
                (Side::Buy, Side::Sell, 0.071),
                (Side::Sell, Side::Buy, 0.070),
            ] {
                let mut sim = simulator();
                let now = clock + age * SEC;
                let (bid, ask) = (price(0.071, 22 * DAY, 1e3), price(0.070, 22 * DAY, 1e3));
                sim.on_book_snapshot(&book(now, &[(bid, 1e3)], &[(ask, 1e3)]));
                let ours = if side == Side::Buy { bid } else { ask };
                rest(&mut sim, now + 1, side, ours);
                fill(&mut sim, now + 10 * SEC, taker, apy, 900.0);
                assert!(
                    fills(&mut sim).is_empty(),
                    "{side:?} age {age}: 100 PT still ahead"
                );
                fill(&mut sim, now + 12 * SEC, taker, apy, 200.0);
                assert_eq!(
                    fills(&mut sim),
                    vec![("rest".into(), 5.0)],
                    "{side:?} age {age}"
                );
            }
        }
    }

    /// The first image can show prices computed minutes earlier.
    #[test]
    fn consumption_survives_a_refresh_after_starting_mid_cache() {
        let clock = EXPIRY - 14 * DAY;
        let image = |priced: Timestamp, at: Timestamp| {
            let left = EXPIRY - priced;
            book(
                at,
                &[(price(0.104, left, 1e3), 1e3)],
                &[(price(0.100, left, 1e3), 1e3)],
            )
        };
        let mut sim = simulator();
        let mut taken = 0.0;
        for (priced, at) in [(0, 170), (180, 181)] {
            let shown = image(clock + priced * SEC, clock + at * SEC);
            sim.on_book_snapshot(&shown);
            let mut req = submit_request(format!("ioc-{at}").as_str(), PT, Side::Buy);
            req.price = shown.asks[0].price;
            req.quantity = 1e3;
            req.timestamp = shown.timestamp + 1;
            req.post_only = false;
            req.order_type = OrderType::Ioc;
            req.time_in_force = TimeInForce::Ioc;
            sim.submit(req).unwrap();
            sim.advance_to(shown.timestamp + 1);
            taken += filled_quantities(&sim.poll_events())
                .iter()
                .map(|(_, quantity)| quantity)
                .sum::<f64>();
        }
        assert_eq!(taken, 1e3);
    }

    /// Pendle can price one level again while the rest of the book stays cached.
    #[test]
    fn a_level_repriced_alone_keeps_its_queue_and_consumption() {
        let clock = EXPIRY - 22 * DAY;
        let level = |apy: f64, priced: Timestamp| (price(apy, EXPIRY - priced, 1e5), 1e5);
        let others = [level(0.0715, clock), level(0.072, clock)];
        let asks = [level(0.070, clock)];
        let mut sim = simulator();
        let first = level(0.071, clock);
        sim.on_book_snapshot(&book(
            clock + 2 * SEC,
            &[first, others[0], others[1]],
            &asks,
        ));
        rest(&mut sim, clock + 3 * SEC, Side::Buy, first.0);
        let mut req = submit_request("ioc", PT, Side::Sell);
        req.price = first.0;
        req.quantity = 1e5;
        req.timestamp = clock + 4 * SEC;
        req.post_only = false;
        req.order_type = OrderType::Ioc;
        req.time_in_force = TimeInForce::Ioc;
        sim.submit(req.clone()).unwrap();
        sim.advance_to(req.timestamp);
        assert!(!sim.poll_events().is_empty());

        let again = level(0.071, clock + 60 * SEC);
        assert_ne!(again.0, first.0);
        sim.on_book_snapshot(&book(
            clock + 62 * SEC,
            &[again, others[0], others[1]],
            &asks,
        ));
        fill(&mut sim, clock + 70 * SEC, Side::Sell, 0.071, 5e4);
        assert!(fills(&mut sim).is_empty(), "the queue ahead was lost");
        req.internal_order_id = "again".into();
        req.price = again.0;
        req.timestamp = clock + 72 * SEC;
        sim.submit(req.clone()).unwrap();
        sim.advance_to(req.timestamp);
        let events = sim.poll_order_events();
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, OrderEvent::Filled { internal_order_id, .. }
                if *internal_order_id == "again".into())),
            "consumed depth came back: {events:?}"
        );
    }

    /// A displayed level averages makers of one bucket. A fill at one maker's
    /// rate is still a fill of that level.
    #[test]
    fn a_print_inside_a_mixed_level_does_not_skip_its_queue() {
        let clock = EXPIRY - 22 * DAY;
        let left = 22 * DAY;
        // 600 PT at 7.1000% and 400 PT at 7.0992% are shown as one 7.100% bid.
        let bid = 0.6 * price(0.071, left, 600.0) + 0.4 * price(0.070992, left, 400.0);
        let mut sim = simulator();
        sim.on_book_snapshot(&book(
            clock,
            &[(bid, 1e3)],
            &[(price(0.070, left, 1e3), 1e3)],
        ));
        rest(&mut sim, clock + 1, Side::Buy, price(0.071, left, 1e6));
        fill(&mut sim, clock + 10 * SEC, Side::Sell, 0.071, 100.0);
        assert!(fills(&mut sim).is_empty());
        fill(&mut sim, clock + 20 * SEC, Side::Sell, 0.071, 1000.0);
        assert_eq!(fills(&mut sim), vec![("rest".into(), 5.0)]);
    }

    /// Two makers never trade with each other on Pendle.
    #[test]
    fn a_crossing_maker_does_not_fill_us() {
        let clock = EXPIRY - 22 * DAY;
        let at = |apy: f64| (price(apy, 22 * DAY, 1e3), 1e3);
        let mut sim = simulator();
        sim.on_book_snapshot(&book(clock, &[at(0.071)], &[at(0.070)]));
        rest(&mut sim, clock + 1, Side::Buy, at(0.0705).0);
        sim.on_book_snapshot(&book(clock + 5 * SEC, &[at(0.071)], &[at(0.0706)]));
        assert!(fills(&mut sim).is_empty());
    }
}

#[test]
fn special_queue_models_and_book_leading_feeds_keep_private_depth() {
    for pair in [
        "ARCUS.BTCUSDGP",
        "BINANCE.BTCUSDT",
        "BITGET.BTCUSDT",
        "KRAKEN.BTCUSDP",
        "KUCOIN.BTCUSDTP",
        "HYPERLIQUID.BTCUSDCP",
        "KALSHI.TEST",
        "COINBASE.BTCUSD",
        "GATE.BTCUSDT",
        "LIGHTER.BTCUSDCP",
        "UNIV3.WETHUSDC",
        "KURU2.MONUSDC",
    ] {
        let sim = OrderBookExchangeSimulator::new(pair, explicit_latencies(0, 0, 0));
        assert!(!sim.can_share_depth(), "{pair}");
    }
}

#[test]
fn shared_level_books_match_independent_replay() {
    for instrument in [
        "TRAVIX.BTCUSDCP",
        "EDGEX.BTCUSDCP",
        "KUCOIN.BTCUSDT",
        "KRAKEN.BTCUSD",
        "OKX.BTCUSDT",
        "BULLET.BTCUSDCP",
        BYBIT,
        "CDC.BTCUSDP",
        "BASED.BTCUSDTP",
        HELLOTRADE,
        "ONDO.BTCUSDP",
        "QFEX.AAPLUSDP",
        "HYPERLIQUID.OUTCOME.53892_YES",
    ] {
        check_shared_level_book(instrument);
    }
}

fn check_shared_level_book(pair: &str) {
    use monte_engine::MarketDataPacket;
    let make = || OrderBookExchangeSimulator::new(pair, explicit_latencies(0, 0, 0));
    assert!(make().can_share_depth(), "{pair}");
    let mut shared = [make(), make()];
    let mut separate = [make(), make()];
    let image = |at, asks| {
        MarketDataPacket::book_snapshot(BookSnapshot::new(
            at,
            pair,
            Vec::<FeedBookLevel>::new(),
            asks,
        ))
    };
    let ask = |at, qty| {
        MarketDataPacket::book_update(pair, BookUpdate::new(at, Side::Sell, 100.0, 0.0, qty))
    };
    for (index, packet) in [
        image(1, vec![FeedBookLevel::aggregate(101.0, 5.0)]),
        image(2, vec![FeedBookLevel::aggregate(100.5, 2.0)]),
        ask(3, 1.0),
        ask(4, 1.0),
        image(5, vec![]),
        image(6, vec![FeedBookLevel::aggregate(100.0, 2.0)]),
        ask(7, 3.0),
        MarketDataPacket::trade_update(pair, TradeUpdate::new(8, Side::Sell, 99.0, 8.0)),
        ask(9, 1.0),
    ]
    .iter()
    .enumerate()
    {
        let [a, b] = &mut shared;
        OrderBookExchangeSimulator::replay_level_batch(&mut [a, b], packet);
        assert_eq!(
            shared[0].shares_depth_with(&shared[1]),
            index != 4,
            "{pair} packet {index}"
        );
        for (i, sim) in separate.iter_mut().enumerate() {
            sim.on_market_data_packet(packet);
            let events = shared[i].poll_events();
            assert_eq!(events, sim.poll_events(), "{pair} packet {index}");
            assert_eq!(
                ahead(&shared[i], "bid"),
                ahead(sim, "bid"),
                "{pair} packet {index}"
            );
            if index == 0 {
                for case in [&mut shared[i], sim] {
                    case.submit_order(
                        2,
                        GenericOrder::new("bid", Side::Buy, 100.0 - i as f64, 4.0),
                    )
                    .unwrap();
                }
            }
            if index == 2 {
                assert_eq!(filled_quantities(&events).len(), usize::from(i == 0));
            }
        }
    }
}

#[test]
fn split_print_prior_fills_debt_preserves_same_price_fifo_for_late_joiner() {
    let mut sim = level_simulator(COINBASE);
    level_changes(
        &mut sim,
        MS,
        &[
            (Side::Buy, 99., 10.),
            (Side::Buy, 100., 10.),
            (Side::Sell, 102., 100.),
        ],
    );
    sim.submit_order(2 * MS, GenericOrder::new("o1_better", Side::Buy, 101., 10.))
        .unwrap();
    sim.submit_order(
        2 * MS,
        GenericOrder::new("o2_earlier", Side::Buy, 100., 10.),
    )
    .unwrap();
    level_changes(&mut sim, 3 * MS, &[(Side::Buy, 100., 0.)]);
    sim.submit_order(4 * MS, GenericOrder::new("o3_later", Side::Buy, 100., 10.))
        .unwrap();
    level_trade(&mut sim, 5 * MS, Side::Sell, 100., 20.);

    let fills = filled_quantities(&sim.poll_events());
    let o2: f64 = fills
        .iter()
        .filter(|(id, _)| id == "o2_earlier")
        .map(|(_, q)| *q)
        .sum();
    let o3: f64 = fills
        .iter()
        .filter(|(id, _)| id == "o3_later")
        .map(|(_, q)| *q)
        .sum();
    assert!(
        o3 <= 1e-9 || o2 >= 10.0 - 1e-9,
        "later same-price order o3_later must not leapfrog unfilled o2_earlier: {fills:?}"
    );
}

#[test]
fn book_leading_queue_drops_restore_per_drop_without_phantom_fill() {
    use monte_engine::MarketDataPacket;
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 100.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    for (ts, qty) in [
        (10_000_000, 50.0),
        (20_000_000, 100.0),
        (30_000_000, 50.0),
        (40_000_000, 0.0),
    ] {
        sim.on_market_data_packet(&MarketDataPacket::book_update(
            "COINBASE.BTCUSD",
            BookUpdate::new(ts, Side::Buy, 100.0, 0.0, qty),
        ));
    }
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(45_000_000, Side::Sell, 100.0, 50.0),
    );
    sim.advance_to(45_000_000);
    let fills = filled_quantities(&sim.poll_events());
    assert!(
        fills.is_empty(),
        "delayed print of 50 against Drop 1 (100 ahead) must not phantom-fill o1: {fills:?}"
    );
}

#[test]
fn book_leading_queue_drops_preserve_fifo_across_delayed_trades() {
    use monte_engine::MarketDataPacket;
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 100.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(10_000_000, Side::Buy, 100.0, 0.0, 50.0),
    ));
    sim.submit_order(15_000_000, GenericOrder::new("o2", Side::Buy, 100.0, 20.0))
        .unwrap();
    sim.advance_to(15_000_000);
    let _ = sim.poll_events();

    for (ts, qty) in [(20_000_000, 100.0), (30_000_000, 50.0), (40_000_000, 0.0)] {
        sim.on_market_data_packet(&MarketDataPacket::book_update(
            "COINBASE.BTCUSD",
            BookUpdate::new(ts, Side::Buy, 100.0, 0.0, qty),
        ));
    }
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(45_000_000, Side::Sell, 100.0, 50.0),
    );
    sim.advance_to(45_000_000);
    assert!(filled_quantities(&sim.poll_events()).is_empty());

    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(46_000_000, Side::Sell, 100.0, 60.0),
    );
    sim.advance_to(46_000_000);
    // The first print cleared 50 of the original 100 ahead. The next
    // 60 clear the remaining 50 and fill only 10 of the earlier order.
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("o1".into(), 10.)]
    );
    level_trade(&mut sim, 47 * MS, Side::Sell, 100., 50.);
    sim.advance_to(47 * MS);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("o1".into(), 40.), ("o2".into(), 10.)]
    );
}

#[test]
fn book_leading_shown_drops_and_queue_drops_stay_synchronized_across_window() {
    use monte_engine::MarketDataPacket;
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 150.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(10_000_000, Side::Buy, 100.0, 0.0, 100.0),
    ));
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(80_000_000, Side::Buy, 100.0, 0.0, 50.0),
    ));
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(120_000_000, Side::Sell, 100.0, 100.0),
    );
    sim.advance_to(120_000_000);
    let _ = sim.poll_events();
    let remaining_ahead = ahead(&sim, "o1").unwrap();
    assert!(
        (remaining_ahead - 50.0).abs() <= 1e-9,
        "ShownDrops and QueueDrops must stay synchronized across merged-window expiry; got ahead={remaining_ahead}"
    );
}

#[test]
fn book_leading_equal_timestamp_drops_preserve_per_drop_ratio() {
    use monte_engine::MarketDataPacket;
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 100.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    for qty in [50.0, 100.0, 50.0, 0.0] {
        sim.on_market_data_packet(&MarketDataPacket::book_update(
            "COINBASE.BTCUSD",
            BookUpdate::new(10_000_000, Side::Buy, 100.0, 0.0, qty),
        ));
    }
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(15_000_000, Side::Sell, 100.0, 50.0),
    );
    sim.advance_to(15_000_000);
    let fills = filled_quantities(&sim.poll_events());
    assert!(
        fills.is_empty(),
        "equal-timestamp drops must not blend ratios and phantom-fill o1: {fills:?}"
    );
}

#[test]
fn book_leading_expired_earlier_cutoff_expires_in_both_shown_and_queue_drops() {
    use monte_engine::MarketDataPacket;
    // O2 joins between Drop 1 (10ms) and Drop 2 (80ms). At 120ms, ShownDrops
    // expires Drop 1 from `earlier` (120 - 10 > 100ms) and matches Drop 2 (80ms).
    // QueueDrops on O1 must also expire Drop 1's cutoff group so O1 consumes
    // Drop 2 (0 ahead) rather than stale Drop 1 (50 ahead).
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 100.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    // Drop 1 (cutoff 1): 100 -> 50 (50 ahead removed -> o1.ahead = 50).
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(10_000_000, Side::Buy, 100.0, 0.0, 50.0),
    ));
    // O2 joins at 20ms, advancing next_order_sequence to cutoff 2.
    sim.submit_order(20_000_000, GenericOrder::new("o2", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(20_000_000);
    let _ = sim.poll_events();
    // Join behind (+50) then Drop 2 at 80ms (matches JoinsBehind -> 0 ahead).
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(30_000_000, Side::Buy, 100.0, 0.0, 100.0),
    ));
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(80_000_000, Side::Buy, 100.0, 0.0, 50.0),
    ));
    // Trade 50 at 120ms consumes live Drop 2 for both O1 and O2 (both ahead -> 0).
    // Subsequent trade 10 at 121ms must fill O1 (10.0), NOT O2!
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(120_000_000, Side::Sell, 100.0, 50.0),
    );
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(121_000_000, Side::Sell, 100.0, 10.0),
    );
    sim.advance_to(121_000_000);
    let fills = filled_quantities(&sim.poll_events());
    let o1: f64 = fills
        .iter()
        .filter(|(id, _)| id == "o1")
        .map(|(_, q)| *q)
        .sum();
    let o2: f64 = fills
        .iter()
        .filter(|(id, _)| id == "o2")
        .map(|(_, q)| *q)
        .sum();
    assert!(
        (o1 - 10.0).abs() <= 1e-9 && o2 <= 1e-9,
        "expired cutoff 1 must not desync O1 from O2; expected o1=10, o2=0, got {fills:?}"
    );
}

#[test]
fn book_leading_pre_order_burst_blocks_late_joiner_across_same_cutoff_window() {
    use monte_engine::MarketDataPacket;
    // Mirrors Polymarket's burst-window behavior (book_lead_ns = 50ms):
    // multiple drops arrive before our order joins (same cutoff sequence).
    // A delayed print within 50ms of the burst's latest drop must be absorbed
    // by the pre-order burst and must NOT fill the order that joined after.
    let mut sim = OrderBookExchangeSimulator::new(
        "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
        explicit_latencies(0, 0, 0),
    );
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
        vec![FeedBookLevel::aggregate(0.67, 100.0)],
        vec![FeedBookLevel::aggregate(0.69, 100.0)],
    ));
    // Two pre-order drops at 10ms (-40) and 45ms (-60 -> 0) share the same cutoff.
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
        BookUpdate::new(10_000_000, Side::Sell, 0.69, 0.0, 60.0),
    ));
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
        BookUpdate::new(45_000_000, Side::Sell, 0.69, 0.0, 0.0),
    ));
    // Order joins at 50ms after the burst emptied 0.69.
    sim.submit_order(
        50_000_000,
        GenericOrder::new("late_ask", Side::Sell, 0.69, 5.0),
    )
    .unwrap();
    sim.advance_to(50_000_000);
    let _ = sim.poll_events();
    // Delayed buy of 80 at 80ms (80 - 45 = 35ms <= 50ms, 80 - 10 = 70ms > 50ms)
    // is fully covered by the pre-order burst (100) and must not fill late_ask.
    sim.on_trade_update(
        &InstrumentId::from("POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172"),
        &TradeUpdate::new(80_000_000, Side::Buy, 0.69, 80.0),
    );
    sim.advance_to(80_000_000);
    assert!(
        filled_quantities(&sim.poll_events()).is_empty(),
        "pre-order burst must absorb delayed trade within book_lead_ns of burst end"
    );
}

#[test]
fn book_leading_exact_window_boundaries_and_partial_consumption() {
    use monte_engine::MarketDataPacket;
    // COINBASE.BTCUSD: book_lead_ns = 100ms (inclusive), drop_merge_ns = 100ms.
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 100.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    // Drop 1 at 10ms: 100 -> 60 (40 ahead removed -> ahead = 60).
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(10_000_000, Side::Buy, 100.0, 0.0, 60.0),
    ));
    // Partial trade of 15 at exact inclusive boundary 110ms (110 - 10 == 100ms):
    // restores 15, consumes 15 -> ahead remains 60.0 (25 of Drop 1 still pending).
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(110_000_000, Side::Sell, 100.0, 15.0),
    );
    sim.advance_to(110_000_000);
    let _ = sim.poll_events();
    assert!((ahead(&sim, "o1").unwrap() - 60.0).abs() <= 1e-9);

    // 1ns past boundary (110ms + 1ns): remaining 25 of Drop 1 has expired!
    // Trade of 20 is unseen -> ahead drops from 60.0 to 40.0.
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(110_000_001, Side::Sell, 100.0, 20.0),
    );
    sim.advance_to(110_000_001);
    let _ = sim.poll_events();
    assert!((ahead(&sim, "o1").unwrap() - 40.0).abs() <= 1e-9);
}

#[test]
fn book_leading_sustained_replenish_cancel_cycles_conserve_pending_volume() {
    use monte_engine::MarketDataPacket;
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 100.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 10.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    // 200 continuous replenish/cancel cycles (exceeding MAX_PENDING_DROPS = 64)
    // at 50ms spacing (< 100ms drop_merge_ns) without intervening trades.
    let mut ts = 10_000_000;
    for _ in 0..200 {
        ts += 25_000_000;
        sim.on_market_data_packet(&MarketDataPacket::book_update(
            "COINBASE.BTCUSD",
            BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 110.0),
        ));
        ts += 25_000_000;
        sim.on_market_data_packet(&MarketDataPacket::book_update(
            "COINBASE.BTCUSD",
            BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 100.0),
        ));
    }
    // All 200 cancels matched JoinsBehind (0 ahead removed), so ahead stays 100.0.
    // A delayed trade of 50 within book_lead_ns must advance ahead to 50.0 cleanly.
    ts += 10_000_000;
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(ts, Side::Sell, 100.0, 50.0),
    );
    sim.advance_to(ts);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
    assert!((ahead(&sim, "o1").unwrap() - 50.0).abs() <= 1e-9);
}

#[test]
fn book_leading_many_same_cutoff_drops_preserve_first_drop_ratio_without_phantom_fill() {
    use monte_engine::MarketDataPacket;
    // 66+ same-cutoff reductions within drop_merge_ns (100ms), starting with an
    // all-ahead drop (50/50) followed by all-behind JoinsBehind drops and a final
    // all-ahead drop. Must NOT fold Drop 1 with Drop 2 or phantom-fill o1 on a
    // delayed trade of 50 explaining Drop 1.
    let mut sim = OrderBookExchangeSimulator::new("COINBASE.BTCUSD", explicit_latencies(0, 0, 0));
    sim.on_book_snapshot(&BookSnapshot::new(
        1_000_000,
        "COINBASE.BTCUSD",
        vec![FeedBookLevel::aggregate(100.0, 100.0)],
        vec![FeedBookLevel::aggregate(101.0, 100.0)],
    ));
    sim.submit_order(2_000_000, GenericOrder::new("o1", Side::Buy, 100.0, 50.0))
        .unwrap();
    sim.advance_to(2_000_000);
    let _ = sim.poll_events();

    let mut ts = 10_000_000;
    // Drop 1: 100 -> 50 (all 50 ahead).
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 50.0),
    ));
    // Join +50, Drop 2: 100 -> 50 (all behind via JoinsBehind).
    ts += 50_000;
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 100.0),
    ));
    ts += 50_000;
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 50.0),
    ));
    // 63 more all-behind drops (+1 / -1) so total reductions = 66.
    for _ in 0..63 {
        ts += 10_000;
        sim.on_market_data_packet(&MarketDataPacket::book_update(
            "COINBASE.BTCUSD",
            BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 51.0),
        ));
        ts += 10_000;
        sim.on_market_data_packet(&MarketDataPacket::book_update(
            "COINBASE.BTCUSD",
            BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 50.0),
        ));
    }
    // Final drop (66th): 50 -> 0 (all 50 ahead).
    ts += 10_000;
    sim.on_market_data_packet(&MarketDataPacket::book_update(
        "COINBASE.BTCUSD",
        BookUpdate::new(ts, Side::Buy, 100.0, 0.0, 0.0),
    ));
    // Delayed trade of 50 explaining Drop 1 must not phantom-fill o1.
    ts += 1_000_000;
    sim.on_trade_update(
        &InstrumentId::from("COINBASE.BTCUSD"),
        &TradeUpdate::new(ts, Side::Sell, 100.0, 50.0),
    );
    sim.advance_to(ts);
    let fills = filled_quantities(&sim.poll_events());
    assert!(
        fills.is_empty(),
        "66 same-cutoff drops must preserve Drop 1's all-ahead ratio without phantom-filling o1: {fills:?}"
    );
}

#[test]
fn delayed_trade_cannot_use_a_later_cancellation_to_reach_our_bid() {
    for parts in [&[50.0][..], &[30.0, 20.0]] {
        let mut sim = level_simulator(COINBASE);
        level_changes(
            &mut sim,
            MS,
            &[(Side::Buy, 100., 100.), (Side::Sell, 101., 100.)],
        );
        sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 50.))
            .unwrap();
        sim.advance_to(2 * MS);
        sim.poll_events();

        // A join behind us disappears, then another 75 units leave the front.
        for (ms, qty) in [(10, 150.), (20, 100.), (30, 25.)] {
            level_changes(&mut sim, ms * MS, &[(Side::Buy, 100., qty)]);
        }
        assert_eq!(ahead(&sim, "bid"), Some(25.));
        for &qty in parts {
            level_trade(&mut sim, 40 * MS, Side::Sell, 100., qty);
        }
        sim.advance_to(40 * MS);
        assert!(filled_quantities(&sim.poll_events()).is_empty());
        assert_eq!(ahead(&sim, "bid"), Some(0.));

        // Of the next 75 units, 50 consume the remaining historical depth.
        level_trade(&mut sim, 41 * MS, Side::Sell, 100., 75.);
        sim.advance_to(41 * MS);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 25.)]
        );
    }
}

#[test]
fn kraken_futures_untimed_burst_consumes_depth_once() {
    let mut sim = bid_behind_five("KRAKEN.BTCUSDP");
    // Consecutive reductions less than 6 ms apart form one burst.
    for i in 0..200 {
        level_changes(&mut sim, (3 + i * 5) * MS, &[(Side::Buy, 100., 6.)]);
        level_changes(&mut sim, (4 + i * 5) * MS, &[(Side::Buy, 100., 5.)]);
    }
    assert_eq!(ahead(&sim, "bid"), Some(5.));
    level_trade(&mut sim, 1000 * MS, Side::Sell, 100., 6.);
    sim.advance_to(1000 * MS);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 1.)]
    );
}

#[test]
fn kraken_timed_deletion_between_untimed_drops_preserves_fifo() {
    let mut sim = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 100., 34.), (Side::Sell, 105., 3.)],
    );
    sim.submit_order(2 * MS, GenericOrder::new("first", Side::Buy, 100., 42.))
        .unwrap();
    sim.advance_to(2 * MS);
    sim.poll_events();
    // The first 20 units trade against the 34 ahead. The separate
    // timestamped deletion then empties the level before the late bid joins.
    level_changes(&mut sim, 3 * MS, &[(Side::Buy, 100., 54.)]);
    level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 34.)]);
    kraken_bid_level(&mut sim, 5, 5, 0.);
    sim.submit_order(6 * MS, GenericOrder::new("late", Side::Buy, 100., 1.))
        .unwrap();
    sim.advance_to(6 * MS);
    sim.poll_events();
    level_changes(&mut sim, 7 * MS, &[(Side::Buy, 100., 5.)]);
    level_changes(&mut sim, 8 * MS, &[(Side::Buy, 100., 0.)]);
    level_trade(&mut sim, 9 * MS, Side::Sell, 100., 25.);
    sim.advance_to(9 * MS);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("first".into(), 5.)]
    );
}

#[test]
fn kraken_untimed_trade_respects_intervening_timed_deletion() {
    let mut s = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut s,
        MS,
        &[(Side::Buy, 100., 100.), (Side::Sell, 105., 3.)],
    );
    s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 30.))
        .unwrap();
    s.advance_to(2 * MS);
    s.poll_events();
    level_changes(&mut s, 3 * MS, &[(Side::Buy, 100., 90.)]);
    kraken_bid_level(&mut s, 4, 4, 0.);
    level_changes(&mut s, 5 * MS, &[(Side::Buy, 100., 20.)]);
    level_changes(&mut s, 6 * MS, &[(Side::Buy, 100., 0.)]);
    level_trade(&mut s, 7 * MS, Side::Sell, 100., 30.);
    s.advance_to(7 * MS);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 20.)]
    );
}

#[test]
fn pendle_annual_taker_fee_is_bounded_by_pendles_own_maximum() {
    let mut config = OrderBookExchangeSimulatorConfig::new(0, 0);
    for bps in [0.0, 244.0, 500.0] {
        config.taker_fee_per_year_bps = Some(bps);
        assert!(config.validate().is_ok(), "{bps}");
    }
    for bps in [-1.0, 500.1, f64::NAN, f64::INFINITY] {
        config.taker_fee_per_year_bps = Some(bps);
        let error = config.validate().unwrap_err();
        assert!(error.to_string().contains("from 0 to 500 bps"), "{error}");
    }
}

#[test]
fn bullet_resting_order_fills_only_after_queue_ahead_trades() {
    let mut sim = bid_behind_five("BULLET.BTCUSDCP");
    level_trade(&mut sim, 3 * MS, Side::Sell, 100., 3.);
    sim.advance_to(3 * MS);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
    assert_eq!(ahead(&sim, "bid"), Some(2.));

    level_trade(&mut sim, 4 * MS, Side::Sell, 100., 3.5);
    sim.advance_to(4 * MS);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 1.5)]
    );
    assert_eq!(ahead(&sim, "bid"), Some(0.));
}

#[test]
fn bullet_trade_followed_by_book_change_moves_queue_once() {
    let mut sim = bid_behind_five("BULLET.BTCUSDCP");
    // Trade arrives ~50 ms before Bullet's 100 ms conflated depthUpdate.
    level_trade(&mut sim, 50 * MS, Side::Sell, 100., 3.);
    sim.advance_to(50 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(2.));

    // The subsequent depthUpdate confirms the level dropped from 5 to 2.
    level_changes(&mut sim, 100 * MS, &[(Side::Buy, 100., 2.)]);
    sim.advance_to(100 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(2.));
    assert!(filled_quantities(&sim.poll_events()).is_empty());
}

#[test]
fn bullet_cancel_ahead_moves_queue_by_model_share() {
    // Power model (default exponent = 2): 5 ahead out of 10 total -> share = (5/10)^2 = 0.25.
    // A 4-unit unexplained cancel removes 0.25 * 4 = 1.0 from ahead -> 4.0 ahead.
    let mut power_sim = bid_behind_five("BULLET.BTCUSDCP");
    level_changes(&mut power_sim, 3 * MS, &[(Side::Buy, 100., 10.)]);
    level_changes(&mut power_sim, 4 * MS, &[(Side::Buy, 100., 6.)]);
    power_sim.advance_to(4 * MS);
    assert_eq!(ahead(&power_sim, "bid"), Some(4.));

    // Risk-averse model: cancels come from behind first until remaining < ahead.
    let mut cfg = explicit_latencies(0, 0, 0);
    cfg.level_queue_model = LevelQueueModel::RiskAverse;
    let mut risk_sim = OrderBookExchangeSimulator::new("BULLET.BTCUSDCP", cfg);
    level_changes(
        &mut risk_sim,
        MS,
        &[(Side::Buy, 100., 5.), (Side::Sell, 105., 5.)],
    );
    risk_sim
        .submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    risk_sim.advance_to(2 * MS);
    risk_sim.poll_events();
    level_changes(&mut risk_sim, 3 * MS, &[(Side::Buy, 100., 10.)]);
    level_changes(&mut risk_sim, 4 * MS, &[(Side::Buy, 100., 6.)]);
    risk_sim.advance_to(4 * MS);
    assert_eq!(ahead(&risk_sim, "bid"), Some(5.));
}

#[test]
fn bullet_periodic_snapshot_keeps_queue_position() {
    let mut sim = bid_behind_five("BULLET.BTCUSDCP");
    // Advance queue to 3 ahead, then add 4 behind (total level = 7).
    level_trade(&mut sim, 50 * MS, Side::Sell, 100., 2.);
    level_changes(&mut sim, 100 * MS, &[(Side::Buy, 100., 7.)]);
    sim.advance_to(100 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(3.));

    // Bullet sends a full snapshot ~8 s later where 100.0 is unchanged at 7.
    sim.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        8_100 * MS,
        "BULLET.BTCUSDCP",
        vec![FeedBookLevel::aggregate(100., 7.)],
        vec![FeedBookLevel::aggregate(105., 5.)],
    )));
    sim.advance_to(8_100 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(3.));
    assert!(filled_quantities(&sim.poll_events()).is_empty());
}

#[test]
fn bullet_refill_within_one_update_keeps_queue_ahead() {
    let mut sim = level_simulator("BULLET.BTCUSDCP");
    sim.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        MS,
        "BULLET.BTCUSDCP",
        vec![FeedBookLevel::aggregate(100., 10.)],
        vec![FeedBookLevel::aggregate(105., 5.)],
    )));
    sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    sim.advance_to(2 * MS);
    sim.poll_events();
    assert_eq!(ahead(&sim, "bid"), Some(10.));

    // Trade removes 4; another maker refills 4 within the 100 ms conflation
    // window, so the 100 ms depthUpdate omits 100.0 (only touches ask 105.0).
    level_trade(&mut sim, 50 * MS, Side::Sell, 100., 4.);
    level_changes(&mut sim, 100 * MS, &[(Side::Sell, 105., 6.)]);
    sim.advance_to(100 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(6.));

    // Later periodic snapshot restates 100.0 at 10.0: the 4-unit refill joins
    // behind our resting order, keeping our queue ahead at 6.
    sim.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        8_100 * MS,
        "BULLET.BTCUSDCP",
        vec![FeedBookLevel::aggregate(100., 10.)],
        vec![FeedBookLevel::aggregate(105., 6.)],
    )));
    sim.advance_to(8_100 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(6.));

    // A 7-unit sell trade takes the 6 ahead and fills 1 of our order.
    level_trade(&mut sim, 8_150 * MS, Side::Sell, 100., 7.);
    sim.advance_to(8_150 * MS);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 1.)]
    );
}

/// A Bullet trade received at `at`, executed at chain time `venue`.
fn bullet_trade(
    sim: &mut OrderBookExchangeSimulator,
    at: Timestamp,
    venue: Timestamp,
    taker_side: Side,
    price: f64,
    quantity: f64,
) {
    let mut update = MarketDataUpdate::trade_update(
        sim.instrument().clone(),
        TradeUpdate::new(at, taker_side, price, quantity),
    );
    update.header.venue_timestamp_ns = Some(venue);
    sim.on_market_data_update(&update);
}

/// A Bullet delta received at `at`, netting every change up to chain time
/// `venue`.
fn bullet_delta(
    sim: &mut OrderBookExchangeSimulator,
    at: Timestamp,
    venue: Timestamp,
    changes: &[(Side, f64, f64)],
) {
    let changes = changes
        .iter()
        .map(|&(side, price, quantity)| BookUpdate::new(at, side, price, 0., quantity))
        .collect();
    let mut update = MarketDataUpdate::multi_level_book_update(
        sim.instrument().clone(),
        MultiLevelBookUpdate::new(at, changes),
    );
    update.header.venue_timestamp_ns = Some(venue);
    sim.on_market_data_update(&update);
}

/// Bids of 10 at 99 and 100, and asks of 10 at 105 and 106.
fn bullet_book() -> OrderBookExchangeSimulator {
    let mut sim = level_simulator("BULLET.BTCUSDCP");
    let levels = |prices: [f64; 2]| prices.map(|p| FeedBookLevel::aggregate(p, 10.)).to_vec();
    sim.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        MS,
        "BULLET.BTCUSDCP",
        levels([100., 99.]),
        levels([105., 106.]),
    )));
    sim
}

/// The quantity ahead of a new bid at `price`, sent at `at`.
fn bullet_joins_behind(
    sim: &mut OrderBookExchangeSimulator,
    at: Timestamp,
    id: &str,
    price: f64,
) -> Option<f64> {
    sim.submit_order(at, GenericOrder::new(id, Side::Buy, price, 1.))
        .unwrap();
    sim.advance_to(at);
    ahead(sim, id)
}

#[test]
fn bullet_new_order_joins_behind_a_refill_the_delta_leaves_out() {
    // The delta can share the trade's chain time or come after it.
    for delta_venue in [40 * MS, 90 * MS] {
        let mut sim = bullet_book();
        bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Sell, 100., 10.);
        assert_eq!(
            bullet_joins_behind(&mut sim, 60 * MS, "before", 100.),
            Some(0.)
        );
        // Another maker refills 10, so 100 has no net change.
        bullet_delta(&mut sim, 100 * MS, delta_venue, &[(Side::Sell, 106., 6.)]);
        assert_eq!(ahead(&sim, "before"), Some(0.));
        assert_eq!(
            bullet_joins_behind(&mut sim, 150 * MS, "after", 100.),
            Some(10.)
        );
        sim.poll_events();

        bullet_trade(&mut sim, 200 * MS, 190 * MS, Side::Sell, 100., 2.);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("before".into(), 1.)]
        );
    }
}

#[test]
fn bullet_trade_through_restores_better_levels_the_delta_leaves_out() {
    let mut sim = bullet_book();
    bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Sell, 99., 4.);
    bullet_delta(&mut sim, 100 * MS, 90 * MS, &[(Side::Sell, 106., 6.)]);
    assert_eq!(
        bullet_joins_behind(&mut sim, 150 * MS, "best", 100.),
        Some(10.)
    );
    assert_eq!(
        bullet_joins_behind(&mut sim, 150 * MS, "next", 99.),
        Some(10.)
    );
}

#[test]
fn bullet_post_only_order_is_rejected_by_a_refill_the_delta_leaves_out() {
    let mut sim = bullet_book();
    bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Buy, 105., 10.);
    bullet_delta(&mut sim, 100 * MS, 90 * MS, &[(Side::Buy, 99., 6.)]);
    sim.submit(SubmitOrderRequest {
        timestamp: 150 * MS,
        post_only: true,
        price: 105.,
        ..submit_request("bid", "BULLET.BTCUSDCP", Side::Buy)
    })
    .unwrap();
    bullet_delta(&mut sim, 1_200 * MS, 1_190 * MS, &[(Side::Buy, 99., 7.)]);
    assert!(sim.live_order(&InternalOrderId::from("bid")).is_none());
    assert!(sim.fill_log().is_empty());
    assert!(matches!(
        sim.poll_order_events().as_slice(),
        [OrderEvent::Rejected { .. }]
    ));
}

#[test]
fn bullet_delta_from_before_a_trade_keeps_the_trade_deducted() {
    // One stale delta leaves 100 out. The other names it, with 2 more that
    // joined before the trade.
    for (stale, left) in [((Side::Sell, 106., 6.), 4.), ((Side::Buy, 100., 12.), 6.)] {
        let mut sim = bullet_book();
        bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Sell, 100., 6.);
        bullet_delta(&mut sim, 55 * MS, 39 * MS, &[stale]);
        assert_eq!(
            bullet_joins_behind(&mut sim, 60 * MS, "bid", 100.),
            Some(left)
        );
    }
}

/// A Bullet snapshot received at `at` with 10 at every level of
/// [`bullet_book`], from chain time `venue`, or from the recorder if `None`.
fn bullet_snapshot(sim: &mut OrderBookExchangeSimulator, at: Timestamp, venue: Option<Timestamp>) {
    let levels = |prices: [f64; 2]| prices.map(|p| FeedBookLevel::aggregate(p, 10.)).to_vec();
    let mut update = MarketDataUpdate::book_snapshot(BookSnapshot::new(
        at,
        "BULLET.BTCUSDCP",
        levels([100., 99.]),
        levels([105., 106.]),
    ));
    update.header.venue_timestamp_ns = venue;
    sim.on_market_data_update(&update);
}

#[test]
fn bullet_snapshot_restores_only_the_trades_it_includes() {
    // A snapshot from before the trade, two that include it, and a recorder
    // image, which repeats the book from before the trade.
    for (venue, left) in [
        (Some(39 * MS), 8.),
        (Some(40 * MS), 10.),
        (Some(45 * MS), 10.),
        (None, 8.),
    ] {
        let mut sim = bullet_book();
        assert_eq!(
            bullet_joins_behind(&mut sim, 10 * MS, "resting", 100.),
            Some(10.)
        );
        bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Sell, 100., 2.);
        bullet_snapshot(&mut sim, 55 * MS, venue);
        assert_eq!(ahead(&sim, "resting"), Some(8.), "{venue:?}");
        assert_eq!(
            bullet_joins_behind(&mut sim, 60 * MS, "new", 100.),
            Some(left),
            "{venue:?}"
        );
    }
}

#[test]
fn bullet_snapshot_from_before_a_trade_leaves_a_traded_ask_hidden() {
    for venue in [Some(39 * MS), None] {
        let mut sim = bullet_book();
        bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Buy, 105., 10.);
        bullet_snapshot(&mut sim, 55 * MS, venue);
        sim.submit(SubmitOrderRequest {
            timestamp: 60 * MS,
            post_only: true,
            price: 105.,
            ..submit_request("bid", "BULLET.BTCUSDCP", Side::Buy)
        })
        .unwrap();
        // The update that includes the trade shows the ask gone.
        bullet_delta(&mut sim, 100 * MS, 90 * MS, &[(Side::Sell, 105., 0.)]);
        assert!(sim.live_order(&InternalOrderId::from("bid")).is_some());
        assert!(sim.fill_log().is_empty());
    }
}

#[test]
fn bullet_snapshot_after_a_gap_starts_without_earlier_trades() {
    for venue in [Some(39 * MS), None] {
        let mut sim = bullet_book();
        bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Sell, 100., 2.);
        sim.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
            52 * MS,
            "BULLET.BTCUSDCP",
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        )));
        bullet_snapshot(&mut sim, 55 * MS, venue);
        assert_eq!(
            bullet_joins_behind(&mut sim, 60 * MS, "bid", 100.),
            Some(10.)
        );
    }
}

#[test]
fn bullet_delta_between_two_trades_restores_only_the_first() {
    let mut sim = bullet_book();
    bullet_trade(&mut sim, 50 * MS, 40 * MS, Side::Sell, 100., 3.);
    bullet_trade(&mut sim, 90 * MS, 80 * MS, Side::Sell, 100., 2.);
    bullet_delta(&mut sim, 100 * MS, 70 * MS, &[(Side::Sell, 106., 6.)]);
    assert_eq!(
        bullet_joins_behind(&mut sim, 110 * MS, "bid", 100.),
        Some(8.)
    );
}

#[test]
fn bullet_cases_sharing_a_book_restore_a_refill_alike() {
    use monte_engine::MarketDataPacket;
    let mut cases = [bullet_book(), bullet_book()];
    let timed = |mut update: MarketDataUpdate, venue| {
        update.header.venue_timestamp_ns = Some(venue);
        MarketDataPacket::single(update)
    };
    let image = MarketDataPacket::book_snapshot(BookSnapshot::new(
        2 * MS,
        "BULLET.BTCUSDCP",
        vec![FeedBookLevel::aggregate(100., 10.)],
        vec![FeedBookLevel::aggregate(105., 10.)],
    ));
    let trade = MarketDataUpdate::trade_update(
        "BULLET.BTCUSDCP",
        TradeUpdate::new(50 * MS, Side::Sell, 100., 10.),
    );
    let delta = MarketDataUpdate::multi_level_book_update(
        "BULLET.BTCUSDCP",
        MultiLevelBookUpdate::new(
            100 * MS,
            vec![BookUpdate::new(100 * MS, Side::Sell, 105., 10., 6.)],
        ),
    );
    for packet in [image, timed(trade, 40 * MS), timed(delta, 90 * MS)] {
        let [a, b] = &mut cases;
        OrderBookExchangeSimulator::replay_level_batch(&mut [a, b], &packet);
    }
    assert!(cases[0].shares_depth_with(&cases[1]));
    for sim in &mut cases {
        assert_eq!(bullet_joins_behind(sim, 150 * MS, "bid", 100.), Some(10.));
    }
}

#[test]
fn bullet_feed_gap_does_not_create_fill() {
    let mut sim = bid_behind_five("BULLET.BTCUSDCP");
    // Empty snapshot invalidates the book on a pu mismatch or disconnect.
    sim.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        10 * MS,
        "BULLET.BTCUSDCP",
        Vec::<FeedBookLevel>::new(),
        Vec::<FeedBookLevel>::new(),
    )));
    // Trade during the gap must not fill resting orders.
    level_trade(&mut sim, 20 * MS, Side::Sell, 99., 10.);
    sim.advance_to(20 * MS);
    assert!(filled_quantities(&sim.poll_events()).is_empty());

    // Next nonempty snapshot reseeds the book and our order rejoins behind it.
    sim.on_market_data_update(&MarketDataUpdate::book_snapshot(BookSnapshot::new(
        30 * MS,
        "BULLET.BTCUSDCP",
        vec![FeedBookLevel::aggregate(100., 4.)],
        vec![FeedBookLevel::aggregate(105., 5.)],
    )));
    sim.advance_to(30 * MS);
    assert_eq!(ahead(&sim, "bid"), Some(4.));
    assert!(filled_quantities(&sim.poll_events()).is_empty());
}
