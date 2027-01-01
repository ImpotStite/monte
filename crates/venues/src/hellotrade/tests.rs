use super::HelloTradeNetwork;
use super::instrument::{Instrument, OrderUnits};
use super::live::{
    HelloTradeLiveConfig, RecoveryLimits, RestingHelloTradeOrders, spawn_live_venue,
    spawn_live_venue_with,
};
use super::orders::{CancelAction, HelloTradeOrders};
use super::signing::{HelloTradeSigner, OrderFields};
use crate::worker::{VenueEvent, wait_for_events};
use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FeeBps, FillLiquidity, OrderEvent, OrderRequest,
    RejectReason, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// HelloTrade's tier 0: free to make, 2 bps to take.
const HELLOTRADE_TIER_0: FeeBps = FeeBps::from_const_bps(0.0, 2.0);

/// Reference signatures for this key come from eth_account, an independent
/// EIP-712 and EIP-191 implementation.
const KEY: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
const ACCOUNT: &str = "0x19E7E376E7C213B7E7e7e46cc70A5dD086DAff2A";
/// 2026-09-21, inside the trader order ID range.
const NOW: Timestamp = 1_790_000_000_000_000_000;

fn signer() -> HelloTradeSigner {
    HelloTradeSigner::new(KEY, &HelloTradeNetwork::Mainnet.vault_domain()).unwrap()
}

/// BTC as the `instruments` channel listed it on 2026-09-21.
fn btc_metadata() -> Value {
    json!({
        "activityStatus": "ACTIVE", "fundingMax": "0.01", "fundingMin": "-0.01", "id": 4,
        "interestRate": "0.0001", "maxDepth": null, "maxLeverage": 40, "maxOrderValue": null,
        "maxQuantity": "1000000", "minQuantity": "0.00000001", "pricePrecision": 8,
        "quantityIncrement": "0.00000001", "quantityPrecision": 8, "quoteCurrency": "USDC",
        "storkIndex": "HELLO_BTC_I", "storkMark": "HELLO_BTC_M", "symbol": "BTC"
    })
}

fn btc_units() -> OrderUnits {
    OrderUnits::new("BTC", &Instrument::parse(&btc_metadata()).unwrap()).unwrap()
}

fn instrument() -> InstrumentId {
    InstrumentId::from("HELLOTRADE.BTCUSDCP")
}

fn orders() -> HelloTradeOrders {
    HelloTradeOrders::new(instrument(), btc_units(), signer(), HELLOTRADE_TIER_0, NOW)
}

fn submit(id: &str, side: Side, price: f64, quantity: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: NOW,
        internal_order_id: id.into(),
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument(),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only: true,
        reference_price: None,
    }
}

fn cancel(id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: NOW,
        internal_order_id: id.into(),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument(),
        side,
    }
}

fn report(kind: &str, trader_order_id: u64, fields: Value) -> Value {
    let mut report = json!({
        "type": "executionReport",
        "messageType": kind,
        "side": "Buy",
        "instrument": "BTC",
        "quantity": "0.015",
        "price": "65000.5",
        "eventTimestamp": 1_790_000_001_000_000_000u64,
        "traderOrderId": trader_order_id,
        "orderId": 9_001,
        "orderType": "Limit",
        "timeInForce": "GTC",
    });
    for (key, value) in fields.as_object().unwrap() {
        report[key] = value.clone();
    }
    report
}

fn executed(trader_order_id: u64, quantity: &str, remaining: &str, match_id: u64) -> Value {
    report(
        "Executed",
        trader_order_id,
        json!({
            "lastFilledQuantity": quantity, "lastFilledPrice": "65000.5",
            "remainingOpenQuantity": remaining, "makerTaker": "Maker", "matchId": match_id,
        }),
    )
}

fn parse_json(text: &str) -> Value {
    serde_json::from_str(text).expect("outgoing HelloTrade message is valid JSON")
}

/// Place a buy and return its trader order ID, with the placement acknowledged.
fn placed(orders: &mut HelloTradeOrders, id: &str) -> u64 {
    let placement = orders
        .submit(&submit(id, Side::Buy, 65000.5, 0.015), NOW)
        .unwrap();
    let message = parse_json(&placement.message);
    assert_eq!(
        message["traderOrderId"].as_u64(),
        Some(placement.trader_order_id)
    );
    let trader_order_id = placement.trader_order_id;
    let reaction = orders
        .on_message(
            &json!({"type": "orderPlaced", "traderOrderId": trader_order_id, "orderId": 9_001}),
            NOW,
        )
        .unwrap();
    assert!(reaction.events.is_empty() && reaction.send.is_empty());
    trader_order_id
}

fn events(orders: &mut HelloTradeOrders, message: Value) -> Vec<OrderEvent> {
    orders
        .on_message(&message, NOW)
        .unwrap()
        .events
        .into_iter()
        .map(|event| event.event)
        .collect()
}

#[test]
fn signs_orders_cancels_and_messages_as_eth_account_does() {
    let signer = signer();
    assert_eq!(signer.account_hex(), ACCOUNT);

    let order = signer
        .order(&OrderFields {
            market: 4,
            size: -1_500_000,
            limit_price: 65_000_500_000_000_000_000_000,
            nonce: 1_790_000_000_000,
            deadline: 1_792_592_000,
        })
        .unwrap()
        .to_json();
    assert_eq!(
        order["sig"],
        "0x6819c1e30f48a7fb8b86416203a58a5ccc90a56a503df1942c4828e952b9c68e\
         2dfc3a75d97541d919b567847834f0daca1fa88f143f3e71afae2dca7d437a291c"
    );
    // The type byte, then the struct as eth_abi encodes it.
    assert_eq!(
        order["payload"],
        "0x00\
         00000000000000000000000019e7e376e7c213b7e7e7e46cc70a5dd086daff2a\
         0000000000000000000000000000000000000000000000000000000000000004\
         ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe91ca0\
         000000000000000000000000000000000000000000000dc3af257a975a520000\
         000000000000000000000000000000000000000000000000000001a0c4506c00\
         000000000000000000000000000000000000000000000000000000006ad8c880\
         0000000000000000000000000000000000000000000000000000000000000000"
    );

    let cancel = signer
        .cancel(4, 2_283_456_789, 1_790_000_000_001, 1_790_007_200)
        .unwrap()
        .to_json();
    assert_eq!(
        cancel["sig"],
        "0xdcd861ad8e53f75f4c38b00d6b9c62682cf69ec1a18ab916a51788341f6ff58f\
         2b9aa614fd664569c5ceee02647fe700a95d39ab5e793d63eef8fb94b4a9b8c61b"
    );
    assert!(cancel["payload"].as_str().unwrap().starts_with("0x01"));

    let simple = signer
        .simple(1_790_000_000_002, 1_790_000_300)
        .unwrap()
        .to_json();
    assert_eq!(
        simple["sig"],
        "0xa724c46b39d113268fd529e871c8824c7904f48a79f063fa37ed4c0408efc54b\
         7176331576a058ea31cee6bbf8403a786e83abf2591eb95b1d2973de246072c21c"
    );
    assert_eq!(simple["payload"].as_str().unwrap().len(), 2 + 2 + 3 * 64);
}

#[test]
fn units_write_orders_exactly_or_refuse_them() {
    let units = btc_units();
    assert_eq!(units.market, 4);
    let price = units.price(65000.5).unwrap();
    assert_eq!(units.price_text(price), "65000.5");
    assert_eq!(units.signed_price(price), 65_000_500_000_000_000_000_000);
    assert_eq!(units.quantity_text(units.quantity(0.015).unwrap()), "0.015");
    assert_eq!(units.quantity_text(units.quantity(2.0).unwrap()), "2");

    assert!(units.price(65000.123456789).is_err());
    assert!(units.price(0.0).is_err());
    assert!(units.quantity(0.000000001).is_err());
    assert!(units.quantity(f64::NAN).is_err());
    assert!(units.check_tick_size(0.5).is_ok());
    assert!(units.check_tick_size(0.000000001).is_err());

    let active = Instrument::parse(&btc_metadata()).unwrap();
    for bad in ["", "BTC\"USD", "BTC\\USD", "BTC USD", "BTC€"] {
        assert!(
            OrderUnits::new(bad, &active).is_err(),
            "expected {bad:?} to fail"
        );
    }

    let mut archived = active;
    archived.activity_status = "DISABLED".into();
    assert!(OrderUnits::new("BTC", &archived).is_err());
}

#[test]
fn quantities_follow_the_increment_and_minimum() {
    let mut metadata = btc_metadata();
    metadata["quantityPrecision"] = json!(5);
    metadata["minQuantity"] = json!("0.001");
    metadata["quantityIncrement"] = json!("0.0005");
    let units = OrderUnits::new("BTC", &Instrument::parse(&metadata).unwrap()).unwrap();
    assert!(units.quantity(0.0015).is_ok());
    assert!(
        units
            .quantity(0.0012)
            .unwrap_err()
            .contains("multiple of 0.0005")
    );
    assert!(
        units
            .quantity(0.0005)
            .unwrap_err()
            .contains("below the minimum 0.001")
    );
}

#[test]
fn submits_a_signed_post_only_limit_order() {
    let mut orders = orders();
    let message = parse_json(
        &orders
            .submit(&submit("o1", Side::Sell, 65000.5, 0.015), NOW)
            .unwrap()
            .message,
    );
    assert_eq!(message["type"], "placeOrder");
    // Centiseconds since 2026-01-01.
    assert_eq!(message["traderOrderId"], 2_277_440_000u64);
    assert_eq!(message["orderType"], "Limit");
    assert_eq!(message["side"], "Sell");
    assert_eq!(message["instrument"], "BTC");
    assert_eq!(message["quantity"], "0.015");
    assert_eq!(message["limitPrice"], "65000.5");
    assert_eq!(message["timeInForce"], "GTC");
    assert_eq!(message["marginMode"], "Cross");
    assert_eq!(message["instructions"], json!(["PostOnly"]));
    let payload = message["signature"]["payload"].as_str().unwrap();
    // Sell: a negative size; a 30-day deadline.
    assert!(payload.contains("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe91ca0"));
    assert!(payload.contains(&format!("{:064x}", 1_790_000_000 + 30 * 86_400)));

    // Each order gets the next ID, even within one centisecond.
    let next = parse_json(
        &orders
            .submit(&submit("o2", Side::Buy, 65000.0, 0.015), NOW)
            .unwrap()
            .message,
    );
    assert_eq!(next["traderOrderId"], 2_277_440_001u64);

    let mut ioc = submit("o3", Side::Buy, 65000.0, 0.015);
    ioc.time_in_force = TimeInForce::Ioc;
    assert!(
        orders
            .submit(&ioc, NOW)
            .unwrap_err()
            .message()
            .contains("post-only")
    );
    ioc.post_only = false;
    let ioc = parse_json(&orders.submit(&ioc, NOW).unwrap().message);
    assert_eq!(ioc["timeInForce"], "IOC");
    assert!(ioc.get("instructions").is_none());

    assert!(
        orders
            .submit(&submit("o4", Side::Buy, 65000.123456789, 0.015), NOW)
            .is_err()
    );
    assert!(
        orders
            .submit(&submit("o1", Side::Buy, 65000.0, 0.015), NOW)
            .is_err()
    );
}

#[test]
fn reports_accept_fill_and_end_an_order() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    assert!(matches!(
        events(&mut orders, report("Add", id, json!({}))).as_slice(),
        [OrderEvent::Accepted { internal_order_id, venue_order_id, timestamp, .. }]
            if internal_order_id.as_str() == "o1"
                && venue_order_id.as_str() == "9001"
                && *timestamp == 1_790_000_001_000_000_000
    ));

    let fill = events(&mut orders, executed(id, "0.005", "0.01", 77));
    assert!(matches!(
        fill.as_slice(),
        [OrderEvent::Filled { fill_id, liquidity: FillLiquidity::Passive, side: Side::Buy, price, quantity, fee_quote, .. }]
            if fill_id == "77" && *price == 65000.5 && *quantity == 0.005 && *fee_quote == 0.0
    ));
    assert!(orders.has_open_orders());

    let mut taker = executed(id, "0.01", "0", 78);
    taker["makerTaker"] = json!("Taker");
    let fill = events(&mut orders, taker);
    assert!(matches!(
        fill.as_slice(),
        [OrderEvent::Filled { liquidity: FillLiquidity::Aggressive, fee_quote, .. }]
            if (*fee_quote - 65000.5 * 0.01 * 0.0002).abs() < 1e-12
    ));
    assert!(!orders.has_open_orders());

    // A late cancel reply about the filled order changes nothing.
    let late =
        json!({"type": "error", "code": 4041, "message": "Order not found", "traderOrderId": id});
    assert!(events(&mut orders, late).is_empty());
}

#[test]
fn a_first_fill_also_accepts_the_order() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    assert!(matches!(
        events(&mut orders, executed(id, "0.015", "0", 77)).as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Filled { .. }]
    ));
}

/// A report without its `eventTimestamp` is stamped on our clock, with no
/// venue time, rather than at the epoch.
#[test]
fn a_report_without_its_time_is_stamped_on_our_clock() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    let mut added = report("Add", id, json!({}));
    added.as_object_mut().unwrap().remove("eventTimestamp");
    let reaction = orders.on_message(&added, NOW).unwrap();
    assert!(matches!(
        reaction.events.as_slice(),
        [VenueEvent { event: OrderEvent::Accepted { timestamp, .. }, venue_ts: None, .. }]
            if *timestamp == NOW
    ));
}

#[test]
fn cancels_name_the_trader_order_id_and_end_on_the_report() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, report("Add", id, json!({})));
    let CancelAction::Send(message) = orders.cancel(&cancel("o1", Side::Buy), NOW) else {
        panic!("cancel not sent");
    };
    let message = parse_json(&message);
    assert_eq!(message["type"], "cancelOrder");
    assert_eq!(message["traderOrderId"], id);
    assert_eq!(message["instrument"], "BTC");
    // The signed order ID is the one the request names.
    assert!(
        message["signature"]["payload"]
            .as_str()
            .unwrap()
            .contains(&format!("{id:064x}"))
    );
    // A repeat waits on the first.
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy), NOW),
        CancelAction::Deferred
    );

    let reaction = orders
        .on_message(&json!({"type": "orderCanceled", "traderOrderId": id}), NOW)
        .unwrap();
    assert!(reaction.events.is_empty());
    assert!(matches!(
        events(&mut orders, report("Cancelled", id, json!({"cancelReason": "User requested"}))).as_slice(),
        [OrderEvent::CancelAccepted { internal_order_id, .. }] if internal_order_id.as_str() == "o1"
    ));
    assert!(matches!(
        orders.cancel(&cancel("o1", Side::Buy), NOW),
        CancelAction::Refused(_)
    ));
}

/// A graceful shutdown's cancels go as one `cancelAll`; each order still ends
/// on its own report. An order still placing waits to send its own cancel,
/// and a cancel already sent stands.
#[test]
fn shutdown_cancels_go_as_one_cancel_all() {
    let mut orders = orders();
    let resting = placed(&mut orders, "o1");
    events(&mut orders, report("Add", resting, json!({})));
    let cancelling = placed(&mut orders, "o2");
    events(&mut orders, report("Add", cancelling, json!({})));
    assert!(matches!(
        orders.cancel(&cancel("o2", Side::Buy), NOW),
        CancelAction::Send(_)
    ));
    let placing = orders
        .submit(&submit("o3", Side::Buy, 65000.5, 0.015), NOW)
        .unwrap()
        .trader_order_id;

    let (message, rejected) = orders.cancel_all_of(
        &[
            cancel("o1", Side::Buy),
            cancel("o2", Side::Buy),
            cancel("o3", Side::Buy),
            cancel("gone", Side::Buy),
        ],
        NOW,
    );
    let batch = message.expect("cancelAll sent");
    assert_eq!(batch.covered.len(), 1);
    assert_eq!(batch.covered[0].as_str(), "o1");
    let message = parse_json(&batch.message);
    assert_eq!(message["type"], "cancelAll");
    assert_eq!(message["targetScope"], "Instrument");
    assert_eq!(message["instrument"], "BTC");
    assert!(matches!(
        rejected.as_slice(),
        [OrderEvent::CancelRejected { internal_order_id, reason: RejectReason::OrderNotLive(_), .. }]
            if internal_order_id.as_str() == "gone"
    ));

    // The reply names no order; each report ends its order as requested.
    assert!(events(&mut orders, json!({"type": "massCanceled", "numberOfOrders": 2, "instrument": "BTC", "targetScope": "Instrument"})).is_empty());
    for (id, name) in [(resting, "o1"), (cancelling, "o2")] {
        assert!(matches!(
            events(&mut orders, report("Cancelled", id, json!({"cancelReason": "User requested"}))).as_slice(),
            [OrderEvent::CancelAccepted { internal_order_id, .. }] if internal_order_id.as_str() == name
        ));
    }
    // The order still placing sends its own cancel once acknowledged.
    let reaction = orders
        .on_message(
            &json!({"type": "orderPlaced", "traderOrderId": placing, "orderId": 9_002}),
            NOW,
        )
        .unwrap();
    assert!(
        matches!(reaction.send.as_slice(), [(_, cancel)] if parse_json(cancel)["traderOrderId"] == placing)
    );

    // Nothing left to cancel sends nothing.
    let (message, rejected) = orders.cancel_all_of(&[cancel("o3", Side::Buy)], NOW);
    assert!(message.is_none() && rejected.is_empty());
}

#[test]
fn a_cancel_before_the_placement_reply_waits_for_it() {
    let mut orders = orders();
    let id = orders
        .submit(&submit("o1", Side::Buy, 65000.5, 0.015), NOW)
        .unwrap()
        .trader_order_id;
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy), NOW),
        CancelAction::Deferred
    );
    let reaction = orders
        .on_message(
            &json!({"type": "orderPlaced", "traderOrderId": id, "orderId": 9_001}),
            NOW,
        )
        .unwrap();
    assert!(
        matches!(reaction.send.as_slice(), [(_, cancel)] if parse_json(cancel)["type"] == "cancelOrder")
    );

    // A report shows the placement was processed, even if its reply is late.
    orders
        .submit(&submit("o3", Side::Buy, 65000.5, 0.015), NOW)
        .unwrap();
    let late = id + 1;
    assert_eq!(
        orders.cancel(&cancel("o3", Side::Buy), NOW),
        CancelAction::Deferred
    );
    let reaction = orders
        .on_message(&report("Add", late, json!({})), NOW)
        .unwrap();
    // A report's events carry its `eventTimestamp` as the venue's time.
    assert!(matches!(
        reaction.events.as_slice(),
        [VenueEvent { event: OrderEvent::Accepted { timestamp, .. }, venue_ts, .. }]
            if *timestamp == 1_790_000_001_000_000_000 && *venue_ts == Some(*timestamp)
    ));
    assert!(
        matches!(reaction.send.as_slice(), [(_, cancel)] if parse_json(cancel)["traderOrderId"] == late)
    );

    // A placement that fails takes its waiting cancel with it.
    orders
        .submit(&submit("o2", Side::Buy, 65000.5, 0.015), NOW)
        .unwrap();
    assert_eq!(
        orders.cancel(&cancel("o2", Side::Buy), NOW),
        CancelAction::Deferred
    );
    let error = json!({"type": "error", "code": 4100, "message": "Insufficient margin", "traderOrderId": id + 2});
    let reaction = orders.on_message(&error, NOW).unwrap();
    assert!(reaction.send.is_empty());
    // An error reply has no venue time.
    assert!(matches!(
        reaction.events.as_slice(),
        [VenueEvent { event: OrderEvent::Rejected { internal_order_id, reason, .. }, venue_ts: None, .. }]
            if internal_order_id.as_str() == "o2"
                && matches!(reason, RejectReason::VenueError(text) if text.contains("4100"))
    ));
}

#[test]
fn a_crossing_post_only_order_is_rejected() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    let cancelled = report(
        "Cancelled",
        id,
        json!({"cancelReason": "PostOnly", "remainingOpenQuantity": "0"}),
    );
    assert!(matches!(
        events(&mut orders, cancelled).as_slice(),
        [OrderEvent::Rejected { internal_order_id, .. }] if internal_order_id.as_str() == "o1"
    ));
    assert!(!orders.has_open_orders());
}

#[test]
fn a_cancel_the_strategy_did_not_ask_for_expires_the_order() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, report("Add", id, json!({})));
    let cancelled = report(
        "Cancelled",
        id,
        json!({"cancelReason": "SelfTradePrevention"}),
    );
    assert!(matches!(
        events(&mut orders, cancelled).as_slice(),
        [OrderEvent::Expired { .. }]
    ));
}

#[test]
fn a_failed_cancel_is_rejected_unless_the_order_already_left() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, report("Add", id, json!({})));
    for (code, message) in [
        (4029, "Rate limit exceeded"),
        (4035, "Sustained request rate exceeded"),
    ] {
        orders.cancel(&cancel("o1", Side::Buy), NOW);
        let rate_limited =
            json!({"type": "error", "code": code, "message": message, "traderOrderId": id});
        assert!(matches!(
            events(&mut orders, rate_limited).as_slice(),
            [OrderEvent::CancelRejected { reason: RejectReason::RateLimited(text), .. }]
                if *text == format!("HelloTrade error {code}: {message}")
        ));
    }

    orders.cancel(&cancel("o1", Side::Buy), NOW);
    let gone =
        json!({"type": "error", "code": 4041, "message": "Order not found", "traderOrderId": id});
    assert!(events(&mut orders, gone).is_empty());
    // The fill that raced the cancel ends the order.
    assert!(matches!(
        events(&mut orders, executed(id, "0.015", "0", 77)).as_slice(),
        [OrderEvent::Filled { .. }]
    ));
}

#[test]
fn reports_whose_message_is_an_object_parse() {
    let mut orders = orders();
    // The reply to the leverage update sent at startup, as HelloTrade sends it.
    let leverage = r#"{"type":"executionReport","messageType":"UpdateLeverage","id":59795110114919,"message":{"messageType":"updateLeverage","leverage":5,"instrument":"BTC","status":"settled","signature":{"sig":"0x01","payload":"0x02"},"transactionHash":"0x03"},"eventTimestamp":1796707411969691687}"#;
    let reaction = orders.on_text(leverage, NOW).unwrap();
    assert!(reaction.events.is_empty() && reaction.send.is_empty());

    let liquidation =
        r#"{"type":"executionReport","messageType":"Liquidation","message":{"instrument":"BTC"}}"#;
    let error = orders.on_text(liquidation, NOW).unwrap_err();
    assert!(
        error.message().contains(r#"{"instrument":"BTC"}"#),
        "{}",
        error.message()
    );

    // An error's text is unescaped before it is matched and reported.
    let unattributed = r#"{"type":"error","code":4003,"message":"Not \"authenticated\""}"#;
    let error = orders.on_text(unattributed, NOW).unwrap_err();
    assert!(
        error.message().contains(r#"Not "authenticated""#),
        "{}",
        error.message()
    );
}

#[test]
fn what_the_order_state_cannot_explain_is_fatal() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, report("Add", id, json!({})));

    let foreign = executed(5, "0.015", "0", 77);
    assert!(orders.on_message(&foreign, NOW).is_err());
    // Nothing says what size or price a trade it never reported had.
    assert!(orders.on_message(&trade_cancel(77), NOW).is_err());
    let liquidation =
        json!({"type": "executionReport", "messageType": "Liquidation", "message": {}});
    assert!(orders.on_message(&liquidation, NOW).is_err());
    let unattributed = json!({"type": "error", "code": 4003, "message": "Not authenticated"});
    assert!(orders.on_message(&unattributed, NOW).is_err());
    let mut wrong_side = executed(id, "0.005", "0.01", 78);
    wrong_side["side"] = json!("Sell");
    assert!(orders.on_message(&wrong_side, NOW).is_err());

    // Other instruments and account events are not this strategy's business.
    let mut other = executed(5, "1", "0", 79);
    other["instrument"] = json!("ETH");
    assert!(events(&mut orders, other).is_empty());
    let funding = json!({"type": "executionReport", "messageType": "FundingRates", "message": {}});
    assert!(events(&mut orders, funding).is_empty());
}

/// A `TradeCancel` as HelloTrade documents it, for a trade of 0.005.
fn trade_cancel(match_id: u64) -> Value {
    json!({
        "type": "executionReport", "messageType": "TradeCancel", "side": "Buy",
        "instrument": "BTC", "quantity": "0.005", "price": "65000.5",
        "eventTimestamp": 1_790_000_002_000_000_000u64, "traderOrderId": 1, "orderId": 9_001,
        "matchId": match_id, "tradeType": "Matched",
    })
}

#[test]
fn a_cancelled_trade_takes_its_fill_back_once() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, executed(id, "0.005", "0.01", 77));
    events(&mut orders, executed(id, "0.004", "0.006", 78));
    assert_eq!(orders.position(), 900_000);

    let reaction = orders.on_message(&trade_cancel(77), NOW).unwrap();
    assert!(reaction.send.is_empty());
    assert!(matches!(
        &reaction.events[..],
        [event] if matches!(&event.event, OrderEvent::FillReversed {
            internal_order_id, fill_id, side: Side::Buy, price, quantity, ..
        } if internal_order_id.as_str() == "o1" && fill_id == "77"
            && *price == 65000.5 && *quantity == 0.005)
    ));
    assert_eq!(orders.position(), 400_000);

    // A repeat of either report changes nothing.
    assert_eq!(
        orders.on_message(&trade_cancel(77), NOW).unwrap(),
        Default::default()
    );
    assert!(events(&mut orders, executed(id, "0.005", "0.01", 77)).is_empty());
    assert_eq!(orders.position(), 400_000);

    // An order that has since ended is still known.
    events(&mut orders, report("Cancelled", id, json!({})));
    assert!(!orders.has_open_orders());
    assert_eq!(events(&mut orders, trade_cancel(78)).len(), 1);
    assert_eq!(orders.position(), 0);

    // Another instrument's cancelled trade is not this strategy's business.
    let mut other = trade_cancel(5);
    other["instrument"] = json!("ETH");
    assert!(events(&mut orders, other).is_empty());
}

/// The order book does not change, so the order goes on filling what it had
/// left, and its history counts the cancelled trade.
#[test]
fn an_order_fills_on_after_a_cancelled_trade() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, executed(id, "0.005", "0.01", 77));
    events(&mut orders, trade_cancel(77));
    assert!(orders.has_open_orders());
    events(&mut orders, executed(id, "0.004", "0.006", 78));
    assert_eq!(orders.position(), 400_000);

    // 0.002 more filled while the reports were lost.
    let ended = history(id, "Cancelled", "0.011", "65000.5", "0");
    let settled = orders.settle(id, &ended, NOW).unwrap().unwrap();
    assert!(
        matches!(
            settled.as_slice(),
            [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 0.002
        ),
        "{settled:?}"
    );
    assert_eq!(orders.position(), 600_000);
}

#[test]
fn a_cancelled_trade_that_does_not_match_its_fill_is_fatal() {
    for (field, value, ok) in [
        ("side", "Sell", false),
        ("quantity", "0.004", false),
        // The whole order's quantity, as a fill's report has it.
        ("quantity", "0.015", true),
    ] {
        let mut orders = orders();
        let id = placed(&mut orders, "o1");
        events(&mut orders, executed(id, "0.005", "0.01", 77));
        let mut report = trade_cancel(77);
        report[field] = json!(value);
        assert_eq!(
            orders.on_message(&report, NOW).is_ok(),
            ok,
            "{field} {value}"
        );
        assert_eq!(orders.position(), if ok { 0 } else { 500_000 });
    }
}

/// An order's record in the REST order history.
fn history(
    trader_order_id: u64,
    status: &str,
    filled: &str,
    average: &str,
    remaining: &str,
) -> Value {
    json!({
        "orderId": 9_001, "traderOrderId": trader_order_id, "instrument": "BTC",
        "status": status, "side": "Buy", "price": "65000.5", "quantity": "0.015",
        "filledQuantity": filled, "filledPrice": average, "remainingOpenQuantity": remaining,
    })
}

#[test]
fn settling_reports_the_missed_fills_at_their_average_price() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, executed(id, "0.005", "0.01", 77));
    assert_eq!(orders.position(), 500_000);

    // The history lags: an order it still shows live is read again later.
    let resting = history(id, "Active", "0.005", "65000.5", "0.01");
    assert_eq!(orders.settle(id, &resting, NOW).unwrap(), None);
    let partly = history(id, "Executed", "0.008", "65000.5", "0.007");
    assert_eq!(orders.settle(id, &partly, NOW).unwrap(), None);

    // 0.005 more filled while the reports were lost; with the 0.005 at
    // 65000.5 already reported, an average of 65000 puts it at 64999.5.
    let ended = history(id, "Cancelled", "0.01", "65000", "0");
    let settled = orders.settle(id, &ended, NOW).unwrap().unwrap();
    assert!(
        matches!(
            settled.as_slice(),
            [
                OrderEvent::Filled { internal_order_id, fill_id, liquidity: FillLiquidity::Passive, side: Side::Buy, price, quantity, fee_quote, .. },
                OrderEvent::Expired { .. },
            ] if internal_order_id.as_str() == "o1"
                && fill_id == &format!("settled:{id}:1000000")
                && (*price - 64999.5).abs() < 1e-6
                && *quantity == 0.005
                && *fee_quote == 0.0
        ),
        "{settled:?}"
    );
    assert_eq!(orders.position(), 1_000_000);
    assert!(!orders.has_open_orders());
}

#[test]
fn settling_charges_fees_in_basis_points() {
    let fees = FeeBps::new(-0.5, 2.0).unwrap();
    let mut orders = HelloTradeOrders::new(instrument(), btc_units(), signer(), fees, NOW);

    // Non-post-only order settled with missed fill pays taker bps (not raw taker rate).
    let mut crossing = submit("o1", Side::Buy, 65000.0, 0.01);
    crossing.post_only = false;
    let taker_id = orders.submit(&crossing, NOW).unwrap().trader_order_id;
    let record = history(taker_id, "Executed", "0.01", "65000", "0");
    let settled = orders.settle(taker_id, &record, NOW).unwrap().unwrap();
    // Notional = 650.0 USDC, 2.0 bps = 0.13 USDC.
    assert!(
        matches!(
            settled.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled {
                    liquidity: FillLiquidity::Unknown,
                    fee_quote,
                    ..
                },
            ] if (*fee_quote - 0.13).abs() < 1e-12
        ),
        "{settled:?}"
    );

    // Post-only order settled with missed fill receives maker bps (rebate here).
    let passive_id = orders
        .submit(&submit("o2", Side::Buy, 65000.0, 0.01), NOW)
        .unwrap()
        .trader_order_id;
    let record = history(passive_id, "Executed", "0.01", "65000", "0");
    let settled = orders.settle(passive_id, &record, NOW).unwrap().unwrap();
    // Notional = 650.0 USDC, -0.5 bps = -0.0325 USDC.
    assert!(
        matches!(
            settled.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled {
                    liquidity: FillLiquidity::Passive,
                    fee_quote,
                    ..
                },
            ] if (*fee_quote - (-0.0325)).abs() < 1e-12
        ),
        "{settled:?}"
    );
}

#[test]
fn settling_ends_an_order_as_the_strategy_asked_or_by_its_last_fill() {
    let mut orders = orders();
    let cancelled = placed(&mut orders, "o1");
    events(&mut orders, report("Add", cancelled, json!({})));
    assert!(matches!(
        orders.cancel(&cancel("o1", Side::Buy), NOW),
        CancelAction::Send(_)
    ));
    let record = history(cancelled, "Cancelled", "0", "0", "0");
    assert!(matches!(
        orders
            .settle(cancelled, &record, NOW)
            .unwrap()
            .unwrap()
            .as_slice(),
        [OrderEvent::CancelAccepted { .. }]
    ));

    // Placed but never acknowledged, then fully filled in the gap.
    let filled = placed(&mut orders, "o2");
    let record = history(filled, "Executed", "0.015", "65000.5", "0");
    assert!(matches!(
        orders.settle(filled, &record, NOW).unwrap().unwrap().as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity, .. }] if *quantity == 0.015
    ));
    assert_eq!(orders.position(), 1_500_000);

    let crossed = placed(&mut orders, "o3");
    let mut record = history(crossed, "Cancelled", "0", "0", "0");
    record["cancelReason"] = json!("PostOnly");
    assert!(matches!(
        orders.settle(crossed, &record, NOW).unwrap().unwrap().as_slice(),
        [OrderEvent::Rejected { reason, .. }] if reason.message().contains("post-only")
    ));
}

#[test]
fn settling_refuses_a_history_that_contradicts_the_reports() {
    let mut orders = orders();
    let id = placed(&mut orders, "o1");
    events(&mut orders, executed(id, "0.005", "0.01", 77));
    let record = history(id, "Cancelled", "0.004", "65000.5", "0");
    assert!(orders.settle(id, &record, NOW).is_err());
}

#[test]
fn an_order_the_history_never_shows_was_lost_only_if_unacknowledged() {
    let mut orders = orders();
    let unacknowledged = orders
        .submit(&submit("o1", Side::Buy, 65000.5, 0.015), NOW)
        .unwrap()
        .trader_order_id;
    assert!(matches!(
        orders.lose(unacknowledged, NOW).unwrap(),
        OrderEvent::Rejected { internal_order_id, .. } if internal_order_id.as_str() == "o1"
    ));

    let acknowledged = placed(&mut orders, "o2");
    assert!(orders.lose(acknowledged, NOW).is_err());
}

#[test]
fn reads_the_position_from_the_account_summary() {
    let orders = orders();
    let summary = json!({"assetPositions": [
        {"instrument": "ETH", "szi": "3"},
        {"instrument": "BTC", "szi": "-0.01234567"},
    ]});
    assert_eq!(orders.summary_position(&summary), Ok(-1_234_567));
    assert_eq!(orders.position_text(-1_234_567), "-0.01234567");
    assert_eq!(
        orders.summary_position(&json!({"assetPositions": []})),
        Ok(0)
    );
    assert!(orders.summary_position(&json!({})).is_err());
}

/// A local stand-in for HelloTrade's trading and market-data websockets. It
/// answers the session handshake and cancel-alls itself, and hands every
/// other request to the test, which scripts the replies.
struct MockVenue {
    url: String,
    received: std_mpsc::Receiver<Value>,
    connections: Arc<Mutex<Vec<tokio::sync::mpsc::UnboundedSender<Option<Value>>>>>,
    hold_replies: tokio::sync::watch::Sender<bool>,
    nonce_replies: NonceReplies,
}

/// Scripted answers to `cancelAll`s signed with a given nonce, in order.
/// Any other `cancelAll` succeeds.
type NonceReplies = Arc<Mutex<HashMap<u64, std::collections::VecDeque<NonceReply>>>>;

#[derive(Clone, Copy)]
enum NonceReply {
    Accept,
    Refuse(i64),
    Silent,
    Disconnect,
}

impl MockVenue {
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (received_tx, received) = std_mpsc::channel();
        let connections = Arc::new(Mutex::new(Vec::new()));
        let shared = connections.clone();
        let (hold_replies, held) = tokio::sync::watch::channel(false);
        let nonce_replies = NonceReplies::default();
        let scripted = nonce_replies.clone();
        thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                while let Ok((stream, _)) = listener.accept().await {
                    let (to_client, from_test) = tokio::sync::mpsc::unbounded_channel();
                    shared.lock().unwrap().push(to_client);
                    tokio::spawn(serve(
                        stream,
                        received_tx.clone(),
                        from_test,
                        held.clone(),
                        scripted.clone(),
                    ));
                }
            });
        });
        Self {
            url,
            received,
            connections,
            hold_replies,
            nonce_replies,
        }
    }

    /// Hold automatic replies after recording each request, until [`Self::release_replies`].
    fn hold_replies(&self) {
        let _ = self.hold_replies.send(true);
    }

    fn release_replies(&self) {
        let _ = self.hold_replies.send(false);
    }

    /// Send `message` on the newest connection.
    fn send(&self, message: Value) {
        let connections = self.connections.lock().unwrap();
        connections.last().unwrap().send(Some(message)).unwrap();
    }

    fn close(&self) {
        let connections = self.connections.lock().unwrap();
        connections.last().unwrap().send(None).unwrap();
    }

    /// The next request of type `kind`, skipping others.
    fn expect(&self, kind: &str) -> Value {
        self.try_expect(kind, Duration::from_secs(5))
            .unwrap_or_else(|| panic!("no {kind} request"))
    }

    /// The next request of type `kind` within `limit`, skipping others, for
    /// a test that has to allow for one not coming.
    fn try_expect(&self, kind: &str, limit: Duration) -> Option<Value> {
        let deadline = Instant::now() + limit;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let message = self.received.recv_timeout(left).ok()?;
            if message["type"] == kind {
                return Some(message);
            }
        }
    }
}

async fn serve(
    stream: tokio::net::TcpStream,
    received: std_mpsc::Sender<Value>,
    mut from_test: tokio::sync::mpsc::UnboundedReceiver<Option<Value>>,
    mut held: tokio::sync::watch::Receiver<bool>,
    nonce_replies: NonceReplies,
) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
    loop {
        tokio::select! {
            frame = socket.next() => {
                let Some(Ok(Message::Text(text))) = frame else {
                    if matches!(frame, None | Some(Err(_)) | Some(Ok(Message::Close(_)))) {
                        return;
                    }
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let scripted = (request["type"] == "cancelAll")
                    .then(|| {
                        let nonce = payload_word(&request, 1);
                        nonce_replies.lock().unwrap().get_mut(&nonce)?.pop_front()
                    })
                    .flatten();
                match scripted {
                    None | Some(NonceReply::Accept) => {}
                    Some(NonceReply::Refuse(code)) => {
                        let error = json!({
                            "type": "error", "requestType": "cancelAll", "code": code,
                            "message": "refused", "instrument": "BTC",
                        });
                        socket.send(Message::Text(error.to_string().into())).await.unwrap();
                        let _ = received.send(request);
                        continue;
                    }
                    Some(NonceReply::Silent) => {
                        let _ = received.send(request);
                        continue;
                    }
                    Some(NonceReply::Disconnect) => {
                        let _ = received.send(request);
                        let _ = socket.close(None).await;
                        return;
                    }
                }
                let reply = match request["type"].as_str().unwrap() {
                    "subscribe" => vec![
                        json!({"type": "marketData", "channel": "instruments", "data": btc_metadata()}),
                        json!({"type": "marketData", "channel": "instruments", "data": {"lastMessage": "Y"}}),
                    ],
                    "authenticate" => vec![json!({"type": "authenticateSuccess", "account": ACCOUNT})],
                    "subscribeTrading" => vec![json!({"type": "subscribeTradingSuccess", "account": ACCOUNT})],
                    "cancelAll" => vec![json!({"type": "massCanceled", "numberOfOrders": 1, "instrument": "BTC", "targetScope": "Instrument"})],
                    _ => Vec::new(),
                };
                if *held.borrow() {
                    let _ = received.send(request);
                    let _ = held.wait_for(|held| !*held).await;
                    for message in reply {
                        socket.send(Message::Text(message.to_string().into())).await.unwrap();
                    }
                } else {
                    for message in reply {
                        socket.send(Message::Text(message.to_string().into())).await.unwrap();
                    }
                    let _ = received.send(request);
                }
            }
            scripted = from_test.recv() => match scripted {
                Some(Some(message)) => {
                    socket.send(Message::Text(message.to_string().into())).await.unwrap();
                }
                _ => {
                    let _ = socket.close(None).await;
                    return;
                }
            },
        }
    }
}

/// A local stand-in for HelloTrade's REST reads: answers each path with its
/// scripted reply, which a test can change while the venue runs. The account
/// starts flat, and leverage updates are accepted.
struct RestMock {
    url: String,
    replies: Arc<Mutex<HashMap<&'static str, Value>>>,
}

impl RestMock {
    fn start() -> Self {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let replies = Arc::new(Mutex::new(HashMap::from([
            ("account_summary", json!({"assetPositions": []})),
            (
                "update_leverage",
                json!({"command_id": 1, "status": "Submitted"}),
            ),
        ])));
        let shared = replies.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                reader.read_line(&mut request_line).unwrap();
                let mut length = 0;
                loop {
                    let mut header = String::new();
                    if reader.read_line(&mut header).unwrap() <= 2 {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                // Drain a POST body, so closing does not reset the connection.
                reader.read_exact(&mut vec![0; length]).unwrap();
                let path = request_line.split(' ').nth(1).unwrap_or_default();
                let route = path.trim_start_matches('/').split('?').next().unwrap();
                let reply = shared.lock().unwrap().get(route).cloned();
                let (status, body) = match reply {
                    Some(body) => ("200 OK", body.to_string()),
                    None => ("404 Not Found", "{}".to_owned()),
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        Self { url, replies }
    }

    fn reply(&self, route: &'static str, body: Value) {
        self.replies.lock().unwrap().insert(route, body);
    }
}

fn live_config(url: &str, rest: &RestMock) -> HelloTradeLiveConfig {
    HelloTradeLiveConfig {
        instrument: instrument(),
        native_id: "BTC".to_owned(),
        tick_size: 0.5,
        trading_url: url.to_owned(),
        market_data_url: url.to_owned(),
        api_url: rest.url.clone(),
        vault_domain: HelloTradeNetwork::Mainnet.vault_domain(),
        private_key_hex: KEY.to_owned(),
        fees: HELLOTRADE_TIER_0,
        leverage: 5,
    }
}

/// Recovery fast enough for a test, polling the mock often.
fn test_limits(settle: Duration) -> RecoveryLimits {
    RecoveryLimits {
        reconnect: Duration::from_secs(2),
        settle,
        poll: Duration::from_millis(10),
    }
}

/// Open the venue, place `o1`, and fill 0.005 of it; returns its trader order ID.
fn trading_with_a_partial_fill(
    mock: &MockVenue,
    rest: &RestMock,
    settle: Duration,
) -> (crate::worker::WorkerVenue, u64) {
    let mut venue =
        spawn_live_venue_with(live_config(&mock.url, rest), signer(), test_limits(settle)).unwrap();
    mock.expect("subscribeTrading");
    venue
        .submit(submit("o1", Side::Buy, 65000.5, 0.015))
        .unwrap();
    let id = mock.expect("placeOrder")["traderOrderId"].as_u64().unwrap();
    mock.send(json!({"type": "orderPlaced", "traderOrderId": id, "orderId": 9_001}));
    mock.send(report("Add", id, json!({})));
    mock.send(executed(id, "0.005", "0.01", 77));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity, .. }] if *quantity == 0.005
    ));
    (venue, id)
}

#[test]
fn the_live_venue_trades_and_replaces() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let mut venue = spawn_live_venue(live_config(&mock.url, &rest), signer()).unwrap();
    mock.expect("subscribe");
    let authenticate = mock.expect("authenticate");
    assert!(
        authenticate["signature"]["payload"]
            .as_str()
            .unwrap()
            .starts_with("0x02")
    );
    mock.expect("subscribeTrading");

    venue
        .submit(submit("o1", Side::Buy, 65000.5, 0.015))
        .unwrap();
    let id = mock.expect("placeOrder")["traderOrderId"].as_u64().unwrap();
    // A replace goes out as a cancel, then the new order.
    let replace = monte_execution::ReplaceOrderRequest {
        cancel: cancel("o1", Side::Buy),
        submit: submit("o2", Side::Buy, 65001.0, 0.01),
    };
    mock.send(json!({"type": "orderPlaced", "traderOrderId": id, "orderId": 9_001}));
    mock.send(report("Add", id, json!({})));
    wait_for_events(&mut venue, |events| !events.is_empty());
    venue.replace(replace).unwrap();
    assert_eq!(mock.expect("cancelOrder")["traderOrderId"], id);
    assert!(mock.expect("placeOrder")["traderOrderId"].as_u64().unwrap() > id);
}

/// Every request is timed, so the strategy writes its action record: those a
/// message carries when it is written to the socket, a cancel waiting for its
/// placement's reply once it goes, a replace under its new order, and those
/// nothing is sent for as soon as that is known.
#[test]
fn every_request_is_timed_sent_or_not() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let mut venue = spawn_live_venue(live_config(&mock.url, &rest), signer()).unwrap();
    assert!(venue.defers_action_records_until_timing());
    mock.expect("subscribeTrading");
    venue
        .submit(submit("o1", Side::Buy, 65000.5, 0.015))
        .unwrap();
    let id = mock.expect("placeOrder")["traderOrderId"].as_u64().unwrap();
    crate::worker::assert_timings(&mut venue, [("o1", true)]);

    // Both cancels wait for o1's placement reply; two requests are refused.
    venue.cancel(cancel("o1", Side::Buy)).unwrap();
    venue.cancel(cancel("o1", Side::Buy)).unwrap();
    venue
        .submit(submit("off-grid", Side::Buy, 65000.123456789, 0.015))
        .unwrap();
    venue.cancel(cancel("unknown", Side::Buy)).unwrap();
    crate::worker::assert_timings(&mut venue, [("off-grid", false), ("unknown", false)]);
    // The reply sends the first cancel; the second adds nothing.
    mock.send(json!({"type": "orderPlaced", "traderOrderId": id, "orderId": 9_001}));
    mock.send(report("Add", id, json!({})));
    mock.expect("cancelOrder");
    crate::worker::assert_timings(&mut venue, [("o1", true), ("o1", false)]);

    venue
        .submit(submit("o3", Side::Buy, 65000.5, 0.015))
        .unwrap();
    let id = mock.expect("placeOrder")["traderOrderId"].as_u64().unwrap();
    mock.send(json!({"type": "orderPlaced", "traderOrderId": id, "orderId": 9_002}));
    mock.send(report("Add", id, json!({})));
    crate::worker::assert_timings(&mut venue, [("o3", true)]);
    venue
        .replace(monte_execution::ReplaceOrderRequest {
            cancel: cancel("o3", Side::Buy),
            submit: submit("o4", Side::Buy, 65001.0, 0.01),
        })
        .unwrap();
    mock.expect("placeOrder");
    crate::worker::assert_timings(&mut venue, [("o4", true)]);
}

/// Commands queued while reconnecting and drained by `try_recv()` at the end
/// of `recover()` are timed as locally answered so no action record leaks.
#[test]
fn commands_queued_during_recovery_are_timed() {
    use crate::worker::wait_for_timings;
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, id) = trading_with_a_partial_fill(&mock, &rest, Duration::from_secs(5));
    assert_eq!(wait_for_timings(&mut venue, 1), [("o1".to_owned(), true)]);

    // Settle finishes in one pass without calling `idle()`, so any command
    // queued during `reconnect()` is drained by `try_recv()` at the end of `recover()`.
    rest.reply(
        "historic/orders",
        json!({"orders": [history(id, "Cancelled", "0.005", "65000", "0")]}),
    );
    rest.reply(
        "account_summary",
        json!({"assetPositions": [{"instrument": "BTC", "szi": "0.005"}]}),
    );
    // Hold the reconnect handshake's reply so `o2` is queued in `commands`
    // before `settle()` finishes in one pass and drains `commands.try_recv()`.
    mock.hold_replies();
    mock.close();
    mock.expect("authenticate");
    venue
        .submit(submit("o2", Side::Buy, 65000.0, 0.01))
        .unwrap();
    mock.release_replies();
    mock.expect("cancelAll");
    let settled = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        settled.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { internal_order_id, reason, .. }
                if internal_order_id.as_str() == "o2"
                    && matches!(reason, RejectReason::Reconnecting(text) if text.contains("reconnecting"))
        )),
        "{settled:?}"
    );
    assert_eq!(wait_for_timings(&mut venue, 1), [("o2".to_owned(), false)]);
}

/// A dropped connection is recovered: the venue reconnects, cancels
/// everything, waits out the order history's lag, and reports the fill the
/// lost reports carried. Trading then resumes on the new connection.
#[test]
fn a_lost_connection_reconnects_and_settles_the_missed_fills() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, id) = trading_with_a_partial_fill(&mock, &rest, Duration::from_secs(5));

    // The history still shows the order resting, as it does for a few
    // seconds after the cancel-all.
    rest.reply(
        "historic/orders",
        json!({"orders": [history(id, "Active", "0.005", "65000.5", "0.01")]}),
    );
    mock.close();
    mock.expect("authenticate");
    mock.expect("subscribeTrading");
    let cancel_all = mock.expect("cancelAll");
    assert_eq!(cancel_all["instrument"], "BTC");
    assert_eq!(cancel_all["targetScope"], "Instrument");

    // Requests meanwhile are refused, not queued.
    venue
        .submit(submit("o2", Side::Buy, 65000.0, 0.01))
        .unwrap();
    let refused = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(
        refused.as_slice(),
        [OrderEvent::Rejected { internal_order_id, reason, .. }]
            if internal_order_id.as_str() == "o2" && reason.message().contains("reconnecting")
    ));

    // 0.005 more filled before the cancel-all landed.
    rest.reply(
        "account_summary",
        json!({"assetPositions": [{"instrument": "BTC", "szi": "0.01"}]}),
    );
    rest.reply(
        "historic/orders",
        json!({"orders": [history(id, "Cancelled", "0.01", "65000", "0")]}),
    );
    let settled = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(
            settled.as_slice(),
            [OrderEvent::Filled { price, quantity, .. }, OrderEvent::Expired { .. }]
                if (*price - 64999.5).abs() < 1e-6 && *quantity == 0.005
        ),
        "{settled:?}"
    );
    assert!(venue.check_health().is_ok());

    // Recovery refuses whatever queued while it ran, and the strategy cannot
    // tell when it ended, so the quote it sends on seeing the fills may still
    // be refused; the one after that trades.
    let mut placed = None;
    for index in 3..6 {
        venue
            .submit(submit(&format!("o{index}"), Side::Buy, 65000.0, 0.01))
            .unwrap();
        placed = mock.try_expect("placeOrder", Duration::from_secs(1));
        if placed.is_some() {
            break;
        }
    }
    let placed = placed.expect("the venue trades again once it has recovered");
    assert!(placed["traderOrderId"].as_u64().unwrap() > id);
    assert!(venue.check_health().is_ok());
}

/// Cancelled trades are taken back like opposite fills: the connection and
/// the order stay, and the venue goes on trading.
#[test]
fn cancelled_trades_do_not_interrupt_trading() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, id) = trading_with_a_partial_fill(&mock, &rest, Duration::from_secs(5));
    mock.send(executed(id, "0.004", "0.006", 78));
    wait_for_events(&mut venue, |events| !events.is_empty());
    while mock.received.try_recv().is_ok() {}
    mock.send(trade_cancel(77));
    mock.send(trade_cancel(78));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::FillReversed { fill_id: first, .. },
                OrderEvent::FillReversed { fill_id: second, .. },
            ] if first == "77" && second == "78"
        ),
        "{events:?}"
    );

    // Nothing was cancelled or reconnected: the next request is the next order.
    venue
        .submit(submit("o2", Side::Buy, 65000.0, 0.01))
        .unwrap();
    let request = mock.received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(request["type"], "placeOrder");
    mock.send(executed(id, "0.006", "0", 79));
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(&events[0], OrderEvent::Filled { fill_id, .. } if fill_id == "79"));
    assert!(venue.check_health().is_ok());
}

/// A position the reported fills do not add up to means a fill went missing,
/// so recovery gives up, and the venue stops as it would on any fatal.
#[test]
fn a_position_the_fills_do_not_explain_stops_the_venue() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, id) = trading_with_a_partial_fill(&mock, &rest, Duration::from_millis(200));
    rest.reply(
        "historic/orders",
        json!({"orders": [history(id, "Cancelled", "0.005", "65000.5", "0")]}),
    );
    rest.reply(
        "account_summary",
        json!({"assetPositions": [{"instrument": "BTC", "szi": "0.02"}]}),
    );
    mock.close();

    let deadline = Instant::now() + Duration::from_secs(5);
    let error = loop {
        venue.poll();
        if let Err(error) = venue.check_health() {
            break error;
        }
        assert!(Instant::now() < deadline, "the venue stayed healthy");
        thread::sleep(Duration::from_millis(2));
    };
    assert!(error.message().contains("position is 0.02"), "{error}");
    // The recovery's cancel-all, then the fatal's own on a fresh session.
    mock.expect("cancelAll");
    mock.expect("cancelAll");
    assert!(
        venue
            .submit(submit("o4", Side::Buy, 65000.0, 0.01))
            .is_err()
    );
}

/// An order the history keeps showing live after the cancel-all reached the
/// venue, so it cannot be written off as lost.
#[test]
fn an_order_the_history_never_shows_ended_stops_the_venue() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, id) = trading_with_a_partial_fill(&mock, &rest, Duration::from_millis(200));
    rest.reply(
        "historic/orders",
        json!({"orders": [history(id, "Active", "0.005", "65000.5", "0.01")]}),
    );
    mock.close();

    let deadline = Instant::now() + Duration::from_secs(5);
    let error = loop {
        venue.poll();
        if let Err(error) = venue.check_health() {
            break error;
        }
        assert!(Instant::now() < deadline, "the venue stayed healthy");
        thread::sleep(Duration::from_millis(2));
    };
    assert!(error.message().contains("unresolved orders"), "{error}");
    // The recovery's cancel-all, then the fatal's own on a fresh session.
    mock.expect("cancelAll");
    mock.expect("cancelAll");
    assert!(
        venue
            .submit(submit("o4", Side::Buy, 65000.0, 0.01))
            .is_err()
    );
}

/// Word `index` of a signed payload, after its one-byte type.
fn payload_word(request: &Value, index: usize) -> u64 {
    let payload = request["signature"]["payload"].as_str().unwrap();
    let start = 4 + 64 * index;
    u64::from_str_radix(&payload[start + 48..start + 64], 16).unwrap()
}

/// Send `count` orders the history never shows, script how HelloTrade answers
/// a `cancelAll` reusing each one's nonce, then lose the connection. Returns
/// each order's trader order ID and nonce.
fn lose_sent_placements(
    mock: &MockVenue,
    rest: &RestMock,
    settle: Duration,
    count: usize,
    replies: &[NonceReply],
) -> (crate::worker::WorkerVenue, Vec<(u64, u64)>) {
    let mut venue =
        spawn_live_venue_with(live_config(&mock.url, rest), signer(), test_limits(settle)).unwrap();
    mock.expect("subscribeTrading");
    rest.reply("historic/orders", json!({"orders": []}));
    let mut lost = Vec::new();
    for index in 1..=count {
        venue
            .submit(submit(&format!("o{index}"), Side::Buy, 65000.5, 0.015))
            .unwrap();
        let placed = mock.expect("placeOrder");
        let nonce = payload_word(&placed, 4);
        mock.nonce_replies
            .lock()
            .unwrap()
            .insert(nonce, replies.iter().copied().collect());
        lost.push((placed["traderOrderId"].as_u64().unwrap(), nonce));
    }
    mock.close();
    (venue, lost)
}

/// How many `cancelAll`s reusing `nonce` arrive until none has for a while.
fn nonce_tries(mock: &MockVenue, nonce: u64) -> usize {
    std::iter::from_fn(|| mock.try_expect("cancelAll", Duration::from_millis(100)))
        .filter(|request| payload_word(request, 1) == nonce)
        .count()
}

fn wait_until_stopped(venue: &mut crate::worker::WorkerVenue) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(venue.poll().is_empty());
        if let Err(error) = venue.check_health() {
            return error.message().to_owned();
        }
        assert!(Instant::now() < deadline, "the venue stayed healthy");
        thread::sleep(Duration::from_millis(2));
    }
}

/// HelloTrade accepting the placements' nonces for other requests proves it
/// can no longer accept the placements, so the venue keeps trading.
#[test]
fn placements_that_never_arrived_are_rejected_once_their_nonces_are_used() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, lost) = lose_sent_placements(
        &mock,
        &rest,
        Duration::from_secs(5),
        3,
        &[NonceReply::Accept],
    );
    let events = wait_for_events(&mut venue, |events| events.len() >= 3);
    let mut rejected: Vec<_> = events
        .iter()
        .map(|event| match event {
            OrderEvent::Rejected {
                internal_order_id,
                reason: RejectReason::NotSent(_),
                ..
            } => internal_order_id.as_str(),
            other => panic!("{other:?}"),
        })
        .collect();
    rejected.sort_unstable();
    assert_eq!(rejected, ["o1", "o2", "o3"]);
    assert_eq!(nonce_tries(&mock, lost[0].1), 1);
    assert!(venue.check_health().is_ok());
    venue
        .submit(submit("o4", Side::Buy, 65000.5, 0.015))
        .unwrap();
    mock.expect("placeOrder");
}

/// Losing the connection again before the reply leaves the nonce to try on
/// the next one.
#[test]
fn a_second_disconnect_does_not_stop_a_lost_placement_being_settled() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, lost) = lose_sent_placements(
        &mock,
        &rest,
        Duration::from_secs(2),
        1,
        &[NonceReply::Disconnect, NonceReply::Accept],
    );
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Rejected {
                reason: RejectReason::NotSent(_),
                ..
            }]
        ),
        "{events:?}"
    );
    assert_eq!(nonce_tries(&mock, lost[0].1), 2);
    assert!(venue.check_health().is_ok());
}

/// A used nonce means the placement probably arrived, so an empty history is
/// only late: the order settles once the history shows it.
#[test]
fn a_placement_whose_nonce_was_used_waits_for_the_history() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let (mut venue, lost) = lose_sent_placements(
        &mock,
        &rest,
        Duration::from_secs(5),
        1,
        &[NonceReply::Refuse(4002)],
    );
    let (id, nonce) = lost[0];
    // The nonce is tried once, not on every poll.
    assert_eq!(nonce_tries(&mock, nonce), 1);
    assert!(venue.poll().is_empty());
    let mut record = history(id, "Cancelled", "0", "0", "0");
    record["cancelReason"] = json!("MassCancelRequest");
    rest.reply("historic/orders", json!({"orders": [record]}));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Accepted { .. }, OrderEvent::Expired { .. }]
        ),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

/// Without proof either way, the order may still execute, so the venue stops.
#[test]
fn a_placement_with_no_proof_either_way_stops_the_venue() {
    for reply in [
        NonceReply::Refuse(4002),
        NonceReply::Refuse(4000),
        NonceReply::Refuse(4029),
        NonceReply::Silent,
    ] {
        let mock = MockVenue::start();
        let rest = RestMock::start();
        let (mut venue, lost) =
            lose_sent_placements(&mock, &rest, Duration::from_millis(300), 1, &[reply]);
        let error = wait_until_stopped(&mut venue);
        assert!(error.contains("unresolved orders"), "{error}");
        assert_eq!(nonce_tries(&mock, lost[0].1), 1);
    }
}

/// Requests go out as they come, with no local pacing; one over HelloTrade's
/// rate limit comes back as a `rate_limited` rejection.
#[test]
fn the_live_venue_sends_a_burst_at_once_and_cancels_on_drop() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let mut venue = spawn_live_venue(live_config(&mock.url, &rest), signer()).unwrap();
    mock.expect("subscribeTrading");
    let started = Instant::now();
    let mut ids = Vec::new();
    for index in 0..25 {
        venue
            .submit(submit(&format!("o{index}"), Side::Buy, 65000.0, 0.01))
            .unwrap();
    }
    for _ in 0..25 {
        ids.push(mock.expect("placeOrder")["traderOrderId"].as_u64().unwrap());
    }
    assert!(started.elapsed() < Duration::from_millis(500));

    mock.send(json!({
        "type": "error", "code": 4029, "message": "Rate limit exceeded",
        "traderOrderId": ids[24], "instrument": "BTC",
    }));
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Rejected { internal_order_id, reason, .. }]
            if internal_order_id.as_str() == "o24"
                && matches!(reason, RejectReason::RateLimited(_))
    ));

    // Dropping the venue with orders open cancels them.
    drop(venue);
    mock.expect("cancelAll");
}

/// A graceful shutdown's cancels reach the venue as one `cancelAll`, not a
/// `cancelOrder` each, and the reports end each order as cancelled.
#[test]
fn shutdown_cancels_reach_the_live_venue_as_one_cancel_all() {
    let mock = MockVenue::start();
    let rest = RestMock::start();
    let mut venue = spawn_live_venue(live_config(&mock.url, &rest), signer()).unwrap();
    mock.expect("subscribeTrading");
    let mut ids = Vec::new();
    for name in ["o1", "o2"] {
        venue
            .submit(submit(name, Side::Buy, 65000.0, 0.01))
            .unwrap();
        let id = mock.expect("placeOrder")["traderOrderId"].as_u64().unwrap();
        mock.send(json!({"type": "orderPlaced", "traderOrderId": id, "orderId": 9_001}));
        mock.send(report("Add", id, json!({})));
        ids.push(id);
    }
    wait_for_events(&mut venue, |events| events.len() == 2);

    venue
        .send_shutdown_cancels(&[
            OrderRequest::Cancel(cancel("o1", Side::Buy)),
            OrderRequest::Cancel(cancel("o2", Side::Buy)),
        ])
        .unwrap();
    let cancel_all = mock.expect("cancelAll");
    assert_eq!(cancel_all["instrument"], "BTC");
    assert!(
        mock.try_expect("cancelOrder", Duration::from_millis(200))
            .is_none()
    );
    for id in &ids {
        mock.send(report(
            "Cancelled",
            *id,
            json!({"cancelReason": "User requested"}),
        ));
    }
    let events = wait_for_events(&mut venue, |events| events.len() == 2);
    assert!(
        events
            .iter()
            .all(|event| matches!(event, OrderEvent::CancelAccepted { .. })),
        "{events:?}"
    );
}

#[test]
fn startup_fails_for_an_unlisted_instrument() {
    let mock = MockVenue::start();
    let mut config = live_config(&mock.url, &RestMock::start());
    config.native_id = "DOGE".to_owned();
    let error = spawn_live_venue(config, signer()).err().unwrap();
    assert!(
        error.message().contains("does not list instrument DOGE"),
        "{error}"
    );
}

#[test]
fn startup_fails_for_a_tick_off_the_price_grid() {
    let mock = MockVenue::start();
    let mut config = live_config(&mock.url, &RestMock::start());
    config.tick_size = 0.000000001;
    let error = spawn_live_venue(config, signer()).err().unwrap();
    assert!(error.message().contains("price grid"), "{error}");
}

/// Against a live deployment (`HELLOTRADE_NETWORK=testnet` for staging,
/// default mainnet), with a throwaway key: the venue reads BTC's units from
/// the public channel, and authentication passes signature checks, failing
/// only because the wallet has no app access. A tampered signature fails
/// earlier, with 4001, so the 4015 shows the server accepted the signature.
/// Sends no order. HelloTrade refuses trading connections from some regions
/// (`region_restricted`), so run it from a host allowed to trade, with
/// `cargo test -p monte-venues hellotrade::tests::live_deployment -- --ignored`.
#[test]
#[ignore = "connects to a live HelloTrade deployment"]
fn live_deployment_accepts_our_authentication_signature() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let key = format!("0x{}", hex::encode(rand_key()));
    let network = match std::env::var("HELLOTRADE_NETWORK").as_deref() {
        Ok("testnet") => HelloTradeNetwork::Testnet,
        _ => HelloTradeNetwork::Mainnet,
    };
    let mut config = live_config(network.trading_url(), &RestMock::start());
    config.market_data_url = network.market_data_url().to_owned();
    config.private_key_hex = key.clone();
    let signer = HelloTradeSigner::new(&key, &network.vault_domain()).unwrap();
    let error = spawn_live_venue(config, signer.clone()).err().unwrap();
    assert!(error.message().contains("4015"), "{error}");

    let mut orders = HelloTradeOrders::new(
        instrument(),
        btc_units(),
        signer,
        HELLOTRADE_TIER_0,
        crate::worker::now_timestamp_ns(),
    );
    let mut authenticate = orders
        .authenticate(crate::worker::now_timestamp_ns())
        .unwrap();
    let sig = authenticate["signature"]["sig"]
        .as_str()
        .unwrap()
        .to_owned();
    let tampered = format!(
        "{}{}",
        &sig[..10],
        if &sig[10..11] == "0" { "1" } else { "0" }
    );
    authenticate["signature"]["sig"] = json!(format!("{tampered}{}", &sig[11..]));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let reply: Value = runtime.block_on(async {
        let (mut socket, _) = tokio_tungstenite::connect_async(network.trading_url())
            .await
            .unwrap();
        socket
            .send(Message::Text(authenticate.to_string().into()))
            .await
            .unwrap();
        loop {
            if let Some(Ok(Message::Text(text))) = socket.next().await {
                return serde_json::from_str(&text).unwrap();
            }
        }
    });
    assert_eq!(reply["type"], "error", "{reply}");
    assert_eq!(reply["code"], 4001, "{reply}");
}

fn rand_key() -> [u8; 32] {
    use sha3::{Digest, Keccak256};
    let seed = format!("{:?}{:?}", Instant::now(), thread::current().id());
    Keccak256::digest(seed.as_bytes()).into()
}

/// The rule recovery relies on to prove a placement never arrived: orders and
/// `cancelAll` draw on the same nonces, each accepted once. Against a live
/// deployment with a test wallet that has app access (`HELLOTRADE_TEST_KEY`)
/// and no resting BTC orders, since it cancels them all: reuses a nonce in
/// each direction, with post-only BTC buys at $1,000 that cannot fill, and
/// the second use must be refused with 4002. The wallet needs collateral for
/// the order in the second direction to be accepted. Prints every reply. Run
/// with `HELLOTRADE_NETWORK=testnet HELLOTRADE_TEST_KEY=0x... cargo test -p
/// monte-venues hellotrade::tests::live_deployment_shares -- --ignored
/// --nocapture`.
#[test]
#[ignore = "trades on a live HelloTrade deployment"]
fn live_deployment_shares_nonces_between_orders_and_cancel_all() {
    use super::live::{expect_reply, fetch_instrument};
    use crate::live_session::{connect, next_json, send_json, send_text};
    use crate::worker::now_timestamp_ns;

    const LIMIT: Duration = Duration::from_secs(15);
    let network = match std::env::var("HELLOTRADE_NETWORK").as_deref() {
        Ok("testnet") => HelloTradeNetwork::Testnet,
        _ => HelloTradeNetwork::Mainnet,
    };
    let key = std::env::var("HELLOTRADE_TEST_KEY").expect("set HELLOTRADE_TEST_KEY");
    let signer = HelloTradeSigner::new(&key, &network.vault_domain()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let metadata = fetch_instrument(network.market_data_url(), "BTC")
            .await
            .unwrap();
        let mut orders = HelloTradeOrders::new(
            instrument(),
            OrderUnits::new("BTC", &metadata).unwrap(),
            signer,
            HELLOTRADE_TIER_0,
            now_timestamp_ns(),
        );
        let mut socket = connect(network.trading_url()).await.unwrap();
        let authenticate = orders.authenticate(now_timestamp_ns()).unwrap();
        send_json(&mut socket, &authenticate).await.unwrap();
        expect_reply(&mut socket, "authenticateSuccess", LIMIT)
            .await
            .unwrap();

        // The first reply to a request, skipping execution reports.
        let mut ask = async |message: String| {
            println!("sending {message}");
            send_text(&mut socket, message).await.unwrap();
            tokio::time::timeout(LIMIT, async {
                loop {
                    let reply = next_json(&mut socket, "HelloTrade").await.unwrap();
                    println!("{reply}");
                    if matches!(
                        reply["type"].as_str(),
                        Some("orderPlaced" | "massCanceled" | "error")
                    ) {
                        return reply;
                    }
                }
            })
            .await
            .expect("a reply")
        };
        let place = |orders: &mut HelloTradeOrders, name: &str| {
            let request = submit(name, Side::Buy, 1000.0, 0.01);
            let placed = orders.submit(&request, now_timestamp_ns()).unwrap();
            let cancel_all = orders
                .nonce_cancel_all(placed.trader_order_id, now_timestamp_ns())
                .unwrap()
                .unwrap();
            (placed.message.to_string(), cancel_all)
        };

        // A placement that arrives after its nonce was used must be refused.
        let (late, cancel_all) = place(&mut orders, "late");
        let first = ask(cancel_all).await;
        let second = ask(late).await;
        // An accepted placement's nonce must be refused, even once the order
        // has left the book.
        let (accepted, cancel_all) = place(&mut orders, "accepted");
        let third = ask(accepted).await;
        let fourth = ask(orders.cancel_all(now_timestamp_ns()).unwrap()).await;
        let fifth = ask(cancel_all).await;

        assert_eq!(first["type"], "massCanceled", "{first}");
        assert_eq!(second["code"], 4002, "{second}");
        assert_eq!(third["type"], "orderPlaced", "{third}");
        assert_eq!(fourth["type"], "massCanceled", "{fourth}");
        assert_eq!(fifth["code"], 4002, "{fifth}");
    });
}

/// Against a live deployment with a test wallet (`HELLOTRADE_TEST_KEY`):
/// applies `HELLOTRADE_INVITE_CODE` if the wallet has no app access yet,
/// opens a session, places one post-only BTC buy at $1,000 (far below the
/// market, so it cannot fill), and cancels it. An unfunded wallet gets
/// `4100 Insufficient margin`; either way the venue must not refuse the
/// signature (4001) or nonce (4002). Prints every reply. Run with
/// `HELLOTRADE_TEST_KEY=0x... cargo test -p monte-venues
/// hellotrade::tests::live_deployment_takes -- --ignored --nocapture`.
#[test]
#[ignore = "trades on a live HelloTrade deployment"]
fn live_deployment_takes_our_signed_orders_and_cancels() {
    use super::live::{expect_reply, fetch_instrument};
    use crate::live_session::{connect, send_json};
    use crate::worker::now_timestamp_ns;
    use std::time::Duration as StdDuration;

    let network = match std::env::var("HELLOTRADE_NETWORK").as_deref() {
        Ok("testnet") => HelloTradeNetwork::Testnet,
        _ => HelloTradeNetwork::Mainnet,
    };
    let key = std::env::var("HELLOTRADE_TEST_KEY").expect("set HELLOTRADE_TEST_KEY");
    let signer = HelloTradeSigner::new(&key, &network.vault_domain()).unwrap();
    let wallet = signer.account_hex().to_ascii_lowercase();
    println!("wallet {wallet}");
    if !has_app_access(network.api_url(), &wallet) {
        let code = std::env::var("HELLOTRADE_INVITE_CODE")
            .expect("no app access; set HELLOTRADE_INVITE_CODE");
        apply_invite(network.api_url(), &signer, &wallet, &code);
        assert!(
            has_app_access(network.api_url(), &wallet),
            "invite did not grant access"
        );
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let instrument = fetch_instrument(network.market_data_url(), "BTC")
            .await
            .unwrap();
        println!("BTC metadata {instrument:?}");
        let units = OrderUnits::new("BTC", &instrument).unwrap();
        let mut orders = HelloTradeOrders::new(
            InstrumentId::from("HELLOTRADE.BTCUSDCP"),
            units,
            signer.clone(),
            HELLOTRADE_TIER_0,
            now_timestamp_ns(),
        );
        let mut socket = connect(network.trading_url()).await.unwrap();
        let authenticate = orders.authenticate(now_timestamp_ns()).unwrap();
        send_json(&mut socket, &authenticate).await.unwrap();
        println!(
            "{}",
            expect_reply(
                &mut socket,
                "authenticateSuccess",
                StdDuration::from_secs(15)
            )
            .await
            .unwrap()
        );
        send_json(&mut socket, &json!({"type": "subscribeTrading"}))
            .await
            .unwrap();
        println!(
            "{}",
            expect_reply(
                &mut socket,
                "subscribeTradingSuccess",
                StdDuration::from_secs(15)
            )
            .await
            .unwrap()
        );

        let mut request = submit("live-check", Side::Buy, 1000.0, 0.01);
        request.instrument = InstrumentId::from("HELLOTRADE.BTCUSDCP");
        let place = orders.submit(&request, now_timestamp_ns()).unwrap();
        let trader_order_id = place.trader_order_id;
        println!("sending {}", place.message);
        crate::live_session::send_text(&mut socket, place.message)
            .await
            .unwrap();
        let placed = reply_for(&mut socket, trader_order_id).await;
        assert_signature_accepted(&placed);

        // Acknowledge placement locally even if an unfunded test wallet got a
        // margin error, so `orders.cancel` builds the signed `cancelOrder` text.
        orders
            .on_message(
                &json!({"type": "orderPlaced", "traderOrderId": trader_order_id}),
                now_timestamp_ns(),
            )
            .unwrap();
        let mut cancel_request = cancel("live-check", Side::Buy);
        cancel_request.instrument = InstrumentId::from("HELLOTRADE.BTCUSDCP");
        let CancelAction::Send(cancel) = orders.cancel(&cancel_request, now_timestamp_ns()) else {
            panic!("expected CancelAction::Send after orderPlaced");
        };
        println!("sending {cancel}");
        crate::live_session::send_text(&mut socket, cancel)
            .await
            .unwrap();
        let cancelled = reply_for(&mut socket, trader_order_id).await;
        assert_signature_accepted(&cancelled);
        let _ = socket.close(None).await;
    });
}

/// The first reply naming `trader_order_id`, printing everything read.
async fn reply_for(socket: &mut crate::live_session::Socket, trader_order_id: u64) -> Value {
    loop {
        let message = tokio::time::timeout(
            Duration::from_secs(15),
            crate::live_session::next_json(socket, "HelloTrade"),
        )
        .await
        .expect("no reply within 15 s")
        .unwrap();
        println!("received {message}");
        if message["traderOrderId"].as_u64() == Some(trader_order_id)
            && message["type"] != "executionReport"
        {
            return message;
        }
    }
}

fn assert_signature_accepted(reply: &Value) {
    if reply["type"] == "error" {
        let code = reply["code"].as_i64().unwrap_or_default();
        assert!(
            ![4000, 4001, 4002, 4004].contains(&code),
            "the venue refused the request itself: {reply}"
        );
    }
}

fn has_app_access(api_url: &str, wallet: &str) -> bool {
    let reply: Value = reqwest::blocking::get(format!("{api_url}/user/access-status/{wallet}"))
        .unwrap()
        .json()
        .unwrap();
    println!("access {reply}");
    reply["hasAppAccess"] == true
}

/// `POST /referral/apply`: personal_sign over the canonical JSON of the
/// request (keys sorted, no whitespace, which `serde_json` gives).
fn apply_invite(api_url: &str, signer: &HelloTradeSigner, wallet: &str, code: &str) {
    let timestamp = crate::worker::now_timestamp_ns() / 1_000_000;
    let nonce = format!("live-check-{timestamp}");
    let body = json!({"code": code, "walletAddress": wallet});
    let payload = json!({
        "body": body, "method": "POST", "nonce": nonce, "path": "/referral/apply",
        "timestamp": timestamp, "walletAddress": wallet,
    })
    .to_string();
    let signature = signer.personal(payload.as_bytes()).unwrap();
    let response = reqwest::blocking::Client::new()
        .post(format!("{api_url}/referral/apply"))
        .header("x-signature", crate::evm::hex::hex_data(signature))
        .header("x-timestamp", timestamp.to_string())
        .header("x-nonce", nonce)
        .json(&body)
        .send()
        .unwrap();
    println!(
        "referral/apply {} {}",
        response.status(),
        response.text().unwrap()
    );
}

/// Whether HelloTrade reports each order a `cancelAll` removes, which a
/// graceful shutdown relies on to end each order. Against a live deployment
/// with a funded test wallet (`HELLOTRADE_TEST_KEY`, with at least $10 of
/// collateral and no resting BTC orders): two post-only BTC buys at $1,000
/// and $1,001 that cannot fill, then the shutdown's cancels, which go as one
/// `cancelAll`. Each order must come back `CancelAccepted`. Prints every
/// event. Run with `HELLOTRADE_TEST_KEY=0x... cargo test -p monte-venues
/// hellotrade::tests::live_deployment_reports_each_order_a_cancel_all_removes
/// -- --ignored --nocapture`.
#[test]
#[ignore = "trades on a live HelloTrade deployment"]
fn live_deployment_reports_each_order_a_cancel_all_removes() {
    let network = match std::env::var("HELLOTRADE_NETWORK").as_deref() {
        Ok("testnet") => HelloTradeNetwork::Testnet,
        _ => HelloTradeNetwork::Mainnet,
    };
    let mut config = live_config(network.trading_url(), &RestMock::start());
    config.market_data_url = network.market_data_url().to_owned();
    config.api_url = network.api_url().to_owned();
    config.vault_domain = network.vault_domain();
    config.private_key_hex = std::env::var("HELLOTRADE_TEST_KEY").expect("set HELLOTRADE_TEST_KEY");
    let (mut venue, _) = super::connect_hellotrade_live_venue(config).unwrap();

    for (name, price) in [("cancel-all-1", 1000.0), ("cancel-all-2", 1001.0)] {
        venue.submit(submit(name, Side::Buy, price, 0.01)).unwrap();
    }
    let events = wait_long(&mut venue, |events| events.len() >= 2);
    println!("after submits: {events:?}");
    assert!(
        events
            .iter()
            .all(|event| matches!(event, OrderEvent::Accepted { .. })),
        "{events:?}"
    );

    venue
        .send_shutdown_cancels(&[
            OrderRequest::Cancel(cancel("cancel-all-1", Side::Buy)),
            OrderRequest::Cancel(cancel("cancel-all-2", Side::Buy)),
        ])
        .unwrap();
    let events = wait_long(&mut venue, |events| events.len() >= 2);
    println!("after cancelAll: {events:?}");
    let mut cancelled: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            } => Some(internal_order_id.as_str()),
            _ => None,
        })
        .collect();
    cancelled.sort_unstable();
    assert_eq!(cancelled, ["cancel-all-1", "cancel-all-2"], "{events:?}");
    assert!(venue.check_health().is_ok());
}

/// Through the venue the runtime uses, against a live deployment with a
/// funded test wallet (`HELLOTRADE_TEST_KEY`, with at least $5 of collateral
/// and no resting BTC orders): startup checks, one post-only BTC buy at
/// $1,000 that cannot fill, then its cancel. HelloTrade's own `Add` and
/// `Cancelled` reports must come back as `Accepted` and `CancelAccepted`.
/// Prints every event. Run with `HELLOTRADE_TEST_KEY=0x... cargo test -p
/// monte-venues hellotrade::tests::live_deployment_round_trips -- --ignored
/// --nocapture`.
#[test]
#[ignore = "trades on a live HelloTrade deployment"]
fn live_deployment_round_trips_an_order_through_the_venue() {
    let network = match std::env::var("HELLOTRADE_NETWORK").as_deref() {
        Ok("testnet") => HelloTradeNetwork::Testnet,
        _ => HelloTradeNetwork::Mainnet,
    };
    let mut config = live_config(network.trading_url(), &RestMock::start());
    config.market_data_url = network.market_data_url().to_owned();
    config.api_url = network.api_url().to_owned();
    config.vault_domain = network.vault_domain();
    config.private_key_hex = std::env::var("HELLOTRADE_TEST_KEY").expect("set HELLOTRADE_TEST_KEY");
    let (mut venue, _) = super::connect_hellotrade_live_venue(config).unwrap();

    venue
        .submit(submit("live-venue-check", Side::Buy, 1000.0, 0.01))
        .unwrap();
    let events = wait_long(&mut venue, |events| !events.is_empty());
    println!("after submit: {events:?}");
    assert!(
        matches!(events.as_slice(), [OrderEvent::Accepted { venue_order_id, .. }] if !venue_order_id.as_str().is_empty()),
        "{events:?}"
    );

    venue.cancel(cancel("live-venue-check", Side::Buy)).unwrap();
    let events = wait_long(&mut venue, |events| !events.is_empty());
    println!("after cancel: {events:?}");
    assert!(
        matches!(events.as_slice(), [OrderEvent::CancelAccepted { internal_order_id, .. }] if internal_order_id.as_str() == "live-venue-check"),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

/// `wait_for` with room for a real venue's round trip.
fn wait_long(
    venue: &mut impl ExecutionVenue,
    mut done: impl FnMut(&[OrderEvent]) -> bool,
) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut events = Vec::new();
    while Instant::now() < deadline {
        events.extend(venue.poll());
        if done(&events) {
            thread::sleep(Duration::from_millis(500));
            events.extend(venue.poll());
            return events;
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("timed out; events so far: {events:?}");
}

/// Through the venue, against a live deployment with a funded test wallet
/// (`HELLOTRADE_TEST_KEY`): a post-only BTC buy at the best ask, just over
/// the $5 minimum, must come back `Rejected` (HelloTrade cancels it with
/// reason `PostOnly`). If the book moved and it rests, it is cancelled; if it
/// somehow fills, it is sold straight back with an IOC at the best bid.
#[test]
#[ignore = "trades on a live HelloTrade deployment"]
fn live_deployment_rejects_a_crossing_post_only_order() {
    let network = match std::env::var("HELLOTRADE_NETWORK").as_deref() {
        Ok("testnet") => HelloTradeNetwork::Testnet,
        _ => HelloTradeNetwork::Mainnet,
    };
    let (bid, ask) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(best_btc_quotes(network.market_data_url()));
    let quantity = (6.0 / ask * 1e8).ceil() / 1e8;
    println!("best bid {bid}, best ask {ask}; buying {quantity} post-only at {ask}");

    let mut config = live_config(network.trading_url(), &RestMock::start());
    config.market_data_url = network.market_data_url().to_owned();
    config.api_url = network.api_url().to_owned();
    config.vault_domain = network.vault_domain();
    config.private_key_hex = std::env::var("HELLOTRADE_TEST_KEY").expect("set HELLOTRADE_TEST_KEY");
    let (mut venue, _) = super::connect_hellotrade_live_venue(config).unwrap();
    venue
        .submit(submit("live-cross-check", Side::Buy, ask, quantity))
        .unwrap();
    let events = wait_long(&mut venue, |events| {
        events.iter().any(|event| {
            matches!(
                event,
                OrderEvent::Rejected { .. }
                    | OrderEvent::Accepted { .. }
                    | OrderEvent::Filled { .. }
            )
        })
    });
    println!("events: {events:?}");

    if events
        .iter()
        .any(|event| matches!(event, OrderEvent::Filled { .. }))
    {
        let mut flatten = submit("live-cross-flatten", Side::Sell, bid, quantity);
        flatten.time_in_force = TimeInForce::Ioc;
        flatten.post_only = false;
        venue.submit(flatten).unwrap();
        let events = wait_long(&mut venue, |events| {
            events.iter().any(|event| {
                matches!(
                    event,
                    OrderEvent::Filled { .. } | OrderEvent::Rejected { .. }
                )
            })
        });
        panic!("the post-only order filled; flattening sent: {events:?}");
    }
    if events
        .iter()
        .any(|event| matches!(event, OrderEvent::Accepted { .. }))
    {
        venue.cancel(cancel("live-cross-check", Side::Buy)).unwrap();
        let events = wait_long(&mut venue, |events| !events.is_empty());
        panic!("the book moved and the order rested, so it was cancelled: {events:?}");
    }
    assert!(
        matches!(events.as_slice(), [OrderEvent::Rejected { internal_order_id, reason, .. }]
            if internal_order_id.as_str() == "live-cross-check"
                && reason == "post-only order would have crossed"),
        "{events:?}"
    );
}

/// BTC's best bid and ask from the public order book channel.
async fn best_btc_quotes(url: &str) -> (f64, f64) {
    use crate::live_session::{connect, next_json, send_json};
    let mut socket = connect(url).await.unwrap();
    send_json(
        &mut socket,
        &json!({"type": "subscribe", "channel": "orderbook", "symbols": ["BTC"], "levels": 1, "orderbookInterval": 100}),
    )
    .await
    .unwrap();
    loop {
        let message = tokio::time::timeout(
            Duration::from_secs(15),
            next_json(&mut socket, "HelloTrade"),
        )
        .await
        .expect("no order book within 15 s")
        .unwrap();
        let data = &message["data"];
        if message["channel"] != "orderbook" || data["asks"].as_array().is_none_or(Vec::is_empty) {
            continue;
        }
        let price =
            |side: &str| -> f64 { data[side][0]["price"].as_str().unwrap().parse().unwrap() };
        let _ = socket.close(None).await;
        return (price("bids"), price("asks"));
    }
}

/// A local stand-in for HelloTrade's REST `open_orders`: answers each request
/// with the next of `replies`, one connection each.
fn open_orders(replies: Vec<Value>) -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        for reply in replies {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut byte = [0];
            while !request.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            assert!(String::from_utf8(request).unwrap().starts_with(&format!(
                "GET /open_orders?wallet={}",
                ACCOUNT.to_ascii_lowercase()
            )));
            let body = reply.to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    url
}

/// An order left by an earlier run is cancelled over a session of its own,
/// and startup goes on once the account reads back empty.
#[test]
fn startup_cancels_the_orders_the_account_already_rests() {
    let mock = MockVenue::start();
    let mut config = live_config(&mock.url, &RestMock::start());
    config.api_url = open_orders(vec![
        json!({"orders": [{"instrument": "BTC", "orderId": 9_001}]}),
        json!({"orders": []}),
    ]);
    let signer = signer();
    let cancelled = crate::resting_at_startup::cancel_resting_at_startup(
        &mut RestingHelloTradeOrders {
            config: &config,
            signer: &signer,
        },
        "HelloTrade",
    )
    .unwrap();
    assert_eq!(cancelled, 1);
    mock.expect("authenticate");
    let cancel_all = mock.expect("cancelAll");
    assert_eq!(cancel_all["instrument"], "BTC");
    assert_eq!(cancel_all["targetScope"], "Instrument");
}

#[test]
fn an_order_on_another_instrument_stops_startup() {
    let mut config = live_config("ws://127.0.0.1:9", &RestMock::start());
    config.api_url = open_orders(vec![json!({"orders": [{"instrument": "ETH"}]})]);
    let signer = signer();
    let error = crate::resting_at_startup::cancel_resting_at_startup(
        &mut RestingHelloTradeOrders {
            config: &config,
            signer: &signer,
        },
        "HelloTrade",
    )
    .unwrap_err();
    assert!(error.message().contains("\"ETH\" order"), "{error:?}");
}

#[test]
fn generated_native_recovery_history() {
    use crate::recovery::{generated, native::Recovery};
    for schedule in generated::schedules() {
        let mut orders = orders();
        let id = placed(&mut orders, "test");
        let mut recovery = Recovery::new(
            "HelloTrade",
            tokio::time::Instant::now() + Duration::from_secs(10),
            false,
        )
        .unwrap();
        schedule.replay_cumulative(0.005, |page| {
            if page.reconnect && !orders.ledger.settled() {
                recovery.interrupt(page);
            }
            let mut published = vec![];
            for trade in page.trades() {
                let remaining = if trade == 1 { "0.01" } else { "0.005" };
                published.extend(events(&mut orders, executed(id, "0.005", remaining, trade)));
            }
            for _ in page.cancellations() {
                if orders.has_open_orders() {
                    let row = history(id, "Cancelled", "0.01", "65000.5", "0");
                    published.extend(orders.settle(id, &row, NOW).unwrap().unwrap());
                }
            }
            (published, orders.ledger.settled())
        });
        assert!(recovery.live_orders_ready(&orders.ledger).unwrap());
        assert!(
            recovery
                .position(
                    Default::default(),
                    Ok(1_000_000),
                    orders.position(),
                    false,
                    |n| n.to_string()
                )
                .unwrap()
        );
        recovery.drained().unwrap();
    }
}

#[test]
fn history_cannot_erase_an_earlier_reported_fill() {
    let mut orders = orders();
    let id = placed(&mut orders, "test");
    let active = history(id, "Active", "0.01", "65000.5", "0.005");
    assert!(orders.settle(id, &active, NOW).unwrap().is_none());
    let bad = history(id, "Cancelled", "0.005", "65000.5", "0");
    assert!(orders.settle(id, &bad, NOW).is_err());
    assert!(!orders.ledger.settled());
    assert_eq!(orders.position(), 0);
}

#[test]
fn final_match_waits_for_earlier_matches_and_retains_their_ids() {
    let mut orders = orders();
    let id = placed(&mut orders, "test");
    let last = executed(id, "0.01", "0", 2);
    let first = executed(id, "0.005", "0.01", 1);
    assert!(matches!(
        events(&mut orders, last.clone()).as_slice(),
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled {
                left_book: false,
                ..
            }
        ]
    ));
    assert!(!orders.ledger.settled());
    assert!(matches!(
        events(&mut orders, first.clone()).as_slice(),
        [OrderEvent::Filled {
            left_book: true,
            ..
        }]
    ));
    assert!(orders.ledger.settled());
    assert!(events(&mut orders, last).is_empty());
    assert!(events(&mut orders, first).is_empty());
    assert!(
        orders
            .on_message(&executed(id, "0.005", "0", 3), NOW)
            .is_err()
    );
    assert_eq!(orders.position(), 1_500_000);
}

#[test]
fn history_covers_only_the_unidentified_quantity() {
    let mut orders = orders();
    let id = placed(&mut orders, "test");
    events(&mut orders, executed(id, "0.005", "0.01", 1));
    orders
        .settle(id, &history(id, "Cancelled", "0.01", "65000.5", "0"), NOW)
        .unwrap()
        .unwrap();
    for trade in [1, 2, 2] {
        assert!(events(&mut orders, executed(id, "0.005", "0.005", trade)).is_empty());
    }
    assert!(
        orders
            .on_message(&executed(id, "0.01", "0", 2), NOW)
            .is_err()
    );
    assert!(
        orders
            .on_message(&executed(id, "0.005", "0", 3), NOW)
            .is_err()
    );
    assert_eq!(orders.position(), 1_000_000);
}
