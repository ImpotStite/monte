//! Tests for OKX order entry (spot and perpetual swaps): pure order-state
//! machine tests and end-to-end tests against a local fake OKX HTTP + WS server.

use super::live::{
    OkxLiveConfig, RecoveryLimits, spawn_live_venue_with, spawn_live_venue_with_heartbeat,
};
use super::orders::{CancelAction, OkxOrders, Source};
use super::signing::OkxCredentials;
use super::units::OrderUnits;
use super::{Instrument, MarketId, MarketKind, resolve};
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

fn swap_config(server: &FakeOkxServer) -> OkxLiveConfig {
    OkxLiveConfig {
        instrument: InstrumentId::from("OKX.BTCUSDTP"),
        inst_id: "BTC-USDT-SWAP".to_owned(),
        tick_size: 0.1,
        rest_url: server.rest_url.clone(),
        websocket_url: server.ws_url.clone(),
        credentials: test_credentials(),
        leverage: Some(5),
    }
}

fn test_credentials() -> OkxCredentials {
    OkxCredentials {
        api_key: "test-key".into(),
        secret_key: "test-secret".into(),
        passphrase: "test-pass".into(),
        simulated: true,
    }
}

fn btc_spot_units() -> OrderUnits {
    let inst: Instrument = serde_json::from_value(json!({
        "instType": "SPOT",
        "instId": "BTC-USDT",
        "instIdCode": 3,
        "baseCcy": "BTC",
        "quoteCcy": "USDT",
        "tickSz": "0.1",
        "lotSz": "0.0001",
        "minSz": "0.0001"
    }))
    .unwrap();
    let listed = BTreeMap::from([(MarketKind::Spot, vec![inst.clone()])]);
    let def = resolve(
        &[MarketId {
            inst_id: "BTC-USDT".into(),
        }],
        &listed,
    )
    .unwrap()
    .pop()
    .unwrap();
    OrderUnits::from_instrument(&def, &inst).unwrap()
}

fn btc_perp_units() -> OrderUnits {
    let inst: Instrument = serde_json::from_value(json!({
        "instType": "SWAP",
        "instId": "BTC-USDT-SWAP",
        "instIdCode": 10459,
        "ctType": "linear",
        "ctVal": "0.01",
        "ctMult": "1",
        "ctValCcy": "BTC",
        "settleCcy": "USDT",
        "tickSz": "0.1",
        "lotSz": "0.01",
        "minSz": "0.01",
        "lever": "50"
    }))
    .unwrap();
    let listed = BTreeMap::from([(MarketKind::Perp, vec![inst.clone()])]);
    let def = resolve(
        &[MarketId {
            inst_id: "BTC-USDT-SWAP".into(),
        }],
        &listed,
    )
    .unwrap()
    .pop()
    .unwrap();
    OrderUnits::from_instrument(&def, &inst).unwrap()
}

fn post_only_bid(instrument: &str, id: &str) -> SubmitOrderRequest {
    submit_req(
        instrument,
        id,
        Side::Buy,
        95_000.0,
        0.001,
        true,
        TimeInForce::Gtc,
    )
}

fn submit_req(
    instrument: &str,
    id: &str,
    side: Side,
    price: f64,
    quantity: f64,
    post_only: bool,
    tif: TimeInForce,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side,
        order_type: OrderType::Limit,
        price,
        quantity,
        time_in_force: tif,
        post_only,
        reference_price: None,
    }
}

fn cancel_req(instrument: &str, id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side,
    }
}

#[test]
fn spot_order_lifecycle_with_base_and_quote_fees() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDT"), btc_spot_units(), 42);
    orders.set_base_balance(1.0);

    // Buy 0.001 BTC @ 95000.0 (fee charged in BTC)
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDT", "o1"))
        .unwrap();
    let post = orders.next_post().unwrap();
    let wire: Value = serde_json::from_str(&post.text).unwrap();
    assert_eq!(wire["op"], "batch-orders");
    assert_eq!(wire["args"][0]["tdMode"], "cash");
    assert_eq!(wire["args"][0]["ordType"], "post_only");
    assert_eq!(wire["args"][0]["px"], "95000");
    assert_eq!(wire["args"][0]["sz"], "0.001");
    let cl_ord_id = wire["args"][0]["clOrdId"].as_str().unwrap().to_owned();
    let msg_id = wire["id"].as_str().unwrap().to_owned();

    // For `post_only`, `batch-orders` `sCode: "0"` records `ordId` and waits
    // for the `orders` channel push (`state: "live"`) to emit `Accepted`.
    let reply_events = orders
        .on_message(
            &json!({
                "id": msg_id,
                "op": "batch-orders",
                "code": "0",
                "data": [{
                    "clOrdId": cl_ord_id,
                    "ordId": "okx-1",
                    "sCode": "0",
                    "sMsg": "",
                    "ts": "1700000000001"
                }]
            }),
            5_000,
        )
        .unwrap();
    assert!(reply_events.is_empty());

    let live_events = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT",
                    "ordId": "okx-1",
                    "clOrdId": cl_ord_id,
                    "side": "buy",
                    "state": "live",
                    "accFillSz": "0",
                    "cTime": "1700000000002",
                    "uTime": "1700000000002"
                }]
            }),
            5_500,
        )
        .unwrap();
    assert!(matches!(
        live_events.as_slice(),
        [e] if matches!(&e.event, OrderEvent::Accepted { internal_order_id, venue_order_id, .. }
            if internal_order_id.as_str() == "o1" && venue_order_id.as_str() == "okx-1")
    ));

    // Fill arrives on `orders` channel with fee in BTC (`-0.0000008` BTC paid).
    let fill_events = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT",
                    "ordId": "okx-1",
                    "clOrdId": cl_ord_id,
                    "side": "buy",
                    "state": "filled",
                    "accFillSz": "0.001",
                    "fillSz": "0.001",
                    "fillPx": "95000",
                    "tradeId": "t1",
                    "fillFee": "-0.0000008",
                    "fillFeeCcy": "BTC",
                    "execType": "M",
                    "fillTime": "1700000000010",
                    "uTime": "1700000000010"
                }]
            }),
            6_000,
        )
        .unwrap();
    assert_eq!(fill_events.len(), 1);
    match &fill_events[0].event {
        OrderEvent::Filled {
            fill_id,
            liquidity,
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert_eq!(fill_id, "t1");
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!((quantity - 0.001).abs() < 1e-12);
            assert_eq!(*price, 95_000.0);
            // 0.0000008 BTC * 95000 = 0.076 USDT
            assert!((fee_quote - 0.076).abs() < 1e-9, "got {fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }
    // Base balance increased by 0.001 - 0.0000008
    assert!((orders.base_balance() - (1.0 + 0.001 - 0.0000008)).abs() < 1e-12);
    assert!(!orders.has_open_orders());
}

#[test]
fn perp_contract_conversion_and_maker_rebate() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDTP"), btc_perp_units(), 99);
    // 0.002 BTC = 0.2 contracts (ctVal = 0.01)
    let req = submit_req(
        "OKX.BTCUSDTP",
        "p1",
        Side::Sell,
        96_000.0,
        0.002,
        false,
        TimeInForce::Gtc,
    );
    orders.queue_submit(req).unwrap();
    let post = orders.next_post().unwrap();
    let wire: Value = serde_json::from_str(&post.text).unwrap();
    assert_eq!(wire["args"][0]["tdMode"], "cross");
    assert_eq!(wire["args"][0]["sz"], "0.2");
    let cl_ord_id = wire["args"][0]["clOrdId"].as_str().unwrap().to_owned();

    // `orders` channel reports live + filled with a positive rebate `0.01` USDT.
    let events = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                "data": [{
                    "instId": "BTC-USDT-SWAP",
                    "ordId": "okx-p1",
                    "clOrdId": cl_ord_id,
                    "side": "sell",
                    "state": "filled",
                    "accFillSz": "0.2",
                    "fillSz": "0.2",
                    "fillPx": "96000",
                    "tradeId": "tp1",
                    "fillFee": "0.01",
                    "fillFeeCcy": "USDT",
                    "execType": "M",
                    "fillTime": "1700000000100",
                    "cTime": "1700000000050",
                    "uTime": "1700000000100"
                }]
            }),
            7_000,
        )
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    match &events[1].event {
        OrderEvent::Filled {
            quantity,
            fee_quote,
            ..
        } => {
            assert!((quantity - 0.002).abs() < 1e-12);
            // Positive OKX fillFee is a rebate -> negative fee_quote
            assert!((fee_quote + 0.01).abs() < 1e-12);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
    // Position moved by -20 lots (-0.2 contracts = -0.002 BTC)
    assert_eq!(orders.position_lots(), -20);
}

#[test]
fn in_place_amend_succeeds_and_refused_amend_keeps_parent() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDTP"), btc_perp_units(), 7);
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDTP", "o1"))
        .unwrap();
    let post = orders.next_post().unwrap();
    let wire: Value = serde_json::from_str(&post.text).unwrap();
    let cl_ord_id = wire["args"][0]["clOrdId"].as_str().unwrap().to_owned();
    let msg_id = wire["id"].as_str().unwrap().to_owned();
    orders
        .on_message(
            &json!({
                "id": msg_id, "op": "batch-orders", "code": "0",
                "data": [{"clOrdId": cl_ord_id, "ordId": "okx-1", "sCode": "0", "ts": "1000"}]
            }),
            1_000,
        )
        .unwrap();

    // First amend is refused (e.g. post-only would cross 51019): parent stays resting.
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDTP", "o1", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDTP",
                    "o2",
                    Side::Buy,
                    95_100.0,
                    0.001,
                    true,
                    TimeInForce::Gtc,
                ),
            },
            2_000,
        )
        .unwrap();
    let amend_post = orders.next_post().unwrap();
    let amend_wire: Value = serde_json::from_str(&amend_post.text).unwrap();
    assert_eq!(amend_wire["op"], "batch-amend-orders");
    assert_eq!(amend_wire["args"][0]["cxlOnFail"], false);
    let amend_id = amend_wire["id"].as_str().unwrap().to_owned();
    let req_id = amend_wire["args"][0]["reqId"].as_str().unwrap().to_owned();
    let events = orders
        .on_message(
            &json!({
                "id": amend_id, "op": "batch-amend-orders", "code": "1",
                "data": [{"clOrdId": cl_ord_id, "reqId": req_id, "sCode": "51511", "sMsg": "post only"}]
            }),
            3_000,
        )
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[0].event,
        OrderEvent::CancelRejected { internal_order_id, reason: RejectReason::BatchRolledBack, .. }
            if internal_order_id.as_str() == "o1"
    ));
    assert!(matches!(
        &events[1].event,
        OrderEvent::Rejected { internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), .. }
            if internal_order_id.as_str() == "o2"
    ));
    assert!(orders.has_open_orders());

    // Second amend: `sCode: "0"` only acknowledges receipt; `orders` push with
    // `amendResult: "0"` transitions internal_order_id from o1 to o3.
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDTP", "o1", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDTP",
                    "o3",
                    Side::Buy,
                    94_900.0,
                    0.002,
                    true,
                    TimeInForce::Gtc,
                ),
            },
            4_000,
        )
        .unwrap();
    let amend_post2 = orders.next_post().unwrap();
    let amend_wire2: Value = serde_json::from_str(&amend_post2.text).unwrap();
    assert_eq!(amend_wire2["args"][0]["newPx"], "94900");
    assert_eq!(amend_wire2["args"][0]["newSz"], "0.2");
    let amend_id2 = amend_wire2["id"].as_str().unwrap().to_owned();
    let req_id2 = amend_wire2["args"][0]["reqId"].as_str().unwrap().to_owned();
    let ack_only = orders
        .on_message(
            &json!({
                "id": amend_id2, "op": "batch-amend-orders", "code": "0",
                "data": [{"clOrdId": cl_ord_id, "ordId": "okx-1", "reqId": req_id2, "sCode": "0", "ts": "4500"}]
            }),
            5_000,
        )
        .unwrap();
    assert!(
        ack_only.is_empty(),
        "sCode 0 must wait for orders push amendResult"
    );
    let events2 = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                "data": [{
                    "instId": "BTC-USDT-SWAP", "clOrdId": cl_ord_id, "ordId": "okx-1",
                    "reqId": req_id2, "amendResult": "0", "state": "live",
                    "side": "buy", "sz": "0.2", "accFillSz": "0", "uTime": "4500"
                }]
            }),
            5_100,
        )
        .unwrap();
    assert_eq!(events2.len(), 2);
    assert!(matches!(
        &events2[0].event,
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o1"
    ));
    assert!(matches!(
        &events2[1].event,
        OrderEvent::Accepted { internal_order_id, venue_order_id, .. }
            if internal_order_id.as_str() == "o3" && venue_order_id.as_str() == "okx-1"
    ));
}

#[test]
fn post_only_immediate_cancel_and_ioc_miss_and_cancel_before_send() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDT"), btc_spot_units(), 11);

    // 1. Cancel before send removes locally with nothing on wire.
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDT", "local1"))
        .unwrap();
    let mut extra = Vec::new();
    let action = orders.queue_cancel(
        &cancel_req("OKX.BTCUSDT", "local1", Side::Buy),
        2_000,
        &mut extra,
    );
    assert_eq!(
        action,
        CancelAction::CancelledLocally(vec![InternalOrderId::from("local1")])
    );
    assert!(orders.next_post().is_none());

    // 2. Post-only order pushed directly as `state: "canceled"` -> PostOnlyWouldCross.
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDT", "po1"))
        .unwrap();
    let post = orders.next_post().unwrap();
    let cl_po = serde_json::from_str::<Value>(&post.text).unwrap()["args"][0]["clOrdId"]
        .as_str()
        .unwrap()
        .to_owned();
    let events = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT", "clOrdId": cl_po, "ordId": "okx-po",
                    "side": "buy", "state": "canceled", "accFillSz": "0",
                    "cancelSource": "31", "uTime": "1700000000200"
                }]
            }),
            3_000,
        )
        .unwrap();
    assert!(matches!(
        events.as_slice(),
        [e] if matches!(&e.event, OrderEvent::Rejected { reason: RejectReason::PostOnlyWouldCross(_), .. })
    ));

    // 3. IOC miss pushed as `state: "canceled"` -> Expired (not Rejected).
    orders
        .queue_submit(submit_req(
            "OKX.BTCUSDT",
            "ioc1",
            Side::Buy,
            95_000.0,
            0.001,
            false,
            TimeInForce::Ioc,
        ))
        .unwrap();
    let post = orders.next_post().unwrap();
    let cl_ioc = serde_json::from_str::<Value>(&post.text).unwrap()["args"][0]["clOrdId"]
        .as_str()
        .unwrap()
        .to_owned();
    let events = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT", "clOrdId": cl_ioc, "ordId": "okx-ioc",
                    "side": "buy", "state": "canceled", "accFillSz": "0",
                    "uTime": "1700000000300"
                }]
            }),
            4_000,
        )
        .unwrap();
    assert!(matches!(
        events.as_slice(),
        [e] if matches!(&e.event, OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == "ioc1")
    ));
}

#[test]
fn liquidation_and_unknown_order_are_fatal() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDTP"), btc_perp_units(), 15);
    let err = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                "data": [{
                    "instId": "BTC-USDT-SWAP", "clOrdId": "other", "category": "full_liquidation",
                    "state": "filled"
                }]
            }),
            1_000,
        )
        .unwrap_err();
    assert!(err.message().contains("full_liquidation"), "{err}");

    let err2 = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                "data": [{
                    "instId": "BTC-USDT-SWAP", "clOrdId": "manual-order-1", "category": "normal",
                    "state": "live"
                }]
            }),
            1_000,
        )
        .unwrap_err();
    assert!(err2.message().contains("did not place"), "{err2}");
}

#[test]
fn an_orders_subscription_ended_by_the_connection_limit_is_fatal() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDTP"), btc_perp_units(), 15);
    let notice = |event| json!({"event": event, "channel": "orders", "connCount": "30", "connId": "abcd1234"});
    // OKX sends the plain count with every subscription.
    let events = orders
        .on_message(&notice("channel-conn-count"), 1_000)
        .unwrap();
    assert!(events.is_empty());
    let err = orders
        .on_message(&notice("channel-conn-count-error"), 1_000)
        .unwrap_err();
    assert!(err.message().contains("too many connections"), "{err}");
}

// ---------------------------------------------------------------------------
// Fake OKX HTTP + WebSocket server for end-to-end live session tests
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FakeOkxState {
    pos_mode: String,
    resting_orders: Vec<(String, String)>,
    startup_cancels: Vec<String>,
    set_leverage_calls: Vec<(String, String)>,
    position_contracts: String,
    base_balance: String,
    /// Orders to report on `GET /api/v5/trade/order` during recovery.
    order_statuses: BTreeMap<String, Value>,
    /// Fills to report on `GET /api/v5/trade/fills` during recovery.
    order_fills: BTreeMap<String, Vec<Value>>,
    /// If true, drop the first WS connection right after the first order reply.
    drop_after_first_order: bool,
    /// If true, end every later connection's `orders` subscription, as OKX
    /// does past its connection limit.
    end_resubscriptions: bool,
    ws_connections: usize,
    ws_cancels_received: Vec<String>,
    /// Recorded `timeOut` values sent to `POST /api/v5/trade/cancel-all-after`.
    cancel_all_after_calls: Vec<String>,
    /// Scripted replies for `POST /api/v5/trade/cancel-all-after` (the last repeats).
    cancel_all_after_replies: VecDeque<Value>,
    /// If true, `GET /api/v5/trade/orders-pending` returns an error response.
    fail_pending_orders: bool,
    /// Number of `GET /api/v5/trade/orders-pending` requests handled.
    pending_orders_calls: usize,
}

struct FakeOkxServer {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeOkxState>>,
}

impl FakeOkxServer {
    fn start(initial: FakeOkxState) -> Self {
        let state = Arc::new(Mutex::new(initial));
        let (tx, rx) = std::sync::mpsc::channel();
        let state_bg = Arc::clone(&state);
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let http_addr = http_listener.local_addr().unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                tx.send((
                    format!("http://{http_addr}"),
                    format!("ws://{ws_addr}/ws/v5/private"),
                ))
                .unwrap();

                let s1 = Arc::clone(&state_bg);
                let http_task = tokio::spawn(async move {
                    while let Ok((mut stream, _)) = http_listener.accept().await {
                        let s = Arc::clone(&s1);
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 16384];
                            let n = stream.read(&mut buf).await.unwrap_or(0);
                            let req = String::from_utf8_lossy(&buf[..n]);
                            let first_line = req.lines().next().unwrap_or("");
                            let mut parts = first_line.split_whitespace();
                            let method = parts.next().unwrap_or("GET");
                            let path = parts.next().unwrap_or("/");
                            let body = req
                                .split_once("\r\n\r\n")
                                .map(|(_, b)| b)
                                .unwrap_or("");
                            let resp = handle_fake_http(method, path, body, &s);
                            let resp_str = resp.to_string();
                            let http_resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                resp_str.len(),
                                resp_str
                            );
                            let _ = stream.write_all(http_resp.as_bytes()).await;
                        });
                    }
                });

                let s2 = Arc::clone(&state_bg);
                let ws_task = tokio::spawn(async move {
                    while let Ok((stream, _)) = ws_listener.accept().await {
                        let s = Arc::clone(&s2);
                        tokio::spawn(async move {
                            handle_fake_ws(stream, s).await;
                        });
                    }
                });

                let _ = tokio::join!(http_task, ws_task);
            });
        });
        let (rest_url, ws_url) = rx.recv().unwrap();
        Self {
            rest_url,
            ws_url,
            state,
        }
    }
}

fn handle_fake_http(
    method: &str,
    path: &str,
    body: &str,
    state: &Arc<Mutex<FakeOkxState>>,
) -> Value {
    let mut s = state.lock().unwrap();
    if path.starts_with("/api/v5/public/instruments") {
        if path.contains("instType=SWAP") {
            return json!({
                "code": "0", "msg": "",
                "data": [{
                    "instType": "SWAP", "instId": "BTC-USDT-SWAP", "instIdCode": 10459, "ctType": "linear",
                    "ctVal": "0.01", "ctMult": "1", "ctValCcy": "BTC", "settleCcy": "USDT",
                    "tickSz": "0.1", "lotSz": "0.01", "minSz": "0.01", "lever": "50"
                }]
            });
        }
        return json!({
            "code": "0", "msg": "",
            "data": [{
                "instType": "SPOT", "instId": "BTC-USDT", "instIdCode": 3,
                "baseCcy": "BTC", "quoteCcy": "USDT",
                "tickSz": "0.1", "lotSz": "0.0001", "minSz": "0.0001"
            }]
        });
    }
    if path.starts_with("/api/v5/account/config") {
        let mode = if s.pos_mode.is_empty() {
            "net_mode".to_owned()
        } else {
            s.pos_mode.clone()
        };
        return json!({"code": "0", "msg": "", "data": [{"uid": "uid-test-1", "posMode": mode}]});
    }
    if path.starts_with("/api/v5/account/set-leverage") && method == "POST" {
        let v: Value = serde_json::from_str(body).unwrap_or_default();
        s.set_leverage_calls.push((
            v["instId"].as_str().unwrap_or("").to_owned(),
            v["lever"].as_str().unwrap_or("").to_owned(),
        ));
        return json!({"code": "0", "msg": "", "data": [{}]});
    }
    if path.starts_with("/api/v5/trade/cancel-all-after") && method == "POST" {
        let v: Value = serde_json::from_str(body).unwrap_or_default();
        let timeout = v["timeOut"].as_str().unwrap_or("").to_owned();
        s.cancel_all_after_calls.push(timeout);
        if let Some(reply) = if s.cancel_all_after_replies.len() > 1 {
            s.cancel_all_after_replies.pop_front()
        } else {
            s.cancel_all_after_replies.front().cloned()
        } {
            return reply;
        }
        return json!({"code": "0", "msg": "", "data": [{"triggerTime": "1700000030000", "ts": "1700000000000"}]});
    }
    if path.starts_with("/api/v5/trade/orders-pending") {
        s.pending_orders_calls += 1;
        if s.fail_pending_orders {
            return json!({"code": "50001", "msg": "service temporarily unavailable", "data": []});
        }
        let data: Vec<Value> = s
            .resting_orders
            .iter()
            .map(|(inst, ord)| json!({"instId": inst, "ordId": ord}))
            .collect();
        return json!({"code": "0", "msg": "", "data": data});
    }
    if path.starts_with("/api/v5/trade/cancel-batch-orders") && method == "POST" {
        let items: Vec<Value> = serde_json::from_str(body).unwrap_or_default();
        for item in &items {
            if let Some(ord) = item["ordId"].as_str() {
                s.startup_cancels.push(ord.to_owned());
                s.resting_orders.retain(|(_, id)| id != ord);
            }
            if let Some(cl) = item["clOrdId"].as_str() {
                s.ws_cancels_received.push(cl.to_owned());
            }
        }
        return json!({"code": "0", "msg": "", "data": []});
    }
    if path.starts_with("/api/v5/account/positions") {
        let pos = if s.position_contracts.is_empty() {
            "0".to_owned()
        } else {
            s.position_contracts.clone()
        };
        return json!({
            "code": "0", "msg": "",
            "data": [{"instId": "BTC-USDT-SWAP", "pos": pos}]
        });
    }
    if path.starts_with("/api/v5/account/balance") {
        let bal = if s.base_balance.is_empty() {
            "1.0".to_owned()
        } else {
            s.base_balance.clone()
        };
        return json!({
            "code": "0", "msg": "",
            "data": [{"details": [{"ccy": "BTC", "cashBal": bal, "eq": bal}]}]
        });
    }
    if path.starts_with("/api/v5/trade/order?") {
        let cl_ord_id = path
            .split("clOrdId=")
            .nth(1)
            .unwrap_or("")
            .split('&')
            .next()
            .unwrap_or("");
        if let Some(status) = s.order_statuses.get(cl_ord_id).cloned() {
            return json!({"code": "0", "msg": "", "data": [status]});
        }
        return json!({"code": "51603", "msg": "Order does not exist", "data": []});
    }
    if path.starts_with("/api/v5/trade/fills?") {
        let ord_id = path
            .split("ordId=")
            .nth(1)
            .unwrap_or("")
            .split('&')
            .next()
            .unwrap_or("");
        let fills = s.order_fills.get(ord_id).cloned().unwrap_or_default();
        return json!({"code": "0", "msg": "", "data": fills});
    }
    json!({"code": "0", "msg": "", "data": []})
}

async fn handle_fake_ws(stream: tokio::net::TcpStream, state: Arc<Mutex<FakeOkxState>>) {
    let Ok(mut ws) = accept_async(stream).await else {
        return;
    };
    let conn_idx = {
        let mut s = state.lock().unwrap();
        s.ws_connections += 1;
        s.ws_connections
    };
    let mut venue_ids = BTreeMap::new();
    while let Some(Ok(msg)) = ws.next().await {
        let Message::Text(text) = msg else {
            continue;
        };
        if text.as_str() == "ping" {
            let _ = ws.send(Message::Text("pong".into())).await;
            continue;
        }
        let Ok(mut v) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        if v["op"].as_str().is_some_and(|op| op.starts_with("batch-")) {
            let mut refused = Vec::new();
            for arg in v["args"].as_array_mut().unwrap() {
                match arg["instIdCode"].as_u64() {
                    Some(3) => arg["instId"] = json!("BTC-USDT"),
                    Some(10459) => arg["instId"] = json!("BTC-USDT-SWAP"),
                    _ => refused.push(json!({
                        "clOrdId": arg["clOrdId"],
                        "ordId": "",
                        "sCode": "50014",
                        "sMsg": "Parameter instIdCode can not be empty."
                    })),
                }
            }
            if !refused.is_empty() {
                let reply = json!({"id": v["id"], "op": v["op"], "code": "1", "data": refused});
                let _ = ws.send(Message::Text(reply.to_string().into())).await;
                continue;
            }
        }
        match v["op"].as_str() {
            Some("login") => {
                let _ = ws
                    .send(Message::Text(
                        json!({"event": "login", "code": "0", "msg": ""})
                            .to_string()
                            .into(),
                    ))
                    .await;
            }
            Some("subscribe") => {
                let _ = ws
                    .send(Message::Text(
                        json!({"event": "subscribe", "arg": v["args"][0]})
                            .to_string()
                            .into(),
                    ))
                    .await;
                if conn_idx > 1 && state.lock().unwrap().end_resubscriptions {
                    let notice = json!({
                        "event": "channel-conn-count-error", "channel": "orders",
                        "connCount": "30", "connId": "abcd1234"
                    });
                    let _ = ws.send(Message::Text(notice.to_string().into())).await;
                }
            }
            Some("batch-orders") => {
                let msg_id = v["id"].as_str().unwrap_or("").to_owned();
                let args = v["args"].as_array().cloned().unwrap_or_default();
                let mut reply_data = Vec::new();
                for (i, arg) in args.iter().enumerate() {
                    let cl = arg["clOrdId"].as_str().unwrap_or("").to_owned();
                    let ord_id = format!("okx-{conn_idx}-{i}");
                    venue_ids.insert(cl.clone(), ord_id.clone());
                    reply_data.push(json!({
                        "clOrdId": cl,
                        "ordId": ord_id,
                        "sCode": "0",
                        "sMsg": "",
                        "ts": "1700000000010"
                    }));
                    // Prepare recovery status if we drop after first order.
                    let mut s = state.lock().unwrap();
                    if s.drop_after_first_order && conn_idx == 1 {
                        let inst = arg["instId"].as_str().unwrap_or("").to_owned();
                        let side = arg["side"].as_str().unwrap_or("buy").to_owned();
                        let sz = arg["sz"].as_str().unwrap_or("0.1").to_owned();
                        let px = arg["px"].as_str().unwrap_or("95000").to_owned();
                        s.order_statuses.insert(
                            cl.clone(),
                            json!({
                                "instId": inst,
                                "ordId": ord_id,
                                "clOrdId": cl,
                                "side": side,
                                "state": "filled",
                                "accFillSz": sz,
                                "uTime": "1700000000050"
                            }),
                        );
                        s.order_fills.insert(
                            ord_id.clone(),
                            vec![json!({
                                "instId": inst,
                                "ordId": ord_id,
                                "tradeId": "rec-t1",
                                "side": side,
                                "fillPx": px,
                                "fillSz": sz,
                                "fee": "-0.02",
                                "feeCcy": "USDT",
                                "execType": "M",
                                "ts": "1700000000050"
                            })],
                        );
                        s.position_contracts = sz;
                    }
                }
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "id": msg_id,
                            "op": "batch-orders",
                            "code": "0",
                            "data": reply_data
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
                let should_drop = {
                    let s = state.lock().unwrap();
                    s.drop_after_first_order && conn_idx == 1
                };
                if should_drop {
                    let _ = ws.close(None).await;
                    return;
                }
                // Push `state: "live"` on `orders` channel so `post_only`
                // orders transition to `Accepted` as on real OKX v5.
                let live_pushes: Vec<Value> = args
                    .iter()
                    .enumerate()
                    .map(|(i, arg)| {
                        json!({
                            "instId": arg["instId"].as_str().unwrap_or(""),
                            "ordId": format!("okx-{conn_idx}-{i}"),
                            "clOrdId": arg["clOrdId"].as_str().unwrap_or(""),
                            "side": arg["side"].as_str().unwrap_or("buy"),
                            "state": "live",
                            "accFillSz": "0",
                            "cTime": "1700000000011",
                            "uTime": "1700000000011"
                        })
                    })
                    .collect();
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "orders"},
                            "data": live_pushes
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
            }
            Some("batch-amend-orders") => {
                let msg_id = v["id"].as_str().unwrap_or("").to_owned();
                let args = v["args"].as_array().cloned().unwrap_or_default();
                let reply_data: Vec<Value> = args
                    .iter()
                    .map(|arg| {
                        json!({
                            "clOrdId": arg["clOrdId"].as_str().unwrap_or(""),
                            "reqId": arg["reqId"].as_str().unwrap_or(""),
                            "ordId": venue_ids.get(arg["clOrdId"].as_str().unwrap()),
                            "sCode": "0",
                            "sMsg": "",
                            "ts": "1700000000020"
                        })
                    })
                    .collect();
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "id": msg_id,
                            "op": "batch-amend-orders",
                            "code": "0",
                            "data": reply_data
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
                let amend_pushes: Vec<Value> = args
                    .iter()
                    .map(|arg| {
                        json!({
                            "instId": arg["instId"].as_str().unwrap_or(""),
                            "ordId": venue_ids.get(arg["clOrdId"].as_str().unwrap()),
                            "clOrdId": arg["clOrdId"].as_str().unwrap_or(""),
                            "reqId": arg["reqId"].as_str().unwrap_or(""),
                            "amendResult": "0",
                            "state": "live",
                            "accFillSz": "0",
                            "uTime": "1700000000021"
                        })
                    })
                    .collect();
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "orders"},
                            "data": amend_pushes
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
            }
            Some("batch-cancel-orders") => {
                let msg_id = v["id"].as_str().unwrap_or("").to_owned();
                let args = v["args"].as_array().cloned().unwrap_or_default();
                let mut reply_data = Vec::new();
                let mut push_data = Vec::new();
                for arg in &args {
                    let cl = arg["clOrdId"].as_str().unwrap_or("").to_owned();
                    let inst = arg["instId"].as_str().unwrap_or("").to_owned();
                    state.lock().unwrap().ws_cancels_received.push(cl.clone());
                    reply_data.push(json!({"clOrdId": cl, "sCode": "0", "sMsg": ""}));
                    push_data.push(json!({
                        "instId": inst,
                        "clOrdId": cl,
                        "state": "canceled",
                        "accFillSz": "0",
                        "uTime": "1700000000099"
                    }));
                }
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "id": msg_id,
                            "op": "batch-cancel-orders",
                            "code": "0",
                            "data": reply_data
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "orders"},
                            "data": push_data
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
            }
            _ => {}
        }
    }
}

fn poll_until(
    venue: &mut impl ExecutionVenue,
    timeout: Duration,
    mut pred: impl FnMut(&OrderEvent) -> bool,
) -> Vec<OrderEvent> {
    let deadline = Instant::now() + timeout;
    let mut collected = Vec::new();
    while Instant::now() < deadline {
        for event in venue.poll() {
            let hit = pred(&event);
            collected.push(event);
            if hit {
                return collected;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    collected
}

#[test]
fn startup_cancels_own_resting_orders_and_refuses_other_instrument() {
    // Own resting order is cancelled at startup and leverage is set.
    let server = FakeOkxServer::start(FakeOkxState {
        resting_orders: vec![("BTC-USDT-SWAP".into(), "stale-1".into())],
        ..Default::default()
    });
    let (venue, info) =
        spawn_live_venue_with(swap_config(&server), RecoveryLimits::default()).unwrap();
    assert_eq!(info.definition.instrument, "OKX.BTCUSDTP");
    assert_eq!(
        server.state.lock().unwrap().startup_cancels,
        vec!["stale-1"]
    );
    assert_eq!(
        server.state.lock().unwrap().set_leverage_calls,
        vec![("BTC-USDT-SWAP".into(), "5".into())]
    );
    drop(venue);

    // Resting order on another instrument stops startup.
    let server2 = FakeOkxServer::start(FakeOkxState {
        resting_orders: vec![("ETH-USDT-SWAP".into(), "other-1".into())],
        ..Default::default()
    });
    let err = spawn_live_venue_with(swap_config(&server2), RecoveryLimits::default())
        .err()
        .expect("should refuse resting order on another instrument");
    assert!(err.message().contains("ETH-USDT-SWAP"), "{err}");

    // Hedge mode (`long_short_mode`) stops startup on perps.
    let server3 = FakeOkxServer::start(FakeOkxState {
        pos_mode: "long_short_mode".into(),
        ..Default::default()
    });
    let err3 = spawn_live_venue_with(swap_config(&server3), RecoveryLimits::default())
        .err()
        .expect("should refuse long_short_mode");
    assert!(err3.message().contains("net_mode"), "{err3}");
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let server = FakeOkxServer::start(FakeOkxState::default());
    let (mut venue, _) = spawn_live_venue_with(
        OkxLiveConfig {
            instrument: InstrumentId::from("OKX.BTCUSDT"),
            inst_id: "BTC-USDT".into(),
            tick_size: 0.1,
            rest_url: server.rest_url,
            websocket_url: server.ws_url,
            credentials: test_credentials(),
            leverage: None,
        },
        RecoveryLimits::default(),
    )
    .unwrap();

    // 1. Locally refused submit (off tick) -> timed with default (no send_start_ts).
    venue
        .submit(submit_req(
            "OKX.BTCUSDT",
            "bad1",
            Side::Buy,
            95_000.05,
            0.001,
            true,
            TimeInForce::Gtc,
        ))
        .unwrap();
    // 2. Valid submit -> sent and timed with send_start_ts & send_done_ts.
    venue.submit(post_only_bid("OKX.BTCUSDT", "ok1")).unwrap();

    let events = poll_until(
        &mut venue,
        Duration::from_secs(3),
        |e| matches!(e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "ok1"),
    );
    assert!(events.iter().any(|e| matches!(
        e,
        OrderEvent::Rejected { internal_order_id, reason: RejectReason::InvalidPrice(_), .. }
            if internal_order_id.as_str() == "bad1"
    )));

    // 3. Cancel the resting order -> sent and timed.
    venue
        .cancel(cancel_req("OKX.BTCUSDT", "ok1", Side::Buy))
        .unwrap();
    let cancel_events = poll_until(
        &mut venue,
        Duration::from_secs(3),
        |e| matches!(e, OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "ok1"),
    );
    assert!(!cancel_events.is_empty());

    crate::worker::assert_timings_unordered(
        &mut venue,
        [("bad1", false), ("ok1", true), ("ok1", true)],
    );
}

#[test]
fn reconnect_recovery_settles_missed_fill_and_confirms_position() {
    let server = FakeOkxServer::start(FakeOkxState {
        drop_after_first_order: true,
        position_contracts: "0".into(),
        ..Default::default()
    });
    let (mut venue, _) = spawn_live_venue_with(
        swap_config(&server),
        RecoveryLimits {
            reconnect: Duration::from_secs(5),
            settle: Duration::from_secs(5),
            poll: Duration::from_millis(50),
        },
    )
    .unwrap();

    venue.submit(post_only_bid("OKX.BTCUSDTP", "rec1")).unwrap();

    // Fake server drops WS right after accepting rec1, then recovery settles
    // rec1 from REST order status + fills and confirms position == 0.1 contracts.
    let events = poll_until(&mut venue, Duration::from_secs(5), |e| {
        matches!(e, OrderEvent::Filled { internal_order_id, fill_id, .. }
            if internal_order_id.as_str() == "rec1" && fill_id == "rec-t1")
    });
    assert!(events.iter().any(|e| matches!(
        e,
        OrderEvent::Filled { internal_order_id, quantity, fee_quote, .. }
            if internal_order_id.as_str() == "rec1"
            && (quantity - 0.001).abs() < 1e-12
            && (fee_quote - 0.02).abs() < 1e-9
    )));
    assert!(venue.check_health().is_ok());
    assert!(server.state.lock().unwrap().ws_connections >= 2);
}

#[test]
fn a_subscription_ended_while_recovering_is_fatal() {
    let server = FakeOkxServer::start(FakeOkxState {
        drop_after_first_order: true,
        end_resubscriptions: true,
        ..Default::default()
    });
    let (mut venue, _) = spawn_live_venue_with(
        swap_config(&server),
        RecoveryLimits {
            reconnect: Duration::from_secs(5),
            settle: Duration::from_secs(5),
            poll: Duration::from_millis(50),
        },
    )
    .unwrap();
    // Recovery's first look at the open orders fails, so it waits and reads
    // the notice. The second look works, so it would otherwise resume.
    let seen = {
        let mut state = server.state.lock().unwrap();
        state.fail_pending_orders = true;
        state.pending_orders_calls
    };
    venue.submit(post_only_bid("OKX.BTCUSDTP", "rec1")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().pending_orders_calls == seen && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    server.state.lock().unwrap().fail_pending_orders = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let error = venue.check_health().expect_err("quoting without fills");
    assert!(error.message().contains("too many connections"), "{error}");
}

#[test]
fn ioc_order_type_and_post_only_cross_after_scode_0() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDT"), btc_spot_units(), 77);

    // 1. OrderManager sends OrderType::Ioc + TimeInForce::Ioc — must be accepted!
    let mut ioc_req = submit_req(
        "OKX.BTCUSDT",
        "ioc_om",
        Side::Buy,
        95_000.0,
        0.001,
        false,
        TimeInForce::Ioc,
    );
    ioc_req.order_type = OrderType::Ioc;
    orders.queue_submit(ioc_req).unwrap();
    let post = orders.next_post().unwrap();
    let wire: Value = serde_json::from_str(&post.text).unwrap();
    assert_eq!(wire["args"][0]["ordType"], "ioc");

    // 2. Crossing post_only gets sCode: "0" on batch-orders, then state: "canceled"
    // on orders channel (never state: "live") -> must emit Rejected(PostOnlyWouldCross).
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDT", "po_cross"))
        .unwrap();
    let post2 = orders.next_post().unwrap();
    let wire2: Value = serde_json::from_str(&post2.text).unwrap();
    let msg_id = wire2["id"].as_str().unwrap().to_owned();
    let cl_ord_id = wire2["args"][0]["clOrdId"].as_str().unwrap().to_owned();

    let reply_events = orders
        .on_message(
            &json!({
                "id": msg_id, "op": "batch-orders", "code": "0",
                "data": [{"clOrdId": cl_ord_id, "ordId": "okx-po2", "sCode": "0", "ts": "1000"}]
            }),
            2_000,
        )
        .unwrap();
    assert!(reply_events.is_empty());

    let push_events = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT", "clOrdId": cl_ord_id, "ordId": "okx-po2",
                    "side": "buy", "state": "canceled", "accFillSz": "0",
                    "cancelSource": "31", "uTime": "1700000000500"
                }]
            }),
            3_000,
        )
        .unwrap();
    assert!(matches!(
        push_events.as_slice(),
        [e] if matches!(&e.event, OrderEvent::Rejected { internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), .. }
            if internal_order_id.as_str() == "po_cross")
    ));
}

#[test]
fn amend_parent_gone_51503_and_child_cancel_and_left_book_and_51402() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDTP"), btc_perp_units(), 88);
    orders
        .queue_submit(submit_req(
            "OKX.BTCUSDTP",
            "p1",
            Side::Buy,
            95_000.0,
            0.002,
            false,
            TimeInForce::Gtc,
        ))
        .unwrap();
    let post = orders.next_post().unwrap();
    let wire: Value = serde_json::from_str(&post.text).unwrap();
    let cl = wire["args"][0]["clOrdId"].as_str().unwrap().to_owned();
    let msg_id = wire["id"].as_str().unwrap().to_owned();
    orders
        .on_message(
            &json!({
                "id": msg_id, "op": "batch-orders", "code": "0",
                "data": [{"clOrdId": cl, "ordId": "okx-1", "sCode": "0", "ts": "1000"}]
            }),
            1_000,
        )
        .unwrap();

    // 1. 51503 (parent already gone) emits ONLY Rejected(child, ReplacedOrderGone),
    // NOT CancelRejected(parent).
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDTP", "p1", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDTP",
                    "c1",
                    Side::Buy,
                    94_900.0,
                    0.002,
                    false,
                    TimeInForce::Gtc,
                ),
            },
            2_000,
        )
        .unwrap();
    let ap = orders.next_post().unwrap();
    let aw: Value = serde_json::from_str(&ap.text).unwrap();
    let evs = orders
        .on_message(
            &json!({
                "id": aw["id"], "op": "batch-amend-orders", "code": "1",
                "data": [{"clOrdId": cl, "reqId": aw["args"][0]["reqId"], "sCode": "51503", "sMsg": "gone"}]
            }),
            2_500,
        )
        .unwrap();
    assert_eq!(evs.len(), 1);
    assert!(matches!(
        &evs[0].event,
        OrderEvent::Rejected { internal_order_id, reason: RejectReason::ReplacedOrderGone, .. }
            if internal_order_id.as_str() == "c1"
    ));

    // 2. Cancelling the child of an in-flight amend holds the cancel until the
    // amend resolves; if the amend is refused (e.g. 51511), NO cancel is sent
    // and the parent stays resting.
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDTP", "p1", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDTP",
                    "c2",
                    Side::Buy,
                    94_800.0,
                    0.002,
                    false,
                    TimeInForce::Gtc,
                ),
            },
            3_000,
        )
        .unwrap();
    let ap2 = orders.next_post().unwrap();
    let aw2: Value = serde_json::from_str(&ap2.text).unwrap();
    let mut extra = Vec::new();
    let action = orders.queue_cancel(
        &cancel_req("OKX.BTCUSDTP", "c2", Side::Buy),
        3_100,
        &mut extra,
    );
    assert_eq!(action, CancelAction::Queued);
    assert!(orders.is_queued(&InternalOrderId::from("c2")));
    assert!(
        orders.next_post().is_none(),
        "child cancel must wait for amend to resolve"
    );
    // Amend fails asynchronously (`sCode: "0"` then `orders` push `amendResult: "-1"`).
    let ack2 = orders
        .on_message(
            &json!({
                "id": aw2["id"], "op": "batch-amend-orders", "code": "0",
                "data": [{"clOrdId": cl, "reqId": aw2["args"][0]["reqId"], "sCode": "0"}]
            }),
            3_150,
        )
        .unwrap();
    assert!(ack2.is_empty());
    let fail_evs = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                "data": [{
                    "instId": "BTC-USDT-SWAP", "clOrdId": cl, "ordId": "okx-1",
                    "reqId": aw2["args"][0]["reqId"], "amendResult": "-1",
                    "code": "51511", "msg": "post only", "state": "live",
                    "accFillSz": "0", "uTime": "1700000000500"
                }]
            }),
            3_200,
        )
        .unwrap();
    assert_eq!(fail_evs.len(), 2);
    assert!(matches!(
        &fail_evs[0].event,
        OrderEvent::CancelRejected { internal_order_id, reason: RejectReason::BatchRolledBack, .. }
            if internal_order_id.as_str() == "p1"
    ));
    assert!(matches!(
        &fail_evs[1].event,
        OrderEvent::Rejected { internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), .. }
            if internal_order_id.as_str() == "c2"
    ));
    assert!(!orders.is_queued(&InternalOrderId::from("c2")));
    assert!(
        orders.next_post().is_none(),
        "no cancel may be sent for rolled-back parent"
    );

    // 3. Held child cancel flushes AFTER `amendResult: "0"` and attributes any
    // cancel error (`50011`, `51400`) to the child `c3`, never the parent `p1`.
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDTP", "p1", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDTP",
                    "c3",
                    Side::Buy,
                    94_700.0,
                    0.002,
                    false,
                    TimeInForce::Gtc,
                ),
            },
            3_250,
        )
        .unwrap();
    let ap3 = orders.next_post().unwrap();
    let aw3: Value = serde_json::from_str(&ap3.text).unwrap();
    assert_eq!(
        orders.queue_cancel(
            &cancel_req("OKX.BTCUSDTP", "c3", Side::Buy),
            3_260,
            &mut extra
        ),
        CancelAction::Queued
    );
    let ok_evs = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                "data": [{
                    "instId": "BTC-USDT-SWAP", "clOrdId": cl, "ordId": "okx-1",
                    "reqId": aw3["args"][0]["reqId"], "amendResult": "0",
                    "state": "live", "sz": "0.2", "accFillSz": "0", "uTime": "1700000000600"
                }]
            }),
            3_300,
        )
        .unwrap();
    assert_eq!(ok_evs.len(), 2);
    let cp = orders
        .next_post()
        .expect("held child cancel must flush after amendResult 0");
    assert_eq!(cp.requests, vec![InternalOrderId::from("c3")]);
    let cw: Value = serde_json::from_str(&cp.text).unwrap();
    // 51400 on an accepted order maps to OrderAlreadyFilled (PendingFill) for c3.
    let cancel_evs = orders
        .on_message(
            &json!({
                "id": cw["id"], "op": "batch-cancel-orders", "code": "1",
                "data": [{"clOrdId": cl, "sCode": "51400", "sMsg": "order does not exist"}]
            }),
            3_350,
        )
        .unwrap();
    assert!(matches!(
        cancel_evs.as_slice(),
        [e] if matches!(
            &e.event,
            OrderEvent::CancelRejected { internal_order_id, reason: RejectReason::OrderAlreadyFilled, .. }
                if internal_order_id.as_str() == "c3"
        )
    ));

    // 4. Full fill emits `left_book: true` for c3, and a subsequent late
    // `state: "live"` push on the finished `clOrdId` is fatal.
    let fill_evs = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                "data": [{
                    "instId": "BTC-USDT-SWAP", "clOrdId": cl, "ordId": "okx-1",
                    "side": "buy", "state": "filled", "accFillSz": "0.2",
                    "fillSz": "0.2", "fillPx": "95000", "tradeId": "tf1",
                    "fillFee": "-0.01", "fillFeeCcy": "USDT", "execType": "M",
                    "fillTime": "1700000000900", "uTime": "1700000000900"
                }]
            }),
            3_500,
        )
        .unwrap();
    assert!(fill_evs.iter().any(|e| matches!(
        &e.event,
        OrderEvent::Filled { internal_order_id, left_book: true, .. }
            if internal_order_id.as_str() == "c3"
    )));
    let late_live = orders.on_message(
        &json!({
            "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
            "data": [{
                "instId": "BTC-USDT-SWAP", "clOrdId": cl, "ordId": "okx-1",
                "side": "buy", "state": "live", "accFillSz": "0", "uTime": "1700000001000"
            }]
        }),
        3_600,
    );
    assert!(
        late_live.is_err(),
        "late live push for closed clOrdId must be fatal"
    );
}

#[test]
fn post_only_cancel_source_distinguishes_cross_from_stp() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDT"), btc_spot_units(), 555);
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDT", "po-stp"))
        .unwrap();
    let p = orders.next_post().unwrap();
    let w: Value = serde_json::from_str(&p.text).unwrap();
    let cl = w["args"][0]["clOrdId"].as_str().unwrap().to_owned();
    // cancelSource "32" (self-trade prevention) on a never-accepted post_only
    // order must emit Expired, not PostOnlyWouldCross.
    let evs = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT", "clOrdId": cl, "ordId": "okx-stp",
                    "side": "buy", "state": "canceled", "accFillSz": "0",
                    "cancelSource": "32", "cancelSourceReason": "Self trade prevention",
                    "uTime": "1700000000100"
                }]
            }),
            1_000,
        )
        .unwrap();
    assert!(matches!(
        evs.as_slice(),
        [e] if matches!(&e.event, OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == "po-stp")
    ));

    // A plain `limit` order cancelled before ack (e.g. STP/MMP) must also emit
    // Expired cleanly rather than panicking after removal.
    orders
        .queue_submit(submit_req(
            "OKX.BTCUSDT",
            "lim-stp",
            Side::Buy,
            95_000.0,
            0.001,
            false,
            TimeInForce::Gtc,
        ))
        .unwrap();
    let p2 = orders.next_post().unwrap();
    let w2: Value = serde_json::from_str(&p2.text).unwrap();
    let cl2 = w2["args"][0]["clOrdId"].as_str().unwrap().to_owned();
    let evs2 = orders
        .on_message(
            &json!({
                "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                "data": [{
                    "instId": "BTC-USDT", "clOrdId": cl2, "ordId": "okx-lim-stp",
                    "side": "buy", "state": "canceled", "accFillSz": "0",
                    "cancelSource": "32", "cancelSourceReason": "Self trade prevention",
                    "uTime": "1700000000200"
                }]
            }),
            2_000,
        )
        .unwrap();
    assert!(matches!(
        evs2.as_slice(),
        [e] if matches!(&e.event, OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == "lim-stp")
    ));
}

#[test]
fn live_replace_timing_and_shutdown_cancel_sweep() {
    let server = FakeOkxServer::start(FakeOkxState::default());
    let (mut venue, _) =
        spawn_live_venue_with(swap_config(&server), RecoveryLimits::default()).unwrap();

    venue.submit(post_only_bid("OKX.BTCUSDTP", "o1")).unwrap();
    let accepted = poll_until(
        &mut venue,
        Duration::from_secs(3),
        |e| matches!(e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o1"),
    );
    assert!(!accepted.is_empty());

    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("OKX.BTCUSDTP", "o1", Side::Buy),
            submit: submit_req(
                "OKX.BTCUSDTP",
                "o2",
                Side::Buy,
                94_900.0,
                0.001,
                true,
                TimeInForce::Gtc,
            ),
        })
        .unwrap();
    let replaced = poll_until(
        &mut venue,
        Duration::from_secs(3),
        |e| matches!(e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o2"),
    );
    assert!(replaced.iter().any(|e| matches!(
        e,
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o1"
    )));
    let timings = venue.poll_action_lifecycle_timestamps();
    assert!(
        timings.iter().any(|t| t.internal_order_id.as_str() == "o2"
            && t.timing.send_start_ts.is_some()
            && t.timing.send_done_ts.is_some()),
        "replace o2 must be timed: {timings:?}"
    );

    // Dropping the venue with o2 still open must trigger WS shutdown cancel!
    drop(venue);
    assert!(
        !server.state.lock().unwrap().ws_cancels_received.is_empty(),
        "dropping venue with open order must cancel it"
    );
}

#[test]
fn rejection_replies_preserve_exchange_venue_ts() {
    let mut orders = OkxOrders::new(InstrumentId::from("OKX.BTCUSDT"), btc_spot_units(), 777);

    // 1. Place rejection with per-item `ts` (ms) preserves `venue_ts`.
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDT", "r1"))
        .unwrap();
    let p1 = orders.next_post().unwrap();
    let w1: Value = serde_json::from_str(&p1.text).unwrap();
    let cl1 = w1["args"][0]["clOrdId"].as_str().unwrap().to_owned();
    let evs1 = orders
        .on_message(
            &json!({
                "id": w1["id"], "op": "batch-orders", "code": "1",
                "outTime": "1700000000123456",
                "data": [{"clOrdId": cl1, "sCode": "51008", "sMsg": "insufficient", "ts": "1700000000123"}]
            }),
            9_999,
        )
        .unwrap();
    assert_eq!(evs1.len(), 1);
    assert_eq!(evs1[0].venue_ts, Some(1_700_000_000_123_000_000));

    // 2. Empty `data: []` rejection falls back to reply `outTime` (us -> ns).
    orders
        .queue_submit(post_only_bid("OKX.BTCUSDT", "r2"))
        .unwrap();
    let p2 = orders.next_post().unwrap();
    let w2: Value = serde_json::from_str(&p2.text).unwrap();
    let evs2 = orders
        .on_message(
            &json!({
                "id": w2["id"], "op": "batch-orders", "code": "50011",
                "msg": "rate limit", "outTime": "1700000000456789", "data": []
            }),
            9_999,
        )
        .unwrap();
    assert_eq!(evs2.len(), 1);
    assert_eq!(evs2[0].venue_ts, Some(1_700_000_000_456_789_000));
}

fn spawn_with_heartbeat(server: &FakeOkxServer) -> crate::worker::WorkerVenue {
    spawn_live_venue_with_heartbeat(
        swap_config(server),
        RecoveryLimits {
            reconnect: Duration::from_secs(2),
            settle: Duration::from_secs(2),
            poll: Duration::from_millis(50),
        },
        Duration::from_millis(80),
    )
    .unwrap()
    .0
}

fn wait_for_caa_calls(
    state: &Arc<Mutex<FakeOkxState>>,
    timeout: Duration,
    predicate: impl Fn(&[String]) -> bool,
) -> Vec<String> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let calls = state.lock().unwrap().cancel_all_after_calls.clone();
        if predicate(&calls) || std::time::Instant::now() >= deadline {
            return calls;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
}

#[test]
fn dead_man_switch_arms_at_startup_refreshes_on_heartbeat_and_disarms_on_clean_shutdown() {
    let server = FakeOkxServer::start(FakeOkxState::default());
    let venue = spawn_with_heartbeat(&server);

    // 1. Startup arms with "30", heartbeat refreshes with "30".
    let calls = wait_for_caa_calls(&server.state, Duration::from_secs(3), |c| c.len() >= 2);
    assert!(
        calls.len() >= 2,
        "expected startup + refresh calls: {calls:?}"
    );
    assert_eq!(calls[0], "30");
    assert_eq!(calls[1], "30");

    // 2. Clean shutdown (no open orders) disarms with "0".
    drop(venue);
    let calls = wait_for_caa_calls(&server.state, Duration::from_secs(3), |c| {
        c.last().map(String::as_str) == Some("0")
    });
    assert_eq!(
        calls.last().map(String::as_str),
        Some("0"),
        "clean shutdown must disarm cancel-all-after with timeOut=0: {calls:?}"
    );
}

#[test]
fn dead_man_switch_startup_arm_failure_aborts_startup() {
    let mut initial = FakeOkxState::default();
    initial.cancel_all_after_replies.push_back(json!({
        "code": "50001", "msg": "cancel-all-after refused", "data": []
    }));
    let server = FakeOkxServer::start(initial);
    let err = spawn_live_venue_with(swap_config(&server), RecoveryLimits::default())
        .err()
        .expect("startup must fail when arming cancel-all-after fails");
    assert!(
        err.message().contains("dead-man switch"),
        "unexpected error: {}",
        err.message()
    );
}

#[test]
fn dead_man_switch_refresh_failure_triggers_recovery_and_rearms() {
    let mut initial = FakeOkxState::default();
    initial.cancel_all_after_replies.extend([
        // 1. Startup arm succeeds.
        json!({"code": "0", "msg": "", "data": [{"triggerTime": "1700000030000", "ts": "1700000000000"}]}),
        // 2. Heartbeat refresh fails -> triggers disconnect recovery.
        json!({"code": "50001", "msg": "transient caa error", "data": []}),
        // 3. Recovery re-arm (and subsequent calls) succeed.
        json!({"code": "0", "msg": "", "data": [{"triggerTime": "1700000060000", "ts": "1700000030000"}]}),
    ]);
    let server = FakeOkxServer::start(initial);
    let mut venue = spawn_with_heartbeat(&server);

    // Wait for startup arm, failed refresh, and recovery reconnect + re-arm.
    let calls = wait_for_caa_calls(&server.state, Duration::from_secs(3), |c| c.len() >= 3);
    assert!(
        calls.len() >= 3,
        "expected startup, failed refresh, re-arm: {calls:?}"
    );
    assert_eq!(calls[0], "30");
    assert_eq!(calls[1], "30");
    assert_eq!(calls[2], "30");
    assert!(
        server.state.lock().unwrap().ws_connections >= 2,
        "failed refresh must trigger reconnect recovery"
    );
    assert!(venue.check_health().is_ok());
    drop(venue);
}

#[test]
fn dead_man_switch_refresh_failure_and_rearm_failure_is_fatal() {
    let mut initial = FakeOkxState::default();
    initial.cancel_all_after_replies.extend([
        // 1. Startup arm succeeds.
        json!({"code": "0", "msg": "", "data": [{"triggerTime": "1700000030000", "ts": "1700000000000"}]}),
        // 2. Heartbeat refresh and recovery re-arm both fail.
        json!({"code": "50001", "msg": "caa permanently refused", "data": []}),
    ]);
    let server = FakeOkxServer::start(initial);
    let mut venue = spawn_with_heartbeat(&server);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut fatal_err = None;
    while std::time::Instant::now() < deadline {
        match venue.check_health() {
            Ok(()) => std::thread::sleep(Duration::from_millis(20)),
            Err(err) => {
                fatal_err = Some(err);
                break;
            }
        }
    }
    let err =
        fatal_err.expect("venue must stop fatally when recovery cannot re-arm cancel-all-after");
    assert!(
        err.message().contains("dead-man switch"),
        "unexpected fatal error: {}",
        err.message()
    );
}

#[test]
fn dead_man_switch_not_disarmed_when_shutdown_sweep_fails() {
    let server = FakeOkxServer::start(FakeOkxState::default());
    let (mut venue, _) =
        spawn_live_venue_with(swap_config(&server), RecoveryLimits::default()).unwrap();

    // Place and accept an order so `has_open_orders()` is true on drop.
    venue
        .submit(post_only_bid("OKX.BTCUSDTP", "open1"))
        .unwrap();
    let accepted = poll_until(
        &mut venue,
        Duration::from_secs(3),
        |e| matches!(e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "open1"),
    );
    assert!(!accepted.is_empty());

    // Fail the REST pending-orders sweep on shutdown.
    let pending_before = server.state.lock().unwrap().pending_orders_calls;
    server.state.lock().unwrap().fail_pending_orders = true;
    // WorkerVenue::drop synchronously joins the worker thread.
    drop(venue);

    let state = server.state.lock().unwrap();
    assert!(
        state.pending_orders_calls > pending_before,
        "shutdown sweep must have queried orders-pending"
    );
    assert_eq!(
        state.cancel_all_after_calls,
        vec!["30".to_owned()],
        "must not disarm cancel-all-after when shutdown REST sweep fails"
    );
}

#[test]
fn dead_man_switch_fatal_disarms_only_after_clean_sweep() {
    // 1. Fatal error (failed recovery re-arm) with clean REST sweep disarms ("0").
    {
        let mut initial = FakeOkxState::default();
        initial.cancel_all_after_replies.extend([
            // Startup arm succeeds.
            json!({"code": "0", "msg": "", "data": [{"triggerTime": "1700000030000", "ts": "1700000000000"}]}),
            // Heartbeat refresh fails -> recovery.
            json!({"code": "50001", "msg": "refresh failed", "data": []}),
            // Recovery re-arm fails -> Fatal.
            json!({"code": "50001", "msg": "rearm failed", "data": []}),
            // Fatal clean-sweep disarm ("0") succeeds.
            json!({"code": "0", "msg": "", "data": [{"triggerTime": "0", "ts": "1700000000000"}]}),
        ]);
        let server = FakeOkxServer::start(initial);
        let mut venue = spawn_with_heartbeat(&server);

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline && venue.check_health().is_ok() {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(venue.check_health().is_err());
        drop(venue);

        let calls = server.state.lock().unwrap().cancel_all_after_calls.clone();
        assert_eq!(
            calls.last().map(String::as_str),
            Some("0"),
            "fatal with clean REST sweep must disarm cancel-all-after: {calls:?}"
        );
    }

    // 2. Fatal error with failing REST sweep does NOT disarm.
    {
        let mut initial = FakeOkxState::default();
        initial.cancel_all_after_replies.extend([
            json!({"code": "0", "msg": "", "data": [{"triggerTime": "1700000030000", "ts": "1700000000000"}]}),
            json!({"code": "50001", "msg": "refresh failed", "data": []}),
            json!({"code": "50001", "msg": "rearm failed", "data": []}),
            json!({"code": "0", "msg": "", "data": [{"triggerTime": "0", "ts": "1700000000000"}]}),
        ]);
        let server = FakeOkxServer::start(initial);
        let mut venue = spawn_with_heartbeat(&server);

        // Fail REST pending-orders sweep after startup has completed.
        server.state.lock().unwrap().fail_pending_orders = true;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline && venue.check_health().is_ok() {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(venue.check_health().is_err());
        drop(venue);

        let calls = server.state.lock().unwrap().cancel_all_after_calls.clone();
        assert!(
            !calls.iter().any(|t| t == "0"),
            "fatal with failed REST sweep must not disarm cancel-all-after: {calls:?}"
        );
    }
}

fn sent_spot() -> (OkxOrders, String) {
    let mut orders = OkxOrders::new("OKX.BTCUSDT".into(), btc_spot_units(), 42);
    orders
        .queue_submit(submit_req(
            "OKX.BTCUSDT",
            "test",
            Side::Buy,
            95000.,
            0.003,
            true,
            TimeInForce::Gtc,
        ))
        .unwrap();
    orders.next_post().unwrap();
    let client = orders.open_cl_ord_ids().pop().unwrap();
    (orders, client)
}

fn spot_trade(id: u64) -> Value {
    json!({"tradeId":id.to_string(),"side":"buy","fillSz":"0.001","fillPx":"95000","fee":"0"})
}

#[test]
fn generated_native_recovery_history() {
    use crate::recovery::{generated, native::Recovery};
    for schedule in generated::schedules() {
        let (mut orders, client) = sent_spot();
        let mut recovery = Recovery::new(
            "OKX",
            tokio::time::Instant::now() + Duration::from_secs(10),
            true,
        )
        .unwrap();
        schedule.replay("test", 0.001, false, |page| {
            if page.reconnect {
                recovery.interrupt(page);
                assert!(!recovery.live_orders_ready(&orders.ledger).unwrap());
            }
            let mut events = vec![];
            for _ in page.cancellations() {
                let row =
                    json!({"clOrdId":client,"ordId":"oid","state":"canceled","accFillSz":"0.002"});
                orders
                    .apply_status(&client, &row, Source::Snapshot, 1, &mut events)
                    .unwrap();
            }
            for id in page.trades() {
                orders
                    .settle_fills(&client, &[spot_trade(id)], 2, &mut events)
                    .unwrap();
            }
            let ready = recovery.live_orders_ready(&orders.ledger).unwrap();
            (events.into_iter().map(|e| e.event).collect(), ready)
        });
        assert!(
            recovery
                .balance(
                    Default::default(),
                    "BTC",
                    Ok(0.002),
                    orders.base_balance(),
                    1e-10,
                    false
                )
                .unwrap()
        );
        recovery.armed().unwrap();
        recovery.drained().unwrap();
    }
}

#[test]
fn recovery_transfers_prior_fills_to_an_amended_order_once() {
    let (mut orders, client) = sent_spot();
    let mut events = vec![];
    orders
        .settle_fills(&client, &[spot_trade(1)], 1, &mut events)
        .unwrap();
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDT", "test", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDT",
                    "child",
                    Side::Buy,
                    94000.,
                    0.003,
                    true,
                    TimeInForce::Gtc,
                ),
            },
            2,
        )
        .unwrap();
    orders.next_post().unwrap();
    let stale = json!({"arg":{"channel":"orders"},"data":[{
        "instId":"BTC-USDT","clOrdId":client,"ordId":"oid","state":"live",
        "sz":"0.004","accFillSz":"0.001"
    }]});
    assert!(orders.on_message(&stale, 3).unwrap().is_empty());
    assert!(orders.clear_queues_on_disconnect(3).is_empty());
    events.clear();
    let row =
        json!({"clOrdId":client,"ordId":"oid","state":"canceled","sz":"0.004","accFillSz":"0.002"});
    orders
        .apply_status(&client, &row, Source::Snapshot, 4, &mut events)
        .unwrap();
    assert!(!orders.ledger.settled());
    assert_eq!(events.len(), 2);
    assert!(
        matches!(&events[0].event,OrderEvent::CancelAccepted{internal_order_id,..} if internal_order_id.as_str()=="test")
    );
    assert!(
        matches!(&events[1].event,OrderEvent::Accepted{internal_order_id,..} if internal_order_id.as_str()=="child")
    );
    orders
        .settle_fills(&client, &[spot_trade(2), spot_trade(1)], 5, &mut events)
        .unwrap();
    assert!(
        matches!(&events[2].event,OrderEvent::Filled{internal_order_id,..} if internal_order_id.as_str()=="child")
    );
    assert!(matches!(&events[3].event, OrderEvent::Expired { .. }));
    assert_eq!(orders.base_balance(), 0.002);
    assert!(orders.ledger.settled());
}

#[test]
fn a_terminal_total_bounds_the_fill_on_the_same_push() {
    let (mut orders, client) = sent_spot();
    let push = json!({"arg":{"channel":"orders"},"data":[{"instId":"BTC-USDT","clOrdId":client,"state":"canceled","accFillSz":"0.001","side":"buy","tradeId":"1","fillSz":"0.002","fillPx":"95000"}]});
    let error = orders.on_message(&push, 1).unwrap_err();
    assert!(error.message().contains("terminal total"));
    assert_eq!(orders.base_balance(), 0.);
    assert!(!orders.ledger.settled());
}

#[test]
fn filling_the_old_size_cannot_resolve_a_sent_amendment() {
    for accepted in [true, false] {
        check_amend_race(accepted, false);
    }
}

#[test]
fn recovery_resolves_price_only_amends_from_the_terminal_limit() {
    for accepted in [true, false] {
        check_amend_race(accepted, true);
    }
}

fn check_amend_race(accepted: bool, price_only: bool) {
    let (mut orders, client) = sent_spot();
    let mut events = vec![];
    orders
        .apply_status(
            &client,
            &json!({"state":"live","ordId":"oid","accFillSz":"0"}),
            Source::Push,
            1,
            &mut events,
        )
        .unwrap();
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDT", "test", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDT",
                    "child",
                    Side::Buy,
                    if price_only { 96000. } else { 94000. },
                    if price_only { 0.003 } else { 0.004 },
                    true,
                    TimeInForce::Gtc,
                ),
            },
            2,
        )
        .unwrap();
    orders.next_post().unwrap();
    let row = json!({"instId":"BTC-USDT","clOrdId":client,"ordId":"oid","state":"partially_filled","side":"buy",
        "tradeId":"1","fillSz":"0.003","fillPx":"95000","accFillSz":"0.003"});
    assert!(
        orders
            .on_message(&json!({"arg":{"channel":"orders"},"data":[row]}), 3)
            .unwrap()
            .is_empty()
    );
    assert!(orders.take_needs_recovery().is_some());
    assert_eq!(orders.base_balance(), 0.);
    assert!(!orders.ledger.settled());
    events.clear();
    let mut status = json!({"ordId":"oid","state":"canceled","accFillSz":"0.003"});
    orders
        .apply_status(&client, &status, Source::Snapshot, 4, &mut events)
        .unwrap();
    assert!(events.is_empty());
    assert!(!orders.ledger.settled());
    status["sz"] = if accepted && !price_only {
        json!("0.004")
    } else {
        json!("0.003")
    };
    if price_only {
        for price in ["", "94500"] {
            status["px"] = json!(price);
            orders
                .apply_status(&client, &status, Source::Snapshot, 4, &mut events)
                .unwrap();
            assert!(orders.awaiting_amend(&client));
            assert!(events.is_empty());
        }
        status["px"] = if accepted {
            json!("96000.00")
        } else {
            json!("95000.0")
        };
    }
    orders
        .apply_status(&client, &status, Source::Snapshot, 5, &mut events)
        .unwrap();
    orders
        .settle_fills(&client, &[row], 6, &mut events)
        .unwrap();
    if accepted {
        assert!(
            matches!(&events[2].event, OrderEvent::Filled { internal_order_id, left_book, .. } if internal_order_id.as_str() == "child" && *left_book == price_only)
        );
        if !price_only {
            assert!(matches!(&events[3].event, OrderEvent::Expired { .. }));
        }
    } else {
        assert!(
            matches!(&events[0].event, OrderEvent::Rejected { internal_order_id, .. } if internal_order_id.as_str() == "child")
        );
        assert!(
            matches!(&events[1].event, OrderEvent::Filled { internal_order_id, left_book: true, .. } if internal_order_id.as_str() == "test")
        );
        assert_eq!(events.len(), 2);
    }
    assert!(orders.ledger.settled());
    assert_eq!(orders.base_balance(), 0.003);
}

/// `sent_spot`'s bid at 95,000 with a reprice to 94,000 in flight, and the
/// reprice's `reqId`.
fn spot_reprice_in_flight() -> (OkxOrders, String, String) {
    let (mut orders, client) = sent_spot();
    let live = json!({"state":"live","ordId":"oid","accFillSz":"0"});
    orders
        .apply_status(&client, &live, Source::Push, 1, &mut vec![])
        .unwrap();
    orders
        .queue_replace(
            ReplaceOrderRequest {
                cancel: cancel_req("OKX.BTCUSDT", "test", Side::Buy),
                submit: submit_req(
                    "OKX.BTCUSDT",
                    "child",
                    Side::Buy,
                    94000.,
                    0.003,
                    true,
                    TimeInForce::Gtc,
                ),
            },
            2,
        )
        .unwrap();
    let wire: Value = serde_json::from_str(&orders.next_post().unwrap().text).unwrap();
    let request = wire["args"][0]["reqId"].as_str().unwrap().to_owned();
    (orders, client, request)
}

fn amend_outcome(events: &[crate::worker::VenueEvent]) -> Vec<String> {
    events
        .iter()
        .map(|event| match &event.event {
            OrderEvent::Accepted {
                internal_order_id, ..
            } => format!("Accepted {internal_order_id}"),
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            } => {
                format!("CancelAccepted {internal_order_id}")
            }
            OrderEvent::Rejected {
                internal_order_id,
                reason: RejectReason::ReplacedOrderGone,
                ..
            } => format!("ReplacedOrderGone {internal_order_id}"),
            OrderEvent::Filled {
                internal_order_id,
                left_book,
                ..
            } => format!("Filled {internal_order_id} left_book={left_book}"),
            OrderEvent::Expired {
                internal_order_id, ..
            } => format!("Expired {internal_order_id}"),
            other => format!("{other:?}"),
        })
        .collect()
}

/// A reprice keeps the size, so only the price shows which order was filled.
#[test]
fn a_fill_at_the_old_price_belongs_to_the_order_being_repriced() {
    let push = |orders: &mut OkxOrders, row: Value| {
        let events = orders
            .on_message(&json!({"arg":{"channel":"orders"},"data":[row]}), 3)
            .unwrap();
        assert_eq!(orders.take_needs_recovery(), None);
        amend_outcome(&events)
    };
    let fill = |client: &str, state: &str, size: &str| {
        json!({"instId":"BTC-USDT","clOrdId":client,"ordId":"oid","state":state,"side":"buy",
            "px":"95000","sz":"0.003","reqId":"","tradeId":"1","fillSz":size,"fillPx":"95000",
            "accFillSz":size})
    };
    let (mut orders, client, _) = spot_reprice_in_flight();
    assert_eq!(
        push(&mut orders, fill(&client, "filled", "0.003")),
        ["ReplacedOrderGone child", "Filled test left_book=true"]
    );
    assert!(orders.ledger.settled());

    // After a partial fill the reprice can still go through.
    let (mut orders, client, request) = spot_reprice_in_flight();
    assert_eq!(
        push(&mut orders, fill(&client, "partially_filled", "0.001")),
        ["Filled test left_book=false"]
    );
    let amended = json!({"instId":"BTC-USDT","clOrdId":client,"ordId":"oid",
        "state":"partially_filled","side":"buy","px":"94000","sz":"0.003","reqId":request,
        "amendResult":"0","accFillSz":"0.001"});
    assert_eq!(
        push(&mut orders, amended),
        ["CancelAccepted test", "Accepted child"]
    );
    assert_eq!(orders.base_balance(), 0.001);
}

#[test]
fn a_fill_left_out_of_a_push_during_a_reprice_is_recovered() {
    for (state, size, total) in [
        ("partially_filled", "", "0.001"),
        ("partially_filled", "0.001", "0.002"),
        ("filled", "", "0.003"),
    ] {
        let (mut orders, client, _) = spot_reprice_in_flight();
        let row = json!({"instId":"BTC-USDT","clOrdId":client,"ordId":"oid","state":state,
            "side":"buy","px":"95000","sz":"0.003","reqId":"","tradeId":"1","fillSz":size,
            "fillPx":"95000","accFillSz":total});
        orders
            .on_message(&json!({"arg":{"channel":"orders"},"data":[row]}), 3)
            .unwrap();
        assert!(orders.take_needs_recovery().is_some(), "{state} {size:?}");
    }
}

#[test]
fn late_order_reports_check_the_closed_total_and_exchange_time() {
    let (mut orders, client) = sent_spot();
    let update = |state: &str, qty: &str, time: &str| {
        json!({"arg":{"channel":"orders"},"data":[{
            "instId":"BTC-USDT","clOrdId":client,"state":state,"accFillSz":qty,"uTime":time
        }]})
    };
    orders
        .on_message(&update("canceled", "0", "20"), 1)
        .unwrap();
    assert!(
        orders
            .on_message(&update("live", "0", "10"), 2)
            .unwrap()
            .is_empty()
    );
    assert!(
        orders
            .on_message(&update("canceled", "0", "30"), 3)
            .unwrap()
            .is_empty()
    );
    assert!(
        orders
            .on_message(&update("canceled", "0.001", "30"), 4)
            .is_err()
    );
    assert!(orders.on_message(&update("live", "0", "31"), 5).is_err());
}

/// An amend tightened the limit during a disconnect, after fills at the old
/// limit. The order manager refuses a fill worse than its order's limit.
#[test]
fn recovery_splits_fills_around_an_amend_that_tightened_the_limit() {
    use monte_actors::OrderIntent;
    use monte_execution::{OrderManager, OrderRequest};

    let old = "95000";
    for (side, new) in [(Side::Buy, "94000"), (Side::Sell, "96000")] {
        // (missed fills as (price, size), final state, new total, lots booked
        // on the parent and the child)
        for (missed, state, total, on_parent, on_child) in [
            (vec![(old, "0.001")], "canceled", "0.003", 10, 0),
            (
                vec![(old, "0.001"), (new, "0.002")],
                "filled",
                "0.003",
                10,
                20,
            ),
            (vec![(new, "0.001")], "canceled", "0.003", 0, 10),
            // A price improvement before a fill at the old limit is also old.
            (
                vec![(new, "0.001"), (old, "0.001")],
                "canceled",
                "0.003",
                20,
                0,
            ),
            // The fills used up the smaller total, so no child ever rested.
            (vec![(old, "0.001")], "filled", "0.001", 10, 0),
        ] {
            let case = format!("{side:?} {missed:?} {total}");
            let instrument = InstrumentId::from("OKX.BTCUSDT");
            let mut manager = OrderManager::new("s");
            let mut orders = OkxOrders::new(instrument.clone(), btc_spot_units(), 42);
            let OrderRequest::Submit(place) = manager
                .apply_intents(
                    [OrderIntent::SubmitLimit {
                        actor_id: "quoter".into(),
                        instrument: instrument.clone(),
                        side,
                        price: 95_000.0,
                        quantity: 0.003,
                        post_only: true,
                    }],
                    1,
                )
                .unwrap()
                .remove(0)
            else {
                panic!("expected a submit")
            };
            let parent = place.internal_order_id.clone();
            orders.queue_submit(place).unwrap();
            orders.next_post().unwrap();
            let client = orders.open_cl_ord_ids().pop().unwrap();
            let live = json!({"state":"live","ordId":"oid","accFillSz":"0"});
            let mut events = vec![];
            orders
                .apply_status(&client, &live, Source::Push, 2, &mut events)
                .unwrap();
            for event in events {
                manager.apply_order_event(event.event).unwrap();
            }
            let OrderRequest::Replace(amend) = manager
                .apply_intents(
                    [OrderIntent::ModifyLimit {
                        actor_id: "quoter".into(),
                        instrument,
                        side,
                        price: new.parse().unwrap(),
                        quantity: total.parse().unwrap(),
                    }],
                    3,
                )
                .unwrap()
                .remove(0)
            else {
                panic!("expected a replace")
            };
            let child = amend.submit.internal_order_id.clone();
            orders.queue_replace(amend, 3).unwrap();
            orders.next_post().unwrap();
            orders.clear_queues_on_disconnect(4);

            // OKX returns fills newest-first.
            let fills: Vec<_> = missed
                .iter()
                .enumerate()
                .rev()
                .map(|(id, (price, size))| {
                    json!({"tradeId":id.to_string(),"side":side.as_str(),"fillPx":price,
                        "fillSz":size,"fee":"0","execType":"M"})
                })
                .collect();
            let filled = btc_spot_units().format_lots(on_parent + on_child);
            let status =
                json!({"ordId":"oid","state":state,"px":new,"sz":total,"accFillSz":filled});

            // The first read lacks the oldest fill, so it settles nothing.
            let mut events = vec![];
            for page in [None, Some(&fills[..fills.len() - 1])] {
                orders
                    .settle_order(&client, &status, page, 5, &mut events)
                    .unwrap();
                assert!(events.is_empty(), "{case}: {events:?}");
            }
            orders
                .settle_order(&client, &status, Some(&fills), 6, &mut events)
                .unwrap();
            for event in events {
                manager
                    .apply_order_event(event.event)
                    .unwrap_or_else(|error| panic!("{case}: {error}"));
            }
            for (id, lots) in [(&parent, on_parent), (&child, on_child)] {
                let order = manager.live_order(id).unwrap();
                let booked = (order.filled_quantity * 10_000.0).round() as u64;
                assert_eq!(booked, lots, "{case} {id}");
                assert!(!order.is_open(), "{case} {id} {:?}", order.status);
            }
            assert!(orders.ledger.settled(), "{case}");
        }
    }
}
