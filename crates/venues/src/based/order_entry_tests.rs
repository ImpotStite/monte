//! End-to-end tests of Based (Atlas) perpetual order entry against a local fake
//! Based API server (HTTP REST + listenKey User Data Stream WebSocket).

use super::Category;
use super::live::{
    BasedLiveConfig, RecoveryLimits, spawn_live_venue_configured, spawn_live_venue_with,
};
use crate::worker::WorkerVenue;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Debug)]
struct FakeOrder {
    order_id: u64,
    client_order_id: String,
    symbol: String,
    side: String,
    price: String,
    qty: String,
    executed_qty: String,
    status: String,
}

#[derive(Default)]
struct FakeState {
    dual_side_position: bool,
    leverage_set: Option<(String, u32)>,
    countdown_calls: Vec<(String, u64)>,
    fail_next_countdown: bool,
    open_orders: Vec<FakeOrder>,
    all_orders: HashMap<String, FakeOrder>,
    trades: Vec<Value>,
    delayed_trade_reads: usize,
    late_open: bool,
    stale_after_history: bool,
    perp_position: String,
    next_oid: u64,
    next_place_error: Option<(u16, i64, String)>,
    next_cancel_error: Option<(u16, i64, String)>,
    next_modify_error: Option<(u16, i64, String)>,
    cancel_all_calls: usize,
    listen_key_deletes: usize,
    user_stream_tx: Option<mpsc::UnboundedSender<String>>,
    drop_user_stream_tx: Option<mpsc::UnboundedSender<()>>,
}

struct FakeBased {
    state: Arc<Mutex<FakeState>>,
    rest_url: String,
    user_stream_url: String,
    _thread: std::thread::JoinHandle<()>,
}

impl FakeBased {
    fn start() -> Self {
        let state = Arc::new(Mutex::new(FakeState {
            perp_position: "0".into(),
            next_oid: 1000,
            ..FakeState::default()
        }));
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let state_bg = Arc::clone(&state);
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let rest_addr = rest_listener.local_addr().unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                let _ = addr_tx.send((rest_addr, ws_addr));

                let s1 = Arc::clone(&state_bg);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = rest_listener.accept().await {
                        let s = Arc::clone(&s1);
                        tokio::spawn(handle_rest(stream, s));
                    }
                });
                let s2 = Arc::clone(&state_bg);
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let s = Arc::clone(&s2);
                    tokio::spawn(handle_user_ws(stream, s));
                }
            });
        });
        let (rest_addr, ws_addr) = addr_rx.recv().unwrap();
        Self {
            state,
            rest_url: format!("http://{rest_addr}"),
            user_stream_url: format!("ws://{ws_addr}/ws"),
            _thread: thread,
        }
    }

    fn config(&self) -> BasedLiveConfig {
        BasedLiveConfig {
            instrument: InstrumentId::from("BASED.BTCUSDTP"),
            category: Category::Perp,
            symbol: "BTCUSDT".into(),
            tick_size: 1.0,
            leverage: Some(10),
            rest_url: self.rest_url.clone(),
            user_stream_url: self.user_stream_url.clone(),
            api_key: "wLf0dv3OFCLLFyWuc4bTYNChHZfrN991ctHODYLt9G4vRW7aAP1u3CvmlPAgyEpj".into(),
            api_secret: "7znXSMC5I1S6JEpy0DNkrfWp5iBCUeJCs5OOAuttBKnVAja0IIoJBDqIjVfHHwzb".into(),
        }
    }

    fn push_ws(&self, payload: Value) {
        let tx = self.state.lock().unwrap().user_stream_tx.clone().unwrap();
        tx.send(payload.to_string()).unwrap();
    }

    fn drop_ws(&self) {
        if let Some(tx) = self.state.lock().unwrap().drop_user_stream_tx.clone() {
            let _ = tx.send(());
        }
    }
}

fn fast_limits() -> RecoveryLimits {
    RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(20),
    }
}

async fn handle_user_ws(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let (drop_tx, mut drop_rx) = mpsc::unbounded_channel::<()>();
    {
        let mut st = state.lock().unwrap();
        st.user_stream_tx = Some(tx);
        st.drop_user_stream_tx = Some(drop_tx);
    }
    loop {
        tokio::select! {
            Some(text) = rx.recv() => {
                if ws.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            Some(()) = drop_rx.recv() => {
                let _ = ws.close(None).await;
                break;
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

fn parse_query(target: &str) -> (&str, HashMap<String, String>) {
    let (path, qs) = target.split_once('?').unwrap_or((target, ""));
    let mut map = HashMap::new();
    for pair in qs.split('&').filter(|s| !s.is_empty()) {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(k.to_owned(), v.to_owned());
        }
    }
    (path, map)
}

async fn handle_rest(mut stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let mut buf = vec![0u8; 8192];
    let Ok(n) = stream.read(&mut buf).await else {
        return;
    };
    if n == 0 {
        return;
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let (path, params) = parse_query(target);

    let (status, body) = dispatch_rest(method, path, &params, &state);
    let body_str = body.to_string();
    let resp = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
        body_str.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
}

fn dispatch_rest(
    method: &str,
    path: &str,
    params: &HashMap<String, String>,
    state: &Arc<Mutex<FakeState>>,
) -> (u16, Value) {
    let mut st = state.lock().unwrap();
    match (method, path) {
        ("GET", "/fapi/v1/time") => (200, json!({"serverTime": 1_793_585_071_728u64})),
        ("GET", "/fapi/v1/exchangeInfo") => (
            200,
            json!({
                "symbols": [{
                    "symbol": "BTCUSDT",
                    "contractType": "PERPETUAL",
                    "status": "TRADING",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "atlasSymbol": "BTCUSDT-PERP",
                    "atlasMarketId": 1,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "1"},
                        {"filterType": "LOT_SIZE", "minQty": "0.00001", "stepSize": "0.00001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "10"}
                    ]
                }]
            }),
        ),
        ("GET", "/fapi/v1/positionSide/dual") => {
            (200, json!({"dualSidePosition": st.dual_side_position}))
        }
        ("POST", "/fapi/v1/leverage") => {
            let sym = params.get("symbol").cloned().unwrap_or_default();
            let lev: u32 = params
                .get("leverage")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            st.leverage_set = Some((sym.clone(), lev));
            (200, json!({"symbol": sym, "leverage": lev}))
        }
        ("POST", "/fapi/v1/countdownCancelAll") => {
            let sym = params.get("symbol").cloned().unwrap_or_default();
            let ms: u64 = params
                .get("countdownTime")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            if st.fail_next_countdown {
                st.fail_next_countdown = false;
                return (503, json!({"code": -1008, "msg": "Server busy"}));
            }
            st.countdown_calls.push((sym.clone(), ms));
            (200, json!({"symbol": sym, "countdownTime": ms.to_string()}))
        }
        ("POST", "/fapi/v1/listenKey") => {
            (200, json!({"listenKey": "fake_based_listen_key_64chars"}))
        }
        ("PUT", "/fapi/v1/listenKey") => (200, json!({})),
        ("DELETE", "/fapi/v1/listenKey") => {
            st.listen_key_deletes += 1;
            (200, json!({}))
        }
        ("GET", "/fapi/v2/account") => (
            200,
            json!({
                "assets": [{"asset": "USDT", "walletBalance": "10000.0"}],
                "positions": [{
                    "symbol": "BTCUSDT",
                    "positionSide": "BOTH",
                    "positionAmt": st.perp_position
                }]
            }),
        ),
        ("GET", "/fapi/v1/openOrders") => {
            if std::mem::take(&mut st.late_open) {
                assert_eq!(params.get("symbol").map(String::as_str), Some("BTCUSDT"));
                return (200, json!([{"symbol": "BTCUSDT", "orderId": 9123}]));
            }
            let arr: Vec<Value> = st
                .open_orders
                .iter()
                .map(|o| {
                    json!({
                        "symbol": o.symbol,
                        "orderId": o.order_id,
                        "clientOrderId": o.client_order_id,
                        "status": o.status,
                    })
                })
                .collect();
            (200, Value::Array(arr))
        }
        ("POST", "/fapi/v1/order") => {
            if let Some((status, code, msg)) = st.next_place_error.take() {
                return (status, json!({"code": code, "msg": msg}));
            }
            st.next_oid += 1;
            let oid = st.next_oid;
            let cloid = params.get("newClientOrderId").cloned().unwrap_or_default();
            let order = FakeOrder {
                order_id: oid,
                client_order_id: cloid.clone(),
                symbol: params.get("symbol").cloned().unwrap_or_default(),
                side: params.get("side").cloned().unwrap_or_default(),
                price: params.get("price").cloned().unwrap_or_default(),
                qty: params.get("quantity").cloned().unwrap_or_default(),
                executed_qty: "0".into(),
                status: "NEW".into(),
            };
            st.open_orders.push(order.clone());
            st.all_orders.insert(cloid.clone(), order.clone());
            (
                200,
                json!({
                    "orderId": oid,
                    "symbol": order.symbol,
                    "clientOrderId": cloid,
                    "status": "NEW",
                    "origQty": order.qty,
                    "executedQty": "0",
                    "price": order.price,
                    "updateTime": 1_793_585_072_000u64,
                }),
            )
        }
        ("PUT", "/fapi/v1/order") => {
            if let Some((status, code, msg)) = st.next_modify_error.take() {
                return (status, json!({"code": code, "msg": msg}));
            }
            let cloid = params.get("origClientOrderId").cloned().unwrap_or_default();
            let new_price = params.get("price").cloned().unwrap_or_default();
            let new_qty = params.get("quantity").cloned().unwrap_or_default();
            if let Some(o) = st
                .open_orders
                .iter_mut()
                .find(|o| o.client_order_id == cloid)
            {
                o.price = new_price.clone();
                o.qty = new_qty.clone();
                let updated = o.clone();
                st.all_orders.insert(cloid.clone(), updated.clone());
                if let Some(tx) = &st.user_stream_tx {
                    let _ = tx.send(
                        json!({
                            "e": "ORDER_TRADE_UPDATE",
                            "E": 1_793_585_072_500u64,
                            "T": 1_793_585_072_495u64,
                            "o": {
                                "s": updated.symbol,
                                "c": updated.client_order_id,
                                "S": updated.side,
                                "o": "LIMIT",
                                "f": "GTX",
                                "q": updated.qty,
                                "p": updated.price,
                                "x": "AMENDMENT",
                                "X": "NEW",
                                "i": updated.order_id,
                                "l": "0",
                                "z": updated.executed_qty,
                                "L": "0",
                                "N": "USDT",
                                "n": "0",
                                "T": 1_793_585_072_495u64,
                                "t": 0,
                                "m": false
                            }
                        })
                        .to_string(),
                    );
                }
                return (
                    200,
                    json!({
                        "orderId": updated.order_id,
                        "symbol": updated.symbol,
                        "clientOrderId": updated.client_order_id,
                        "status": "NEW",
                        "origQty": updated.qty,
                        "executedQty": updated.executed_qty,
                        "price": updated.price,
                        "updateTime": 1_793_585_072_500u64,
                    }),
                );
            }
            (400, json!({"code": -2013, "msg": "Order does not exist."}))
        }
        ("DELETE", "/fapi/v1/order") => {
            if let Some((status, code, msg)) = st.next_cancel_error.take() {
                return (status, json!({"code": code, "msg": msg}));
            }
            let cloid = params.get("origClientOrderId").cloned().unwrap_or_default();
            if let Some(pos) = st
                .open_orders
                .iter()
                .position(|o| o.client_order_id == cloid)
            {
                let mut o = st.open_orders.remove(pos);
                o.status = "CANCELED".into();
                st.all_orders.insert(cloid.clone(), o.clone());
                return (
                    200,
                    json!({
                        "orderId": o.order_id,
                        "symbol": o.symbol,
                        "clientOrderId": cloid,
                        "status": "CANCELED",
                        "executedQty": o.executed_qty,
                        "updateTime": 1_793_585_073_000u64,
                    }),
                );
            }
            (400, json!({"code": -2011, "msg": "Unknown order sent."}))
        }
        ("DELETE", "/fapi/v1/allOpenOrders") => {
            st.cancel_all_calls += 1;
            let sym = params.get("symbol").cloned().unwrap_or_default();
            let mut cancelled = Vec::new();
            st.open_orders.retain(|o| {
                if o.symbol == sym {
                    cancelled.push(o.clone());
                    false
                } else {
                    true
                }
            });
            for mut o in cancelled {
                o.status = "CANCELED".into();
                st.all_orders.insert(o.client_order_id.clone(), o.clone());
                if let Some(tx) = &st.user_stream_tx {
                    let _ = tx.send(
                        json!({
                            "e": "ORDER_TRADE_UPDATE",
                            "E": 1_793_585_074_000u64,
                            "T": 1_793_585_073_995u64,
                            "o": {
                                "s": o.symbol,
                                "c": o.client_order_id,
                                "S": o.side,
                                "o": "LIMIT",
                                "f": "GTC",
                                "q": o.qty,
                                "p": o.price,
                                "x": "CANCELED",
                                "X": "CANCELED",
                                "i": o.order_id,
                                "l": "0",
                                "z": o.executed_qty,
                                "L": "0",
                                "N": "USDT",
                                "n": "0",
                                "T": 1_793_585_073_995u64,
                                "t": 0,
                                "m": false
                            }
                        })
                        .to_string(),
                    );
                }
            }
            (
                200,
                json!({"code": 200, "msg": "The operation of cancel all open order is done."}),
            )
        }
        ("GET", "/fapi/v1/order") => {
            let cloid = params.get("origClientOrderId").cloned().unwrap_or_default();
            let stale = st.delayed_trade_reads == 1 && std::mem::take(&mut st.stale_after_history);
            if let Some(o) = st.all_orders.get(&cloid) {
                let executed = if stale { "0" } else { o.executed_qty.as_str() };
                return (
                    200,
                    json!({
                        "orderId": o.order_id,
                        "symbol": o.symbol,
                        "clientOrderId": o.client_order_id,
                        "status": o.status,
                        "origQty": o.qty,
                        "executedQty": executed,
                        "updateTime": 1_793_585_075_000u64,
                    }),
                );
            }
            (400, json!({"code": -2013, "msg": "Order does not exist."}))
        }
        ("GET", "/fapi/v1/userTrades") => {
            if st.delayed_trade_reads > 0 {
                st.delayed_trade_reads -= 1;
                return (200, json!([]));
            }
            let from_id: Option<u64> = params.get("fromId").and_then(|s| s.parse().ok());
            let filtered: Vec<Value> = st
                .trades
                .iter()
                .filter(|t| from_id.is_none_or(|fid| t["id"].as_u64().unwrap_or(0) >= fid))
                .cloned()
                .collect();
            (200, Value::Array(filtered))
        }
        _ => (
            404,
            json!({"code": -1000, "msg": format!("unhandled {method} {path}")}),
        ),
    }
}

fn wait_events(venue: &mut WorkerVenue, count: usize) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut out = Vec::new();
    while out.len() < count && Instant::now() < deadline {
        out.extend(venue.poll());
        if out.len() < count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    assert!(
        out.len() >= count,
        "timed out waiting for {count} events, got {out:?}"
    );
    out
}

fn submit_req(
    id: &str,
    side: Side,
    price: f64,
    quantity: f64,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from("BASED.BTCUSDTP"),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only,
        reference_price: None,
    }
}

fn cancel_req(id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from("BASED.BTCUSDTP"),
        side,
    }
}

#[test]
fn startup_checks_resting_orders_foreign_market_and_dead_man_switch() {
    let fake = FakeBased::start();
    // 1. Refuse startup if an order rests on another symbol.
    fake.state.lock().unwrap().open_orders.push(FakeOrder {
        order_id: 77,
        client_order_id: "other".into(),
        symbol: "ETHUSDT".into(),
        side: "BUY".into(),
        price: "1500".into(),
        qty: "1".into(),
        executed_qty: "0".into(),
        status: "NEW".into(),
    });
    let err = spawn_live_venue_with(fake.config(), fast_limits())
        .err()
        .expect("should refuse foreign resting order");
    assert!(err.to_string().contains("ETHUSDT"), "{err}");

    // 2. Cancel resting orders on our symbol, set leverage, and arm dead-man switch.
    {
        let mut st = fake.state.lock().unwrap();
        st.open_orders.clear();
        st.open_orders.push(FakeOrder {
            order_id: 88,
            client_order_id: "stale".into(),
            symbol: "BTCUSDT".into(),
            side: "BUY".into(),
            price: "48000".into(),
            qty: "0.001".into(),
            executed_qty: "0".into(),
            status: "NEW".into(),
        });
    }
    let (venue, def) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();
    assert_eq!(def.instrument, "BASED.BTCUSDTP");
    {
        let st = fake.state.lock().unwrap();
        assert_eq!(st.leverage_set, Some(("BTCUSDT".into(), 10)));
        assert!(
            st.open_orders.is_empty(),
            "startup should clear resting orders"
        );
        assert!(st.cancel_all_calls >= 1);
        assert_eq!(
            st.countdown_calls.first(),
            Some(&("BTCUSDT".into(), 30_000))
        );
    }
    // Clean shutdown disarms dead-man switch and deletes listenKey.
    drop(venue);
    std::thread::sleep(Duration::from_millis(100));
    let st = fake.state.lock().unwrap();
    assert_eq!(st.countdown_calls.last(), Some(&("BTCUSDT".into(), 0)));
    assert_eq!(st.listen_key_deletes, 1);
}

#[test]
fn submit_fill_cancel_modify_and_post_only_reject_keeps_parent() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    // 1. Submit GTX buy, receive Accepted.
    venue
        .submit(submit_req("o1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let evs = wait_events(&mut venue, 1);
    assert!(
        matches!(&evs[0], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o1")
    );

    // 2. Partial fill on User Data Stream with fee in USDT.
    let cloid1 = fake.state.lock().unwrap().open_orders[0]
        .client_order_id
        .clone();
    let oid1 = fake.state.lock().unwrap().open_orders[0].order_id;
    fake.state.lock().unwrap().open_orders[0].executed_qty = "0.001".into();
    fake.push_ws(json!({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1_793_585_072_100u64,
        "T": 1_793_585_072_095u64,
        "o": {
            "s": "BTCUSDT", "c": cloid1, "S": "BUY", "o": "LIMIT", "f": "GTX",
            "q": "0.002", "p": "48000", "x": "TRADE", "X": "PARTIALLY_FILLED",
            "i": oid1, "l": "0.001", "z": "0.001", "L": "48000",
            "N": "USDT", "n": "0.0072", "T": 1_793_585_072_095u64, "t": 9001, "m": true
        }
    }));
    let evs = wait_events(&mut venue, 1);
    assert!(matches!(
        &evs[0],
        OrderEvent::Filled {
            internal_order_id,
            price,
            quantity,
            fee_quote,
            liquidity: FillLiquidity::Passive,
            left_book: false,
            ..
        } if internal_order_id.as_str() == "o1"
            && (*price - 48000.0).abs() < 1e-9
            && (*quantity - 0.001).abs() < 1e-9
            && (*fee_quote - 0.0072).abs() < 1e-9
    ));

    // 3. Modify that would cross (-5022): Atlas keeps parent resting!
    fake.state.lock().unwrap().next_modify_error = Some((
        400,
        -5022,
        "Due to the order could not be executed as maker, the Post Only order will be rejected."
            .into(),
    ));
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("o1", Side::Buy),
            submit: submit_req("o2", Side::Buy, 48600.0, 0.001, true),
        })
        .unwrap();
    let evs = wait_events(&mut venue, 2);
    assert!(matches!(
        &evs[0],
        OrderEvent::CancelRejected { internal_order_id, reason: RejectReason::BatchRolledBack, .. }
            if internal_order_id.as_str() == "o1"
    ));
    assert!(matches!(
        &evs[1],
        OrderEvent::Rejected { internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), .. }
            if internal_order_id.as_str() == "o2"
    ));

    // 4. Subsequent valid modify on still-resting o1 -> o3 succeeds (sends total qty 0.001 + 0.002 = 0.003).
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("o1", Side::Buy),
            submit: submit_req("o3", Side::Buy, 48010.0, 0.002, true),
        })
        .unwrap();
    let evs = wait_events(&mut venue, 2);
    assert!(
        matches!(&evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o1")
    );
    assert!(
        matches!(&evs[1], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o3")
    );
    assert_eq!(fake.state.lock().unwrap().open_orders[0].qty, "0.003");

    // 5. Cancel o3 via cancel_all.
    venue.cancel_all(vec![cancel_req("o3", Side::Buy)]).unwrap();
    let evs = wait_events(&mut venue, 1);
    assert!(
        matches!(&evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o3")
    );
}

#[test]
fn reconnect_recovery_settles_missed_fill_and_confirms_position() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    venue
        .submit(submit_req("o1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let _ = wait_events(&mut venue, 1);

    // While disconnected, o1 fills completely on Atlas and position becomes +0.002.
    {
        let mut st = fake.state.lock().unwrap();
        let mut o = st.open_orders.remove(0);
        o.executed_qty = "0.002".into();
        o.status = "FILLED".into();
        let oid = o.order_id;
        st.all_orders.insert(o.client_order_id.clone(), o);
        st.perp_position = "0.002".into();
        st.trades.push(json!({
            "id": 9100u64,
            "orderId": oid,
            "price": "48000",
            "qty": "0.002",
            "commission": "0.0144",
            "commissionAsset": "USDT",
            "maker": true,
            "time": 1_793_585_075_000u64,
        }));
    }
    // Trigger incomplete userStreamResync (c=false), which forces REST recovery.
    fake.push_ws(json!({
        "e": "userStreamResync",
        "E": 1_793_585_075_100u64,
        "r": "RECONNECT",
        "g": 1_793_585_074_000u64,
        "T": 1_793_585_075_050u64,
        "c": false
    }));

    let evs = wait_events(&mut venue, 1);
    assert!(matches!(
        &evs[0],
        OrderEvent::Filled { internal_order_id, quantity, left_book: true, .. }
            if internal_order_id.as_str() == "o1" && (*quantity - 0.002).abs() < 1e-9
    ));
    assert!(venue.check_health().is_ok());
}

#[test]
fn liquidation_event_is_fatal_and_sweeps_open_orders() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    venue
        .submit(submit_req("o1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let _ = wait_events(&mut venue, 1);

    fake.push_ws(json!({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1_793_585_076_000u64,
        "T": 1_793_585_076_000u64,
        "o": {
            "s": "BTCUSDT", "c": "autoclose-99999", "S": "SELL", "o": "LIMIT", "f": "IOC",
            "q": "0.002", "p": "47000", "x": "TRADE", "X": "FILLED",
            "i": 99999, "l": "0.002", "z": "0.002", "L": "47000",
            "N": "USDT", "n": "0.04", "T": 1_793_585_076_000u64, "t": 9999, "m": false
        }
    }));

    let deadline = Instant::now() + Duration::from_secs(3);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let err = venue.check_health().unwrap_err();
    assert!(err.to_string().contains("liquidation"), "{err}");
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        fake.state.lock().unwrap().open_orders.is_empty(),
        "fatal liquidation should sweep open orders"
    );
}

#[test]
fn dead_man_switch_refresh_failure_triggers_recovery() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_configured(
        fake.config(),
        fast_limits(),
        Duration::from_secs(3600),
        Duration::from_millis(60),
    )
    .unwrap();
    fake.state.lock().unwrap().fail_next_countdown = true;
    std::thread::sleep(Duration::from_millis(250));
    assert!(venue.check_health().is_ok());
    let calls = fake.state.lock().unwrap().countdown_calls.len();
    assert!(
        calls >= 2,
        "expected startup + re-arm countdown calls, got {calls}"
    );
}

/// The HTTP client returns only with the response, so `send_done_ts` stays
/// empty; the response still times the answer.
#[test]
fn a_rest_send_leaves_send_done_ts_empty() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();
    venue
        .submit(submit_req("timed", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Unmeasured,
    );
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    // 1. Local reject (off-tick price) -> default timing (sent=false).
    venue
        .submit(submit_req("bad_tick", Side::Buy, 48000.5, 0.002, true))
        .unwrap();
    // 2. Sent submit -> sent=true.
    venue
        .submit(submit_req("good1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let _ = wait_events(&mut venue, 2);
    // 3. Sent cancel -> sent=true.
    venue.cancel(cancel_req("good1", Side::Buy)).unwrap();
    let _ = wait_events(&mut venue, 1);
    // 4. Local reject cancel (already terminal) -> sent=false.
    venue.cancel(cancel_req("good1", Side::Buy)).unwrap();
    let _ = wait_events(&mut venue, 1);

    crate::worker::assert_send_timings(
        &mut venue,
        crate::worker::WriteTime::Unmeasured,
        [
            ("bad_tick", false),
            ("good1", true),
            ("good1", true),
            ("good1", false),
        ],
    );

    // Also test disconnect recovery keeps session healthy.
    fake.drop_ws();
    std::thread::sleep(Duration::from_millis(150));
    assert!(venue.check_health().is_ok());
}

fn test_based_orders() -> super::orders::BasedOrders {
    let def = super::MarketDefinition {
        schema_version: 1,
        category: Category::Perp,
        symbol: "BTCUSDT".into(),
        instrument: "BASED.BTCUSDTP".into(),
        base: "BTC".into(),
        quote: "USDT".into(),
        tick_size: "1".into(),
        step_size: "0.001".into(),
        min_qty: Some("0.001".into()),
        min_notional: Some("10".into()),
        atlas_symbol: Some("BTCUSDT-PERP".into()),
        atlas_market_id: Some(1),
    };
    let units = super::units::units_from_definition(&def).unwrap();
    super::orders::BasedOrders::new(
        InstrumentId::from("BASED.BTCUSDTP"),
        Category::Perp,
        "BTCUSDT".into(),
        "BTC".into(),
        "USDT".into(),
        units,
        1_000,
    )
}

#[test]
fn early_cancel_2011_after_submit_accepted_defers_and_drains() {
    use super::orders::RestCallResult;
    let mut orders = test_based_orders();
    let o1 = InternalOrderId::from("o1");
    let _sub = orders
        .submit(&submit_req("o1", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    // Cancel sent while submit is still in flight (`cancel_early = true`).
    let _cxl = orders.cancel(&cancel_req("o1", Side::Buy), 11).unwrap();
    // Submit reply arrives first, clearing `placing` and accepting the order.
    let sub_ev = orders
        .on_submit_reply(
            &o1,
            RestCallResult::Ok(json!({"orderId": 42, "updateTime": 100})),
            12,
        )
        .unwrap();
    assert!(matches!(sub_ev[0].event, OrderEvent::Accepted { .. }));

    // Early cancel's `-2011` arrives after placement ack: must defer, not reject.
    let cxl_ev = orders
        .on_cancel_reply(
            &o1,
            RestCallResult::ApiError {
                status: Some(400),
                code: -2011,
                msg: "Unknown order sent".into(),
            },
            13,
        )
        .unwrap();
    assert!(
        cxl_ev.is_empty(),
        "expected deferred cancel, got {cxl_ev:?}"
    );

    // Draining deferred cancels immediately produces the retry cancel.
    let deferred = orders.drain_deferred_cancels();
    assert_eq!(deferred.len(), 1);
    assert_eq!(deferred[0].internal_order_id, o1);
}

/// Fills arrive on another socket, so the refusal can come first. The order
/// must wait for its fill: three `OrderNotLive` stop the strategy.
#[test]
fn a_cancel_refused_after_a_fill_waits_for_the_fill() {
    use super::orders::RestCallResult;
    let mut orders = test_based_orders();
    let o1 = InternalOrderId::from("o1");
    orders
        .submit(&submit_req("o1", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    let accepted = RestCallResult::Ok(json!({"orderId": 42, "updateTime": 100}));
    orders.on_submit_reply(&o1, accepted, 11).unwrap();
    orders.cancel(&cancel_req("o1", Side::Buy), 12).unwrap();
    let missing = RestCallResult::ApiError {
        status: Some(400),
        code: -2011,
        msg: "Unknown order sent".into(),
    };
    let events = orders.on_cancel_reply(&o1, missing, 13).unwrap();
    assert!(
        matches!(
            &events[0].event,
            OrderEvent::CancelRejected {
                reason: RejectReason::OrderAlreadyFilled,
                ..
            }
        ),
        "{:?}",
        events[0].event
    );
}

/// `-2011` covers every refused cancel. Unless it says the order is unknown,
/// the order may still rest, so the strategy must be able to cancel it again.
#[test]
fn a_cancel_refused_for_another_reason_can_be_retried() {
    use super::orders::RestCallResult;
    let mut orders = test_based_orders();
    let o1 = InternalOrderId::from("o1");
    orders
        .submit(&submit_req("o1", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    let accepted = RestCallResult::Ok(json!({"orderId": 42, "updateTime": 100}));
    orders.on_submit_reply(&o1, accepted, 11).unwrap();
    orders.cancel(&cancel_req("o1", Side::Buy), 12).unwrap();
    let refused = RestCallResult::ApiError {
        status: Some(400),
        code: -2011,
        msg: "Market is closed.".into(),
    };
    let events = orders.on_cancel_reply(&o1, refused, 13).unwrap();
    assert!(
        matches!(
            &events[0].event,
            OrderEvent::CancelRejected {
                reason: RejectReason::OrderNotLive(_),
                ..
            }
        ),
        "{:?}",
        events[0].event
    );
    assert!(orders.cancel(&cancel_req("o1", Side::Buy), 14).is_ok());
}

#[test]
fn modify_http_200_terminal_statuses_close_orders() {
    use super::orders::RestCallResult;
    let mut orders = test_based_orders();
    let p1 = InternalOrderId::from("p1");
    let c1 = InternalOrderId::from("c1");
    let _ = orders
        .submit(&submit_req("p1", Side::Buy, 48000.0, 0.003, true), 10)
        .unwrap();
    let _ = orders
        .on_submit_reply(
            &p1,
            RestCallResult::Ok(json!({"orderId": 100, "updateTime": 100})),
            11,
        )
        .unwrap();
    let _ = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p1", Side::Buy),
                submit: submit_req("c1", Side::Buy, 48001.0, 0.002, true),
            },
            12,
        )
        .unwrap();
    // HTTP 200 with status=CANCELED ends parent and rejects child.
    let ev = orders
        .on_modify_reply(
            &p1,
            &c1,
            RestCallResult::Ok(json!({
                "orderId": 100,
                "status": "CANCELED",
                "origQty": "0.002",
                "executedQty": "0.000",
                "updateTime": 200
            })),
            13,
        )
        .unwrap();
    assert!(
        matches!(ev[0].event, OrderEvent::CancelAccepted { ref internal_order_id, .. } if internal_order_id == &p1)
    );
    assert!(
        matches!(ev[1].event, OrderEvent::Rejected { ref internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), .. } if internal_order_id == &c1)
    );
    assert!(!orders.has_open_orders());

    // HTTP 200 with status=FILLED transfers to child and immediately marks child terminal.
    let p2 = InternalOrderId::from("p2");
    let c2 = InternalOrderId::from("c2");
    let _ = orders
        .submit(&submit_req("p2", Side::Buy, 48000.0, 0.003, true), 20)
        .unwrap();
    let _ = orders
        .on_submit_reply(
            &p2,
            RestCallResult::Ok(json!({"orderId": 101, "updateTime": 200})),
            21,
        )
        .unwrap();
    let _ = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p2", Side::Buy),
                submit: submit_req("c2", Side::Buy, 48001.0, 0.002, true),
            },
            22,
        )
        .unwrap();
    let ev = orders
        .on_modify_reply(
            &p2,
            &c2,
            RestCallResult::Ok(json!({
                "orderId": 101,
                "status": "FILLED",
                "origQty": "0.002",
                "executedQty": "0.000",
                "updateTime": 300
            })),
            23,
        )
        .unwrap();
    assert!(ev.iter().any(|e| matches!(e.event, OrderEvent::Expired { ref internal_order_id, .. } if internal_order_id == &c2)));
    assert!(!orders.has_open_orders());
}

#[test]
fn non_1008_http_503_is_ambiguous_and_cancel_all_only_covers_requested_ids() {
    assert!(!super::orders::is_ambiguous_reply(Some(503), -1008));
    assert!(super::orders::is_ambiguous_reply(Some(503), 503));
    assert!(super::orders::is_ambiguous_reply(Some(502), 502));

    let mut orders = test_based_orders();
    let _ = orders
        .submit(&submit_req("o1", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    let _ = orders
        .submit(&submit_req("o2", Side::Sell, 49000.0, 0.002, true), 11)
        .unwrap();
    let (covered, uncovered) = orders.prepare_cancel_all(&[cancel_req("o1", Side::Buy)]);
    assert_eq!(covered, vec![InternalOrderId::from("o1")]);
    assert!(uncovered.is_empty());
}

#[test]
fn delayed_rest_submit_and_modify_replies_do_not_clobber_active_child() {
    use super::orders::RestCallResult;
    let mut orders = test_based_orders();
    let p = InternalOrderId::from("p");
    let c1 = InternalOrderId::from("c1");
    let c2 = InternalOrderId::from("c2");

    let sub = orders
        .submit(&submit_req("p", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    let cloid = sub
        .params
        .iter()
        .find(|(k, _)| *k == "newClientOrderId")
        .unwrap()
        .1
        .clone();

    // WS NEW arrives before REST submit reply.
    let _ = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 100,
                "T": 100,
                "o": {
                    "s": "BTCUSDT", "c": cloid, "S": "BUY", "o": "LIMIT", "f": "GTX",
                    "q": "0.002", "p": "48000", "x": "NEW", "X": "NEW", "i": 1000,
                    "l": "0", "z": "0", "L": "0", "T": 100, "t": 0, "m": false
                }
            }),
            11,
        )
        .unwrap();

    // Chained replaces P -> C1 -> C2 confirmed via WS AMENDMENT before REST replies return.
    let _ = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p", Side::Buy),
                submit: submit_req("c1", Side::Buy, 48001.0, 0.002, true),
            },
            12,
        )
        .unwrap();
    let _ = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 101,
                "T": 101,
                "o": {
                    "s": "BTCUSDT", "c": cloid, "S": "BUY", "o": "LIMIT", "f": "GTX",
                    "q": "0.002", "p": "48001", "x": "AMENDMENT", "X": "NEW", "i": 1000,
                    "l": "0", "z": "0", "L": "0", "T": 101, "t": 0, "m": false
                }
            }),
            13,
        )
        .unwrap();

    let _ = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("c1", Side::Buy),
                submit: submit_req("c2", Side::Buy, 48002.0, 0.002, true),
            },
            14,
        )
        .unwrap();
    let _ = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 102,
                "T": 102,
                "o": {
                    "s": "BTCUSDT", "c": cloid, "S": "BUY", "o": "LIMIT", "f": "GTX",
                    "q": "0.002", "p": "48002", "x": "AMENDMENT", "X": "NEW", "i": 1000,
                    "l": "0", "z": "0", "L": "0", "T": 102, "t": 0, "m": false
                }
            }),
            15,
        )
        .unwrap();

    // Delayed REST submit(P) and modify(P->C1) replies must NOT overwrite by_cloid/by_oid.
    let _ = orders
        .on_submit_reply(
            &p,
            RestCallResult::Ok(json!({"orderId": 1000, "updateTime": 100})),
            16,
        )
        .unwrap();
    let _ = orders
        .on_modify_reply(
            &p,
            &c1,
            RestCallResult::Ok(
                json!({"orderId": 1000, "status": "NEW", "origQty": "0.002", "updateTime": 101}),
            ),
            17,
        )
        .unwrap();
    assert_eq!(orders.by_cloid.get(&cloid), Some(&c2));
    assert_eq!(orders.by_oid.get(&1000), Some(&c2));

    // Delayed Transport error on already-confirmed C1->C2 must NOT trigger recovery (OE-7).
    let _ = orders
        .on_modify_reply(&c1, &c2, RestCallResult::Transport("timeout".into()), 18)
        .unwrap();
    assert!(orders.take_needs_recovery().is_none());
}

#[test]
fn stream_gap_clears_trade_watermark_and_replace_validates_tif_and_post_only() {
    use super::orders::RestCallResult;
    let mut orders = test_based_orders();
    let p = InternalOrderId::from("p");
    let _ = orders
        .submit(&submit_req("p", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    let _ = orders
        .on_submit_reply(
            &p,
            RestCallResult::Ok(json!({"orderId": 10, "updateTime": 100})),
            11,
        )
        .unwrap();

    // OE-5: replace rejects post_only change and non-GTC time_in_force.
    let err = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p", Side::Buy),
                submit: submit_req("c_bad_po", Side::Buy, 48001.0, 0.002, false),
            },
            12,
        )
        .unwrap_err();
    assert!(err.iter().any(|e| matches!(
        e.event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidOrder(_),
            ..
        }
    )));

    let mut ioc_sub = submit_req("c_bad_ioc", Side::Buy, 48001.0, 0.002, true);
    ioc_sub.time_in_force = TimeInForce::Ioc;
    let err = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p", Side::Buy),
                submit: ioc_sub,
            },
            13,
        )
        .unwrap_err();
    assert!(err.iter().any(|e| matches!(
        e.event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidOrder(_),
            ..
        }
    )));

    // OE-2: stream gap disables last_trade_id watermark until cleared.
    orders.last_trade_id = Some(500);
    assert_eq!(orders.last_trade_id(), Some(500));
    orders.mark_stream_gap();
    assert_eq!(orders.last_trade_id(), None);
    orders.clear_stream_gap();
    assert_eq!(orders.last_trade_id(), Some(500));

    // OE-3: orphaned in-flight modify child whose parent went terminal is rejected with ReplacedOrderGone.
    let _ = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p", Side::Buy),
                submit: submit_req("c_orphan", Side::Buy, 48001.0, 0.002, true),
            },
            14,
        )
        .unwrap();
    orders
        .orders
        .get_mut(&p)
        .unwrap()
        .end(0, true, crate::worker::Stamp::Local(14), &mut Vec::new())
        .unwrap();
    assert!(orders.open_order_client_ids().is_empty());
    let ev = orders.settle_orphaned_modify_children(15);
    assert_eq!(ev.len(), 1);
    assert!(matches!(
        ev[0].event,
        OrderEvent::Rejected {
            ref internal_order_id,
            reason: RejectReason::ReplacedOrderGone,
            ..
        } if internal_order_id == &InternalOrderId::from("c_orphan")
    ));
    assert!(!orders.has_open_orders());
}

#[test]
fn price_only_modify_detected_in_recovery_and_after_dropped_amendment() {
    use super::orders::{RestCallResult, RestOrderStatus};
    let mut orders = test_based_orders();

    // 1. Recovery path: BUY 48000 qty 0.002 modified to 48005 qty 0.002 (same qty),
    //    then REST query returns FILLED at price 48005.
    let p1 = InternalOrderId::from("p1");
    let c1 = InternalOrderId::from("c1");
    let sub = orders
        .submit(&submit_req("p1", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    let cloid1 = sub
        .params
        .iter()
        .find(|(k, _)| *k == "newClientOrderId")
        .unwrap()
        .1
        .clone();
    let _ = orders
        .on_submit_reply(
            &p1,
            RestCallResult::Ok(json!({ "orderId": 1001, "status": "NEW", "updateTime": 100 })),
            11,
        )
        .unwrap();
    let _ = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p1", Side::Buy),
                submit: submit_req("c1", Side::Buy, 48005.0, 0.002, true),
            },
            12,
        )
        .unwrap();
    let status = RestOrderStatus {
        executed: 2,
        order_id: 1001,
        status: "FILLED".to_owned(),
        update_time_ms: Some(200),
        orig_qty: Some("0.00200".to_owned()),
        price: Some("48005".to_owned()),
    };
    let (active_id, ev) = orders.resolve_rest_status(&p1, &status, 13).unwrap();
    assert_eq!(
        active_id, c1,
        "price-only modify must transfer to child in recovery"
    );
    assert!(ev.iter().any(|e| matches!(
        e.event,
        OrderEvent::Accepted { ref internal_order_id, .. } if internal_order_id == &c1
    )));
    assert_eq!(orders.by_oid.get(&1001), Some(&c1));
    assert_eq!(orders.by_cloid.get(&cloid1), Some(&c1));

    // 2. Stream gap path: AMENDMENT dropped, TRADE arrives with new limit price "p": "48010".
    let p2 = InternalOrderId::from("p2");
    let c2 = InternalOrderId::from("c2");
    let sub2 = orders
        .submit(&submit_req("p2", Side::Buy, 48000.0, 0.002, true), 20)
        .unwrap();
    let cloid2 = sub2
        .params
        .iter()
        .find(|(k, _)| *k == "newClientOrderId")
        .unwrap()
        .1
        .clone();
    let _ = orders
        .on_submit_reply(
            &p2,
            RestCallResult::Ok(json!({ "orderId": 1002, "status": "NEW", "updateTime": 300 })),
            21,
        )
        .unwrap();
    let _ = orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p2", Side::Buy),
                submit: submit_req("c2", Side::Buy, 48010.0, 0.002, true),
            },
            22,
        )
        .unwrap();
    let ev = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 400,
                "o": {
                    "s": "BTCUSDT",
                    "c": cloid2,
                    "i": 1002,
                    "x": "TRADE",
                    "X": "FILLED",
                    "p": "48010",
                    "q": "0.00200",
                    "l": "0.00200",
                    "L": "48010",
                    "z": "0.00200",
                    "n": "0.01",
                    "N": "USDT",
                    "m": false,
                    "t": 9001,
                    "T": 400
                }
            }),
            23,
        )
        .unwrap();
    assert!(ev.iter().any(|e| matches!(
        e.event,
        OrderEvent::Filled { ref internal_order_id, price, .. }
            if internal_order_id == &c2 && (price - 48010.0).abs() < 1e-9
    )));
}

#[test]
fn cancel_all_emits_expired_for_unrequested_and_defers_for_inflight_submit() {
    use super::orders::RestCallResult;
    let mut orders = test_based_orders();

    // Resting order O_other (not included in cancel_all requests).
    let o_other = InternalOrderId::from("o_other");
    let sub_other = orders
        .submit(&submit_req("o_other", Side::Buy, 48000.0, 0.002, true), 10)
        .unwrap();
    let cloid_other = sub_other
        .params
        .iter()
        .find(|(k, _)| *k == "newClientOrderId")
        .unwrap()
        .1
        .clone();
    let _ = orders
        .on_submit_reply(
            &o_other,
            RestCallResult::Ok(json!({ "orderId": 2001, "status": "NEW", "updateTime": 100 })),
            11,
        )
        .unwrap();

    // In-flight submit O_inflight (included in cancel_all requests before POST replies).
    let o_inflight = InternalOrderId::from("o_inflight");
    let _ = orders
        .submit(
            &submit_req("o_inflight", Side::Buy, 48001.0, 0.002, true),
            12,
        )
        .unwrap();

    let (covered, uncovered) = orders.prepare_cancel_all(&[cancel_req("o_inflight", Side::Buy)]);
    assert_eq!(covered, vec![o_inflight.clone()]);
    assert!(uncovered.is_empty());

    // OE-B: collateral CANCELED on non-requested O_other emits Expired, not CancelAccepted.
    let ev = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 200,
                "o": {
                    "s": "BTCUSDT",
                    "c": cloid_other,
                    "i": 2001,
                    "x": "CANCELED",
                    "X": "CANCELED",
                    "p": "48000",
                    "q": "0.00200",
                    "l": "0",
                    "L": "0",
                    "z": "0",
                    "n": "0",
                    "N": "USDT",
                    "m": false,
                    "t": -1,
                    "T": 200
                }
            }),
            13,
        )
        .unwrap();
    assert!(ev.iter().any(|e| matches!(
        e.event,
        OrderEvent::Expired { ref internal_order_id, .. } if internal_order_id == &o_other
    )));

    // OE-C: CancelAll returns 200 OK before POST completes; once POST returns NEW,
    // drain_deferred_cancels produces a targeted cancel for O_inflight, and a
    // -2011 on that follow-up (if allOpenOrders already cancelled it) does not
    // emit CancelRejected so the subsequent WS CANCELED emits CancelAccepted.
    let _ = orders
        .on_cancel_all_reply(&covered, RestCallResult::Ok(json!({"code": 200})), 14)
        .unwrap();
    assert!(orders.drain_deferred_cancels().is_empty());
    let _ = orders
        .on_submit_reply(
            &o_inflight,
            RestCallResult::Ok(json!({ "orderId": 2002, "status": "NEW", "updateTime": 250 })),
            15,
        )
        .unwrap();
    let deferred = orders.drain_deferred_cancels();
    assert_eq!(deferred.len(), 1);
    assert_eq!(deferred[0].internal_order_id, o_inflight);
    let cloid_inflight = deferred[0]
        .params
        .iter()
        .find(|(k, _)| *k == "origClientOrderId")
        .unwrap()
        .1
        .clone();
    let ev = orders
        .on_cancel_reply(
            &o_inflight,
            RestCallResult::ApiError {
                status: Some(400),
                code: -2011,
                msg: "Unknown order sent.".into(),
            },
            16,
        )
        .unwrap();
    assert!(
        ev.is_empty(),
        "-2011 on CancelAll follow-up must wait for WS CANCELED"
    );
    let ev = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 260,
                "o": {
                    "s": "BTCUSDT",
                    "c": cloid_inflight,
                    "i": 2002,
                    "x": "CANCELED",
                    "X": "CANCELED",
                    "p": "48001",
                    "q": "0.00200",
                    "l": "0",
                    "L": "0",
                    "z": "0",
                    "n": "0",
                    "N": "USDT",
                    "m": false,
                    "t": -1,
                    "T": 260
                }
            }),
            17,
        )
        .unwrap();
    assert!(ev.iter().any(|e| matches!(
        e.event,
        OrderEvent::CancelAccepted { ref internal_order_id, .. } if internal_order_id == &o_inflight
    )));

    // No deferred cancel fires while CancelAll is still in flight even if POST
    // returns first, so a non-ambiguous CancelAll error emits CancelRejected cleanly.
    let o_err = InternalOrderId::from("o_err");
    let _ = orders
        .submit(&submit_req("o_err", Side::Buy, 48002.0, 0.002, true), 20)
        .unwrap();
    let (covered_err, _) = orders.prepare_cancel_all(&[cancel_req("o_err", Side::Buy)]);
    let _ = orders
        .on_submit_reply(
            &o_err,
            RestCallResult::Ok(json!({ "orderId": 2003, "status": "NEW", "updateTime": 300 })),
            21,
        )
        .unwrap();
    assert!(
        orders.drain_deferred_cancels().is_empty(),
        "must not spawn competing DELETE /fapi/v1/order while allOpenOrders is in flight"
    );
    let ev = orders
        .on_cancel_all_reply(
            &covered_err,
            RestCallResult::ApiError {
                status: Some(429),
                code: -1003,
                msg: "Too many requests".into(),
            },
            22,
        )
        .unwrap();
    assert!(ev.iter().any(|e| matches!(
        e.event,
        OrderEvent::CancelRejected { ref internal_order_id, .. } if internal_order_id == &o_err
    )));
    assert!(orders.drain_deferred_cancels().is_empty());
}

#[test]
fn cancel_all_preserves_pending_fill_after_individual_cancel_rejection() {
    check_late_cancel_reply(-2011, "Unknown order sent.", false);
}

#[test]
fn late_cancel_auth_error_is_fatal_while_waiting_for_fills() {
    check_late_cancel_reply(-2015, "Invalid API-key, IP, or permissions.", true);
}

fn check_late_cancel_reply(code: i64, message: &str, expect_fatal: bool) {
    use super::orders::RestCallResult;
    use monte_actors::OrderIntent;
    use monte_execution::{OrderManager, OrderRequest};

    let mut orders = test_based_orders();
    let mut manager = OrderManager::new("s");
    let instrument = InstrumentId::from("BASED.BTCUSDTP");
    let OrderRequest::Submit(req) = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: "quoter".into(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 48_000.0,
                quantity: 0.002,
                post_only: true,
            }],
            10,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected a submit")
    };
    let o_other = req.internal_order_id.clone();
    let sub_other = orders.submit(&req, 10).unwrap();
    let cloid_other = sub_other
        .params
        .iter()
        .find(|(k, _)| *k == "newClientOrderId")
        .unwrap()
        .1
        .clone();
    let accepted = orders
        .on_submit_reply(
            &o_other,
            RestCallResult::Ok(json!({ "orderId": 2001, "status": "NEW", "updateTime": 100 })),
            11,
        )
        .unwrap();

    for e in accepted {
        manager.apply_order_event(e.event).unwrap();
    }
    let OrderRequest::Cancel(c) = manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: "quoter".into(),
                instrument,
                internal_order_id: o_other.clone(),
            }],
            12,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected an individual cancel")
    };
    orders.cancel(&c, 12).unwrap();

    // The shutdown batch for a second order also cancels the first on the venue.
    let o_inflight = InternalOrderId::from("o_inflight");
    let _ = orders
        .submit(
            &submit_req("o_inflight", Side::Buy, 48001.0, 0.002, true),
            12,
        )
        .unwrap();

    let (covered, uncovered) = orders.prepare_cancel_all(&[cancel_req("o_inflight", Side::Buy)]);
    assert_eq!(covered, vec![o_inflight]);
    assert!(uncovered.is_empty());

    let ev = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 200,
                "o": {
                    "s": "BTCUSDT",
                    "c": cloid_other,
                    "i": 2001,
                    "x": "CANCELED",
                    "X": "CANCELED",
                    "p": "48000",
                    "q": "0.00200",
                    "l": "0",
                    "L": "0",
                    "z": "0.001",
                    "n": "0",
                    "N": "USDT",
                    "m": false,
                    "t": -1,
                    "T": 200
                }
            }),
            13,
        )
        .unwrap();
    assert!(ev.is_empty());
    let reply = orders.on_cancel_reply(
        &o_other,
        RestCallResult::ApiError {
            status: Some(400),
            code,
            msg: message.into(),
        },
        14,
    );
    if expect_fatal {
        let error = reply.unwrap_err();
        assert_eq!(
            error.message(),
            format!("Based authentication/permission error on cancel ({code}): {message}")
        );
    } else {
        assert!(reply.unwrap().is_empty());
    }
    let events = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE", "E": 190, "T": 190,
                "o": {
                    "s": "BTCUSDT", "c": cloid_other, "S": "BUY", "o": "LIMIT", "f": "GTX",
                    "q": "0.002", "p": "48000", "x": "TRADE", "X": "PARTIALLY_FILLED",
                    "i": 2001, "l": "0.001", "z": "0.001", "L": "48000",
                    "N": "USDT", "n": "0.0072", "T": 190, "t": 9001, "m": true
                }
            }),
            15,
        )
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, OrderEvent::Filled { .. }));
    assert!(matches!(events[1].event, OrderEvent::CancelAccepted { .. }));
    for event in events {
        manager.apply_order_event(event.event).unwrap();
    }
    assert_eq!(
        manager.live_order(&o_other).unwrap().status,
        monte_execution::OrderStatus::Canceled
    );
}

#[test]
fn modify_api_error_does_not_rollback_parent_with_pending_cancel_ending() {
    use super::orders::RestCallResult;
    use monte_actors::OrderIntent;
    use monte_execution::{OrderManager, OrderRequest, OrderStatus};

    let mut orders = test_based_orders();
    let mut manager = OrderManager::new("s");
    let instrument = InstrumentId::from("BASED.BTCUSDTP");
    let OrderRequest::Submit(req) = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: "quoter".into(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 48_000.0,
                quantity: 0.002,
                post_only: true,
            }],
            10,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected submit")
    };
    let parent_id = req.internal_order_id.clone();
    let sub = orders.submit(&req, 10).unwrap();
    let parent_cloid = sub
        .params
        .iter()
        .find(|(k, _)| *k == "newClientOrderId")
        .unwrap()
        .1
        .clone();
    for ev in orders
        .on_submit_reply(
            &parent_id,
            RestCallResult::Ok(json!({ "orderId": 3001, "status": "NEW", "updateTime": 100 })),
            11,
        )
        .unwrap()
    {
        manager.apply_order_event(ev.event).unwrap();
    }

    let OrderRequest::Replace(rep) = manager
        .apply_intents(
            [OrderIntent::ModifyLimit {
                actor_id: "quoter".into(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 48_001.0,
                quantity: 0.002,
            }],
            12,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected replace")
    };
    let child_id = rep.submit.internal_order_id.clone();
    orders.replace(&rep, 12).unwrap();

    // Shutdown cancel-all cancels the parent with a partial fill before the
    // TRADE frame arrives and before the modify API error returns.
    let cancel_ev = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 200,
                "o": {
                    "s": "BTCUSDT",
                    "c": parent_cloid,
                    "i": 3001,
                    "x": "CANCELED",
                    "X": "CANCELED",
                    "p": "48000",
                    "q": "0.00200",
                    "l": "0",
                    "L": "0",
                    "z": "0.001",
                    "n": "0",
                    "N": "USDT",
                    "m": false,
                    "t": -1,
                    "T": 200
                }
            }),
            13,
        )
        .unwrap();
    assert!(cancel_ev.is_empty());

    // Modify refusal must reject only the child and leave the parent waiting
    // for its pending fill instead of emitting CancelRejected(BatchRolledBack).
    let mod_ev = orders
        .on_modify_reply(
            &parent_id,
            &child_id,
            RestCallResult::ApiError {
                status: Some(400),
                code: -5022,
                msg: "Due to the order could not be executed as maker, the Post Only order will be rejected.".into(),
            },
            14,
        )
        .unwrap();
    assert_eq!(mod_ev.len(), 1);
    assert!(matches!(
        &mod_ev[0].event,
        OrderEvent::Rejected { internal_order_id, .. } if internal_order_id == &child_id
    ));
    for ev in mod_ev {
        manager.apply_order_event(ev.event).unwrap();
    }

    // Trailing partial fill flushes the parent's deferred CancelAccepted.
    let fill_ev = orders
        .on_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 190,
                "T": 190,
                "o": {
                    "s": "BTCUSDT",
                    "c": parent_cloid,
                    "S": "BUY",
                    "o": "LIMIT",
                    "f": "GTX",
                    "q": "0.002",
                    "p": "48000",
                    "x": "TRADE",
                    "X": "PARTIALLY_FILLED",
                    "i": 3001,
                    "l": "0.001",
                    "z": "0.001",
                    "L": "48000",
                    "N": "USDT",
                    "n": "0.0072",
                    "T": 190,
                    "t": 9002,
                    "m": true
                }
            }),
            15,
        )
        .unwrap();
    assert_eq!(fill_ev.len(), 2);
    for ev in fill_ev {
        manager.apply_order_event(ev.event).unwrap();
    }
    let parent = manager.live_order(&parent_id).unwrap();
    assert_eq!(parent.status, OrderStatus::Canceled);
    assert!((parent.filled_quantity - 0.001).abs() < 1e-12);
}

/// An IOC as `OrderManager` builds a strategy's: both fields say so.
#[test]
fn a_strategy_ioc_is_sent_as_ioc() {
    let ioc = SubmitOrderRequest {
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        ..submit_req("ioc", Side::Buy, 48000.0, 0.002, false)
    };
    let sent = test_based_orders().submit(&ioc, 10).unwrap();
    assert!(
        sent.params.contains(&("timeInForce", "IOC".to_owned())),
        "{sent:?}"
    );
}

#[test]
fn recovery_waits_for_history_before_expiring_a_partially_filled_order() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();
    venue
        .submit(submit_req("late", Side::Buy, 48000.0, 0.01, true))
        .unwrap();
    assert!(matches!(
        wait_events(&mut venue, 1).as_slice(),
        [OrderEvent::Accepted { .. }]
    ));
    let before = {
        let mut state = fake.state.lock().unwrap();
        let mut order = state.open_orders.remove(0);
        order.executed_qty = "0.002".into();
        order.status = "CANCELED".into();
        state.trades.push(json!({
            "id": 9100u64, "orderId": order.order_id,
            "price": order.price, "qty": "0.002", "commission": "0.0144",
            "commissionAsset": "USDT", "maker": true, "time": 1_793_585_075_000u64
        }));
        state
            .all_orders
            .insert(order.client_order_id.clone(), order);
        state.perp_position = "0.002".into();
        // The first query reports a partial execution. A stale replica
        // then returns zero while the trade is still missing.
        state.delayed_trade_reads = 2;
        state.stale_after_history = true;
        state.late_open = true;
        (state.cancel_all_calls, state.countdown_calls.len())
    };
    fake.drop_ws();
    let events = wait_events(&mut venue, 2);
    assert!(
        matches!(events.as_slice(),
            [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 0.002
        ),
        "{events:?}"
    );
    // Reconnect arms once. A late open after trade settlement requires
    // another sweep before the final re-arm.
    let deadline = Instant::now() + Duration::from_secs(5);
    while fake.state.lock().unwrap().countdown_calls.len() < before.1 + 2
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let state = fake.state.lock().unwrap();
    assert!(state.countdown_calls.len() >= before.1 + 2);
    assert!(!state.stale_after_history);
    assert!(state.cancel_all_calls >= before.0 + 5);
    drop(state);
    assert!(venue.poll().is_empty());
    assert!(venue.check_health().is_ok());
}

#[test]
fn generated_based_sweep_histories() {
    use super::orders::RestCallResult;
    for schedule in crate::recovery::generated::schedules() {
        let mut orders = test_based_orders();
        let id = InternalOrderId::from("p1");
        orders
            .submit(&submit_req("p1", Side::Buy, 48000., 0.010, true), 10)
            .unwrap();
        orders
            .on_submit_reply(
                &id,
                RestCallResult::Ok(json!({"orderId": 500, "updateTime": 100})),
                12,
            )
            .unwrap();
        crate::binance_compat::sweep::replay(&schedule, "Based", true, |trades, report| {
            let mut events = orders.settle_trades(trades, 3_000).unwrap();
            if let Some(report) = report {
                events.extend(orders.settle_order(&id, report, 4_000));
            }
            let projection =
                (!orders.has_open_orders()).then(|| orders.expected_perp_position_steps());
            (
                events.into_iter().map(|event| event.event).collect(),
                projection,
            )
        });
    }
}

#[test]
fn final_trade_first_waits_for_the_missing_execution_and_accepts_once() {
    let mut orders = test_based_orders();
    orders
        .submit(&submit_req("p", Side::Buy, 48000.0, 0.010, true), 10)
        .unwrap();
    let cloid = orders.orders[&InternalOrderId::from("p")]
        .client_order_id
        .clone();
    let trade = |id: u64, last: &str, cumulative: &str, status: &str| {
        json!({
            "e":"ORDER_TRADE_UPDATE", "T":100, "E":100,
            "o":{"s":"BTCUSDT", "c":cloid, "i":500, "x":"TRADE", "X":status,
                 "q":"0.010", "l":last, "L":"48000", "z":cumulative, "t":id, "T":100,
                 "n":"0", "N":"USDT", "m":true}
        })
    };
    let events = orders
        .on_stream_event(&trade(202, "0.004", "0.010", "FILLED"), 11)
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        events[1].event,
        OrderEvent::Filled {
            left_book: false,
            ..
        }
    ));
    assert!(orders.has_open_orders());
    assert!(
        orders
            .on_stream_event(&trade(201, "0.007", "0.007", "PARTIALLY_FILLED"), 12)
            .is_err()
    );
    assert_eq!(orders.expected_perp_position_steps(), 4);
    assert_eq!(orders.last_trade_id(), None);
    let events = orders
        .on_stream_event(&trade(201, "0.006", "0.006", "PARTIALLY_FILLED"), 13)
        .unwrap();
    assert_eq!(events.len(), 1);
    assert!(matches!(
        events[0].event,
        OrderEvent::Filled {
            left_book: true,
            ..
        }
    ));
    assert_eq!(orders.last_trade_id(), Some(202));
    assert_eq!(orders.expected_perp_position_steps(), 10);
    assert!(!orders.has_open_orders());
}

/// A fill at the old limit, then a modify to a lower buy limit and a fill
/// there, all missed: each order gets the fill its own limit allows.
#[test]
fn recovery_splits_fills_around_a_modify_that_lowered_a_buy() {
    use super::orders::{RestCallResult, RestOrderStatus, RestTrade};
    let mut orders = test_based_orders();
    let parent = InternalOrderId::from("p1");
    orders
        .submit(&submit_req("p1", Side::Buy, 48000.0, 0.010, true), 10)
        .unwrap();
    orders
        .on_submit_reply(
            &parent,
            RestCallResult::Ok(json!({"orderId": 1001, "status": "NEW", "updateTime": 100})),
            11,
        )
        .unwrap();
    orders
        .replace(
            &ReplaceOrderRequest {
                cancel: cancel_req("p1", Side::Buy),
                submit: submit_req("c1", Side::Buy, 47000.0, 0.010, true),
            },
            12,
        )
        .unwrap();
    let trade = |trade_id, price, qty: &str| RestTrade {
        trade_id,
        order_id: 1001,
        price,
        qty_str: qty.into(),
        commission: 0.0,
        commission_asset: Some("USDT".into()),
        is_maker: true,
        time_ms: 150,
    };
    let trades = [trade(301, 48000.0, "0.004"), trade(302, 47000.0, "0.006")];
    let status = RestOrderStatus {
        executed: 10,
        order_id: 1001,
        status: "FILLED".into(),
        update_time_ms: Some(200),
        orig_qty: Some("0.010".into()),
        price: Some("47000".into()),
    };
    // An incomplete history settles nothing, and the next read starts over.
    orders.resolve_rest_status(&parent, &status, 13).unwrap();
    assert!(orders.settle_trades(&trades[1..], 14).unwrap().is_empty());
    assert_eq!(orders.last_trade_id(), None);

    let (owner, events) = orders.resolve_rest_status(&parent, &status, 15).unwrap();
    assert_eq!(owner.as_str(), "c1");
    assert!(events.is_empty());
    let fills: Vec<_> = orders
        .settle_trades(&trades, 16)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.event {
            OrderEvent::Filled {
                internal_order_id,
                price,
                ..
            } => Some((internal_order_id.to_string(), price)),
            _ => None,
        })
        .collect();
    assert_eq!(fills, [("p1".into(), 48000.0), ("c1".into(), 47000.0)]);
    assert!(orders.settle_order(&owner, &status, 17).is_empty());
    assert!(!orders.has_open_orders());
    assert_eq!(orders.expected_perp_position_steps(), 10);
}

#[test]
fn recovery_retains_exact_total_across_rest_queries() {
    let mut orders = test_based_orders();
    let id = InternalOrderId::from("p1");
    orders
        .submit(&submit_req("p1", Side::Buy, 48000.0, 0.010, true), 10)
        .unwrap();
    let mut status = super::orders::RestOrderStatus {
        executed: 2,
        order_id: 1001,
        status: "CANCELED".into(),
        update_time_ms: Some(200),
        orig_qty: Some("0.010".into()),
        price: None,
    };
    orders.resolve_rest_status(&id, &status, 11).unwrap();
    status.executed = 10;
    assert!(orders.resolve_rest_status(&id, &status, 12).is_err());
    assert!(orders.has_open_orders());
}
