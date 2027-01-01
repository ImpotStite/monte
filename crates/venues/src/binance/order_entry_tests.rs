//! End-to-end tests of Binance Spot and USD-M perpetual order entry against a
//! local fake Binance server (HTTP REST + WebSocket API + USD-M User Data Stream).

use super::Category;
use super::live::{
    BinanceLiveConfig, RecoveryLimits, spawn_live_venue_rotating, spawn_live_venue_with,
};
use crate::worker::WorkerVenue;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, OrderRequest, RejectReason,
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

#[allow(dead_code)]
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
    post_only: bool,
}

#[derive(Clone, Copy, Debug)]
enum AmbiguousPlaceOutcome {
    Missing,
    LandedOpen,
    LandedFilled,
}

#[allow(dead_code)]
#[derive(Default)]
struct FakeState {
    category: Option<Category>,
    dual_side_position: bool,
    leverage_set: Option<(String, u32)>,
    open_orders: Vec<FakeOrder>,
    all_orders: HashMap<String, FakeOrder>,
    trades: Vec<Value>,
    delayed_trade_reads: usize,
    perp_position: String,
    spot_base_balance: String,
    spot_quote_balance: String,
    next_oid: u64,
    next_tid: u64,
    next_place_error: Option<(i64, String)>,
    /// Next `order.place` returns `(status, code, msg)` after applying the
    /// specified fake matching-engine outcome (`Missing`, `LandedOpen`, or
    /// `LandedFilled`).
    next_place_ambiguous: Option<(u64, i64, String, AmbiguousPlaceOutcome)>,
    next_cancel_error: Option<(i64, String)>,
    next_modify_error: Option<(i64, String)>,
    next_cancel_replace_partial_fail: Option<(i64, String)>,
    /// The next USD-M `order.modify` ends the order the way Binance answers a
    /// crossing `GTX` modify: success, with `status: CANCELED`.
    next_modify_cancels: bool,
    /// A user data event Binance sends on the old connection just as a new
    /// one connects (a planned rotation), before the new one carries events.
    event_on_old_at_reconnect: Option<Value>,
    cancel_all_calls: usize,
    ws_api_tx: Option<mpsc::UnboundedSender<String>>,
    user_stream_tx: Option<mpsc::UnboundedSender<String>>,
    drop_ws_api_tx: Option<mpsc::UnboundedSender<()>>,
}

struct FakeBinance {
    state: Arc<Mutex<FakeState>>,
    rest_url: String,
    ws_api_url: String,
    user_stream_url: String,
    _thread: std::thread::JoinHandle<()>,
}

impl FakeBinance {
    fn start(category: Category) -> Self {
        let state = Arc::new(Mutex::new(FakeState {
            category: Some(category),
            perp_position: "0".into(),
            spot_base_balance: "1.0".into(),
            spot_quote_balance: "100000.0".into(),
            next_oid: 1000,
            next_tid: 5000,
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
                let ws_api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let user_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let rest_addr = rest_listener.local_addr().unwrap();
                let ws_api_addr = ws_api_listener.local_addr().unwrap();
                let user_addr = user_listener.local_addr().unwrap();
                let _ = addr_tx.send((rest_addr, ws_api_addr, user_addr));

                let s1 = Arc::clone(&state_bg);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = rest_listener.accept().await {
                        let s = Arc::clone(&s1);
                        tokio::spawn(handle_rest(stream, s));
                    }
                });

                let s2 = Arc::clone(&state_bg);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = ws_api_listener.accept().await {
                        let s = Arc::clone(&s2);
                        tokio::spawn(handle_ws_api(stream, s));
                    }
                });

                let s3 = Arc::clone(&state_bg);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = user_listener.accept().await {
                        let s = Arc::clone(&s3);
                        tokio::spawn(handle_user_stream(stream, s));
                    }
                });

                std::future::pending::<()>().await;
            });
        });
        let (rest_addr, ws_api_addr, user_addr) = addr_rx.recv().unwrap();
        Self {
            state,
            rest_url: format!("http://{rest_addr}"),
            ws_api_url: format!("ws://{ws_api_addr}/ws-api"),
            user_stream_url: format!("ws://{user_addr}/private/ws"),
            _thread: thread,
        }
    }

    fn config(&self, category: Category) -> BinanceLiveConfig {
        let (instrument, tick_size, leverage, user_stream) = match category {
            Category::Spot => (InstrumentId::from("BINANCE.BTCUSDT"), 0.01, None, None),
            Category::Perp => (
                InstrumentId::from("BINANCE.BTCUSDTP"),
                0.1,
                Some(5),
                Some(self.user_stream_url.clone()),
            ),
        };
        BinanceLiveConfig {
            instrument,
            category,
            symbol: "BTCUSDT".into(),
            tick_size,
            leverage,
            rest_url: self.rest_url.clone(),
            ws_api_url: self.ws_api_url.clone(),
            usdm_user_stream_url: user_stream,
            api_key: "test_api_key".into(),
            api_secret: "test_api_secret".into(),
        }
    }

    fn push_event(&self, event: Value) {
        let guard = self.state.lock().unwrap();
        let category = guard.category.unwrap();
        match category {
            Category::Spot => {
                if let Some(tx) = &guard.ws_api_tx {
                    let _ = tx.send(json!({"subscriptionId": 0, "event": event}).to_string());
                }
            }
            Category::Perp => {
                if let Some(tx) = &guard.user_stream_tx {
                    let _ = tx.send(event.to_string());
                }
            }
        }
    }

    fn drop_ws_api(&self) {
        let guard = self.state.lock().unwrap();
        if let Some(tx) = &guard.drop_ws_api_tx {
            let _ = tx.send(());
        }
    }
}

async fn handle_rest(mut stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let mut buf = vec![0u8; 16384];
    let n = match stream.read(&mut buf).await {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path_and_query = parts.next().unwrap_or("");
    let (path, query) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let params: HashMap<&str, &str> = query
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .collect();

    let (status, body) = match (method, path) {
        ("GET", "/api/v3/exchangeInfo") => (
            "200 OK",
            json!({
                "symbols": [{
                    "symbol": "BTCUSDT",
                    "status": "TRADING",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.01000000"},
                        {"filterType": "LOT_SIZE", "stepSize": "0.00001000", "minQty": "0.00001000"},
                        {"filterType": "NOTIONAL", "minNotional": "5.00000000"}
                    ]
                }]
            }),
        ),
        ("GET", "/fapi/v1/exchangeInfo") => (
            "200 OK",
            json!({
                "symbols": [{
                    "symbol": "BTCUSDT",
                    "status": "TRADING",
                    "contractType": "PERPETUAL",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                        {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "100"}
                    ]
                }]
            }),
        ),
        ("GET", "/fapi/v1/positionSide/dual") => {
            let dual = state.lock().unwrap().dual_side_position;
            ("200 OK", json!({"dualSidePosition": dual}))
        }
        ("POST", "/fapi/v1/leverage") => {
            let sym = params.get("symbol").copied().unwrap_or("").to_owned();
            let lev: u32 = params
                .get("leverage")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            state.lock().unwrap().leverage_set = Some((sym.clone(), lev));
            ("200 OK", json!({"leverage": lev, "symbol": sym}))
        }
        ("GET", "/api/v3/openOrders") | ("GET", "/fapi/v1/openOrders") => {
            let orders: Vec<Value> = state
                .lock()
                .unwrap()
                .open_orders
                .iter()
                .map(|o| json!({"symbol": o.symbol, "orderId": o.order_id, "clientOrderId": o.client_order_id}))
                .collect();
            ("200 OK", Value::Array(orders))
        }
        ("DELETE", "/api/v3/openOrders") | ("DELETE", "/fapi/v1/allOpenOrders") => {
            let mut s = state.lock().unwrap();
            s.cancel_all_calls += 1;
            let sym = params.get("symbol").copied().unwrap_or("");
            let cancelled: Vec<FakeOrder> = s
                .open_orders
                .iter()
                .filter(|o| o.symbol == sym)
                .cloned()
                .collect();
            s.open_orders.retain(|o| o.symbol != sym);
            for o in &cancelled {
                if let Some(entry) = s.all_orders.get_mut(&o.client_order_id) {
                    entry.status = "CANCELED".into();
                }
                if s.category == Some(Category::Perp)
                    && let Some(tx) = &s.user_stream_tx
                {
                    let _ = tx.send(
                        json!({
                            "e": "ORDER_TRADE_UPDATE",
                            "E": 1700000001000u64,
                            "o": {
                                "s": o.symbol,
                                "c": o.client_order_id,
                                "i": o.order_id,
                                "x": "CANCELED",
                                "X": "CANCELED",
                                "l": "0",
                                "L": "0",
                                "z": o.executed_qty,
                                "n": "0",
                                "N": "USDT",
                                "m": false,
                                "t": 0,
                                "T": 1700000001000u64
                            }
                        })
                        .to_string(),
                    );
                }
            }
            ("200 OK", json!({"code": 200, "msg": "done"}))
        }
        ("GET", "/fapi/v2/account") => {
            let pos = state.lock().unwrap().perp_position.clone();
            (
                "200 OK",
                json!({
                    "totalWalletBalance": "50000.0",
                    "totalMarginBalance": "50123.45",
                    "positions": [{"symbol": "BTCUSDT", "positionSide": "BOTH", "positionAmt": pos}]
                }),
            )
        }
        ("GET", "/api/v3/account") => {
            let s = state.lock().unwrap();
            (
                "200 OK",
                json!({
                    "uid": 424242u64,
                    "balances": [
                        {"asset": "BTC", "free": s.spot_base_balance, "locked": "0"},
                        {"asset": "USDT", "free": s.spot_quote_balance, "locked": "0"}
                    ]
                }),
            )
        }
        ("GET", "/api/v3/order") | ("GET", "/fapi/v1/order") => {
            let cloid = params.get("origClientOrderId").copied().unwrap_or("");
            let s = state.lock().unwrap();
            if let Some(o) = s.all_orders.get(cloid) {
                (
                    "200 OK",
                    json!({
                        "orderId": o.order_id,
                        "clientOrderId": o.client_order_id,
                        "status": o.status,
                        "executedQty": o.executed_qty,
                        "updateTime": 1700000002000u64
                    }),
                )
            } else {
                (
                    "400 Bad Request",
                    json!({"code": -2013, "msg": "Order does not exist."}),
                )
            }
        }
        ("GET", "/api/v3/myTrades") | ("GET", "/fapi/v1/userTrades") => {
            let mut s = state.lock().unwrap();
            if s.delayed_trade_reads > 0 {
                s.delayed_trade_reads -= 1;
                (
                    "503 Service Unavailable",
                    json!({"code": -1007, "msg":"timeout"}),
                )
            } else {
                ("200 OK", Value::Array(s.trades.clone()))
            }
        }
        ("POST", "/fapi/v1/listenKey") => ("200 OK", json!({"listenKey": "test_listen_key_123"})),
        ("PUT", "/fapi/v1/listenKey") => ("200 OK", json!({})),
        ("GET", "/api/v3/time") | ("GET", "/fapi/v1/time") => {
            let now_ms = crate::worker::now_timestamp_ns() / 1_000_000;
            ("200 OK", json!({"serverTime": now_ms}))
        }
        _ => (
            "404 Not Found",
            json!({"code": -1, "msg": format!("unknown {method} {path}")}),
        ),
    };

    let body_str = body.to_string();
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
        body_str.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn handle_user_stream(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    {
        let mut s = state.lock().unwrap();
        if s.user_stream_tx.is_some()
            && let Some(event) = s.event_on_old_at_reconnect.take()
            && let Some(old) = &s.user_stream_tx
        {
            let _ = old.send(event.to_string());
        }
        s.user_stream_tx = Some(tx);
    }
    loop {
        tokio::select! {
            msg = rx.recv() => {
                let Some(text) = msg else { break; };
                if ws.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) => {
                        // Like Binance, send what was queued before closing.
                        while let Ok(text) = rx.try_recv() {
                            let _ = ws.send(Message::Text(text.into())).await;
                        }
                        let _ = ws.close(None).await;
                        break;
                    }
                    None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

async fn handle_ws_api(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let (drop_tx, mut drop_rx) = mpsc::unbounded_channel::<()>();
    {
        let mut s = state.lock().unwrap();
        if s.category == Some(Category::Spot)
            && s.ws_api_tx.is_some()
            && let Some(event) = s.event_on_old_at_reconnect.take()
            && let Some(old) = &s.ws_api_tx
        {
            let _ = old.send(json!({"subscriptionId": 0, "event": event}).to_string());
        }
        s.ws_api_tx = Some(tx);
        s.drop_ws_api_tx = Some(drop_tx);
    }

    loop {
        tokio::select! {
            // A newer connection replacing `drop_ws_api_tx` closes this
            // channel; that is not a request to drop this connection.
            Some(()) = drop_rx.recv() => {
                let _ = ws.close(None).await;
                break;
            }
            pushed = rx.recv() => {
                let Some(text) = pushed else { break; };
                if ws.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        let req: Value = serde_json::from_str(&text).unwrap();
                        let reply = process_ws_api_request(&req, &state);
                        if ws.send(Message::Text(reply.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) => {
                        while let Ok(text) = rx.try_recv() {
                            let _ = ws.send(Message::Text(text.into())).await;
                        }
                        let _ = ws.close(None).await;
                        break;
                    }
                    None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

fn process_ws_api_request(req: &Value, state: &Arc<Mutex<FakeState>>) -> Value {
    let id = req["id"].as_str().unwrap_or("");
    let method = req["method"].as_str().unwrap_or("");
    let params = &req["params"];
    let mut s = state.lock().unwrap();

    match method {
        "userDataStream.subscribe.signature" => {
            json!({"id": id, "status": 200, "result": {"subscriptionId": 0}})
        }
        "order.place" => {
            if let Some((status, code, msg, outcome)) = s.next_place_ambiguous.take() {
                match outcome {
                    AmbiguousPlaceOutcome::Missing => {}
                    AmbiguousPlaceOutcome::LandedOpen => {
                        let oid = s.next_oid;
                        s.next_oid += 1;
                        let cloid = params["newClientOrderId"].as_str().unwrap().to_owned();
                        let order = FakeOrder {
                            order_id: oid,
                            client_order_id: cloid.clone(),
                            symbol: params["symbol"].as_str().unwrap().to_owned(),
                            side: params["side"].as_str().unwrap().to_owned(),
                            price: params["price"].as_str().unwrap().to_owned(),
                            qty: params["quantity"].as_str().unwrap().to_owned(),
                            executed_qty: "0".into(),
                            status: "NEW".into(),
                            post_only: params["type"].as_str() == Some("LIMIT_MAKER")
                                || params["timeInForce"].as_str() == Some("GTX"),
                        };
                        s.open_orders.push(order.clone());
                        s.all_orders.insert(cloid, order);
                    }
                    AmbiguousPlaceOutcome::LandedFilled => {
                        let oid = s.next_oid;
                        s.next_oid += 1;
                        let tid = s.next_tid;
                        s.next_tid += 1;
                        let cloid = params["newClientOrderId"].as_str().unwrap().to_owned();
                        let qty_str = params["quantity"].as_str().unwrap().to_owned();
                        let price_str = params["price"].as_str().unwrap().to_owned();
                        let side_str = params["side"].as_str().unwrap().to_owned();
                        let order = FakeOrder {
                            order_id: oid,
                            client_order_id: cloid.clone(),
                            symbol: params["symbol"].as_str().unwrap().to_owned(),
                            side: side_str.clone(),
                            price: price_str.clone(),
                            qty: qty_str.clone(),
                            executed_qty: qty_str.clone(),
                            status: "FILLED".into(),
                            post_only: params["type"].as_str() == Some("LIMIT_MAKER")
                                || params["timeInForce"].as_str() == Some("GTX"),
                        };
                        s.all_orders.insert(cloid, order);
                        s.trades.push(json!({
                            "id": tid,
                            "orderId": oid,
                            "price": price_str,
                            "qty": qty_str,
                            "commission": "0",
                            "commissionAsset": "USDT",
                            "isMaker": true,
                            "time": 1700000000150u64
                        }));
                        let cur_base: f64 = s.spot_base_balance.parse().unwrap_or(0.0);
                        let qty_f64: f64 = qty_str.parse().unwrap_or(0.0);
                        let new_base = if side_str == "BUY" {
                            cur_base + qty_f64
                        } else {
                            cur_base - qty_f64
                        };
                        s.spot_base_balance = format!("{new_base:.6}");
                    }
                }
                return json!({"id": id, "status": status, "error": {"code": code, "msg": msg}});
            }
            if let Some((code, msg)) = s.next_place_error.take() {
                return json!({"id": id, "status": 400, "error": {"code": code, "msg": msg}});
            }
            let oid = s.next_oid;
            s.next_oid += 1;
            let cloid = params["newClientOrderId"].as_str().unwrap().to_owned();
            let order = FakeOrder {
                order_id: oid,
                client_order_id: cloid.clone(),
                symbol: params["symbol"].as_str().unwrap().to_owned(),
                side: params["side"].as_str().unwrap().to_owned(),
                price: params["price"].as_str().unwrap().to_owned(),
                qty: params["quantity"].as_str().unwrap().to_owned(),
                executed_qty: "0".into(),
                status: "NEW".into(),
                post_only: params["type"].as_str() == Some("LIMIT_MAKER")
                    || params["timeInForce"].as_str() == Some("GTX"),
            };
            s.open_orders.push(order.clone());
            s.all_orders.insert(cloid.clone(), order);
            json!({
                "id": id,
                "status": 200,
                "result": {
                    "symbol": params["symbol"],
                    "orderId": oid,
                    "clientOrderId": cloid,
                    "transactTime": 1700000000100u64,
                    "updateTime": 1700000000100u64,
                    "status": "NEW"
                }
            })
        }
        "order.cancel" => {
            if let Some((code, msg)) = s.next_cancel_error.take() {
                return json!({"id": id, "status": 400, "error": {"code": code, "msg": msg}});
            }
            let cloid = params["origClientOrderId"].as_str().unwrap();
            if let Some(pos) = s
                .open_orders
                .iter()
                .position(|o| o.client_order_id == cloid)
            {
                let mut o = s.open_orders.remove(pos);
                o.status = "CANCELED".into();
                s.all_orders.insert(cloid.to_owned(), o.clone());
                json!({
                    "id": id,
                    "status": 200,
                    "result": {
                        "orderId": o.order_id,
                        "origClientOrderId": cloid,
                        "executedQty": o.executed_qty,
                        "transactTime": 1700000000200u64,
                        "updateTime": 1700000000200u64,
                        "status": "CANCELED"
                    }
                })
            } else {
                json!({"id": id, "status": 400, "error": {"code": -2011, "msg": "Unknown order sent."}})
            }
        }
        "order.cancelReplace" => {
            let parent_cloid = params["cancelOrigClientOrderId"].as_str().unwrap();
            let child_cloid = params["newClientOrderId"].as_str().unwrap();
            if let Some((code, msg)) = s.next_cancel_replace_partial_fail.take() {
                if let Some(pos) = s
                    .open_orders
                    .iter()
                    .position(|o| o.client_order_id == parent_cloid)
                {
                    let mut o = s.open_orders.remove(pos);
                    o.status = "CANCELED".into();
                    s.all_orders.insert(parent_cloid.to_owned(), o.clone());
                    return json!({
                        "id": id,
                        "status": 409,
                        "error": {
                            "code": -2021,
                            "msg": "Order cancel-replace partially failed.",
                            "data": {
                                "cancelResult": "SUCCESS",
                                "newOrderResult": "FAILURE",
                                "cancelResponse": {
                                    "orderId": o.order_id,
                                    "origClientOrderId": parent_cloid,
                                    "executedQty": o.executed_qty,
                                    "transactTime": 1700000000300u64
                                },
                                "newOrderResponse": {"code": code, "msg": msg}
                            }
                        }
                    });
                }
            }
            let Some(pos) = s
                .open_orders
                .iter()
                .position(|o| o.client_order_id == parent_cloid)
            else {
                return json!({
                    "id": id,
                    "status": 400,
                    "error": {
                        "code": -2022,
                        "msg": "Order cancel-replace failed.",
                        "data": {
                            "cancelResult": "FAILURE",
                            "newOrderResult": "NOT_ATTEMPTED",
                            "cancelResponse": {"code": -2011, "msg": "Unknown order sent."},
                            "newOrderResponse": null
                        }
                    }
                });
            };
            let mut old = s.open_orders.remove(pos);
            old.status = "CANCELED".into();
            s.all_orders.insert(parent_cloid.to_owned(), old.clone());
            let oid = s.next_oid;
            s.next_oid += 1;
            let new_order = FakeOrder {
                order_id: oid,
                client_order_id: child_cloid.to_owned(),
                symbol: params["symbol"].as_str().unwrap().to_owned(),
                side: params["side"].as_str().unwrap().to_owned(),
                price: params["price"].as_str().unwrap().to_owned(),
                qty: params["quantity"].as_str().unwrap().to_owned(),
                executed_qty: "0".into(),
                status: "NEW".into(),
                post_only: params["type"].as_str() == Some("LIMIT_MAKER"),
            };
            s.open_orders.push(new_order.clone());
            s.all_orders.insert(child_cloid.to_owned(), new_order);
            json!({
                "id": id,
                "status": 200,
                "result": {
                    "cancelResult": "SUCCESS",
                    "newOrderResult": "SUCCESS",
                    "cancelResponse": {
                        "orderId": old.order_id,
                        "origClientOrderId": parent_cloid,
                        "executedQty": old.executed_qty,
                        "transactTime": 1700000000300u64
                    },
                    "newOrderResponse": {
                        "orderId": oid,
                        "clientOrderId": child_cloid,
                        "transactTime": 1700000000300u64,
                        "status": "NEW"
                    }
                }
            })
        }
        "order.modify" => {
            let cloid = params["origClientOrderId"].as_str().unwrap();
            if let Some((code, msg)) = s.next_modify_error.take() {
                if code == -5022 {
                    s.open_orders.retain(|o| o.client_order_id != cloid);
                }
                return json!({"id": id, "status": 400, "error": {"code": code, "msg": msg}});
            }
            if s.next_modify_cancels {
                s.next_modify_cancels = false;
                let Some(pos) = s
                    .open_orders
                    .iter()
                    .position(|o| o.client_order_id == cloid)
                else {
                    return json!({"id": id, "status": 400, "error": {"code": -2013, "msg": "Order does not exist."}});
                };
                let order = s.open_orders.remove(pos);
                return json!({
                    "id": id,
                    "status": 200,
                    "result": {
                        "orderId": order.order_id,
                        "clientOrderId": cloid,
                        "price": order.price,
                        "origQty": order.qty,
                        "executedQty": order.executed_qty,
                        "timeInForce": "GTX",
                        "updateTime": 1700000000500u64,
                        "status": "CANCELED"
                    }
                });
            }
            let Some(order) = s
                .open_orders
                .iter_mut()
                .find(|o| o.client_order_id == cloid)
            else {
                return json!({"id": id, "status": 400, "error": {"code": -2013, "msg": "Order does not exist."}});
            };
            order.price = params["price"].as_str().unwrap().to_owned();
            order.qty = params["quantity"].as_str().unwrap().to_owned();
            let oid = order.order_id;
            let exec = order.executed_qty.clone();
            json!({
                "id": id,
                "status": 200,
                "result": {
                    "orderId": oid,
                    "clientOrderId": cloid,
                    "executedQty": exec,
                    "updateTime": 1700000000400u64,
                    "status": "NEW"
                }
            })
        }
        "openOrders.cancelAll" => {
            s.cancel_all_calls += 1;
            let sym = params["symbol"].as_str().unwrap();
            let cancelled: Vec<FakeOrder> = s
                .open_orders
                .iter()
                .filter(|o| o.symbol == sym)
                .cloned()
                .collect();
            s.open_orders.retain(|o| o.symbol != sym);
            let list: Vec<Value> = cancelled
                .iter()
                .map(|o| {
                    if let Some(entry) = s.all_orders.get_mut(&o.client_order_id) {
                        entry.status = "CANCELED".into();
                    }
                    json!({
                        "orderId": o.order_id,
                        "origClientOrderId": o.client_order_id,
                        "executedQty": o.executed_qty,
                        "transactTime": 1700000000500u64,
                        "status": "CANCELED"
                    })
                })
                .collect();
            json!({"id": id, "status": 200, "result": list})
        }
        other => {
            json!({"id": id, "status": 400, "error": {"code": -1, "msg": format!("unknown {other}")}})
        }
    }
}

fn wait_for_events(venue: &mut WorkerVenue, count: usize) -> Vec<OrderEvent> {
    wait_for_events_within(venue, count, Duration::from_secs(5))
}

fn wait_for_events_within(
    venue: &mut WorkerVenue,
    count: usize,
    limit: Duration,
) -> Vec<OrderEvent> {
    let deadline = Instant::now() + limit;
    let mut events = Vec::new();
    while events.len() < count && Instant::now() < deadline {
        events.extend(venue.poll());
        if events.len() < count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    events
}

fn submit(
    id: &str,
    instrument: &str,
    side: Side,
    price: f64,
    qty: f64,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 0,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from(instrument),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: qty,
        post_only,
        reference_price: None,
    }
}

fn cancel(id: &str, instrument: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 0,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from(instrument),
        side,
    }
}

#[test]
fn startup_cancels_resting_orders_and_refuses_foreign_market_orders() {
    let fake = FakeBinance::start(Category::Spot);
    fake.state.lock().unwrap().open_orders.push(FakeOrder {
        order_id: 42,
        client_order_id: "old_1".into(),
        symbol: "BTCUSDT".into(),
        side: "BUY".into(),
        price: "50000.00".into(),
        qty: "0.001".into(),
        executed_qty: "0".into(),
        status: "NEW".into(),
        post_only: false,
    });
    let (venue, def) =
        spawn_live_venue_with(fake.config(Category::Spot), RecoveryLimits::default()).unwrap();
    assert_eq!(def.instrument, "BINANCE.BTCUSDT");
    assert_eq!(fake.state.lock().unwrap().cancel_all_calls, 1);
    assert!(fake.state.lock().unwrap().open_orders.is_empty());
    drop(venue);

    // An open order in another symbol must refuse startup.
    fake.state.lock().unwrap().open_orders.push(FakeOrder {
        order_id: 99,
        client_order_id: "other_1".into(),
        symbol: "ETHUSDT".into(),
        side: "BUY".into(),
        price: "3000.00".into(),
        qty: "0.1".into(),
        executed_qty: "0".into(),
        status: "NEW".into(),
        post_only: false,
    });
    let err = spawn_live_venue_with(fake.config(Category::Spot), RecoveryLimits::default())
        .err()
        .expect("should refuse foreign open order");
    assert!(err.message().contains("ETHUSDT"), "{}", err.message());
}

#[test]
fn perp_startup_refuses_hedge_mode_and_sets_leverage() {
    let fake = FakeBinance::start(Category::Perp);
    fake.state.lock().unwrap().dual_side_position = true;
    let err = spawn_live_venue_with(fake.config(Category::Perp), RecoveryLimits::default())
        .err()
        .expect("should refuse hedge mode");
    assert!(err.message().contains("Hedge mode"), "{}", err.message());

    fake.state.lock().unwrap().dual_side_position = false;
    let (venue, def) =
        spawn_live_venue_with(fake.config(Category::Perp), RecoveryLimits::default()).unwrap();
    assert_eq!(def.instrument, "BINANCE.BTCUSDTP");
    assert_eq!(
        fake.state.lock().unwrap().leverage_set,
        Some(("BTCUSDT".into(), 5))
    );
    drop(venue);
}

#[test]
fn spot_submit_fill_modify_and_cancel_all() {
    let fake = FakeBinance::start(Category::Spot);
    let (mut venue, _) =
        spawn_live_venue_with(fake.config(Category::Spot), RecoveryLimits::default()).unwrap();

    // Local validation rejections
    venue
        .submit(submit(
            "bad_price",
            "BINANCE.BTCUSDT",
            Side::Buy,
            80000.005,
            0.001,
            false,
        ))
        .unwrap();
    venue
        .submit(submit(
            "bad_notional",
            "BINANCE.BTCUSDT",
            Side::Buy,
            100.0,
            0.01,
            false,
        ))
        .unwrap();
    let local_rejects = wait_for_events(&mut venue, 2);
    assert!(matches!(
        &local_rejects[0],
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    assert!(matches!(
        &local_rejects[1],
        OrderEvent::Rejected {
            reason: RejectReason::BelowMinimumValue(_),
            ..
        }
    ));

    // Submit & accept
    venue
        .submit(submit(
            "ord_1",
            "BINANCE.BTCUSDT",
            Side::Buy,
            80000.0,
            0.002,
            true,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    let cloid = fake.state.lock().unwrap().open_orders[0]
        .client_order_id
        .clone();
    assert!(
        matches!(&evs[0], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "ord_1")
    );

    // Partial fill with base-denominated fee (converted to quote)
    fake.state.lock().unwrap().open_orders[0].executed_qty = "0.001".into();
    fake.push_event(json!({
        "e": "executionReport",
        "E": 1700000001000u64,
        "s": "BTCUSDT",
        "c": cloid,
        "i": 1000,
        "x": "TRADE",
        "X": "PARTIALLY_FILLED",
        "l": "0.00100000",
        "L": "80000.00",
        "z": "0.00100000",
        "n": "0.00000100",
        "N": "BTC",
        "m": true,
        "t": 7001,
        "T": 1700000001000u64
    }));
    let fills = wait_for_events(&mut venue, 1);
    match &fills[0] {
        OrderEvent::Filled {
            quantity,
            price,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert!((*quantity - 0.001).abs() < 1e-12);
            assert!((*price - 80000.0).abs() < 1e-9);
            assert!((*fee_quote - 0.08).abs() < 1e-9);
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!(!left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // Native modify (order.cancelReplace) succeeds
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("ord_1", "BINANCE.BTCUSDT", Side::Buy),
            submit: submit("ord_2", "BINANCE.BTCUSDT", Side::Buy, 80001.0, 0.002, true),
        })
        .unwrap();
    let mod_evs = wait_for_events(&mut venue, 2);
    assert!(
        matches!(&mod_evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "ord_1")
    );
    assert!(
        matches!(&mod_evs[1], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "ord_2")
    );

    // Modify where LIMIT_MAKER would cross: parent cancelled, child rejected with PostOnlyWouldCross
    fake.state.lock().unwrap().next_cancel_replace_partial_fail =
        Some((-2010, "Order would immediately match and take.".to_owned()));
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("ord_2", "BINANCE.BTCUSDT", Side::Buy),
            submit: submit("ord_3", "BINANCE.BTCUSDT", Side::Buy, 80010.0, 0.002, true),
        })
        .unwrap();
    let cross_evs = wait_for_events(&mut venue, 2);
    assert!(
        matches!(&cross_evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "ord_2")
    );
    assert!(matches!(
        &cross_evs[1],
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        } if internal_order_id.as_str() == "ord_3"
    ));

    // Place another order and cancel-all
    venue
        .submit(submit(
            "ord_4",
            "BINANCE.BTCUSDT",
            Side::Sell,
            81000.0,
            0.002,
            false,
        ))
        .unwrap();
    let _ = wait_for_events(&mut venue, 1);
    venue
        .cancel_all(vec![cancel("ord_4", "BINANCE.BTCUSDT", Side::Sell)])
        .unwrap();
    let cxl_evs = wait_for_events(&mut venue, 1);
    assert!(
        matches!(&cxl_evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "ord_4")
    );
}

#[test]
fn perp_modify_gtx_crossing_and_liquidation_fatal() {
    let fake = FakeBinance::start(Category::Perp);
    let (mut venue, _) =
        spawn_live_venue_with(fake.config(Category::Perp), RecoveryLimits::default()).unwrap();

    venue
        .submit(submit(
            "p1",
            "BINANCE.BTCUSDTP",
            Side::Buy,
            80000.0,
            0.01,
            true,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    assert!(matches!(&evs[0], OrderEvent::Accepted { .. }));

    // In-place modify succeeds and transfers cloid/orderId to p2
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("p1", "BINANCE.BTCUSDTP", Side::Buy),
            submit: submit("p2", "BINANCE.BTCUSDTP", Side::Buy, 80001.0, 0.01, true),
        })
        .unwrap();
    let mod_evs = wait_for_events(&mut venue, 2);
    assert!(
        matches!(&mod_evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p1")
    );
    assert!(
        matches!(&mod_evs[1], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "p2")
    );

    // GTX crossing on modify cancels p2 and rejects p3
    fake.state.lock().unwrap().next_modify_error = Some((
        -5022,
        "Due to the order could not be executed as maker, the Post Only order will be rejected."
            .to_owned(),
    ));
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("p2", "BINANCE.BTCUSDTP", Side::Buy),
            submit: submit("p3", "BINANCE.BTCUSDTP", Side::Buy, 80050.0, 0.01, true),
        })
        .unwrap();
    let cross_evs = wait_for_events(&mut venue, 2);
    assert!(
        matches!(&cross_evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p2")
    );
    assert!(matches!(
        &cross_evs[1],
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        } if internal_order_id.as_str() == "p3"
    ));

    // Liquidation event triggers fatal health error
    fake.push_event(json!({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1700000005000u64,
        "o": {
            "s": "BTCUSDT",
            "c": "autoclose-12345",
            "i": 99999,
            "x": "CALCULATED",
            "X": "FILLED",
            "l": "0.01",
            "L": "75000.0",
            "z": "0.01",
            "n": "0",
            "N": "USDT",
            "m": false,
            "t": 9001,
            "T": 1700000005000u64
        }
    }));
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut err = None;
    while Instant::now() < deadline {
        if let Err(e) = venue.check_health() {
            err = Some(e);
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let err = err.expect("liquidation should be fatal");
    assert!(err.message().contains("liquidation"), "{}", err.message());
}

#[test]
fn reconnect_recovery_settles_fills_and_confirms_position() {
    let fake = FakeBinance::start(Category::Perp);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(20),
    };
    let (mut venue, _) = spawn_live_venue_with(fake.config(Category::Perp), limits).unwrap();

    venue
        .submit(submit(
            "r1",
            "BINANCE.BTCUSDTP",
            Side::Buy,
            80000.0,
            0.01,
            false,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    assert!(matches!(&evs[0], OrderEvent::Accepted { .. }));

    // Simulate fill occurring while disconnected
    {
        let mut s = fake.state.lock().unwrap();
        let o = s.open_orders.remove(0);
        let mut filled = o.clone();
        filled.status = "FILLED".into();
        filled.executed_qty = "0.010".into();
        s.all_orders.insert(o.client_order_id.clone(), filled);
        s.perp_position = "0.010".into();
        s.trades.push(json!({
            "id": 8801,
            "orderId": o.order_id,
            "price": "80000.0",
            "qty": "0.010",
            "commission": "0.16",
            "commissionAsset": "USDT",
            "maker": true,
            "time": 1700000009000u64
        }));
    }
    fake.drop_ws_api();

    let recovered_fills = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &recovered_fills[0],
        OrderEvent::Filled {
            internal_order_id,
            left_book: true,
            ..
        } if internal_order_id.as_str() == "r1"
    ));
    assert!(venue.check_health().is_ok());

    // Can still trade after recovery. The fill is reported before recovery has
    // checked the position, and submits are refused until it has.
    let deadline = Instant::now() + Duration::from_secs(5);
    for attempt in 2.. {
        let id = format!("r{attempt}");
        venue
            .submit(submit(
                &id,
                "BINANCE.BTCUSDTP",
                Side::Sell,
                81000.0,
                0.01,
                false,
            ))
            .unwrap();
        let events = wait_for_events(&mut venue, 1);
        match events.as_slice() {
            [
                OrderEvent::Accepted {
                    internal_order_id, ..
                },
            ] => {
                assert_eq!(internal_order_id.as_str(), id);
                break;
            }
            [
                OrderEvent::Rejected {
                    reason: RejectReason::Reconnecting(_),
                    ..
                },
            ] if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            _ => panic!("{events:?}"),
        }
    }
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let fake = FakeBinance::start(Category::Spot);
    let (mut venue, _) =
        spawn_live_venue_with(fake.config(Category::Spot), RecoveryLimits::default()).unwrap();

    // 1. Locally rejected submit (not sent)
    venue
        .send_batch(&[OrderRequest::Submit(submit(
            "t_local_reject",
            "BINANCE.BTCUSDT",
            Side::Buy,
            80000.005,
            0.001,
            false,
        ))])
        .unwrap();
    // 2. Sent submit
    venue
        .send_batch(&[OrderRequest::Submit(submit(
            "t_sent",
            "BINANCE.BTCUSDT",
            Side::Buy,
            80000.0,
            0.001,
            false,
        ))])
        .unwrap();
    let _ = wait_for_events(&mut venue, 2);

    // 3. Sent cancel
    venue
        .send_batch(&[OrderRequest::Cancel(cancel(
            "t_sent",
            "BINANCE.BTCUSDT",
            Side::Buy,
        ))])
        .unwrap();
    let _ = wait_for_events(&mut venue, 1);

    // 4. Cancel of unknown order (not sent)
    venue
        .send_batch(&[OrderRequest::Cancel(cancel(
            "t_unknown_cxl",
            "BINANCE.BTCUSDT",
            Side::Buy,
        ))])
        .unwrap();
    let _ = wait_for_events(&mut venue, 1);

    crate::worker::assert_timings(
        &mut venue,
        [
            ("t_local_reject", false),
            ("t_sent", true),
            ("t_sent", true),
            ("t_unknown_cxl", false),
        ],
    );
    assert_eq!(venue.name(), "Binance");
}

/// A WebSocket API send records when its write returned. The REST cancel-all
/// has no such time: its client returns only with the response.
#[test]
fn only_the_websocket_sends_record_send_done_ts() {
    let fake = FakeBinance::start(Category::Perp);
    let (mut venue, _) =
        spawn_live_venue_with(fake.config(Category::Perp), RecoveryLimits::default()).unwrap();
    venue
        .submit(submit(
            "timed",
            "BINANCE.BTCUSDTP",
            Side::Buy,
            80000.0,
            0.01,
            true,
        ))
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Measured,
    );
    venue
        .cancel_all(vec![cancel("timed", "BINANCE.BTCUSDTP", Side::Buy)])
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Unmeasured,
    );
}

#[test]
fn perp_modify_sends_total_orig_qty_and_handles_racing_pre_modify_fills() {
    use super::orders::classify_reject;

    let (mut orders, cloid) = accepted_perp_order(0.010, true, 42, 500);

    // 2. Partial fill of 0.003 arrives on p1 before modify.
    let _ = orders
        .on_perp_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "o": {
                    "s": "BTCUSDT", "c": cloid, "i": 500, "x": "TRADE", "X": "PARTIALLY_FILLED",
                    "l": "0.003", "L": "80000.0", "z": "0.003", "n": "0.048", "N": "USDT",
                    "m": true, "t": 101, "T": 1_700_000_000_010u64
                }
            }),
            3_000,
        )
        .unwrap();

    // 3. Replace p1 -> p2 with requested remaining quantity 0.005.
    //    USD-M `order.modify` must send total origQty = 0.003 + 0.005 = 0.008.
    let mod_req = orders
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: cancel("p1", "BINANCE.BTCUSDTP", Side::Buy),
                submit: submit("p2", "BINANCE.BTCUSDTP", Side::Buy, 80001.0, 0.005, true),
            },
            4_000,
            1_700_000_000_020,
        )
        .unwrap();
    let mod_json: Value = serde_json::from_str(&mod_req.payload).unwrap();
    assert_eq!(mod_json["method"], "order.modify");
    assert_eq!(mod_json["params"]["quantity"], "0.008");

    // 4. A racing pre-modify fill of 0.002 arrives on p1 BEFORE the WS modify reply.
    let _ = orders
        .on_perp_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "o": {
                    "s": "BTCUSDT", "c": cloid, "i": 500, "x": "TRADE", "X": "PARTIALLY_FILLED",
                    "l": "0.002", "L": "80000.0", "z": "0.005", "n": "0.032", "N": "USDT",
                    "m": true, "t": 102, "T": 1_700_000_000_025u64
                }
            }),
            5_000,
        )
        .unwrap();

    // 5. Modify reply arrives reporting origQty=0.008, executedQty=0.006 (a 3rd
    //    fill of 0.001 already executed on the exchange but is delayed on fstream).
    let mod_evs = orders
        .on_ws_reply(
            &json!({
                "id": mod_json["id"],
                "status": 200,
                "result": {
                    "orderId": 500,
                    "origQty": "0.008",
                    "executedQty": "0.006",
                    "status": "PARTIALLY_FILLED",
                    "updateTime": 1_700_000_000_030u64
                }
            }),
            6_000,
        )
        .unwrap();
    assert!(matches!(
        &mod_evs[0].event,
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p1"
    ));
    assert!(matches!(
        &mod_evs[1].event,
        OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "p2"
    ));

    // 6. Cancel p2: cancel reply reports executedQty=0.006 while cum_filled is
    //    still 0.005, so CancelAccepted must wait for the delayed 0.001 fill.
    let cxl_req = orders
        .prepare_cancel(
            &cancel("p2", "BINANCE.BTCUSDTP", Side::Buy),
            7_000,
            1_700_000_000_040,
        )
        .unwrap();
    let cxl_json: Value = serde_json::from_str(&cxl_req.payload).unwrap();
    let cxl_evs = orders
        .on_ws_reply(
            &json!({
                "id": cxl_json["id"],
                "status": 200,
                "result": {
                    "orderId": 500,
                    "executedQty": "0.006",
                    "updateTime": 1_700_000_000_045u64
                }
            }),
            8_000,
        )
        .unwrap();
    assert!(
        cxl_evs.is_empty(),
        "CancelAccepted should wait for delayed fill"
    );

    // 7. Delayed 0.001 fill arrives on fstream: routes to p2, brings cum_filled
    //    to 0.006, emits Filled AND flushes CancelAccepted on p2 without stalling.
    let fill_evs = orders
        .on_perp_stream_event(
            &json!({
                "e": "ORDER_TRADE_UPDATE",
                "o": {
                    "s": "BTCUSDT", "c": cloid, "i": 500, "x": "TRADE", "X": "PARTIALLY_FILLED",
                    "l": "0.001", "L": "80000.0", "z": "0.006", "n": "0.016", "N": "USDT",
                    "m": true, "t": 103, "T": 1_700_000_000_028u64
                }
            }),
            9_000,
        )
        .unwrap();
    assert_eq!(fill_evs.len(), 2);
    assert!(matches!(
        &fill_evs[0].event,
        OrderEvent::Filled { internal_order_id, .. } if internal_order_id.as_str() == "p2"
    ));
    assert!(matches!(
        &fill_evs[1].event,
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p2"
    ));
    assert!(!orders.has_open_orders());
    assert_eq!(orders.last_trade_id(), Some(103));

    // Also verify extra USD-M reject code mappings.
    assert!(matches!(
        classify_reject(-4013, "min price", false),
        RejectReason::InvalidPrice(_)
    ));
    assert!(matches!(
        classify_reject(-4004, "min qty", false),
        RejectReason::InvalidSize(_)
    ));
    assert!(matches!(
        classify_reject(-4023, "max qty", false),
        RejectReason::InvalidSize(_)
    ));
    assert!(matches!(
        classify_reject(-1111, "precision", false),
        RejectReason::InvalidSize(_)
    ));
}

#[test]
fn perp_in_flight_modify_during_recovery_queries_parent_only_and_rejects_child() {
    use super::orders::RestOrderStatus;

    let (mut orders, _) = accepted_perp_order(0.010, true, 77, 600);

    // Send modify p1 -> p2, then disconnect before reply arrives.
    let _ = orders
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: cancel("p1", "BINANCE.BTCUSDTP", Side::Buy),
                submit: submit("p2", "BINANCE.BTCUSDTP", Side::Buy, 80001.0, 0.010, true),
            },
            3_000,
            1_700_000_000_010,
        )
        .unwrap();

    let open = orders.open_order_client_ids();
    assert_eq!(
        open.len(),
        1,
        "shadowed unaccepted child must not be queried"
    );
    assert_eq!(open[0].0.as_str(), "p1");

    let settled = orders.settle_order(
        &InternalOrderId::from("p1"),
        &RestOrderStatus {
            price: None,
            executed: 0,
            order_id: 600,
            status: "CANCELED".into(),
            update_time_ms: Some(1_700_000_000_020),
            orig_qty: Some("0.010".into()),
        },
        4_000,
    );
    assert_eq!(settled.len(), 2);
    assert!(matches!(
        &settled[0].event,
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p1"
    ));
    assert!(matches!(
        &settled[1].event,
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::NotSent(_),
            ..
        } if internal_order_id.as_str() == "p2"
    ));
    assert!(!orders.has_open_orders());
}

#[test]
fn bnb_commission_falls_back_to_default_fee_schedule_and_spot_uid_is_fetched() {
    use super::orders::BinanceOrders;
    use super::signing::BinanceSigner;
    use super::units::OrderUnits;
    use super::{MarketDefinition, fetch_spot_account_uid};

    let def = MarketDefinition {
        schema_version: 2,
        instrument: "BINANCE.BTCUSDT".into(),
        category: Category::Spot,
        symbol: "BTCUSDT".into(),
        base: "BTC".into(),
        quote: "USDT".into(),
        tick_size: "0.01".into(),
        step_size: "0.00001".into(),
        min_qty: Some("0.00001".into()),
        min_notional: Some("5".into()),
    };
    let units = OrderUnits::from_definition(&def).unwrap();
    let signer = BinanceSigner::new("k".into(), "s".into()).unwrap();
    let mut orders = BinanceOrders::new(
        InstrumentId::from("BINANCE.BTCUSDT"),
        Category::Spot,
        "BTCUSDT".into(),
        "BTC".into(),
        "USDT".into(),
        units,
        signer,
        88,
    );
    // Spot BTCUSDT default fee is 10 bps: 80_000 * 0.01 * 10 / 10_000 = 0.80 USDT.
    let fee = orders.fee_in_quote(0.001, Some("BNB"), 80_000.0, 0.01, true);
    assert!(
        (fee - 0.80).abs() < 1e-9,
        "expected 0.80 fallback fee, got {fee}"
    );

    let fake = FakeBinance::start(Category::Spot);
    let uid = fetch_spot_account_uid(&fake.rest_url, "test_key", "test_secret").unwrap();
    assert_eq!(uid, Some(424242));
}

fn resting_order(fake: &FakeBinance) -> (String, u64) {
    let guard = fake.state.lock().unwrap();
    let order = guard.open_orders.last().expect("an order rests");
    (order.client_order_id.clone(), order.order_id)
}

/// Binance answers a `GTX` modify whose new price would cross with success
/// and `status: CANCELED` (measured on USD-M testnet), not `-5022`: the
/// parent is cancelled and the child is refused as post-only, as simulation
/// has it.
#[test]
fn perp_modify_that_would_cross_comes_back_cancelled() {
    let fake = FakeBinance::start(Category::Perp);
    let (mut venue, _) =
        spawn_live_venue_with(fake.config(Category::Perp), RecoveryLimits::default()).unwrap();
    venue
        .submit(submit(
            "p1",
            "BINANCE.BTCUSDTP",
            Side::Buy,
            80000.0,
            0.01,
            true,
        ))
        .unwrap();
    assert!(matches!(
        &wait_for_events(&mut venue, 1)[0],
        OrderEvent::Accepted { .. }
    ));
    let (cloid, oid) = resting_order(&fake);

    fake.state.lock().unwrap().next_modify_cancels = true;
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("p1", "BINANCE.BTCUSDTP", Side::Buy),
            submit: submit("p2", "BINANCE.BTCUSDTP", Side::Buy, 80100.0, 0.01, true),
        })
        .unwrap();
    let events = wait_for_events(&mut venue, 2);
    assert!(
        matches!(&events[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p1"),
        "{events:?}"
    );
    assert!(
        matches!(
            &events[1],
            OrderEvent::Rejected { internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), .. }
                if internal_order_id.as_str() == "p2"
        ),
        "{events:?}"
    );

    // The stream's report of the cancel changes nothing more.
    fake.push_event(json!({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1700000000600u64,
        "o": {
            "s": "BTCUSDT", "c": cloid, "i": oid, "x": "CANCELED", "X": "CANCELED",
            "l": "0", "L": "0", "z": "0", "n": "0", "N": "USDT", "m": false, "t": 0,
            "T": 1700000000600u64
        }
    }));
    let late = wait_for_events_within(&mut venue, 1, Duration::from_millis(150));
    assert!(late.is_empty(), "{late:?}");
    venue.check_health().unwrap();
}

/// `-5027` ("No need to modify the order") means the requested order already
/// rests, so the child takes it over as from a successful modify.
#[test]
fn perp_modify_with_nothing_to_change_hands_the_order_to_the_child() {
    let fake = FakeBinance::start(Category::Perp);
    let (mut venue, _) =
        spawn_live_venue_with(fake.config(Category::Perp), RecoveryLimits::default()).unwrap();
    venue
        .submit(submit(
            "p1",
            "BINANCE.BTCUSDTP",
            Side::Buy,
            80000.0,
            0.01,
            true,
        ))
        .unwrap();
    assert!(matches!(
        &wait_for_events(&mut venue, 1)[0],
        OrderEvent::Accepted { .. }
    ));

    fake.state.lock().unwrap().next_modify_error =
        Some((-5027, "No need to modify the order.".to_owned()));
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("p1", "BINANCE.BTCUSDTP", Side::Buy),
            submit: submit("p2", "BINANCE.BTCUSDTP", Side::Buy, 80000.0, 0.01, true),
        })
        .unwrap();
    let events = wait_for_events(&mut venue, 2);
    assert!(
        matches!(&events[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p1"),
        "{events:?}"
    );
    assert!(
        matches!(&events[1], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "p2"),
        "{events:?}"
    );

    venue
        .cancel(cancel("p2", "BINANCE.BTCUSDTP", Side::Buy))
        .unwrap();
    let events = wait_for_events(&mut venue, 1);
    assert!(
        matches!(&events[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "p2"),
        "{events:?}"
    );
}

/// A fill Binance sends on the old connection while a planned rotation opens
/// the new one is applied, not dropped with the old socket.
#[test]
fn rotation_applies_a_fill_sent_on_the_old_connection() {
    for category in [Category::Perp, Category::Spot] {
        let fake = FakeBinance::start(category);
        let instrument = match category {
            Category::Perp => "BINANCE.BTCUSDTP",
            Category::Spot => "BINANCE.BTCUSDT",
        };
        let (mut venue, _) = spawn_live_venue_rotating(
            fake.config(category),
            RecoveryLimits::default(),
            Duration::from_millis(500),
        )
        .unwrap();
        venue
            .submit(submit("r1", instrument, Side::Buy, 80000.0, 0.01, true))
            .unwrap();
        assert!(matches!(
            &wait_for_events(&mut venue, 1)[0],
            OrderEvent::Accepted { .. }
        ));
        let (cloid, oid) = resting_order(&fake);

        let fill = match category {
            Category::Perp => json!({
                "e": "ORDER_TRADE_UPDATE",
                "E": 1700000001000u64,
                "o": {
                    "s": "BTCUSDT", "c": cloid, "i": oid, "x": "TRADE", "X": "PARTIALLY_FILLED",
                    "l": "0.004", "L": "80000.0", "z": "0.004", "n": "0.0128", "N": "USDT",
                    "m": true, "t": 8101, "T": 1700000001000u64
                }
            }),
            Category::Spot => json!({
                "e": "executionReport", "E": 1700000001000u64, "s": "BTCUSDT", "c": cloid,
                "i": oid, "x": "TRADE", "X": "PARTIALLY_FILLED", "l": "0.00400000",
                "L": "80000.00", "z": "0.00400000", "n": "0.032", "N": "USDT", "m": true,
                "t": 8101, "T": 1700000001000u64
            }),
        };
        fake.state.lock().unwrap().event_on_old_at_reconnect = Some(fill);

        let events = wait_for_events(&mut venue, 1);
        assert!(
            matches!(
                &events[..],
                [OrderEvent::Filled { internal_order_id, quantity, .. }]
                    if internal_order_id.as_str() == "r1" && (*quantity - 0.004).abs() < 1e-12
            ),
            "{category:?}: {events:?}"
        );
        assert!(
            fake.state
                .lock()
                .unwrap()
                .event_on_old_at_reconnect
                .is_none()
        );
        venue.check_health().unwrap();

        // The new connection carries requests.
        venue
            .submit(submit("r2", instrument, Side::Buy, 79000.0, 0.01, true))
            .unwrap();
        let events = wait_for_events(&mut venue, 1);
        assert!(
            matches!(&events[..], [OrderEvent::Accepted { internal_order_id, .. }] if internal_order_id.as_str() == "r2"),
            "{category:?}: {events:?}"
        );
    }
}

fn empty_perp_orders(run_id_seed: u64) -> super::orders::BinanceOrders {
    use super::MarketDefinition;
    use super::orders::BinanceOrders;
    use super::signing::BinanceSigner;
    use super::units::OrderUnits;

    let def = MarketDefinition {
        schema_version: 2,
        instrument: "BINANCE.BTCUSDTP".into(),
        category: Category::Perp,
        symbol: "BTCUSDT".into(),
        base: "BTC".into(),
        quote: "USDT".into(),
        tick_size: "0.10".into(),
        step_size: "0.001".into(),
        min_qty: Some("0.001".into()),
        min_notional: Some("100".into()),
    };
    BinanceOrders::new(
        InstrumentId::from("BINANCE.BTCUSDTP"),
        Category::Perp,
        "BTCUSDT".into(),
        "BTC".into(),
        "USDT".into(),
        OrderUnits::from_definition(&def).unwrap(),
        BinanceSigner::new("k".into(), "s".into()).unwrap(),
        run_id_seed,
    )
}

fn perp_orders_with_submit_in_flight(
    qty: f64,
    post_only: bool,
    run_id_seed: u64,
) -> (super::orders::BinanceOrders, Value) {
    let mut orders = empty_perp_orders(run_id_seed);
    let place = orders
        .prepare_submit(
            &submit("p1", "BINANCE.BTCUSDTP", Side::Buy, 80000.0, qty, post_only),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let place: Value = serde_json::from_str(&place.payload).unwrap();
    (orders, place)
}

#[test]
fn perp_cancel_all_retries_a_placement_acknowledged_after_rest_success() {
    let (mut orders, place) = perp_orders_with_submit_in_flight(0.010, false, 42);
    let super::orders::CancelAllAction::Rest { internal_order_ids } = orders.prepare_cancel_all(
        &[cancel("p1", "BINANCE.BTCUSDTP", Side::Buy)],
        1_700_000_000_001,
    ) else {
        panic!("expected USD-M REST cancel-all");
    };
    assert!(
        orders
            .on_rest_cancel_all_result(&internal_order_ids, Ok(()), 2_000)
            .is_empty()
    );
    assert!(orders.drain_deferred_cancels(1_700_000_000_002).is_empty());

    orders
        .on_ws_reply(
            &json!({"id": place["id"], "status": 200, "result": {"orderId": 500}}),
            3_000,
        )
        .unwrap();
    let retries = orders.drain_deferred_cancels(1_700_000_000_003);
    assert_eq!(retries.len(), 1);
    let retry: Value = serde_json::from_str(&retries[0].payload).unwrap();
    assert_eq!(retry["method"], "order.cancel");
    assert_eq!(
        retry["params"]["origClientOrderId"],
        place["params"]["newClientOrderId"]
    );
    assert!(orders.drain_deferred_cancels(1_700_000_000_004).is_empty());

    // The REST request may have canceled the order before the follow-up.
    // Its user stream report can arrive after the follow-up reply.
    let missing = json!({
        "id": retry["id"], "status": 400,
        "error": {"code": -2011, "msg": "Unknown order"}
    });
    assert!(orders.on_ws_reply(&missing, 4_000).unwrap().is_empty());
    let cloid = place["params"]["newClientOrderId"].as_str().unwrap();
    let update = perp_update(cloid, "CANCELED", "CANCELED", "0", "0", "0.010", 0);
    let events = orders.on_perp_stream_event(&update, 5_000).unwrap();
    assert_eq!(summary(&events), ["CancelAccepted p1"]);
}

/// USD-M sends fills on another socket, so the refusal can come first. The
/// order must wait for its fill: three `OrderNotLive` stop the strategy.
#[test]
fn a_cancel_refused_after_a_fill_waits_for_the_fill() {
    let missing = |request: &str| {
        let request: Value = serde_json::from_str(request).unwrap();
        json!({
            "id": request["id"], "status": 400,
            "error": {"code": -2011, "msg": "Unknown order sent."}
        })
    };
    let request = cancel("p1", "BINANCE.BTCUSDTP", Side::Buy);

    let (mut orders, place) = perp_orders_with_submit_in_flight(0.010, true, 42);
    let accepted = json!({"id": place["id"], "status": 200, "result": {"orderId": 500}});
    orders.on_ws_reply(&accepted, 2_000).unwrap();
    let sent = orders
        .prepare_cancel(&request, 3_000, 1_700_000_000_010)
        .unwrap();
    let events = orders.on_ws_reply(&missing(&sent.payload), 4_000).unwrap();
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

    // A cancel sent before the acknowledgement can reach the venue before the
    // order does. The order is live, so the strategy must be able to retry.
    let (mut orders, place) = perp_orders_with_submit_in_flight(0.010, true, 42);
    let sent = orders
        .prepare_cancel(&request, 1_500, 1_700_000_000_010)
        .unwrap();
    let accepted = json!({"id": place["id"], "status": 200, "result": {"orderId": 500}});
    orders.on_ws_reply(&accepted, 2_000).unwrap();
    let events = orders.on_ws_reply(&missing(&sent.payload), 4_000).unwrap();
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
}

/// `-2011` covers every refused cancel. Unless it says the order is unknown,
/// the order may still rest, so the strategy must be able to cancel it again.
#[test]
fn a_cancel_refused_for_another_reason_can_be_retried() {
    let request = cancel("p1", "BINANCE.BTCUSDTP", Side::Buy);
    let (mut orders, place) = perp_orders_with_submit_in_flight(0.010, true, 42);
    let accepted = json!({"id": place["id"], "status": 200, "result": {"orderId": 500}});
    orders.on_ws_reply(&accepted, 2_000).unwrap();
    let sent = orders
        .prepare_cancel(&request, 3_000, 1_700_000_000_010)
        .unwrap();
    let sent: Value = serde_json::from_str(&sent.payload).unwrap();
    let refused = json!({
        "id": sent["id"], "status": 400,
        "error": {"code": -2011, "msg": "Market is closed."}
    });
    let events = orders.on_ws_reply(&refused, 4_000).unwrap();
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
    assert!(
        orders
            .prepare_cancel(&request, 5_000, 1_700_000_000_020)
            .is_ok()
    );
}

#[test]
fn perp_cancel_all_retries_on_stream_new_before_the_placement_reply() {
    let (mut orders, place) = perp_orders_with_submit_in_flight(0.010, false, 42);
    let super::orders::CancelAllAction::Rest { internal_order_ids } = orders.prepare_cancel_all(
        &[cancel("p1", "BINANCE.BTCUSDTP", Side::Buy)],
        1_700_000_000_001,
    ) else {
        panic!("expected USD-M REST cancel-all");
    };
    assert!(
        orders
            .on_rest_cancel_all_result(&internal_order_ids, Ok(()), 2_000)
            .is_empty()
    );
    let cloid = place["params"]["newClientOrderId"].as_str().unwrap();
    let update = perp_update(cloid, "NEW", "NEW", "0", "0", "0.010", 0);
    let events = orders.on_perp_stream_event(&update, 3_000).unwrap();
    assert_eq!(summary(&events), ["Accepted p1"]);
    assert_eq!(orders.drain_deferred_cancels(1_700_000_000_003).len(), 1);
    orders
        .on_ws_reply(
            &json!({"id": place["id"], "status": 200, "result": {"orderId": 500}}),
            4_000,
        )
        .unwrap();
    assert!(orders.drain_deferred_cancels(1_700_000_000_004).is_empty());
}

#[test]
fn spot_cancel_all_and_failed_modify_settle_the_parent_once() {
    for (rollback_first, late_fill) in [(false, false), (true, false), (false, true)] {
        let mut orders = spot_orders_machine();
        let instrument = "BINANCE.BTCUSDT";
        let place = orders
            .prepare_submit(
                &submit("parent", instrument, Side::Buy, 80000.0, 0.01, false),
                1000,
                1_700_000_000_000,
            )
            .unwrap();
        let place: Value = serde_json::from_str(&place.payload).unwrap();
        orders
            .on_ws_reply(
                &json!({
                    "id": place["id"], "status": 200, "result": {"orderId": 500}
                }),
                2000,
            )
            .unwrap();
        let modify = orders
            .prepare_replace(
                &ReplaceOrderRequest {
                    cancel: cancel("parent", instrument, Side::Buy),
                    submit: submit("child", instrument, Side::Buy, 80010.0, 0.01, false),
                },
                3000,
                1_700_000_000_003,
            )
            .unwrap();
        let modify: Value = serde_json::from_str(&modify.payload).unwrap();
        let rollback = json!({
            "id": modify["id"], "status": 400, "error": {"code": -1013, "msg": "PRICE_FILTER"}
        });
        if rollback_first {
            orders.on_ws_reply(&rollback, 4000).unwrap();
        }
        let super::orders::CancelAllAction::Ws(batch) =
            orders.prepare_cancel_all(&[cancel("child", instrument, Side::Buy)], 1_700_000_000_005)
        else {
            panic!("expected Spot cancel-all");
        };
        if !rollback_first && !late_fill {
            orders.on_ws_reply(&rollback, 6000).unwrap();
        }
        let batch: Value = serde_json::from_str(&batch.payload).unwrap();
        let closed = orders
            .on_ws_reply(
                &json!({
                    "id": batch["id"], "status": 200,
                    "result": [{
                        "origClientOrderId": place["params"]["newClientOrderId"],
                        "executedQty": if late_fill { "0.003" } else { "0" }
                    }]
                }),
                7000,
            )
            .unwrap();
        if !late_fill {
            assert_eq!(summary(&closed), ["Expired parent"]);
            continue;
        }
        assert!(closed.is_empty());
        let rejected = orders.on_ws_reply(&rollback, 8000).unwrap();
        assert!(matches!(rejected.as_slice(), [event] if matches!(
            &event.event, OrderEvent::Rejected { internal_order_id, .. }
                if internal_order_id.as_str() == "child"
        )));
        let filled = orders.on_spot_stream_event(&json!({
            "e": "executionReport", "s": "BTCUSDT", "c": place["params"]["newClientOrderId"],
            "i": 500, "x": "TRADE", "X": "PARTIALLY_FILLED", "l": "0.003", "L": "80000.0",
            "z": "0.003", "n": "0", "N": "USDT", "m": true, "t": 101, "T": 1_700_000_000_010u64
        }), 9000).unwrap();
        assert_eq!(
            summary(&filled),
            [
                "Filled parent 0.003 left_book=false",
                "CancelAccepted parent"
            ]
        );
    }
}

#[test]
fn spot_cancel_all_retries_only_missed_placements() {
    for (status, included, ack_first) in
        [(400, false, false), (200, false, true), (200, true, true)]
    {
        let mut orders = spot_orders_machine();
        let place = orders
            .prepare_submit(
                &submit("s1", "BINANCE.BTCUSDT", Side::Buy, 80000.0, 0.01, false),
                1_000,
                1_700_000_000_000,
            )
            .unwrap();
        let place: Value = serde_json::from_str(&place.payload).unwrap();
        let super::orders::CancelAllAction::Ws(batch) = orders.prepare_cancel_all(
            &[cancel("s1", "BINANCE.BTCUSDT", Side::Buy)],
            1_700_000_000_001,
        ) else {
            panic!("expected Spot WebSocket cancel-all");
        };
        let batch: Value = serde_json::from_str(&batch.payload).unwrap();
        let ack = json!({"id": place["id"], "status": 200, "result": {"orderId": 500}});
        if ack_first {
            orders.on_ws_reply(&ack, 2_000).unwrap();
            assert!(orders.drain_deferred_cancels(1_700_000_000_002).is_empty());
        }
        let result = if included {
            json!([{"origClientOrderId": place["params"]["newClientOrderId"]}])
        } else {
            json!([])
        };
        let mut reply = json!({"id": batch["id"], "status": status, "result": result});
        if status == 400 {
            reply["error"] = json!({"code": -2011, "msg": "Unknown order"});
        }
        orders.on_ws_reply(&reply, 3_000).unwrap();
        if !ack_first {
            assert!(orders.drain_deferred_cancels(1_700_000_000_003).is_empty());
            orders.on_ws_reply(&ack, 4_000).unwrap();
        }
        let retries = orders.drain_deferred_cancels(1_700_000_000_004);
        assert_eq!(retries.len(), usize::from(!included));
    }
}

fn accepted_perp_order(
    qty: f64,
    post_only: bool,
    run_id_seed: u64,
    order_id: u64,
) -> (super::orders::BinanceOrders, String) {
    let (mut orders, place) = perp_orders_with_submit_in_flight(qty, post_only, run_id_seed);
    let cloid = place["params"]["newClientOrderId"]
        .as_str()
        .unwrap()
        .to_owned();
    let accepted = orders
        .on_ws_reply(
            &json!({"id": place["id"], "status": 200, "result": {"orderId": order_id, "updateTime": 1_700_000_000_001u64}}),
            2_000,
        )
        .unwrap();
    assert_eq!(accepted.len(), 1);
    (orders, cloid)
}

/// USD-M orders for `BTCUSDT` (step 0.001) with one resting order `p1` of
/// `qty`, Binance `orderId` 500, and a modify of it to `p2` for `child_qty`
/// sent but unanswered. Returns the orders, the shared `clientOrderId`, and
/// the modify's request ID.
fn perp_orders_with_modify_in_flight(
    qty: f64,
    child_qty: f64,
) -> (super::orders::BinanceOrders, String, Value) {
    perp_modify_at_price(qty, child_qty, 80010.0)
}

fn perp_modify_at_price(
    qty: f64,
    child_qty: f64,
    price: f64,
) -> (super::orders::BinanceOrders, String, Value) {
    let (mut orders, cloid) = accepted_perp_order(qty, false, 42, 500);
    let modify = orders
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: cancel("p1", "BINANCE.BTCUSDTP", Side::Buy),
                submit: submit("p2", "BINANCE.BTCUSDTP", Side::Buy, price, child_qty, false),
            },
            3_000,
            1_700_000_000_010,
        )
        .unwrap();
    let modify: Value = serde_json::from_str(&modify.payload).unwrap();
    (orders, cloid, modify["id"].clone())
}

fn perp_update(
    cloid: &str,
    x: &str,
    status: &str,
    last: &str,
    cum: &str,
    total: &str,
    trade: i64,
) -> Value {
    json!({
        "e": "ORDER_TRADE_UPDATE",
        "o": {
            "s": "BTCUSDT", "c": cloid, "i": 500, "x": x, "X": status, "q": total,
            "l": last, "L": "80010.0", "z": cum, "n": "0", "N": "USDT", "m": true,
            "t": trade, "T": 1_700_000_000_020u64
        }
    })
}

fn summary(events: &[crate::worker::VenueEvent]) -> Vec<String> {
    events
        .iter()
        .map(|e| match &e.event {
            OrderEvent::Accepted {
                internal_order_id, ..
            } => format!("Accepted {internal_order_id}"),
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            } => {
                format!("CancelAccepted {internal_order_id}")
            }
            OrderEvent::Expired {
                internal_order_id, ..
            } => format!("Expired {internal_order_id}"),
            OrderEvent::Rejected {
                internal_order_id,
                reason,
                ..
            } => {
                format!("Rejected {internal_order_id} {reason:?}")
            }
            OrderEvent::Filled {
                internal_order_id,
                quantity,
                left_book,
                ..
            } => {
                format!("Filled {internal_order_id} {quantity:.3} left_book={left_book}")
            }
            other => format!("{other:?}"),
        })
        .collect()
}

#[test]
fn perp_late_no_op_modify_does_not_reopen_an_order_closed_by_cancel_all() {
    let (mut orders, cloid, modify_id) = perp_modify_at_price(0.010, 0.010, 80000.0);
    let super::orders::CancelAllAction::Rest { internal_order_ids } = orders.prepare_cancel_all(
        &[cancel("p2", "BINANCE.BTCUSDTP", Side::Buy)],
        1_700_000_000_011,
    ) else {
        panic!("expected USD-M REST cancel-all");
    };
    assert!(
        orders
            .on_rest_cancel_all_result(&internal_order_ids, Ok(()), 4000)
            .is_empty()
    );
    let canceled = perp_update(&cloid, "CANCELED", "CANCELED", "0", "0", "0.010", 0);
    let events = orders.on_perp_stream_event(&canceled, 5000).unwrap();
    assert_eq!(summary(&events), ["CancelAccepted p1"]);

    let reply = json!({
        "id": modify_id, "status": 400,
        "error": {"code": -5027, "msg": "No need to modify the order."}
    });
    let events = orders.on_ws_reply(&reply, 6000).unwrap();
    assert_eq!(summary(&events), ["Rejected p2 ReplacedOrderGone"]);
    assert!(orders.drain_deferred_cancels(1_700_000_000_012).is_empty());
    assert!(!orders.has_open_orders());
}

/// The stream's `AMENDMENT` can arrive before the modify's reply. The order is
/// the child's from then on, so a fill that completes the shrunk order ends
/// the child, and the late reply does not accept it again.
#[test]
fn perp_amendment_before_the_modify_reply_hands_the_order_to_the_child() {
    let (mut orders, cloid, modify_id) = perp_orders_with_modify_in_flight(0.010, 0.004);
    let amended = orders
        .on_perp_stream_event(
            &perp_update(&cloid, "AMENDMENT", "NEW", "0", "0", "0.004", 0),
            4_000,
        )
        .unwrap();
    assert_eq!(summary(&amended), ["CancelAccepted p1", "Accepted p2"]);
    let filled = orders
        .on_perp_stream_event(
            &perp_update(&cloid, "TRADE", "FILLED", "0.004", "0.004", "0.004", 201),
            5_000,
        )
        .unwrap();
    assert_eq!(summary(&filled), ["Filled p2 0.004 left_book=true"]);
    let late_reply = orders
        .on_ws_reply(
            &json!({"id": modify_id, "status": 200, "result": {
                "orderId": 500, "origQty": "0.004", "executedQty": "0", "status": "NEW",
                "updateTime": 1_700_000_000_015u64
            }}),
            6_000,
        )
        .unwrap();
    assert!(late_reply.is_empty(), "{:?}", summary(&late_reply));
    assert!(!orders.has_open_orders());
}

/// Without an `AMENDMENT` first, a fill past the parent's size shows Binance
/// applied a size-increasing modify, so it goes to the child rather than
/// overfilling the parent.
#[test]
fn perp_fill_past_the_parent_size_lands_on_the_modify_child() {
    let (mut orders, cloid, modify_id) = perp_orders_with_modify_in_flight(0.004, 0.010);
    let events = orders
        .on_perp_stream_event(
            &perp_update(
                &cloid,
                "TRADE",
                "PARTIALLY_FILLED",
                "0.006",
                "0.006",
                "0.010",
                202,
            ),
            4_000,
        )
        .unwrap();
    assert_eq!(
        summary(&events),
        [
            "CancelAccepted p1",
            "Accepted p2",
            "Filled p2 0.006 left_book=false"
        ]
    );
    let late_reply = orders
        .on_ws_reply(
            &json!({"id": modify_id, "status": 200, "result": {
                "orderId": 500, "origQty": "0.010", "executedQty": "0", "status": "NEW",
                "updateTime": 1_700_000_000_015u64
            }}),
            5_000,
        )
        .unwrap();
    assert!(late_reply.is_empty(), "{:?}", summary(&late_reply));

    // A fill the parent could hold, with no AMENDMENT, still goes to the parent.
    let (mut orders, cloid, _) = perp_orders_with_modify_in_flight(0.010, 0.004);
    let events = orders
        .on_perp_stream_event(
            &perp_update(
                &cloid,
                "TRADE",
                "PARTIALLY_FILLED",
                "0.002",
                "0.002",
                "0.010",
                203,
            ),
            4_000,
        )
        .unwrap();
    assert_eq!(summary(&events), ["Filled p1 0.002 left_book=false"]);
}

fn rest_trade(trade_id: u64, qty: &str) -> super::orders::RestTrade {
    super::orders::RestTrade {
        trade_id,
        order_id: 500,
        price: 80010.0,
        qty_str: qty.into(),
        commission: 0.0,
        commission_asset: Some("USDT".into()),
        is_maker: true,
        time_ms: 1_700_000_000_020,
    }
}

fn rest_status(status: &str, orig_qty: &str, executed: u64) -> super::orders::RestOrderStatus {
    super::orders::RestOrderStatus {
        price: None,
        executed,
        order_id: 500,
        status: status.into(),
        update_time_ms: Some(1_700_000_000_030),
        orig_qty: Some(orig_qty.into()),
    }
}

#[test]
fn recovery_books_hidden_price_changes_and_shrinks_on_the_modify_child() {
    for (qty, total, price, steps) in [
        (0.010, "0.010", Some("81000.00"), 10),
        (0.004, "0.004", None, 4),
    ] {
        let (mut orders, _, _) = perp_modify_at_price(0.010, qty, 81000.);
        let mut status = rest_status("FILLED", total, steps);
        status.price = price.map(str::to_owned);
        let (owner, events) = orders
            .resolve_rest_status(&InternalOrderId::from("p1"), &status, 4_000)
            .unwrap();
        assert_eq!(owner.as_str(), "p2");
        assert_eq!(summary(&events), ["CancelAccepted p1", "Accepted p2"]);
        // Above the old buy limit by more than the execution price tolerance.
        let mut trade = rest_trade(301, total);
        trade.price = 81000.;
        let fills = orders.settle_trades(&[trade], 5_000).unwrap();
        assert_eq!(
            summary(&fills),
            [format!("Filled p2 {qty:.3} left_book=true")]
        );
        assert!(orders.settle_order(&owner, &status, 6_000).is_empty());
        assert!(!orders.has_open_orders());
    }
}

/// A modify tightened the limit during a disconnect, after a fill at the old
/// limit. Drives recovery through the order manager, which refuses a fill
/// worse than its order's limit.
#[test]
fn recovery_splits_fills_around_a_modify_that_tightened_the_limit() {
    use monte_actors::OrderIntent;
    use monte_execution::{OrderManager, OrderStatus};

    let instrument = InstrumentId::from("BINANCE.BTCUSDTP");
    for (side, new_price) in [(Side::Buy, 79_000.0), (Side::Sell, 81_000.0)] {
        // (missed fills as (trade ID, price, quantity), final status, new total,
        // steps booked on the parent and the child)
        let at_old = 80_000.0;
        for (missed, status, total, on_parent, on_child) in [
            (vec![(301, at_old, "0.004")], "CANCELED", "0.010", 4, 0),
            (
                vec![(301, at_old, "0.004"), (302, new_price, "0.006")],
                "FILLED",
                "0.010",
                4,
                6,
            ),
            (vec![(301, new_price, "0.003")], "CANCELED", "0.010", 0, 3),
            // A price improvement before a fill at the old limit is also old.
            (
                vec![(301, new_price, "0.001"), (302, at_old, "0.002")],
                "CANCELED",
                "0.010",
                3,
                0,
            ),
            // The fills used up the smaller total, so no child ever rested.
            (vec![(301, at_old, "0.004")], "CANCELED", "0.004", 4, 0),
        ] {
            let case = format!("{side:?} {missed:?} {total}");
            let mut manager = OrderManager::new("s");
            let mut orders = empty_perp_orders(42);
            let OrderRequest::Submit(place) = manager
                .apply_intents(
                    [OrderIntent::SubmitLimit {
                        actor_id: "quoter".into(),
                        instrument: instrument.clone(),
                        side,
                        price: at_old,
                        quantity: 0.010,
                        post_only: true,
                    }],
                    1_000,
                )
                .unwrap()
                .remove(0)
            else {
                panic!("expected a submit")
            };
            let sent = orders
                .prepare_submit(&place, 1_000, 1_700_000_000_000)
                .unwrap();
            let sent: Value = serde_json::from_str(&sent.payload).unwrap();
            let reply = json!({"id": sent["id"], "status": 200, "result": {"orderId": 500}});
            for event in orders.on_ws_reply(&reply, 2_000).unwrap() {
                manager.apply_order_event(event.event).unwrap();
            }
            let child_qty = total.parse().unwrap();
            let OrderRequest::Replace(modify) = manager
                .apply_intents(
                    [OrderIntent::ModifyLimit {
                        actor_id: "quoter".into(),
                        instrument: instrument.clone(),
                        side,
                        price: new_price,
                        quantity: child_qty,
                    }],
                    3_000,
                )
                .unwrap()
                .remove(0)
            else {
                panic!("expected a replace")
            };
            orders
                .prepare_replace(&modify, 3_000, 1_700_000_000_010)
                .unwrap();
            orders.clear_inflight();
            let parent = place.internal_order_id.clone();
            let child = modify.submit.internal_order_id.clone();

            let trades: Vec<_> = missed
                .iter()
                .map(|&(id, price, qty)| {
                    let mut trade = rest_trade(id, qty);
                    trade.price = price;
                    trade
                })
                .collect();
            let mut report = rest_status(status, total, on_parent + on_child);
            report.price = Some(new_price.to_string());

            // The first read lacks the oldest trade, so it settles nothing and
            // the next one starts from the beginning of the session.
            let mut settled = false;
            for page in [&trades[1..], &trades[..], &trades[..]] {
                let mut events = orders.settle_orphaned_modify_children(4_000);
                let mut reports = Vec::new();
                for (id, _, _) in orders.open_order_client_ids() {
                    let (owner, resolved) =
                        orders.resolve_rest_status(&id, &report, 4_000).unwrap();
                    events.extend(resolved);
                    reports.push(owner);
                }
                if !settled {
                    assert_eq!(orders.last_trade_id(), None, "{case}");
                }
                events.extend(orders.settle_trades(page, 5_000).unwrap());
                for owner in reports {
                    events.extend(orders.settle_order(&owner, &report, 6_000));
                }
                if page.len() < trades.len() {
                    assert!(events.is_empty(), "{case}: {:?}", summary(&events));
                } else {
                    settled = true;
                }
                for event in events {
                    manager
                        .apply_order_event(event.event)
                        .unwrap_or_else(|error| panic!("{case}: {error}"));
                }
            }
            assert!(!orders.has_open_orders(), "{case}");
            for (id, steps) in [(&parent, on_parent), (&child, on_child)] {
                let order = manager.live_order(id).unwrap();
                let filled = (order.filled_quantity * 1_000.0).round() as u64;
                assert_eq!(filled, steps, "{case} {id}");
                assert!(
                    matches!(
                        order.status,
                        OrderStatus::Filled
                            | OrderStatus::Canceled
                            | OrderStatus::Expired
                            | OrderStatus::Rejected
                    ),
                    "{case} {id} {:?}",
                    order.status
                );
            }
            let sign = if side == Side::Buy { 1 } else { -1 };
            assert_eq!(
                orders.expected_perp_position_steps(),
                sign * i128::from(on_parent + on_child),
                "{case}"
            );
        }
    }
}

#[test]
fn recovery_keeps_an_unchanged_limit_on_the_parent() {
    let (mut orders, _, _) = perp_orders_with_modify_in_flight(0.010, 0.010);
    let mut status = rest_status("FILLED", "0.010", 10);
    status.price = Some("80000.000".into());
    let (owner, events) = orders
        .resolve_rest_status(&InternalOrderId::from("p1"), &status, 4_000)
        .unwrap();
    assert_eq!(owner.as_str(), "p1");
    assert!(events.is_empty());
}

/// The order filled while its modify was unanswered. Both share one client ID,
/// so looking the modify up would only find the filled order again.
#[test]
fn recovery_rejects_a_modify_whose_order_already_filled() {
    let (mut orders, cloid, _) = perp_orders_with_modify_in_flight(0.010, 0.010);
    let update = perp_update(&cloid, "TRADE", "FILLED", "0.010", "0.010", "0.010", 401);
    let filled = orders.on_perp_stream_event(&update, 4_000).unwrap();
    assert_eq!(summary(&filled), ["Filled p1 0.010 left_book=true"]);
    orders.clear_inflight();
    let events = orders.settle_orphaned_modify_children(5_000);
    assert_eq!(summary(&events), ["Rejected p2 ReplacedOrderGone"]);
    assert!(orders.open_order_client_ids().is_empty());
    assert!(!orders.has_open_orders());
}

/// A modify that grew the order went through during a disconnect. The order
/// query shows a total only the modify could set, so the order is the child's
/// before trade settlement, and fills past the parent's size land on it.
#[test]
fn recovery_hands_an_order_a_hidden_modify_grew_to_the_child() {
    let (mut orders, _, _) = perp_orders_with_modify_in_flight(0.004, 0.010);
    let (settle_as, events) = orders
        .resolve_rest_status(
            &InternalOrderId::from("p1"),
            &rest_status("CANCELED", "0.010", 6),
            4_000,
        )
        .unwrap();
    assert_eq!(settle_as.as_str(), "p2");
    assert_eq!(summary(&events), ["CancelAccepted p1", "Accepted p2"]);
    let fills = orders
        .settle_trades(&[rest_trade(302, "0.006")], 5_000)
        .unwrap();
    assert_eq!(summary(&fills), ["Filled p2 0.006 left_book=false"]);
    let settled = orders.settle_order(&settle_as, &rest_status("CANCELED", "0.010", 6), 6_000);
    assert_eq!(summary(&settled), ["Expired p2"]);
    assert!(!orders.has_open_orders());
}

fn spot_orders_machine() -> super::orders::BinanceOrders {
    use super::MarketDefinition;
    use super::orders::BinanceOrders;
    use super::signing::BinanceSigner;
    use super::units::OrderUnits;

    let def = MarketDefinition {
        schema_version: 2,
        instrument: "BINANCE.BTCUSDT".into(),
        category: Category::Spot,
        symbol: "BTCUSDT".into(),
        base: "BTC".into(),
        quote: "USDT".into(),
        tick_size: "0.10".into(),
        step_size: "0.001".into(),
        min_qty: Some("0.001".into()),
        min_notional: Some("100".into()),
    };
    let units = OrderUnits::from_definition(&def).unwrap();
    let signer = BinanceSigner::new("k".into(), "s".into()).unwrap();
    BinanceOrders::new(
        InstrumentId::from("BINANCE.BTCUSDT"),
        Category::Spot,
        "BTCUSDT".into(),
        "BTC".into(),
        "USDT".into(),
        units,
        signer,
        99,
    )
}

#[test]
fn spot_recovery_rules_out_a_replacement_only_after_a_full_fill() {
    for outcome in ["stream", "FILLED", "CANCELED"] {
        let mut orders = spot_orders_machine();
        let instrument = "BINANCE.BTCUSDT";
        let place = orders
            .prepare_submit(
                &submit("p1", instrument, Side::Buy, 80000., 0.010, false),
                1000,
                1_700_000_000_000,
            )
            .unwrap();
        let place: Value = serde_json::from_str(&place.payload).unwrap();
        let ack = json!({"id":place["id"],"status":200,"result":{"orderId":500}});
        orders.on_ws_reply(&ack, 2000).unwrap();
        orders
            .prepare_replace(
                &ReplaceOrderRequest {
                    cancel: cancel("p1", instrument, Side::Buy),
                    submit: submit("p2", instrument, Side::Buy, 80010., 0.010, false),
                },
                3000,
                1_700_000_000_001,
            )
            .unwrap();
        if outcome == "stream" {
            let trade = json!({
                "e":"executionReport","s":"BTCUSDT","c":place["params"]["newClientOrderId"],
                "i":500,"x":"TRADE","X":"FILLED","l":"0.010","L":"80000.0",
                "z":"0.010","n":"0","N":"USDT","m":true,"t":101,"T":1_700_000_000_010u64
            });
            orders.on_spot_stream_event(&trade, 4000).unwrap();
        }
        orders.clear_inflight();
        if outcome != "stream" {
            let open = orders.open_order_client_ids();
            assert_eq!(open[0].0.as_str(), "p1");
            let executed = if outcome == "FILLED" { 10 } else { 0 };
            let status = rest_status(outcome, "0.010", executed);
            orders
                .resolve_rest_status(&open[0].0, &status, 5000)
                .unwrap();
            if outcome == "CANCELED" {
                orders.settle_order(&open[0].0, &status, 5500);
                assert!(orders.settle_orphaned_modify_children(6000).is_empty());
                assert_eq!(orders.open_order_client_ids()[0].0.as_str(), "p2");
                continue;
            }
        }
        let events = orders.settle_orphaned_modify_children(6000);
        assert_eq!(summary(&events), ["Rejected p2 ReplacedOrderGone"]);
        if outcome == "FILLED" {
            let mut fill = rest_trade(101, "0.010");
            fill.price = 80000.;
            orders.settle_trades(&[fill], 7000).unwrap();
        }
        assert!(!orders.has_open_orders());
    }
}

#[test]
fn ambiguous_place_reply_keeps_order_open_and_triggers_recovery() {
    for (idx, reply_body) in [
        json!({"status": 503, "error": {"code": -1001, "msg": "Internal error"}}),
        json!({"status": 504, "error": {"code": -1007, "msg": "Timeout waiting for response from backend server"}}),
        json!({"status": 400, "error": {"code": -1006, "msg": "An unexpected response was received"}}),
        json!({"status": 400, "error": {"code": -1007, "msg": "Timeout"}}),
        json!({"error": {"code": -1, "msg": "missing status"}}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut orders = spot_orders_machine();
        let oid = format!("amb_{idx}");
        let req = orders
            .prepare_submit(
                &submit(&oid, "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
                1_000,
                1_700_000_000_000,
            )
            .unwrap();
        let req_json: Value = serde_json::from_str(&req.payload).unwrap();
        let mut reply = reply_body;
        reply["id"] = req_json["id"].clone();

        let events = orders.on_ws_reply(&reply, 2_000).unwrap();
        assert!(events.is_empty(), "case {idx} must not emit Rejected");
        assert!(
            orders.has_open_orders(),
            "case {idx} must keep order non-terminal for recovery"
        );
        assert_eq!(orders.open_order_client_ids().len(), 1);
        assert!(
            orders.take_needs_recovery().is_some(),
            "case {idx} must request recovery"
        );
    }

    // If user-stream NEW arrived before the ambiguous reply, the order is
    // already accepted and the late ambiguous reply is ignored without recovery.
    let mut orders = spot_orders_machine();
    let req = orders
        .prepare_submit(
            &submit(
                "accepted_first",
                "BINANCE.BTCUSDT",
                Side::Buy,
                80_000.0,
                0.01,
                false,
            ),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let req_json: Value = serde_json::from_str(&req.payload).unwrap();
    let cloid = req_json["params"]["newClientOrderId"].as_str().unwrap();
    let new_ev = orders
        .on_spot_stream_event(
            &json!({
                "e": "executionReport",
                "s": "BTCUSDT",
                "c": cloid,
                "i": 700,
                "x": "NEW",
                "X": "NEW",
                "l": "0",
                "L": "0",
                "z": "0",
                "q": "0.01",
                "n": "0",
                "t": -1,
                "T": 1_700_000_000_010u64
            }),
            1_500,
        )
        .unwrap();
    assert_eq!(new_ev.len(), 1);

    let events = orders
        .on_ws_reply(
            &json!({"id": req_json["id"], "status": 503, "error": {"code": -1007, "msg": "Timeout"}}),
            2_000,
        )
        .unwrap();
    assert!(events.is_empty());
    assert!(orders.take_needs_recovery().is_none());
}

// A settlement event can precede the final balance check. Commands sent
// during that check are rejected, so give each outcome its own session.
fn ambiguous_place_session() -> (FakeBinance, WorkerVenue) {
    let fake = FakeBinance::start(Category::Spot);
    let (venue, _) =
        spawn_live_venue_with(fake.config(Category::Spot), RecoveryLimits::default()).unwrap();
    (fake, venue)
}

#[test]
fn ambiguous_place_reply_reconciles_open_order() {
    let (fake, mut venue) = ambiguous_place_session();
    // Binance actually accepted the order onto the book, then returned
    // an execution-status-unknown 503/-1007 reply. Recovery must cancel and
    // settle it as Expired (not Rejected), leaving no resting orders on the book.
    fake.state.lock().unwrap().next_place_ambiguous = Some((
        503,
        -1007,
        "Timeout waiting for backend".into(),
        AmbiguousPlaceOutcome::LandedOpen,
    ));
    venue
        .submit(submit(
            "amb_landed",
            "BINANCE.BTCUSDT",
            Side::Buy,
            50_000.0,
            0.01,
            false,
        ))
        .unwrap();
    let events = wait_for_events(&mut venue, 1);
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id.as_str() == "amb_landed"
        ),
        "expected Expired after recovery cancelled the landed order, got {events:?}"
    );
    assert!(
        fake.state.lock().unwrap().open_orders.is_empty(),
        "landed order must be cancelled during recovery"
    );
}

#[test]
fn ambiguous_place_missing_through_deadline_stops_without_guessing_rejection() {
    let fake = FakeBinance::start(Category::Spot);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_millis(500),
        poll: Duration::from_millis(20),
    };
    let (mut venue, _) = spawn_live_venue_with(fake.config(Category::Spot), limits).unwrap();
    fake.state.lock().unwrap().next_place_ambiguous = Some((
        400,
        -1006,
        "Unexpected response".into(),
        AmbiguousPlaceOutcome::Missing,
    ));
    venue
        .submit(submit(
            "amb_missing",
            "BINANCE.BTCUSDT",
            Side::Buy,
            50_000.0,
            0.01,
            false,
        ))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let error = venue.check_health().unwrap_err();
    assert!(error.message().contains("deadline"), "{error}");
    assert!(venue.poll().is_empty());
    assert!(fake.state.lock().unwrap().cancel_all_calls >= 2);
}

#[test]
fn ambiguous_place_reply_reconciles_filled_order() {
    let (fake, mut venue) = ambiguous_place_session();
    // Binance accepted AND filled the order before returning 503/-1007.
    // Recovery queries origClientOrderId, binds orderId, settles the fill from
    // myTrades, and publishes acceptance before the fill.
    fake.state.lock().unwrap().next_place_ambiguous = Some((
        503,
        -1007,
        "Timeout waiting for backend".into(),
        AmbiguousPlaceOutcome::LandedFilled,
    ));
    venue
        .submit(submit(
            "amb_filled",
            "BINANCE.BTCUSDT",
            Side::Buy,
            50_000.0,
            0.01,
            false,
        ))
        .unwrap();
    let events = wait_for_events(&mut venue, 2);
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Accepted { internal_order_id: accepted, .. }, OrderEvent::Filled {
                internal_order_id,
                quantity,
                left_book: true,
                ..
            }] if accepted == internal_order_id && internal_order_id.as_str() == "amb_filled" && (*quantity - 0.01).abs() < 1e-9
        ),
        "expected Filled(left_book=true) after recovery settled trade, got {events:?}"
    );
}

#[test]
fn ambiguous_cancel_modify_and_cancel_all_replies_trigger_recovery() {
    // 1. order.cancel 503 -> no CancelRejected, requests recovery.
    let mut orders = spot_orders_machine();
    let place = orders
        .prepare_submit(
            &submit("c1", "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let place_id = serde_json::from_str::<Value>(&place.payload).unwrap()["id"].clone();
    orders
        .on_ws_reply(
            &json!({"id": place_id, "status": 200, "result": {"orderId": 10, "transactTime": 1_700_000_000_001u64}}),
            1_500,
        )
        .unwrap();
    let cxl = orders
        .prepare_cancel(
            &cancel("c1", "BINANCE.BTCUSDT", Side::Buy),
            2_000,
            1_700_000_000_002,
        )
        .unwrap();
    let cxl_id = serde_json::from_str::<Value>(&cxl.payload).unwrap()["id"].clone();
    let events = orders
        .on_ws_reply(
            &json!({"id": cxl_id, "status": 503, "error": {"code": -1007, "msg": "Timeout"}}),
            2_500,
        )
        .unwrap();
    assert!(events.is_empty());
    assert!(orders.take_needs_recovery().is_some());

    // 2. Spot order.cancelReplace with cancel=SUCCESS, new=FAILURE(-1007):
    // parent is cancelled, child stays non-terminal, recovery is requested.
    let mut orders = spot_orders_machine();
    let place = orders
        .prepare_submit(
            &submit("p1", "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let place_id = serde_json::from_str::<Value>(&place.payload).unwrap()["id"].clone();
    orders
        .on_ws_reply(
            &json!({"id": place_id, "status": 200, "result": {"orderId": 20, "transactTime": 1_700_000_000_001u64}}),
            1_500,
        )
        .unwrap();
    let rep = orders
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: cancel("p1", "BINANCE.BTCUSDT", Side::Buy),
                submit: submit("p2", "BINANCE.BTCUSDT", Side::Buy, 80_010.0, 0.01, false),
            },
            2_000,
            1_700_000_000_002,
        )
        .unwrap();
    let rep_id = serde_json::from_str::<Value>(&rep.payload).unwrap()["id"].clone();
    let events = orders
        .on_ws_reply(
            &json!({
                "id": rep_id,
                "status": 409,
                "error": {
                    "code": -2021,
                    "msg": "Order cancel-replace partially failed.",
                    "data": {
                        "cancelResult": "SUCCESS",
                        "newOrderResult": "FAILURE",
                        "cancelResponse": {"orderId": 20, "executedQty": "0", "transactTime": 1_700_000_000_003u64},
                        "newOrderResponse": {"code": -1007, "msg": "Timeout"}
                    }
                }
            }),
            2_500,
        )
        .unwrap();
    assert_eq!(summary(&events), ["CancelAccepted p1"]);
    assert!(
        orders.has_open_orders(),
        "child p2 must remain non-terminal"
    );
    assert!(orders.take_needs_recovery().is_some());

    // 2b. Spot order.cancelReplace with cancel=FAILURE(-1006), new=NOT_ATTEMPTED:
    // no rollback, requests recovery.
    let mut orders = spot_orders_machine();
    let place = orders
        .prepare_submit(
            &submit("p3", "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let place_id = serde_json::from_str::<Value>(&place.payload).unwrap()["id"].clone();
    orders
        .on_ws_reply(
            &json!({"id": place_id, "status": 200, "result": {"orderId": 21, "transactTime": 1_700_000_000_001u64}}),
            1_500,
        )
        .unwrap();
    let rep = orders
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: cancel("p3", "BINANCE.BTCUSDT", Side::Buy),
                submit: submit("p4", "BINANCE.BTCUSDT", Side::Buy, 80_010.0, 0.01, false),
            },
            2_000,
            1_700_000_000_002,
        )
        .unwrap();
    let rep_id = serde_json::from_str::<Value>(&rep.payload).unwrap()["id"].clone();
    let events = orders
        .on_ws_reply(
            &json!({
                "id": rep_id,
                "status": 400,
                "error": {
                    "code": -2022,
                    "msg": "Order cancel-replace failed.",
                    "data": {
                        "cancelResult": "FAILURE",
                        "newOrderResult": "NOT_ATTEMPTED",
                        "cancelResponse": {"code": -1006, "msg": "Unexpected response"},
                        "newOrderResponse": null
                    }
                }
            }),
            2_500,
        )
        .unwrap();
    assert!(events.is_empty());
    assert!(orders.take_needs_recovery().is_some());

    // 2c. Spot order.cancelReplace top-level 503 without data: no rollback, requests recovery.
    let mut orders = spot_orders_machine();
    let place = orders
        .prepare_submit(
            &submit("p5", "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let place_id = serde_json::from_str::<Value>(&place.payload).unwrap()["id"].clone();
    orders
        .on_ws_reply(
            &json!({"id": place_id, "status": 200, "result": {"orderId": 22, "transactTime": 1_700_000_000_001u64}}),
            1_500,
        )
        .unwrap();
    let rep = orders
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: cancel("p5", "BINANCE.BTCUSDT", Side::Buy),
                submit: submit("p6", "BINANCE.BTCUSDT", Side::Buy, 80_010.0, 0.01, false),
            },
            2_000,
            1_700_000_000_002,
        )
        .unwrap();
    let rep_id = serde_json::from_str::<Value>(&rep.payload).unwrap()["id"].clone();
    let events = orders
        .on_ws_reply(
            &json!({"id": rep_id, "status": 503, "error": {"code": -1001, "msg": "Internal error"}}),
            2_500,
        )
        .unwrap();
    assert!(events.is_empty());
    assert!(orders.take_needs_recovery().is_some());

    // 2d. Spot openOrders.cancelAll 503 -> no CancelRejected, requests recovery.
    let mut orders = spot_orders_machine();
    let place = orders
        .prepare_submit(
            &submit("ca1", "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let place_id = serde_json::from_str::<Value>(&place.payload).unwrap()["id"].clone();
    orders
        .on_ws_reply(
            &json!({"id": place_id, "status": 200, "result": {"orderId": 23, "transactTime": 1_700_000_000_001u64}}),
            1_500,
        )
        .unwrap();
    let super::orders::CancelAllAction::Ws(cxl_all) = orders.prepare_cancel_all(
        &[cancel("ca1", "BINANCE.BTCUSDT", Side::Buy)],
        1_700_000_000_002,
    ) else {
        panic!("expected Ws cancel-all for Spot");
    };
    let cxl_all_id = serde_json::from_str::<Value>(&cxl_all.payload).unwrap()["id"].clone();
    let events = orders
        .on_ws_reply(
            &json!({"id": cxl_all_id, "status": 503, "error": {"code": -1001, "msg": "Internal error"}}),
            2_500,
        )
        .unwrap();
    assert!(events.is_empty());
    assert!(orders.take_needs_recovery().is_some());

    // 3. Perp order.modify with 503 -> no rollback, requests recovery.
    let (mut perp_orders, _, mod_id) = perp_orders_with_modify_in_flight(0.010, 0.004);
    let events = perp_orders
        .on_ws_reply(
            &json!({"id": mod_id, "status": 503, "error": {"code": -1007, "msg": "Timeout"}}),
            3_000,
        )
        .unwrap();
    assert!(events.is_empty());
    assert!(perp_orders.take_needs_recovery().is_some());

    // 4. Perp REST cancel-all: HTTP 503 + negative JSON code (-1001), transport
    // error (None, -1), and HTTP 400 + -1007 all trigger recovery without
    // emitting CancelRejected.
    for err in [
        (Some(503), -1001, "Internal error".to_owned()),
        (None, -1, "HTTP error: timed out".to_owned()),
        (Some(400), -1007, "Timeout".to_owned()),
    ] {
        let events =
            perp_orders.on_rest_cancel_all_result(&[InternalOrderId::from("p1")], Err(err), 3_500);
        assert!(events.is_empty());
        assert!(perp_orders.take_needs_recovery().is_some());
    }
}

#[test]
fn stream_new_or_fill_for_rejected_order_is_fatal() {
    let setup_rejected = || {
        let mut orders = spot_orders_machine();
        let req = orders
            .prepare_submit(
                &submit("r1", "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
                1_000,
                1_700_000_000_000,
            )
            .unwrap();
        let req_json: Value = serde_json::from_str(&req.payload).unwrap();
        let cloid = req_json["params"]["newClientOrderId"]
            .as_str()
            .unwrap()
            .to_owned();
        let rej = orders
            .on_ws_reply(
                &json!({"id": req_json["id"], "status": 400, "error": {"code": -2010, "msg": "Insufficient balance"}}),
                1_500,
            )
            .unwrap();
        assert_eq!(rej.len(), 1);
        (orders, cloid)
    };

    // NEW on a rejected order is fatal.
    let (mut orders, cloid) = setup_rejected();
    let err = orders
        .on_spot_stream_event(
            &json!({
                "e": "executionReport",
                "s": "BTCUSDT",
                "c": cloid,
                "i": 800,
                "x": "NEW",
                "X": "NEW",
                "l": "0",
                "L": "0",
                "z": "0",
                "q": "0.01",
                "n": "0",
                "t": -1,
                "T": 1_700_000_000_020u64
            }),
            2_000,
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("rejected order"),
        "unexpected error: {err}"
    );

    // TRADE on a rejected order is fatal.
    let (mut orders, cloid) = setup_rejected();
    let err = orders
        .on_spot_stream_event(
            &json!({
                "e": "executionReport",
                "s": "BTCUSDT",
                "c": cloid,
                "i": 801,
                "x": "TRADE",
                "X": "FILLED",
                "l": "0.01",
                "L": "80000.0",
                "z": "0.01",
                "q": "0.01",
                "n": "0",
                "N": "USDT",
                "m": true,
                "t": 9001,
                "T": 1_700_000_000_020u64
            }),
            2_000,
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("rejected order"),
        "unexpected error: {err}"
    );

    // EXPIRED with zero filled qty on a rejected order is benign (e.g. post-only reject).
    let (mut orders, cloid) = setup_rejected();
    let events = orders
        .on_spot_stream_event(
            &json!({
                "e": "executionReport",
                "s": "BTCUSDT",
                "c": cloid,
                "i": 802,
                "x": "EXPIRED",
                "X": "EXPIRED",
                "l": "0",
                "L": "0",
                "z": "0",
                "q": "0.01",
                "n": "0",
                "t": -1,
                "T": 1_700_000_000_020u64
            }),
            2_000,
        )
        .unwrap();
    assert!(events.is_empty());

    // CANCELED or EXPIRED with non-zero filled qty on a rejected order is fatal.
    for exec_type in ["CANCELED", "EXPIRED"] {
        let (mut orders, cloid) = setup_rejected();
        let err = orders
            .on_spot_stream_event(
                &json!({
                    "e": "executionReport",
                    "s": "BTCUSDT",
                    "c": cloid,
                    "i": 803,
                    "x": exec_type,
                    "X": exec_type,
                    "l": "0",
                    "L": "0",
                    "z": "0.005",
                    "q": "0.01",
                    "n": "0",
                    "t": -1,
                    "T": 1_700_000_000_020u64
                }),
                2_000,
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("rejected order"),
            "unexpected error for {exec_type}: {err}"
        );
    }

    // Stream REJECTED sets order.rejected = true so a subsequent NEW is fatal.
    let mut orders = spot_orders_machine();
    let req = orders
        .prepare_submit(
            &submit("sr1", "BINANCE.BTCUSDT", Side::Buy, 80_000.0, 0.01, false),
            1_000,
            1_700_000_000_000,
        )
        .unwrap();
    let cloid = serde_json::from_str::<Value>(&req.payload).unwrap()["params"]["newClientOrderId"]
        .as_str()
        .unwrap()
        .to_owned();
    let rej = orders
        .on_spot_stream_event(
            &json!({
                "e": "executionReport",
                "s": "BTCUSDT",
                "c": cloid,
                "i": 804,
                "x": "REJECTED",
                "X": "REJECTED",
                "l": "0",
                "L": "0",
                "z": "0",
                "q": "0.01",
                "n": "0",
                "t": -1,
                "T": 1_700_000_000_010u64
            }),
            1_500,
        )
        .unwrap();
    assert_eq!(rej.len(), 1);
    let err = orders
        .on_spot_stream_event(
            &json!({
                "e": "executionReport",
                "s": "BTCUSDT",
                "c": cloid,
                "i": 804,
                "x": "NEW",
                "X": "NEW",
                "l": "0",
                "L": "0",
                "z": "0",
                "q": "0.01",
                "n": "0",
                "t": -1,
                "T": 1_700_000_000_020u64
            }),
            2_000,
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("rejected order"),
        "unexpected error after stream REJECTED: {err}"
    );

    // Recovery settle_trades for a rejected order's orderId is also fatal.
    let err = orders
        .settle_trades(
            &[super::orders::RestTrade {
                trade_id: 9002,
                order_id: 804,
                price: 80_000.0,
                qty_str: "0.01".into(),
                commission: 0.0,
                commission_asset: Some("USDT".into()),
                is_maker: true,
                time_ms: 1_700_000_000_030,
            }],
            2_500,
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("rejected order"),
        "unexpected error from settle_trades: {err}"
    );
}

#[test]
fn graceful_shutdown_sweeps_open_orders_even_when_none_tracked() {
    let fake = FakeBinance::start(Category::Spot);
    let (venue, _) =
        spawn_live_venue_with(fake.config(Category::Spot), RecoveryLimits::default()).unwrap();
    assert_eq!(fake.state.lock().unwrap().cancel_all_calls, 0);
    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(5);
    while fake.state.lock().unwrap().cancel_all_calls == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        fake.state.lock().unwrap().cancel_all_calls >= 1,
        "graceful shutdown must call cancel_all_open_orders unconditionally"
    );
}

#[test]
fn spot_cancel_all_waits_for_partial_fill_despite_late_individual_rejection() {
    let mut orders = spot_orders_machine();
    let instrument = "BINANCE.BTCUSDT";
    let mut client_ids = Vec::new();
    for (id, order_id) in [("a", 500), ("b", 501)] {
        let request = submit(id, instrument, Side::Buy, 80_000.0, 0.010, false);
        let place = orders
            .prepare_submit(&request, 1000, 1_700_000_000_000)
            .unwrap();
        let place: Value = serde_json::from_str(&place.payload).unwrap();
        client_ids.push(place["params"]["newClientOrderId"].clone());
        let ack = json!({"id": place["id"], "status": 200, "result": {"orderId": order_id}});
        orders.on_ws_reply(&ack, 2000).unwrap();
    }
    let one = orders
        .prepare_cancel(&cancel("a", instrument, Side::Buy), 3000, 1_700_000_000_002)
        .unwrap();
    let one: Value = serde_json::from_str(&one.payload).unwrap();
    let super::orders::CancelAllAction::Ws(batch) =
        orders.prepare_cancel_all(&[cancel("b", instrument, Side::Buy)], 1_700_000_000_003)
    else {
        panic!("expected Spot WebSocket cancel-all");
    };
    let batch: Value = serde_json::from_str(&batch.payload).unwrap();
    let confirmed = json!({
        "id": batch["id"], "status": 200, "result": [
            {"origClientOrderId": client_ids[0], "executedQty": "0.003"},
            {"origClientOrderId": client_ids[1], "executedQty": "0"}
        ]
    });
    assert_eq!(
        summary(&orders.on_ws_reply(&confirmed, 4000).unwrap()),
        ["CancelAccepted b"]
    );
    let late = json!({
        "id": one["id"], "status": 400, "error": {"code": -2011, "msg": "Unknown order"}
    });
    assert!(orders.on_ws_reply(&late, 5000).unwrap().is_empty());
    let trade = json!({
        "e": "executionReport", "s": "BTCUSDT", "c": client_ids[0], "i": 500,
        "x": "TRADE", "X": "PARTIALLY_FILLED", "l": "0.003", "L": "80000.0",
        "z": "0.003", "n": "0", "N": "USDT", "m": true, "t": 101, "T": 1_700_000_000_010u64
    });
    let events = orders.on_spot_stream_event(&trade, 6000).unwrap();
    assert_eq!(
        summary(&events),
        ["Filled a 0.003 left_book=false", "CancelAccepted a"]
    );
    assert!(!orders.has_open_orders());
}

/// An IOC as `OrderManager` builds a strategy's: both fields say so.
#[test]
fn a_strategy_ioc_is_sent_as_ioc() {
    let (perp, _) = perp_orders_with_submit_in_flight(0.010, false, 42);
    for (mut orders, instrument) in [
        (spot_orders_machine(), "BINANCE.BTCUSDT"),
        (perp, "BINANCE.BTCUSDTP"),
    ] {
        let ioc = SubmitOrderRequest {
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            ..submit("ioc", instrument, Side::Buy, 80000.0, 0.010, false)
        };
        let place = orders
            .prepare_submit(&ioc, 1_000, 1_700_000_000_000)
            .unwrap();
        let place: Value = serde_json::from_str(&place.payload).unwrap();
        assert_eq!(place["params"]["timeInForce"], "IOC", "{instrument}");
    }
}

#[test]
fn recovery_waits_for_history_before_expiring_a_partially_filled_order() {
    let fake = FakeBinance::start(Category::Perp);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(20),
    };
    let (mut venue, _) = spawn_live_venue_with(fake.config(Category::Perp), limits).unwrap();
    venue
        .submit(submit(
            "late",
            "BINANCE.BTCUSDTP",
            Side::Buy,
            80000.0,
            0.01,
            false,
        ))
        .unwrap();
    assert!(matches!(
        wait_for_events(&mut venue, 1).as_slice(),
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
        state.delayed_trade_reads = 1;
        state.cancel_all_calls
    };
    fake.drop_ws_api();
    let events = wait_for_events(&mut venue, 2);
    assert!(
        matches!(events.as_slice(),
            [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 0.002
        ),
        "{events:?}"
    );
    assert!(fake.state.lock().unwrap().cancel_all_calls >= before + 2);
    assert!(venue.check_health().is_ok());
}

#[test]
fn generated_binance_sweep_histories() {
    for schedule in crate::recovery::generated::schedules() {
        let (mut orders, place) = perp_orders_with_submit_in_flight(0.010, false, 42);
        orders.on_ws_reply(
            &json!({"id": place["id"], "status": 200, "result": {"orderId": 500, "updateTime": 100}}),
            2_000,
        ).unwrap();
        crate::binance_compat::sweep::replay(&schedule, "Binance", false, |trades, report| {
            let mut events = orders.settle_trades(trades, 3_000).unwrap();
            if let Some(report) = report {
                events.extend(orders.settle_order(&InternalOrderId::from("p1"), report, 4_000));
            }
            let projection =
                (!orders.has_open_orders()).then(|| orders.expected_perp_position_steps());
            let events = events
                .into_iter()
                .map(|event| {
                    let mut event = event.event;
                    if let OrderEvent::Filled { fill_id, .. } = &mut event {
                        *fill_id = fill_id.strip_prefix("binance-").unwrap().to_owned();
                    }
                    event
                })
                .collect();
            (events, projection)
        });
    }
}

#[test]
fn final_trade_before_earlier_history_keeps_the_order_open() {
    let (mut orders, cloid) = accepted_perp_order(0.010, false, 42, 500);
    let final_trade = perp_update(&cloid, "TRADE", "FILLED", "0.004", "0.010", "0.010", 202);
    let events = orders.on_perp_stream_event(&final_trade, 4000).unwrap();
    assert_eq!(summary(&events), ["Filled p1 0.004 left_book=false"]);
    assert!(orders.has_open_orders());
    assert!(
        orders
            .on_perp_stream_event(&final_trade, 4001)
            .unwrap()
            .is_empty()
    );
    assert!(
        orders
            .settle_trades(&[rest_trade(201, "0.007")], 5000)
            .is_err()
    );
    assert_eq!(orders.expected_perp_position_steps(), 4);
    assert_eq!(orders.last_trade_id(), None);
    let events = orders
        .settle_trades(&[rest_trade(201, "0.006")], 6000)
        .unwrap();
    assert_eq!(summary(&events), ["Filled p1 0.006 left_book=true"]);
    assert_eq!(orders.last_trade_id(), Some(202));
    assert_eq!(orders.expected_perp_position_steps(), 10);
    assert!(!orders.has_open_orders());
}

#[test]
fn in_place_modify_keeps_prior_executions_and_deduplicates_replay() {
    let (mut orders, cloid, _) = perp_orders_with_modify_in_flight(0.010, 0.008);
    let first = perp_update(
        &cloid,
        "TRADE",
        "PARTIALLY_FILLED",
        "0.003",
        "0.003",
        "0.010",
        201,
    );
    let events = orders.on_perp_stream_event(&first, 4000).unwrap();
    assert_eq!(summary(&events), ["Filled p1 0.003 left_book=false"]);
    let amended = perp_update(&cloid, "AMENDMENT", "NEW", "0", "0.003", "0.008", 0);
    let events = orders.on_perp_stream_event(&amended, 5000).unwrap();
    assert_eq!(summary(&events), ["CancelAccepted p1", "Accepted p2"]);
    let events = orders
        .settle_trades(&[rest_trade(201, "0.003"), rest_trade(202, "0.005")], 6000)
        .unwrap();
    assert_eq!(summary(&events), ["Filled p2 0.005 left_book=true"]);
    assert_eq!(orders.expected_perp_position_steps(), 8);
    assert!(!orders.has_open_orders());
}

#[test]
fn inconsistent_modify_does_not_reassign_the_venue_order() {
    let (mut orders, cloid, _) = perp_orders_with_modify_in_flight(0.010, 0.004);
    let trade = perp_update(
        &cloid,
        "TRADE",
        "PARTIALLY_FILLED",
        "0.005",
        "0.005",
        "0.010",
        201,
    );
    orders.on_perp_stream_event(&trade, 4000).unwrap();
    let amended = perp_update(&cloid, "AMENDMENT", "NEW", "0", "0.005", "0.004", 0);
    assert!(orders.on_perp_stream_event(&amended, 5000).is_err());
    let parent = InternalOrderId::from("p1");
    assert_eq!(orders.by_oid[&500], parent);
    assert_eq!(orders.by_cloid[&cloid], parent);
    assert!(!orders.orders[&parent].live.complete());
    assert!(!orders.orders[&InternalOrderId::from("p2")].live.accepted());
}

#[test]
fn a_cancel_cannot_erase_a_trade_already_published() {
    let (mut orders, cloid) = accepted_perp_order(0.010, false, 42, 500);
    let trade = perp_update(
        &cloid,
        "TRADE",
        "PARTIALLY_FILLED",
        "0.003",
        "0.003",
        "0.010",
        201,
    );
    orders.on_perp_stream_event(&trade, 4000).unwrap();
    let stale = perp_update(&cloid, "CANCELED", "CANCELED", "0", "0", "0.010", 0);
    assert!(orders.on_perp_stream_event(&stale, 5000).is_err());
    assert!(orders.has_open_orders());
    assert_eq!(orders.expected_perp_position_steps(), 3);
    let valid = perp_update(&cloid, "CANCELED", "CANCELED", "0", "0.003", "0.010", 0);
    let events = orders.on_perp_stream_event(&valid, 6000).unwrap();
    assert_eq!(summary(&events), ["Expired p1"]);
    assert!(!orders.has_open_orders());
}

#[test]
fn terminal_rest_total_bounds_trade_replay() {
    let (mut orders, _) = accepted_perp_order(0.010, false, 42, 500);
    let status = rest_status("CANCELED", "0.010", 2);
    let (id, _) = orders
        .resolve_rest_status(&"p1".into(), &status, 3000)
        .unwrap();
    assert!(
        orders
            .settle_trades(&[rest_trade(201, "0.010")], 4000)
            .is_err()
    );
    assert!(orders.has_open_orders());
    assert_eq!(orders.expected_perp_position_steps(), 0);
    let events = orders
        .settle_trades(&[rest_trade(201, "0.002")], 4000)
        .unwrap();
    assert_eq!(summary(&events), ["Filled p1 0.002 left_book=false"]);
    assert_eq!(
        summary(&orders.settle_order(&id, &status, 5000)),
        ["Expired p1"]
    );
    assert!(!orders.has_open_orders());
}
