use super::live::{
    CoinbaseLiveConfig, RecoveryLimits, Rest, cancel_all_resting, spawn_live_venue_with,
};
use super::signing::CoinbaseSigner;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, OrderEvent, RejectReason, ReplaceOrderRequest,
    SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const INSTRUMENT: &str = "COINBASE.MONUSD";
const PRODUCT_ID: &str = "MON-USD";

#[derive(Clone, Debug)]
struct FakeOrder {
    order_id: String,
    client_order_id: String,
    product_id: String,
    side: String,
    status: String,
    filled_size: String,
    avg_price: String,
    total_fees: String,
}

#[derive(Default)]
struct FakeState {
    product: Option<Value>,
    accounts: Vec<Value>,
    orders: HashMap<String, FakeOrder>,
    next_order_seq: u64,
    create_overrides: VecDeque<(u16, Value)>,
    cancel_overrides: VecDeque<(u16, Value)>,
    cancel_calls: Vec<Vec<String>>,
    ws_txs: Vec<mpsc::UnboundedSender<WsCommand>>,
    ws_connections: usize,
    post_subscribe_ws_frames: Vec<Value>,
}

enum WsCommand {
    Send(Value),
    Ping(std::sync::mpsc::Sender<()>),
    Close,
}

struct FakeCoinbase {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeState>>,
    _runtime: std::thread::JoinHandle<()>,
}

impl FakeCoinbase {
    fn start() -> Self {
        let state = Arc::new(Mutex::new(FakeState {
            product: Some(json!({
                "product_id": PRODUCT_ID,
                "base_currency_id": "MON",
                "quote_currency_id": "USD",
                "product_type": "SPOT",
                "quote_increment": "0.000001",
                "base_increment": "1",
                "base_min_size": "10",
                "base_max_size": "1000000",
                "quote_min_size": "1",
                "quote_max_size": "10000000",
                "status": "online",
                "is_disabled": false,
                "trading_disabled": false,
                "cancel_only": false,
                "view_only": false,
            })),
            accounts: vec![
                json!({
                    "uuid": "acc-mon",
                    "currency": "MON",
                    "available_balance": { "value": "1000", "currency": "MON" },
                    "hold": { "value": "0", "currency": "MON" }
                }),
                json!({
                    "uuid": "acc-usd",
                    "currency": "USD",
                    "available_balance": { "value": "5000", "currency": "USD" },
                    "hold": { "value": "0", "currency": "USD" }
                }),
            ],
            ..FakeState::default()
        }));

        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel::<(SocketAddr, SocketAddr)>(1);
        let state_bg = Arc::clone(&state);
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let rest_addr = rest_listener.local_addr().unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                addr_tx.send((rest_addr, ws_addr)).unwrap();

                let rest_state = Arc::clone(&state_bg);
                tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = rest_listener.accept().await else {
                            break;
                        };
                        let s = Arc::clone(&rest_state);
                        tokio::spawn(handle_http(stream, s));
                    }
                });

                loop {
                    let Ok((stream, _)) = ws_listener.accept().await else {
                        break;
                    };
                    let s = Arc::clone(&state_bg);
                    tokio::spawn(handle_ws(stream, s));
                }
            });
        });
        let (rest_addr, ws_addr) = addr_rx.recv().unwrap();
        Self {
            rest_url: format!("http://{rest_addr}"),
            ws_url: format!("ws://{ws_addr}"),
            state,
            _runtime: handle,
        }
    }

    fn config(&self) -> CoinbaseLiveConfig {
        CoinbaseLiveConfig {
            instrument: InstrumentId::from(INSTRUMENT),
            product_id: PRODUCT_ID.to_owned(),
            tick_size: 0.000001,
            rest_url: self.rest_url.clone(),
            websocket_url: self.ws_url.clone(),
            api_key_name: "organizations/test/apiKeys/key-1".to_owned(),
            private_key: STANDARD.encode([0x55u8; 32]),
        }
    }

    fn connect(&self) -> Result<crate::WorkerVenue, monte_execution::ExecutionError> {
        let cfg = self.config();
        let signer = CoinbaseSigner::new(&cfg.api_key_name, &cfg.private_key).unwrap();
        spawn_live_venue_with(
            cfg,
            signer,
            RecoveryLimits {
                reconnect: Duration::from_secs(5),
                settle: Duration::from_millis(300),
                poll: Duration::from_millis(50),
            },
        )
    }

    fn push_ws(&self, msg: Value) {
        let state = self.state.lock().unwrap();
        if let Some(tx) = state.ws_txs.last() {
            let _ = tx.send(WsCommand::Send(msg));
        }
    }

    // Settlement emits the terminal event before the final balance read and
    // command drain. With a matching balance, the next frame is handled by
    // the resumed session. Wait for it before submitting another order.
    fn wait_for_pong(&self) {
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let state = self.state.lock().unwrap();
            let socket = state.ws_txs.last().unwrap();
            socket.send(WsCommand::Ping(tx)).unwrap();
        }
        rx.recv_timeout(Duration::from_secs(5))
            .expect("no pong after recovery");
    }

    fn close_ws(&self) {
        let state = self.state.lock().unwrap();
        if let Some(tx) = state.ws_txs.last() {
            let _ = tx.send(WsCommand::Close);
        }
    }

    fn set_base_balance(&self, amount: &str) {
        let mut state = self.state.lock().unwrap();
        state.accounts[0]["available_balance"]["value"] = json!(amount);
    }
}

async fn handle_http(mut stream: tokio::net::TcpStream, state: Arc<Mutex<FakeState>>) {
    let mut buf = vec![0u8; 65536];
    let n = match stream.read(&mut buf).await {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let mut lines = req.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path_and_query = parts.next().unwrap_or("");
    let (path, query) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let body_str = req.split("\r\n\r\n").nth(1).unwrap_or("");

    let (status, resp_json): (u16, Value) = match (method, path) {
        ("GET", p) if p.starts_with("/api/v3/brokerage/products/") => {
            let s = state.lock().unwrap();
            match &s.product {
                Some(prod) => (200, prod.clone()),
                None => (404, json!({"error": "NOT_FOUND"})),
            }
        }
        ("GET", "/api/v3/brokerage/accounts") => {
            let s = state.lock().unwrap();
            (200, json!({"accounts": s.accounts, "has_next": false}))
        }
        ("GET", "/api/v3/brokerage/orders/historical/batch") => {
            let s = state.lock().unwrap();
            let filter_statuses: Vec<&str> = query
                .split('&')
                .filter_map(|kv| kv.strip_prefix("order_status="))
                .collect();
            if filter_statuses.len() > 1 && filter_statuses.contains(&"OPEN") {
                (
                    400,
                    json!({"error": "INVALID_ARGUMENT", "message": "Cannot pair OPEN orders with other order types"}),
                )
            } else {
                let filter_product: Option<&str> = query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("product_ids="));
                let orders: Vec<Value> = s
                    .orders
                    .values()
                    .filter(|o| {
                        (filter_statuses.is_empty()
                            || filter_statuses.iter().any(|st| *st == o.status))
                            && filter_product.is_none_or(|pid| pid == o.product_id)
                    })
                    .map(|o| {
                        json!({
                            "order_id": o.order_id,
                            "client_order_id": o.client_order_id,
                            "product_id": o.product_id,
                            "side": o.side,
                            "status": o.status,
                            "filled_size": o.filled_size,
                            "average_filled_price": o.avg_price,
                            "total_fees": o.total_fees,
                            "last_fill_time": Value::Null,
                        })
                    })
                    .collect();
                (200, json!({"orders": orders, "has_next": false}))
            }
        }
        ("GET", p) if p.starts_with("/api/v3/brokerage/orders/historical/") => {
            let id = p.trim_start_matches("/api/v3/brokerage/orders/historical/");
            let s = state.lock().unwrap();
            match s.orders.get(id) {
                Some(o) => (
                    200,
                    json!({
                        "order": {
                            "order_id": o.order_id,
                            "client_order_id": o.client_order_id,
                            "product_id": o.product_id,
                            "side": o.side,
                            "status": o.status,
                            "filled_size": o.filled_size,
                            "average_filled_price": o.avg_price,
                            "total_fees": o.total_fees,
                            "last_fill_time": Value::Null,
                        }
                    }),
                ),
                None => (404, json!({"error": "NOT_FOUND"})),
            }
        }
        ("POST", "/api/v3/brokerage/orders") => {
            let req_body: Value = serde_json::from_str(body_str).unwrap_or(Value::Null);
            let mut s = state.lock().unwrap();
            if let Some(override_resp) = s.create_overrides.pop_front() {
                override_resp
            } else {
                s.next_order_seq += 1;
                let oid = format!("cb-oid-{}", s.next_order_seq);
                let cid = req_body["client_order_id"]
                    .as_str()
                    .unwrap_or("")
                    .to_owned();
                let pid = req_body["product_id"].as_str().unwrap_or("").to_owned();
                let side = req_body["side"].as_str().unwrap_or("BUY").to_owned();
                s.orders.insert(
                    oid.clone(),
                    FakeOrder {
                        order_id: oid.clone(),
                        client_order_id: cid.clone(),
                        product_id: pid.clone(),
                        side: side.clone(),
                        status: "OPEN".to_owned(),
                        filled_size: "0".to_owned(),
                        avg_price: "0".to_owned(),
                        total_fees: "0".to_owned(),
                    },
                );
                (
                    200,
                    json!({
                        "success": true,
                        "success_response": {
                            "order_id": oid,
                            "product_id": pid,
                            "side": side,
                            "client_order_id": cid,
                        }
                    }),
                )
            }
        }
        ("POST", "/api/v3/brokerage/orders/batch_cancel") => {
            let req_body: Value = serde_json::from_str(body_str).unwrap_or(Value::Null);
            let ids: Vec<String> = req_body["order_ids"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let mut s = state.lock().unwrap();
            s.cancel_calls.push(ids.clone());
            if let Some(override_resp) = s.cancel_overrides.pop_front() {
                override_resp
            } else {
                let mut results = Vec::new();
                for id in ids {
                    if let Some(o) = s.orders.get_mut(&id) {
                        if o.status == "OPEN" || o.status == "PENDING" {
                            o.status = "CANCELLED".to_owned();
                            results.push(
                                json!({"success": true, "failure_reason": "", "order_id": id}),
                            );
                        } else if o.status == "FILLED" {
                            results.push(json!({
                                "success": false,
                                "failure_reason": "ORDER_ALREADY_FILLED",
                                "order_id": id
                            }));
                        } else {
                            results.push(json!({
                                "success": false,
                                "failure_reason": "ORDER_NOT_FOUND",
                                "order_id": id
                            }));
                        }
                    } else {
                        results.push(json!({
                            "success": false,
                            "failure_reason": "ORDER_NOT_FOUND",
                            "order_id": id
                        }));
                    }
                }
                (200, json!({"results": results}))
            }
        }
        _ => (404, json!({"error": "UNKNOWN_ENDPOINT"})),
    };

    let body = resp_json.to_string();
    let status_text = match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        _ => "Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {status_text}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn handle_ws(stream: tokio::net::TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(mut ws) = accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<WsCommand>();
    {
        let mut s = state.lock().unwrap();
        s.ws_connections += 1;
        s.ws_txs.push(tx);
    }

    // Read subscribe frames and send subscriptions confirmation with seq 0
    // confirming both `user` and `heartbeats`.
    let mut subscribed = false;
    let mut waiting_for_pong: Option<std::sync::mpsc::Sender<()>> = None;
    loop {
        tokio::select! {
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Text(_))) => {
                        if !subscribed {
                            subscribed = true;
                            let confirm = json!({
                                "channel": "subscriptions",
                                "timestamp": "2026-12-06T00:00:00Z",
                                "sequence_num": 0,
                                "events": [{"subscriptions": {
                                    "user": [PRODUCT_ID],
                                    "heartbeats": ["heartbeats"]
                                }}]
                            });
                            let _ = ws.send(Message::Text(confirm.to_string().into())).await;
                            let extra: Vec<Value> = {
                                let mut s = state.lock().unwrap();
                                std::mem::take(&mut s.post_subscribe_ws_frames)
                            };
                            for frame in extra {
                                let _ = ws.send(Message::Text(frame.to_string().into())).await;
                            }
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        if let Some(tx) = waiting_for_pong.take() {
                            let _ = tx.send(());
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
            cmd = rx.recv() => {
                match cmd {
                    Some(WsCommand::Ping(tx)) => {
                        waiting_for_pong = Some(tx);
                        if ws.send(Message::Ping(Default::default())).await.is_err() {
                            break;
                        }
                    }
                    Some(WsCommand::Send(val)) => {
                        if ws.send(Message::Text(val.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    Some(WsCommand::Close) | None => {
                        let _ = ws.send(Message::Close(None)).await;
                        break;
                    }
                }
            }
        }
    }
}

fn wait_events(venue: &mut crate::WorkerVenue, min_count: usize) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut collected = Vec::new();
    while collected.len() < min_count && Instant::now() < deadline {
        collected.extend(venue.poll());
        if collected.len() >= min_count {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    collected
}

fn submit_req(id: &str, side: Side, price: f64, qty: f64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 0,
        internal_order_id: InternalOrderId::from(id),
        actor_id: monte_core::ActorId::from("Quoter:test"),
        instrument: InstrumentId::from(INSTRUMENT),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: qty,
        post_only,
        reference_price: None,
    }
}

fn cancel_req(id: &str, venue_order_id: Option<VenueOrderId>) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 0,
        internal_order_id: InternalOrderId::from(id),
        actor_id: monte_core::ActorId::from("Quoter:test"),
        instrument: InstrumentId::from(INSTRUMENT),
        side: Side::Buy,
        venue_order_id,
    }
}

#[test]
fn startup_cancels_resting_orders_and_refuses_other_products() {
    let fake = FakeCoinbase::start();
    {
        let mut s = fake.state.lock().unwrap();
        s.orders.insert(
            "stale-1".to_owned(),
            FakeOrder {
                order_id: "stale-1".to_owned(),
                client_order_id: "old-c1".to_owned(),
                product_id: PRODUCT_ID.to_owned(),
                side: "BUY".to_owned(),
                status: "OPEN".to_owned(),
                filled_size: "0".to_owned(),
                avg_price: "0".to_owned(),
                total_fees: "0".to_owned(),
            },
        );
    }
    let venue = fake.connect().unwrap();
    assert_eq!(
        fake.state.lock().unwrap().cancel_calls,
        vec![vec!["stale-1"]]
    );
    drop(venue);

    // An open order on another product must refuse startup.
    {
        let mut s = fake.state.lock().unwrap();
        s.orders.insert(
            "other-1".to_owned(),
            FakeOrder {
                order_id: "other-1".to_owned(),
                client_order_id: "other-c1".to_owned(),
                product_id: "BTC-USD".to_owned(),
                side: "BUY".to_owned(),
                status: "OPEN".to_owned(),
                filled_size: "0".to_owned(),
                avg_price: "0".to_owned(),
                total_fees: "0".to_owned(),
            },
        );
    }
    let err = match fake.connect() {
        Ok(_) => panic!("expected startup to refuse order on another product"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("another product BTC-USD"), "{err}");
}

#[test]
fn submit_partial_and_full_fills_with_cumulative_fees_and_cancel() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    // 1. Submit post-only buy 100 MON @ 0.025.
    venue
        .submit(submit_req("ord-1", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    let venue_id = match &events[0] {
        OrderEvent::Accepted {
            internal_order_id,
            venue_order_id,
            ..
        } => {
            assert_eq!(internal_order_id.as_str(), "ord-1");
            venue_order_id.as_str().to_owned()
        }
        other => panic!("expected Accepted, got {other:?}"),
    };

    // 2. Partial fill of 40 MON @ 0.025 with 0.005 USD fee.
    fake.push_ws(json!({
        "channel": "user",
        "timestamp": "2026-12-06T00:00:01Z",
        "sequence_num": 1,
        "events": [{
            "type": "update",
            "orders": [{
                "order_id": venue_id,
                "product_id": PRODUCT_ID,
                "order_side": "BUY",
                "status": "OPEN",
                "cumulative_quantity": "40",
                "leaves_quantity": "60",
                "avg_price": "0.025",
                "filled_value": "1.0",
                "total_fees": "0.005"
            }]
        }]
    }));
    let events = wait_events(&mut venue, 1);
    match &events[0] {
        OrderEvent::Filled {
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert!((quantity - 40.0).abs() < 1e-9);
            assert!((price - 0.025).abs() < 1e-9);
            assert!((fee_quote - 0.005).abs() < 1e-9);
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 3. Cancel remaining 60 MON.
    venue
        .cancel(cancel_req(
            "ord-1",
            Some(VenueOrderId::from(venue_id.as_str())),
        ))
        .unwrap();

    // Wait for cancel HTTP call, then push WS CANCELLED update.
    let deadline = Instant::now() + Duration::from_secs(3);
    while fake.state.lock().unwrap().cancel_calls.is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    fake.push_ws(json!({
        "channel": "user",
        "timestamp": "2026-12-06T00:00:02Z",
        "sequence_num": 2,
        "events": [{
            "type": "update",
            "orders": [{
                "order_id": venue_id,
                "product_id": PRODUCT_ID,
                "order_side": "BUY",
                "status": "CANCELLED",
                "cumulative_quantity": "40",
                "leaves_quantity": "0",
                "avg_price": "0.025",
                "filled_value": "1.0",
                "total_fees": "0.005"
            }]
        }]
    }));
    let events = wait_events(&mut venue, 1);
    assert!(
        matches!(&events[0], OrderEvent::CancelAccepted { .. }),
        "{events:?}"
    );
}

#[test]
fn classifies_local_and_venue_rejects_and_rate_limits() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    // Local reject: off-tick price.
    venue
        .submit(submit_req("bad-price", Side::Buy, 0.0251234, 100.0, true))
        .unwrap();
    // Local reject: below quote_min_size (10 * 0.025 = 0.25 < 1.0).
    venue
        .submit(submit_req("bad-notional", Side::Buy, 0.025, 10.0, true))
        .unwrap();
    let events = wait_events(&mut venue, 2);
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    assert!(matches!(
        &events[1],
        OrderEvent::Rejected {
            reason: RejectReason::BelowMinimumValue(_),
            ..
        }
    ));

    // Venue reject: post-only would cross.
    fake.state.lock().unwrap().create_overrides.push_back((
        200,
        json!({
            "success": false,
            "error_response": {
                "error": "INVALID_LIMIT_PRICE_POST_ONLY",
                "message": "Post only order would cross the book",
                "new_order_failure_reason": "INVALID_LIMIT_PRICE_POST_ONLY"
            }
        }),
    ));
    venue
        .submit(submit_req("cross-1", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));

    // Venue reject: HTTP 429 rate limited.
    fake.state
        .lock()
        .unwrap()
        .create_overrides
        .push_back((429, json!({"error": "RATE_LIMIT", "message": "too fast"})));
    venue
        .submit(submit_req("rl-1", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected {
            reason: RejectReason::RateLimited(_),
            ..
        }
    ));
}

/// An IOC refused for lack of liquidity missed, so it expires. The same
/// refusal of a resting order is a reject.
#[test]
fn an_ioc_refused_for_no_liquidity_expires() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();
    for code in ["INVALID_NO_LIQUIDITY", "PREVIEW_INVALID_NO_LIQUIDITY"] {
        for (order_type, time_in_force) in [
            (OrderType::Ioc, TimeInForce::Ioc),
            (OrderType::Limit, TimeInForce::Ioc),
            (OrderType::Limit, TimeInForce::Gtc),
        ] {
            fake.state.lock().unwrap().create_overrides.push_back((
                200,
                json!({"success": false, "error_response": {"new_order_failure_reason": code}}),
            ));
            let id = format!("{code}-{order_type:?}-{time_in_force:?}");
            let mut order = submit_req(&id, Side::Buy, 0.025, 100.0, false);
            order.order_type = order_type;
            order.time_in_force = time_in_force;
            venue.submit(order).unwrap();
            let events = wait_events(&mut venue, 1);
            let expected = if time_in_force == TimeInForce::Ioc {
                matches!(events.as_slice(), [OrderEvent::Expired { .. }])
            } else {
                matches!(
                    events.as_slice(),
                    [OrderEvent::Rejected {
                        reason: RejectReason::VenueError(_),
                        ..
                    }]
                )
            };
            assert!(expected, "{id}: {events:?}");
        }
    }
}

#[test]
fn recovers_after_websocket_disconnect_and_settles_open_orders() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("ord-rec", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    assert!(matches!(&events[0], OrderEvent::Accepted { .. }));

    // Drop WS connection; recovery should reconnect, cancel resting order,
    // settle it as Expired/CancelAccepted, and confirm base balance (1000).
    fake.close_ws();

    let events = wait_events(&mut venue, 1);
    assert!(
        matches!(
            &events[0],
            OrderEvent::Expired { .. } | OrderEvent::CancelAccepted { .. }
        ),
        "expected terminal event from recovery, got {events:?}"
    );
    assert!(fake.state.lock().unwrap().ws_connections >= 2);
    assert!(venue.check_health().is_ok());

    // After recovery, new orders work normally.
    fake.wait_for_pong();
    venue
        .submit(submit_req("ord-after", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    assert!(matches!(&events[0], OrderEvent::Accepted { .. }));
}

#[test]
fn unknown_fill_is_fatal_and_cancels_open_orders() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("ord-live", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let _ = wait_events(&mut venue, 1);

    // Inject an external order fill we never placed.
    fake.push_ws(json!({
        "channel": "user",
        "timestamp": "2026-12-06T00:00:05Z",
        "sequence_num": 1,
        "events": [{
            "type": "update",
            "orders": [{
                "order_id": "foreign-order-99",
                "client_order_id": "foreign-cid",
                "product_id": PRODUCT_ID,
                "order_side": "BUY",
                "status": "FILLED",
                "cumulative_quantity": "50",
                "avg_price": "0.025",
                "total_fees": "0.01"
            }]
        }]
    }));

    let deadline = Instant::now() + Duration::from_secs(3);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let err = venue.check_health().unwrap_err().to_string();
    assert!(err.contains("did not place"), "{err}");

    // Verify fatal handler cancelled our open order.
    let deadline = Instant::now() + Duration::from_secs(3);
    while fake.state.lock().unwrap().cancel_calls.is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!fake.state.lock().unwrap().cancel_calls.is_empty());
}

#[test]
fn balance_mismatch_on_recovery_is_fatal() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    // Mutate account balance externally without any fill, then disconnect.
    fake.set_base_balance("1500");
    fake.close_ws();

    let deadline = Instant::now() + Duration::from_secs(5);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(30));
    }
    let err = venue.check_health().unwrap_err().to_string();
    // The deadline can also interrupt the last read. With no orders open, only
    // the account can be what is left unresolved.
    assert!(
        err.contains("balance is 1500") || err.contains("recovery deadline exceeded"),
        "{err}"
    );
}

/// The HTTP client returns only with the response, so `send_done_ts` stays
/// empty; the response still times the answer.
#[test]
fn a_rest_send_leaves_send_done_ts_empty() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();
    venue
        .submit(submit_req("timed", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Unmeasured,
    );
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    // 1. Local reject (unsent -> default timing).
    venue
        .submit(submit_req("t-local", Side::Buy, 0.0251234, 100.0, true))
        .unwrap();
    // 2. Sent & accepted submit (has send_start_ts, no send_done_ts).
    venue
        .submit(submit_req("t-sent", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    // 3. Unsupported replace (unsent -> default timing).
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("t-sent", None),
            submit: submit_req("t-rep", Side::Buy, 0.026, 100.0, true),
        })
        .unwrap();
    // 4. Local cancel reject (unknown order -> default timing).
    venue.cancel(cancel_req("t-missing", None)).unwrap();

    // Wait for t-sent accept, then send a real cancel for it. The replace is
    // answered with two events, so the accept can be the fifth.
    let evs = crate::worker::wait_for_events(&mut venue, |events| {
        events
            .iter()
            .any(|event| matches!(event, OrderEvent::Accepted { .. }))
    });
    let venue_id = evs
        .iter()
        .find_map(|e| match e {
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } if internal_order_id.as_str() == "t-sent" => Some(venue_order_id.clone()),
            _ => None,
        })
        .expect("t-sent accepted");
    venue.cancel(cancel_req("t-sent", Some(venue_id))).unwrap();

    crate::worker::assert_send_timings_unordered(
        &mut venue,
        crate::worker::WriteTime::Unmeasured,
        [
            ("t-local", false),
            ("t-sent", true),
            ("t-rep", false),
            ("t-missing", false),
            ("t-sent", true),
        ],
    );
}

#[test]
fn multi_fill_cumulative_deltas_and_full_fill_terminal_state() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("mf-1", Side::Buy, 0.025, 100.0, false))
        .unwrap();
    let evs = wait_events(&mut venue, 1);
    let venue_id = match &evs[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };

    // First partial fill: 40 @ 0.025, cumulative fee 0.005.
    fake.push_ws(json!({
        "channel": "user",
        "timestamp": "2026-12-06T00:00:01Z",
        "sequence_num": 1,
        "events": [{
            "type": "update",
            "orders": [{
                "order_id": venue_id,
                "client_order_id": "",
                "product_id": PRODUCT_ID,
                "status": "OPEN",
                "cumulative_quantity": "40",
                "avg_price": "0.025",
                "filled_value": "1.0",
                "total_fees": "0.005",
            }]
        }]
    }));
    // Second fill completes order: cum 100, filled_value 2.512 (delta 60 @ 0.0252), cum fee 0.015.
    fake.push_ws(json!({
        "channel": "user",
        "timestamp": "2026-12-06T00:00:02Z",
        "sequence_num": 2,
        "events": [{
            "type": "update",
            "orders": [{
                "order_id": venue_id,
                "client_order_id": "",
                "product_id": PRODUCT_ID,
                "status": "FILLED",
                "cumulative_quantity": "100",
                "avg_price": "0.02512",
                "filled_value": "2.512",
                "total_fees": "0.015",
            }]
        }]
    }));

    let fills = wait_events(&mut venue, 2);
    match &fills[0] {
        OrderEvent::Filled {
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert!((quantity - 40.0).abs() < 1e-9);
            assert!((price - 0.025).abs() < 1e-9);
            assert!((fee_quote - 0.005).abs() < 1e-9);
            assert!(!left_book);
        }
        other => panic!("expected first partial fill, got {other:?}"),
    }
    match &fills[1] {
        OrderEvent::Filled {
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert!((quantity - 60.0).abs() < 1e-9);
            assert!((price - 0.0252).abs() < 1e-9);
            assert!((fee_quote - 0.010).abs() < 1e-9);
            assert!(*left_book);
        }
        other => panic!("expected second full fill, got {other:?}"),
    }
}

#[test]
fn ioc_order_and_shutdown_cancel_behave_as_expected() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    // Post-only + IOC is rejected locally.
    let mut bad_ioc = submit_req("ioc-bad", Side::Buy, 0.025, 100.0, true);
    bad_ioc.time_in_force = TimeInForce::Ioc;
    venue.submit(bad_ioc).unwrap();

    // Valid IOC (post_only=false), as `OrderManager` builds a strategy's, is
    // sent and accepted.
    let mut good_ioc = submit_req("ioc-ok", Side::Buy, 0.025, 100.0, false);
    good_ioc.order_type = OrderType::Ioc;
    good_ioc.time_in_force = TimeInForce::Ioc;
    venue.submit(good_ioc).unwrap();

    let evs = wait_events(&mut venue, 2);
    assert!(evs.iter().any(|e| matches!(
        e,
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::InvalidOrder(_),
            ..
        } if internal_order_id.as_str() == "ioc-bad"
    )));
    let ioc_venue_id = evs
        .iter()
        .find_map(|e| match e {
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } if internal_order_id.as_str() == "ioc-ok" => Some(venue_order_id.as_str().to_owned()),
            _ => None,
        })
        .expect("ioc-ok accepted");

    // Resting order left open when venue is dropped -> shutdown cancels it.
    venue
        .submit(submit_req("rest-1", Side::Sell, 0.030, 100.0, true))
        .unwrap();
    let rest_evs = wait_events(&mut venue, 1);
    let rest_venue_id = match &rest_evs[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };

    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        let cancels = fake.state.lock().unwrap().cancel_calls.clone();
        if cancels.iter().any(|b| b.contains(&rest_venue_id)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let cancels = fake.state.lock().unwrap().cancel_calls.clone();
    assert!(
        cancels.iter().any(|b| b.contains(&rest_venue_id)),
        "expected shutdown cancel of {rest_venue_id} (ioc={ioc_venue_id}), got {cancels:?}"
    );
}

#[test]
fn recovery_advances_sequence_across_idle_heartbeats_without_reconnecting() {
    let fake = FakeCoinbase::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("idle-ord", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let evs = wait_events(&mut venue, 1);
    let venue_id = match &evs[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };

    // First recovery batch_cancel returns success without yet transitioning the
    // order to CANCELLED, forcing recovery into `idle()` for one poll while a
    // heartbeat (sequence_num=1) arrives on the reconnected WebSocket.
    {
        let mut s = fake.state.lock().unwrap();
        s.cancel_overrides.push_back((
            200,
            json!({"results": [{"success": true, "failure_reason": "", "order_id": venue_id}]}),
        ));
        s.post_subscribe_ws_frames.push(json!({
            "channel": "heartbeats",
            "timestamp": "2026-12-06T00:00:01Z",
            "sequence_num": 1,
            "events": [{"current_time": "2026-12-06T00:00:01Z", "heartbeat_counter": "1"}]
        }));
    }

    fake.close_ws();

    let settled = wait_events(&mut venue, 1);
    assert!(
        matches!(
            &settled[0],
            OrderEvent::Expired { .. } | OrderEvent::CancelAccepted { .. }
        ),
        "expected settled order event, got {settled:?}"
    );
    assert_eq!(fake.state.lock().unwrap().ws_connections, 2);

    // Send the next heartbeat (sequence_num=2) on the resumed session. If
    // recovery had not advanced expected_seq from 1 -> 2 while idling, this
    // would trigger a spurious sequence-gap reconnect (ws_connections == 3).
    fake.push_ws(json!({
        "channel": "heartbeats",
        "timestamp": "2026-12-06T00:00:02Z",
        "sequence_num": 2,
        "events": [{"current_time": "2026-12-06T00:00:02Z", "heartbeat_counter": "2"}]
    }));

    // Wait for the heartbeat to be processed on the resumed connection.
    fake.wait_for_pong();
    venue
        .submit(submit_req("after-idle", Side::Buy, 0.025, 100.0, true))
        .unwrap();
    let after = wait_events(&mut venue, 1);
    assert!(matches!(&after[0], OrderEvent::Accepted { .. }));
    assert_eq!(
        fake.state.lock().unwrap().ws_connections,
        2,
        "recovery should not trigger a second spurious reconnect"
    );
}

fn sent_order() -> super::orders::CoinbaseOrders {
    let units = super::units::MarketUnits {
        product_id: PRODUCT_ID.into(),
        base_currency: "MON".into(),
        quote_currency: "USD".into(),
        quote_increment: 0.01,
        price_decimals: 2,
        base_increment: 1.,
        size_decimals: 0,
        base_min_size: None,
        base_max_size: None,
        quote_min_size: None,
        quote_max_size: None,
    };
    let mut orders = super::orders::CoinbaseOrders::new(INSTRUMENT.into(), units, 0, 0.);
    orders
        .prepare_submit(submit_req("test", Side::Buy, 1., 3., false), 0)
        .unwrap();
    orders
}

#[test]
fn generated_native_recovery_history() {
    use crate::{
        recovery::{generated, native::Recovery},
        worker::Stamp,
    };
    for schedule in generated::schedules() {
        let mut orders = sent_order();
        let client = orders.open_orders().pop().unwrap().1;
        let mut recovery = Recovery::new(
            "Coinbase",
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            false,
        )
        .unwrap();
        schedule.replay_cumulative(1., |page| {
            if page.reconnect && !orders.ledger.settled() {
                recovery.interrupt(page);
            }
            let mut events = vec![];
            for (status, total, time) in page
                .trades()
                .map(|id| ("OPEN", id, id))
                .chain(page.cancellations().map(|_| ("CANCELLED", 2, 3)))
            {
                let row = super::orders::WsUserOrder {
                    order_id: "O".into(),
                    client_order_id: client.clone(),
                    status: status.into(),
                    cumulative_quantity: total.to_string(),
                    avg_price: "1".into(),
                    ..Default::default()
                };
                events.extend(orders.apply_order_update(&row, Stamp::Venue(time)).unwrap());
            }
            (
                events.into_iter().map(|e| e.event).collect(),
                orders.ledger.settled(),
            )
        });
        assert!(recovery.live_orders_ready(&orders.ledger).unwrap());
        assert!(
            recovery
                .balance(
                    Default::default(),
                    "MON",
                    Ok(2.),
                    orders.expected_base_balance(),
                    1e-10,
                    false
                )
                .unwrap()
        );
        recovery.drained().unwrap();
    }
}

#[test]
fn invalid_cumulative_quantity_cannot_change_balance_or_close_order() {
    for quantity in ["4", "1.5", "NaN", "invalid", "-1"] {
        let mut orders = sent_order();
        let row = super::orders::WsUserOrder {
            order_id: "O".into(),
            client_order_id: orders.open_orders().pop().unwrap().1,
            status: "CANCELLED".into(),
            cumulative_quantity: quantity.into(),
            ..Default::default()
        };
        assert!(
            orders
                .apply_order_update(&row, crate::worker::Stamp::Local(1))
                .is_err()
        );
        assert_eq!(orders.expected_base_balance(), 0.);
        assert!(!orders.ledger.settled());
    }
}

#[test]
fn late_terminal_report_cannot_add_a_fill_after_cancellation() {
    use crate::worker::Stamp;
    let mut orders = sent_order();
    let mut row = super::orders::WsUserOrder {
        order_id: "O".into(),
        client_order_id: orders.open_orders().pop().unwrap().1,
        status: "CANCELLED".into(),
        cumulative_quantity: "1".into(),
        ..Default::default()
    };
    orders.apply_order_update(&row, Stamp::Local(1)).unwrap();
    row.cumulative_quantity = "2".into();
    assert!(orders.apply_order_update(&row, Stamp::Local(2)).is_err());
    assert_eq!(orders.expected_base_balance(), 1.);
}

/// The name and error of each event the last sweep logs, for orders `known`.
fn final_sweep_events(
    fake: &FakeCoinbase,
    rest_url: &str,
    known: &[&str],
) -> Vec<(String, String)> {
    let recording = crate::events::recording::Recording::start();
    let config = fake.config();
    let signer = CoinbaseSigner::new(&config.api_key_name, &config.private_key).unwrap();
    let rest = Rest::new(rest_url, signer).unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(cancel_all_resting(
            &rest,
            PRODUCT_ID,
            known.iter().map(|id| (*id).to_owned()).collect(),
        ));
    recording
        .take()
        .into_iter()
        .map(|mut event| {
            (
                event.remove("event").unwrap(),
                event.remove("error").unwrap(),
            )
        })
        .collect()
}

/// Nothing tries again after the second round, so an order refused there is
/// left resting, unless it was refused because it had already ended.
#[test]
fn a_cancel_refused_in_the_last_round_is_logged_as_left_resting() {
    for (last, left_resting) in [("INTERNAL_ERROR", true), ("ORDER_ALREADY_FILLED", false)] {
        let fake = FakeCoinbase::start();
        {
            let mut state = fake.state.lock().unwrap();
            state.orders.insert(
                "a".to_owned(),
                FakeOrder {
                    order_id: "a".to_owned(),
                    client_order_id: "c".to_owned(),
                    product_id: PRODUCT_ID.to_owned(),
                    side: "BUY".to_owned(),
                    status: "OPEN".to_owned(),
                    filled_size: "0".to_owned(),
                    avg_price: "0".to_owned(),
                    total_fees: "0".to_owned(),
                },
            );
            for reason in ["INTERNAL_ERROR", last] {
                let result = json!({"success": false, "failure_reason": reason, "order_id": "a"});
                state
                    .cancel_overrides
                    .push_back((200, json!({"results": [result]})));
            }
        }
        let events = final_sweep_events(&fake, &fake.rest_url, &[]);
        let mut expected = vec![("strategy.order.cancel_failed", "INTERNAL_ERROR")];
        if left_resting {
            expected.push(("strategy.order.left_resting", "a: INTERNAL_ERROR"));
        }
        let events: Vec<_> = events.iter().map(|(a, b)| (&**a, &**b)).collect();
        assert_eq!(events, expected);
    }
}

/// With no order IDs of our own, a failed listing ends the sweep at once.
#[test]
fn a_sweep_that_cannot_list_orders_is_logged_as_left_resting() {
    let fake = FakeCoinbase::start();
    let refused = "http://127.0.0.1:1";
    let names = |known: &[&str]| -> Vec<String> {
        let events = final_sweep_events(&fake, refused, known);
        events.into_iter().map(|(name, _)| name).collect()
    };
    assert_eq!(names(&[]), ["strategy.order.left_resting"]);
    // The known order is tried, then the second listing fails too.
    assert_eq!(
        names(&["a"]),
        [
            "strategy.order.cancel_failed",
            "strategy.order.cancel_failed",
            "strategy.order.left_resting",
        ]
    );
}
