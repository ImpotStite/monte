use super::live::{TravixLiveConfig, spawn_live_venue_with};
use super::orders::recovery::Recovery;
use super::signing::TravixSigner;
use super::{DEFINITION_SCHEMA_VERSION, MarketDefinition};
use crate::live_session::RecoveryLimits;
use crate::recovery::Step;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const TEST_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

fn btc_def() -> MarketDefinition {
    MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "TRAVIX.BTCUSDCP".into(),
        pair_id: 1,
        venue_symbol: "BTC-USDC".into(),
        base: "BTC".into(),
        quote: "USDC".into(),
        price_tick: "0.1".into(),
        quantity_step: "0.0001".into(),
        min_quantity: Some("0.001".into()),
        max_quantity: Some("15".into()),
        min_notional: Some("50".into()),
        max_leverage: Some(100),
        default_leverage: Some(20),
    }
}

#[derive(Default)]
struct FakeState {
    account: Option<crate::recovery_conformance::Account>,
    next_order_id: u64,
    position_reads: usize,
    delay_after_gateway_error: bool,
    delay_visible_order: Option<Duration>,
    fail_first_trade_read: bool,
    cancel_during_recovery: bool,
    lag_trade: bool,
    history: Vec<Value>,
    history_reads: usize,
    fail_history: bool,
    stall_history: bool,
    hidden_order: Option<(String, Value)>,
    open_orders: HashMap<String, Value>,
    trades: Vec<Value>,
    positions: Vec<Value>,
    canceled_ids: Vec<String>,
    reject_next_submit: Option<(i64, String)>,
    ws_tx: Option<mpsc::UnboundedSender<WsControl>>,
    connects: usize,
    /// Apply submits, or cancels, but hold back the replies.
    hold_submits: bool,
    hold_cancels: bool,
    held_submits: usize,
    held_cancels: usize,
    /// Trade reads to answer without the newest trade.
    lagging_reads: usize,
    /// Refuse cancels of these orders, with this code and message.
    refuse_cancels: HashMap<String, (i64, &'static str)>,
    fail_open_orders: bool,
    trade_reads: usize,
    hang_trade_reads: bool,
}

enum WsControl {
    Send(String),
    Drop,
}

struct FakeTravixServer {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeState>>,
    _shutdown: std::sync::mpsc::Sender<()>,
}

impl FakeTravixServer {
    fn start(initial_state: FakeState) -> Self {
        let state = Arc::new(Mutex::new(initial_state));
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel::<()>();
        let thread_state = Arc::clone(&state);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let rest_addr = rest_listener.local_addr().unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                let _ = addr_tx.send((rest_addr, ws_addr));

                let rest_state = Arc::clone(&thread_state);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = rest_listener.accept().await {
                        let s = Arc::clone(&rest_state);
                        tokio::spawn(handle_http(stream, s));
                    }
                });

                let ws_state = Arc::clone(&thread_state);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = ws_listener.accept().await {
                        let s = Arc::clone(&ws_state);
                        tokio::spawn(handle_ws(stream, s));
                    }
                });

                while matches!(
                    shutdown_rx.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Empty)
                ) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            });
        });
        let (rest_addr, ws_addr) = addr_rx.recv().unwrap();
        Self {
            rest_url: format!("http://{rest_addr}"),
            ws_url: format!("ws://{ws_addr}/ws"),
            state,
            _shutdown: shutdown_tx,
        }
    }

    fn push_ws(&self, payload: Value) {
        let tx = self
            .state
            .lock()
            .unwrap()
            .ws_tx
            .clone()
            .expect("ws connected");
        let _ = tx.send(WsControl::Send(payload.to_string()));
    }

    fn drop_ws(&self) {
        let tx = self
            .state
            .lock()
            .unwrap()
            .ws_tx
            .clone()
            .expect("ws connected");
        let _ = tx.send(WsControl::Drop);
    }
}

async fn handle_ws(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let _ = ws
        .send(Message::Text(
            json!({"type": "welcome", "message": "connected"})
                .to_string()
                .into(),
        ))
        .await;
    let (tx, mut rx) = mpsc::unbounded_channel::<WsControl>();
    {
        let mut st = state.lock().unwrap();
        st.ws_tx = Some(tx);
        st.connects += 1;
    }

    loop {
        tokio::select! {
            ctrl = rx.recv() => {
                match ctrl {
                    Some(WsControl::Send(text)) => {
                        if ws.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    Some(WsControl::Drop) | None => {
                        let _ = ws.close(None).await;
                        break;
                    }
                }
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(v) = serde_json::from_str::<Value>(&text) {
                            match v.get("type").and_then(Value::as_str) {
                                Some("auth") => {
                                    let _ = ws.send(Message::Text(
                                        json!({"type": "authenticated"}).to_string().into()
                                    )).await;
                                }
                                Some("ping") => {
                                    let _ = ws.send(Message::Text(
                                        json!({"type": "pong"}).to_string().into()
                                    )).await;
                                }
                                _ => {}
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

async fn handle_http(mut stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let mut buf = vec![0u8; 65536];
    let n = match stream.read(&mut buf).await {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req_str = String::from_utf8_lossy(&buf[..n]);
    let mut lines = req_str.split("\r\n");
    let first_line = lines.next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let path = target.split('?').next().unwrap_or(target);
    let body_str = req_str.split("\r\n\r\n").nth(1).unwrap_or("");

    if method == "GET" && path == "/api/v1/order" {
        if state.lock().unwrap().fail_open_orders {
            return; // Drop the HTTP reply.
        }
        let delay = {
            let mut st = state.lock().unwrap();
            if st.open_orders.is_empty() {
                None
            } else {
                st.delay_visible_order.take()
            }
        };
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
    }
    if method == "GET" && path == "/api/v1/order/history" {
        let stall = {
            let mut st = state.lock().unwrap();
            st.history_reads += 1;
            st.stall_history
        };
        if stall {
            std::future::pending::<()>().await;
        }
    }
    // Deliver the cancellation after the open snapshot, before the trade reply.
    if method == "GET" && path == "/api/v1/order/trades" {
        let sent = {
            let mut st = state.lock().unwrap();
            if st.cancel_during_recovery && st.open_orders.remove("9001").is_some() {
                let frame = json!({
                    "type": "channel_data", "channel": "v1_orders/42",
                    "contents": {"order_id": "9001", "pair_id": 1, "status": 3,
                        "filled_quantity": if st.trades.is_empty() { "0" } else { "0.001" }}
                });
                st.ws_tx
                    .as_ref()
                    .unwrap()
                    .send(WsControl::Send(frame.to_string()))
                    .unwrap();
                true
            } else {
                false
            }
        };
        if sent {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    if path == "/api/v1/order/trades" && state.lock().unwrap().hang_trade_reads {
        std::future::pending::<()>().await;
    }
    let (status, resp_body) = match (method, path) {
        ("POST", "/api/v1/auth/nonce") => (
            "200 OK",
            json!({
                "error": {"code": 1, "message": ""},
                "nonce": "test_nonce_12345678"
            }),
        ),
        ("POST", "/api/v1/auth/connect") => (
            "200 OK",
            json!({
                "error": {"code": 1, "message": ""},
                "token": "fake-jwt-token",
                "user_id": 42,
                "sub_account_id": "1001",
                "expire_time": 1_900_000_000_000i64
            }),
        ),
        ("GET", "/api/v1/order") => {
            let mut st = state.lock().unwrap();
            if let Some(account) = &mut st.account {
                if account.fail_read() {
                    return; // Close before sending the snapshot.
                }
                st.open_orders = account.snapshot().map(|(id, client)| (id.clone(), json!({
                    "orderId": id, "clientOrderId": client, "pairName": "BTC-USDC",
                    "contractPairId": 1, "side": 1, "price": "50000", "quantity": "0.002",
                    "filledQuantity": "0", "status": 0
                }))).into_iter().collect();
            }
            let orders: Vec<Value> = st.open_orders.values().cloned().collect();
            if let Some((id, order)) = st.hidden_order.take() {
                st.open_orders.insert(id, order);
            }
            (
                "200 OK",
                json!({
                    "error": {"code": 1, "message": ""},
                    "orders": orders,
                    "total": orders.len()
                }),
            )
        }
        ("POST", "/api/v1/order") => {
            let body: Value = serde_json::from_str(body_str).unwrap_or(Value::Null);
            let mut st = state.lock().unwrap();
            if let Some((code, msg)) = st.reject_next_submit.take() {
                (
                    if code == 401 {
                        "401 Unauthorized"
                    } else {
                        "200 OK"
                    },
                    json!({
                        "error": {"code": code, "message": msg}
                    }),
                )
            } else {
                st.next_order_id += 1;
                let oid = format!("{}", 9000 + st.next_order_id);
                let cid = body
                    .get("client_order_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let open_rec = json!({
                    "orderId": oid,
                    "clientOrderId": cid,
                    "pairName": body.get("pair_name").and_then(Value::as_str).unwrap_or("BTC-USDC"),
                    "contractPairId": 1,
                    "side": body.get("side").and_then(Value::as_i64).unwrap_or(1),
                    "price": body.get("price").and_then(Value::as_str).unwrap_or("0"),
                    "quantity": body.get("quantity").and_then(Value::as_str).unwrap_or("0"),
                    "filledQuantity": "0",
                    "status": 0
                });
                if let Some(account) = &mut st.account {
                    if let Some((id, _)) = account.place(oid, cid) {
                        let trade = json!({
                            "trade_id": "777", "order_id": id, "pair_name": "BTC-USDC",
                            "price": "50000", "quantity": "0.002", "actual_fee": "0",
                            "actual_rebate": "0", "created_at": 1_765_490_002_000i64
                        });
                        st.trades.push(trade);
                        st.positions =
                            vec![json!({"pair_name": "BTC-USDC", "side": 1, "quantity": "0.002"})];
                    }
                    (
                        "502 Bad Gateway",
                        json!({"error": {"code": 502, "message": "gateway"}}),
                    )
                } else if st.delay_after_gateway_error {
                    if st.cancel_during_recovery {
                        st.trades.push(json!({
                            "trade_id": "partial", "order_id": oid, "client_order_id": cid,
                            "pair_name": "BTC-USDC", "price": "50000", "quantity": "0.001",
                            "actual_fee": "0.01", "actual_rebate": "0"
                        }));
                        st.positions
                            .push(json!({"pair_name": "BTC-USDC", "side": 1, "quantity": "0.001"}));
                    }
                    st.hidden_order = Some((oid, open_rec));
                    (
                        "502 Bad Gateway",
                        json!({"error": {"code": 502, "message": "gateway"}}),
                    )
                } else {
                    st.open_orders.insert(oid.clone(), open_rec);
                    (
                        "200 OK",
                        json!({
                            "error": {"code": 1, "message": ""},
                            "order_id": oid,
                            "client_order_id": cid,
                            "status": "NEW"
                        }),
                    )
                }
            }
        }
        ("DELETE", p) if p.starts_with("/api/v1/order/") => {
            let oid = p.trim_start_matches("/api/v1/order/").to_string();
            let mut st = state.lock().unwrap();
            if let Some(account) = &mut st.account
                && account.cancel(&oid, false)
            {
                if !account.open {
                    st.history.push(json!({
                        "orderId": oid, "pairName": "BTC-USDC", "status": 3, "filledQuantity": "0"
                    }));
                }
                return; // Drop the HTTP reply.
            }
            st.canceled_ids.push(oid.clone());
            let refusal = st.refuse_cancels.get(&oid).copied();
            if refusal.is_none() && !st.cancel_during_recovery {
                st.open_orders.remove(&oid);
            }
            (
                "200 OK",
                json!({
                    "error": {"code": refusal.map_or(1, |r| r.0),
                        "message": refusal.map_or("", |r| r.1)},
                    "order_id": oid,
                    "status": "CANCELED"
                }),
            )
        }
        ("GET", "/api/v1/order/history") => {
            let mut st = state.lock().unwrap();
            if st.fail_history {
                return; // Drop the history response without interrupting the private socket.
            }
            (
                "200 OK",
                json!({
                    "error": {"code": 1, "message": ""},
                    "orders": if st.account.as_mut().is_some_and(|a| a.hide_history()) { &[][..] } else { &st.history[..] }
                }),
            )
        }
        ("GET", "/api/v1/order/trades") => {
            let mut st = state.lock().unwrap();
            st.trade_reads += 1;
            if st.lagging_reads > 0 {
                st.lagging_reads -= 1;
                let listed = st.trades.len().saturating_sub(1);
                ("200 OK", json!({"trades": st.trades[..listed]}))
            } else if std::mem::take(&mut st.lag_trade) {
                st.positions
                    .push(json!({"pair_name": "BTC-USDC", "side": 1, "quantity": "0.001"}));
                ("200 OK", json!({"trades":[]}))
            } else if !st.open_orders.is_empty() && std::mem::take(&mut st.fail_first_trade_read) {
                ("503 Service Unavailable", json!({}))
            } else {
                (
                    "200 OK",
                    json!({
                        "error": {"code": 1, "message": ""},
                        "trades": st.trades
                    }),
                )
            }
        }
        ("GET", "/api/v1/position") => {
            let mut st = state.lock().unwrap();
            st.position_reads += 1;
            let positions = st.positions.clone();
            (
                "200 OK",
                json!({
                    "error": {"code": 1, "message": ""},
                    "positions": positions
                }),
            )
        }
        _ => (
            "404 Not Found",
            json!({"error": {"code": 404, "message": "not found"}}),
        ),
    };

    if path.starts_with("/api/v1/order") && matches!(method, "POST" | "DELETE") {
        hold_reply(&state, method == "POST").await;
    }
    let body_bytes = resp_body.to_string();
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_bytes}",
        body_bytes.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn hold_reply(state: &Mutex<FakeState>, submit: bool) {
    let count = |st: &mut FakeState, change: isize| {
        let held = if submit {
            &mut st.held_submits
        } else {
            &mut st.held_cancels
        };
        *held = held.checked_add_signed(change).unwrap();
    };
    count(&mut state.lock().unwrap(), 1);
    loop {
        {
            let st = state.lock().unwrap();
            if !(if submit {
                st.hold_submits
            } else {
                st.hold_cancels
            }) {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    count(&mut state.lock().unwrap(), -1);
}

fn wait_events(
    venue: &mut crate::WorkerVenue,
    min: usize,
) -> Vec<monte_execution::TimedOrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut out = Vec::new();
    while out.len() < min && Instant::now() < deadline {
        out.extend(venue.poll_with_timing());
        if out.len() < min {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    out
}

fn submit_req(id: &str, side: Side, price: f64, qty: f64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("test"),
        instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: qty,
        post_only,
        reference_price: None,
    }
}

fn test_config(server: &FakeTravixServer) -> TravixLiveConfig {
    TravixLiveConfig {
        instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
        definition: btc_def(),
        tick_size: 0.1,
        rest_url: server.rest_url.clone(),
        websocket_url: server.ws_url.clone(),
        private_key_hex: TEST_KEY.into(),
        leverage: Some(10),
        margin_type: Some(2),
        max_requests_in_flight: None,
    }
}

#[test]
fn startup_cancels_own_resting_orders_and_refuses_foreign_market_orders() {
    // Own resting order is cancelled at startup.
    let mut initial = FakeState::default();
    initial.open_orders.insert(
        "777".into(),
        json!({
            "orderId": "777",
            "pairName": "BTC-USDC",
            "contractPairId": 1,
            "side": 1,
            "price": "50000",
            "quantity": "0.002",
            "filledQuantity": "0",
            "status": 0
        }),
    );
    let server = FakeTravixServer::start(initial);
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let venue =
        spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default()).unwrap();
    assert_eq!(server.state.lock().unwrap().canceled_ids, vec!["777"]);
    drop(venue);

    // Foreign market order refuses startup.
    let mut foreign = FakeState::default();
    foreign.open_orders.insert(
        "888".into(),
        json!({
            "orderId": "888",
            "pairName": "H100-USDC",
            "contractPairId": 4,
            "side": 1,
            "price": "2.7",
            "quantity": "10",
            "filledQuantity": "0",
            "status": 0
        }),
    );
    let server2 = FakeTravixServer::start(foreign);
    let signer2 = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let err = match spawn_live_venue_with(test_config(&server2), signer2, RecoveryLimits::default())
    {
        Ok(_) => panic!("expected startup to refuse foreign market order"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("other markets"), "{err}");
}

/// The HTTP client returns only with the response, so `send_done_ts` stays
/// empty; the response still times the answer.
#[test]
fn a_rest_send_leaves_send_done_ts_empty() {
    let server = FakeTravixServer::start(FakeState::default());
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let mut venue =
        spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default()).unwrap();
    venue
        .submit(submit_req("timed", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Unmeasured,
    );
}

#[test]
fn submit_fill_cancel_reject_and_every_request_is_timed_sent_or_not() {
    let server = FakeTravixServer::start(FakeState::default());
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let mut venue =
        spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default()).unwrap();

    // 1. Locally rejected submit (off-tick price) is still timed with default timing.
    venue
        .submit(submit_req("bad-tick", Side::Buy, 50000.05, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    let timings = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), "bad-tick");
    assert!(timings[0].timing.send_start_ts.is_none());

    // 2. Venue-rejected submit (PostOnlyWouldCross).
    server.state.lock().unwrap().reject_next_submit =
        Some((3001, "post only order would cross".into()));
    venue
        .submit(submit_req("po-cross", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
    let timings = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timings.len(), 1);
    assert!(timings[0].timing.send_start_ts.is_some());
    assert!(timings[0].timing.send_done_ts.is_none());

    // 3. Accepted submit + WS fill + exact fee from /api/v1/order/trades.
    venue
        .submit(submit_req("ord-1", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    let venue_oid = match &events[0].event {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    let _ = venue.poll_action_lifecycle_timestamps();

    // Record trade on fake server and push WS fill notification.
    server.state.lock().unwrap().trades.push(json!({
        "trade_id": "tr-100",
        "order_id": venue_oid,
        "pair_name": "BTC-USDC",
        "price": "50000.0",
        "quantity": "0.002",
        "actual_fee": "0.02",
        "actual_rebate": "0",
        "is_maker": true,
        "created_at": 1_765_490_000_500i64
    }));
    server.state.lock().unwrap().open_orders.remove(&venue_oid);
    server.push_ws(json!({
        "type": "channel_data",
        "channel": "v1_orders/42",
        "contents": {
            "order_id": venue_oid,
            "pair_id": 1,
            "pair_name": "BTC-USDC",
            "status": 2,
            "filled_quantity": "0.002",
            "updated_at": 1_765_490_000_500i64
        }
    }));

    let events = wait_events(&mut venue, 1);
    match &events[0].event {
        OrderEvent::Filled {
            fill_id,
            price,
            quantity,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(fill_id, "tr-100");
            assert_eq!(*price, 50000.0);
            assert_eq!(*quantity, 0.002);
            assert!((*fee_quote - 0.02).abs() < 1e-12);
            assert!(*left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
    assert_eq!(events[0].timing.venue_ts, Some(1_765_490_000_500_000_000));

    // 4. A live cancellation without a final size must recover the delayed
    // trade from REST before publishing the cancellation.
    venue
        .submit(submit_req("ord-2", Side::Sell, 51000.0, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    let venue_oid2 = match &events[0].event {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    let _ = venue.poll_action_lifecycle_timestamps();

    venue
        .cancel(CancelOrderRequest {
            timestamp: 2,
            internal_order_id: InternalOrderId::from("ord-2"),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
            side: Side::Sell,
            venue_order_id: Some(monte_core::VenueOrderId::from(venue_oid2.clone())),
        })
        .unwrap();
    // Wait until cancel reaches server, then push WS CANCELED.
    let deadline = Instant::now() + Duration::from_secs(2);
    while !server
        .state
        .lock()
        .unwrap()
        .canceled_ids
        .contains(&venue_oid2)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    {
        let mut st = server.state.lock().unwrap();
        st.history.push(json!({
            "order_id": venue_oid2, "status": 3, "filled_quantity": "0.001"
        }));
        st.lag_trade = true;
        st.trades.push(json!({
            "trade_id": "late-sell", "order_id": venue_oid2, "price": "51000",
            "quantity": "0.001", "actual_fee": "0.01", "actual_rebate": "0"
        }));
    }
    server.push_ws(json!({
        "type": "channel_data",
        "channel": "v1_orders/42",
        "contents": {
            "order_id": venue_oid2,
            "pair_id": 1,
            "pair_name": "BTC-USDC",
            "status": 3,
            "updated_at": 1_765_490_001_000i64
        }
    }));
    let events = wait_events(&mut venue, 2);
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(
        matches!(&events[0].event, OrderEvent::Filled { fill_id, .. } if fill_id == "late-sell")
    );
    assert!(matches!(
        &events[1].event,
        OrderEvent::CancelAccepted { .. }
    ));
    assert_eq!(events[1].timing.venue_ts, Some(1_765_490_001_000_000_000));
    assert!(server.state.lock().unwrap().history_reads > 0);
    let timings = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), "ord-2");
    assert!(timings[0].timing.send_start_ts.is_some());
}

#[test]
fn auth_refusal_settles_submit_and_recovers_after_login() {
    for code in [401, 4001] {
        let server = FakeTravixServer::start(FakeState {
            reject_next_submit: Some((code, "token expired".into())),
            ..Default::default()
        });
        let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
        let mut venue =
            spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default()).unwrap();
        venue
            .submit(submit_req("refused", Side::Buy, 50000.0, 0.002, true))
            .unwrap();
        let events = wait_events(&mut venue, 1);
        assert!(matches!(
            &events[0].event,
            OrderEvent::Rejected {
                reason: RejectReason::Reconnecting(_),
                ..
            }
        ));
        let deadline = Instant::now() + Duration::from_secs(5);
        while server.state.lock().unwrap().position_reads < 2 {
            venue.check_health().unwrap();
            assert!(Instant::now() < deadline, "no position check after login");
            std::thread::sleep(Duration::from_millis(10));
        }
        // A command racing the final recovery drain can still be refused locally.
        loop {
            venue
                .submit(submit_req("fresh", Side::Buy, 50000.0, 0.002, true))
                .unwrap();
            let events = wait_events(&mut venue, 1);
            match &events[0].event {
                OrderEvent::Accepted { .. } => break,
                OrderEvent::Rejected {
                    reason: RejectReason::Reconnecting(_),
                    ..
                } => {
                    assert!(Instant::now() < deadline);
                    std::thread::sleep(Duration::from_millis(10));
                }
                event => panic!("unexpected event {event:?}"),
            }
        }
        assert_eq!(server.state.lock().unwrap().next_order_id, 1);
    }
}

#[test]
fn gateway_failure_keeps_client_id_across_empty_snapshot() {
    assert_gateway_recovery(false);
}

#[test]
fn gateway_recovery_retries_a_transient_read_within_the_deadline() {
    assert_gateway_recovery(true);
}

fn assert_gateway_recovery(fail_first_trade_read: bool) {
    let server = FakeTravixServer::start(FakeState {
        delay_after_gateway_error: true,
        fail_first_trade_read,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let limits = RecoveryLimits {
        poll: Duration::from_millis(20),
        ..Default::default()
    };
    let mut venue = spawn_live_venue_with(test_config(&server), signer, limits).unwrap();
    venue
        .submit(submit_req("late", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    assert_eq!(events.len(), 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Accepted { internal_order_id, venue_order_id, .. }
            if internal_order_id.as_str() == "late" && venue_order_id.as_str() == "9001"
    ));
    assert_eq!(server.state.lock().unwrap().next_order_id, 1);
    venue.check_health().unwrap();
}

fn assert_settlement_timeout(poll: Duration, delay: Option<Duration>, fail_read: bool) {
    let server = FakeTravixServer::start(FakeState {
        delay_after_gateway_error: true,
        delay_visible_order: delay,
        fail_first_trade_read: fail_read,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let limits = RecoveryLimits {
        settle: Duration::from_millis(200),
        poll,
        ..Default::default()
    };
    let mut venue = spawn_live_venue_with(test_config(&server), signer, limits).unwrap();
    venue
        .submit(submit_req("late", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains("submit still unresolved"), "{err}");
            break;
        }
        assert!(Instant::now() < deadline, "expected recovery to stop");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.poll().is_empty());
    let state = server.state.lock().unwrap();
    assert_eq!(state.canceled_ids, ["9001"]);
    assert!(!state.fail_first_trade_read);
    assert!(state.delay_visible_order.is_none());
}

#[test]
fn unresolved_submit_stops_and_sweeps_late_order_at_deadline() {
    assert_settlement_timeout(Duration::from_secs(1), None, false);
}

#[test]
fn settlement_deadline_interrupts_in_flight_order_read() {
    assert_settlement_timeout(
        Duration::from_millis(10),
        Some(Duration::from_secs(1)),
        false,
    );
}

#[test]
fn settlement_deadline_includes_retry_backoff_after_transient_error() {
    assert_settlement_timeout(Duration::from_millis(10), None, true);
}

#[test]
fn recovery_waits_for_trades_after_cancel_even_when_position_matches() {
    let server = FakeTravixServer::start(FakeState {
        cancel_during_recovery: true,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let limits = RecoveryLimits {
        poll: Duration::from_millis(20),
        ..Default::default()
    };
    let mut venue = spawn_live_venue_with(test_config(&server), signer, limits).unwrap();
    venue
        .submit(submit_req("late", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    assert!(matches!(
        wait_events(&mut venue, 1)[0].event,
        OrderEvent::Accepted { .. }
    ));
    {
        let mut st = server.state.lock().unwrap();
        st.lag_trade = true;
        st.trades.push(json!({
            "trade_id": "late-fill", "order_id": "9001", "pair_name": "BTC-USDC",
            "price": "50000", "quantity": "0.001", "actual_fee": "0.01", "actual_rebate": "0"
        }));
    }
    server.drop_ws();
    let events = wait_events(&mut venue, 2);
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(
        matches!(&events[0].event, OrderEvent::Filled { fill_id, fee_quote, .. }
        if fill_id == "late-fill" && *fee_quote == 0.01)
    );
    assert!(matches!(events[1].event, OrderEvent::Expired { .. }));
    venue.check_health().unwrap();
}

#[test]
fn recovery_prefers_buffered_cancel_confirmation_to_open_snapshot() {
    let server = FakeTravixServer::start(FakeState {
        cancel_during_recovery: true,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let mut venue =
        spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default()).unwrap();
    venue
        .submit(submit_req("cancel", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    assert!(matches!(
        wait_events(&mut venue, 1)[0].event,
        OrderEvent::Accepted { .. }
    ));
    venue
        .cancel(CancelOrderRequest {
            timestamp: 2,
            internal_order_id: InternalOrderId::from("cancel"),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
            side: Side::Buy,
            venue_order_id: Some(monte_core::VenueOrderId::from("9001")),
        })
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while server.state.lock().unwrap().canceled_ids.is_empty() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    server.drop_ws();
    let events = wait_events(&mut venue, 1);
    assert!(
        matches!(events[0].event, OrderEvent::CancelAccepted { .. }),
        "{events:?}"
    );
    venue.check_health().unwrap();
}

#[test]
fn recovery_settles_partial_trade_and_buffered_cancel_without_submit_ack() {
    let server = FakeTravixServer::start(FakeState {
        cancel_during_recovery: true,
        delay_after_gateway_error: true,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let mut venue =
        spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default()).unwrap();
    venue
        .submit(submit_req("partial", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 3);
    assert_eq!(events.len(), 3, "{events:?}");
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        events[1].event,
        OrderEvent::Filled {
            left_book: false,
            ..
        }
    ));
    assert!(matches!(events[2].event, OrderEvent::Expired { .. }));
    venue.check_health().unwrap();
}

#[test]
fn reconnect_recovery_reconciles_fills_and_position_and_shutdown_cancels_open() {
    let server = FakeTravixServer::start(FakeState {
        stall_history: true,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(20),
    };
    let mut venue = spawn_live_venue_with(test_config(&server), signer, limits).unwrap();

    venue
        .submit(submit_req("ord-rec", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    let venue_oid = match &events[0].event {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };

    // Simulate fill while disconnected: remove from open_orders, add trade + position, drop WS.
    {
        let mut st = server.state.lock().unwrap();
        st.open_orders.remove(&venue_oid);
        st.trades.push(json!({
            "trade_id": "tr-rec-1",
            "order_id": venue_oid,
            "pair_name": "BTC-USDC",
            "price": "50000.0",
            "quantity": "0.002",
            "actual_fee": "0.01",
            "actual_rebate": "0",
            "created_at": 1_765_490_002_000i64
        }));
        st.positions = vec![json!({
            "pair_name": "BTC-USDC",
            "side": 1,
            "quantity": "0.002"
        })];
    }
    server.drop_ws();

    let events = wait_events(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Filled {
            fill_id,
            left_book: true,
            ..
        } if fill_id == "tr-rec-1"
    ));

    assert_eq!(server.state.lock().unwrap().history_reads, 0);

    // A fill can precede the position check. Retry only a local refusal.
    let deadline = Instant::now() + Duration::from_secs(5);
    let shut_oid = loop {
        venue
            .submit(submit_req("ord-shut", Side::Sell, 51000.0, 0.002, true))
            .unwrap();
        let events = wait_events(&mut venue, 1);
        match &events[0].event {
            OrderEvent::Accepted { venue_order_id, .. } => {
                break venue_order_id.as_str().to_owned();
            }
            OrderEvent::Rejected {
                reason: RejectReason::Reconnecting(_),
                ..
            } => {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(10));
            }
            other => panic!("expected Accepted, got {other:?}"),
        }
    };
    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(2);
    while !server
        .state
        .lock()
        .unwrap()
        .canceled_ids
        .contains(&shut_oid)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        server
            .state
            .lock()
            .unwrap()
            .canceled_ids
            .contains(&shut_oid)
    );
}

#[test]
fn liquidation_ws_event_is_fatal() {
    let server = FakeTravixServer::start(FakeState::default());
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let mut venue =
        spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default()).unwrap();

    server.push_ws(json!({
        "type": "channel_data",
        "channel": "v1_positions/42",
        "event": "position_liquidated",
        "contents": {
            "pair_name": "BTC-USDC"
        }
    }));

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut fatal = None;
    while fatal.is_none() && Instant::now() < deadline {
        let _ = venue.poll_with_timing();
        if let Err(err) = venue.check_health() {
            fatal = Some(err);
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let err = fatal.expect("expected fatal liquidation error");
    assert!(err.to_string().contains("liquidated"), "{err}");
}

fn test_orders() -> super::orders::TravixOrders {
    super::orders::TravixOrders::new(
        InstrumentId::from("TRAVIX.BTCUSDCP"),
        "BTC-USDC".into(),
        1,
        super::units::MarketUnits::new(&btc_def()).unwrap(),
        10,
        2,
        1,
        0.0,
        std::iter::empty(),
    )
}

fn apply_trades(
    orders: &mut super::orders::TravixOrders,
    trades: &[super::rest::UserTradeRecord],
    now: monte_core::Timestamp,
) -> Result<Vec<crate::worker::VenueEvent>, monte_execution::ExecutionError> {
    let mut events = Vec::new();
    orders.apply_trades(trades, now, &mut events)?;
    Ok(events)
}

fn recovery(orders: &super::orders::TravixOrders) -> Recovery {
    Recovery::start(
        orders,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .unwrap()
}

fn read(
    recovery: &mut Recovery,
    orders: &mut super::orders::TravixOrders,
    open: &[super::rest::OpenOrderRecord],
    trades: &[super::rest::UserTradeRecord],
) -> Vec<crate::worker::VenueEvent> {
    assert_eq!(recovery.episode.step, Some(Step::Read));
    let snapshot = recovery.open(orders, open, &[]).unwrap();
    recovery
        .reconcile(orders, snapshot, trades, &mut vec![], 100)
        .unwrap()
}

#[test]
fn settled_order_still_reported_open_blocks_recovery_until_snapshot_catches_up() {
    let mut orders = test_orders();
    let req = submit_req("filled", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&req).unwrap();
    let open = [serde_json::from_value(json!({
        "order_id": "v1", "client_order_id": body.client_order_id
    }))
    .unwrap()];
    let trades = [serde_json::from_value(json!({
        "trade_id": "fill", "order_id": "v1", "price": "50000", "quantity": "0.002"
    }))
    .unwrap()];
    let mut rec = recovery(&orders);
    let events = read(&mut rec, &mut orders, &open, &trades);
    assert!(matches!(
        events.last().unwrap().event,
        OrderEvent::Filled {
            left_book: true,
            ..
        }
    ));
    assert!(orders.check_position(0.0).is_err());
    let events = read(&mut rec, &mut orders, &open, &trades);
    assert!(events.is_empty());
    orders.check_position(0.002).unwrap();
    assert_eq!(rec.episode.step, Some(Step::Read));
    assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
    assert_eq!(rec.episode.step, Some(Step::Position));

    let unknown = [serde_json::from_value(json!({"order_id": "other"})).unwrap()];
    let error = rec.open(&mut orders, &unknown, &[]).unwrap_err();
    assert!(error.to_string().contains("unmanaged open order"));
}

#[test]
fn trade_only_recovery_remembers_venue_id_for_buffered_fill() {
    let mut orders = test_orders();
    let req = submit_req("unacked", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&req).unwrap();
    let mut rec = recovery(&orders);
    assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
    for (id, complete) in [("first", false), ("second", true)] {
        let trade = serde_json::from_value(json!({
            "trade_id": id, "order_id": "v1",
            "client_order_id": (!complete).then_some(&body.client_order_id),
            "price": "50000.0", "quantity": "0.001"
        }))
        .unwrap();
        let events = read(&mut rec, &mut orders, &[], &[trade]);
        assert_eq!(events.len(), if complete { 1 } else { 2 });
        assert!(
            matches!(&events.last().unwrap().event, OrderEvent::Filled { left_book, .. }
            if *left_book == complete)
        );
        if !complete {
            let ahead = serde_json::from_value(json!({
                "order_id": "v1", "status": "FILLED", "filled_quantity": "0.002"
            }))
            .unwrap();
            assert!(
                orders
                    .on_ws_order_update(&ahead, 250)
                    .unwrap()
                    .needs_trade_sync
            );
        }
        assert_eq!(
            rec.episode.step,
            Some(if complete { Step::Position } else { Step::Read })
        );
    }
    let update = serde_json::from_value(json!({
        "order_id": "v1", "status": "FILLED", "filled_quantity": "0.002"
    }))
    .unwrap();
    let result = orders.on_ws_order_update(&update, 300).unwrap();
    assert!(result.events.is_empty());
    assert!(!result.needs_trade_sync);
    orders.check_position(0.002).unwrap();
}

#[test]
fn partial_trade_before_open_snapshot_keeps_the_remainder_live() {
    let mut orders = test_orders();
    let req = submit_req("unacked", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&req).unwrap();
    let trade = serde_json::from_value(json!({
        "trade_id": "partial", "order_id": "v1", "client_order_id": body.client_order_id,
        "price": "50000.0", "quantity": "0.001"
    }))
    .unwrap();
    let mut rec = recovery(&orders);
    let events = read(&mut rec, &mut orders, &[], &[trade]);
    assert_eq!(rec.episode.step, Some(Step::Read));
    let open = serde_json::from_value(json!({"order_id": "v1"})).unwrap();
    assert!(read(&mut rec, &mut orders, &[open], &[]).is_empty());
    assert_eq!(rec.episode.step, Some(Step::Position));
    assert!(
        matches!(&events[0].event, OrderEvent::Accepted { venue_order_id, .. }
        if venue_order_id.as_str() == "v1")
    );
    assert!(!orders.has_unresolved_submit());
    assert_eq!(
        orders.active_venue_order_ids(),
        [(req.internal_order_id, "v1".to_owned())]
    );
}

#[test]
fn filled_report_waits_for_the_last_trade_across_rest_pages() {
    let mut orders = test_orders();
    let req = submit_req("split", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&req).unwrap();
    let open = serde_json::from_value(json!({
        "order_id": "v1", "client_order_id": body.client_order_id
    }))
    .unwrap();
    read(&mut recovery(&orders), &mut orders, &[open], &[]);
    let filled = serde_json::from_value(json!({"order_id": "v1", "status": "FILLED"})).unwrap();
    orders.on_ws_order_update(&filled, 200).unwrap();
    let mut rec = recovery(&orders);
    for (id, last) in [("first", false), ("last", true)] {
        let trade = serde_json::from_value(json!({
            "trade_id": id, "order_id": "v1", "price": "50000", "quantity": "0.001"
        }))
        .unwrap();
        let events = read(&mut rec, &mut orders, &[], &[trade]);
        assert_eq!(events.len(), 1);
        assert!(
            matches!(events[0].event, OrderEvent::Filled { left_book, .. } if left_book == last)
        );
        assert_eq!(orders.has_missing_fills(), !last);
    }
    assert_eq!(rec.episode.step, Some(Step::Position));
    orders.check_position(0.002).unwrap();
}

#[test]
fn multi_fill_order_and_partial_fill_then_cancel_do_not_drop_fills() {
    use super::orders::WsOrderUpdate;
    use super::rest::{OpenOrderRecord, OrderAck, UserTradeRecord};

    let mut orders = test_orders();
    // 1. Multi-fill order where WS reports FILLED before trades are synced.
    let req1 = submit_req("multi-1", Side::Buy, 50000.0, 0.004, true);
    orders.prepare_submit(&req1).unwrap();
    let _ = orders.on_submit_ack(
        &req1.internal_order_id,
        &OrderAck {
            order_id: "v-multi".into(),
        },
        100,
    );
    let ws_filled: WsOrderUpdate = serde_json::from_value(json!({
        "order_id": "v-multi",
        "pair_name": "BTC-USDC",
        "status": "FILLED",
        "filled_quantity": "0.004"
    }))
    .unwrap();
    let res = orders.on_ws_order_update(&ws_filled, 200).unwrap();
    assert!(res.needs_trade_sync);

    let trades: Vec<UserTradeRecord> = serde_json::from_value(json!([
        {
            "trade_id": "t-m1",
            "order_id": "v-multi",
            "pair_name": "BTC-USDC",
            "price": "50000.0",
            "quantity": "0.001",
            "actual_fee": "0.005",
            "actual_rebate": "0",
            "is_maker": true,
            "created_at": 1_765_490_000_001i64
        },
        {
            "trade_id": "t-m2",
            "order_id": "v-multi",
            "pair_name": "BTC-USDC",
            "price": "50000.0",
            "quantity": "0.003",
            "actual_fee": "0.015",
            "actual_rebate": "0",
            "is_maker": true,
            "created_at": 1_765_490_000_002i64
        }
    ]))
    .unwrap();
    let fill_events = apply_trades(&mut orders, &trades, 300).unwrap();
    assert_eq!(fill_events.len(), 2, "both fills must be emitted");
    assert!(matches!(
        &fill_events[0].event,
        OrderEvent::Filled {
            fill_id,
            left_book: false,
            ..
        } if fill_id == "t-m1"
    ));
    assert!(matches!(
        &fill_events[1].event,
        OrderEvent::Filled {
            fill_id,
            left_book: true,
            ..
        } if fill_id == "t-m2"
    ));
    orders.check_position(0.004).unwrap();

    // 2. Partial-fill-then-cancel race: WS reports CANCELED with filled_qty > 0
    //    before GET /api/v1/order/trades returns the fill.
    let req2 = submit_req("pfc-1", Side::Sell, 51000.0, 0.005, true);
    orders.prepare_submit(&req2).unwrap();
    let _ = orders.on_submit_ack(
        &req2.internal_order_id,
        &OrderAck {
            order_id: "v-pfc".into(),
        },
        400,
    );
    let _ = orders
        .prepare_cancel(&monte_execution::CancelOrderRequest {
            internal_order_id: req2.internal_order_id.clone(),
            venue_order_id: Some(monte_core::VenueOrderId::from("v-pfc")),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
            side: Side::Sell,
            timestamp: 450,
        })
        .unwrap();
    let ws_canceled: WsOrderUpdate = serde_json::from_value(json!({
        "order_id": "v-pfc",
        "pair_name": "BTC-USDC",
        "status": "CANCELED",
        "filled_quantity": "0.002"
    }))
    .unwrap();
    let res = orders.on_ws_order_update(&ws_canceled, 500).unwrap();
    assert!(res.needs_trade_sync);
    assert!(res.events.is_empty());

    // A stale position can match even while the cancel reports a missing fill.
    assert!(orders.check_position(0.004).is_err());

    let late_trade: Vec<UserTradeRecord> = serde_json::from_value(json!([{
        "trade_id": "t-pfc-1",
        "order_id": "v-pfc",
        "pair_name": "BTC-USDC",
        "price": "51000.0",
        "quantity": "0.002",
        "actual_fee": "0",
        "actual_rebate": "0.01",
        "is_maker": true,
        "created_at": 1_765_490_000_500i64
    }]))
    .unwrap();
    let late_events = apply_trades(&mut orders, &late_trade, 550).unwrap();
    assert!(
        !orders
            .on_ws_order_update(&ws_canceled, 560)
            .unwrap()
            .needs_trade_sync
    );
    assert_eq!(late_events.len(), 2);
    assert!(matches!(
        late_events[1].event,
        OrderEvent::CancelAccepted { timestamp: 500, .. }
    ));
    assert!(matches!(
        &late_events[0].event,
        OrderEvent::Filled {
            fill_id,
            left_book: false,
            ..
        } if fill_id == "t-pfc-1"
    ));
    orders.check_position(0.002).unwrap();

    // 3. Recovery binds unacked order's client_order_id -> venue_order_id
    //    from open_orders BEFORE applying trades (even if trade lacks client_order_id).
    let req3 = submit_req("unacked-1", Side::Buy, 49000.0, 0.005, true);
    let body3 = orders.prepare_submit(&req3).unwrap();
    let open_orders: Vec<OpenOrderRecord> = serde_json::from_value(json!([{
        "order_id": "v-unacked",
        "client_order_id": body3.client_order_id,
        "pair_name": "BTC-USDC",
        "contract_pair_id": 1
    }]))
    .unwrap();
    let unacked_trade: Vec<UserTradeRecord> = serde_json::from_value(json!([{
        "trade_id": "t-unacked-1",
        "order_id": "v-unacked",
        "pair_name": "BTC-USDC",
        "price": "49000.0",
        "quantity": "0.001",
        "actual_fee": "0.005",
        "created_at": 1_765_490_000_600i64
    }]))
    .unwrap();
    let rec_events = read(
        &mut recovery(&orders),
        &mut orders,
        &open_orders,
        &unacked_trade,
    );
    assert!(matches!(&rec_events[0].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        &rec_events[1].event,
        OrderEvent::Filled {
            fill_id,
            left_book: false,
            ..
        } if fill_id == "t-unacked-1"
    ));
    orders.check_position(0.003).unwrap();

    orders
        .prepare_cancel(&CancelOrderRequest {
            internal_order_id: req3.internal_order_id.clone(),
            venue_order_id: Some(monte_core::VenueOrderId::from("v-unacked")),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
            side: Side::Buy,
            timestamp: 650,
        })
        .unwrap();
    let mut rec = recovery(&orders);
    assert!(read(&mut rec, &mut orders, &open_orders, &[]).is_empty());
    rec.position(0.003).unwrap();
    let events = rec.drain(&mut orders, 700).unwrap();
    assert_eq!(events.len(), 1);
    assert!(
        matches!(&events[0].event, OrderEvent::CancelRejected { internal_order_id, .. }
        if internal_order_id == &req3.internal_order_id)
    );
    assert_eq!(rec.episode.step, None);
}

#[test]
fn classify_reject_and_format_wallet_balances_match_standards() {
    use super::rest::{BalanceRecord, PositionRecord, classify_reject, format_wallet_balances};

    assert!(matches!(
        classify_reject(429, "too many requests"),
        RejectReason::RateLimited(_)
    ));
    assert!(matches!(
        classify_reject(100, "post-only order would immediately match"),
        RejectReason::PostOnlyWouldCross(_)
    ));
    assert!(matches!(
        classify_reject(100, "order already filled"),
        RejectReason::OrderAlreadyFilled
    ));
    assert!(matches!(
        classify_reject(100, "order not found"),
        RejectReason::OrderNotLive(_)
    ));

    let balances: Vec<BalanceRecord> = serde_json::from_value(json!([
        {"symbol": "USDC", "balance": "1250.5", "available_balance": "1000.0"}
    ]))
    .unwrap();
    let positions: Vec<PositionRecord> = serde_json::from_value(json!([
        {"pair_name": "BTC-USDC", "side": 1, "quantity": "0.005"},
        {"pair_name": "BTC-USDC", "side": 2, "quantity": "0.002"},
        {"pair_name": "ETH-USDC", "side": 1, "quantity": "1.0"}
    ]))
    .unwrap();
    let out = format_wallet_balances(&balances, &positions, "BTC-USDC", "TRAVIX.BTCUSDCP").unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].asset, "USDC");
    assert_eq!(out[0].kind, "deposited collateral");
    assert_eq!(out[0].amount, "1250.5");
    assert_eq!(out[1].asset, "TRAVIX.BTCUSDCP");
    assert_eq!(out[1].kind, "position");
    assert!((out[1].amount.parse::<f64>().unwrap() - 0.003).abs() < 1e-12);
}

/// An IOC as `OrderManager` builds a strategy's: both fields say so.
#[test]
fn a_strategy_ioc_is_sent_as_ioc() {
    let mut orders = super::orders::TravixOrders::new(
        InstrumentId::from("TRAVIX.BTCUSDCP"),
        "BTC-USDC".into(),
        1,
        super::units::MarketUnits::new(&btc_def()).unwrap(),
        10,
        2,
        1,
        0.0,
        std::iter::empty(),
    );
    let ioc = SubmitOrderRequest {
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        ..submit_req("ioc", Side::Buy, 50000.0, 0.004, false)
    };
    assert_eq!(orders.prepare_submit(&ioc).unwrap().time_in_force, 2);
}

impl crate::recovery_conformance::Fixture for FakeTravixServer {
    const REARM: bool = false;

    fn connect() -> (Self, crate::WorkerVenue) {
        let server = Self::start(Default::default());
        let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
        let limits = RecoveryLimits {
            poll: Duration::from_millis(20),
            ..Default::default()
        };
        let venue = spawn_live_venue_with(test_config(&server), signer, limits).unwrap();
        server.state.lock().unwrap().account = Some(Default::default());
        (server, venue)
    }

    fn disconnect(&self) {
        self.drop_ws();
    }

    fn order_update(&self, venue_id: &str, client_id: &str, canceled: bool) {
        self.push_ws(json!({
            "type": "channel_data", "channel": "v1_orders/42",
            "contents": {
                "order_id": venue_id, "client_order_id": client_id,
                "pair_id": 1, "pair_name": "BTC-USDC",
                "status": if canceled { 3 } else { 0 },
                "filled_quantity": "0",
                "updated_at": 1_765_490_001_000i64
            }
        }));
    }

    fn buy(id: &str) -> SubmitOrderRequest {
        submit_req(id, Side::Buy, 50000.0, 0.002, true)
    }

    fn account<R>(&self, f: impl FnOnce(&mut crate::recovery_conformance::Account) -> R) -> R {
        f(self.state.lock().unwrap().account.as_mut().unwrap())
    }
}

crate::recovery_conformance::recovery_suite!(FakeTravixServer, preserve_resting);

#[test]
fn missing_terminal_quantity_cannot_settle_a_disappeared_order() {
    let mut orders = test_orders();
    let request = submit_req("gone", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&request).unwrap();
    let mut rec = recovery(&orders);
    let cancelled = |qty: Option<&str>| {
        serde_json::from_value(json!({
            "orderId": "v1", "clientOrderId": body.client_order_id, "status": 3,
            "filledQuantity": qty, "updatedAt": 1_765_490_002_000i64
        }))
        .unwrap()
    };
    rec.report(&mut orders, &cancelled(None), true).unwrap();
    let events = read(&mut rec, &mut orders, &[], &[]);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert_eq!(events.len(), 1);
    assert_eq!(rec.episode.step, Some(Step::Read));
    rec.report(&mut orders, &cancelled(Some("0.001")), true)
        .unwrap();
    assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
    assert!(
        !rec.needs_history(&[], &orders),
        "only the delayed trade is missing"
    );
    rec.report(&mut orders, &cancelled(None), false).unwrap();
    let trade = serde_json::from_value(json!({
        "tradeId": "late", "orderId": "v1", "price": "50000", "quantity": "0.001",
        "actualFee": "0.01", "createdAt": 1_765_490_001_000i64
    }))
    .unwrap();
    let events = read(&mut rec, &mut orders, &[], &[trade]);
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[0].event,
        OrderEvent::Filled {
            fee_quote: 0.01,
            left_book: false,
            ..
        }
    ));
    assert!(matches!(events[1].event, OrderEvent::Expired { .. }));
    assert_eq!(events[1].venue_ts, Some(1_765_490_002_000_000_000));
    assert_eq!(rec.episode.step, Some(Step::Position));
}

#[test]
fn recovery_rejects_conflicting_order_ids_without_rebinding() {
    let mut orders = test_orders();
    let a = orders
        .prepare_submit(&submit_req("a", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let b = orders
        .prepare_submit(&submit_req("b", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let row = |client: &str| {
        serde_json::from_value(json!({
            "order_id": "v1", "client_order_id": client
        }))
        .unwrap()
    };
    // The trade read on the first socket fails after the open read.
    rec.open(&mut orders, &[row(&a.client_order_id)], &[])
        .unwrap();
    rec.episode.lost().unwrap();
    rec.episode
        .reply(crate::recovery::Reply::Connected)
        .unwrap();
    assert!(
        rec.open(&mut orders, &[row(&b.client_order_id)], &[])
            .is_err()
    );
    assert_eq!(
        orders.active_venue_order_ids(),
        [(InternalOrderId::from("a"), "v1".to_owned())]
    );
}

#[test]
fn recovery_does_not_publish_a_trade_from_a_contradictory_batch() {
    let mut orders = test_orders();
    let a = orders
        .prepare_submit(&submit_req("a", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let snapshot = rec.open(&mut orders, &[], &[]).unwrap();
    let trade = serde_json::from_value(json!({
        "trade_id": "late", "order_id": "v1", "client_order_id": a.client_order_id,
        "price": "50000", "quantity": "0.001"
    }))
    .unwrap();
    let cancel = serde_json::from_value(json!({
        "order_id": "v1", "status": "CANCELED", "filled_quantity": "0"
    }))
    .unwrap();
    let err = rec
        .reconcile(&mut orders, snapshot, &[trade], &mut vec![cancel], 10)
        .unwrap_err();
    assert!(
        err.to_string().contains("inconsistent terminal quantity"),
        "{err}"
    );
    orders.check_position(0.0).unwrap();
}

#[test]
fn history_without_client_id_can_be_attributed_by_a_trade_in_the_same_batch() {
    let mut orders = test_orders();
    let req = submit_req("lost", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&req).unwrap();
    let mut rec = recovery(&orders);
    rec.remember_history(vec![
        serde_json::from_value(json!({
            "orderId": "v1", "status": 3, "filledQuantity": "0.001"
        }))
        .unwrap(),
    ]);
    let trade = serde_json::from_value(json!({
        "tradeId": "one", "orderId": "v1", "clientOrderId": body.client_order_id,
        "price": "50000", "quantity": "0.001", "createdAt": 1_765_490_001_000i64
    }))
    .unwrap();
    let events = read(&mut rec, &mut orders, &[], &[trade]);
    assert_eq!(events.len(), 3);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert_eq!(events[0].venue_ts, events[1].venue_ts);
    assert!(matches!(
        events[1].event,
        OrderEvent::Filled {
            left_book: false,
            ..
        }
    ));
    assert!(matches!(events[2].event, OrderEvent::Expired { .. }));
    assert_eq!(rec.episode.step, Some(Step::Position));
}

#[test]
fn recovery_validates_late_fill_after_a_settled_zero_fill_cancel() {
    let mut orders = test_orders();
    let body = orders
        .prepare_submit(&submit_req("closed", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let cancel = serde_json::from_value(json!({
        "order_id": "v1", "client_order_id": body.client_order_id,
        "status": "CANCELED", "filled_quantity": "0"
    }))
    .unwrap();
    orders.on_ws_order_update(&cancel, 1).unwrap();
    let mut rec = recovery(&orders);
    let snapshot = rec.open(&mut orders, &[], &[]).unwrap();
    let fill = serde_json::from_value(json!({"order_id": "v1", "status": "FILLED"})).unwrap();
    let err = rec
        .reconcile(&mut orders, snapshot, &[], &mut vec![fill], 2)
        .unwrap_err();
    assert!(
        err.to_string().contains("inconsistent terminal quantity"),
        "{err}"
    );
}

#[test]
fn recovery_keeps_cumulative_fill_evidence_without_a_recognized_status() {
    for status in [Value::Null, json!("UNKNOWN")] {
        let mut orders = test_orders();
        let body = orders
            .prepare_submit(&submit_req("open", Side::Buy, 50000.0, 0.002, true))
            .unwrap();
        let open = [serde_json::from_value(json!({
            "order_id": "v1", "client_order_id": body.client_order_id
        }))
        .unwrap()];
        let mut rec = recovery(&orders);
        let snapshot = rec.open(&mut orders, &open, &[]).unwrap();
        let report = serde_json::from_value(json!({
            "order_id": "v1", "status": status, "filled_quantity": "0.001"
        }))
        .unwrap();
        rec.reconcile(&mut orders, snapshot, &[], &mut vec![report], 2)
            .unwrap();
        assert_eq!(rec.episode.step, Some(Step::Read));
        assert!(orders.check_position(0.0).is_err());
        let trade = serde_json::from_value(json!({
            "trade_id": "late", "order_id": "v1", "price": "50000", "quantity": "0.001"
        }))
        .unwrap();
        let events = read(&mut rec, &mut orders, &open, &[trade]);
        assert!(matches!(events[0].event, OrderEvent::Filled { .. }));
        assert_eq!(rec.episode.step, Some(Step::Position));
    }
}

#[test]
fn history_outage_does_not_confirm_a_missing_cancel() {
    let server = FakeTravixServer::start(FakeState {
        fail_history: true,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let limits = RecoveryLimits {
        settle: Duration::from_millis(500),
        poll: Duration::from_millis(20),
        ..Default::default()
    };
    let mut venue = spawn_live_venue_with(test_config(&server), signer, limits).unwrap();
    venue
        .submit(submit_req("cancel", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    assert!(matches!(
        wait_events(&mut venue, 1)[0].event,
        OrderEvent::Accepted { .. }
    ));
    venue
        .cancel(CancelOrderRequest {
            timestamp: 2,
            internal_order_id: InternalOrderId::from("cancel"),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
            side: Side::Buy,
            venue_order_id: Some(monte_core::VenueOrderId::from("9001")),
        })
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().canceled_ids.is_empty() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    server.drop_ws();
    while venue.check_health().is_ok() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        venue
            .check_health()
            .unwrap_err()
            .to_string()
            .contains("settlement timed out")
    );
    assert!(venue.poll().is_empty());
    assert!(server.state.lock().unwrap().history_reads > 0);
}

#[test]
fn stale_open_row_cannot_contradict_a_settled_cancel() {
    let mut orders = test_orders();
    let body = orders
        .prepare_submit(&submit_req("closed", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let cancel = serde_json::from_value(json!({
        "order_id": "v1", "client_order_id": body.client_order_id,
        "status": "CANCELED", "filled_quantity": "0"
    }))
    .unwrap();
    orders.on_ws_order_update(&cancel, 1).unwrap();
    let mut rec = recovery(&orders);
    let stale = serde_json::from_value(json!({
        "order_id": "v1", "filledQuantity": "0.001"
    }))
    .unwrap();
    let err = rec.open(&mut orders, &[stale], &[]).unwrap_err();
    assert!(
        err.to_string().contains("inconsistent terminal quantity"),
        "{err}"
    );
}

#[test]
fn history_cancel_and_buffered_partial_fill_cannot_publish_a_contradiction() {
    let mut orders = test_orders();
    let body = orders
        .prepare_submit(&submit_req("a", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let snapshot = rec.open(&mut orders, &[], &[]).unwrap();
    rec.remember_history(vec![
        serde_json::from_value(json!({
            "order_id": "v1", "client_order_id": body.client_order_id,
            "status": "CANCELED", "filled_quantity": "0"
        }))
        .unwrap(),
    ]);
    let partial = serde_json::from_value(json!({
        "order_id": "v1", "status": "PARTIAL", "filled_quantity": "0.001"
    }))
    .unwrap();
    let err = rec
        .reconcile(&mut orders, snapshot, &[], &mut vec![partial], 1)
        .unwrap_err();
    assert!(
        err.to_string().contains("inconsistent terminal quantity"),
        "{err}"
    );
}

#[test]
fn fill_survives_socket_loss_during_stalled_history() {
    let server = FakeTravixServer::start(FakeState {
        stall_history: true,
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let limits = RecoveryLimits {
        poll: Duration::from_millis(20),
        ..Default::default()
    };
    let mut venue = spawn_live_venue_with(test_config(&server), signer, limits).unwrap();
    venue
        .submit(submit_req("a", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    assert!(matches!(
        wait_events(&mut venue, 1)[0].event,
        OrderEvent::Accepted { .. }
    ));
    {
        let mut st = server.state.lock().unwrap();
        st.open_orders.clear();
        st.trades.push(json!({
            "trade_id": "once", "order_id": "9001", "price": "50000",
            "quantity": "0.001", "actual_fee": "0.01", "actual_rebate": "0"
        }));
        st.positions
            .push(json!({"pair_name": "BTC-USDC", "side": 1, "quantity": "0.001"}));
    }
    server.drop_ws();
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().history_reads == 0 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    // History is still in flight. The trade disappears before the next read.
    let events = venue.poll();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(matches!(&events[0], OrderEvent::Filled { fill_id, .. } if fill_id == "once"));
    {
        let mut st = server.state.lock().unwrap();
        st.trades.clear();
        st.stall_history = false;
        st.history
            .push(json!({"order_id": "9001", "status": 3, "filled_quantity": "0.001"}));
    }
    server.drop_ws();
    let events = wait_events(&mut venue, 1);
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(matches!(events[0].event, OrderEvent::Expired { .. }));
    venue.check_health().unwrap();
}

#[test]
fn history_can_supply_a_missing_trade_identity_before_reconciliation() {
    let mut orders = test_orders();
    let body = orders
        .prepare_submit(&submit_req("lost", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let trades = [serde_json::from_value(json!({
        "trade_id": "one", "order_id": "v1", "price": "50000", "quantity": "0.002"
    }))
    .unwrap()];
    assert!(read(&mut rec, &mut orders, &[], &trades).is_empty());
    assert_eq!(rec.episode.step, Some(Step::Read));
    rec.remember_history(vec![
        serde_json::from_value(json!({
            "order_id": "v1", "client_order_id": body.client_order_id, "status": 2
        }))
        .unwrap(),
    ]);
    let events = read(&mut rec, &mut orders, &[], &[]);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert!(matches!(events[1].event, OrderEvent::Filled { .. }));
    assert_eq!(rec.episode.step, Some(Step::Position));
}

#[test]
fn buffered_identity_precedes_validation_of_clientless_open_rows() {
    for history in [false, true] {
        let mut orders = test_orders();
        let body = orders
            .prepare_submit(&submit_req("a", Side::Buy, 50000.0, 0.002, true))
            .unwrap();
        let mut rec = recovery(&orders);
        let mut updates = vec![
            serde_json::from_value(json!({
                "order_id": "v1", "client_order_id": body.client_order_id, "status": "NEW"
            }))
            .unwrap(),
        ];
        if history {
            rec.remember_history(std::mem::take(&mut updates));
        }
        let open = [serde_json::from_value(json!({"order_id": "v1"})).unwrap()];
        let snapshot = rec.open(&mut orders, &open, &updates).unwrap();
        let events = rec
            .reconcile(&mut orders, snapshot, &[], &mut updates, 1)
            .unwrap();
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
        assert_eq!(rec.episode.step, Some(Step::Position));
    }
}

#[test]
fn mixed_trade_page_survives_socket_loss_before_identity_lookup() {
    let mut orders = test_orders();
    let a = orders
        .prepare_submit(&submit_req("a", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let b = orders
        .prepare_submit(&submit_req("b", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let trades = serde_json::from_value::<Vec<_>>(json!([
        {"trade_id":"1","order_id":"vb","price":"50000","quantity":"0.002"},
        {"trade_id":"2","order_id":"va","client_order_id":a.client_order_id,"price":"50000","quantity":"0.002"}
    ])).unwrap();
    let first = read(&mut rec, &mut orders, &[], &trades);
    assert_eq!(first.len(), 2);
    assert!(matches!(&first[1].event, OrderEvent::Filled { fill_id, .. } if fill_id == "2"));
    assert_eq!(rec.episode.step, Some(Step::Read));
    assert!(rec.needs_history(&[], &orders));
    rec.episode.lost().unwrap();
    rec.episode
        .reply(crate::recovery::Reply::Connected)
        .unwrap();
    assert!(read(&mut rec, &mut orders, &[], &trades).is_empty());
    rec.remember_history(vec![
        serde_json::from_value(json!({
            "order_id":"vb","client_order_id":b.client_order_id,"status":"FILLED"
        }))
        .unwrap(),
    ]);
    let last = read(&mut rec, &mut orders, &[], &[]);
    assert_eq!(last.len(), 2);
    assert!(matches!(&last[1].event, OrderEvent::Filled { fill_id, .. } if fill_id == "1"));
    assert_eq!(rec.episode.step, Some(Step::Position));
    orders.check_position(0.004).unwrap();
}

#[test]
fn history_survives_until_a_stale_open_row_identifies_the_order() {
    for repeat in [false, true] {
        let mut orders = test_orders();
        let body = orders
            .prepare_submit(&submit_req("late", Side::Buy, 50000.0, 0.002, true))
            .unwrap();
        let mut rec = recovery(&orders);
        let cancel = || {
            serde_json::from_value(json!({
            "order_id":"v1", "status":3, "filled_quantity":"0", "updated_at":1_765_490_001_000i64
        })).unwrap()
        };
        assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
        rec.remember_history(vec![cancel()]);
        assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
        rec.episode.lost().unwrap();
        rec.episode
            .reply(crate::recovery::Reply::Connected)
            .unwrap();
        if repeat {
            rec.remember_history(vec![cancel()]);
        }
        let stale = serde_json::from_value(json!({
            "order_id":"v1", "client_order_id":body.client_order_id, "filledQuantity":"0"
        }))
        .unwrap();
        let events = read(&mut rec, &mut orders, &[stale], &[]);
        assert_eq!(events.len(), 2);
        assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
        assert!(matches!(events[1].event, OrderEvent::Expired { .. }));
        assert_eq!(events[1].venue_ts, Some(1_765_490_001_000_000_000));
        assert_eq!(rec.episode.step, Some(Step::Read));
        assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
        assert_eq!(rec.episode.step, Some(Step::Position));
    }
}

#[test]
fn generated_recovery_history() {
    for schedule in crate::recovery::generated::schedules() {
        let mut orders = test_orders();
        let body = orders
            .prepare_submit(&submit_req("a", Side::Buy, 50000., 0.003, true))
            .unwrap();
        let mut rec = recovery(&orders);
        schedule.replay("a", 0.001, false, |page| {
            page.interrupt(&mut rec.episode);
            rec.remember_history(page.cancellations().map(|_| serde_json::from_value(json!({
                "order_id":"v", "client_order_id":body.client_order_id, "status":3, "filled_quantity":"0.002"
            })).unwrap()).collect());
            let trades: Vec<_> = page.trades().map(|id| serde_json::from_value(json!({
                "trade_id":id.to_string(), "order_id":"v", "price":"50000", "quantity":"0.001"
            })).unwrap()).collect();
            let events = read(&mut rec, &mut orders, &[], &trades);
            (events.into_iter().map(|e| e.event).collect(), rec.episode.step == Some(Step::Position))
        });
        rec.position(0.002).unwrap();
        assert!(rec.drain(&mut orders, 3).unwrap().is_empty());
    }
}

// Both executions are available when the second one supplies the binding.
// Their exchange timestamps determine which execution removed the order.
#[test]
fn generated_counterexample_late_binding_preserves_last_execution() {
    for split in [false, true] {
        let mut orders = test_orders();
        let submit = orders
            .prepare_submit(&submit_req("a", Side::Buy, 50000., 0.002, true))
            .unwrap();
        let mut rec = recovery(&orders);
        let mut trades=serde_json::from_value::<Vec<_>>(json!([
            {"trade_id":"1","order_id":"v","price":"50000","quantity":"0.001","created_at":1000},
            {"trade_id":"2","order_id":"v","price":"50000","quantity":"0.001","created_at":2000,"client_order_id":submit.client_order_id}
        ])).unwrap();
        if split {
            let first = trades.remove(0);
            assert!(read(&mut rec, &mut orders, &[], &[first]).is_empty());
        }
        let events = read(&mut rec, &mut orders, &[], &trades);
        let fills: Vec<_> = events
            .iter()
            .filter_map(|e| match &e.event {
                OrderEvent::Filled {
                    fill_id, left_book, ..
                } => Some((fill_id.as_str(), *left_book)),
                _ => None,
            })
            .collect();
        assert_eq!(fills, [("1", false), ("2", true)], "split={split}");
    }
}

#[test]
fn unknown_status_can_identify_a_retained_trade_without_another_history_page() {
    let mut orders = test_orders();
    let submit = orders
        .prepare_submit(&submit_req("a", Side::Buy, 50000., 0.001, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let trade = serde_json::from_value(json!({
        "trade_id": "1", "order_id": "v", "price": "50000", "quantity": "0.001"
    }))
    .unwrap();
    assert!(read(&mut rec, &mut orders, &[], &[trade]).is_empty());
    rec.remember_history(vec![
        serde_json::from_value(json!({
            "order_id": "v", "client_order_id": submit.client_order_id, "status": 99
        }))
        .unwrap(),
    ]);
    let events = read(&mut rec, &mut orders, &[], &[]);
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        events[1].event,
        OrderEvent::Filled {
            left_book: true,
            ..
        }
    ));
    assert_eq!(rec.episode.step, Some(Step::Position));
}

#[test]
fn invalid_partial_history_only_constrains_its_owner() {
    for quantity in [Value::Null, json!("0"), json!("invalid"), json!("0.00001")] {
        for matched in [false, true] {
            for delayed in [false, true] {
                let mut orders = test_orders();
                let submit = orders
                    .prepare_submit(&submit_req("a", Side::Buy, 50000., 0.002, true))
                    .unwrap();
                let mut rec = recovery(&orders);
                let row = serde_json::from_value(json!({
                    "order_id": "v1", "status": "PARTIAL", "filled_quantity": quantity,
                }))
                .unwrap();
                rec.remember_history(vec![row]);
                if delayed {
                    assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
                    assert_eq!(rec.episode.step, Some(Step::Read));
                    rec.episode.lost().unwrap();
                    rec.episode
                        .reply(crate::recovery::Reply::Connected)
                        .unwrap();
                }
                let trade = serde_json::from_value(json!({
                    "trade_id": "t", "order_id": if matched { "v1" } else { "v2" },
                    "client_order_id": submit.client_order_id,
                    "price": "50000", "quantity": "0.002",
                }))
                .unwrap();
                let snapshot = rec.open(&mut orders, &[], &[]).unwrap();
                let result = rec.reconcile(&mut orders, snapshot, &[trade], &mut vec![], 10);
                if matched {
                    assert!(result.is_err(), "{quantity:?} delayed={delayed}");
                    orders.check_position(0.).unwrap();
                } else {
                    let events = result.unwrap();
                    assert_eq!(events.len(), 2);
                    assert!(matches!(events[1].event, OrderEvent::Filled { .. }));
                    assert_eq!(rec.episode.step, Some(Step::Position));
                    orders.check_position(0.002).unwrap();
                }
            }
        }
    }
}

#[test]
fn invalid_private_partial_fails_before_binding() {
    let mut orders = test_orders();
    orders
        .prepare_submit(&submit_req("a", Side::Buy, 50000., 0.002, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let row = serde_json::from_value(json!({"order_id": "v1", "status": "PARTIAL"})).unwrap();
    let snapshot = rec.open(&mut orders, &[], &[]).unwrap();
    let err = rec
        .reconcile(&mut orders, snapshot, &[], &mut vec![row], 10)
        .unwrap_err();
    assert!(err.to_string().contains("missing cumulative size"), "{err}");
}

#[test]
fn resting_order_keeps_recovered_trades_through_live_cancel_and_second_disconnect() {
    let mut orders = test_orders();
    let req = submit_req("rest", Side::Buy, 50000., 0.003, true);
    let body = orders.prepare_submit(&req).unwrap();
    let open =
        serde_json::from_value(json!({"order_id":"v1","client_order_id":body.client_order_id}))
            .unwrap();
    let trade = |id: &str| {
        serde_json::from_value(
            json!({"order_id":"v1","trade_id":id,"price":"50000","quantity":"0.001"}),
        )
        .unwrap()
    };
    let mut first = recovery(&orders);
    let events = read(&mut first, &mut orders, &[open], &[trade("a")]);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        events[1].event,
        OrderEvent::Filled {
            left_book: false,
            ..
        }
    ));
    first.position(0.001).unwrap();
    assert!(first.drain(&mut orders, 100).unwrap().is_empty());
    assert!(
        apply_trades(&mut orders, &[trade("a")], 101)
            .unwrap()
            .is_empty()
    );
    let cancel = serde_json::from_value(
        json!({"order_id":"v1","status":"CANCELED","filled_quantity":"0.002"}),
    )
    .unwrap();
    let result = orders.on_ws_order_update(&cancel, 102).unwrap();
    assert!(result.events.is_empty() && result.needs_trade_sync);
    let mut second = recovery(&orders);
    let events = read(&mut second, &mut orders, &[], &[trade("a"), trade("b")]);
    assert_eq!(events.len(), 2);
    assert!(
        matches!(&events[0].event,OrderEvent::Filled{fill_id,left_book:false,..} if fill_id=="b")
    );
    assert!(matches!(
        events[1].event,
        OrderEvent::Expired { timestamp: 102, .. }
    ));
    assert_eq!(second.episode.step, Some(Step::Position));
    orders.check_position(0.002).unwrap();
}

/// A trade as the live API sends it: identified by `match_id`, with both `fee`
/// and `actual_fee`, and no client order ID. Field names and types are real.
fn live_trade(match_id: &str, order_id: &str, quantity: &str, created_at: u64) -> Value {
    json!({
        "match_id": match_id, "pair_name": "BTC-USDC",
        "price": "50000.000000000000000000", "quantity": quantity,
        "fee": "0.006000000000000000", "is_maker": true,
        "created_at": created_at.to_string(), "order_id": order_id, "side": 1,
        "closed_pnl": "0", "actual_fee": "0.006000000000000000",
        "actual_rebate": "0.000000000000000000",
        "fee_balance_delta": "-0.006000000000000000",
        "position_scope": 0, "position_instance_id": "0", "tx_hash": "AB12"
    })
}

fn live_trades(rows: impl IntoIterator<Item = Value>) -> Vec<super::rest::UserTradeRecord> {
    serde_json::from_value(rows.into_iter().collect()).unwrap()
}

fn push_live_order(server: &FakeTravixServer, order_id: &str, status: u8, filled: &str) {
    server.push_ws(json!({
        "type": "channel_data", "channel": "v1_orders/42",
        "contents": {
            "order_id": order_id, "pair_id": 1, "pair_name": "BTC-USDC",
            "status": status, "filled_quantity": filled
        }
    }));
}

/// Connect to a server that already holds one trade from an earlier session.
fn connect_with_old_trade() -> (FakeTravixServer, crate::WorkerVenue) {
    connect_with_limit(None)
}

fn connect_with_limit(
    max_requests_in_flight: Option<usize>,
) -> (FakeTravixServer, crate::WorkerVenue) {
    let server = FakeTravixServer::start(FakeState {
        trades: vec![live_trade(
            "1000",
            "4611686018800000000",
            "0.005",
            1_798_672_000_000,
        )],
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let limits = RecoveryLimits {
        poll: Duration::from_millis(20),
        ..Default::default()
    };
    let config = TravixLiveConfig {
        max_requests_in_flight,
        ..test_config(&server)
    };
    let venue = spawn_live_venue_with(config, signer, limits).unwrap();
    (server, venue)
}

fn accept_order(venue: &mut crate::WorkerVenue, id: &str, quantity: f64) -> String {
    venue
        .submit(submit_req(id, Side::Buy, 50000.0, quantity, true))
        .unwrap();
    let events = wait_events(venue, 1);
    match &events[0].event {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    }
}

fn assert_live_fill(event: &OrderEvent, id: &str, size: f64, last: bool) {
    let OrderEvent::Filled {
        fill_id,
        liquidity,
        side,
        price,
        quantity,
        fee_quote,
        left_book,
        ..
    } = event
    else {
        panic!("expected Filled, got {event:?}");
    };
    assert_eq!(fill_id, id);
    assert_eq!(*liquidity, monte_execution::FillLiquidity::Passive);
    assert_eq!(*side, Side::Buy);
    assert_eq!(*price, 50000.0);
    assert_eq!(*quantity, size);
    assert_eq!(*fee_quote, 0.006);
    assert_eq!(*left_book, last);
}

#[test]
fn live_match_ids_publish_partial_and_final_fills_once() {
    let (server, mut venue) = connect_with_old_trade();
    let oid = accept_order(&mut venue, "maker", 0.003);

    server
        .state
        .lock()
        .unwrap()
        .trades
        .push(live_trade("1001", &oid, "0.0012", 1_798_672_313_948));
    push_live_order(&server, &oid, 1, "0.0012");
    let events = wait_events(&mut venue, 1);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_live_fill(&events[0].event, "1001", 0.0012, false);
    assert_eq!(events[0].timing.venue_ts, Some(1_798_672_313_948_000_000));

    // Repeating the report rereads a page that still holds the old and first
    // trades. The final fill proves that the worker handled the repeat.
    push_live_order(&server, &oid, 1, "0.0012");
    {
        let mut st = server.state.lock().unwrap();
        st.trades
            .push(live_trade("1002", &oid, "0.0018", 1_798_672_314_948));
        st.open_orders.clear();
    }
    push_live_order(&server, &oid, 2, "0.003");
    let events = wait_events(&mut venue, 1);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_live_fill(&events[0].event, "1002", 0.0018, true);
    push_live_order(&server, &oid, 2, "0.003");
    accept_order(&mut venue, "next", 0.002);
    venue.check_health().unwrap();
}

#[test]
fn live_match_ids_recover_a_fill_missed_while_disconnected() {
    let (server, mut venue) = connect_with_old_trade();
    let oid = accept_order(&mut venue, "maker", 0.003);
    {
        let mut st = server.state.lock().unwrap();
        st.trades
            .push(live_trade("1001", &oid, "0.003", 1_798_672_313_948));
        st.open_orders.clear();
        st.positions = vec![json!({"pair_name": "BTC-USDC", "side": 1, "quantity": "0.003"})];
    }
    server.drop_ws();
    let events = wait_events(&mut venue, 1);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_live_fill(&events[0].event, "1001", 0.003, true);

    // The position check runs only once recovery has accounted for the order.
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().position_reads < 2 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.poll().is_empty());
    venue.check_health().unwrap();
}

#[test]
fn a_repeated_poll_or_recovery_does_not_republish_a_live_match_id() {
    let mut orders = test_orders();
    let body = orders
        .prepare_submit(&submit_req("a", Side::Buy, 50000.0, 0.003, true))
        .unwrap();
    let open = || {
        serde_json::from_value(json!({
            "order_id": "7", "client_order_id": body.client_order_id
        }))
        .unwrap()
    };
    read(&mut recovery(&orders), &mut orders, &[open()], &[]);
    let page = live_trades([live_trade("1001", "7", "0.0012", 1_798_672_313_948)]);
    let events = apply_trades(&mut orders, &page, 1).unwrap();
    assert_eq!(events.len(), 1);
    assert_live_fill(&events[0].event, "1001", 0.0012, false);
    assert!(apply_trades(&mut orders, &page, 2).unwrap().is_empty());
    assert!(read(&mut recovery(&orders), &mut orders, &[open()], &page).is_empty());
    orders.check_position(0.0012).unwrap();
}

/// Without a client order ID on the trade, `order_id` is the only link to a
/// submit whose ack was lost. The fill waits until history identifies it.
#[test]
fn live_trade_waits_for_history_to_identify_an_uncertain_submit() {
    let mut orders = test_orders();
    let body = orders
        .prepare_submit(&submit_req("lost", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let mut rec = recovery(&orders);
    let page = live_trades([live_trade("1001", "7", "0.002", 1_798_672_313_948)]);
    assert!(read(&mut rec, &mut orders, &[], &page).is_empty());
    assert_eq!(rec.episode.step, Some(Step::Read));
    assert!(rec.needs_history(&[], &orders));
    rec.remember_history(vec![
        serde_json::from_value(json!({
            "order_id": "7", "client_order_id": body.client_order_id, "status": 2
        }))
        .unwrap(),
    ]);
    let events = read(&mut rec, &mut orders, &[], &page);
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert_live_fill(&events[1].event, "1001", 0.002, true);
    assert_eq!(rec.episode.step, Some(Step::Position));
    orders.check_position(0.002).unwrap();
}

/// If two of our orders trade with each other, both sides may share a match ID.
#[test]
fn two_own_orders_sharing_a_match_id_both_fill() {
    for recovering in [false, true] {
        let mut orders = test_orders();
        let mut open = Vec::new();
        for (id, venue, side) in [("buy", "7", Side::Buy), ("sell", "8", Side::Sell)] {
            let body = orders
                .prepare_submit(&submit_req(id, side, 50000.0, 0.002, false))
                .unwrap();
            open.push(
                serde_json::from_value(json!({
                    "order_id": venue, "client_order_id": body.client_order_id
                }))
                .unwrap(),
            );
        }
        read(&mut recovery(&orders), &mut orders, &open, &[]);
        let page = live_trades(
            ["7", "8"].map(|order| live_trade("1001", order, "0.002", 1_798_672_313_948)),
        );
        let events = if recovering {
            read(&mut recovery(&orders), &mut orders, &[], &page)
        } else {
            apply_trades(&mut orders, &page, 1).unwrap()
        };
        let sides: Vec<_> = events
            .iter()
            .map(|event| match &event.event {
                OrderEvent::Filled {
                    fill_id,
                    side,
                    left_book: true,
                    ..
                } if fill_id == "1001" => *side,
                other => panic!("expected a complete fill, got {other:?}"),
            })
            .collect();
        assert_eq!(sides, [Side::Buy, Side::Sell]);
        assert!(apply_trades(&mut orders, &page, 2).unwrap().is_empty());
        orders.check_position(0.0).unwrap();
    }
}

#[test]
fn a_trade_without_a_usable_id_is_an_error() {
    let mut row = live_trade("", "7", "0.002", 1_798_672_313_948);
    for id in [Some(json!("")), Some(Value::Null), None] {
        match id {
            Some(id) => row["match_id"] = id,
            None => drop(row.as_object_mut().unwrap().remove("match_id")),
        }
        let page = live_trades([row.clone()]);
        let mut orders = test_orders();
        let error = apply_trades(&mut orders, &page, 1).unwrap_err();
        assert!(error.to_string().contains("no usable trade ID"), "{error}");
        let mut rec = recovery(&orders);
        let snapshot = rec.open(&mut orders, &[], &[]).unwrap();
        let error = rec
            .reconcile(&mut orders, snapshot, &page, &mut vec![], 1)
            .unwrap_err();
        assert!(error.to_string().contains("no usable trade ID"), "{error}");
    }

    // Startup could not tell this trade from a new fill later.
    let server = FakeTravixServer::start(FakeState {
        trades: vec![row],
        ..Default::default()
    });
    let signer = TravixSigner::from_private_key_hex(TEST_KEY).unwrap();
    let Err(error) = spawn_live_venue_with(test_config(&server), signer, RecoveryLimits::default())
    else {
        panic!("expected startup to refuse a trade without an ID");
    };
    assert!(error.to_string().contains("no usable trade ID"), "{error}");
}

#[test]
fn trade_records_accept_every_id_name_alone_or_together() {
    let id = |row: Value| {
        serde_json::from_value::<super::rest::UserTradeRecord>(row)
            .unwrap()
            .trade_id_str()
    };
    for name in ["match_id", "matchId", "trade_id", "tradeId", "id"] {
        assert_eq!(id(json!({ name: "5" })), "5", "{name}");
        assert_eq!(id(json!({ name: 5 })), "5", "{name}");
    }
    assert_eq!(
        id(json!({"id": "3", "trade_id": "2", "match_id": "1"})),
        "1"
    );
    assert_eq!(id(json!({"id": "3", "tradeId": "2", "match_id": ""})), "2");
    assert_eq!(id(json!({"id": "3", "trade_id": null})), "3");
}

#[test]
fn trade_fee_prefers_actual_fee_over_fee() {
    let fee = |row: Value| {
        serde_json::from_value::<super::rest::UserTradeRecord>(row)
            .unwrap()
            .net_fee_quote()
    };
    assert_eq!(
        fee(json!({"fee": "0.5", "actual_fee": "0.25", "actual_rebate": "0"})),
        0.25
    );
    assert_eq!(fee(json!({"fee": "0.5"})), 0.5);
}

/// Wait for the worker to stop, returning its error and the events before it.
fn wait_fatal(venue: &mut crate::WorkerVenue) -> (String, Vec<OrderEvent>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut events = Vec::new();
    loop {
        let health = venue.check_health();
        events.extend(venue.poll());
        if let Err(error) = health {
            return (error.to_string(), events);
        }
        assert!(Instant::now() < deadline, "worker did not stop");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_fill_before_an_unusable_trade_is_published_before_stopping() {
    let (server, mut venue) = connect_with_old_trade();
    let oid = accept_order(&mut venue, "maker", 0.003);
    server.state.lock().unwrap().trades.extend([
        live_trade("1001", &oid, "0.0012", 1_798_672_313_948),
        live_trade("", &oid, "0.0018", 1_798_672_314_948),
    ]);
    push_live_order(&server, &oid, 1, "0.003");
    let (error, events) = wait_fatal(&mut venue);
    assert!(error.contains("no usable trade ID"), "{error}");
    assert_eq!(events.len(), 1, "{events:?}");
    assert_live_fill(&events[0], "1001", 0.0012, false);
}

#[test]
fn a_reversed_trade_stops_the_worker() {
    let (server, mut venue) = connect_with_old_trade();
    server.push_ws(json!({"type": "subscribed", "channel": "v1_trade_reverted/42"}));
    accept_order(&mut venue, "maker", 0.003);
    venue.check_health().unwrap();
    server.push_ws(json!({
        "type": "channel_data", "channel": "v1_trade_reverted/42", "contents": {}
    }));
    let (error, _) = wait_fatal(&mut venue);
    assert!(error.contains("reversed a trade"), "{error}");
    assert_eq!(server.state.lock().unwrap().canceled_ids.len(), 1);
}

/// An order as the live API sends it, in open orders and in history. Field
/// names and types are real.
fn live_order(client_order_id: &str, status: u8, filled: &str) -> Value {
    json!({
        "order_id": "7", "client_order_id": client_order_id, "pair_name": "BTC-USDC",
        "side": 1, "is_market": false, "price": "50000.000000000000000000",
        "quantity": "0.002000000000000000", "filled_quantity": filled, "lever": 5,
        "time_in_force": 4, "status": status, "created_at": "1798670000000",
        "updated_at": "1798670000200", "reduce_only": false, "is_liquidation": false,
        "liq_phase": 0, "frozen_amount": "0.000000000000000000", "margin_type": 1,
        "reverse_id": "0", "reverse_order_role": 0, "item_type": 1,
        "trigger_condition": null, "confirmed_filled_quantity": "0",
        "confirmed_status": 0, "finality_state": 0, "terminal_kind": 0,
        "order_state_version": "0", "amount": "0.000000000000000000",
        "filled_notional": "0", "position_scope": 0, "position_instance_id": "0"
    })
}

/// Live history also lists open orders. Such a row identifies a submit whose
/// response was lost, but must not end it.
#[test]
fn live_history_identifies_an_uncertain_submit_without_ending_an_open_order() {
    let row = |body: &super::rest::PlaceOrderBody, status, filled| {
        serde_json::from_value(live_order(&body.client_order_id, status, filled)).unwrap()
    };
    for filled in [false, true] {
        let mut orders = test_orders();
        let request = submit_req("lost", Side::Buy, 50000.0, 0.002, true);
        let body = orders.prepare_submit(&request).unwrap();
        let mut rec = recovery(&orders);
        assert!(read(&mut rec, &mut orders, &[], &[]).is_empty());
        assert!(rec.needs_history(&[], &orders));
        rec.remember_history(vec![row(&body, 0, "0.000000000000000000")]);
        let events = read(&mut rec, &mut orders, &[], &[]);
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
        assert_eq!(rec.episode.step, Some(Step::Read));
        assert!(rec.needs_history(&[], &orders));

        if filled {
            rec.remember_history(vec![row(&body, 2, "0.002000000000000000")]);
            let page = live_trades([live_trade("1001", "7", "0.002", 1_798_672_313_948)]);
            let events = read(&mut rec, &mut orders, &[], &page);
            assert_eq!(events.len(), 1);
            assert_live_fill(&events[0].event, "1001", 0.002, true);
        } else {
            rec.remember_history(vec![row(&body, 3, "0.000000000000000000")]);
            let events = read(&mut rec, &mut orders, &[], &[]);
            assert_eq!(events.len(), 1);
            assert!(matches!(events[0].event, OrderEvent::Expired { .. }));
            assert_eq!(events[0].venue_ts, Some(1_798_670_000_200_000_000));
        }
        assert_eq!(rec.episode.step, Some(Step::Position));
    }
}

#[test]
fn live_open_order_identifies_an_uncertain_submit() {
    let mut orders = test_orders();
    let body = orders
        .prepare_submit(&submit_req("lost", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let open = serde_json::from_value(live_order(&body.client_order_id, 0, "0")).unwrap();
    let mut rec = recovery(&orders);
    let events = read(&mut rec, &mut orders, &[open], &[]);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert_eq!(events.len(), 1);
    assert_eq!(rec.episode.step, Some(Step::Position));
}

/// The private stream's report of a requested cancel, with the captured values.
#[test]
fn live_cancel_report_confirms_a_cancel() {
    let mut orders = test_orders();
    let request = submit_req("a", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&request).unwrap();
    let ack = super::rest::OrderAck {
        order_id: "7".into(),
    };
    orders
        .on_submit_ack(&request.internal_order_id, &ack, 1)
        .unwrap();
    let report = |status: u8, filled: &str| {
        serde_json::from_value(json!({
            "order_id": "7", "client_order_id": body.client_order_id, "pair_id": 1,
            "status": status, "filled_quantity": filled, "leave_qty": "0.002",
            "reason": 1, "reason_message": "matching terminal fact resolved order",
            "chain_status": 0, "confirmed_status": 0, "terminal_kind": 5, "finality_state": 5,
            "order_state_version": 1, "updated_at": 1_798_670_000_200u64
        }))
        .unwrap()
    };
    let opened = orders.on_ws_order_update(&report(0, "0"), 2).unwrap();
    assert!(opened.events.is_empty() && !opened.needs_trade_sync);
    orders
        .prepare_cancel(&CancelOrderRequest {
            timestamp: 3,
            internal_order_id: request.internal_order_id.clone(),
            actor_id: request.actor_id.clone(),
            instrument: request.instrument.clone(),
            side: request.side,
            venue_order_id: Some("7".into()),
        })
        .unwrap();
    let closed = orders
        .on_ws_order_update(&report(3, "0.000000000000000000"), 4)
        .unwrap();
    assert!(matches!(
        closed.events[..],
        [crate::worker::VenueEvent {
            event: OrderEvent::CancelAccepted { .. },
            ..
        }]
    ));
    assert!(!closed.needs_trade_sync && !closed.needs_recovery);
}

#[test]
fn live_position_is_read_with_its_sign() {
    let positions: Vec<super::rest::PositionRecord> = serde_json::from_value(json!([{
        "position_id": "5000000001", "pair_name": "BTC-USDC", "side": 1,
        "quantity": "0.001200000000000000", "entry_price": "50000.000000000000000000",
        "leverage": 5, "status": "active", "created_at": "1798670000000",
        "tpsl_summary": {"tp_count": 0, "tp_available_size": "0.0012"},
        "confirmed_quantity": "0", "margin_type": 1, "position_scope": 0
    }]))
    .unwrap();
    assert_eq!(
        super::rest::net_position_for_pair(&positions, "BTC-USDC").unwrap(),
        0.0012
    );
}

fn wait_until(server: &FakeTravixServer, what: &str, done: impl Fn(&FakeState) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done(&server.state.lock().unwrap()) {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn cancel_req(id: &str, venue_id: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("test"),
        instrument: InstrumentId::from("TRAVIX.BTCUSDCP"),
        side: Side::Buy,
        venue_order_id: Some(venue_id.into()),
    }
}

#[test]
fn stuck_submits_do_not_delay_cancels_or_fills() {
    use super::requests::DEFAULT_MAX_IN_FLIGHT as MAX_IN_FLIGHT;
    let (server, mut venue) = connect_with_old_trade();
    let filled = accept_order(&mut venue, "filled", 0.003);
    let canceled = accept_order(&mut venue, "canceled", 0.003);
    let _ = venue.poll_action_lifecycle_timestamps();

    server.state.lock().unwrap().hold_submits = true;
    let count = MAX_IN_FLIGHT + 2;
    for i in 0..count {
        venue
            .submit(submit_req(
                &format!("stuck-{i}"),
                Side::Buy,
                49000.0,
                0.002,
                true,
            ))
            .unwrap();
    }
    wait_until(&server, "the submits", |st| {
        st.held_submits == MAX_IN_FLIGHT
    });

    // A cancel is sent, and a fill is read and published, past stuck submits.
    venue.cancel(cancel_req("canceled", &canceled)).unwrap();
    wait_until(&server, "the cancel", |st| {
        st.canceled_ids.contains(&canceled)
    });
    push_live_order(&server, &canceled, 3, "0");
    let events = wait_events(&mut venue, 1);
    assert!(
        matches!(events[0].event, OrderEvent::CancelAccepted { .. }),
        "{events:?}"
    );
    server.state.lock().unwrap().trades.push(live_trade(
        "1001",
        &filled,
        "0.003",
        1_798_672_313_948,
    ));
    push_live_order(&server, &filled, 2, "0.003");
    let events = wait_events(&mut venue, 1);
    assert_live_fill(&events[0].event, "1001", 0.003, true);

    // The two submits over the limit wait for a slot.
    assert_eq!(server.state.lock().unwrap().held_submits, MAX_IN_FLIGHT);
    server.state.lock().unwrap().hold_submits = false;
    let events = wait_events(&mut venue, count);
    assert_eq!(events.len(), count);
    assert!(
        events
            .iter()
            .all(|e| matches!(e.event, OrderEvent::Accepted { .. })),
        "{events:?}"
    );
    let timings = crate::worker::wait_for_send_timings(
        &mut venue,
        count + 1,
        crate::worker::WriteTime::Unmeasured,
    );
    assert!(timings.iter().all(|(_, sent)| *sent), "{timings:?}");
    venue.check_health().unwrap();
}

#[test]
fn cancels_in_flight_are_limited() {
    // Set in the config, instead of the default.
    const MAX_IN_FLIGHT: usize = 3;
    let (server, mut venue) = connect_with_limit(Some(MAX_IN_FLIGHT));
    let count = MAX_IN_FLIGHT + 2;
    let orders: Vec<_> = (0..count)
        .map(|i| {
            (
                format!("o-{i}"),
                accept_order(&mut venue, &format!("o-{i}"), 0.002),
            )
        })
        .collect();
    server.state.lock().unwrap().hold_cancels = true;
    for (id, venue_id) in &orders {
        venue.cancel(cancel_req(id, venue_id)).unwrap();
    }
    wait_until(&server, "the cancels", |st| {
        st.held_cancels == MAX_IN_FLIGHT
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        server.state.lock().unwrap().canceled_ids.len(),
        MAX_IN_FLIGHT
    );
    server.state.lock().unwrap().hold_cancels = false;
    wait_until(&server, "the rest", |st| st.canceled_ids.len() == count);
}

#[test]
fn a_trade_rest_has_not_listed_yet_is_read_again_without_reconnecting() {
    let (server, mut venue) = connect_with_old_trade();
    let oid = accept_order(&mut venue, "maker", 0.003);
    {
        let mut st = server.state.lock().unwrap();
        st.lagging_reads = 3;
        st.trades
            .push(live_trade("1001", &oid, "0.003", 1_798_672_313_948));
    }
    push_live_order(&server, &oid, 2, "0.003");
    let events = wait_events(&mut venue, 1);
    assert_eq!(events.len(), 1);
    assert_live_fill(&events[0].event, "1001", 0.003, true);
    let st = server.state.lock().unwrap();
    assert_eq!(st.connects, 1);
    assert_eq!(
        st.trade_reads, 5,
        "one at startup, three behind, one complete"
    );
}

#[test]
fn a_trade_missing_for_too_long_starts_recovery() {
    let (server, mut venue) = connect_with_old_trade();
    let oid = accept_order(&mut venue, "maker", 0.003);
    {
        let mut st = server.state.lock().unwrap();
        st.lagging_reads = usize::MAX;
        st.trades
            .push(live_trade("1001", &oid, "0.003", 1_798_672_313_948));
        st.positions = vec![json!({"pair_name": "BTC-USDC", "side": 1, "quantity": "0.003"})];
    }
    push_live_order(&server, &oid, 2, "0.003");
    wait_until(&server, "a reconnect", |st| st.connects == 2);
    server.state.lock().unwrap().lagging_reads = 0;
    let events = wait_events(&mut venue, 1);
    assert_live_fill(&events[0].event, "1001", 0.003, true);
}

#[test]
fn fills_on_other_orders_do_not_postpone_recovery() {
    let (server, mut venue) = connect_with_old_trade();
    let missing = accept_order(&mut venue, "missing", 0.003);
    let others: Vec<_> = (0..12)
        .map(|i| accept_order(&mut venue, &format!("o-{i}"), 0.003))
        .collect();
    push_live_order(&server, &missing, 2, "0.003");
    for (i, order) in others.iter().enumerate() {
        let trade = live_trade(&format!("20{i:02}"), order, "0.003", 1_798_672_313_948);
        server.state.lock().unwrap().trades.push(trade);
        push_live_order(&server, order, 2, "0.003");
        std::thread::sleep(Duration::from_millis(300));
        if server.state.lock().unwrap().connects == 2 {
            return;
        }
    }
    panic!("no recovery while other orders kept filling");
}

#[test]
fn a_hung_trade_read_starts_recovery() {
    let (server, mut venue) = connect_with_old_trade();
    let order = accept_order(&mut venue, "maker", 0.003);
    server.state.lock().unwrap().hang_trade_reads = true;
    push_live_order(&server, &order, 2, "0.003");
    wait_until(&server, "a reconnect", |st| st.connects == 2);
}

/// The trade names only an order ID that the held reply would have supplied.
#[test]
fn a_fill_read_before_its_submit_is_answered_waits_for_the_answer() {
    let (server, mut venue) = connect_with_old_trade();
    let first = accept_order(&mut venue, "first", 0.003);
    let other = accept_order(&mut venue, "other", 0.003);
    server.state.lock().unwrap().hold_submits = true;
    venue
        .submit(submit_req("second", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    wait_until(&server, "the submit", |st| st.held_submits == 1);
    {
        let mut st = server.state.lock().unwrap();
        let second = st
            .open_orders
            .keys()
            .find(|id| **id != first && **id != other)
            .unwrap()
            .clone();
        st.trades
            .push(live_trade("1001", &second, "0.002", 1_798_672_313_900));
        st.trades
            .push(live_trade("1002", &first, "0.003", 1_798_672_313_948));
    }
    push_live_order(&server, &first, 2, "0.003");
    let events = wait_events(&mut venue, 1);
    assert_eq!(events.len(), 1);
    assert_live_fill(&events[0].event, "1002", 0.003, true);

    // However long the answer takes, cancels still go out.
    std::thread::sleep(Duration::from_millis(2500));
    venue.cancel(cancel_req("other", &other)).unwrap();
    wait_until(&server, "the cancel", |st| st.canceled_ids.contains(&other));
    server.state.lock().unwrap().hold_submits = false;
    let events = wait_events(&mut venue, 2);
    assert!(
        matches!(events[0].event, OrderEvent::Accepted { .. }),
        "{events:?}"
    );
    assert_live_fill(&events[1].event, "1001", 0.002, true);
    assert_eq!(server.state.lock().unwrap().connects, 1);
}

#[test]
fn only_a_submit_unanswered_when_a_trade_was_read_can_explain_it() {
    let mut orders = test_orders();
    let first = submit_req("first", Side::Buy, 50000.0, 0.002, true);
    orders.prepare_submit(&first).unwrap();
    let page = live_trades([live_trade("1001", "foreign", "0.002", 1_798_672_313_948)]);
    assert!(apply_trades(&mut orders, &page, 1).unwrap().is_empty());
    assert!(orders.holds_trades());

    // The first submit turns out to be another order. A later submit cannot
    // have caused the trade, so nothing explains it.
    orders
        .prepare_submit(&submit_req("later", Side::Buy, 50000.0, 0.002, true))
        .unwrap();
    let ack = super::rest::OrderAck {
        order_id: "7".into(),
    };
    orders
        .on_submit_ack(&first.internal_order_id, &ack, 2)
        .unwrap();
    let error = apply_trades(&mut orders, &page, 3).unwrap_err();
    assert!(error.to_string().contains("unknown order"), "{error}");
}

#[test]
fn recovery_waits_for_submits_in_flight_and_refuses_queued_ones() {
    use super::requests::DEFAULT_MAX_IN_FLIGHT as MAX_IN_FLIGHT;
    let (server, mut venue) = connect_with_old_trade();
    server.state.lock().unwrap().hold_submits = true;
    for i in 0..=MAX_IN_FLIGHT {
        venue
            .submit(submit_req(
                &format!("o-{i}"),
                Side::Buy,
                49000.0,
                0.002,
                true,
            ))
            .unwrap();
    }
    wait_until(&server, "the submits", |st| {
        st.held_submits == MAX_IN_FLIGHT
    });
    server.drop_ws();
    let events = wait_events(&mut venue, 1);
    assert!(
        matches!(&events[0].event, OrderEvent::Rejected {
            internal_order_id, reason: RejectReason::Reconnecting(_), ..
        } if internal_order_id.as_str() == format!("o-{MAX_IN_FLIGHT}")),
        "{events:?}"
    );
    assert_eq!(
        server.state.lock().unwrap().connects,
        1,
        "recovered with submits in flight"
    );
    server.state.lock().unwrap().hold_submits = false;
    let events = wait_events(&mut venue, MAX_IN_FLIGHT);
    assert_eq!(events.len(), MAX_IN_FLIGHT);
    assert!(
        events
            .iter()
            .all(|e| matches!(e.event, OrderEvent::Accepted { .. })),
        "{events:?}"
    );
    wait_until(&server, "recovery", |st| st.position_reads == 2);
    assert!(venue.poll().is_empty());
    venue.check_health().unwrap();
    assert_eq!(
        server.state.lock().unwrap().open_orders.len(),
        MAX_IN_FLIGHT
    );
}

#[test]
fn shutdown_cancels_an_order_whose_submit_was_in_flight() {
    let (server, mut venue) = connect_with_old_trade();
    let resting = accept_order(&mut venue, "resting", 0.002);
    {
        let mut st = server.state.lock().unwrap();
        st.hold_submits = true;
    }
    venue
        .submit(submit_req("late", Side::Buy, 49000.0, 0.002, true))
        .unwrap();
    wait_until(&server, "the submit", |st| st.held_submits == 1);
    let late = {
        let mut st = server.state.lock().unwrap();
        let late = st
            .open_orders
            .keys()
            .find(|id| **id != resting)
            .unwrap()
            .clone();
        // Hide it from the first sweep, as a lagging REST list would.
        st.open_orders.remove(&late);
        late
    };
    let stopping = std::thread::spawn(move || drop(venue));
    wait_until(&server, "the first sweep", |st| {
        st.canceled_ids.contains(&resting)
    });
    assert!(!server.state.lock().unwrap().canceled_ids.contains(&late));
    server.state.lock().unwrap().hold_submits = false;
    stopping.join().unwrap();
    wait_until(&server, "the last sweep", |st| {
        st.canceled_ids.contains(&late)
    });
}

/// An order the last sweep could not cancel is left resting. One the venue
/// says has already ended is not.
#[test]
fn a_refused_final_cancel_is_logged_as_left_resting() {
    let recording = crate::events::recording::Recording::start();
    let (server, mut venue) = connect_with_old_trade();
    let refused = accept_order(&mut venue, "refused", 0.002);
    let filled = accept_order(&mut venue, "filled", 0.002);
    accept_order(&mut venue, "canceled", 0.002);
    {
        let mut st = server.state.lock().unwrap();
        // One the strategy never heard of, which only the listing finds.
        let unknown = st.open_orders[&refused].clone();
        st.open_orders.insert("777".into(), unknown);
        st.open_orders.get_mut("777").unwrap()["orderId"] = json!("777");
        st.refuse_cancels = [
            (refused.clone(), (100, "try later")),
            (filled, (100, "order already filled")),
            ("777".into(), (100, "try later")),
        ]
        .into();
    }
    drop(venue);
    let events = recording.take();
    assert_eq!(events.len(), 2, "{events:?}");
    for (event, id) in events.iter().zip([refused.as_str(), "777"]) {
        assert_eq!(event["event"], "strategy.order.left_resting");
        assert!(event["error"].starts_with(&format!("{id}: ")), "{event:?}");
    }
}

/// While a submit is unanswered, a second sweep follows the first, so only
/// what the second cannot cancel is left resting.
#[test]
fn only_the_last_sweep_logs_orders_left_resting() {
    for recovers in [true, false] {
        let recording = crate::events::recording::Recording::start();
        let (server, mut venue) = connect_with_old_trade();
        let resting = accept_order(&mut venue, "resting", 0.002);
        {
            let mut st = server.state.lock().unwrap();
            st.hold_submits = true;
            st.fail_open_orders = true;
            st.refuse_cancels = [(resting.clone(), (100, "try later"))].into();
        }
        venue
            .submit(submit_req("late", Side::Buy, 49000.0, 0.002, true))
            .unwrap();
        wait_until(&server, "the submit", |st| st.held_submits == 1);
        let first_sweep_done = || {
            let logged = recording.peek();
            logged.iter().any(|event| event.contains_key("order_id"))
        };
        std::thread::scope(|scope| {
            scope.spawn(|| drop(venue));
            let deadline = Instant::now() + Duration::from_secs(5);
            while !first_sweep_done() {
                assert!(Instant::now() < deadline, "the first sweep");
                std::thread::sleep(Duration::from_millis(5));
            }
            let mut st = server.state.lock().unwrap();
            if recovers {
                st.refuse_cancels.clear();
                st.fail_open_orders = false;
            }
            st.hold_submits = false;
        });
        let events = recording.take();
        let names: Vec<_> = events.iter().map(|event| event["event"].as_str()).collect();
        let (first, last) = names.split_at(2);
        assert_eq!(first, ["strategy.order.cancel_failed"; 2]);
        let left = if recovers { 0 } else { 2 };
        assert_eq!(last, vec!["strategy.order.left_resting"; left]);
    }
}

#[test]
fn a_reply_after_the_private_stream_ended_the_order_adds_no_event() {
    let mut orders = test_orders();
    let request = submit_req("a", Side::Buy, 50000.0, 0.002, true);
    let body = orders.prepare_submit(&request).unwrap();
    let report = |status: u8| {
        serde_json::from_value(json!({
            "order_id": "7", "client_order_id": body.client_order_id, "pair_id": 1,
            "status": status, "filled_quantity": "0"
        }))
        .unwrap()
    };
    let refused = || RejectReason::VenueError("refused".into());
    let id = &request.internal_order_id;

    // Once the stream names the order, a refusal contradicts it.
    orders.on_ws_order_update(&report(0), 1).unwrap();
    assert!(orders.on_submit_reject(id, refused(), 2).is_err());
    let conflict = super::rest::OrderAck {
        order_id: "8".into(),
    };
    assert!(orders.on_submit_ack(id, &conflict, 2).is_err());

    let ack = super::rest::OrderAck {
        order_id: "7".into(),
    };
    assert_eq!(orders.on_submit_ack(id, &ack, 3).unwrap().len(), 1);
    orders.prepare_cancel(&cancel_req("a", "7")).unwrap();
    let closed = orders.on_ws_order_update(&report(3), 4).unwrap().events;
    assert!(matches!(closed[0].event, OrderEvent::CancelAccepted { .. }));
    let gone = RejectReason::OrderNotLive("gone".into());
    assert!(orders.on_cancel_reject(id, gone, 5).is_empty());
    assert!(orders.on_submit_ack(id, &ack, 5).unwrap().is_empty());
    assert!(
        orders
            .on_submit_reject(id, refused(), 5)
            .unwrap()
            .is_empty()
    );
}
