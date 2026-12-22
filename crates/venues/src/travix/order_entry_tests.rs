use super::live::{TravixLiveConfig, spawn_live_venue_with};
use super::signing::TravixSigner;
use super::{DEFINITION_SCHEMA_VERSION, MarketDefinition};
use crate::live_session::RecoveryLimits;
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
    next_order_id: u64,
    open_orders: HashMap<String, Value>,
    trades: Vec<Value>,
    positions: Vec<Value>,
    canceled_ids: Vec<String>,
    reject_next_submit: Option<(i64, String)>,
    ws_tx: Option<mpsc::UnboundedSender<WsControl>>,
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

                while shutdown_rx.try_recv().is_err() {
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
        let tx = self.state.lock().unwrap().ws_tx.clone().expect("ws connected");
        let _ = tx.send(WsControl::Send(payload.to_string()));
    }

    fn drop_ws(&self) {
        let tx = self.state.lock().unwrap().ws_tx.clone().expect("ws connected");
        let _ = tx.send(WsControl::Drop);
    }
}

async fn handle_ws(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let _ = ws
        .send(Message::Text(
            json!({"type": "welcome", "message": "connected"}).to_string().into(),
        ))
        .await;
    let (tx, mut rx) = mpsc::unbounded_channel::<WsControl>();
    state.lock().unwrap().ws_tx = Some(tx);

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
            let st = state.lock().unwrap();
            let orders: Vec<Value> = st.open_orders.values().cloned().collect();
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
                    "200 OK",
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
        ("DELETE", p) if p.starts_with("/api/v1/order/") => {
            let oid = p.trim_start_matches("/api/v1/order/").to_string();
            let mut st = state.lock().unwrap();
            st.canceled_ids.push(oid.clone());
            st.open_orders.remove(&oid);
            (
                "200 OK",
                json!({
                    "error": {"code": 1, "message": ""},
                    "order_id": oid,
                    "status": "CANCELED"
                }),
            )
        }
        ("GET", "/api/v1/order/trades") => {
            let st = state.lock().unwrap();
            (
                "200 OK",
                json!({
                    "error": {"code": 1, "message": ""},
                    "trades": st.trades
                }),
            )
        }
        ("GET", "/api/v1/position") => {
            let st = state.lock().unwrap();
            (
                "200 OK",
                json!({
                    "error": {"code": 1, "message": ""},
                    "positions": st.positions
                }),
            )
        }
        _ => ("404 Not Found", json!({"error": {"code": 404, "message": "not found"}})),
    };

    let body_bytes = resp_body.to_string();
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_bytes}",
        body_bytes.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

fn wait_events(venue: &mut crate::WorkerVenue, min: usize) -> Vec<monte_execution::TimedOrderEvent> {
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
    assert!(timings[0].timing.send_done_ts.is_some());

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
    assert_eq!(
        events[0].timing.venue_ts,
        Some(1_765_490_000_500_000_000)
    );

    // 4. Submit + cancel + WS CANCELED confirmation.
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
    while !server.state.lock().unwrap().canceled_ids.contains(&venue_oid2)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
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
    let events = wait_events(&mut venue, 1);
    assert!(matches!(&events[0].event, OrderEvent::CancelAccepted { .. }));
    let timings = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].internal_order_id.as_str(), "ord-2");
    assert!(timings[0].timing.send_start_ts.is_some());
}

#[test]
fn reconnect_recovery_reconciles_fills_and_position_and_shutdown_cancels_open() {
    let server = FakeTravixServer::start(FakeState::default());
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

    // Place another order and drop venue -> shutdown cancels it.
    venue
        .submit(submit_req("ord-shut", Side::Sell, 51000.0, 0.002, true))
        .unwrap();
    let events = wait_events(&mut venue, 1);
    let shut_oid = match &events[0].event {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };
    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(2);
    while !server.state.lock().unwrap().canceled_ids.contains(&shut_oid)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(server.state.lock().unwrap().canceled_ids.contains(&shut_oid));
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

#[test]
fn multi_fill_order_and_partial_fill_then_cancel_do_not_drop_fills() {
    use super::orders::{TravixOrders, WsOrderUpdate};
    use super::rest::{OpenOrderRecord, OrderAck, UserTradeRecord};
    use super::units::MarketUnits;

    let def = btc_def();
    let units = MarketUnits::new(&def).unwrap();
    let mut orders = TravixOrders::new(
        InstrumentId::from("TRAVIX.BTCUSDCP"),
        "BTC-USDC".into(),
        1,
        units,
        10,
        2,
        1,
        0.0,
        std::iter::empty(),
    );

    // 1. Multi-fill order where WS reports FILLED before trades are synced.
    let req1 = submit_req("multi-1", Side::Buy, 50000.0, 0.004, true);
    let body1 = orders.prepare_submit(&req1).unwrap();
    let _ = orders.on_submit_ack(
        &req1.internal_order_id,
        &OrderAck {
            order_id: "v-multi".into(),
            client_order_id: body1.client_order_id.clone(),
            status: "PENDING".into(),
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
    let fill_events = orders.apply_trades(&trades, 300).unwrap();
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
    let body2 = orders.prepare_submit(&req2).unwrap();
    let _ = orders.on_submit_ack(
        &req2.internal_order_id,
        &OrderAck {
            order_id: "v-pfc".into(),
            client_order_id: body2.client_order_id.clone(),
            status: "PENDING".into(),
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
    assert!(matches!(
        &res.events[0].event,
        OrderEvent::CancelAccepted { .. }
    ));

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
    let late_events = orders.apply_trades(&late_trade, 550).unwrap();
    assert_eq!(late_events.len(), 1);
    assert!(matches!(
        &late_events[0].event,
        OrderEvent::Filled {
            fill_id,
            left_book: true,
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
    let rec_events = orders
        .reconcile_open_orders_and_trades(&open_orders, &unacked_trade, 600)
        .unwrap();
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
