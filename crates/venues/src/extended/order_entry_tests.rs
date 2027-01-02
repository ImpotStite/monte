//! Fake Extended HTTP + WebSocket venue tests for order entry:
//! startup verification, resting-order cancel & foreign-market refusal,
//! submit/ack/fill/fee/venue_ts, post-only reject, modify (`cancelId`),
//! cancel, market-scoped `massCancel`, reconnect recovery with missed fill,
//! fatal on liquidation/unknown fill, shutdown cancel, and request timing.

use super::live::{
    ExtendedLiveConfig, ExtendedNetwork, connect_extended_live_venue, connect_with_limits,
};
use super::switch::SwitchTimings;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, OrderEvent, RejectReason, ReplaceOrderRequest,
    SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const TEST_PRIV: &str = "0x7a7ff6fd3cab02ccdcd4a572563f5976f8976899b03a39773795a3c486d4986";
const TEST_PUB: &str = "0x61c5e7e8339b7d56f197f54ea91b776776690e3232313de0f2ecbd0ef76f466";

pub(super) fn submit_req(
    id: &str,
    side: Side,
    price: f64,
    quantity: f64,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 0,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("test"),
        instrument: InstrumentId::from("EXTENDED.BTCUSDCP"),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only,
        reference_price: None,
    }
}

pub(super) fn cancel_req(id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 0,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("test"),
        instrument: InstrumentId::from("EXTENDED.BTCUSDCP"),
        side,
    }
}

fn connect_with_reconnect_limit(
    config: ExtendedLiveConfig,
    limit: Duration,
) -> Result<(crate::WorkerVenue, super::ExtendedStartupInfo), monte_execution::ExecutionError> {
    connect_with_limits(config, limit, SwitchTimings::default())
}

#[derive(Default)]
struct FakeState {
    ws_tx: Option<mpsc::UnboundedSender<WsCtrl>>,
    account: Option<crate::recovery_conformance::Account>,
    open_orders: Vec<Value>,
    order_history: Vec<Value>,
    history_reads: usize,
    position_reads: usize,
    trades: Vec<Value>,
    positions: Vec<Value>,
    placed_bodies: Vec<Value>,
    cancelled_external_ids: Vec<String>,
    mass_cancel_count: usize,
    dms_countdowns: Vec<u64>,
    dms_armed_at: Vec<std::time::Instant>,
    mass_cancel_delay: Duration,
    fail_dms: bool,
    fail_after_placement: bool,
    delayed_placement: bool,
    spot_status_before_trade: Option<&'static str>,
    roll_history_before_trade: bool,
    delayed_trade: Option<Value>,
    hidden_order: Option<Value>,
    next_venue_id: u64,
    failed_place_id: Option<String>,
    reject_next_place: Option<(u16, String)>,
    /// Paths whose next `GET` fails with a 503.
    fail_next_get: HashSet<&'static str>,
    hold_next_history: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    hold_next_submit: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    hold_next_dms: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    /// Submits to process at once but answer only when released, oldest first.
    hold_submit_replies: VecDeque<tokio::sync::oneshot::Receiver<()>>,
    /// Never answer a switch refresh.
    hang_dms: bool,
    /// Refuse this many switch refreshes with a 429.
    refuse_dms: usize,
    /// `POST`s and `DELETE`s in the order they were processed.
    requests: Vec<String>,
}

struct FakeServer {
    base_http: String,
    base_ws: String,
    state: Arc<Mutex<FakeState>>,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

enum WsCtrl {
    Send(String),
    Flushed(std::sync::mpsc::SyncSender<()>),
    Close,
}

impl FakeServer {
    fn start(initial: FakeState) -> Self {
        let state = Arc::new(Mutex::new(initial));
        let (shutdown, mut stop) = tokio::sync::oneshot::channel();
        let (ports_tx, ports_rx) = std::sync::mpsc::sync_channel::<(u16, u16)>(1);
        let thread_state = Arc::clone(&state);

        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let http_port = http_listener.local_addr().unwrap().port();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_port = ws_listener.local_addr().unwrap().port();
                let _ = ports_tx.send((http_port, ws_port));

                let http_state = Arc::clone(&thread_state);
                tokio::spawn(async move {
                    while let Ok((mut sock, _)) = http_listener.accept().await {
                        let st = Arc::clone(&http_state);
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 65536];
                            let n = match sock.read(&mut buf).await {
                                Ok(n) if n > 0 => n,
                                _ => return,
                            };
                            let req = String::from_utf8_lossy(&buf[..n]);
                            let first_line = req.lines().next().unwrap_or("");
                            let mut parts = first_line.split_whitespace();
                            let method = parts.next().unwrap_or("");
                            let path = parts.next().unwrap_or("");
                            let body_str = req.split("\r\n\r\n").nth(1).unwrap_or("");

                            if method == "POST" || path.starts_with("/api/v1/user/orders/history") {
                                let hold = if method == "GET" {
                                    st.lock().unwrap().hold_next_history.take()
                                } else if path == "/api/v1/user/order" {
                                    st.lock().unwrap().hold_next_submit.take()
                                } else if path.starts_with("/api/v1/user/deadmanswitch") {
                                    st.lock().unwrap().hold_next_dms.take()
                                } else {
                                    None
                                };
                                if path.starts_with("/api/v1/user/deadmanswitch")
                                    && st.lock().unwrap().hang_dms
                                {
                                    std::future::pending::<()>().await;
                                }
                                if let Some((arrived_tx, release_rx)) = hold {
                                    let _ = arrived_tx.send(());
                                    let _ = release_rx.await;
                                }
                            }

                            if method == "DELETE"
                                && let Some(id) = path.strip_prefix("/api/v1/user/order?externalId=")
                            {
                                let mut state = st.lock().unwrap();
                                if let Some(account) = &mut state.account
                                    && account.cancel(id, true)
                                {
                                    // A lost reply can precede or follow commitment.
                                    // Only an applied cancel has terminal history.
                                    if !account.open {
                                        let venue = account.placements.last().unwrap().0.parse::<u64>().unwrap();
                                        state.order_history.push(json!({
                                            "id": venue, "externalId": id, "market": "BTC-USD",
                                            "status": "CANCELLED", "filledQty": "0"
                                        }));
                                    }
                                    return;
                                }
                            }
                            if path == "/api/v1/user/order/massCancel" {
                                let delay = st.lock().unwrap().mass_cancel_delay;
                                if !delay.is_zero() {
                                    tokio::time::sleep(delay).await;
                                }
                            }
                            let (code, resp_body) = handle_http(method, path, body_str, &st);
                            if method == "POST" && path == "/api/v1/user/order" {
                                let hold = st.lock().unwrap().hold_submit_replies.pop_front();
                                if let Some(release) = hold {
                                    let _ = release.await;
                                }
                            }
                            let response = format!(
                                "HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                resp_body.len(),
                                resp_body
                            );
                            let _ = sock.write_all(response.as_bytes()).await;
                        });
                    }
                });

                loop {
                    let Ok((stream, _)) = (tokio::select! {
                        result = ws_listener.accept() => result,
                        _ = &mut stop => break,
                    }) else { break };
                    // Install a fresh queue before the handshake can complete.
                    // An old socket may still be draining during reconnect.
                    let (tx, mut rx) = mpsc::unbounded_channel();
                    thread_state.lock().unwrap().ws_tx = Some(tx);
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        loop {
                            tokio::select! {
                                ctrl = rx.recv() => {
                                    match ctrl {
                                        Some(WsCtrl::Send(text)) => {
                                            if ws.send(Message::Text(text.into())).await.is_err() {
                                                break;
                                            }
                                        }
                                        Some(WsCtrl::Flushed(tx)) => {
                                            let _ = tx.send(());
                                        }
                                        Some(WsCtrl::Close) | None => {
                                            let _ = ws.send(Message::Close(None)).await;
                                            break;
                                        }
                                    }
                                }
                                inbound = ws.next() => {
                                    if inbound.is_none() {
                                        break;
                                    }
                                }
                            }
                        }
                    });
                }
            });
        });

        let (http_port, ws_port) = ports_rx.recv().unwrap();
        Self {
            base_http: format!("http://127.0.0.1:{http_port}"),
            base_ws: format!("ws://127.0.0.1:{ws_port}"),
            state,
            _shutdown: shutdown,
        }
    }

    fn config(&self) -> ExtendedLiveConfig {
        ExtendedLiveConfig {
            instrument: InstrumentId::from("EXTENDED.BTCUSDCP"),
            market_name: "BTC-USD".to_owned(),
            network: ExtendedNetwork::Testnet,
            rest_url_override: Some(self.base_http.clone()),
            ws_url_override: Some(self.base_ws.clone()),
            api_key: "test-api-key".to_owned(),
            stark_private_key: TEST_PRIV.to_owned(),
            tick_size: 1.0,
            leverage: Some(10),
            max_requests_per_minute: None,
        }
    }

    fn push_ws(&self, v: Value) {
        self.send_ws(WsCtrl::Send(v.to_string()));
    }

    fn close_ws(&self) {
        self.send_ws(WsCtrl::Close);
    }

    fn send_ws(&self, command: WsCtrl) {
        let tx = self
            .state
            .lock()
            .unwrap()
            .ws_tx
            .clone()
            .expect("WS connected");
        tx.send(command).expect("current WS closed");
    }
}

fn handle_http(
    method: &str,
    path: &str,
    body: &str,
    state: &Arc<Mutex<FakeState>>,
) -> (u16, String) {
    let mut st = state.lock().unwrap();
    if method != "GET" {
        st.requests.push(format!("{method} {path}"));
    }
    if method == "GET" && st.fail_next_get.remove(path.split('?').next().unwrap()) {
        return (503, "unavailable".to_owned());
    }
    if method == "GET" && path.starts_with("/api/v1/info/markets") {
        let resp = json!({
            "status": "OK",
            "data": [{
                "name": "BTC-USD",
                "type": if st.spot_status_before_trade.is_some() { "SPOT" } else { "PERPETUAL" },
                "category": "Crypto",
                "assetName": "BTC",
                "assetPrecision": 5,
                "collateralAssetName": "USD",
                "collateralAssetPrecision": 6,
                "active": true,
                "status": "ACTIVE",
                "isRfq": false,
                "tradingConfig": {
                    "minOrderSize": "0.0001",
                    "minOrderSizeChange": "0.00001",
                    "minPriceChange": "1",
                    "maxLimitOrderValue": "15000000"
                },
                "l2Config": {
                    "type": "STARKX",
                    "collateralId": "0x1",
                    "collateralResolution": 1000000,
                    "syntheticId": "0x4254432d3600000000000000000000",
                    "syntheticResolution": 1000000
                }
            }]
        });
        return (200, resp.to_string());
    }
    if method == "GET" && path == "/api/v1/user/account/info" {
        return (
            200,
            json!({
                "status": "OK",
                "data": {
                    "status": "ACTIVE",
                    "l2Key": TEST_PUB,
                    "l2Vault": 10002,
                    "accountId": 42
                }
            })
            .to_string(),
        );
    }
    if method == "GET" && path.starts_with("/api/v1/user/fees") {
        return (
            200,
            json!({
                "status": "OK",
                "data": [{
                    "market": "BTC-USD",
                    "makerFeeRate": "0.00000",
                    "takerFeeRate": "0.00035"
                }]
            })
            .to_string(),
        );
    }
    if method == "PATCH" && path == "/api/v1/user/leverage" {
        return (
            200,
            json!({"status": "OK", "data": {"market": "BTC-USD", "leverage": "10"}}).to_string(),
        );
    }
    if method == "GET" && path.starts_with("/api/v1/user/orders/history") {
        st.history_reads += 1;
        if st.account.as_mut().is_some_and(|a| a.hide_history()) {
            return (200, json!({"status": "OK", "data": []}).to_string());
        }
        // Extended lists the newest order ID first unless asked to sort.
        let key = if path.contains("sort=UPDATED_AT") {
            "updatedTime"
        } else {
            "id"
        };
        let mut rows = st.order_history.clone();
        rows.sort_by_key(|row| std::cmp::Reverse(row[key].as_u64()));
        rows.truncate(100);
        return (200, json!({"status": "OK", "data": rows}).to_string());
    }
    if method == "GET" && path.starts_with("/api/v1/user/orders") {
        if let Some(account) = &mut st.account {
            if account.fail_read() {
                return (503, "unavailable".to_owned());
            }
            st.open_orders = account
                .snapshot()
                .map(|(id, client)| {
                    json!({
                        "id": id.parse::<u64>().unwrap(), "externalId": client,
                        "market": "BTC-USD", "status": "NEW"
                    })
                })
                .into_iter()
                .collect();
        }
        let response = json!({"status": "OK", "data": st.open_orders}).to_string();
        if let Some(order) = st.hidden_order.take() {
            st.open_orders.push(order);
        }
        return (200, response);
    }
    if method == "GET" && path.starts_with("/api/v1/user/trades") {
        let response = json!({"status": "OK", "data": st.trades}).to_string();
        if let Some(trade) = st.delayed_trade.take() {
            st.trades.push(trade);
            if st.roll_history_before_trade {
                st.order_history.clear();
            }
        }
        return (200, response);
    }
    if method == "GET" && path.starts_with("/api/v1/user/positions") {
        st.position_reads += 1;
        return (
            200,
            json!({"status": "OK", "data": st.positions}).to_string(),
        );
    }
    if method == "GET" && path == "/api/v1/user/balance" {
        return (
            200,
            json!({"status": "OK", "data": {"balance": "1000.5"}}).to_string(),
        );
    }
    if method == "GET" && path == "/api/v1/user/spot/balances" {
        return (
            200,
            json!({"status": "OK", "data": [{"asset": "BTC", "balance": "0.125"}]}).to_string(),
        );
    }
    if method == "POST" && path.starts_with("/api/v1/user/deadmanswitch") {
        if st.fail_dms {
            return (503, "unavailable".to_owned());
        }
        if st.refuse_dms > 0 {
            st.refuse_dms -= 1;
            return (429, String::new());
        }
        if let Some(v) = path.split("countdownTime=").nth(1)
            && let Ok(n) = v.parse::<u64>()
        {
            st.dms_countdowns.push(n);
            if n != 0 {
                st.dms_armed_at.push(std::time::Instant::now());
            }
        }
        return (200, json!({"status": "OK"}).to_string());
    }
    if method == "POST" && path == "/api/v1/user/order/massCancel" {
        if let Some(account) = &mut st.account {
            account.open = false;
        }
        st.mass_cancel_count += 1;
        st.open_orders.retain(|o| o["market"] != "BTC-USD");
        return (200, json!({"status": "OK"}).to_string());
    }
    if method == "POST" && path == "/api/v1/user/order" {
        let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        if let Some((status, err_body)) = st.reject_next_place.take() {
            st.failed_place_id = parsed["id"].as_str().map(str::to_owned);
            return (status, err_body);
        }
        let ext_id = parsed["id"].as_str().unwrap_or("").to_owned();
        st.placed_bodies.push(parsed);
        st.next_venue_id += 1;
        let vid = st.next_venue_id;
        if let Some(account) = &mut st.account {
            if let Some((id, client)) = account.place(vid.to_string(), ext_id) {
                let trade = json!({
                    "id": 777, "market": "BTC-USD", "orderId": id.parse::<u64>().unwrap(),
                    "externalOrderId": client, "side": "BUY", "price": "50000", "qty": "0.002",
                    "fee": "0", "tradeType": "TRADE", "createdTime": 1700000001000u64, "isTaker": false
                });
                st.trades.push(trade);
                st.positions = vec![json!({"market": "BTC-USD", "side": "LONG", "size": "0.002"})];
            }
            return (
                503,
                json!({"status": "ERROR", "error": {"code": 503, "message": "gateway"}})
                    .to_string(),
            );
        }
        if let Some(status) = st.spot_status_before_trade {
            let mut order = json!({
                "id": vid, "externalId": ext_id, "market": "BTC-USD", "status": status,
                "updatedTime": 1700000002000u64
            });
            if status != "FILLED" {
                order["filledQty"] = json!("0.001");
            }
            if status == "PARTIALLY_FILLED" {
                st.open_orders.push(order);
            } else {
                st.order_history.push(order);
            }
            if st.fail_after_placement {
                return (503, String::new());
            }
            st.delayed_trade = Some(json!({
                "id": 777, "market": "BTC-USD", "orderId": vid, "externalOrderId": ext_id,
                "side": "BUY", "price": "46700", "qty": "0.001", "fee": "0.0",
                "tradeType": "TRADE", "createdTime": 1700000001000u64, "isTaker": false
            }));
            return (200, json!({"status": "OK", "data": {}}).to_string());
        }
        if st.delayed_placement {
            st.hidden_order = Some(json!({
                "id": vid, "externalId": ext_id, "market": "BTC-USD", "status": "NEW"
            }));
            return (200, json!({"status": "OK", "data": {}}).to_string());
        }
        if st.fail_after_placement {
            st.open_orders.push(json!({
                "id": vid, "externalId": ext_id, "market": "BTC-USD", "status": "NEW"
            }));
            return (
                503,
                json!({"status": "ERROR", "error": {"code": 503, "message": "unavailable"}})
                    .to_string(),
            );
        }
        return (
            200,
            json!({"status": "OK", "data": {"id": vid, "externalId": ext_id}}).to_string(),
        );
    }
    if method == "DELETE" && path.starts_with("/api/v1/user/order?externalId=") {
        let ext = path.trim_start_matches("/api/v1/user/order?externalId=");
        st.cancelled_external_ids.push(ext.to_owned());
        return (200, json!({"status": "OK"}).to_string());
    }
    (
        404,
        json!({"status": "ERROR", "error": {"code": 404, "message": "not found"}}).to_string(),
    )
}

fn poll_events(venue: &mut crate::WorkerVenue, want: usize) -> Vec<OrderEvent> {
    let mut all = Vec::new();
    for _ in 0..100 {
        all.extend(venue.poll());
        if all.len() >= want {
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    all
}

#[test]
fn dead_man_switch_refreshes_through_a_full_countdown_of_queued_commands() {
    let server = FakeServer::start(FakeState {
        mass_cancel_delay: Duration::from_millis(100),
        ..Default::default()
    });
    let mut venue = connect_fast_switch(&server);
    for i in 0..34 {
        venue
            .cancel_all(vec![cancel_req(&format!("queued-{i}"), Side::Buy)])
            .unwrap();
    }
    let start = server.state.lock().unwrap().dms_armed_at[0];
    while start.elapsed() < FAST_COUNTDOWN + Duration::from_millis(100) {
        std::thread::sleep(Duration::from_millis(10));
        venue.check_health().unwrap();
    }
    let (completed, arms) = {
        let state = server.state.lock().unwrap();
        (state.mass_cancel_count, state.dms_armed_at.clone())
    };
    assert!((1..34).contains(&completed));
    assert!(
        arms.len() >= 3,
        "switch arming count during continuous load: {}",
        arms.len()
    );
    assert!(
        arms.windows(2)
            .all(|pair| pair[1] - pair[0] < FAST_COUNTDOWN)
    );
    assert!(arms.last().unwrap().elapsed() < FAST_COUNTDOWN);
}

#[test]
fn startup_requires_a_working_dead_man_switch() {
    let server = FakeServer::start(FakeState {
        fail_dms: true,
        ..Default::default()
    });
    let error = connect_extended_live_venue(server.config())
        .err()
        .expect("a failed timer must prevent order entry");
    assert!(
        error.to_string().contains("deadmanswitch HTTP 503"),
        "{error}"
    );
}

#[test]
fn empty_429_backs_off_without_recovery() {
    let server = FakeServer::start(FakeState {
        reject_next_place: Some((429, String::new())),
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("limited", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    assert!(matches!(
        poll_events(&mut venue, 1).as_slice(),
        [OrderEvent::Rejected {
            reason: RejectReason::RateLimited(_),
            ..
        }]
    ));
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 0);
}

#[test]
fn unresolved_submit_replays_other_fills_once_and_refreshes_switch() {
    let recording = crate::events::recording::Recording::start();
    let server = FakeServer::start(Default::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("first", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    for _ in 0..100 {
        if !server.state.lock().unwrap().placed_bodies.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    {
        let mut st = server.state.lock().unwrap();
        let ext = st.placed_bodies[0]["id"].clone();
        st.reject_next_place = Some((503, String::new()));
        st.trades.push(json!({
            "id": 777, "market": "BTC-USD", "orderId": 1, "externalOrderId": ext,
            "side": "BUY", "price": "46700", "qty": "0.001", "fee": "0.0",
            "tradeType": "TRADE", "createdTime": 1700000001000u64, "isTaker": false
        }));
    }
    venue
        .submit(submit_req("pending", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let events = poll_events(&mut venue, 2);
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Accepted { .. }, OrderEvent::Filled { internal_order_id, .. }]
                if internal_order_id.as_str() == "first"
        ),
        "{events:?}"
    );

    // Startup, immediate recovery refresh, then the next periodic refresh.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while server.state.lock().unwrap().dms_countdowns.len() < 3 {
        venue.check_health().unwrap();
        assert!(
            std::time::Instant::now() < deadline,
            "switch was not refreshed"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(venue.poll().is_empty());
    recording.take();
    drop(venue);
    let events = recording.take();
    let armed = |event: &&crate::events::recording::Fields| {
        event["event"] == "strategy.dead_man_switch.left_armed"
    };
    assert_eq!(events.iter().filter(armed).count(), 1, "{events:?}");
    let st = server.state.lock().unwrap();
    assert!(st.dms_countdowns.iter().all(|&secs| secs == 30));
}

fn recover_spot_fill(
    status: &'static str,
    qty: f64,
    expected: usize,
    roll_history_before_trade: bool,
) -> Vec<OrderEvent> {
    let server = FakeServer::start(FakeState {
        spot_status_before_trade: Some(status),
        roll_history_before_trade,
        ..Default::default()
    });
    let mut config = server.config();
    config.instrument = InstrumentId::from("EXTENDED.BTCUSDC");
    config.leverage = None;
    let mut request = submit_req("spot", Side::Buy, 46700.0, qty, true);
    request.instrument = config.instrument.clone();
    let (mut venue, _) = connect_extended_live_venue(config).unwrap();
    venue.submit(request).unwrap();
    let events = poll_events(&mut venue, expected);
    assert_eq!(server.state.lock().unwrap().placed_bodies.len(), 1);
    venue.check_health().unwrap();
    events
}

#[test]
fn spot_filled_history_waits_for_the_trade_before_resuming() {
    let events = recover_spot_fill("FILLED", 0.001, 2, false);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled {
                    left_book: true,
                    ..
                }
            ]
        ),
        "{events:?}"
    );
}

#[test]
fn spot_partial_fill_waits_for_trade_in_open_orders_and_cancelled_history() {
    let open = recover_spot_fill("PARTIALLY_FILLED", 0.002, 2, false);
    assert!(
        matches!(
            open.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled {
                    left_book: false,
                    ..
                }
            ]
        ),
        "{open:?}"
    );
    let cancelled = recover_spot_fill("CANCELLED", 0.002, 3, false);
    assert!(
        matches!(
            cancelled.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled {
                    left_book: false,
                    ..
                },
                OrderEvent::Expired { .. }
            ]
        ),
        "{cancelled:?}"
    );
}

#[test]
fn cancelled_history_survives_rolling_off_the_page_before_the_trade() {
    let events = recover_spot_fill("CANCELLED", 0.002, 3, true);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled {
                    left_book: false,
                    ..
                },
                OrderEvent::Expired {
                    timestamp: 1_700_000_002_000_000_000,
                    ..
                }
            ]
        ),
        "{events:?}"
    );
}

fn push_liquidation(server: &FakeServer) {
    server.push_ws(json!({
        "type": "TRADE", "data": {"trades": [{
            "id": 9999, "market": "ETH-USD", "orderId": 999, "side": "SELL",
            "price": "2500", "qty": "1.0", "fee": "0.0", "tradeType": "LIQUIDATION",
            "createdTime": 1700000002000u64, "isTaker": true
        }]}
    }));
}

#[test]
fn liquidation_queued_during_ambiguous_submit_stops_before_reconnect() {
    let server = FakeServer::start(FakeState {
        fail_after_placement: true,
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let (arrived_tx, arrived_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_submit = Some((arrived_tx, release_rx));
    venue
        .submit(submit_req("pending", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    arrived_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    push_liquidation(&server);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    server.send_ws(WsCtrl::Flushed(tx));
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    release_tx.send(()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains("LIQUIDATION"), "{err}");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "discarded original account update"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn spot_recovery_merges_buffered_trades_beyond_first_rest_page() {
    let server = FakeServer::start(FakeState {
        spot_status_before_trade: Some("FILLED"),
        fail_after_placement: true,
        ..Default::default()
    });
    let mut config = server.config();
    config.instrument = InstrumentId::from("EXTENDED.BTCUSDC");
    config.leverage = None;
    let mut request = submit_req("spot", Side::Buy, 46700.0, 0.101, true);
    request.instrument = config.instrument.clone();
    let (mut venue, _) = connect_extended_live_venue(config).unwrap();
    let trades: Vec<_> = (1..=101)
        .map(|id| {
            json!({
                "id": id, "market": "BTC-USD", "orderId": 1, "side": "BUY",
                "price": "46700", "qty": "0.001", "fee": "0.0", "tradeType": "TRADE",
                "createdTime": 1700000001000u64, "isTaker": false
            })
        })
        .collect();
    server.state.lock().unwrap().trades = trades[1..].to_vec();
    venue.submit(request).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().history_reads == 0 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    server.push_ws(json!({"type": "TRADE", "data": {"trades": trades}}));
    let events = poll_events(&mut venue, 102);
    assert_eq!(events.len(), 102);
    assert!(matches!(
        events.last(),
        Some(OrderEvent::Filled {
            left_book: true,
            ..
        })
    ));
    venue.check_health().unwrap();
}

#[test]
fn terminal_socket_report_resolves_submit_missing_from_rest() {
    for status in ["CANCELLED", "REJECTED"] {
        let server = FakeServer::start(FakeState {
            reject_next_place: Some((503, String::new())),
            ..Default::default()
        });
        let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
        venue
            .submit(submit_req("unknown", Side::Buy, 46700.0, 0.001, true))
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while server.state.lock().unwrap().history_reads == 0 {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        let ext = server
            .state
            .lock()
            .unwrap()
            .failed_place_id
            .clone()
            .unwrap();
        server.push_ws(json!({"type":"ORDER", "data":{"orders":[{
            "id": 77, "externalId": ext, "market":"BTC-USD", "status":status,
            "statusReason":"POST_ONLY_FAILED"
        }]}}));
        let events = poll_events(&mut venue, 1);
        assert!(
            matches!(events.as_slice(), [OrderEvent::Rejected { .. }]),
            "{events:?}"
        );
        venue.check_health().unwrap();
    }
}

#[test]
fn recovery_stops_on_cross_market_liquidation_while_submit_is_unresolved() {
    let server = FakeServer::start(FakeState {
        reject_next_place: Some((503, String::new())),
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("unknown", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().history_reads == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "recovery did not start"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    push_liquidation(&server);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains("LIQUIDATION"), "{err}");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "missed liquidation during settlement"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn unresolved_submit_stops_on_first_account_fatal_snapshot() {
    for reason in ["NEGATIVE_EQUITY", "ACCOUNT_LIQUIDATION"] {
        let server = FakeServer::start(FakeState {
            delayed_placement: true,
            order_history: vec![json!({
                "id": 900, "externalId": "other", "market": "BTC-USD",
                "status": "CANCELLED", "statusReason": reason
            })],
            ..Default::default()
        });
        let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
        // A failed trade read must not hide a fatal order snapshot.
        server
            .state
            .lock()
            .unwrap()
            .fail_next_get
            .insert("/api/v1/user/trades");
        venue
            .submit(submit_req("unknown", Side::Buy, 46700.0, 0.001, true))
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Err(err) = venue.check_health() {
                assert!(err.to_string().contains(reason), "{err}");
                break;
            }
            assert!(std::time::Instant::now() < deadline, "missed {reason}");
            std::thread::sleep(Duration::from_millis(10));
        }
        let state = server.state.lock().unwrap();
        assert_eq!(state.history_reads, 1);
        assert!(state.fail_next_get.contains("/api/v1/user/trades"));
        assert_eq!(state.mass_cancel_count, 1);
        assert!(venue.poll().is_empty());
    }
}

#[test]
fn cumulative_fills_allow_rounding_but_require_the_last_size_step() {
    use super::orders::OrderTracker;

    for (status, qty) in [("PARTIALLY_FILLED", 22000.0), ("FILLED", 20000.7)] {
        let mut tracker = OrderTracker::new("BTC-USD".into(), 0.1);
        let ext = tracker
            .register_submit(&submit_req("split", Side::Buy, 1.0, qty, true))
            .unwrap();
        let order = serde_json::from_value(json!({
            "id": 1, "externalId": ext, "market": "BTC-USD",
            "status": status, "filledQty": "20000.7"
        }))
        .unwrap();
        tracker.index_snapshot(&[order]).unwrap();
        for (id, size) in [(1, "10000.3"), (2, "10000.4")] {
            let trade = serde_json::from_value(json!({
                "id": id, "market": "BTC-USD", "orderId": 1,
                "side": "BUY", "price": "1", "qty": size, "fee": "0",
                "tradeType": "TRADE", "createdTime": 1700000001000u64, "isTaker": false
            }))
            .unwrap();
            tracker.on_trade_update(&trade, 1).unwrap();
            assert_eq!(tracker.needs_fill_replay(), id == 1);
        }
        assert_eq!(tracker.is_terminal_external_id(&ext), status == "FILLED");
        if status == "PARTIALLY_FILLED" {
            let next = serde_json::from_value(json!({
                "id": 1, "externalId": ext, "market": "BTC-USD",
                "status": status, "filledQty": "20000.8"
            }))
            .unwrap();
            tracker.index_snapshot(&[next]).unwrap();
            assert!(tracker.needs_fill_replay());
        }
    }
}

#[test]
fn recovery_deadline_interrupts_an_in_flight_switch_refresh() {
    let server = FakeServer::start(FakeState {
        reject_next_place: Some((503, String::new())),
        ..Default::default()
    });
    let (mut venue, _) =
        connect_with_reconnect_limit(server.config(), Duration::from_secs(1)).unwrap();
    let (arrived_tx, arrived_rx) = std::sync::mpsc::sync_channel(1);
    let (_release_tx, release_rx) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_dms = Some((arrived_tx, release_rx));
    venue
        .submit(submit_req("late", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    arrived_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains("recovery timed out"), "{err}");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "refresh outlived recovery"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn missing_id_waits_for_placement_after_empty_snapshot() {
    let server = FakeServer::start(FakeState {
        delayed_placement: true,
        ..Default::default()
    });
    assert_recovered_once(&server);
}

#[test]
fn gateway_failure_after_placement_recovers_the_order_once() {
    let server = FakeServer::start(FakeState {
        fail_after_placement: true,
        ..Default::default()
    });
    assert_recovered_once(&server);
}

fn assert_recovered_once(server: &FakeServer) {
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("unknown", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Accepted { internal_order_id, .. }]
            if internal_order_id.as_str() == "unknown"),
        "{events:?}"
    );
    assert_eq!(server.state.lock().unwrap().placed_bodies.len(), 1);
    assert!(venue.check_health().is_ok());
}

#[test]
fn startup_cancels_own_orders_and_refuses_foreign_market_orders() {
    let server = FakeServer::start(FakeState {
        open_orders: vec![
            json!({"id": 1, "externalId": "own-1", "market": "BTC-USD", "side": "BUY", "status": "NEW"}),
            json!({"id": 2, "externalId": "other-1", "market": "ETH-USD", "side": "SELL", "status": "NEW"}),
        ],
        ..Default::default()
    });
    let err = connect_extended_live_venue(server.config())
        .err()
        .expect("expected foreign market startup refusal");
    assert!(
        err.to_string().contains("ETH-USD"),
        "expected foreign market refusal, got: {err}"
    );
    assert!(
        server.state.lock().unwrap().mass_cancel_count >= 1,
        "own market orders must be cancelled before refusing on foreign market"
    );
}

#[test]
fn submit_ack_fill_modify_cancel_and_every_request_is_timed() {
    let server = FakeServer::start(FakeState {
        next_venue_id: 100,
        ..Default::default()
    });
    let (mut venue, info) = connect_extended_live_venue(server.config()).unwrap();
    assert_eq!(info.l2_vault, 10002);
    assert_eq!(info.starting_position, 0.0);

    // 1. Submit valid post-only buy order.
    let id1 = InternalOrderId::from("Strategy:test|Quoter:q|buy|1");
    venue
        .submit(submit_req(id1.as_str(), Side::Buy, 46700.0, 0.001, true))
        .unwrap();

    for _ in 0..50 {
        if !server.state.lock().unwrap().placed_bodies.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let placed = server.state.lock().unwrap().placed_bodies[0].clone();
    let ext1 = placed["id"].as_str().unwrap().to_owned();
    assert!(
        ext1.starts_with("monte-") && !ext1.contains('|') && !ext1.contains(':'),
        "externalId must be URL-safe and restart-unique, got {ext1}"
    );
    assert_eq!(placed["market"], "BTC-USD");
    assert_eq!(placed["postOnly"], true);
    assert_eq!(placed["fee"], "0.00035");
    assert!(
        placed["settlement"]["signature"]["r"]
            .as_str()
            .unwrap()
            .starts_with("0x")
    );

    server.push_ws(json!({
        "type": "ORDER",
        "data": {"orders": [{
            "id": 101,
            "externalId": ext1,
            "market": "BTC-USD",
            "side": "BUY",
            "status": "NEW",
            "updatedTime": 1700000000100u64
        }]}
    }));
    server.push_ws(json!({
        "type": "TRADE",
        "data": {"trades": [{
            "id": 9001,
            "market": "BTC-USD",
            "orderId": 101,
            "externalOrderId": ext1,
            "side": "BUY",
            "price": "46700",
            "qty": "0.001",
            "fee": "0.0",
            "tradeType": "TRADE",
            "createdTime": 1700000000200u64,
            "isTaker": false
        }]}
    }));

    let evs = poll_events(&mut venue, 2);
    assert!(
        matches!(&evs[0], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id == &id1)
    );
    assert!(
        matches!(&evs[1], OrderEvent::Filled { internal_order_id, quantity, left_book, .. } if internal_order_id == &id1 && (*quantity - 0.001).abs() < 1e-9 && *left_book)
    );

    // 2. Local reject (off-tick price) is timed and rejected without hitting REST.
    venue
        .submit(submit_req("ord-bad", Side::Buy, 46700.5, 0.001, true))
        .unwrap();
    let bad_evs = poll_events(&mut venue, 1);
    assert!(matches!(
        &bad_evs[0],
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));

    // 3. Submit + replace (`cancelId`) + cancel by externalId.
    venue
        .submit(submit_req("ord-2", Side::Sell, 46710.0, 0.002, true))
        .unwrap();
    for _ in 0..50 {
        if server.state.lock().unwrap().placed_bodies.len() >= 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext2 = server.state.lock().unwrap().placed_bodies[1]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    server.push_ws(json!({
        "type": "ORDER",
        "data": {"orders": [{"id": 102, "externalId": ext2, "market": "BTC-USD", "side": "SELL", "status": "NEW", "updatedTime": 1700000000300u64}]}
    }));
    let _ = poll_events(&mut venue, 1);

    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("ord-2", Side::Sell),
            submit: submit_req("ord-3", Side::Sell, 46711.0, 0.002, true),
        })
        .unwrap();
    for _ in 0..50 {
        if server.state.lock().unwrap().placed_bodies.len() >= 3 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let placed3 = server.state.lock().unwrap().placed_bodies[2].clone();
    let ext3 = placed3["id"].as_str().unwrap().to_owned();
    assert_eq!(placed3["cancelId"], ext2);

    venue.cancel(cancel_req("ord-3", Side::Sell)).unwrap();
    for _ in 0..50 {
        if !server
            .state
            .lock()
            .unwrap()
            .cancelled_external_ids
            .is_empty()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.state.lock().unwrap().cancelled_external_ids[0], ext3);

    // Every request (ord-1, ord-bad, ord-2, ord-3 replace, ord-3 cancel) must have a timing record.
    let mut timed = Vec::new();
    for _ in 0..50 {
        timed.extend(venue.poll_action_lifecycle_timestamps());
        if timed.len() >= 5 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(timed.len(), 5, "every request must be timed sent or not");
    assert!(venue.check_health().is_ok());

    // 4. Graceful shutdown drops the venue: sends massCancel + clears DMS (countdownTime=0).
    drop(venue);
    for _ in 0..50 {
        let st = server.state.lock().unwrap();
        if st.dms_countdowns.contains(&0) {
            break;
        }
        drop(st);
        std::thread::sleep(Duration::from_millis(15));
    }
    let st = server.state.lock().unwrap();
    assert!(
        st.mass_cancel_count >= 1,
        "shutdown must massCancel live orders"
    );
    assert!(st.dms_countdowns.contains(&0), "shutdown must clear DMS");
}

#[test]
fn failed_replace_emits_cancel_rejected_for_parent_and_rest_ws_rejects_map() {
    let server = FakeServer::start(FakeState {
        next_venue_id: 300,
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();

    // Place parent order and ack it.
    venue
        .submit(submit_req("parent-1", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    for _ in 0..50 {
        if !server.state.lock().unwrap().placed_bodies.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext_p = server.state.lock().unwrap().placed_bodies[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    server.push_ws(json!({
        "type": "ORDER",
        "data": {"orders": [{"id": 301, "externalId": ext_p, "market": "BTC-USD", "side": "BUY", "status": "NEW", "updatedTime": 1700000000100u64}]}
    }));
    let _ = poll_events(&mut venue, 1);

    // 1. Local replace failure (off-tick child) must emit CancelRejected(BatchRolledBack) for parent + Rejected for child.
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("parent-1", Side::Buy),
            submit: submit_req("child-bad", Side::Buy, 46700.5, 0.001, true),
        })
        .unwrap();
    let evs = poll_events(&mut venue, 2);
    assert!(
        evs.iter().any(|e| matches!(
            e,
            OrderEvent::CancelRejected {
                internal_order_id,
                reason: RejectReason::BatchRolledBack,
                ..
            } if internal_order_id.as_str() == "parent-1"
        )),
        "expected CancelRejected(BatchRolledBack) for parent, got {evs:?}"
    );
    assert!(
        evs.iter().any(|e| matches!(
            e,
            OrderEvent::Rejected {
                internal_order_id,
                reason: RejectReason::InvalidPrice(_),
                ..
            } if internal_order_id.as_str() == "child-bad"
        )),
        "expected InvalidPrice reject for child, got {evs:?}"
    );

    // Shutdown queued a cancel for the replacement before seeing its
    // rejection. The market-wide cancel closes the restored parent too.
    let before = server.state.lock().unwrap().mass_cancel_count;
    venue
        .cancel_all(vec![cancel_req("child-bad", Side::Buy)])
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while server.state.lock().unwrap().mass_cancel_count == before {
        assert!(std::time::Instant::now() < deadline, "missing massCancel");
        std::thread::sleep(Duration::from_millis(5));
    }
    server.push_ws(json!({
        "type": "ORDER",
        "data": {"orders": [{
            "id": 301, "externalId": ext_p, "market": "BTC-USD",
            "side": "BUY", "status": "CANCELLED", "updatedTime": 1700000000200u64
        }]}
    }));
    assert!(matches!(poll_events(&mut venue, 1).as_slice(),
        [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id.as_str() == "parent-1"
    ));

    // 2. REST 429 rate-limit reject on submit.
    server.state.lock().unwrap().reject_next_place = Some((
        429,
        json!({"status": "ERROR", "error": {"code": 429, "message": "rate limit"}}).to_string(),
    ));
    venue
        .submit(submit_req("rl-1", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let rl_evs = poll_events(&mut venue, 1);
    assert!(matches!(
        &rl_evs[0],
        OrderEvent::Rejected {
            reason: RejectReason::RateLimited(_),
            ..
        }
    ));

    // 3. WS POST_ONLY_FAILED maps to PostOnlyWouldCross.
    venue
        .submit(submit_req("po-1", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    for _ in 0..50 {
        if server.state.lock().unwrap().placed_bodies.len() >= 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext_po = server.state.lock().unwrap().placed_bodies[1]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    server.push_ws(json!({
        "type": "ORDER",
        "data": {"orders": [{
            "id": 302,
            "externalId": ext_po,
            "market": "BTC-USD",
            "side": "BUY",
            "status": "CANCELLED",
            "statusReason": "POST_ONLY_FAILED",
            "updatedTime": 1700000000400u64
        }]}
    }));
    let po_evs = poll_events(&mut venue, 1);
    assert!(matches!(
        &po_evs[0],
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
}

#[test]
fn reconnect_recovers_trade_after_terminal_stream_report_before_disconnect() {
    recover_late_trade("FILLED", None);
    recover_late_trade("CANCELLED", Some("0.001"));
    recover_late_trade("EXPIRED", Some("0.001"));
    recover_late_trade("CANCELLED", None);
}

fn recover_late_trade(status: &str, reported: Option<&str>) {
    let full = status == "FILLED";
    let qty = if full { 0.001 } else { 0.002 };
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("filled", Side::Buy, 46700.0, qty, true))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().placed_bodies.is_empty() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext = server.state.lock().unwrap().placed_bodies[0]["id"].clone();
    if !full {
        server.push_ws(json!({"type":"ORDER", "data":{"orders":[{
            "id": 1, "externalId": ext, "market": "BTC-USD", "status": "NEW"
        }]}}));
        assert!(matches!(
            poll_events(&mut venue, 1).as_slice(),
            [OrderEvent::Accepted { .. }]
        ));
    }
    server.push_ws(json!({"type":"ORDER", "data":{"orders":[{
        "id": 1, "externalId": ext, "market": "BTC-USD", "status": status, "filledQty": reported
    }]}}));
    if full {
        assert!(matches!(
            poll_events(&mut venue, 1).as_slice(),
            [OrderEvent::Accepted { .. }]
        ));
    } else if reported.is_none() {
        assert!(matches!(
            poll_events(&mut venue, 1).as_slice(),
            [OrderEvent::Expired { .. }]
        ));
    }
    {
        let mut st = server.state.lock().unwrap();
        if !full {
            // The final quantity is known on just one of the two channels.
            let history_qty = reported.is_none().then_some("0.001");
            st.order_history.push(json!({
                "id": 1, "externalId": ext, "market": "BTC-USD", "status": status, "filledQty": history_qty
            }));
        }
        st.trades.push(json!({
            "id": 777, "market": "BTC-USD", "orderId": 1, "side": "BUY",
            "price": "46700", "qty": "0.001", "fee": "0.01", "tradeType": "TRADE",
            "createdTime": 1700000001000u64, "isTaker": false
        }));
        st.positions
            .push(json!({"market": "BTC-USD", "side": "LONG", "size": "0.001"}));
    }
    server.close_ws();
    let deferred = !full && reported.is_some();
    let events = poll_events(&mut venue, if deferred { 2 } else { 1 });
    assert!(
        matches!(&events[0], OrderEvent::Filled { fill_id, left_book, fee_quote: 0.01, .. }
        if fill_id == "777" && *left_book == full)
    );
    if deferred {
        assert!(matches!(events[1], OrderEvent::Expired { .. }));
    }
    while server.state.lock().unwrap().dms_countdowns.len() < 2 {
        venue.check_health().unwrap();
        assert!(
            std::time::Instant::now() < deadline,
            "did not re-arm after {status}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.poll().is_empty());
    venue.check_health().unwrap();
}

#[test]
fn reconnect_ignores_prior_history_recovers_missed_fill_and_reconciles_position() {
    let server = FakeServer::start(FakeState {
        next_venue_id: 200,
        // Both normal and liquidation trades predate this session.
        trades: vec![
            json!({
                "id": 100,
                "market": "BTC-USD",
                "orderId": 50,
                "externalOrderId": "old-run-order",
                "side": "BUY",
                "price": "45000",
                "qty": "0.005",
                "fee": "0.0",
                "tradeType": "TRADE",
                "createdTime": 1699999000000u64,
                "isTaker": false
            }),
            json!({
                "id": 101, "market": "BTC-USD", "orderId": 51, "side": "SELL",
                "price": "45000", "qty": "0.005", "fee": "0", "tradeType": "LIQUIDATION",
                "createdTime": 1699999000100u64, "isTaker": true
            }),
        ],
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let id1 = InternalOrderId::from("rec-1");
    venue
        .submit(submit_req("rec-1", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    for _ in 0..50 {
        if !server.state.lock().unwrap().placed_bodies.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext1 = server.state.lock().unwrap().placed_bodies[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    {
        let mut st = server.state.lock().unwrap();
        st.trades.push(json!({
            "id": 777,
            "market": "BTC-USD",
            "orderId": 201,
            "externalOrderId": ext1,
            "side": "BUY",
            "price": "46700",
            "qty": "0.001",
            "fee": "0.0",
            "tradeType": "TRADE",
            "createdTime": 1700000001000u64,
            "isTaker": false
        }));
        st.positions.push(json!({
            "market": "BTC-USD",
            "side": "LONG",
            "size": "0.001"
        }));
    }
    server.close_ws();

    let evs = poll_events(&mut venue, 2);
    assert!(
        matches!(evs.as_slice(), [
        OrderEvent::Accepted { timestamp: 1_700_000_001_000_000_000, .. },
        OrderEvent::Filled { timestamp: 1_700_000_001_000_000_000, internal_order_id, .. }
    ] if internal_order_id == &id1),
        "{evs:?}"
    );
    assert!(venue.check_health().is_ok());
}

#[test]
fn reconnect_finds_a_cancel_of_an_order_older_than_the_last_hundred() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) =
        connect_with_reconnect_limit(server.config(), Duration::from_secs(3)).unwrap();
    let id = InternalOrderId::from("old-quote");
    venue
        .submit(submit_req("old-quote", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().placed_bodies.is_empty() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext = server.state.lock().unwrap().placed_bodies[0]["id"].clone();
    server.push_ws(json!({"type": "ORDER", "data": {"orders": [{
        "id": 1, "externalId": ext, "market": "BTC-USD", "status": "NEW"
    }]}}));
    assert!(matches!(
        poll_events(&mut venue, 1).as_slice(),
        [OrderEvent::Accepted { .. }]
    ));

    // Disconnected, the oldest order ends last.
    server.state.lock().unwrap().order_history = (1..=101u64)
        .map(|order| json!({
            "id": order, "market": "BTC-USD", "status": "CANCELLED", "filledQty": "0",
            "externalId": if order == 1 { ext.clone() } else { json!(format!("newer-{order}")) },
            "updatedTime": 1700000000000u64 + if order == 1 { 1000 } else { order }
        }))
        .collect();
    server.close_ws();
    while server.state.lock().unwrap().dms_countdowns.len() < 2 {
        venue.check_health().unwrap();
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(matches!(poll_events(&mut venue, 1).as_slice(),
        [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id == &id));
}

#[test]
fn reconnect_retries_reads_that_fail() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("rec-1", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    for _ in 0..50 {
        if !server.state.lock().unwrap().placed_bodies.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let (settled_tx, settled_rx) = std::sync::mpsc::sync_channel(1);
    let (_, release_rx) = tokio::sync::oneshot::channel();
    {
        let mut st = server.state.lock().unwrap();
        st.hold_next_dms = Some((settled_tx, release_rx));
        let ext = st.placed_bodies[0]["id"].clone();
        st.trades.push(json!({
            "id": 777,
            "market": "BTC-USD",
            "orderId": 1,
            "externalOrderId": ext,
            "side": "BUY",
            "price": "46700",
            "qty": "0.001",
            "fee": "0.0",
            "tradeType": "TRADE",
            "createdTime": 1700000001000u64,
            "isTaker": false
        }));
        st.positions
            .push(json!({"market": "BTC-USD", "side": "LONG", "size": "0.001"}));
        st.fail_next_get = HashSet::from([
            "/api/v1/user/orders",
            "/api/v1/user/orders/history",
            "/api/v1/user/trades",
            "/api/v1/user/positions",
        ]);
    }
    server.close_ws();

    // Recovery re-arms the dead-man switch once the account settles.
    if settled_rx.recv_timeout(Duration::from_secs(10)).is_err() {
        panic!("recovery did not finish: {:?}", venue.check_health());
    }
    venue.check_health().unwrap();
    assert!(server.state.lock().unwrap().fail_next_get.is_empty());
    let events = poll_events(&mut venue, 1);
    assert!(
        events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "{events:?}"
    );
}

#[test]
fn disconnect_during_rearm_reconnects_and_reads_again() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let (arrived, rx) = std::sync::mpsc::sync_channel(1);
    let (_first, hold) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_dms = Some((arrived.clone(), hold));
    server.close_ws();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let (release, hold) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_dms = Some((arrived, hold));
    server.close_ws();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(server.state.lock().unwrap().history_reads, 2);
    release.send(()).unwrap();
    venue.check_health().unwrap();
}

#[test]
fn conflicting_trade_replay_stops_before_publishing_any_of_the_batch() {
    let server = FakeServer::start(FakeState {
        fail_after_placement: true,
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    server.state.lock().unwrap().trades = ["0.001", "0.002"]
        .map(|qty| {
            json!({
                "id": 777, "market": "BTC-USD", "orderId": 1, "side": "BUY",
                "price": "46700", "qty": qty, "fee": "0", "tradeType": "TRADE",
                "createdTime": 1700000001000u64, "isTaker": false
            })
        })
        .to_vec();
    venue
        .submit(submit_req("ambiguous", Side::Buy, 46700.0, 0.003, true))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains("conflicting trade ID"), "{err}");
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.poll().is_empty());
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn reconnect_retries_position_mismatch_before_rearming() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let (armed, rx) = std::sync::mpsc::sync_channel(1);
    let (release, hold) = tokio::sync::oneshot::channel();
    {
        let mut st = server.state.lock().unwrap();
        st.positions
            .push(json!({"market":"BTC-USD", "side":"LONG", "size":"0.5"}));
        st.hold_next_dms = Some((armed, hold));
    }
    server.close_ws();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().position_reads < 3 {
        venue.check_health().unwrap();
        assert!(
            std::time::Instant::now() < deadline,
            "position was not retried"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(rx.try_recv().is_err());
    server.state.lock().unwrap().positions.clear();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    release.send(()).unwrap();
    venue.check_health().unwrap();
}

#[test]
fn persistent_position_mismatch_sweeps_and_stops_at_the_deadline() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) =
        connect_with_reconnect_limit(server.config(), Duration::from_secs(1)).unwrap();
    server.state.lock().unwrap().positions.push(json!({
        "market": "BTC-USD", "side": "LONG", "size": "0.5"
    }));
    server.close_ws();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(
                err.to_string().contains("timed out") || err.to_string().contains("deadline"),
                "{err}"
            );
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let st = server.state.lock().unwrap();
    assert!(st.position_reads >= 3);
    assert_eq!(st.mass_cancel_count, 1);
    assert_eq!(st.dms_countdowns.len(), 1);
}

#[test]
fn unknown_normal_trade_and_cross_market_liquidation_are_fatal() {
    // 1. Unknown normal TRADE on our market is fatal.
    let server1 = FakeServer::start(FakeState::default());
    let (mut venue1, _) = connect_extended_live_venue(server1.config()).unwrap();
    server1.push_ws(json!({
        "type": "TRADE",
        "data": {"trades": [{
            "id": 8888,
            "market": "BTC-USD",
            "orderId": 888,
            "externalOrderId": "foreign-order",
            "side": "BUY",
            "price": "46700",
            "qty": "0.001",
            "fee": "0.0",
            "tradeType": "TRADE",
            "createdTime": 1700000002000u64,
            "isTaker": true
        }]}
    }));
    let mut fatal1 = false;
    for _ in 0..50 {
        if let Err(err) = venue1.check_health() {
            assert!(err.to_string().contains("unknown order_id"), "{err}");
            fatal1 = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(fatal1, "unknown normal TRADE must latch venue fatal");

    // 2. LIQUIDATION trade even on another market is fatal.
    let server2 = FakeServer::start(FakeState::default());
    let (mut venue2, _) = connect_extended_live_venue(server2.config()).unwrap();
    server2.push_ws(json!({
        "type": "TRADE",
        "data": {"trades": [{
            "id": 9999,
            "market": "ETH-USD",
            "orderId": 999,
            "externalOrderId": "liq-order",
            "side": "SELL",
            "price": "2500",
            "qty": "1.0",
            "fee": "0.0",
            "tradeType": "LIQUIDATION",
            "createdTime": 1700000002000u64,
            "isTaker": true
        }]}
    }));
    let mut fatal2 = false;
    for _ in 0..50 {
        if let Err(err) = venue2.check_health() {
            assert!(err.to_string().contains("LIQUIDATION"), "{err}");
            fatal2 = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(fatal2, "liquidation trade must latch venue fatal");
}

#[test]
fn startup_accepts_tick_multiple_and_refuses_l2_key_mismatch() {
    let server = FakeServer::start(FakeState::default());
    // Tick multiple (2.0 on minPriceChange=1) is accepted.
    let mut cfg = server.config();
    cfg.tick_size = 2.0;
    let (venue, _) = connect_extended_live_venue(cfg).unwrap();
    drop(venue);

    // Wrong Stark private key fails l2Key check at startup.
    let mut bad_cfg = server.config();
    bad_cfg.stark_private_key = "0x123456789abcdef".to_owned();
    let err = match connect_extended_live_venue(bad_cfg) {
        Ok(_) => panic!("mismatched l2Key must fail startup"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("l2Key"), "{err}");
}

#[test]
fn wallet_balances_return_spot_base_first_and_perp_deposited_collateral() {
    let server = FakeServer::start(FakeState {
        positions: vec![json!({
            "market": "BTC-USD",
            "side": "SHORT",
            "size": "0.25"
        })],
        ..Default::default()
    });
    let perp = super::read_extended_wallet_balances(&super::ExtendedBalanceParams {
        rest_url: server.base_http.clone(),
        api_key: "test-key".to_owned(),
        market_name: "BTC-USD".to_owned(),
        instrument: "EXTENDED.BTCUSDCP".to_owned(),
        base: "BTC".to_owned(),
        is_perp: true,
    })
    .unwrap();
    assert_eq!(perp[0].asset, "USDC");
    assert_eq!(perp[0].amount, "1000.5");
    assert_eq!(perp[0].kind, "deposited collateral");
    assert_eq!(perp[1].asset, "EXTENDED.BTCUSDCP");
    assert_eq!(perp[1].amount, "-0.25");
    assert_eq!(perp[1].kind, "position");

    let spot = super::read_extended_wallet_balances(&super::ExtendedBalanceParams {
        rest_url: server.base_http.clone(),
        api_key: "test-key".to_owned(),
        market_name: "BTCSPOT-USD".to_owned(),
        instrument: "EXTENDED.BTCUSDC".to_owned(),
        base: "BTC".to_owned(),
        is_perp: false,
    })
    .unwrap();
    assert_eq!(spot[0].asset, "BTC");
    assert_eq!(spot[0].amount, "0.125");
    assert_eq!(spot[0].kind, "deposited");
    assert_eq!(spot[1].asset, "USDC");
    assert_eq!(spot[1].amount, "1000.5");
    assert_eq!(spot[1].kind, "deposited");
}

/// The HTTP client returns only with the response, so `send_done_ts` stays
/// empty. The account stream answers an accepted order, and the response a
/// refused one.
#[test]
fn a_rest_send_leaves_send_done_ts_empty() {
    use crate::worker::{WriteTime, assert_sent_and_answered};

    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("accepted", Side::Buy, 49_990.0, 0.01, true))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let client_id = loop {
        if let Some(placed) = server.state.lock().unwrap().placed_bodies.first() {
            break placed["id"].as_str().unwrap().to_owned();
        }
        assert!(std::time::Instant::now() < deadline, "nothing was placed");
        std::thread::sleep(Duration::from_millis(2));
    };
    crate::recovery_conformance::Fixture::order_update(&server, "1", &client_id, false);
    assert_sent_and_answered(&mut venue, "accepted", WriteTime::Unmeasured);

    server.state.lock().unwrap().reject_next_place = Some((
        400,
        json!({"status": "ERROR", "error": {"code": 1140, "message": "refused"}}).to_string(),
    ));
    venue
        .submit(submit_req("refused", Side::Buy, 49_990.0, 0.01, true))
        .unwrap();
    assert_sent_and_answered(&mut venue, "refused", WriteTime::Unmeasured);
}

#[test]
fn submits_queued_during_reconnect_dms_rearm_are_refused() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();

    // Hold the reconnect dead-man switch re-arm reply, then close the account WS.
    let (arrived_tx, arrived_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_dms = Some((arrived_tx, release_rx));
    server.close_ws();

    // Wait until recovery has finished reconnecting + settling and is awaiting DMS re-arm.
    arrived_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("reconnect DMS re-arm request did not arrive");

    // Queue a stale quote while recovery is awaiting the DMS re-arm reply.
    venue
        .submit(submit_req("stale-bid", Side::Buy, 50_000.0, 0.01, true))
        .unwrap();
    let _ = release_tx.send(());

    let events = poll_events(&mut venue, 1);
    assert!(
        events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { internal_order_id, reason, .. }
                if internal_order_id.as_str() == "stale-bid"
                    && matches!(reason, RejectReason::Reconnecting(text) if text.contains("recovering"))
        )),
        "expected Reconnecting(recovering) for stale-bid, got {events:?}"
    );
    assert_eq!(
        crate::worker::wait_for_send_timings(&mut venue, 1, crate::worker::WriteTime::Unmeasured),
        [("stale-bid".to_owned(), false)]
    );
    assert!(
        server.state.lock().unwrap().placed_bodies.is_empty(),
        "stale quote queued during DMS re-arm must not be placed"
    );

    // A fresh post-recovery quote must succeed normally.
    venue
        .submit(submit_req("fresh-bid", Side::Buy, 49_990.0, 0.01, true))
        .unwrap();
    assert_eq!(
        crate::worker::wait_for_send_timings(&mut venue, 1, crate::worker::WriteTime::Unmeasured),
        [("fresh-bid".to_owned(), true)]
    );
    assert_eq!(server.state.lock().unwrap().placed_bodies.len(), 1);
    assert!(venue.check_health().is_ok());
}

impl crate::recovery_conformance::Fixture for FakeServer {
    const REARM: bool = true;

    fn connect() -> (Self, crate::WorkerVenue) {
        let server = Self::start(Default::default());
        let (venue, _) = connect_extended_live_venue(server.config()).unwrap();
        server.state.lock().unwrap().account = Some(Default::default());
        (server, venue)
    }

    fn disconnect(&self) {
        self.close_ws();
    }

    fn order_update(&self, venue_id: &str, client_id: &str, canceled: bool) {
        self.push_ws(json!({
            "type": "ORDER",
            "data": {"orders": [{
                "id": venue_id.parse::<u64>().unwrap(), "externalId": client_id,
                "market": "BTC-USD", "side": "BUY",
                "status": if canceled { "CANCELLED" } else { "NEW" },
                "filledQty": "0",
                "updatedTime": 1700000000100u64
            }]}
        }));
    }

    fn buy(id: &str) -> SubmitOrderRequest {
        submit_req(id, Side::Buy, 50000.0, 0.002, true)
    }

    fn account<R>(&self, f: impl FnOnce(&mut crate::recovery_conformance::Account) -> R) -> R {
        f(self.state.lock().unwrap().account.as_mut().unwrap())
    }
}

crate::recovery_conformance::recovery_suite!(FakeServer, preserve_resting);

fn hold_periodic_refresh() -> (
    FakeServer,
    crate::WorkerVenue,
    tokio::sync::oneshot::Sender<()>,
) {
    let server = FakeServer::start(FakeState {
        reject_next_place: Some((503, String::new())),
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("pending", Side::Buy, 46700.0, 0.001, true))
        .unwrap();

    // Let the immediate refresh finish and hold the periodic one in flight.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().history_reads == 0 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let (arrived, rx) = std::sync::mpsc::sync_channel(1);
    let (release, hold) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_dms = Some((arrived, hold));
    rx.recv_timeout(Duration::from_secs(15)).unwrap();
    (server, venue, release)
}

#[test]
fn liquidation_interrupts_a_periodic_refresh() {
    let (server, mut venue, _hold) = hold_periodic_refresh();
    push_liquidation(&server);
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains("LIQUIDATION"), "{err}");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "refresh blocked fatal account update"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn socket_loss_cannot_hide_a_failed_periodic_refresh() {
    let (server, mut venue, release) = hold_periodic_refresh();
    server.state.lock().unwrap().fail_dms = true;
    let socket = server.state.lock().unwrap().ws_tx.clone().unwrap();
    server.close_ws();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !socket.is_closed() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    release.send(()).unwrap();
    loop {
        if let Err(err) = venue.check_health() {
            assert!(
                err.to_string().contains("recovery switch refresh failed"),
                "{err}"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "refresh failure was lost"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn buffered_acceptance_and_rejection_stop_before_publication() {
    for (accepted, rejected) in [("NEW", "REJECTED"), ("CANCELLED", "CANCELLED")] {
        for reverse in [false, true] {
            conflicting_reports(accepted, rejected, reverse);
        }
    }
}

fn conflicting_reports(accepted: &str, rejected: &str, reverse: bool) {
    let server = FakeServer::start(FakeState {
        reject_next_place: Some((503, String::new())),
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("unknown", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().history_reads == 0 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext = server
        .state
        .lock()
        .unwrap()
        .failed_place_id
        .clone()
        .unwrap();
    let mut reports = [
        json!({"id": 77, "externalId": ext, "market":"BTC-USD", "status":accepted, "filledQty":"0"}),
        json!({"id": 77, "externalId": ext, "market":"BTC-USD", "status":rejected,
            "statusReason":"POST_ONLY_FAILED", "filledQty":"0"}),
    ];
    if reverse {
        reports.reverse();
    }
    server.push_ws(json!({"type":"ORDER", "data":{"orders": reports}}));
    loop {
        if let Err(err) = venue.check_health() {
            let expected = if reverse {
                "acceptance conflicts"
            } else {
                "rejection after acceptance"
            };
            assert!(err.to_string().contains(expected), "{err}");
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.poll().is_empty());
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn conflicting_live_trade_cannot_rebind_a_venue_id_or_consume_the_trade_id() {
    use super::orders::OrderTracker;
    let mut tracker = OrderTracker::new("BTC-USD".into(), 0.001);
    let a = tracker
        .register_submit(&submit_req("a", Side::Buy, 46700.0, 0.002, true))
        .unwrap();
    tracker
        .register_submit(&submit_req("b", Side::Buy, 46700.0, 0.002, true))
        .unwrap();
    tracker.record_venue_id(&"a".into(), 1).unwrap();
    tracker.record_venue_id(&"b".into(), 2).unwrap();
    let trade = |external: Option<&str>, side: &str| {
        serde_json::from_value(json!({
            "id": 777, "market": "BTC-USD", "orderId": 2, "externalOrderId": external,
            "side": side, "price": "46700", "qty": "0.001", "fee": "0.0",
            "tradeType": "TRADE", "createdTime": 1700000001000u64, "isTaker": false
        }))
        .unwrap()
    };
    assert!(tracker.on_trade_update(&trade(Some(&a), "BUY"), 1).is_err());
    assert!(tracker.on_trade_update(&trade(None, "SELL"), 1).is_err());
    assert_eq!(tracker.filled_net_qty, 0.0);
    let events = tracker.on_trade_update(&trade(None, "BUY"), 1).unwrap();
    assert!(matches!(&events.last().unwrap().event,
        OrderEvent::Filled { internal_order_id, .. } if internal_order_id.as_str() == "b"
    ));
}

#[test]
fn reconnect_requires_a_fresh_book_after_a_stale_open_for_a_closed_order() {
    let server = FakeServer::start(Default::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    venue
        .submit(submit_req("stale", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().placed_bodies.is_empty() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext = server.state.lock().unwrap().placed_bodies[0]["id"].clone();
    let open = json!({"id":1, "externalId":ext, "market":"BTC-USD", "status":"NEW"});
    let closed = json!({"id":1, "externalId":ext, "market":"BTC-USD", "status":"CANCELLED", "filledQty":"0"});
    server.push_ws(json!({"type":"ORDER", "data":{"orders":[open, closed]}}));
    assert!(matches!(
        poll_events(&mut venue, 2).as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Expired { .. }]
    ));
    server.state.lock().unwrap().open_orders.push(open);
    server.close_ws();
    while server.state.lock().unwrap().history_reads == 0 {
        venue.check_health().unwrap();
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    server.state.lock().unwrap().open_orders.clear();
    while server.state.lock().unwrap().dms_countdowns.len() < 2 {
        venue.check_health().unwrap();
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(server.state.lock().unwrap().history_reads >= 2);
    assert!(venue.poll().is_empty());
}

#[test]
fn interrupted_open_read_retains_acceptance_across_socket_loss() {
    let server = FakeServer::start(FakeState {
        fail_after_placement: true,
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let (arrived, rx) = std::sync::mpsc::sync_channel(1);
    let (_hold, release) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_history = Some((arrived, release));
    venue
        .submit(submit_req("interrupted", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    {
        let mut st = server.state.lock().unwrap();
        let mut order = st.open_orders.pop().unwrap();
        order["status"] = json!("REJECTED");
        st.order_history.push(order);
    }
    server.close_ws();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(
                err.to_string().contains("rejection after acceptance"),
                "{err}"
            );
            break;
        }
        assert!(std::time::Instant::now() < deadline, "lost acceptance");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.poll().is_empty());
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 1);
}

#[test]
fn cumulative_fill_above_terminal_total_is_invalid_in_either_order() {
    for reverse in [false, true] {
        let mut tracker = super::orders::OrderTracker::new("BTC-USD".into(), 0.1);
        let ext = tracker
            .register_submit(&submit_req("a", Side::Buy, 1.0, 2.0, true))
            .unwrap();
        let row = |status: &str, qty: &str| {
            serde_json::from_value(json!({
                "id": 1, "externalId": ext, "market": "BTC-USD", "status": status, "filledQty": qty
            }))
            .unwrap()
        };
        let mut rows = [row("CANCELLED", "0"), row("PARTIALLY_FILLED", "0.1")];
        if reverse {
            rows.reverse();
        }
        tracker.index_snapshot(&rows[..1]).unwrap();
        assert!(tracker.index_snapshot(&rows[1..]).is_err());
    }
}

/// An IOC that finds no liquidity missed, so it expires whichever way
/// Extended ends it. The same rejection of a resting order is a reject.
#[test]
fn an_ioc_that_finds_no_liquidity_expires() {
    for status in ["REJECTED", "CANCELLED"] {
        for filled in [None, Some("0")] {
            for (order_type, time_in_force) in [
                (OrderType::Ioc, TimeInForce::Ioc),
                (OrderType::Limit, TimeInForce::Ioc),
                (OrderType::Limit, TimeInForce::Gtc),
            ] {
                let ioc = time_in_force == TimeInForce::Ioc;
                if status == "CANCELLED" && (filled.is_none() || !ioc) {
                    continue;
                }
                let mut tracker = super::orders::OrderTracker::new("BTC-USD".into(), 0.1);
                let mut req = submit_req("a", Side::Buy, 1.0, 2.0, false);
                req.order_type = order_type;
                req.time_in_force = time_in_force;
                let ext = tracker.register_submit(&req).unwrap();
                let report = serde_json::from_value(json!({
                    "id": 1, "externalId": ext, "market": "BTC-USD", "status": status,
                    "statusReason": "NO_LIQUIDITY", "filledQty": filled
                }))
                .unwrap();
                let events: Vec<_> = tracker
                    .on_order_update(&report, 1)
                    .unwrap()
                    .into_iter()
                    .map(|e| e.event)
                    .collect();
                let expected = if ioc {
                    matches!(events.last(), Some(OrderEvent::Expired { .. }))
                        && !events
                            .iter()
                            .any(|e| matches!(e, OrderEvent::Rejected { .. }))
                } else {
                    matches!(events.as_slice(), [OrderEvent::Rejected { .. }])
                };
                assert!(
                    expected,
                    "{status} {filled:?} {time_in_force:?}: {events:?}"
                );
                assert!(!tracker.has_live_orders());
            }
        }
    }
}

/// The report of a missed IOC can also arrive while recovery settles orders
/// after an ambiguous submit.
#[test]
fn recovery_expires_an_ioc_that_found_no_liquidity() {
    let server = FakeServer::start(FakeState {
        reject_next_place: Some((503, String::new())),
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let mut ioc = submit_req("missed", Side::Buy, 46700.0, 0.001, false);
    ioc.order_type = OrderType::Ioc;
    ioc.time_in_force = TimeInForce::Ioc;
    venue.submit(ioc).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().history_reads == 0 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ext = server
        .state
        .lock()
        .unwrap()
        .failed_place_id
        .clone()
        .unwrap();
    server.push_ws(json!({"type":"ORDER", "data":{"orders":[{
        "id": 77, "externalId": ext, "market":"BTC-USD", "status":"REJECTED",
        "statusReason":"NO_LIQUIDITY"
    }]}}));
    let mut events = Vec::new();
    while !matches!(events.last(), Some(OrderEvent::Expired { .. })) {
        assert!(std::time::Instant::now() < deadline, "{events:?}");
        events.extend(poll_events(&mut venue, 1));
    }
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, OrderEvent::Rejected { .. })),
        "{events:?}"
    );
    venue.check_health().unwrap();
}

#[test]
fn rejection_before_reconnect_rules_out_later_fill_reports() {
    for status in ["REST", "REJECTED", "CANCELLED"] {
        let mut tracker = super::orders::OrderTracker::new("BTC-USD".into(), 0.1);
        let req = submit_req("a", Side::Buy, 1.0, 2.0, true);
        let ext = tracker.register_submit(&req).unwrap();
        if status == "REST" {
            tracker.mark_rejected(&req.internal_order_id).unwrap();
        } else {
            let rejected = serde_json::from_value(json!({
                "id": 1, "externalId": ext, "market": "BTC-USD", "status": status,
                "statusReason": "POST_ONLY_FAILED"
            }))
            .unwrap();
            tracker.on_order_update(&rejected, 1).unwrap();
        }
        let late = serde_json::from_value(json!({
            "id": 1, "externalId": ext, "market": "BTC-USD", "status": "FILLED"
        }))
        .unwrap();
        let err = tracker.remember_reports(vec![late]).unwrap_err();
        assert!(
            err.to_string().contains("inconsistent terminal quantity"),
            "{err}"
        );
    }
}

#[test]
fn generated_recovery_history() {
    use super::account::{RecoveryUpdates, Snapshot};
    use super::orders::{OrderTracker, recovery::Recovery};
    use crate::recovery::{Reply, Step};
    for schedule in crate::recovery::generated::schedules() {
        let mut tracker = OrderTracker::new("BTC-USD".into(), 0.1);
        let external = tracker
            .register_submit(&submit_req("a", Side::Buy, 1., 1., true))
            .unwrap();
        let (output, rx) = crate::worker::WorkerOutput::capture_events();
        let mut rec = Recovery::start(
            &tracker,
            0.,
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
        rec.reply(Reply::Connected, &mut tracker, &output).unwrap();
        schedule.replay("a", 0.1, false, |page| {
            page.interrupt(&mut rec.episode);
            let trades = page
                .trades()
                .map(|id| {
                    serde_json::from_value(json!({
                        "id": id, "market": "BTC-USD", "orderId": 77,
                        "externalOrderId": external, "side": "BUY", "price": "1",
                        "qty": "0.1", "fee": "0", "tradeType": "TRADE",
                        "createdTime": 100 + id, "isTaker": false
                    }))
                    .unwrap()
                })
                .collect();
            let orders = page
                .cancellations()
                .map(|_| {
                    serde_json::from_value(json!({
                        "id": 77, "market": "BTC-USD", "externalId": external,
                        "status": "CANCELLED", "filledQty": "0.2"
                    }))
                    .unwrap()
                })
                .collect();
            rec.reconcile(
                &mut tracker,
                Snapshot {
                    open: vec![],
                    trades,
                },
                &mut RecoveryUpdates {
                    orders,
                    trades: vec![],
                },
                &output,
            )
            .unwrap();
            (
                rx.try_iter().map(|e| e.event).collect(),
                rec.episode.step == Some(Step::Position),
            )
        });
        rec.position(0.2, &mut tracker, &output).unwrap();
        rec.reply(Reply::Armed, &mut tracker, &output).unwrap();
        rec.reply(Reply::Drained, &mut tracker, &output).unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(rec.episode.step, None);
    }
}

#[test]
fn reconnect_during_open_read_preserves_the_reported_fill() {
    use super::account::{RecoveryUpdates, Snapshot};
    use super::orders::{OrderTracker, recovery::Recovery};
    use crate::recovery::{Reply, Step};
    let mut tracker = OrderTracker::new("BTC-USD".into(), 0.1);
    let external = tracker
        .register_submit(&submit_req("a", Side::Buy, 1., 1., true))
        .unwrap();
    let (output, rx) = crate::worker::WorkerOutput::capture_events();
    let mut rec = Recovery::start(
        &tracker,
        0.,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .unwrap();
    rec.reply(Reply::Connected, &mut tracker, &output).unwrap();
    let row = |qty: &str| {
        serde_json::from_value(json!({
        "id":77,"market":"BTC-USD","externalId":external,"status":"PARTIALLY_FILLED","filledQty":qty
    })).unwrap()
    };
    tracker.remember_open(vec![row("0.2")]).unwrap();
    rec.episode.lost().unwrap();
    rec.reply(Reply::Connected, &mut tracker, &output).unwrap();
    let open = tracker.remember_open(vec![row("0.1")]).unwrap();
    let trade = serde_json::from_value(json!({
        "id":1,"market":"BTC-USD","orderId":77,"side":"BUY","price":"1",
        "qty":"0.1","fee":"0","tradeType":"TRADE","createdTime":100,"isTaker":false
    }))
    .unwrap();
    rec.reconcile(
        &mut tracker,
        Snapshot {
            open,
            trades: vec![trade],
        },
        &mut RecoveryUpdates {
            orders: vec![],
            trades: vec![],
        },
        &output,
    )
    .unwrap();
    assert_eq!(rx.try_iter().count(), 2);
    assert_eq!(rec.episode.step, Some(Step::Read));
    assert!(tracker.needs_fill_replay());
}

/// Wait until `done` holds for the fake server's state.
fn wait_for(server: &FakeServer, what: &str, done: impl Fn(&FakeState) -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !done(&server.state.lock().unwrap()) {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Process the next submit at once, but answer it only when the sender fires.
fn hold_reply(server: &FakeServer) -> tokio::sync::oneshot::Sender<()> {
    let (release, hold) = tokio::sync::oneshot::channel();
    server
        .state
        .lock()
        .unwrap()
        .hold_submit_replies
        .push_back(hold);
    release
}

/// The external ID of the `n`th order placed.
fn placed(server: &FakeServer, n: usize) -> String {
    wait_for(server, "a submit", |st| st.placed_bodies.len() > n);
    server.state.lock().unwrap().placed_bodies[n]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn push_order(server: &FakeServer, id: u64, ext: &str, status: &str) {
    server.push_ws(json!({"type": "ORDER", "data": {"orders": [{
        "id": id, "externalId": ext, "market": "BTC-USD", "status": status,
        "updatedTime": 1700000000100u64
    }]}}));
}

fn trade(id: u64, order: u64, ext: Option<&str>) -> Value {
    json!({
        "id": id, "market": "BTC-USD", "orderId": order, "externalOrderId": ext,
        "side": "BUY", "price": "46700", "qty": "0.001", "fee": "0",
        "tradeType": "TRADE", "createdTime": 1700000000200u64, "isTaker": false
    })
}

fn push_trade(server: &FakeServer, trade: Value) {
    server.push_ws(json!({"type": "TRADE", "data": {"trades": [trade]}}));
}

/// Place a buy and confirm it resting as venue order `n + 1`.
fn rest_buy(server: &FakeServer, venue: &mut crate::WorkerVenue, id: &str, price: f64) -> String {
    rest(server, venue, id, Side::Buy, price)
}

fn rest(
    server: &FakeServer,
    venue: &mut crate::WorkerVenue,
    id: &str,
    side: Side,
    price: f64,
) -> String {
    let n = server.state.lock().unwrap().placed_bodies.len();
    venue
        .submit(submit_req(id, side, price, 0.001, true))
        .unwrap();
    let ext = placed(server, n);
    push_order(server, n as u64 + 1, &ext, "NEW");
    let events = poll_events(venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Accepted { .. }]),
        "{events:?}"
    );
    ext
}

fn position(st: &FakeState, request: &str) -> Option<usize> {
    st.requests.iter().position(|sent| sent == request)
}

fn wait_for_fatal(venue: &mut crate::WorkerVenue, expected: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains(expected), "{err}");
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "did not stop: {expected}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

const PLACE: &str = "POST /api/v1/user/order";
const MASS_CANCEL: &str = "POST /api/v1/user/order/massCancel";

#[test]
fn a_held_reply_does_not_delay_other_requests_or_fills() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let resting = rest_buy(&server, &mut venue, "resting", 46700.0);
    let other = rest_buy(&server, &mut venue, "other", 46600.0);

    let release = hold_reply(&server);
    venue
        .submit(submit_req("held", Side::Buy, 46500.0, 0.001, true))
        .unwrap();
    placed(&server, 2);
    venue
        .submit(submit_req("next", Side::Buy, 46400.0, 0.001, true))
        .unwrap();
    placed(&server, 3);
    venue.cancel(cancel_req("other", Side::Buy)).unwrap();
    wait_for(&server, "the cancel", |st| {
        st.cancelled_external_ids == [other.clone()]
    });
    push_trade(&server, trade(9001, 1, Some(&resting)));
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Filled { .. }]),
        "{events:?}"
    );

    // Each request is timed once, the held one last.
    let mut timed =
        crate::worker::wait_for_send_timings(&mut venue, 4, crate::worker::WriteTime::Unmeasured);
    release.send(()).unwrap();
    timed.extend(crate::worker::wait_for_send_timings(
        &mut venue,
        1,
        crate::worker::WriteTime::Unmeasured,
    ));
    assert_eq!(timed.last().unwrap(), &("held".to_owned(), true));
    std::thread::sleep(Duration::from_millis(50));
    assert!(venue.poll_action_lifecycle_timestamps().is_empty());
    assert!(venue.poll().is_empty());
    venue.check_health().unwrap();
}

#[test]
fn dependent_requests_wait_for_the_reply() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    rest(&server, &mut venue, "ask", Side::Sell, 46800.0);

    // Move the ask up. A cancel of the new ask and a bid through the old one
    // must both wait. A bid below it need not.
    let release = hold_reply(&server);
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("ask", Side::Sell),
            submit: submit_req("ask-2", Side::Sell, 46900.0, 0.001, true),
        })
        .unwrap();
    let moved = placed(&server, 1);
    venue
        .submit(submit_req("through", Side::Buy, 46850.0, 0.001, true))
        .unwrap();
    venue
        .submit(submit_req("below", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    venue.cancel(cancel_req("ask-2", Side::Sell)).unwrap();
    placed(&server, 2);
    std::thread::sleep(Duration::from_millis(100));
    {
        let st = server.state.lock().unwrap();
        assert_eq!(st.placed_bodies.len(), 3);
        assert_eq!(st.placed_bodies[2]["price"], "46700");
        assert!(st.cancelled_external_ids.is_empty());
    }
    release.send(()).unwrap();
    placed(&server, 3);
    wait_for(&server, "the cancel", |st| {
        st.cancelled_external_ids == [moved.clone()]
    });
    assert_eq!(
        server.state.lock().unwrap().placed_bodies[3]["price"],
        "46850"
    );
    venue.check_health().unwrap();
}

#[test]
fn cancel_all_waits_for_submits_in_flight_and_holds_back_later_requests() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let release = hold_reply(&server);
    venue
        .submit(submit_req("held", Side::Buy, 46500.0, 0.001, true))
        .unwrap();
    placed(&server, 0);
    venue
        .cancel_all(vec![cancel_req("held", Side::Buy)])
        .unwrap();
    venue
        .submit(submit_req("later", Side::Buy, 46400.0, 0.001, true))
        .unwrap();
    std::thread::sleep(Duration::from_millis(100));
    {
        let st = server.state.lock().unwrap();
        assert_eq!((st.mass_cancel_count, st.placed_bodies.len()), (0, 1));
    }
    release.send(()).unwrap();
    placed(&server, 1);
    let st = server.state.lock().unwrap();
    let tail: Vec<_> = st.requests.iter().rev().take(3).rev().collect();
    assert_eq!(tail, [PLACE, MASS_CANCEL, PLACE]);
}

#[test]
fn events_before_the_reply_give_one_outcome() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();

    // A fill that names only the venue's order ID waits until the reply says
    // whose it is.
    let release = hold_reply(&server);
    venue
        .submit(submit_req("filled", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    placed(&server, 0);
    push_trade(&server, trade(9001, 1, None));
    std::thread::sleep(Duration::from_millis(100));
    assert!(venue.poll().is_empty());
    venue.check_health().unwrap();
    release.send(()).unwrap();
    let events = poll_events(&mut venue, 2);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled {
                    left_book: true,
                    ..
                }
            ]
        ),
        "{events:?}"
    );

    // An order report can say so first.
    let release = hold_reply(&server);
    venue
        .submit(submit_req("reported", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let ext = placed(&server, 1);
    push_trade(&server, trade(9002, 2, None));
    push_order(&server, 2, &ext, "NEW");
    let events = poll_events(&mut venue, 2);
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Accepted { .. }, OrderEvent::Filled { .. }]
        ),
        "{events:?}"
    );
    release.send(()).unwrap();

    // A rejection, then a reply refusing the same order.
    let (arrived, rx) = std::sync::mpsc::sync_channel(1);
    let (release, hold) = tokio::sync::oneshot::channel();
    {
        let mut st = server.state.lock().unwrap();
        st.hold_next_submit = Some((arrived, hold));
        st.reject_next_place = Some((
            400,
            json!({
                "status": "ERROR", "error": {"code": 1141, "message": "invalid price"}
            })
            .to_string(),
        ));
    }
    venue
        .submit(submit_req("refused", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    // External IDs count up from the last.
    let (prefix, seq) = ext.rsplit_once('-').unwrap();
    let refused = format!("{prefix}-{}", seq.parse::<u64>().unwrap() + 1);
    server.push_ws(json!({"type": "ORDER", "data": {"orders": [{
        "id": 77, "externalId": refused, "market": "BTC-USD", "status": "REJECTED",
        "statusReason": "POST_ONLY_FAILED"
    }]}}));
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Rejected {
                reason: RejectReason::PostOnlyWouldCross(_),
                ..
            }]
        ),
        "{events:?}"
    );
    release.send(()).unwrap();
    assert_eq!(
        crate::worker::wait_for_send_timings(&mut venue, 3, crate::worker::WriteTime::Unmeasured)
            .len(),
        3
    );

    // An acceptance, then a reply that does not say what happened: nothing is
    // left to recover.
    server.state.lock().unwrap().fail_after_placement = true;
    let release = hold_reply(&server);
    venue
        .submit(submit_req("accepted", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let ext = placed(&server, 2);
    push_order(&server, 3, &ext, "NEW");
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Accepted { .. }]),
        "{events:?}"
    );
    release.send(()).unwrap();
    assert_eq!(
        crate::worker::wait_for_send_timings(&mut venue, 1, crate::worker::WriteTime::Unmeasured)
            .len(),
        1
    );
    std::thread::sleep(Duration::from_millis(100));
    assert!(venue.poll().is_empty());
    assert_eq!(server.state.lock().unwrap().history_reads, 0);
    venue.check_health().unwrap();
}

#[test]
fn a_fill_naming_the_order_releases_an_earlier_one_that_did_not() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let _release = hold_reply(&server);
    venue
        .submit(submit_req("ours", Side::Buy, 46700.0, 0.002, true))
        .unwrap();
    let ext = placed(&server, 0);
    push_trade(&server, trade(9001, 1, None));
    push_trade(&server, trade(9002, 1, Some(&ext)));
    // Both are reported without waiting for the reply.
    let events = poll_events(&mut venue, 3);
    let fills = events
        .iter()
        .filter(|event| matches!(event, OrderEvent::Filled { .. }));
    assert_eq!(fills.count(), 2, "{events:?}");
    venue.check_health().unwrap();
}

#[test]
fn a_cancel_answered_by_the_account_stream_is_not_answered_again() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let ext = rest_buy(&server, &mut venue, "parent", 46700.0);
    let (arrived, rx) = std::sync::mpsc::sync_channel(1);
    let (release, hold) = tokio::sync::oneshot::channel();
    {
        let mut st = server.state.lock().unwrap();
        st.hold_next_submit = Some((arrived, hold));
        st.reject_next_place = Some((429, String::new()));
    }
    // The parent fills while its modify is in flight, which is then refused.
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("parent", Side::Buy),
            submit: submit_req("child", Side::Buy, 46701.0, 0.001, true),
        })
        .unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    push_trade(&server, trade(9001, 1, Some(&ext)));
    push_order(&server, 1, &ext, "FILLED");
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Filled { .. }]),
        "{events:?}"
    );
    release.send(()).unwrap();
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Rejected { internal_order_id, .. }]
        if internal_order_id.as_str() == "child"),
        "{events:?}"
    );
    venue.check_health().unwrap();
}

#[test]
fn a_foreign_fill_is_fatal_once_no_submit_can_own_it() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let release = hold_reply(&server);
    venue
        .submit(submit_req("held", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    placed(&server, 0);
    push_trade(&server, trade(9001, 888, None));
    std::thread::sleep(Duration::from_millis(100));
    venue.check_health().unwrap();
    release.send(()).unwrap();
    wait_for_fatal(&mut venue, "unknown order_id 888");
}

#[test]
fn later_submits_do_not_keep_a_foreign_fill_waiting() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let first = hold_reply(&server);
    venue
        .submit(submit_req("first", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    placed(&server, 0);
    push_trade(&server, trade(9001, 888, None));
    std::thread::sleep(Duration::from_millis(100));
    // Sent after the fill arrived, so it cannot own it.
    let _second = hold_reply(&server);
    venue
        .submit(submit_req("second", Side::Buy, 46600.0, 0.001, true))
        .unwrap();
    placed(&server, 1);
    venue.check_health().unwrap();
    first.send(()).unwrap();
    wait_for_fatal(&mut venue, "unknown order_id 888");
}

#[test]
fn a_slow_cancel_does_not_delay_reporting_a_fatal_error() {
    let server = FakeServer::start(FakeState {
        mass_cancel_delay: Duration::from_secs(4),
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    push_liquidation(&server);
    wait_for_fatal(&mut venue, "LIQUIDATION");
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 0);
    // The cancel still finishes.
    wait_for(&server, "the cancel", |st| st.mass_cancel_count == 1);
}

#[test]
fn a_lost_connection_recovers_every_submit_in_flight_once() {
    let server = FakeServer::start(FakeState {
        fail_after_placement: true,
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let ids = ["a", "b", "c"];
    let releases: Vec<_> = ids.iter().map(|_| hold_reply(&server)).collect();
    for id in ids {
        venue
            .submit(submit_req(id, Side::Buy, 46700.0, 0.001, true))
            .unwrap();
    }
    placed(&server, 2);
    // Waits for its submit, so it is unsent when the connection drops.
    venue.cancel(cancel_req("a", Side::Buy)).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    server.close_ws();
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::CancelRejected {
        internal_order_id, reason: RejectReason::Reconnecting(_), ..
    }] if internal_order_id.as_str() == "a"),
        "{events:?}"
    );
    venue
        .submit(submit_req("late", Side::Buy, 46600.0, 0.001, true))
        .unwrap();
    let events = poll_events(&mut venue, 1);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Rejected {
        internal_order_id, reason: RejectReason::Reconnecting(_), ..
    }] if internal_order_id.as_str() == "late"),
        "{events:?}"
    );

    for release in releases {
        release.send(()).unwrap();
    }
    let mut accepted: Vec<_> = poll_events(&mut venue, 3)
        .into_iter()
        .map(|event| match event {
            OrderEvent::Accepted {
                internal_order_id, ..
            } => internal_order_id.as_str().to_owned(),
            other => panic!("{other:?}"),
        })
        .collect();
    accepted.sort();
    assert_eq!(accepted, ids);
    let mut timed =
        crate::worker::wait_for_send_timings(&mut venue, 5, crate::worker::WriteTime::Unmeasured);
    timed.sort();
    let timed: Vec<_> = timed
        .iter()
        .map(|(id, sent)| (id.as_str(), *sent))
        .collect();
    assert_eq!(
        timed,
        [
            ("a", false),
            ("a", true),
            ("b", true),
            ("c", true),
            ("late", false)
        ]
    );
    // Trading resumes, and nothing is reported twice.
    server.state.lock().unwrap().fail_after_placement = false;
    wait_for(&server, "the re-arm", |st| st.dms_countdowns.len() >= 3);
    std::thread::sleep(Duration::from_millis(100));
    assert!(venue.poll().is_empty());
    venue
        .submit(submit_req("fresh", Side::Buy, 46600.0, 0.001, true))
        .unwrap();
    placed(&server, 3);
    venue.check_health().unwrap();
}

#[test]
fn a_fatal_error_cancels_again_once_submits_in_flight_have_landed() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let (arrived, rx) = std::sync::mpsc::sync_channel(1);
    let (release, hold) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_submit = Some((arrived, hold));
    venue
        .submit(submit_req("late", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    venue.cancel(cancel_req("late", Side::Buy)).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    push_liquidation(&server);
    wait_for_fatal(&mut venue, "LIQUIDATION");
    {
        let st = server.state.lock().unwrap();
        assert_eq!((st.mass_cancel_count, st.placed_bodies.len()), (1, 0));
    }
    release.send(()).unwrap();
    wait_for(&server, "the second cancel", |st| st.mass_cancel_count == 2);
    {
        let st = server.state.lock().unwrap();
        assert!(position(&st, PLACE).unwrap() < st.requests.len() - 1);
        assert_eq!(st.requests.last().unwrap(), MASS_CANCEL);
        assert!(
            !st.dms_countdowns.contains(&0),
            "the switch must stay armed"
        );
    }
    let mut timed =
        crate::worker::wait_for_send_timings(&mut venue, 2, crate::worker::WriteTime::Unmeasured);
    timed.sort();
    assert_eq!(
        timed,
        [("late".to_owned(), false), ("late".to_owned(), true)]
    );
}

#[test]
fn a_hung_cancel_does_not_hold_back_the_second_after_a_fatal_error() {
    let hang = Duration::from_secs(4);
    let server = FakeServer::start(FakeState {
        mass_cancel_delay: hang,
        ..Default::default()
    });
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let release = hold_reply(&server);
    venue
        .submit(submit_req("late", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    placed(&server, 0);
    let stopped_at = std::time::Instant::now();
    push_liquidation(&server);
    wait_for_fatal(&mut venue, "LIQUIDATION");
    server.state.lock().unwrap().mass_cancel_delay = Duration::ZERO;
    release.send(()).unwrap();
    wait_for(&server, "the second cancel", |st| st.mass_cancel_count == 1);
    assert!(stopped_at.elapsed() < hang, "waited for the first cancel");
    wait_for(&server, "the first cancel", |st| st.mass_cancel_count == 2);
}

#[test]
fn a_cancel_refused_while_its_submit_is_in_flight_is_timed_after_it() {
    for fatal in [false, true] {
        let server = FakeServer::start(FakeState::default());
        let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
        let release = hold_reply(&server);
        venue
            .submit(submit_req("a", Side::Buy, 46700.0, 0.001, true))
            .unwrap();
        placed(&server, 0);
        venue.cancel(cancel_req("a", Side::Buy)).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        if fatal {
            push_liquidation(&server);
        } else {
            server.close_ws();
        }
        // The cancel is refused at once, but timings are matched to an
        // order's requests oldest first.
        let events = poll_events(&mut venue, 1);
        assert!(
            matches!(events.as_slice(), [OrderEvent::CancelRejected { .. }]),
            "{events:?}"
        );
        release.send(()).unwrap();
        let timed = crate::worker::wait_for_send_timings(
            &mut venue,
            2,
            crate::worker::WriteTime::Unmeasured,
        );
        assert_eq!(
            timed,
            [("a".to_owned(), true), ("a".to_owned(), false)],
            "fatal: {fatal}"
        );
    }
}

#[test]
fn shutdown_sends_what_is_queued_before_its_final_cancel() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) = connect_extended_live_venue(server.config()).unwrap();
    let release = hold_reply(&server);
    venue
        .submit(submit_req("held", Side::Buy, 46700.0, 0.001, true))
        .unwrap();
    let ext = placed(&server, 0);
    venue.cancel(cancel_req("held", Side::Buy)).unwrap();
    let dropped = std::thread::spawn(move || drop(venue));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 0);
    release.send(()).unwrap();
    dropped.join().unwrap();
    let st = server.state.lock().unwrap();
    let cancel = position(&st, &format!("DELETE /api/v1/user/order?externalId={ext}")).unwrap();
    assert!(cancel < position(&st, MASS_CANCEL).unwrap());
    assert_eq!(st.dms_countdowns.last(), Some(&0));
}

/// The countdown [`FAST_SWITCH`] is timed against.
const FAST_COUNTDOWN: Duration = Duration::from_millis(1800);

/// The real timings shrunk, against [`FAST_COUNTDOWN`].
const FAST_SWITCH: SwitchTimings = SwitchTimings {
    refresh: Duration::from_millis(300),
    attempt: Duration::from_millis(200),
    retry: Duration::from_millis(50),
    stop: Duration::from_millis(1500),
};

/// Two failed attempts fit before the strategy stops, and it stops before the countdown ends:
/// for the real timings, which no test waits out, and for the shrunk ones standing in for them.
#[test]
fn switch_timings_leave_room_for_retries_within_the_countdown() {
    let countdown = Duration::from_secs(super::live::DMS_COUNTDOWN_SECS);
    for (timings, countdown) in [
        (SwitchTimings::default(), countdown),
        (FAST_SWITCH, FAST_COUNTDOWN),
    ] {
        let retried = timings.refresh + (timings.attempt + timings.retry) * 2;
        assert!(retried < timings.stop && timings.stop < countdown);
    }
}

fn connect_fast_switch(server: &FakeServer) -> crate::WorkerVenue {
    connect_with_limits(server.config(), Duration::from_secs(5), FAST_SWITCH)
        .unwrap()
        .0
}

#[test]
fn one_failed_switch_refresh_is_retried() {
    let server = FakeServer::start(FakeState::default());
    let mut venue = connect_fast_switch(&server);
    server.state.lock().unwrap().refuse_dms = 1;
    wait_for(&server, "a refusal", |st| st.refuse_dms == 0);
    wait_for(&server, "later refreshes", |st| {
        st.dms_countdowns.len() >= 3
    });

    // So is one that hangs, without delaying orders or events.
    let (arrived, rx) = std::sync::mpsc::sync_channel(1);
    let (_hold, release) = tokio::sync::oneshot::channel();
    server.state.lock().unwrap().hold_next_dms = Some((arrived, release));
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let armed = server.state.lock().unwrap().dms_countdowns.len();
    rest_buy(&server, &mut venue, "during", 46700.0);
    assert_eq!(server.state.lock().unwrap().dms_countdowns.len(), armed);
    wait_for(&server, "later refreshes", |st| {
        st.dms_countdowns.len() >= armed + 2
    });
    venue.check_health().unwrap();
    assert_eq!(server.state.lock().unwrap().mass_cancel_count, 0);
}

#[test]
fn a_switch_that_cannot_be_refreshed_stops_the_strategy_before_it_expires() {
    for hang in [false, true] {
        let server = FakeServer::start(FakeState::default());
        let mut venue = connect_fast_switch(&server);
        wait_for(&server, "a refresh", |st| st.dms_countdowns.len() >= 2);
        {
            let mut st = server.state.lock().unwrap();
            st.fail_dms = !hang;
            st.hang_dms = hang;
        }
        wait_for_fatal(&mut venue, "switch is about to expire");
        let st = server.state.lock().unwrap();
        let since = st.dms_armed_at.last().unwrap().elapsed();
        assert!(
            since > Duration::from_millis(1400),
            "gave up after {since:?}"
        );
        assert!(
            since < Duration::from_millis(1800),
            "stopped only after {since:?}"
        );
        assert_eq!(st.mass_cancel_count, 1);
    }
}

#[test]
fn past_the_request_budget_only_cancels_and_refreshes_go_out() {
    let server = FakeServer::start(FakeState::default());
    let mut config = server.config();
    config.max_requests_per_minute = Some(100);
    let (mut venue, _) = connect_with_limits(config, Duration::from_secs(5), FAST_SWITCH).unwrap();
    let ext = rest_buy(&server, &mut venue, "resting", 46700.0);
    for i in 0..100 {
        venue
            .submit(submit_req(
                &format!("s{i}"),
                Side::Buy,
                46600.0,
                0.001,
                true,
            ))
            .unwrap();
    }
    assert_eq!(
        crate::worker::wait_for_send_timings(&mut venue, 101, crate::worker::WriteTime::Unmeasured)
            .len(),
        101
    );
    let refused = poll_events(&mut venue, 20);
    assert!(
        refused.iter().all(|event| matches!(
            event,
            OrderEvent::Rejected {
                reason: RejectReason::RateLimited(_),
                ..
            }
        )),
        "{refused:?}"
    );
    let sent = server.state.lock().unwrap().placed_bodies.len();
    assert_eq!(sent + refused.len(), 101);
    assert!(sent < 80, "{sent} orders left nothing in reserve");

    // A refused modify leaves its parent resting.
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("resting", Side::Buy),
            submit: submit_req("child", Side::Buy, 46701.0, 0.001, true),
        })
        .unwrap();
    let events = poll_events(&mut venue, 2);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::CancelRejected {
                    reason: RejectReason::BatchRolledBack,
                    ..
                },
                OrderEvent::Rejected {
                    reason: RejectReason::RateLimited(_),
                    ..
                },
            ]
        ),
        "{events:?}"
    );

    let armed = server.state.lock().unwrap().dms_countdowns.len();
    venue.cancel(cancel_req("resting", Side::Buy)).unwrap();
    wait_for(&server, "the cancel", |st| {
        st.cancelled_external_ids == [ext.clone()]
    });
    wait_for(&server, "a refresh", |st| st.dms_countdowns.len() > armed);
    assert_eq!(server.state.lock().unwrap().placed_bodies.len(), sent);
    venue.check_health().unwrap();
}
