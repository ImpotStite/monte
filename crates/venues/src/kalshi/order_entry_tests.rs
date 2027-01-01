//! In-process fake Kalshi HTTP + WebSocket tests covering Event V2 and
//! Perp/Margin order entry: startup validation, resting-order cleanup,
//! foreign-market refusal, submit/accept/fill/dedup, native amend, cancel,
//! local & venue rejects, reconnect recovery, shutdown cancels, and request
//! timing (`every_request_is_timed_sent_or_not`).

use super::live::{KalshiLiveConfig, connect_kalshi_live_venue};
use super::rest::SelfTradePrevention;
use super::signing::{KalshiCredentials, ed25519_pkcs8_pem_from_seed};
use super::{KalshiCategory, KalshiEnvironment};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, OrderEvent, RejectReason, ReplaceOrderRequest,
    SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

struct FakeOrder {
    order_id: String,
    client_order_id: String,
    ticker: String,
    #[allow(dead_code)]
    side: String,
    price: String,
    count: String,
    status: String,
}

struct FakeState {
    category: KalshiCategory,
    ticker: String,
    orders: HashMap<String, FakeOrder>,
    fills: Vec<Value>,
    delayed_fill: Option<(Instant, Value)>,
    position: f64,
    next_id: u64,
    next_submit_error: Option<(u16, Value)>,
    next_amend_error: Option<(u16, Value)>,
    ws_tx: Option<mpsc::UnboundedSender<Message>>,
    canceled_ids: Vec<String>,
    signed_requests: usize,
    lose_create_reply: bool,
    refuse_reconnect: bool,
    fill_on_create: bool,
    lose_amend_reply: bool,
    fill_on_amend: bool,
    amend_remaining: Option<String>,
    lose_cancel: bool,
    hide_next_listing: bool,
    listing_hidden_until: Option<Instant>,
    fill_pages: usize,
    /// Reads that answer 503 the next time they are asked for.
    failing_reads: Vec<&'static str>,
    fill_read_delays: std::collections::VecDeque<Duration>,
    close_ws_after_fills_status: Option<u16>,
    on_nonempty_listing: Option<fn(&mut FakeState)>,
    paths: Vec<String>,
}

impl FakeState {
    fn new(category: KalshiCategory, ticker: &str) -> Self {
        Self {
            category,
            ticker: ticker.to_owned(),
            orders: HashMap::new(),
            fills: Vec::new(),
            delayed_fill: None,
            position: 0.0,
            next_id: 1,
            next_submit_error: None,
            next_amend_error: None,
            ws_tx: None,
            canceled_ids: Vec::new(),
            signed_requests: 0,
            lose_create_reply: false,
            refuse_reconnect: false,
            fill_on_create: false,
            lose_amend_reply: false,
            fill_on_amend: false,
            amend_remaining: None,
            lose_cancel: false,
            hide_next_listing: false,
            listing_hidden_until: None,
            fill_pages: 0,
            failing_reads: Vec::new(),
            fill_read_delays: Default::default(),
            close_ws_after_fills_status: None,
            on_nonempty_listing: None,
            paths: Vec::new(),
        }
    }
}

struct FakeKalshiServer {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeState>>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for FakeKalshiServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl FakeKalshiServer {
    fn start(state: FakeState) -> Self {
        let state = Arc::new(Mutex::new(state));
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let state_bg = Arc::clone(&state);
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let http_addr = http_listener.local_addr().unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                let _ = addr_tx.send((http_addr, ws_addr));

                let s_http = Arc::clone(&state_bg);
                let http_task = tokio::spawn(async move {
                    while let Ok((mut stream, _)) = http_listener.accept().await {
                        let st = Arc::clone(&s_http);
                        tokio::spawn(async move {
                            handle_http(&mut stream, st).await;
                        });
                    }
                });

                let s_ws = Arc::clone(&state_bg);
                let ws_task = tokio::spawn(async move {
                    while let Ok((stream, _)) = ws_listener.accept().await {
                        let st = Arc::clone(&s_ws);
                        tokio::spawn(async move {
                            handle_ws(stream, st).await;
                        });
                    }
                });

                let _ = (&mut shutdown_rx).await;
                http_task.abort();
                ws_task.abort();
            });
        });
        let (http_addr, ws_addr) = addr_rx.recv().unwrap();
        let ws_path = match state.lock().unwrap().category {
            KalshiCategory::Event => "/trade-api/ws/v2",
            KalshiCategory::Perp => "/trade-api/ws/v2/margin",
        };
        Self {
            rest_url: format!("http://{http_addr}/trade-api/v2"),
            ws_url: format!("ws://{ws_addr}{ws_path}"),
            state,
            shutdown_tx: Some(shutdown_tx),
            thread: Some(thread),
        }
    }

    fn send_ws_json(&self, v: Value) {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(tx) = self.state.lock().unwrap().ws_tx.clone() {
                let _ = tx.send(Message::Text(v.to_string().into()));
                return;
            }
            assert!(Instant::now() < deadline, "WS never connected");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn drop_ws(&self) {
        if let Some(tx) = self.state.lock().unwrap().ws_tx.take() {
            let _ = tx.send(Message::Close(None));
        }
    }
}

async fn handle_ws(stream: tokio::net::TcpStream, state: Arc<Mutex<FakeState>>) {
    if state.lock().unwrap().refuse_reconnect {
        return; // Keep the worker in recovery until shutdown.
    }
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.lock().unwrap().ws_tx = Some(tx);
    loop {
        tokio::select! {
            incoming = ws.next() => {
                match incoming {
                    Some(Ok(Message::Text(_))) => {
                        let _ = ws.send(Message::Text(r#"{"id":1,"type":"subscribed","msg":{"sid":1}}"#.into())).await;
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
            outgoing = rx.recv() => {
                match outgoing {
                    Some(Message::Close(f)) => {
                        let _ = ws.send(Message::Close(f)).await;
                        break;
                    }
                    Some(msg) => {
                        if ws.send(msg).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
    }
}

async fn handle_http(stream: &mut tokio::net::TcpStream, state: Arc<Mutex<FakeState>>) {
    let mut buf = vec![0u8; 65536];
    let n = match stream.read(&mut buf).await {
        Ok(0) | Err(_) => return,
        Ok(n) => n,
    };
    let raw = String::from_utf8_lossy(&buf[..n]);
    let mut parts = raw.split("\r\n\r\n");
    let head = parts.next().unwrap_or("");
    let body_str = parts.next().unwrap_or("");
    let mut lines = head.lines();
    let req_line = lines.next().unwrap_or("");
    let mut rl = req_line.split_whitespace();
    let method = rl.next().unwrap_or("");
    let full_path = rl.next().unwrap_or("");
    let path = full_path.split('?').next().unwrap_or(full_path);

    let has_sig = lines.any(|l| {
        l.to_ascii_lowercase()
            .starts_with("kalshi-access-signature:")
    });
    state.lock().unwrap().paths.push(full_path.to_owned());
    if has_sig {
        state.lock().unwrap().signed_requests += 1;
    }

    if path.ends_with("/fills") {
        let delay = state.lock().unwrap().fill_read_delays.pop_front();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
    }
    let (status, resp_body) = route_http(method, path, body_str, &state);
    if resp_body["orders"]
        .as_array()
        .is_some_and(|orders| !orders.is_empty())
    {
        let hook = state.lock().unwrap().on_nonempty_listing.take();
        if let Some(hook) = hook {
            hook(&mut state.lock().unwrap());
            // Let the WS task deliver the frame before the listing returns.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let body_bytes = resp_body.to_string();
    let reply = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body_bytes.len(),
        body_bytes
    );
    let _ = stream.write_all(reply.as_bytes()).await;
    if path.ends_with("/fills") {
        let mut st = state.lock().unwrap();
        if st.close_ws_after_fills_status == Some(status) {
            st.ws_tx.take().unwrap().send(Message::Close(None)).unwrap();
        }
    }
}

fn route_http(
    method: &str,
    path: &str,
    body_str: &str,
    state: &Arc<Mutex<FakeState>>,
) -> (u16, Value) {
    let mut st = state.lock().unwrap();
    if let Some((visible_at, _)) = &st.delayed_fill
        && Instant::now() >= *visible_at
    {
        let (_, fill) = st.delayed_fill.take().unwrap();
        st.orders
            .get_mut(fill["order_id"].as_str().unwrap())
            .unwrap()
            .status = "executed".into();
        st.position = 1.0;
        st.fills.push(fill);
    }
    if method == "GET"
        && let Some(index) = st
            .failing_reads
            .iter()
            .position(|read| path.ends_with(read))
    {
        st.failing_reads.remove(index);
        return (503, json!({ "code": "service_unavailable" }));
    }
    // Public market metadata
    if method == "GET" && path.starts_with("/trade-api/v2/markets/") {
        return (
            200,
            json!({
                "market": {
                    "ticker": st.ticker,
                    "event_ticker": st.ticker,
                    "status": "active",
                    "price_ranges": [
                        {"start": "0.0000", "end": "1.0000", "step": "0.0100"}
                    ],
                    "fractional_trading_enabled": false,
                    "exchange_index": 0
                }
            }),
        );
    }
    if method == "GET" && path.starts_with("/trade-api/v2/margin/markets/") {
        return (
            200,
            json!({
                "market": {
                    "ticker": st.ticker,
                    "market_id": "mkt-uuid-1",
                    "status": "active",
                    "tick_size": "0.0001",
                    "minimum_quantity": "0.01",
                    "fractional_trading_enabled": true,
                    "contract_size": "1.000000",
                    "underlying_multiplier": "1.000000",
                    "exchange_index": 0,
                    "market_version": 1
                }
            }),
        );
    }

    if method == "GET" && path == "/trade-api/v2/margin/orders/oid-1" {
        let o = &st.orders["oid-1"];
        return (
            200,
            json!({"order": {
                "order_id":o.order_id, "ticker":o.ticker, "client_order_id":o.client_order_id,
                "subaccount":0, "remaining_count":o.count, "fill_count":format!("{:.2}",st.position)
            }}),
        );
    }

    // List open orders
    if method == "GET"
        && (path == "/trade-api/v2/portfolio/orders" || path == "/trade-api/v2/margin/orders")
    {
        if std::mem::take(&mut st.hide_next_listing)
            || st.listing_hidden_until.is_some_and(|t| Instant::now() < t)
        {
            return (200, json!({"orders": [], "cursor": ""}));
        }
        let orders: Vec<Value> = st
            .orders
            .values()
            .filter(|o| o.status == "resting")
            .map(|o| {
                json!({
                    "order_id": o.order_id,
                    "client_order_id": o.client_order_id,
                    "ticker": o.ticker,
                    "status": o.status,
                    "remaining_count_fp": o.count,
                    "fill_count_fp": "0.00",
                    "exchange_index": 0
                })
            })
            .collect();
        return (200, json!({ "orders": orders, "cursor": "" }));
    }

    // List fills
    if method == "GET"
        && (path == "/trade-api/v2/portfolio/fills" || path == "/trade-api/v2/margin/fills")
    {
        if st.fill_pages > 0 {
            st.fill_pages -= 1;
            return (
                200,
                json!({"fills": [], "cursor": format!("page{}", st.fill_pages)}),
            );
        }
        return (200, json!({ "fills": st.fills, "cursor": "" }));
    }

    // Positions
    if method == "GET" && path == "/trade-api/v2/portfolio/positions" {
        return (
            200,
            json!({
                "market_positions": [{
                    "ticker": st.ticker,
                    "position_fp": format!("{:.2}", st.position)
                }],
                "event_positions": [],
                "cursor": ""
            }),
        );
    }
    if method == "GET" && path == "/trade-api/v2/margin/positions" {
        return (
            200,
            json!({
                "positions": [{
                    "market_ticker": st.ticker,
                    "position": format!("{:.2}", st.position)
                }]
            }),
        );
    }

    // Balance
    if method == "GET"
        && (path == "/trade-api/v2/portfolio/balance" || path == "/trade-api/v2/margin/balance")
    {
        if path.ends_with("/margin/balance") {
            return (
                200,
                json!({
                    "settled_funds": "900.0000",
                    "subaccount_balances": [
                        {"subaccount":0, "available_balance":"42.0000"},
                        {"subaccount":3, "available_balance":"7.0000"}
                    ]
                }),
            );
        }
        return (
            200,
            json!({ "balance": 100000, "balance_dollars": "1000.0000" }),
        );
    }

    // Create order
    if method == "POST"
        && (path == "/trade-api/v2/portfolio/events/orders"
            || path == "/trade-api/v2/margin/orders")
    {
        if let Some((code, body)) = st.next_submit_error.take() {
            return (code, body);
        }
        let req: Value = serde_json::from_str(body_str).unwrap_or_default();
        let oid = format!("oid-{}", st.next_id);
        st.next_id += 1;
        let cloid = req["client_order_id"].as_str().unwrap_or("").to_owned();
        let count = req["count"].as_str().unwrap_or("1.00").to_owned();
        let tif = req["time_in_force"]
            .as_str()
            .unwrap_or("good_till_canceled");
        let is_ioc = tif == "immediate_or_cancel";
        if !is_ioc {
            let order_ticker = req["ticker"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| st.ticker.clone());
            st.orders.insert(
                oid.clone(),
                FakeOrder {
                    order_id: oid.clone(),
                    client_order_id: cloid.clone(),
                    ticker: order_ticker,
                    side: req["side"].as_str().unwrap_or("bid").to_owned(),
                    price: req["price"].as_str().unwrap_or("0.5000").to_owned(),
                    count: count.clone(),
                    status: "resting".to_owned(),
                },
            );
        }
        if st.fill_on_create {
            apply_margin_fill(&mut st, &oid);
        }
        if st.lose_create_reply {
            // Even repeated listings can be stale during shutdown.
            st.listing_hidden_until = Some(Instant::now() + Duration::from_millis(350));
            st.hide_next_listing = true;
            return (524, json!({}));
        }
        return (
            201,
            json!({
                "order_id": oid,
                "client_order_id": cloid,
                "fill_count": "0.00",
                "remaining_count": if is_ioc { "0.00" } else { &count },
                "ts_ms": 1797000000000_u64
            }),
        );
    }

    // Amend order
    if method == "POST" && path.ends_with("/amend") {
        if let Some((code, body)) = st.next_amend_error.take() {
            return (code, body);
        }
        let oid = path
            .trim_end_matches("/amend")
            .rsplit('/')
            .next()
            .unwrap_or("")
            .to_owned();
        let req: Value = serde_json::from_str(body_str).unwrap_or_default();
        let new_cloid = req["updated_client_order_id"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        let new_count = req["count"].as_str().unwrap_or("1.00").to_owned();
        let remaining = st.amend_remaining.take().unwrap_or(new_count);
        if let Some(o) = st.orders.get_mut(&oid) {
            o.client_order_id = new_cloid.clone();
            o.price = req["price"].as_str().unwrap_or(&o.price).to_owned();
            o.count = remaining.clone();
        }
        if st.fill_on_amend {
            apply_margin_fill(&mut st, &oid);
        }
        if st.lose_amend_reply {
            st.hide_next_listing = true;
            return (520, json!({}));
        }
        return (
            200,
            json!({
                "order_id": oid,
                "client_order_id": new_cloid,
                "remaining_count": remaining,
                "fill_count": "0.00",
                "ts_ms": 1797000001000_u64
            }),
        );
    }

    // Cancel order
    if method == "DELETE"
        && (path.starts_with("/trade-api/v2/portfolio/events/orders/")
            || path.starts_with("/trade-api/v2/margin/orders/"))
    {
        let oid = path.rsplit('/').next().unwrap_or("").to_owned();
        if std::mem::take(&mut st.lose_cancel) {
            return (503, json!({}));
        }
        st.canceled_ids.push(oid.clone());
        if let Some(o) = st.orders.get_mut(&oid) {
            o.status = "canceled".to_owned();
            return (
                200,
                json!({
                    "order_id": oid,
                    "client_order_id": o.client_order_id,
                    "reduced_by": o.count,
                    "ts_ms": 1797000002000_u64
                }),
            );
        }
        return (
            404,
            json!({ "code": "not_found", "message": "order not found", "details": "" }),
        );
    }

    (404, json!({ "code": "not_found", "message": path }))
}

fn test_config(
    server: &FakeKalshiServer,
    category: KalshiCategory,
    ticker: &str,
) -> KalshiLiveConfig {
    let instrument = super::canonical_instrument_id(category, ticker).unwrap();
    let tick_size = match category {
        KalshiCategory::Event => 0.01,
        KalshiCategory::Perp => 0.0001,
    };
    KalshiLiveConfig {
        instrument: InstrumentId::from(instrument.as_str()),
        category,
        ticker: ticker.to_owned(),
        tick_size,
        environment: KalshiEnvironment::Demo,
        credentials: KalshiCredentials {
            api_key_id: "test-key-id".to_owned(),
            private_key_pem: ed25519_pkcs8_pem_from_seed([42u8; 32]),
        },
        subaccount: Some(0),
        self_trade_prevention: SelfTradePrevention::TakerAtCross,
        cancel_order_on_pause: true,
        rest_url_override: Some(server.rest_url.clone()),
        user_ws_url_override: Some(server.ws_url.clone()),
    }
}

fn make_submit(
    id: &str,
    instrument: &str,
    side: Side,
    price: f64,
    quantity: f64,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        actor_id: monte_core::ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only,
        reference_price: None,
    }
}

fn make_cancel(id: &str, instrument: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: monte_core::ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side,
    }
}

fn drain_until<F>(venue: &mut impl ExecutionVenue, pred: F) -> Vec<OrderEvent>
where
    F: Fn(&[OrderEvent]) -> bool,
{
    let mut events = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        events.extend(venue.poll());
        if pred(&events) {
            return events;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("timed out waiting for events; collected: {events:?}");
}

fn accepted_parent(size: f64) -> (super::orders::KalshiOrderTracker, SubmitOrderRequest) {
    let rules = super::units::KalshiMarketRules {
        category: KalshiCategory::Event,
        ticker: "KXTEST".into(),
        contract_size: 1.0,
        min_tick_ticks: 100,
        price_bands: vec![],
        min_qty_lots: 100,
        qty_step_lots: 100,
        fractional_trading_enabled: false,
        exchange_index: None,
        market_version: None,
    };
    let mut tracker = super::orders::KalshiOrderTracker::new(rules, "test".into(), 0);
    let instrument = "KALSHI.KXTEST";
    let parent = make_submit("parent", instrument, Side::Buy, 0.50, size, true);
    tracker.prepare_submit(&parent).unwrap();
    let response = serde_json::from_value(json!({"order_id": "resting"})).unwrap();
    tracker
        .on_submit_accepted(&parent.internal_order_id, &response, false, 1)
        .unwrap();

    (tracker, parent)
}

#[test]
fn late_parent_fill_validates_every_successor_before_charging_the_position() {
    let (mut tracker, _) = accepted_parent(10.0);
    let instrument = "KALSHI.KXTEST";
    let mut old = String::new();
    for (parent, child, size) in [("parent", "middle", 8.0), ("middle", "child", 6.0)] {
        let amend = tracker
            .prepare_amend(&ReplaceOrderRequest {
                cancel: make_cancel(parent, instrument, Side::Buy),
                submit: make_submit(child, instrument, Side::Buy, 0.51, size, true),
            })
            .unwrap();
        if old.is_empty() {
            old = amend.old_client_order_id.clone();
        }
        let response = serde_json::from_value(json!({"order_id":"resting"})).unwrap();
        tracker.on_amend_accepted(&amend, &response, 2).unwrap();
    }
    let mut recovery = crate::recovery::native::Recovery::new(
        "kalshi",
        tokio::time::Instant::now() + Duration::from_secs(10),
        false,
    )
    .unwrap();
    let (mut output, _rx) = crate::worker::WorkerOutput::capture_events();
    recovery.watch(&mut output, tracker.exposure().unwrap());
    let mut fill = |trade: &str, client: Option<&str>, size: &str| {
        let msg = json!({"order_id":"resting","trade_id":trade,"client_order_id":client,
            "book_side":"bid","yes_price_dollars":"0.5000","count":size})
        .to_string();
        tracker.on_ws_fill(&serde_json::from_str(&msg).unwrap(), 3)
    };
    assert!(fill("late", Some(&old), "7.00").is_err());
    // The observer only registered the surviving child. A late execution
    // attributed to the retired grandparent still reduces its resting size.
    output.emit_all(fill("first", Some(&old), "1.00").unwrap());
    let mut book = crate::recovery::native::Book::default();
    book.resting(&"child".into(), Some("resting"), Side::Buy, 600, 100, false)
        .unwrap();
    assert!(
        recovery
            .balance(book, "contracts", Ok(1.0), 1.0, 0.0, false)
            .unwrap()
    );
    recovery.drained().unwrap();
    assert_eq!(fill("current", None, "3.00").unwrap().len(), 1);
    let events = fill("late", Some(&old), "2.00").unwrap();
    assert_eq!(events.len(), 2);
    assert!(
        matches!(&events[0].event,OrderEvent::Filled {internal_order_id,..} if internal_order_id.as_str()=="parent")
    );
    assert!(
        matches!(&events[1].event,OrderEvent::Expired {internal_order_id,..} if internal_order_id.as_str()=="child")
    );
    assert!(fill("late", Some(&old), "2.00").unwrap().is_empty());
    assert_eq!(tracker.position_lots(), 600);
    assert!(!tracker.has_open_orders());
}

#[test]
fn terminal_quantity_must_cover_earlier_kalshi_reports() {
    let (mut tracker, _) = accepted_parent(10.0);
    for (status, count, valid) in [
        ("resting", "4.00", true),
        ("resting", "0.00", true),
        ("canceled", "3.00", false),
        ("canceled", "4.00", true),
    ] {
        let row = json!({"order_id":"resting","status":status,"fill_count":count}).to_string();
        let result = tracker.on_ws_user_order(&serde_json::from_str(&row).unwrap(), 2);
        assert_eq!(result.is_ok(), valid);
        if valid {
            assert!(result.unwrap().is_empty());
        }
    }
    assert!(tracker.has_open_orders());
}

#[test]
fn a_refused_post_only_order_ignores_its_own_cancel_report() {
    for category in [KalshiCategory::Event, KalshiCategory::Perp] {
        let mut rules = accepted_parent(10.0).0.rules().clone();
        rules.category = category;
        let mut tracker = super::orders::KalshiOrderTracker::new(rules, "test".into(), 0);
        let refused = make_submit("refused", "KALSHI.KXTEST", Side::Buy, 0.55, 10.0, true);
        let prepared = tracker.prepare_submit(&refused).unwrap();
        tracker.on_submit_rejected(
            &refused.internal_order_id,
            RejectReason::PostOnlyWouldCross("post only cross".into()),
            2,
        );
        // Kalshi answers the create with 400, then reports the same order here.
        for (filled, valid) in [("0.00", true), ("1.00", false)] {
            let mut row = json!({"order_id":"crossed","client_order_id":prepared.client_order_id,
                "ticker":"KXTEST","last_update_reason":"PostOnlyCrossCancel"});
            // Margin omits status and names the counts differently.
            if category == KalshiCategory::Perp {
                row["fill_count"] = json!(filled);
                row["remaining_count"] = json!("0.00");
            } else {
                row["status"] = json!("canceled");
                row["fill_count_fp"] = json!(filled);
                row["remaining_count_fp"] = json!("0.00");
            }
            let row = row.to_string();
            let result = tracker.on_ws_user_order(&serde_json::from_str(&row).unwrap(), 3);
            assert_eq!(result.is_ok(), valid, "{category:?}: {result:?}");
            if valid {
                assert!(result.unwrap().is_empty());
            }
        }
    }
}

#[test]
fn direct_post_only_ioc_amend_leaves_the_parent_live_without_a_pending_write() {
    let (mut tracker, parent) = accepted_parent(1.0);
    let instrument = "KALSHI.KXTEST";
    let mut amend = ReplaceOrderRequest {
        cancel: make_cancel("parent", instrument, Side::Buy),
        submit: make_submit("child", instrument, Side::Buy, 0.51, 1.0, true),
    };
    amend.submit.time_in_force = TimeInForce::Ioc;
    assert!(matches!(
        tracker.prepare_amend(&amend),
        Err(RejectReason::InvalidOrder(_))
    ));
    assert_eq!(tracker.uncertain_write(), None);
    assert_eq!(
        tracker.open_venue_orders(),
        vec![(parent.internal_order_id, "resting".into())]
    );
    amend.submit.time_in_force = TimeInForce::Gtc;
    tracker.prepare_amend(&amend).unwrap();
}

#[test]
fn event_lifecycle_submit_fill_amend_cancel_and_shutdown() {
    let mut init = FakeState::new(KalshiCategory::Event, "KXTEST-26DEC");
    init.orders.insert(
        "stale-1".to_owned(),
        FakeOrder {
            order_id: "stale-1".to_owned(),
            client_order_id: "old".to_owned(),
            ticker: "KXTEST-26DEC".to_owned(),
            side: "bid".to_owned(),
            price: "0.4000".to_owned(),
            count: "5.00".to_owned(),
            status: "resting".to_owned(),
        },
    );
    let server = FakeKalshiServer::start(init);
    let mut cfg = test_config(&server, KalshiCategory::Event, "KXTEST-26DEC");
    cfg.subaccount = None;
    let (mut venue, info) = connect_kalshi_live_venue(cfg).expect("connect");
    assert_eq!(info.raw_position, 0.0);
    assert!(
        server
            .state
            .lock()
            .unwrap()
            .canceled_ids
            .contains(&"stale-1".to_owned()),
        "startup must cancel stale resting order on our market"
    );

    for path in &server.state.lock().unwrap().paths {
        if path.contains("/portfolio/") {
            assert!(path.contains("subaccount=0"), "{path}");
        }
    }

    // 1. Submit GTC bid
    venue
        .submit(make_submit(
            "o1",
            "KALSHI.KXTEST-26DEC",
            Side::Buy,
            0.55,
            10.0,
            true,
        ))
        .unwrap();
    let evs = drain_until(&mut venue, |e| {
        e.iter().any(|ev| matches!(ev, OrderEvent::Accepted { .. }))
    });
    assert!(
        evs.iter()
            .any(|ev| matches!(ev, OrderEvent::Accepted { .. }))
    );

    // 2. Partial fill over WS + duplicate fill ignored
    let fill_msg = json!({
        "type": "fill",
        "msg": {
            "trade_id": "t-1",
            "order_id": "oid-1",
            "market_ticker": "KXTEST-26DEC",
            "is_taker": false,
            "side": "yes",
            "book_side": "bid",
            "action": "buy",
            "yes_price_dollars": "0.5500",
            "count_fp": "4.00",
            "fee_cost": "0.0200",
            "ts_ms": 1797000000500_u64
        }
    });
    let mut foreign = fill_msg.clone();
    foreign["msg"]["subaccount"] = json!(3);
    foreign["msg"]["order_id"] = json!("foreign");
    server.send_ws_json(foreign);
    server.send_ws_json(json!({"type":"user_order","msg":{
        "order_id":"oid-1","subaccount_number":3,"status":"canceled"
    }}));
    server.send_ws_json(fill_msg.clone());
    server.send_ws_json(fill_msg);
    let evs = drain_until(&mut venue, |e| {
        e.iter().any(|ev| matches!(ev, OrderEvent::Filled { .. }))
    });
    let fills: Vec<_> = evs
        .iter()
        .filter(|ev| matches!(ev, OrderEvent::Filled { .. }))
        .collect();
    assert_eq!(fills.len(), 1, "duplicate trade_id must be deduplicated");
    match fills[0] {
        OrderEvent::Filled {
            price,
            quantity,
            fee_quote,
            left_book,
            ..
        } => {
            assert!((*price - 0.55).abs() < 1e-9);
            assert!((*quantity - 4.0).abs() < 1e-9);
            assert!((*fee_quote - 0.02).abs() < 1e-9);
            assert!(!left_book);
        }
        _ => unreachable!(),
    }

    // 3. Native amend (reprice resting 6 contracts to 0.56)
    server.state.lock().unwrap().amend_remaining = Some("6.00".into());
    venue
        .replace(ReplaceOrderRequest {
            cancel: make_cancel("o1", "KALSHI.KXTEST-26DEC", Side::Buy),
            submit: make_submit("o2", "KALSHI.KXTEST-26DEC", Side::Buy, 0.56, 6.0, true),
        })
        .unwrap();
    let evs = drain_until(&mut venue, |e| {
        e.iter().any(|ev| {
            matches!(
                ev,
                OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o2"
            )
        })
    });
    assert!(evs.iter().any(|ev| matches!(
        ev,
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o1"
    )));

    // The first DELETE never reaches the matching engine. Recovery must
    // release the pending cancel so the caller can retry it.
    {
        let mut st = server.state.lock().unwrap();
        st.lose_cancel = true;
        st.position = 4.0;
    }
    venue
        .cancel(make_cancel("o2", "KALSHI.KXTEST-26DEC", Side::Buy))
        .unwrap();
    drain_until(&mut venue, |events| {
        events.iter().any(|e| matches!(
            e, OrderEvent::CancelRejected { internal_order_id, .. } if internal_order_id.as_str() == "o2"
        ))
    });

    // 4. Cancel amended order
    venue
        .cancel(make_cancel("o2", "KALSHI.KXTEST-26DEC", Side::Buy))
        .unwrap();
    let evs = drain_until(&mut venue, |e| {
        e.iter().any(|ev| {
            matches!(
                ev,
                OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o2"
            )
        })
    });
    assert!(evs.iter().any(|ev| matches!(
        ev,
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o2"
    )));
    assert!(server.state.lock().unwrap().signed_requests > 0);
}

#[test]
fn refuses_startup_when_foreign_market_has_resting_order() {
    let mut init = FakeState::new(KalshiCategory::Event, "KXTEST-26DEC");
    init.orders.insert(
        "other-1".to_owned(),
        FakeOrder {
            order_id: "other-1".to_owned(),
            client_order_id: "c".to_owned(),
            ticker: "KXOTHER-26DEC".to_owned(),
            side: "bid".to_owned(),
            price: "0.5000".to_owned(),
            count: "1.00".to_owned(),
            status: "resting".to_owned(),
        },
    );
    let server = FakeKalshiServer::start(init);
    let cfg = test_config(&server, KalshiCategory::Event, "KXTEST-26DEC");
    let err = connect_kalshi_live_venue(cfg).err().expect("must fail");
    assert!(err.contains("KXOTHER-26DEC"), "unexpected error: {err}");
}

fn apply_margin_fill(st: &mut FakeState, oid: &str) {
    let order = st.orders.get_mut(oid).unwrap();
    let remaining = order.count.parse::<f64>().unwrap() - 2.5;
    order.count = format!("{remaining:.2}");
    if remaining == 0.0 {
        order.status = "executed".into();
    }
    st.position = 2.5;
    st.fills.push(margin_rest_fill());
}

fn margin_rest_fill() -> Value {
    json!({
        "fill_id":"pt-1", "order_id":"oid-1", "ticker":"KXXRPPERP",
        "is_taker":false, "side":"bid", "price":"0.7925", "count":"2.50",
        "fees":"0.0050", "created_time":"2026-12-14T00:00:00.123Z"
    })
}

#[test]
fn perp_reconnect_reconciles_missed_fill_and_position() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Perp, "KXXRPPERP"));
    let cfg = test_config(&server, KalshiCategory::Perp, "KXXRPPERP");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).expect("connect perp");

    venue
        .submit(make_submit(
            "p1",
            "KALSHI.PERP.XRPUSDP",
            Side::Buy,
            0.7925,
            2.5,
            false,
        ))
        .unwrap();
    drain_until(&mut venue, |e| {
        e.iter().any(|ev| matches!(ev, OrderEvent::Accepted { .. }))
    });

    // Simulate fill occurring while disconnected.
    {
        let mut st = server.state.lock().unwrap();
        st.orders.get_mut("oid-1").unwrap().status = "executed".to_owned();
        st.fill_pages = 51;
        st.position = 2.5;
        st.fills.push(margin_rest_fill());
    }
    server.drop_ws();

    let evs = drain_until(&mut venue, |e| {
        e.iter().any(|ev| {
            matches!(
                ev,
                OrderEvent::Filled {
                    left_book: true,
                    ..
                }
            )
        })
    });
    assert!(evs.iter().any(|ev| matches!(ev,
        OrderEvent::Filled { fee_quote, timestamp: 1_797_206_400_123_000_000, .. }
            if (*fee_quote - 0.005).abs() < 1e-12
    )));
}

/// The HTTP client returns only with the response, so `send_done_ts` stays
/// empty; the response still times the answer.
#[test]
fn a_rest_send_leaves_send_done_ts_empty() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, "KXTIME"));
    let cfg = test_config(&server, KalshiCategory::Event, "KXTIME");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    venue
        .submit(make_submit(
            "timed",
            "KALSHI.KXTIME",
            Side::Buy,
            0.55,
            1.0,
            true,
        ))
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Unmeasured,
    );
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, "KXTIME"));
    server.state.lock().unwrap().next_submit_error = Some((
        400,
        json!({ "code": "invalid_order", "message": "rejected", "details": "post only cross" }),
    ));
    let cfg = test_config(&server, KalshiCategory::Event, "KXTIME");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).expect("connect");

    // 1. Local reject (off-tick price) -> not sent, still timed
    venue
        .submit(make_submit(
            "local-bad",
            "KALSHI.KXTIME",
            Side::Buy,
            0.555,
            1.0,
            true,
        ))
        .unwrap();

    // 2. Venue reject (post_only cross) -> sent, timed
    venue
        .submit(make_submit(
            "venue-cross",
            "KALSHI.KXTIME",
            Side::Buy,
            0.55,
            1.0,
            true,
        ))
        .unwrap();

    let evs = drain_until(&mut venue, |e| e.len() >= 2);
    assert!(evs.iter().any(|ev| matches!(
        ev,
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::InvalidPrice(_),
            ..
        } if internal_order_id.as_str() == "local-bad"
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        } if internal_order_id.as_str() == "venue-cross"
    )));

    crate::worker::assert_send_timings_unordered(
        &mut venue,
        crate::worker::WriteTime::Unmeasured,
        [("local-bad", false), ("venue-cross", true)],
    );
}

#[test]
fn shutdown_cancels_unacknowledged_create_after_listing_delay() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, "KXTEST-26DEC"));
    let cfg = test_config(&server, KalshiCategory::Event, "KXTEST-26DEC");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    server.state.lock().unwrap().refuse_reconnect = true;
    server.state.lock().unwrap().lose_create_reply = true;
    venue
        .submit(make_submit(
            "o1",
            "KALSHI.KXTEST-26DEC",
            Side::Buy,
            0.55,
            10.0,
            true,
        ))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().orders.is_empty() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(venue);
    let st = server.state.lock().unwrap();
    assert_eq!(st.canceled_ids, ["oid-1"]);
    assert_eq!(st.orders["oid-1"].status, "canceled");
    assert!(st.paths.last().unwrap().contains("/portfolio/orders?"));
}

#[test]
fn late_parent_fill_uses_client_id_and_counts_towards_child_total() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, "KXTEST-26DEC"));
    let mut cfg = test_config(&server, KalshiCategory::Event, "KXTEST-26DEC");
    cfg.subaccount = Some(3);
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    let instrument = "KALSHI.KXTEST-26DEC";
    venue
        .submit(make_submit(
            "parent",
            instrument,
            Side::Buy,
            0.55,
            10.0,
            true,
        ))
        .unwrap();
    drain_until(&mut venue, |e| {
        e.iter().any(|ev| matches!(ev, OrderEvent::Accepted { .. }))
    });
    let parent = server.state.lock().unwrap().orders["oid-1"]
        .client_order_id
        .clone();
    venue
        .replace(ReplaceOrderRequest {
            cancel: make_cancel("parent", instrument, Side::Buy),
            submit: make_submit("child", instrument, Side::Buy, 0.56, 6.0, true),
        })
        .unwrap();
    drain_until(&mut venue, |e| {
        e.iter().any(|ev| matches!(ev, OrderEvent::Accepted { .. }))
    });
    let child = server.state.lock().unwrap().orders["oid-1"]
        .client_order_id
        .clone();
    for (id, client, count, price, done) in [
        ("parent", parent, "2.00", "0.5500", false),
        ("child", child, "4.00", "0.5600", true),
    ] {
        server.send_ws_json(json!({"type":"fill","msg":{
            "trade_id":id, "order_id":"oid-1", "client_order_id":client,
            "subaccount":3, "book_side":"bid", "yes_price_dollars":price,"count_fp":count
        }}));
        let events = drain_until(&mut venue, |e| {
            e.iter().any(|ev| matches!(ev, OrderEvent::Filled { .. }))
        });
        assert!(events.iter().any(|ev| matches!(
            ev, OrderEvent::Filled { internal_order_id, left_book, .. }
                if internal_order_id.as_str() == id && *left_book == done
        )));
    }
}

#[test]
fn margin_balance_selects_available_funds_for_configured_subaccount() {
    use super::live::{KalshiBalanceParams, fetch_kalshi_balances};
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Perp, "KXXRPPERP"));
    let cfg = test_config(&server, KalshiCategory::Perp, "KXXRPPERP");
    let balances = fetch_kalshi_balances(&KalshiBalanceParams {
        rest_url: server.rest_url.clone(),
        category: cfg.category,
        ticker: cfg.ticker,
        instrument_label: "KALSHI.PERP.XRPUSDP".into(),
        subaccount: Some(3),
        credentials: cfg.credentials,
    })
    .unwrap();
    assert_eq!(
        balances.iter().find(|b| b.asset == "USD").unwrap().amount,
        "7.0000"
    );
    let st = server.state.lock().unwrap();
    assert!(
        st.paths
            .iter()
            .any(|p| p.ends_with("/margin/balance?compute_available_balance=true"))
    );
    assert!(
        st.paths
            .iter()
            .any(|p| p.contains("/margin/positions?") && p.contains("subaccount=3"))
    );
}

#[test]
fn reconnect_retries_a_missing_create_before_releasing_the_order() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, "KXTEST-26DEC"));
    let cfg = test_config(&server, KalshiCategory::Event, "KXTEST-26DEC");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    server.state.lock().unwrap().lose_create_reply = true;
    venue
        .submit(make_submit(
            "o1",
            "KALSHI.KXTEST-26DEC",
            Side::Buy,
            0.55,
            10.0,
            true,
        ))
        .unwrap();
    let events = drain_until(&mut venue, |e| !e.is_empty());
    assert!(matches!(&events[..], [OrderEvent::Accepted { .. }]));
    drop(venue);
    assert_eq!(
        server.state.lock().unwrap().orders["oid-1"].status,
        "canceled"
    );
}

#[test]
fn reconnect_binds_a_fully_executed_create_from_order_details() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Perp, "KXXRPPERP"));
    let cfg = test_config(&server, KalshiCategory::Perp, "KXXRPPERP");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    {
        let mut st = server.state.lock().unwrap();
        st.lose_create_reply = true;
        st.fill_on_create = true;
    }
    venue
        .submit(make_submit(
            "p1",
            "KALSHI.PERP.XRPUSDP",
            Side::Buy,
            0.7925,
            2.5,
            false,
        ))
        .unwrap();
    let events = drain_until(&mut venue, |e| e.len() >= 2);
    assert!(matches!(&events[..], [OrderEvent::Accepted { .. },
        OrderEvent::Filled { internal_order_id, left_book: true, .. }
    ] if internal_order_id.as_str() == "p1"));
    venue.check_health().unwrap();
}

fn check_failed_recovery(
    configure: impl FnOnce(&mut FakeState),
    limit: Duration,
    reason: &str,
    expected_fill_reads: usize,
) {
    let ticker = "KXTEST-26DEC";
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, ticker));
    let cfg = test_config(&server, KalshiCategory::Event, ticker);
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    venue
        .submit(make_submit(
            "o1",
            "KALSHI.KXTEST-26DEC",
            Side::Buy,
            0.55,
            1.0,
            true,
        ))
        .unwrap();
    drain_until(&mut venue, |events| {
        events
            .iter()
            .any(|e| matches!(e, OrderEvent::Accepted { .. }))
    });
    {
        let mut st = server.state.lock().unwrap();
        st.paths.clear();
        st.failing_reads.push("/fills");
        configure(&mut st);
    }
    let deadline = Instant::now() + limit;
    server.drop_ws();
    loop {
        if let Err(error) = venue.check_health() {
            assert!(error.to_string().contains(reason), "{error}");
            break;
        }
        assert!(Instant::now() < deadline, "recovery did not stop in time");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Check before dropping the worker, which also cancels on shutdown.
    let st = server.state.lock().unwrap();
    assert!(st.failing_reads.is_empty());
    assert!(st.fill_read_delays.is_empty());
    assert_eq!(
        st.paths
            .iter()
            .filter(|path| path.split('?').next().unwrap().ends_with("/fills"))
            .count(),
        expected_fill_reads
    );
    assert_eq!(st.orders["oid-1"].status, "canceled");
}

#[test]
fn reconnect_bounds_in_flight_reads_across_attempts() {
    // Each read fits the request timeout. The second would succeed after
    // the shared settlement deadline if only checked between attempts.
    check_failed_recovery(
        |st| st.fill_read_delays = [Duration::from_secs(4), Duration::from_secs(9)].into(),
        Duration::from_secs(12),
        "reconciliation timed out",
        2,
    );
}

#[test]
fn reconnect_stops_if_replacement_socket_closes_after_failed_read() {
    check_failed_recovery(
        |st| st.close_ws_after_fills_status = Some(503),
        Duration::from_secs(5),
        "WS closed during recovery",
        1,
    );
}

#[test]
fn reconnect_stops_if_replacement_socket_closes_during_successful_retry() {
    check_failed_recovery(
        |st| st.close_ws_after_fills_status = Some(200),
        Duration::from_secs(5),
        "WS closed during recovery",
        2,
    );
}

#[test]
fn reconnect_keeps_newly_listed_id_for_cleanup_on_second_disconnect() {
    let ticker = "KXTEST-26DEC";
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, ticker));
    let cfg = test_config(&server, KalshiCategory::Event, ticker);
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    {
        let mut st = server.state.lock().unwrap();
        st.lose_create_reply = true;
        st.on_nonempty_listing = Some(|st| {
            st.failing_reads = vec!["/orders"; 4];
            st.ws_tx.take().unwrap().send(Message::Close(None)).unwrap();
        });
    }
    venue
        .submit(make_submit(
            "o1",
            "KALSHI.KXTEST-26DEC",
            Side::Buy,
            0.55,
            1.0,
            true,
        ))
        .unwrap();
    let events = drain_until(&mut venue, |events| events.len() >= 2);
    assert!(matches!(
        &events[..],
        [
            OrderEvent::Accepted { .. },
            OrderEvent::CancelAccepted { .. }
        ]
    ));
    assert_eq!(server.state.lock().unwrap().canceled_ids, ["oid-1"]);
}

#[test]
fn reconnect_rechecks_position_after_queued_fill_exposes_a_missed_fill() {
    let ticker = "KXTEST-26DEC";
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, ticker));
    let cfg = test_config(&server, KalshiCategory::Event, ticker);
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    for (id, side, price) in [("buy", Side::Buy, 0.55), ("sell", Side::Sell, 0.56)] {
        venue
            .submit(make_submit(
                id,
                "KALSHI.KXTEST-26DEC",
                side,
                price,
                1.0,
                true,
            ))
            .unwrap();
        drain_until(&mut venue, |events| !events.is_empty());
    }
    // Both fills net to zero. Only the sell arrives on the replacement socket.
    server.state.lock().unwrap().on_nonempty_listing = Some(|st| {
        let ts = super::rest::now_unix_ms();
        let sell = json!({
            "trade_id":"queued", "order_id":"oid-2", "ticker":st.ticker,
            "book_side":"ask", "yes_price_dollars":"0.5600", "count_fp":"1.00",
            "fee_cost":"0.00", "ts_ms":ts
        });
        st.ws_tx
            .as_ref()
            .unwrap()
            .send(Message::Text(
                json!({"type":"fill","msg":sell}).to_string().into(),
            ))
            .unwrap();
        st.fills.push(json!({
            "trade_id":"missed", "order_id":"oid-1", "ticker":st.ticker,
            "book_side":"bid", "yes_price_dollars":"0.5500", "count_fp":"1.00",
            "fee_cost":"0.00", "ts_ms":ts
        }));
        st.fills.push(sell);
        for order in st.orders.values_mut() {
            order.status = "executed".into();
        }
    });
    server.drop_ws();
    let events = drain_until(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(&events[..], [
            OrderEvent::Filled { fill_id: sell, .. },
            OrderEvent::Filled { fill_id: buy, .. }
        ] if sell == "queued" && buy == "missed"),
        "{events:?}"
    );
    venue.check_health().unwrap();
}

#[test]
fn reconnect_retries_reads_that_fail() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Perp, "KXXRPPERP"));
    let cfg = test_config(&server, KalshiCategory::Perp, "KXXRPPERP");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    {
        let mut st = server.state.lock().unwrap();
        st.lose_create_reply = true;
        st.fill_on_create = true;
        st.failing_reads = vec!["/fills", "/orders/oid-1", "/positions", "/orders"];
    }
    venue
        .submit(make_submit(
            "p1",
            "KALSHI.PERP.XRPUSDP",
            Side::Buy,
            0.7925,
            2.5,
            false,
        ))
        .unwrap();
    let events = drain_until(&mut venue, |e| e.len() >= 2);
    assert!(matches!(
        &events[..],
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled {
                left_book: true,
                ..
            }
        ]
    ));
    drain_until(&mut venue, |_| {
        server.state.lock().unwrap().failing_reads.is_empty()
    });
    std::thread::sleep(Duration::from_millis(300));
    venue.check_health().unwrap();
}

#[test]
fn margin_cancellation_without_status_waits_for_reported_fills() {
    for filled in ["0.00", "1.00"] {
        let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Perp, "KXXRPPERP"));
        let cfg = test_config(&server, KalshiCategory::Perp, "KXXRPPERP");
        let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
        venue
            .submit(make_submit(
                "p1",
                "KALSHI.PERP.XRPUSDP",
                Side::Buy,
                0.7925,
                2.5,
                false,
            ))
            .unwrap();
        drain_until(&mut venue, |e| !e.is_empty());
        server.send_ws_json(json!({"type":"user_order","msg":{
            "order_id":"oid-1","ticker":"KXXRPPERP","remaining_count":"0.00",
            "fill_count":filled,"last_update_reason":"HaltCancel","subaccount_number":0
        }}));
        if filled != "0.00" {
            server.send_ws_json(json!({"type":"fill","msg":{
                "trade_id":"t1","order_id":"oid-1","market_ticker":"KXXRPPERP",
                "side":"bid","price":"0.7925","count":filled
            }}));
        }
        let events = drain_until(&mut venue, |e| {
            e.len() >= if filled == "0.00" { 1 } else { 2 }
        });
        if filled == "0.00" {
            assert!(matches!(&events[..], [OrderEvent::Expired { .. }]));
        } else {
            assert!(matches!(
                &events[..],
                [
                    OrderEvent::Filled {
                        left_book: false,
                        ..
                    },
                    OrderEvent::Expired { .. }
                ]
            ));
        }
    }
}

#[test]
fn partial_fill_does_not_release_a_missing_create() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Perp, "KXXRPPERP"));
    let cfg = test_config(&server, KalshiCategory::Perp, "KXXRPPERP");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    {
        let mut st = server.state.lock().unwrap();
        st.lose_create_reply = true;
        st.fill_on_create = true;
    }
    let inst = "KALSHI.PERP.XRPUSDP";
    venue
        .submit(make_submit("p1", inst, Side::Buy, 0.7925, 4.0, false))
        .unwrap();
    let events = drain_until(&mut venue, |e| e.len() >= 2);
    assert!(matches!(
        &events[..],
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled {
                left_book: false,
                ..
            }
        ]
    ));
    // Wait for the retry before dropping the worker so shutdown cannot mask
    // a premature Expired event from reconciliation.
    let deadline = Instant::now() + Duration::from_secs(3);
    while server
        .state
        .lock()
        .unwrap()
        .paths
        .iter()
        .filter(|p| p.contains("/margin/orders?"))
        .count()
        < 3
    {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(venue);
    assert_eq!(
        server.state.lock().unwrap().orders["oid-1"].status,
        "canceled"
    );
}

#[test]
fn lost_amend_waits_for_the_child_or_recovers_its_fill_on_the_reused_id() {
    for executed in [true, false] {
        let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Perp, "KXXRPPERP"));
        let cfg = test_config(&server, KalshiCategory::Perp, "KXXRPPERP");
        let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
        let inst = "KALSHI.PERP.XRPUSDP";
        venue
            .submit(make_submit("parent", inst, Side::Buy, 0.7900, 1.0, false))
            .unwrap();
        drain_until(&mut venue, |e| !e.is_empty());
        {
            let mut st = server.state.lock().unwrap();
            st.lose_amend_reply = true;
            st.fill_on_amend = executed;
        }
        venue
            .replace(ReplaceOrderRequest {
                cancel: make_cancel("parent", inst, Side::Buy),
                submit: make_submit("child", inst, Side::Buy, 0.7925, 2.5, false),
            })
            .unwrap();
        let events = drain_until(&mut venue, |e| e.len() >= if executed { 3 } else { 2 });
        assert!(
            matches!(&events[..], [OrderEvent::CancelAccepted {internal_order_id:parent,..},
            OrderEvent::Accepted {internal_order_id:child,..}, ..]
            if parent.as_str()=="parent" && child.as_str()=="child")
        );
        if executed {
            assert!(
                matches!(&events[2], OrderEvent::Filled {internal_order_id, left_book:true,..}
                if internal_order_id.as_str()=="child")
            );
        }
        venue.check_health().unwrap();
        drop(venue);
        assert_eq!(
            server.state.lock().unwrap().orders["oid-1"].status,
            if executed { "executed" } else { "canceled" }
        );
    }
}

#[test]
fn delayed_parent_fill_reduces_the_quantity_seen_by_the_actor() {
    use monte_actors::OrderIntent;
    use monte_execution::{OrderManager, OrderRequest};
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, "KXTEST-26DEC"));
    let cfg = test_config(&server, KalshiCategory::Event, "KXTEST-26DEC");
    let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
    let mut manager = OrderManager::new("Strategy:test");
    let actor = monte_core::ActorId::from("Quoter:q");
    let instrument = InstrumentId::from("KALSHI.KXTEST-26DEC");
    let OrderRequest::Submit(submit) = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 0.55,
                quantity: 10.0,
                post_only: true,
            }],
            100,
        )
        .unwrap()
        .remove(0)
    else {
        panic!()
    };
    let parent_id = submit.internal_order_id.clone();
    venue.submit(submit).unwrap();
    for ev in drain_until(&mut venue, |e| !e.is_empty()) {
        manager.apply_order_event(ev).unwrap();
    }
    let client_id = {
        let mut st = server.state.lock().unwrap();
        st.amend_remaining = Some("4.00".into());
        st.orders["oid-1"].client_order_id.clone()
    };
    let OrderRequest::Replace(replace) = manager
        .apply_intents(
            [OrderIntent::ModifyLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 0.56,
                quantity: 6.0,
            }],
            1797000001000000001,
        )
        .unwrap()
        .remove(0)
    else {
        panic!()
    };
    let child_id = replace.submit.internal_order_id.clone();
    venue.replace(replace).unwrap();
    for ev in drain_until(&mut venue, |e| e.len() >= 2) {
        manager.apply_order_event(ev).unwrap();
    }
    server.send_ws_json(
        json!({"type":"fill","msg":{"trade_id":"t1","order_id":"oid-1","client_order_id":client_id,
        "book_side":"bid","yes_price_dollars":"0.5500","count_fp":"2.00","fee_cost":"0.02"}}),
    );
    let fill = drain_until(&mut venue, |e| !e.is_empty()).remove(0);
    manager.apply_order_event(fill.clone()).unwrap();
    assert!(manager.apply_order_event(fill).unwrap().is_none());
    let resting = manager.resting_orders_for(&actor, &instrument);
    assert_eq!(resting.len(), 1);
    assert_eq!(resting[0].remaining_quantity, 4.0);
    assert_eq!(manager.live_order(&parent_id).unwrap().fee_quote, 0.02);
    assert_eq!(manager.live_order(&child_id).unwrap().filled_quantity, 0.0);
}

#[test]
fn reconnect_recovers_a_missed_fill_when_rest_reads_lag_together() {
    // Fills can lag alone, with positions, or with both positions and orders.
    for (lag_position, lag_listing) in [(false, false), (true, false), (true, true)] {
        let ticker = "KXTEST-26DEC";
        let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, ticker));
        let cfg = test_config(&server, KalshiCategory::Event, ticker);
        let (mut venue, _) = connect_kalshi_live_venue(cfg).unwrap();
        venue
            .submit(make_submit(
                "o1",
                "KALSHI.KXTEST-26DEC",
                Side::Buy,
                0.55,
                1.0,
                true,
            ))
            .unwrap();
        drain_until(&mut venue, |events| {
            events
                .iter()
                .any(|e| matches!(e, OrderEvent::Accepted { .. }))
        });

        {
            let mut st = server.state.lock().unwrap();
            if !lag_position {
                st.position = 1.0;
            }
            if !lag_listing {
                st.orders.get_mut("oid-1").unwrap().status = "executed".into();
            }
            st.delayed_fill = Some((
                Instant::now() + Duration::from_millis(350),
                json!({
                    "trade_id":"missed", "order_id":"oid-1", "ticker":ticker,
                    "book_side":"bid", "yes_price_dollars":"0.5500", "count_fp":"1.00",
                    "fee_cost":"0.00", "ts_ms":super::rest::now_unix_ms()
                }),
            ));
        }
        server.drop_ws();
        let events = drain_until(&mut venue, |events| !events.is_empty());
        assert!(
            matches!(&events[..], [OrderEvent::Filled { fill_id, left_book: true, .. }] if fill_id == "missed"),
            "lag_position={lag_position}, lag_listing={lag_listing}, events={events:?}"
        );
        venue.check_health().unwrap();
    }
}

/// An IOC as `OrderManager` builds a strategy's: both fields say so.
#[test]
fn a_strategy_ioc_is_sent_and_expires_unfilled() {
    let server = FakeKalshiServer::start(FakeState::new(KalshiCategory::Event, "KXTEST-26DEC"));
    let config = test_config(&server, KalshiCategory::Event, "KXTEST-26DEC");
    let (mut venue, _) = connect_kalshi_live_venue(config).expect("connect");
    venue
        .submit(SubmitOrderRequest {
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            ..make_submit("ioc", "KALSHI.KXTEST-26DEC", Side::Buy, 0.55, 10.0, false)
        })
        .unwrap();
    let events = drain_until(&mut venue, |events| events.len() == 2);
    assert!(
        matches!(
            events[..],
            [OrderEvent::Accepted { .. }, OrderEvent::Expired { .. }]
        ),
        "{events:?}"
    );
}

#[test]
fn generated_native_recovery_history() {
    for (category, contract_size) in [(KalshiCategory::Event, 1.0), (KalshiCategory::Perp, 0.0001)]
    {
        let rules = super::units::KalshiMarketRules {
            category,
            ticker: "KXTEST".into(),
            contract_size,
            min_tick_ticks: 100,
            price_bands: vec![],
            min_qty_lots: 100,
            qty_step_lots: 100,
            fractional_trading_enabled: false,
            exchange_index: None,
            market_version: None,
        };
        let mut tracker = super::orders::KalshiOrderTracker::new(rules, "test".into(), 0);
        let instrument = "KALSHI.KXTEST";
        let parent = make_submit(
            "parent",
            instrument,
            Side::Buy,
            0.50 / contract_size,
            3.0 * contract_size,
            true,
        );
        tracker.prepare_submit(&parent).unwrap();
        tracker.exposure().unwrap().replay(contract_size);
    }
}

#[test]
fn unsized_removal_waits_for_reported_fills_before_draining() {
    let (mut tracker, _) = accepted_parent(10.0);
    for row in [
        r#"{"order_id":"resting","status":"resting","fill_count":"4.00"}"#,
        r#"{"order_id":"resting","status":"canceled"}"#,
    ] {
        assert!(
            tracker
                .on_ws_user_order(&serde_json::from_str(row).unwrap(), 2)
                .unwrap()
                .is_empty()
        );
    }
    let trade = r#"{"trade_id":"late","order_id":"resting","book_side":"bid","yes_price_dollars":"0.5000","count":"4.00"}"#;
    let events = tracker
        .on_ws_fill(&serde_json::from_str(trade).unwrap(), 4)
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(events[0].event, OrderEvent::Filled { .. }));
    assert!(matches!(events[1].event, OrderEvent::Expired { .. }));
    assert!(!tracker.has_open_orders());
    let (mut output, _) = crate::worker::WorkerOutput::capture_events();
    let mut recovery = crate::recovery::native::Recovery::new(
        "kalshi",
        tokio::time::Instant::now() + Duration::from_secs(10),
        false,
    )
    .unwrap();
    recovery.watch(&mut output, tracker.exposure().unwrap());
    assert!(
        recovery
            .balance(
                tracker.recovery_book(&[]).unwrap(),
                "contracts",
                Ok(4.),
                4.,
                0.,
                false
            )
            .unwrap()
    );
    output.emit_all(tracker.reconcile_open_orders(&[], 5).unwrap());
    recovery.drained().unwrap();
}
