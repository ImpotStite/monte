//! End-to-end tests for Kraken Spot order entry against a fake HTTP + WS v2
//! Kraken server.

use super::live::{KrakenLiveConfig, RecoveryLimits, spawn_live_venue_with};
use super::signing::KrakenCredentials;
use futures_util::{SinkExt, StreamExt};
use monte_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId,
};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    SubmitOrderRequest, TimedOrderEvent,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const TEST_API_KEY: &str = "test-kraken-api-key";
const TEST_API_SECRET: &str =
    "kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg==";

#[derive(Default)]
struct FakeState {
    pair_status: String,
    open_orders: BTreeMap<String, Value>,
    queried_orders: BTreeMap<String, Value>,
    trades: BTreeMap<String, Value>,
    base_balance: String,
    quote_balance: String,
    cancelled_txids: Vec<String>,
    late_placement: Option<Value>,
    fail_next_token: bool,
    hold_last_cancel_reply: bool,
    hold_client_cancel_reply: bool,
    margin_unavailable: bool,
    omit_collateral: bool,
    ws_tokens_issued: usize,
    ws_received: Vec<Value>,
    /// Scripted WS actions triggered when a message arrives or proactively.
    ws_outbound: VecDeque<WsDirective>,
    /// Verified API-Sign headers on every private REST request.
    verified_rest_signatures: usize,
    /// Recorded request bodies for `/0/private/TradesHistory`.
    trades_history_bodies: Vec<Value>,
    /// When true, `/0/private/TradesHistory` always returns a non-empty `cursor.next`.
    trades_history_always_more: bool,
}

enum WsDirective {
    Send(Value),
    Close,
}

struct FakeKraken {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeState>>,
    ws_push: mpsc::UnboundedSender<WsDirective>,
}

impl FakeKraken {
    fn start() -> Self {
        let state = Arc::new(Mutex::new(FakeState {
            pair_status: "online".to_owned(),
            base_balance: "1.0".to_owned(),
            quote_balance: "100000.0".to_owned(),
            ..FakeState::default()
        }));
        let (ws_push, ws_push_rx) = mpsc::unbounded_channel();
        let ws_push_rx = Arc::new(tokio::sync::Mutex::new(ws_push_rx));
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel(1);

        let bg_state = Arc::clone(&state);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let http_addr = http_listener.local_addr().unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                let _ = addr_tx.send((format!("http://{http_addr}"), format!("ws://{ws_addr}")));

                let http_state = Arc::clone(&bg_state);
                let http_task = tokio::spawn(async move {
                    loop {
                        let Ok((mut stream, _)) = http_listener.accept().await else {
                            break;
                        };
                        let state = Arc::clone(&http_state);
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 65536];
                            let Ok(n) = stream.read(&mut buf).await else {
                                return;
                            };
                            if n == 0 {
                                return;
                            }
                            let req = String::from_utf8_lossy(&buf[..n]);
                            let (status, body) = handle_http(&req, &state);
                            let resp = format!(
                                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                        });
                    }
                });

                let ws_state = Arc::clone(&bg_state);
                let ws_rx = Arc::clone(&ws_push_rx);
                let ws_task = tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = ws_listener.accept().await else {
                            break;
                        };
                        let state = Arc::clone(&ws_state);
                        let rx = Arc::clone(&ws_rx);
                        tokio::spawn(async move {
                            let Ok(mut ws) = accept_async(stream).await else {
                                return;
                            };
                            loop {
                                let mut rx_guard = rx.lock().await;
                                tokio::select! {
                                    directive = rx_guard.recv() => {
                                        drop(rx_guard);
                                        match directive {
                                            Some(WsDirective::Send(val)) => {
                                                if ws.send(Message::Text(val.to_string().into())).await.is_err() {
                                                    break;
                                                }
                                            }
                                            Some(WsDirective::Close) | None => {
                                                let _ = ws.close(None).await;
                                                break;
                                            }
                                        }
                                    }
                                    msg = ws.next() => {
                                        drop(rx_guard);
                                        let Some(Ok(Message::Text(text))) = msg else {
                                            break;
                                        };
                                        let val: Value = serde_json::from_str(&text).unwrap();
                                        let reply = handle_ws_inbound(&val, &state);
                                        for d in reply {
                                            match d {
                                                WsDirective::Send(v) => {
                                                    if ws.send(Message::Text(v.to_string().into())).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                WsDirective::Close => {
                                                    let _ = ws.close(None).await;
                                                    return;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        });
                    }
                });

                let _ = tokio::join!(http_task, ws_task);
            });
        });

        let (rest_url, ws_url) = addr_rx.recv().unwrap();
        Self {
            rest_url,
            ws_url,
            state,
            ws_push,
        }
    }

    fn config(&self) -> KrakenLiveConfig {
        KrakenLiveConfig {
            instrument: InstrumentId::from("KRAKEN.BTCUSD"),
            pair: "BTC/USD".to_owned(),
            tick_size: 0.1,
            rest_url: self.rest_url.clone(),
            websocket_url: self.ws_url.clone(),
            api_key: TEST_API_KEY.to_owned(),
            api_secret_b64: TEST_API_SECRET.to_owned(),
        }
    }

    fn connect(&self) -> Result<crate::WorkerVenue, monte_execution::ExecutionError> {
        let creds = KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap();
        let limits = RecoveryLimits {
            reconnect: Duration::from_secs(5),
            settle: Duration::from_millis(300),
            poll: Duration::from_millis(50),
        };
        spawn_live_venue_with(self.config(), creds, limits).map(|(v, _)| v)
    }

    fn push_ws(&self, val: Value) {
        let _ = self.ws_push.send(WsDirective::Send(val));
    }

    fn close_ws(&self) {
        let _ = self.ws_push.send(WsDirective::Close);
    }
}

fn handle_http(req: &str, state: &Arc<Mutex<FakeState>>) -> (&'static str, String) {
    let first_line = req.lines().next().unwrap_or("");
    let path_and_query = first_line.split_whitespace().nth(1).unwrap_or("/");
    let path = path_and_query.split('?').next().unwrap_or("/");
    let body = req.split("\r\n\r\n").nth(1).unwrap_or("");

    if path.starts_with("/0/private/") {
        let mut api_key = None;
        let mut api_sign = None;
        for line in req.lines().skip(1) {
            if line.is_empty() {
                break;
            }
            if let Some((k, v)) = line.split_once(':') {
                if k.eq_ignore_ascii_case("API-Key") {
                    api_key = Some(v.trim());
                } else if k.eq_ignore_ascii_case("API-Sign") {
                    api_sign = Some(v.trim());
                }
            }
        }
        let parsed: Value = serde_json::from_str(body).unwrap_or_default();
        let nonce = parsed["nonce"].as_u64().unwrap_or(0);
        let creds = KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap();
        let expected_sig = creds.sign(path, nonce, body);
        if path == "/0/private/GetApiKeyInfo" {
            assert!(matches!(api_key, Some(TEST_API_KEY | "second-key")));
        } else {
            assert_eq!(api_key, Some(TEST_API_KEY), "wrong API-Key header");
        }
        assert_eq!(
            api_sign,
            Some(expected_sig.as_str()),
            "wrong API-Sign header"
        );
        state.lock().unwrap().verified_rest_signatures += 1;
    }

    let mut st = state.lock().unwrap();
    match path {
        "/instruments" => ("200 OK",json!({"instruments":[{"symbol":"PF_XBTUSD","type":"flexible_futures","tickSize":1,"contractSize":1,"tradeable":true,"suspended":false,"isExpired":false,"base":"BTC","quote":"USD","contractValueTradePrecision":4}]}).to_string()),
        "/0/public/AssetPairs" => (
            "200 OK",
            json!({
                "error": [],
                "result": {
                    "BTC/USD": {
                        "altname": "XBTUSD",
                        "wsname": "XBT/USD",
                        "lot": "unit",
                        "lot_multiplier": 1,
                        "pair_decimals": 1,
                        "lot_decimals": 8,
                        "ordermin": "0.0001",
                        "costmin": "1.0",
                        "tick_size": "0.1",
                        "status": st.pair_status,
                    }
                }
            })
            .to_string(),
        ),
        "/0/private/GetApiKeyInfo" => (
            "200 OK",
            json!({"error":[], "result":{"iban":"same-account"}}).to_string(),
        ),
        "/0/private/GetWebSocketsToken" => {
            if std::mem::take(&mut st.fail_next_token) {
                return ("503 Service Unavailable", "{}".into());
            }
            st.ws_tokens_issued += 1;
            let n = st.ws_tokens_issued;
            (
                "200 OK",
                json!({
                    "error": [],
                    "result": { "token": format!("tok-{n}"), "expires": 900 }
                })
                .to_string(),
            )
        }
        "/0/private/OpenOrders" => (
            "200 OK",
            json!({
                "error": [],
                "result": { "open": st.open_orders }
            })
            .to_string(),
        ),
        // Not filtered, so a lookup has to check the client ID itself.
        "/0/private/ClosedOrders" => (
            "200 OK",
            json!({"error": [], "result": {"closed": st.queried_orders}}).to_string(),
        ),
        "/0/private/CancelOrder" => {
            let parsed: Value = serde_json::from_str(body).unwrap_or_default();
            if let Some(txid) = parsed["txid"].as_str() {
                st.cancelled_txids.push(txid.to_owned());
                st.open_orders.remove(txid);
            } else if let Some(cid) = parsed["cl_ord_id"].as_str() {
                let to_remove: Vec<String> = st
                    .open_orders
                    .iter()
                    .filter(|(_, v)| v["cl_ord_id"].as_str() == Some(cid))
                    .map(|(k, _)| k.clone())
                    .collect();
                for txid in to_remove {
                    st.cancelled_txids.push(txid.clone());
                    st.open_orders.remove(&txid);
                }
            }
            ("200 OK", json!({"error": [], "result": {"count": 1}}).to_string())
        }
        "/0/private/QueryOrders" => {
            let parsed: Value = serde_json::from_str(body).unwrap_or_default();
            let mut result = serde_json::Map::new();
            if let Some(txids) = parsed["txid"].as_str() {
                for txid in txids.split(',') {
                    if let Some(info) = st.queried_orders.get(txid) {
                        result.insert(txid.to_owned(), info.clone());
                    }
                }
            } else {
                // Kraken needs a txid here; a client ID only filters.
                return (
                    "200 OK",
                    json!({"error": ["EGeneral:Invalid arguments"]}).to_string(),
                );
            }
            ("200 OK", json!({"error": [], "result": result}).to_string())
        }
        "/0/private/TradesHistory" => {
            if let Ok(parsed) = serde_json::from_str::<Value>(body) {
                st.trades_history_bodies.push(parsed);
            }
            let mut result = json!({
                "trades": st.trades,
                "count": st.trades.len(),
            });
            if st.trades_history_always_more {
                result["cursor"] = json!({ "next": "cursor-next-page" });
            }
            (
                "200 OK",
                json!({ "error": [], "result": result }).to_string(),
            )
        }
        "/0/private/Balance" => (
            "200 OK",
            json!({
                "error": [],
                "result": {
                    "BTC": st.base_balance,
                    "USD": st.quote_balance,
                }
            })
            .to_string(),
        ),
        _ => ("404 Not Found", json!({"error": ["Unknown endpoint"]}).to_string()),
    }
}

fn handle_ws_inbound(val: &Value, state: &Arc<Mutex<FakeState>>) -> Vec<WsDirective> {
    let mut st = state.lock().unwrap();
    st.ws_received.push(val.clone());
    match val["method"].as_str() {
        Some("subscribe") if val["params"]["asset_class"] == "derivatives" => {
            let channel = &val["params"]["channel"];
            if channel == "margin" && st.margin_unavailable {
                return vec![WsDirective::Send(json!({
                    "channel":"margin", "error":"margin_unavailable"
                }))];
            }
            if channel == "margin" {
                return vec![WsDirective::Send(json!({
                    "channel":channel, "type":"multi_collateral",
                    "data": if st.omit_collateral { json!({}) } else { json!({"collateral_value":"20388.4271"}) }
                }))];
            }
            let data = if channel == "executions" {
                assert!(val["params"].get("order_status").is_none());
                assert_eq!(val["params"]["snap_trades"], false);
                json!(st.open_orders.values().collect::<Vec<_>>())
            } else {
                assert_eq!(channel, "positions");
                json!({"futures":[{"tradeable":"PF_XBTUSD","size":"-0.2"}]})
            };
            vec![WsDirective::Send(
                json!({"channel":channel,"type":"snapshot","sequence":1,"data":data}),
            )]
        }
        Some("cancel_order")
            if val["params"]["asset_class"] == "derivatives"
                && val["params"]["cl_ord_id"].is_array() =>
        {
            if st.hold_client_cancel_reply {
                return vec![];
            }
            // The client-ID cancel raced a placement invisible to the first
            // cleanup snapshot. It starts resting just after this refusal.
            if let Some(order) = st.late_placement.take() {
                st.open_orders
                    .insert(order["order_id"].as_str().unwrap().into(), order);
            }
            val["params"]["cl_ord_id"].as_array().unwrap().iter().map(|_| {
                WsDirective::Send(json!({
                    "method":"cancel_order","req_id":val["req_id"],"success":false,"error":"Other:ORDER_FOR_CANCELLATION_NOT_FOUND"
                }))
            }).collect()
        }
        Some("cancel_order") if val["params"]["order_id"].is_array() => {
            for oid in val["params"]["order_id"].as_array().unwrap() {
                st.open_orders.remove(oid.as_str().unwrap());
                st.cancelled_txids.push(oid.as_str().unwrap().into());
            }
            let mut replies: Vec<_> = val["params"]["order_id"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| {
                    WsDirective::Send(json!({
                        "method":"cancel_order", "req_id":val["req_id"], "success":true,
                        "result":{"order_id":id}
                    }))
                })
                .collect();
            if std::mem::take(&mut st.hold_last_cancel_reply) {
                replies.pop();
                replies.push(WsDirective::Send(json!({
                    "method":"cancel_order", "req_id":0,"success":true
                })));
            }
            replies
        }
        Some("subscribe") => {
            vec![WsDirective::Send(json!({
                "method": "subscribe",
                "result": {
                    "channel": "executions",
                    "snap_orders": false,
                    "snap_trades": false,
                },
                "success": true,
                "req_id": val["req_id"],
                "time_in": "2026-12-06T12:00:00.000000Z",
                "time_out": "2026-12-06T12:00:00.001000Z",
            }))]
        }
        Some("ping") => {
            vec![WsDirective::Send(json!({
                "method": "pong",
                "req_id": val["req_id"],
            }))]
        }
        _ => {
            if let Some(next) = st.ws_outbound.pop_front() {
                vec![next]
            } else {
                Vec::new()
            }
        }
    }
}

fn submit_req(id: &str, side: Side, price: f64, qty: f64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from("KRAKEN.BTCUSD"),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: qty,
        post_only,
        reference_price: None,
    }
}

fn cancel_req(id: &str, venue_order_id: Option<&str>) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: venue_order_id.map(VenueOrderId::from),
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from("KRAKEN.BTCUSD"),
        side: Side::Buy,
    }
}

fn poll_events_until(venue: &mut crate::WorkerVenue, count: usize) -> Vec<TimedOrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut events = Vec::new();
    while events.len() < count && Instant::now() < deadline {
        events.extend(venue.poll_with_timing());
        if events.len() < count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    events
}

fn wait_for_ws_method(state: &Arc<Mutex<FakeState>>, method: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Some(found) = state
            .lock()
            .unwrap()
            .ws_received
            .iter()
            .find(|v| v["method"].as_str() == Some(method))
            .cloned()
        {
            return found;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("timed out waiting for WS method {method}");
}

#[test]
fn startup_cancels_resting_orders_and_refuses_other_pairs() {
    let fake = FakeKraken::start();
    fake.state.lock().unwrap().open_orders.insert(
        "O-RESTING-1".to_owned(),
        json!({"descr": {"pair": "XBTUSD"}, "cl_ord_id": "abc"}),
    );
    let venue = fake.connect().unwrap();
    assert_eq!(
        fake.state.lock().unwrap().cancelled_txids,
        vec!["O-RESTING-1"]
    );
    assert!(fake.state.lock().unwrap().verified_rest_signatures >= 4);
    drop(venue);

    // An order resting on another pair stops startup, after cancelling our own pair's resting orders.
    let fake2 = FakeKraken::start();
    {
        let mut st = fake2.state.lock().unwrap();
        st.open_orders.insert(
            "O-OWN-1".to_owned(),
            json!({"descr": {"pair": "XBTUSD"}, "cl_ord_id": "own-1"}),
        );
        st.open_orders
            .insert("O-OTHER-1".to_owned(), json!({"descr": {"pair": "ETHUSD"}}));
    }
    let err = fake2.connect().err().unwrap().to_string();
    assert!(err.contains("another pair"), "{err}");
    {
        let st = fake2.state.lock().unwrap();
        assert_eq!(st.cancelled_txids, vec!["O-OWN-1"]);
        assert!(!st.open_orders.contains_key("O-OWN-1"));
        assert!(st.open_orders.contains_key("O-OTHER-1"));
    }

    // Offline pair stops startup.
    let fake3 = FakeKraken::start();
    fake3.state.lock().unwrap().pair_status = "cancel_only".to_owned();
    let err = fake3.connect().err().unwrap().to_string();
    assert!(err.contains("not online"), "{err}");
}

#[test]
fn submit_fill_with_quote_fee_and_cancel_flow() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("ord-1", Side::Buy, 65_000.5, 0.01, true))
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    assert_eq!(sent["params"]["symbol"], "BTC/USD");
    assert_eq!(sent["params"]["side"], "buy");
    assert_eq!(sent["params"]["post_only"], true);
    assert_eq!(sent["params"]["fee_preference"], "quote");
    let cl_ord_id = sent["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    assert_eq!(cl_ord_id.len(), 32);
    let req_id = sent["req_id"].as_u64().unwrap();

    // Send add_order reply.
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req_id,
        "success": true,
        "result": { "order_id": "O-KRK-1", "cl_ord_id": cl_ord_id },
        "time_in": "2026-12-06T12:00:01.000000Z",
        "time_out": "2026-12-06T12:00:01.001000Z",
    }));
    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Accepted { venue_order_id, .. } if venue_order_id.as_str() == "O-KRK-1"
    ));
    assert!(events[0].timing.venue_ts.is_some());

    // Partial fill on executions channel.
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "trade",
            "exec_id": "T-EXEC-1",
            "order_id": "O-KRK-1",
            "cl_ord_id": cl_ord_id,
            "symbol": "BTC/USD",
            "side": "buy",
            "last_qty": 0.004,
            "last_price": 65_000.5,
            "liquidity_ind": "m",
            "fees": [{"asset": "USD", "qty": 0.26}],
            "timestamp": "2026-12-06T12:00:02.000000Z",
        }]
    }));
    let events = poll_events_until(&mut venue, 1);
    match &events[0].event {
        OrderEvent::Filled {
            price,
            quantity,
            fee_quote,
            liquidity,
            ..
        } => {
            assert_eq!(*price, 65_000.5);
            assert!((quantity - 0.004).abs() < 1e-12);
            assert!((fee_quote - 0.26).abs() < 1e-12);
            assert_eq!(*liquidity, FillLiquidity::Passive);
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // Cancel remaining.
    venue.cancel(cancel_req("ord-1", Some("O-KRK-1"))).unwrap();
    let cancel_msg = wait_for_ws_method(&fake.state, "cancel_order");
    assert_eq!(cancel_msg["params"]["cl_ord_id"], json!([cl_ord_id]));
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "canceled",
            "order_id": "O-KRK-1",
            "cl_ord_id": cl_ord_id,
            "cum_qty": 0.004,
            "reason": "User requested",
            "timestamp": "2026-12-06T12:00:03.000000Z",
        }]
    }));
    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::CancelAccepted { .. }
    ));
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    // 1. Locally rejected (off-tick price).
    venue
        .submit(submit_req("bad-tick", Side::Buy, 65_000.05, 0.01, false))
        .unwrap();
    // 2. Locally rejected (below ordermin).
    venue
        .submit(submit_req("too-small", Side::Buy, 65_000.0, 0.00001, false))
        .unwrap();
    // 3. Cancel of unknown order (refused locally).
    venue.cancel(cancel_req("missing", None)).unwrap();
    // 4. Valid order sent over WS.
    venue
        .submit(submit_req("good-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();

    let events = poll_events_until(&mut venue, 3);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    assert!(matches!(
        &events[1].event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidSize(_),
            ..
        }
    ));
    assert!(matches!(
        &events[2].event,
        OrderEvent::CancelRejected {
            reason: RejectReason::OrderNotLive(_),
            ..
        }
    ));

    let _ = wait_for_ws_method(&fake.state, "add_order");
    crate::worker::assert_timings_unordered(
        &mut venue,
        [
            ("bad-tick", false),
            ("too-small", false),
            ("missing", false),
            ("good-1", true),
        ],
    );
}

#[test]
fn reconnect_recovery_settles_missed_fill_and_confirms_balance() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("rec-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    let cl_ord_id = sent["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req_id = sent["req_id"].as_u64().unwrap();

    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req_id,
        "success": true,
        "result": { "order_id": "O-REC-1", "cl_ord_id": cl_ord_id },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    // Prepare REST state for recovery: order filled 0.01 BTC while disconnected,
    // and base balance moved from 1.0 to 1.01.
    {
        let mut st = fake.state.lock().unwrap();
        st.queried_orders.insert(
            "O-REC-1".to_owned(),
            json!({
                "status": "closed",
                "vol_exec": "0.01000000",
                "cl_ord_id": cl_ord_id,
            }),
        );
        st.trades.insert(
            "T-REC-1".to_owned(),
            json!({
                "ordertxid": "O-REC-1",
                "type": "buy",
                "price": "65000.0",
                "vol": "0.01000000",
                "fee": "0.65",
                "maker": true,
                "time": 1765022405.0,
            }),
        );
        st.base_balance = "1.01".to_owned();
    }

    // Drop the websocket to trigger recovery.
    fake.close_ws();

    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Filled { quantity, fee_quote, .. }
            if (*quantity - 0.01).abs() < 1e-12 && (*fee_quote - 0.65).abs() < 1e-12
    ));
    // Reconnect fetched a second WS token and venue stayed healthy.
    assert!(fake.state.lock().unwrap().ws_tokens_issued >= 2);
    assert!(venue.check_health().is_ok());
}

#[test]
fn a_placement_lost_before_its_reply_settles_by_client_id() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();
    venue
        .submit(submit_req("lost-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    let cl_ord_id = sent["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    // The reply never arrives, but Kraken accepted and filled the order.
    {
        let mut st = fake.state.lock().unwrap();
        st.queried_orders.insert(
            "O-LOST-1".to_owned(),
            json!({"status": "closed", "vol_exec": "0.01000000", "cl_ord_id": cl_ord_id}),
        );
        st.queried_orders.insert(
            "O-ANOTHER".to_owned(),
            json!({"status": "canceled", "vol_exec": "0.0", "cl_ord_id": "another"}),
        );
        st.trades.insert(
            "T-LOST-1".to_owned(),
            json!({"ordertxid": "O-LOST-1", "type": "buy", "price": "65000.0",
                "vol": "0.01000000", "fee": "0.65", "maker": true, "time": 1765022405.0}),
        );
        st.base_balance = "1.01".to_owned();
    }
    fake.close_ws();

    let events = poll_events_until(&mut venue, 2);
    assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        &events[1].event,
        OrderEvent::Filled { quantity, .. } if (*quantity - 0.01).abs() < 1e-12
    ));

    // Orders are refused until recovery has finished.
    let deadline = Instant::now() + Duration::from_secs(5);
    let resumed = (0..).take_while(|_| Instant::now() < deadline).any(|n| {
        venue.check_health().expect("recovery should succeed");
        venue
            .submit(submit_req(
                &format!("after-{n}"),
                Side::Buy,
                65_000.0,
                0.01,
                false,
            ))
            .unwrap();
        std::thread::sleep(Duration::from_millis(10));
        let _ = venue.poll_with_timing();
        let st = fake.state.lock().unwrap();
        st.ws_received
            .iter()
            .filter(|m| m["method"] == "add_order")
            .count()
            > 1
    });
    assert!(resumed, "recovery should finish");
}

#[test]
fn unexplained_fill_is_fatal_and_sweeps_open_orders() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    fake.state
        .lock()
        .unwrap()
        .open_orders
        .insert("O-SWEEP-1".to_owned(), json!({"descr": {"pair": "XBTUSD"}}));
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "trade",
            "exec_id": "T-ROGUE-1",
            "order_id": "O-ROGUE-999",
            "symbol": "BTC/USD",
            "side": "sell",
            "last_qty": 0.5,
            "last_price": 65_000.0,
            "timestamp": "2026-12-06T12:00:05.000000Z",
        }]
    }));

    let deadline = Instant::now() + Duration::from_secs(3);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        let _ = venue.poll_with_timing();
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.check_health().is_err());

    let deadline = Instant::now() + Duration::from_secs(2);
    while !fake
        .state
        .lock()
        .unwrap()
        .cancelled_txids
        .contains(&"O-SWEEP-1".to_owned())
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        fake.state
            .lock()
            .unwrap()
            .cancelled_txids
            .contains(&"O-SWEEP-1".to_owned())
    );
}

#[test]
fn full_fill_removes_order_and_shutdown_cancels_remaining_open_orders() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    // Order 1: fills completely on a single `trade` event with `order_status: "filled"`.
    venue
        .submit(submit_req("fill-done", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let sent1 = wait_for_ws_method(&fake.state, "add_order");
    let cloid1 = sent1["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req1 = sent1["req_id"].as_u64().unwrap();
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req1,
        "success": true,
        "result": { "order_id": "O-FILL-1", "cl_ord_id": cloid1 },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "trade",
            "exec_id": "T-FULL-1",
            "order_id": "O-FILL-1",
            "cl_ord_id": cloid1,
            "symbol": "BTC/USD",
            "side": "buy",
            "last_qty": 0.01,
            "last_price": 65_000.0,
            "order_status": "filled",
            "liquidity_ind": "m",
            "fees": [{"asset": "USD", "qty": 0.65}],
            "timestamp": "2026-12-06T12:00:02.000000Z",
        }]
    }));
    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Filled {
            left_book: true,
            ..
        }
    ));

    // Order 2 stays resting when the venue is dropped; another pair's order is
    // also in REST OpenOrders and must not block sweeping our pair's order.
    venue
        .submit(submit_req("open-at-drop", Side::Buy, 64_000.0, 0.01, false))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let sent2 = loop {
        let found = fake
            .state
            .lock()
            .unwrap()
            .ws_received
            .iter()
            .filter(|v| v["method"].as_str() == Some("add_order"))
            .nth(1)
            .cloned();
        if let Some(v) = found {
            break v;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for 2nd add_order"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let cloid2 = sent2["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req2 = sent2["req_id"].as_u64().unwrap();
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req2,
        "success": true,
        "result": { "order_id": "O-OPEN-2", "cl_ord_id": cloid2 },
        "time_in": "2026-12-06T12:00:03.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    {
        let mut st = fake.state.lock().unwrap();
        st.open_orders.insert(
            "O-OPEN-2".to_owned(),
            json!({"descr": {"pair": "XBTUSD"}, "cl_ord_id": cloid2}),
        );
        st.open_orders.insert(
            "O-OTHER-PAIR".to_owned(),
            json!({"descr": {"pair": "ETHUSD"}}),
        );
    }

    drop(venue);

    // Shutdown sent WS cancel only for cloid2 (not the already-filled cloid1),
    // and REST sweep cancelled O-OPEN-2 without aborting on O-OTHER-PAIR.
    let st = fake.state.lock().unwrap();
    let cancel_msg = st
        .ws_received
        .iter()
        .find(|v| v["method"].as_str() == Some("cancel_order"))
        .expect("shutdown should send WS cancel_order");
    assert_eq!(cancel_msg["params"]["cl_ord_id"], json!([cloid2]));
    assert!(st.cancelled_txids.contains(&"O-OPEN-2".to_owned()));
    assert!(!st.cancelled_txids.contains(&"O-OTHER-PAIR".to_owned()));
}

#[test]
fn early_cancel_retries_when_ack_arrives_before_unknown_order_reply() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("race-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let add_msg = wait_for_ws_method(&fake.state, "add_order");
    let cloid = add_msg["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let add_req = add_msg["req_id"].as_u64().unwrap();

    // Send cancel before add_order ack arrives.
    venue.cancel(cancel_req("race-1", None)).unwrap();
    let cancel_msg = wait_for_ws_method(&fake.state, "cancel_order");
    let cancel_req_id = cancel_msg["req_id"].as_u64().unwrap();

    // add_order ack arrives FIRST, then the early cancel's Unknown order reply.
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": add_req,
        "success": true,
        "result": { "order_id": "O-RACE-1", "cl_ord_id": cloid },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    fake.push_ws(json!({
        "method": "cancel_order",
        "req_id": cancel_req_id,
        "success": false,
        "error": "EOrder:Unknown order",
        "time_in": "2026-12-06T12:00:01.100000Z",
    }));

    // Adapter should automatically send a second cancel_order without emitting CancelRejected.
    let deadline = Instant::now() + Duration::from_secs(3);
    while fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("cancel_order"))
        .count()
        < 2
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        fake.state
            .lock()
            .unwrap()
            .ws_received
            .iter()
            .filter(|v| v["method"].as_str() == Some("cancel_order"))
            .count(),
        2
    );
    assert!(venue.poll_with_timing().is_empty());
}

#[test]
fn recovery_unrequested_cancel_emits_expired_and_balance_mismatch_is_fatal() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("unreq-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    let cloid = sent["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req_id = sent["req_id"].as_u64().unwrap();
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req_id,
        "success": true,
        "result": { "order_id": "O-UNREQ-1", "cl_ord_id": cloid },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    // Strategy never cancelled `unreq-1`; recovery cancels it on Kraken (status: canceled)
    // and we simulate an unexplained balance drift (1.0 -> 2.0) to verify fatal detection.
    {
        let mut st = fake.state.lock().unwrap();
        st.queried_orders.insert(
            "O-UNREQ-1".to_owned(),
            json!({
                "status": "canceled",
                "vol_exec": "0.0",
                "cl_ord_id": cloid,
                "closetm": 1733486405.5,
            }),
        );
        st.base_balance = "2.0".to_owned();
    }

    fake.close_ws();

    // Unrequested cancel must emit Expired (never CancelAccepted on a Resting order)
    // and preserve Kraken's REST `closetm` in `venue_ts`.
    let events = poll_events_until(&mut venue, 1);
    assert!(
        matches!(&events[0].event, OrderEvent::Expired { .. }),
        "expected Expired, got {:?}",
        events[0].event
    );
    assert_eq!(events[0].timing.venue_ts, Some(1_733_486_405_500_000_000));

    // Balance mismatch past settle deadline must latch fatal. The deadline can
    // also interrupt the last read. The one order has settled, so only the
    // account can be what is left unresolved.
    let deadline = Instant::now() + Duration::from_secs(5);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        let _ = venue.poll_with_timing();
        std::thread::sleep(Duration::from_millis(20));
    }
    let err = venue.check_health().unwrap_err().to_string();
    assert!(
        err.contains("position") || err.contains("recovery deadline exceeded"),
        "{err}"
    );
}

#[test]
fn simultaneous_cancels_do_not_cross_contaminate_on_unknown_order() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("sim-a", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    venue
        .submit(submit_req("sim-b", Side::Sell, 66_000.0, 0.01, false))
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("add_order"))
        .count()
        < 2
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let adds: Vec<Value> = fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("add_order"))
        .cloned()
        .collect();
    assert_eq!(adds.len(), 2);
    let cloid_a = adds[0]["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let cloid_b = adds[1]["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let add_req_a = adds[0]["req_id"].as_u64().unwrap();
    let add_req_b = adds[1]["req_id"].as_u64().unwrap();

    fake.push_ws(json!({
        "method": "add_order",
        "req_id": add_req_a,
        "success": true,
        "result": { "order_id": "O-SIM-A", "cl_ord_id": cloid_a },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": add_req_b,
        "success": true,
        "result": { "order_id": "O-SIM-B", "cl_ord_id": cloid_b },
        "time_in": "2026-12-06T12:00:01.001000Z",
    }));
    let _ = poll_events_until(&mut venue, 2);

    // Queue cancels for both orders in the same cycle.
    venue.cancel(cancel_req("sim-a", None)).unwrap();
    venue.cancel(cancel_req("sim-b", None)).unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("cancel_order"))
        .count()
        < 2
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let cancels: Vec<Value> = fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("cancel_order"))
        .cloned()
        .collect();
    assert_eq!(cancels.len(), 2);
    assert_eq!(cancels[0]["params"]["cl_ord_id"], json!([cloid_a]));
    assert_eq!(cancels[1]["params"]["cl_ord_id"], json!([cloid_b]));
    let cancel_req_a = cancels[0]["req_id"].as_u64().unwrap();
    let cancel_req_b = cancels[1]["req_id"].as_u64().unwrap();
    assert_ne!(cancel_req_a, cancel_req_b);

    // Order A fails with an ID-less Unknown order reply; order B succeeds and cancels.
    fake.push_ws(json!({
        "method": "cancel_order",
        "req_id": cancel_req_a,
        "success": false,
        "error": "EOrder:Unknown order",
        "time_in": "2026-12-06T12:00:02.000000Z",
    }));
    fake.push_ws(json!({
        "method": "cancel_order",
        "req_id": cancel_req_b,
        "success": true,
        "result": { "order_id": "O-SIM-B" },
        "time_in": "2026-12-06T12:00:02.001000Z",
    }));
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "canceled",
            "order_id": "O-SIM-B",
            "cl_ord_id": cloid_b,
            "symbol": "BTC/USD",
            "cum_qty": 0.0,
            "timestamp": "2026-12-06T12:00:02.002000Z",
        }]
    }));

    let events = poll_events_until(&mut venue, 2);
    assert!(matches!(
        &events[0].event,
        OrderEvent::CancelRejected {
            internal_order_id,
            reason: RejectReason::OrderNotLive(_),
            ..
        } if internal_order_id.as_str() == "sim-a"
    ));
    assert!(matches!(
        &events[1].event,
        OrderEvent::CancelAccepted {
            internal_order_id,
            ..
        } if internal_order_id.as_str() == "sim-b"
    ));
}

#[test]
fn trades_history_sends_consolidate_taker_false_and_errors_on_page_cap() {
    let fake = FakeKraken::start();
    let creds = KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap();
    let rest = crate::kraken::rest::Rest::new(&fake.rest_url, creds).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // Normal call sends consolidate_taker: false and succeeds.
    let trades = runtime
        .block_on(rest.trades_history("BTC/USD", 1_700_000_000))
        .unwrap();
    assert!(trades.is_empty());
    {
        let st = fake.state.lock().unwrap();
        assert_eq!(st.trades_history_bodies.len(), 1);
        assert_eq!(
            st.trades_history_bodies[0]["consolidate_taker"],
            json!(false)
        );
    }

    // Hitting the pagination cap with cursor.next still set returns an error.
    fake.state.lock().unwrap().trades_history_always_more = true;
    let err = runtime
        .block_on(rest.trades_history("BTC/USD", 1_700_000_000))
        .unwrap_err();
    assert!(err.contains("exceeded") && err.contains("pages"), "{err}");
}

/// Live Kraken Spot verification tests and transport latency benchmark.
///
/// Kraken Spot has no public testnet; these tests run against mainnet at
/// minimum order size using `KRAKEN_API_KEY` and `STRATEGY_PRIVATE_KEY` from
/// the environment. Run individually with:
/// `cargo test -p monte-venues -- --ignored --nocapture kraken_live_`
mod live_tests {
    use super::*;
    use crate::kraken::rest::Rest;
    use crate::kraken::{DEFAULT_REST_URL, DEFAULT_WS_AUTH_URL, connect_kraken_live_venue};
    use crate::worker::now_timestamp_ns;
    use tokio_tungstenite::connect_async;

    fn live_creds() -> (String, String, KrakenCredentials) {
        let key = std::env::var("KRAKEN_API_KEY").expect("KRAKEN_API_KEY must be set");
        let secret =
            std::env::var("STRATEGY_PRIVATE_KEY").expect("STRATEGY_PRIVATE_KEY must be set");
        let creds = KrakenCredentials::new(&key, &secret).expect("valid Kraken credentials");
        (key, secret, creds)
    }

    async fn fetch_btc_usd_bbo() -> (f64, f64) {
        let resp: Value = reqwest::Client::new()
            .get(format!("{DEFAULT_REST_URL}/0/public/Ticker?pair=BTC/USD"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp["error"].as_array().unwrap().len(), 0, "{resp}");
        let entry = resp["result"].as_object().unwrap().values().next().unwrap();
        let ask: f64 = entry["a"][0].as_str().unwrap().parse().unwrap();
        let bid: f64 = entry["b"][0].as_str().unwrap().parse().unwrap();
        (bid, ask)
    }

    fn round_down_tick(price: f64, tick: f64) -> f64 {
        (price / tick).floor() * tick
    }

    fn round_up_tick(price: f64, tick: f64) -> f64 {
        (price / tick).ceil() * tick
    }

    fn round_up_lot(qty: f64, decimals: u32) -> f64 {
        let scale = 10_f64.powi(decimals as i32);
        (qty * scale).ceil() / scale
    }

    fn poll_events_timeout(
        venue: &mut impl ExecutionVenue,
        want: usize,
        timeout: Duration,
    ) -> Vec<TimedOrderEvent> {
        let mut out = Vec::new();
        let deadline = Instant::now() + timeout;
        while out.len() < want && Instant::now() < deadline {
            out.extend(venue.poll_with_timing());
            if let Err(err) = venue.check_health() {
                panic!("venue became unhealthy while waiting for events: {err}; got {out:?}");
            }
            if out.len() < want {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        out
    }

    fn percentile(sorted: &[f64], p: f64) -> f64 {
        let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
        sorted[idx.min(sorted.len() - 1)]
    }

    /// Phase 1: Read-only REST checks, far-from-mid submit/cancel, reject
    /// classification, simultaneous cancel isolation, and startup/shutdown
    /// sweeps on live Kraken Spot BTC/USD (zero fills).
    #[test]
    #[ignore = "trades on live Kraken Spot (far-from-mid passive orders only)"]
    fn kraken_live_rest_and_passive_order_lifecycle() {
        let (api_key, api_secret_b64, creds) = live_creds();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let rest = Rest::new(DEFAULT_REST_URL, creds).unwrap();

        let (def, units) = rt
            .block_on(rest.fetch_pair_units("BTC/USD", "KRAKEN.BTCUSD"))
            .unwrap();
        let tick: f64 = def.tick_size.as_deref().unwrap_or("0.1").parse().unwrap();
        let (btc_bal, usd_bal) = rt.block_on(rest.balances("BTC", "USD")).unwrap();
        let open = rt.block_on(rest.open_orders(&units, true)).unwrap();
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let recent_trades = rt
            .block_on(rest.trades_history("BTC/USD", now_secs - 3600))
            .unwrap();
        let (bid, ask) = rt.block_on(fetch_btc_usd_bbo());

        eprintln!(
            "=== Kraken BTC/USD metadata ===\n\
             pair={} tick={tick} pair_decimals={} lot_decimals={} ordermin={:?} costmin={:?}\n\
             balances: BTC={btc_bal} USD={usd_bal} open_orders={} recent_trades_1h={}\n\
             BBO: bid={bid} ask={ask}",
            def.pair,
            def.price_precision,
            def.qty_precision,
            def.min_base_amount,
            def.min_quote_amount,
            open.len(),
            recent_trades.len(),
        );

        let passive_price = round_down_tick(bid * 0.75, tick);
        let min_base: f64 = def
            .min_base_amount
            .as_deref()
            .unwrap_or("0.00005")
            .parse()
            .unwrap();
        let min_quote: f64 = def
            .min_quote_amount
            .as_deref()
            .unwrap_or("0.5")
            .parse()
            .unwrap();
        let qty = round_up_lot(
            min_base.max((min_quote * 1.2) / passive_price),
            def.qty_precision,
        );
        assert!(
            usd_bal >= passive_price * qty * 2.5,
            "need at least {:.2} USD to test 2 passive orders; have {usd_bal:.2}",
            passive_price * qty * 2.5
        );
        eprintln!(
            "Using passive_price={passive_price} qty={qty} (notional={:.2} USD)",
            passive_price * qty
        );

        let (mut venue, _) = connect_kraken_live_venue(KrakenLiveConfig {
            instrument: InstrumentId::new("KRAKEN.BTCUSD"),
            pair: "BTC/USD".to_owned(),
            tick_size: tick,
            rest_url: DEFAULT_REST_URL.to_owned(),
            websocket_url: DEFAULT_WS_AUTH_URL.to_owned(),
            api_key: api_key.clone(),
            api_secret_b64: api_secret_b64.clone(),
        })
        .expect("connect Kraken live venue");

        // 1. Passive submit + cancel + timestamps.
        venue
            .submit(submit_req("live-1", Side::Buy, passive_price, qty, true))
            .unwrap();
        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        eprintln!("[1] submit event: {:?}", evs);
        let venue_oid = match &evs[0].event {
            OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
            other => panic!("expected OrderAccepted, got {other:?}"),
        };
        assert!(
            evs[0].timing.venue_ts.is_some(),
            "expected venue_ts on OrderAccepted"
        );

        venue.cancel(cancel_req("live-1", None)).unwrap();
        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        eprintln!("[1] cancel event: {:?}", evs);
        assert!(
            matches!(&evs[0].event, OrderEvent::CancelAccepted { .. }),
            "expected CancelAccepted, got {:?}",
            evs
        );
        assert!(
            evs[0].timing.venue_ts.is_some(),
            "expected venue_ts on CancelAccepted"
        );

        // Confirm QueryOrders returns status=canceled and closetm once REST indexing catches up.
        let mut info = None;
        let q_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < q_deadline {
            let queried = rt
                .block_on(rest.query_orders(std::slice::from_ref(&venue_oid)))
                .unwrap();
            if let Some(found) = queried.get(&venue_oid)
                && found.status == "canceled"
            {
                info = Some(found.clone());
                break;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        let info = info.expect("QueryOrders should report status=canceled within 5s");
        eprintln!("[1] QueryOrders({venue_oid}): {info:?}");
        assert!(
            info.close_time_ns.is_some(),
            "expected closetm on cancelled order"
        );

        // 2. Reject classification: crossing post_only, insufficient funds.
        // On Kraken WS v2, add_order can reply success:true (Accepted) and then
        // immediately cancel the order on the executions channel (Expired), or
        // reject directly as PostOnlyWouldCross if executions arrives first.
        let cross_price = round_up_tick(ask * 1.02, tick);
        venue
            .submit(submit_req("live-po", Side::Buy, cross_price, qty, true))
            .unwrap();
        let mut po_evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        if matches!(&po_evs[0].event, OrderEvent::Accepted { .. }) && po_evs.len() < 2 {
            po_evs.extend(poll_events_timeout(&mut venue, 1, Duration::from_secs(10)));
        }
        eprintln!("[2] crossing post_only events: {:?}", po_evs);
        let rejected_post_only = matches!(
            &po_evs[0].event,
            OrderEvent::Rejected {
                reason: RejectReason::PostOnlyWouldCross(_),
                ..
            }
        );
        let accepted_then_expired = po_evs.len() >= 2
            && matches!(&po_evs[0].event, OrderEvent::Accepted { .. })
            && matches!(&po_evs[1].event, OrderEvent::Expired { .. });
        assert!(
            rejected_post_only || accepted_then_expired,
            "expected PostOnlyWouldCross or Accepted+Expired, got {po_evs:?}"
        );

        venue
            .submit(submit_req(
                "live-insuff",
                Side::Buy,
                passive_price,
                10.0,
                true,
            ))
            .unwrap();
        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        eprintln!("[2] insufficient funds event: {:?}", evs);
        assert!(
            matches!(
                &evs[0].event,
                OrderEvent::Rejected {
                    reason: RejectReason::VenueError(_),
                    ..
                }
            ),
            "expected VenueError reject, got {:?}",
            evs
        );

        // 3. Simultaneous cancels where one order is already gone on Kraken.
        venue
            .submit(submit_req(
                "live-sim-a",
                Side::Buy,
                passive_price,
                qty,
                true,
            ))
            .unwrap();
        venue
            .submit(submit_req(
                "live-sim-b",
                Side::Buy,
                round_down_tick(passive_price - tick * 10.0, tick),
                qty,
                true,
            ))
            .unwrap();
        let evs = poll_events_timeout(&mut venue, 2, Duration::from_secs(10));
        assert_eq!(evs.len(), 2, "expected 2 OrderAccepted, got {evs:?}");
        let oid_a = match &evs[0].event {
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } if internal_order_id.as_str() == "live-sim-a" => venue_order_id.as_str().to_owned(),
            _ => match &evs[1].event {
                OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
                other => panic!("unexpected {other:?}"),
            },
        };
        // Cancel A out-of-band over REST, wait for WS execution or send cancel immediately.
        // We queue cancels for BOTH in one cycle right after REST cancel.
        rt.block_on(rest.cancel_order_by_txid(&oid_a)).unwrap();
        // Drain any WS canceled event for A if it already arrived; otherwise test simultaneous cancel.
        let _ = venue.poll_with_timing();
        venue.cancel(cancel_req("live-sim-a", None)).unwrap();
        venue.cancel(cancel_req("live-sim-b", None)).unwrap();
        let evs = poll_events_timeout(&mut venue, 2, Duration::from_secs(10));
        eprintln!("[3] simultaneous cancel events: {:?}", evs);
        assert!(
            evs.iter().any(|e| matches!(
                &e.event,
                OrderEvent::CancelAccepted { internal_order_id, .. }
                if internal_order_id.as_str() == "live-sim-b"
            )),
            "live-sim-b must receive CancelAccepted: {evs:?}"
        );

        // 4. Shutdown cancel sweep on drop.
        venue
            .submit(submit_req("live-drop", Side::Buy, passive_price, qty, true))
            .unwrap();
        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        assert!(matches!(&evs[0].event, OrderEvent::Accepted { .. }));
        drop(venue);
        std::thread::sleep(Duration::from_secs(2));
        let open_after_drop = rt.block_on(rest.open_orders(&units, true)).unwrap();
        eprintln!("[4] open orders after drop: {:?}", open_after_drop);
        assert!(
            open_after_drop.is_empty(),
            "shutdown sweep left orders open: {open_after_drop:?}"
        );

        // 5. Startup cancel sweep: rest an order directly via REST, then connect a fresh venue.
        let mut add_body = serde_json::Map::new();
        add_body.insert("pair".to_owned(), json!("BTC/USD"));
        add_body.insert("type".to_owned(), json!("buy"));
        add_body.insert("ordertype".to_owned(), json!("limit"));
        add_body.insert("price".to_owned(), json!(format!("{passive_price:.1}")));
        add_body.insert("volume".to_owned(), json!(format!("{qty}")));
        add_body.insert("oflags".to_owned(), json!("post"));
        let rest_added = rt
            .block_on(rest.post_private_raw("/0/private/AddOrder", add_body))
            .unwrap();
        eprintln!("[5] placed resting order via REST: {rest_added}");
        std::thread::sleep(Duration::from_millis(500));

        let (venue2, _) = connect_kraken_live_venue(KrakenLiveConfig {
            instrument: InstrumentId::new("KRAKEN.BTCUSD"),
            pair: "BTC/USD".to_owned(),
            tick_size: tick,
            rest_url: DEFAULT_REST_URL.to_owned(),
            websocket_url: DEFAULT_WS_AUTH_URL.to_owned(),
            api_key,
            api_secret_b64,
        })
        .expect("startup should cancel resting order");
        let open_after_startup = rt.block_on(rest.open_orders(&units, true)).unwrap();
        eprintln!("[5] open orders after startup: {:?}", open_after_startup);
        assert!(open_after_startup.is_empty());
        drop(venue2);
    }

    /// Phase 2: One minimum-size crossing IOC buy to verify real fill,
    /// quote-denominated fee (`fee_preference: "quote"`), `TradesHistory`
    /// `txid == exec_id`, and base balance reconciliation.
    #[test]
    #[ignore = "places one minimum-size crossing IOC buy on live Kraken Spot"]
    fn kraken_live_minimum_size_fill_and_reconcile() {
        let (api_key, api_secret_b64, creds) = live_creds();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let rest = Rest::new(DEFAULT_REST_URL, creds).unwrap();

        let (def, _units) = rt
            .block_on(rest.fetch_pair_units("BTC/USD", "KRAKEN.BTCUSD"))
            .unwrap();
        let tick: f64 = def.tick_size.as_deref().unwrap_or("0.1").parse().unwrap();
        let (btc_before, usd_before) = rt.block_on(rest.balances("BTC", "USD")).unwrap();
        let (_bid, ask) = rt.block_on(fetch_btc_usd_bbo());

        let min_base: f64 = def
            .min_base_amount
            .as_deref()
            .unwrap_or("0.00005")
            .parse()
            .unwrap();
        let min_quote: f64 = def
            .min_quote_amount
            .as_deref()
            .unwrap_or("0.5")
            .parse()
            .unwrap();
        let cross_price = round_up_tick(ask * 1.005, tick);
        let qty = round_up_lot(min_base.max((min_quote * 1.2) / ask), def.qty_precision);
        eprintln!(
            "=== Phase 2 minimum-size fill ===\n\
             before: BTC={btc_before} USD={usd_before} ask={ask} cross_price={cross_price} qty={qty}"
        );

        let start_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .saturating_sub(30);

        let (mut venue, _) = connect_kraken_live_venue(KrakenLiveConfig {
            instrument: InstrumentId::new("KRAKEN.BTCUSD"),
            pair: "BTC/USD".to_owned(),
            tick_size: tick,
            rest_url: DEFAULT_REST_URL.to_owned(),
            websocket_url: DEFAULT_WS_AUTH_URL.to_owned(),
            api_key,
            api_secret_b64,
        })
        .expect("connect Kraken live venue");

        let mut req = submit_req("live-ioc-fill", Side::Buy, cross_price, qty, false);
        req.time_in_force = TimeInForce::Ioc;
        venue.submit(req).unwrap();

        let mut fill_ids = Vec::new();
        let mut total_filled = 0.0;
        let mut total_fee = 0.0;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            for ev in venue.poll_with_timing() {
                eprintln!("[fill] event: {ev:?}");
                if let OrderEvent::Filled {
                    fill_id,
                    quantity,
                    fee_quote,
                    ..
                } = &ev.event
                {
                    fill_ids.push(fill_id.clone());
                    total_filled += quantity;
                    total_fee += fee_quote;
                }
            }
            venue.check_health().expect("venue healthy during fill");
            if total_filled >= qty - 1e-12 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            total_filled >= qty - 1e-12,
            "expected full IOC fill of {qty}, got {total_filled}"
        );
        assert!(
            total_fee > 0.0,
            "expected positive quote fee, got {total_fee}"
        );

        // Wait briefly for REST indexing, then verify TradesHistory & Balance.
        std::thread::sleep(Duration::from_secs(2));
        let trades = rt
            .block_on(rest.trades_history("BTC/USD", start_secs))
            .unwrap();
        let rest_ids: Vec<&str> = trades.iter().map(|t| t.exec_id.as_str()).collect();
        eprintln!("WS fill_ids={fill_ids:?} REST trades_history_ids={rest_ids:?}");
        for fid in &fill_ids {
            assert!(
                rest_ids.contains(&fid.as_str()),
                "WS exec_id {fid} not found in REST TradesHistory {rest_ids:?}"
            );
        }

        let (btc_after, usd_after) = rt.block_on(rest.balances("BTC", "USD")).unwrap();
        let delta_btc = btc_after - btc_before;
        let lot_step = 10_f64.powi(-(def.qty_precision as i32));
        eprintln!(
            "after: BTC={btc_after} (delta={delta_btc}, expected={total_filled}) USD={usd_after} (delta={:.4}, fee={total_fee:.6})",
            usd_after - usd_before
        );
        assert!(
            (delta_btc - total_filled).abs() <= lot_step * 1.5,
            "BTC balance delta {delta_btc} != filled {total_filled}"
        );
        drop(venue);
    }

    /// Phase 3: Benchmark WS v2 single-order (`add_order`/`cancel_order`),
    /// WS v2 batch (`batch_add` + `cancel_order`), and REST
    /// (`/0/private/AddOrder` + `/0/private/CancelOrder`) round-trip latency.
    #[test]
    #[ignore = "benchmarks live Kraken Spot order-entry transports with far-from-mid orders"]
    fn kraken_live_transport_latency_benchmark() {
        let (_api_key, _api_secret_b64, creds) = live_creds();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let rest = Rest::new(DEFAULT_REST_URL, creds).unwrap();

        let (def, units) = rt
            .block_on(rest.fetch_pair_units("BTC/USD", "KRAKEN.BTCUSD"))
            .unwrap();
        let tick: f64 = def.tick_size.as_deref().unwrap_or("0.1").parse().unwrap();
        let (bid, _ask) = rt.block_on(fetch_btc_usd_bbo());
        let passive_price = round_down_tick(bid * 0.70, tick);
        let min_base: f64 = def
            .min_base_amount
            .as_deref()
            .unwrap_or("0.00005")
            .parse()
            .unwrap();
        let min_quote: f64 = def
            .min_quote_amount
            .as_deref()
            .unwrap_or("0.5")
            .parse()
            .unwrap();
        let qty = round_up_lot(
            min_base.max((min_quote * 1.2) / passive_price),
            def.qty_precision,
        );
        let price_num: serde_json::Number = format!("{passive_price:.1}").parse().unwrap();
        let qty_num: serde_json::Number = format!("{qty}").parse().unwrap();

        const N: usize = 10;
        let token = rt.block_on(rest.ws_token()).unwrap();

        // 1. WS v2 single-order add_order + cancel_order.
        let (ws_add_ms, ws_cancel_ms, ws_batch_add_ms) = rt.block_on(async {
            let (mut ws, _) = connect_async(DEFAULT_WS_AUTH_URL).await.unwrap();
            let mut req_id = 100u64;
            let mut add_lat = Vec::with_capacity(N);
            let mut cancel_lat = Vec::with_capacity(N);
            let mut batch_add_lat = Vec::with_capacity(N);

            // Warmup frame (ping).
            ws.send(Message::Text(
                json!({"method": "ping", "req_id": 1}).to_string().into(),
            ))
            .await
            .unwrap();
            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Text(t) = msg
                    && let Ok(v) = serde_json::from_str::<Value>(&t)
                    && v["req_id"].as_u64() == Some(1)
                {
                    break;
                }
            }

            for i in 0..N {
                req_id += 1;
                let rid = req_id;
                let cloid = format!("bw{:010x}{i:02x}", now_timestamp_ns() & 0xff_ffff_ffff);
                let t0 = Instant::now();
                ws.send(Message::Text(
                    json!({
                        "method": "add_order",
                        "params": {
                            "order_type": "limit",
                            "side": "buy",
                            "order_qty": qty_num,
                            "symbol": "BTC/USD",
                            "limit_price": price_num,
                            "time_in_force": "gtc",
                            "post_only": true,
                            "fee_preference": "quote",
                            "cl_ord_id": cloid,
                            "token": token,
                        },
                        "req_id": rid,
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
                let mut ok = false;
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(t) = msg
                        && let Ok(v) = serde_json::from_str::<Value>(&t)
                        && v["req_id"].as_u64() == Some(rid)
                    {
                        ok = v["success"].as_bool().unwrap_or(false);
                        assert!(ok, "WS add_order failed: {v}");
                        add_lat.push(t0.elapsed().as_secs_f64() * 1000.0);
                        break;
                    }
                }
                assert!(ok);

                req_id += 1;
                let crid = req_id;
                let tc0 = Instant::now();
                ws.send(Message::Text(
                    json!({
                        "method": "cancel_order",
                        "params": {
                            "cl_ord_id": [cloid],
                            "token": token,
                        },
                        "req_id": crid,
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(t) = msg
                        && let Ok(v) = serde_json::from_str::<Value>(&t)
                        && v["req_id"].as_u64() == Some(crid)
                    {
                        assert!(
                            v["success"].as_bool().unwrap_or(false),
                            "WS cancel failed: {v}"
                        );
                        cancel_lat.push(tc0.elapsed().as_secs_f64() * 1000.0);
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(1200)).await;
            }

            // Let Starter-tier order rate counter decay before batch_add.
            tokio::time::sleep(Duration::from_secs(10)).await;

            // 2. WS v2 batch_add (2 orders per batch; Kraken requires >= 2) + cancel_order.
            for i in 0..N {
                req_id += 1;
                let rid = req_id;
                let cloid1 = format!("ba{:010x}{i:02x}", now_timestamp_ns() & 0xff_ffff_ffff);
                let cloid2 = format!("bb{:010x}{i:02x}", now_timestamp_ns() & 0xff_ffff_ffff);
                let t0 = Instant::now();
                ws.send(Message::Text(
                    json!({
                        "method": "batch_add",
                        "params": {
                            "symbol": "BTC/USD",
                            "orders": [
                                {
                                    "order_type": "limit",
                                    "side": "buy",
                                    "order_qty": qty_num,
                                    "limit_price": price_num,
                                    "time_in_force": "gtc",
                                    "post_only": true,
                                    "fee_preference": "quote",
                                    "cl_ord_id": cloid1,
                                },
                                {
                                    "order_type": "limit",
                                    "side": "buy",
                                    "order_qty": qty_num,
                                    "limit_price": price_num,
                                    "time_in_force": "gtc",
                                    "post_only": true,
                                    "fee_preference": "quote",
                                    "cl_ord_id": cloid2,
                                }
                            ],
                            "token": token,
                        },
                        "req_id": rid,
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(t) = msg
                        && let Ok(v) = serde_json::from_str::<Value>(&t)
                        && v["req_id"].as_u64() == Some(rid)
                    {
                        assert!(
                            v["success"].as_bool().unwrap_or(false),
                            "WS batch_add failed: {v}"
                        );
                        batch_add_lat.push(t0.elapsed().as_secs_f64() * 1000.0);
                        break;
                    }
                }

                req_id += 1;
                let crid = req_id;
                ws.send(Message::Text(
                    json!({
                        "method": "cancel_order",
                        "params": {
                            "cl_ord_id": [cloid1, cloid2],
                            "token": token,
                        },
                        "req_id": crid,
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
                let mut cancel_replies = 0usize;
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(t) = msg
                        && let Ok(v) = serde_json::from_str::<Value>(&t)
                        && v["req_id"].as_u64() == Some(crid)
                    {
                        cancel_replies += 1;
                        if cancel_replies >= 2 {
                            break;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(2000)).await;
            }
            (add_lat, cancel_lat, batch_add_lat)
        });

        // Let rate counter decay before REST benchmark.
        std::thread::sleep(Duration::from_secs(10));

        // 3. REST /0/private/AddOrder + /0/private/CancelOrder.
        let mut rest_add_ms = Vec::with_capacity(N);
        let mut rest_cancel_ms = Vec::with_capacity(N);
        for _ in 0..N {
            let mut body = serde_json::Map::new();
            body.insert("pair".to_owned(), json!("BTC/USD"));
            body.insert("type".to_owned(), json!("buy"));
            body.insert("ordertype".to_owned(), json!("limit"));
            body.insert("price".to_owned(), json!(format!("{passive_price:.1}")));
            body.insert("volume".to_owned(), json!(format!("{qty}")));
            body.insert("oflags".to_owned(), json!("post"));
            let t0 = Instant::now();
            let res = rt
                .block_on(rest.post_private_raw("/0/private/AddOrder", body))
                .unwrap();
            rest_add_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
            let txid = res["txid"][0].as_str().unwrap().to_owned();

            let tc0 = Instant::now();
            rt.block_on(rest.cancel_order_by_txid(&txid)).unwrap();
            rest_cancel_ms.push(tc0.elapsed().as_secs_f64() * 1000.0);
            std::thread::sleep(Duration::from_millis(1200));
        }

        // Confirm no open orders remain.
        let remaining = rt.block_on(rest.open_orders(&units, true)).unwrap();
        assert!(
            remaining.is_empty(),
            "orders left open after benchmark: {remaining:?}"
        );

        for (label, mut samples) in [
            ("WS v2 add_order", ws_add_ms),
            ("WS v2 cancel_order", ws_cancel_ms),
            ("WS v2 batch_add(2)", ws_batch_add_ms),
            ("REST AddOrder", rest_add_ms),
            ("REST CancelOrder", rest_cancel_ms),
        ] {
            samples.sort_by(|a, b| a.total_cmp(b));
            eprintln!(
                "{label:20} n={:2}  p50={:6.2}ms  p90={:6.2}ms  p99={:6.2}ms  min={:6.2}ms  max={:6.2}ms",
                samples.len(),
                percentile(&samples, 0.50),
                percentile(&samples, 0.90),
                percentile(&samples, 0.99),
                samples[0],
                samples[samples.len() - 1],
            );
        }
    }

    /// Find the local TCP ephemeral port of this process's established HTTPS/WSS
    /// connection to port 443 and reset only that socket with `ss -K`.
    fn kill_own_ws_socket() -> usize {
        let pid = std::process::id();
        let output = std::process::Command::new("ss")
            .args(["-tnp", "state", "established", "( dport = :443 )"])
            .output()
            .expect("run ss -tnp");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let pid_tag = format!("pid={pid},");
        let mut killed = 0usize;
        for line in stdout.lines() {
            if !line.contains(&pid_tag) {
                continue;
            }
            // Columns: Recv-Q Send-Q Local-Address:Port Peer-Address:Port Process
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() >= 4
                && let Some((_, port)) = cols[2].rsplit_once(':')
            {
                let status = std::process::Command::new("ss")
                    .args(["-K", "sport", "=", &format!(":{port}")])
                    .status()
                    .expect("run ss -K");
                if status.success() {
                    eprintln!("[disconnect] killed own socket on local port {port}");
                    killed += 1;
                }
            }
        }
        killed
    }

    /// Phase 4: Sell back the minimum-size BTC position to verify
    /// `fee_preference: "quote"` on the sell side (Kraken defaults sells to
    /// base-currency fees), then reset our own WS TCP socket while a passive
    /// order rests to verify live disconnect recovery end-to-end.
    #[test]
    #[ignore = "sells minimum-size BTC and resets own WS socket on live Kraken Spot"]
    fn kraken_live_sell_quote_fee_and_disconnect_recovery() {
        let (api_key, api_secret_b64, creds) = live_creds();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let rest = Rest::new(DEFAULT_REST_URL, creds).unwrap();

        let (def, units) = rt
            .block_on(rest.fetch_pair_units("BTC/USD", "KRAKEN.BTCUSD"))
            .unwrap();
        let tick: f64 = def.tick_size.as_deref().unwrap_or("0.1").parse().unwrap();
        let (btc_before, usd_before) = rt.block_on(rest.balances("BTC", "USD")).unwrap();
        let (bid, _ask) = rt.block_on(fetch_btc_usd_bbo());

        let min_base: f64 = def
            .min_base_amount
            .as_deref()
            .unwrap_or("0.00006")
            .parse()
            .unwrap();
        assert!(
            btc_before >= min_base - 1e-12,
            "need at least {min_base} BTC to test live sell; have {btc_before}"
        );
        let sell_qty = round_up_lot(min_base, def.qty_precision);
        let sell_price = round_down_tick(bid * 0.995, tick);
        eprintln!(
            "=== Phase 4 sell + disconnect recovery ===\n\
             before: BTC={btc_before} USD={usd_before} bid={bid} sell_price={sell_price} sell_qty={sell_qty}"
        );

        let start_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .saturating_sub(30);

        let (mut venue, _) = connect_kraken_live_venue(KrakenLiveConfig {
            instrument: InstrumentId::new("KRAKEN.BTCUSD"),
            pair: "BTC/USD".to_owned(),
            tick_size: tick,
            rest_url: DEFAULT_REST_URL.to_owned(),
            websocket_url: DEFAULT_WS_AUTH_URL.to_owned(),
            api_key,
            api_secret_b64,
        })
        .expect("connect Kraken live venue");

        // 1. Crossing IOC sell with fee_preference: "quote".
        let mut req = submit_req("live-ioc-sell", Side::Sell, sell_price, sell_qty, false);
        req.time_in_force = TimeInForce::Ioc;
        venue.submit(req).unwrap();

        let mut fill_ids = Vec::new();
        let mut total_filled = 0.0;
        let mut total_fee = 0.0;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            for ev in venue.poll_with_timing() {
                eprintln!("[sell] event: {ev:?}");
                if let OrderEvent::Filled {
                    fill_id,
                    side,
                    quantity,
                    fee_quote,
                    ..
                } = &ev.event
                {
                    assert_eq!(*side, Side::Sell);
                    fill_ids.push(fill_id.clone());
                    total_filled += quantity;
                    total_fee += fee_quote;
                }
            }
            venue
                .check_health()
                .expect("venue healthy during sell fill");
            if total_filled >= sell_qty - 1e-12 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(total_filled >= sell_qty - 1e-12, "expected full sell fill");
        assert!(
            total_fee > 0.0,
            "expected positive quote fee on sell, got {total_fee}"
        );

        std::thread::sleep(Duration::from_secs(2));
        let trades = rt
            .block_on(rest.trades_history("BTC/USD", start_secs))
            .unwrap();
        let rest_ids: Vec<&str> = trades.iter().map(|t| t.exec_id.as_str()).collect();
        eprintln!("[sell] WS fill_ids={fill_ids:?} REST trades_history_ids={rest_ids:?}");
        for fid in &fill_ids {
            assert!(
                rest_ids.contains(&fid.as_str()),
                "sell WS exec_id {fid} not in REST TradesHistory {rest_ids:?}"
            );
        }

        let (btc_after, usd_after) = rt.block_on(rest.balances("BTC", "USD")).unwrap();
        let delta_btc = btc_before - btc_after;
        let lot_step = 10_f64.powi(-(def.qty_precision as i32));
        eprintln!(
            "[sell] after: BTC={btc_after} (sold={delta_btc}, expected={total_filled}) USD={usd_after} (delta={:.4}, fee={total_fee:.6})",
            usd_after - usd_before
        );
        assert!(
            (delta_btc - total_filled).abs() <= lot_step * 1.5,
            "BTC balance delta {delta_btc} != sold {total_filled}"
        );

        // 2. Live disconnect recovery: rest a far-from-mid buy, reset our own WS socket,
        // confirm recovery settles it as Expired with venue_ts (from QueryOrders closetm)
        // and passes the balance check, then confirm the recovered session still trades.
        let passive_price = round_down_tick(bid * 0.70, tick);
        venue
            .submit(submit_req(
                "live-rec-1",
                Side::Buy,
                passive_price,
                sell_qty,
                true,
            ))
            .unwrap();
        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        eprintln!("[recovery] resting order accepted: {evs:?}");
        assert!(matches!(&evs[0].event, OrderEvent::Accepted { .. }));

        let killed = kill_own_ws_socket();
        assert!(killed >= 1, "expected to kill at least 1 own WS socket");

        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(25));
        eprintln!("[recovery] settled event: {evs:?}");
        assert!(
            matches!(
                &evs[0].event,
                OrderEvent::Expired { internal_order_id, .. }
                if internal_order_id.as_str() == "live-rec-1"
            ),
            "expected Expired for live-rec-1 after disconnect recovery, got {evs:?}"
        );
        assert!(
            evs[0].timing.venue_ts.is_some(),
            "expected venue_ts from QueryOrders closetm on recovered Expired event"
        );
        venue.check_health().expect("venue healthy after recovery");

        // Wait briefly for the post-settlement Balance confirmation to complete
        // before confirming the recovered session can submit and cancel a fresh order.
        std::thread::sleep(Duration::from_millis(500));
        venue
            .submit(submit_req(
                "live-post-rec",
                Side::Buy,
                passive_price,
                sell_qty,
                true,
            ))
            .unwrap();
        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        eprintln!("[recovery] post-recovery submit: {evs:?}");
        assert!(matches!(&evs[0].event, OrderEvent::Accepted { .. }));

        venue.cancel(cancel_req("live-post-rec", None)).unwrap();
        let evs = poll_events_timeout(&mut venue, 1, Duration::from_secs(10));
        eprintln!("[recovery] post-recovery cancel: {evs:?}");
        assert!(matches!(&evs[0].event, OrderEvent::CancelAccepted { .. }));

        drop(venue);
        let open = rt.block_on(rest.open_orders(&units, true)).unwrap();
        assert!(
            open.is_empty(),
            "orders left open after recovery test: {open:?}"
        );
    }
}

fn connect_futures(
    fake: &FakeKraken,
) -> Result<crate::WorkerVenue, monte_execution::ExecutionError> {
    let (venue, def) = super::live::futures::connect_with(
        InstrumentId::from("KRAKEN.BTCUSDP"),
        "PF_XBTUSD".into(),
        1.,
        KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap(),
        fake.rest_url.clone(),
        fake.rest_url.clone(),
        fake.ws_url.clone(),
    )?;
    assert_eq!(def.qty_precision, 4);
    assert_eq!(def.min_base_amount.as_deref(), Some("0.0001"));
    Ok(venue)
}

fn futures_submit(id: &str, qty: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        instrument: InstrumentId::from("KRAKEN.BTCUSDP"),
        ..submit_req(id, Side::Buy, 45000., qty, true)
    }
}

#[test]
fn kraken_futures_times_requests_and_accounts_for_a_final_trade() {
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    venue.submit(futures_submit("small", 0.00001)).unwrap();
    venue.submit(futures_submit("ok", 0.01)).unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    let params = &sent["params"];
    assert_eq!(params["symbol"], "PF_XBTUSD");
    assert_eq!(params["asset_class"], "derivatives");
    assert!(params.get("fee_preference").is_none());
    let id = params["cl_ord_id"].as_str().unwrap();
    assert_eq!(id.len(), 36);
    assert_eq!(&id[14..15], "4");
    // A partial trade can precede the ack and have no client ID. A repeated
    // execution ID must not count twice, even across sequence numbers.
    let trade = |exec_id: &str, remaining: f64| {
        json!({
            "symbol": "PF_XBTUSD", "exec_type": "trade", "order_id": "v1",
            "exec_id": exec_id, "timestamp": "2026-12-20T12:00:00.123456789Z",
            "side": "buy", "last_price": 45000, "last_qty": 0.005,
            "remaining_qty": remaining, "liquidity_ind": "m",
            "fees": [{"asset": "USD", "qty": 0.045}]
        })
    };
    fake.push_ws(json!({
        "channel":"executions", "type":"update", "sequence":2,
        "data":[trade("t1", 0.005)]
    }));
    fake.push_ws(json!({
        "method":"add_order", "req_id":sent["req_id"], "success":true,
        "result":{"order_id":"v1"}
    }));
    fake.push_ws(json!({
        "channel":"executions", "type":"update", "sequence":3,
        "data":[trade("t1", 0.005), trade("t2", 0.)]
    }));
    fake.push_ws(json!({
        "channel":"positions", "type":"update",
        "data":{"futures":[{"tradeable":"PF_XBTUSD","size":-0.19}]}
    }));
    let events = poll_events_until(&mut venue, 4);
    assert!(matches!(
        events[0].event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidSize(_),
            ..
        }
    ));
    assert!(matches!(events[1].event, OrderEvent::Accepted { .. }));
    assert!(matches!(
        events[2].event,
        OrderEvent::Filled {
            fee_quote: 0.045,
            left_book: false,
            ..
        }
    ));
    assert!(matches!(
        events[3].event,
        OrderEvent::Filled {
            fee_quote: 0.045,
            left_book: true,
            liquidity: FillLiquidity::Passive,
            ..
        }
    ));
    assert!(
        events[2].timing.answer_observed_ts.unwrap() < events[1].timing.answer_observed_ts.unwrap()
    );
    let timings = venue.poll_action_lifecycle_timestamps();
    assert_eq!(timings.len(), 2);
    for t in timings {
        assert_eq!(
            t.timing.send_done_ts.is_some(),
            t.internal_order_id.as_str() == "ok"
        )
    }
    assert!(venue.check_health().is_ok());
}

#[test]
fn kraken_futures_sweeps_only_this_product_at_startup() {
    let fake = FakeKraken::start();
    for (id, symbol) in [("own", "PF_XBTUSD"), ("other", "PF_ETHUSD")] {
        fake.state.lock().unwrap().open_orders.insert(
            id.into(),
            json!({"order_id":id,"symbol":symbol,"exec_type":"new"}),
        );
    }
    assert!(connect_futures(&fake).is_err());
    assert_eq!(fake.state.lock().unwrap().cancelled_txids, ["own"]);
}

#[test]
fn kraken_futures_stops_and_sweeps_after_disconnect_or_gap() {
    for gap in [true, false] {
        let fake = FakeKraken::start();
        let mut venue = connect_futures(&fake).unwrap();
        venue.submit(futures_submit("rest", 0.01)).unwrap();
        let sent = wait_for_ws_method(&fake.state, "add_order");
        let order = json!({"order_id":"v1","symbol":"PF_XBTUSD","exec_type":"new"});
        if gap {
            fake.state
                .lock()
                .unwrap()
                .open_orders
                .insert("v1".into(), order);
            fake.push_ws(json!({"method":"add_order","req_id":sent["req_id"],
                "success":true,"result":{"order_id":"v1"}}));
            fake.push_ws(json!({"channel":"executions","type":"update","sequence":3,"data":[]}))
        } else {
            fake.state.lock().unwrap().fail_next_token = true;
            fake.state.lock().unwrap().late_placement = Some(order);
            fake.close_ws()
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        while venue.check_health().is_ok() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10))
        }
        assert!(venue.check_health().is_err());
        drop(venue);
        let state = fake.state.lock().unwrap();
        assert_eq!(state.cancelled_txids, ["v1"]);
        assert!(state.open_orders.is_empty());
        if !gap {
            assert!(
                state
                    .ws_received
                    .iter()
                    .any(|m| m["method"] == "cancel_order"
                        && m["params"]["cl_ord_id"][0] == sent["params"]["cl_ord_id"])
            );
        }
    }
}

#[test]
fn kraken_futures_refuses_post_only_cross_and_cancels_on_shutdown() {
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    venue.submit(futures_submit("cross", 0.01)).unwrap();
    let first = wait_for_ws_method(&fake.state, "add_order");
    fake.push_ws(json!({
        "method":"add_order", "req_id":first["req_id"], "success":false,
        "error":"Other:POST_WOULD_EXECUTE", "time_in":"2026-12-20T12:01:00.000000Z"
    }));
    let rejected = poll_events_until(&mut venue, 1);
    assert!(matches!(
        rejected[0].event,
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
    assert!(rejected[0].timing.venue_ts.is_some());
    fake.state.lock().unwrap().ws_received.clear();
    venue.submit(futures_submit("rest", 0.01)).unwrap();
    let second = wait_for_ws_method(&fake.state, "add_order");
    fake.push_ws(json!({"method":"add_order","req_id":second["req_id"],"success":true,"result":{"order_id":"v2"}}));
    let accepted = poll_events_until(&mut venue, 1);
    assert!(matches!(accepted[0].event, OrderEvent::Accepted { .. }));
    drop(venue);
    let cancel = wait_for_ws_method(&fake.state, "cancel_order");
    assert_eq!(cancel["params"]["asset_class"], "derivatives");
    assert_eq!(
        cancel["params"]["cl_ord_id"][0],
        second["params"]["cl_ord_id"]
    );
}

/// Kraken answers an IOC that finds nothing to match with an error. It missed
/// rather than being refused: three refusals in a row stop the strategy.
#[test]
fn a_kraken_futures_ioc_that_matches_nothing_expires() {
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    venue
        .submit(SubmitOrderRequest {
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            post_only: false,
            ..futures_submit("miss", 0.01)
        })
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    fake.push_ws(json!({
        "method":"add_order", "req_id":sent["req_id"], "success":false,
        "error":"Other:IOC_WOULD_ENTER_BOOK", "time_in":"2026-12-20T12:01:00.000000Z"
    }));
    let events = poll_events_until(&mut venue, 1);
    assert!(
        matches!(
            &events[0].event,
            OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == "miss"
        ),
        "{:?}",
        events[0].event
    );
    assert!(events[0].timing.venue_ts.is_some());
    assert!(venue.check_health().is_ok());
}

#[test]
fn kraken_futures_wallet_reports_collateral_then_signed_position() {
    let fake = FakeKraken::start();
    let balances = super::live::futures::balances_with(
        "PF_XBTUSD",
        KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap(),
        &fake.rest_url,
        &fake.ws_url,
    )
    .unwrap();
    assert_eq!(balances[0].kind, "deposited collateral");
    assert_eq!(balances[0].asset, "USD");
    assert_eq!(balances[0].amount, "20388.4271");
    assert_eq!(balances[1].kind, "position");
    assert_eq!(balances[1].amount, "-0.2");
}

#[test]
fn kraken_futures_two_keys_resolve_to_one_account() {
    let fake = FakeKraken::start();
    for key in [TEST_API_KEY, "second-key"] {
        let creds = KrakenCredentials::new(key, TEST_API_SECRET).unwrap();
        assert_eq!(
            super::account_fingerprint(&fake.rest_url, &creds).unwrap(),
            super::api_key_fingerprint("same-account")
        );
    }
    assert_eq!(fake.state.lock().unwrap().verified_rest_signatures, 2);
}

#[test]
fn kraken_futures_hold_advisory_then_rejection_is_not_fatal() {
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    let mut order = futures_submit("held", 0.01);
    order.post_only = false;
    venue.submit(order).unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    fake.push_ws(json!({
        "channel":"executions","type":"update","sequence":2,
        "data":[{"exec_type":"status","held_for_ms":10,"symbol":"PF_XBTUSD",
                 "order_id":"held-1","timestamp":"2026-12-20T12:00:00Z"}]
    }));
    fake.push_ws(json!({
        "method":"add_order","req_id":sent["req_id"],"success":false,
        "error":"EOrder:Insufficient funds"
    }));
    let events = poll_events_until(&mut venue, 1);
    assert_eq!(events.len(), 1);
    assert!(matches!(events[0].event, OrderEvent::Rejected { .. }));
    venue.check_health().unwrap();
}

#[test]
fn kraken_futures_missing_fee_and_bad_later_execution_preserve_valid_fills() {
    for bad in [
        json!({"symbol":"PF_XBTUSD", "order_id":"unknown","exec_type":"new"}),
        json!({"invalid":true}),
    ] {
        let fake = FakeKraken::start();
        let mut venue = connect_futures(&fake).unwrap();
        venue.submit(futures_submit("fills", 0.01)).unwrap();
        let sent = wait_for_ws_method(&fake.state, "add_order");
        fake.push_ws(
            json!({"method":"add_order","req_id":sent["req_id"],"success":true,
            "result":{"order_id":"v1"}}),
        );
        let fill = |id: &str, liquidity: &str| {
            json!({
                "exec_type":"trade","symbol":"PF_XBTUSD","order_id":"v1",
                "exec_id":id,"side":"buy","last_price":45000,"last_qty":0.002,
                "liquidity_ind":liquidity
            })
        };
        let mut zero = fill("t3", "m");
        zero["fees"] = json!([{"asset":"USD","qty":0}]);
        let mut rebate = fill("t4", "m");
        rebate["fees"] = json!([{"asset":"USD","qty":-0.01}]);
        fake.push_ws(json!({
            "channel":"executions","type":"update","sequence":2,
            "data":[fill("t1","m"),fill("t2","t"),zero,rebate,bad]
        }));
        let deadline = Instant::now() + Duration::from_secs(3);
        while venue.check_health().is_ok() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(venue.check_health().is_err());
        let fees: Vec<_> = venue
            .poll_with_timing()
            .into_iter()
            .filter_map(|e| match e.event {
                OrderEvent::Filled { fee_quote, .. } => Some(fee_quote),
                _ => None,
            })
            .collect();
        assert_eq!(fees.len(), 4);
        for (actual, expected) in fees.into_iter().zip([0.018, 0.045, 0., -0.01]) {
            assert!((actual - expected).abs() < 1e-12);
        }
    }
}

#[test]
fn kraken_futures_stalled_old_connection_cannot_block_fresh_sweep() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(3),
            super::live::futures::cleanup(std::future::pending(), async { Ok(()) }),
        )
        .await
        .unwrap()
        .unwrap();
    });
}

#[test]
fn kraken_futures_waits_for_all_matching_cancel_replies_before_next_chunk() {
    let fake = FakeKraken::start();
    {
        let mut st = fake.state.lock().unwrap();
        st.hold_last_cancel_reply = true;
        for n in 0..51 {
            let id = format!("v{n:02}");
            st.open_orders
                .insert(id.clone(), json!({"order_id":id,"symbol":"PF_XBTUSD"}));
        }
    }
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| drop(connect_futures(&fake).unwrap()));
        let first = wait_for_ws_method(&fake.state, "cancel_order");
        assert_eq!(first["params"]["order_id"].as_array().unwrap().len(), 50);
        std::thread::sleep(Duration::from_millis(100));
        let before_reply = fake.state.lock().unwrap().cancelled_txids.len();
        fake.push_ws(json!({"method":"cancel_order","req_id":first["req_id"],
            "success":true,"result":{"order_id":"v49"}}));
        worker.join().unwrap();
        assert_eq!(before_reply, 50);
    });
    let st = fake.state.lock().unwrap();
    assert_eq!(st.cancelled_txids.len(), 51);
    let ids: Vec<_> = st
        .ws_received
        .iter()
        .filter(|m| m["method"] == "cancel_order")
        .map(|m| m["req_id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, [1, 2]);
}

#[test]
fn kraken_futures_ambiguous_reply_preserves_placement_for_cleanup() {
    for mut reply in [
        json!({"method":"add_order","result":{"order_id":"v1"}}),
        json!({"method":"cancel_order","success":true}),
    ] {
        let fake = FakeKraken::start();
        let mut venue = connect_futures(&fake).unwrap();
        venue.submit(futures_submit("ambiguous", 0.01)).unwrap();
        let sent = wait_for_ws_method(&fake.state, "add_order");
        reply["req_id"] = sent["req_id"].clone();
        fake.push_ws(reply);
        let deadline = Instant::now() + Duration::from_secs(3);
        while venue.check_health().is_ok() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(venue.check_health().is_err());
        assert!(
            !venue
                .poll_with_timing()
                .iter()
                .any(|e| matches!(e.event, OrderEvent::Rejected { .. }))
        );
        drop(venue);
        assert!(fake.state.lock().unwrap().ws_received.iter().any(|m| {
            m["method"] == "cancel_order"
                && m["params"]["cl_ord_id"][0] == sent["params"]["cl_ord_id"]
        }));
    }
}

#[test]
fn kraken_futures_position_mismatch_expires_without_another_frame() {
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    fake.push_ws(json!({
        "channel":"positions", "type":"update",
        "data":{"futures":[{"tradeable":"PF_XBTUSD","size":1.0}]}
    }));
    let deadline = Instant::now() + Duration::from_secs(6);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        venue
            .check_health()
            .unwrap_err()
            .to_string()
            .contains("unexplained")
    );
}

fn pending_futures_order() -> (super::orders::KrakenOrders, Value) {
    let units = super::units::OrderUnits {
        pair: "PF_XBTUSD".into(),
        base: "BTC".into(),
        quote: "USD".into(),
        symbol: "BTCUSDP".into(),
        wsname: None,
        altname: None,
        price_precision: 0,
        qty_precision: 4,
        tick_size: 1.,
        min_quantity: 0.0001,
        min_notional: 0.,
    };
    let mut orders = super::orders::KrakenOrders::new("KRAKEN.BTCUSDP".into(), units, 0);
    orders.queue_submit(futures_submit("a", 0.01), 0).unwrap();
    let request = orders.next_requests("token").pop().unwrap();
    assert!(orders.reply_deadline().is_some());
    (orders, serde_json::from_str(&request.text).unwrap())
}

fn futures_trade(id: &str, remaining: f64) -> Value {
    json!({
        "symbol":"PF_XBTUSD", "exec_type":"trade", "order_id":"v1",
        "exec_id":id, "side":"buy","last_price":45000, "last_qty":0.005,
        "remaining_qty":remaining, "liquidity_ind":"m",
        "fees":[{"asset":"USD","qty":0.045}]
    })
}

#[test]
fn kraken_futures_early_cancel_retries_once_on_first_acceptance() {
    for ack_first in [false, true] {
        let (mut orders, place) = pending_futures_order();
        orders.queue_cancel(cancel_req("a", None));
        let cancel: Value = serde_json::from_str(&orders.next_requests("token")[0].text).unwrap();
        let miss = json!({"req_id":cancel["req_id"], "success":false, "error":"Other:ORDER_FOR_CANCELLATION_NOT_FOUND"});
        let ack = json!({"req_id":place["req_id"],"success":true,"result":{"order_id":"v1"}});
        let mut events = vec![];
        if ack_first {
            orders
                .on_futures_reply("add_order", (&ack).into(), 1, &mut events)
                .unwrap();
        }
        orders
            .on_futures_reply("cancel_order", (&miss).into(), 2, &mut events)
            .unwrap();
        if !ack_first {
            assert!(orders.next_requests("token").is_empty());
            let mut trade = futures_trade("t1", 0.005);
            trade["cl_ord_id"] = place["params"]["cl_ord_id"].clone();
            orders
                .on_futures_execution(serde_json::from_value(trade).unwrap(), 3, &mut events)
                .unwrap();
        }
        assert!(matches!(events[0].0.event, OrderEvent::Accepted { .. }));
        assert_eq!(orders.next_requests("token").len(), 1);
        if !ack_first {
            orders
                .on_futures_reply("add_order", (&ack).into(), 4, &mut events)
                .unwrap();
        }
        assert!(orders.next_requests("token").is_empty());
    }
}

#[test]
fn kraken_futures_session_refusals_never_become_cancel_misses() {
    for error in [
        "Token(s) not found",
        "Invalid session",
        "EAPI:Invalid token",
        "ESession:Invalid session token",
        "ESession:Invalid session",
    ] {
        let (mut orders, _) = pending_futures_order();
        orders.queue_cancel(cancel_req("a", None));
        let cancel: Value = serde_json::from_str(&orders.next_requests("token")[0].text).unwrap();
        let refusal = json!({"req_id":cancel["req_id"],"success":false,"error":error});
        let mut events = vec![];
        assert!(
            orders
                .on_futures_reply("cancel_order", (&refusal).into(), 1, &mut events)
                .is_err()
        );
        assert!(events.is_empty());
        assert_eq!(orders.pending_placement_ids().len(), 1);
    }
}

#[test]
fn kraken_futures_identified_final_fill_releases_earlier_partial_first() {
    let (mut orders, place) = pending_futures_order();
    let mut events = vec![];
    orders
        .on_futures_execution(
            serde_json::from_value(futures_trade("first", 0.005)).unwrap(),
            1,
            &mut events,
        )
        .unwrap();
    let mut last = futures_trade("last", 0.);
    last["cl_ord_id"] = place["params"]["cl_ord_id"].clone();
    orders
        .on_futures_execution(serde_json::from_value(last).unwrap(), 2, &mut events)
        .unwrap();
    assert_eq!(events.len(), 3);
    assert!(
        matches!(&events[1].0.event,OrderEvent::Filled{fill_id,left_book:false,..} if fill_id.as_str()=="first")
    );
    assert!(
        matches!(&events[2].0.event,OrderEvent::Filled{fill_id,left_book:true,..} if fill_id.as_str()=="last")
    );
    assert_eq!((events[1].1, events[2].1), (1, 2));
    let ack = json!({"req_id":place["req_id"],"success":true,"result":{"order_id":"v1"}});
    orders
        .on_futures_reply("add_order", (&ack).into(), 3, &mut events)
        .unwrap();
    assert_eq!(events.len(), 3);
    assert!(orders.reply_deadline().is_none());
}

#[test]
fn kraken_futures_later_submissions_cannot_adopt_unknown_executions() {
    let (mut orders, place) = pending_futures_order();
    let mut events = vec![];
    orders
        .on_futures_execution(
            serde_json::from_value(futures_trade("orphan", 0.005)).unwrap(),
            1,
            &mut events,
        )
        .unwrap();
    orders.queue_submit(futures_submit("b", 0.01), 1).unwrap();
    orders.next_requests("token");
    let ack = json!({"req_id":place["req_id"],"success":true,"result":{"order_id":"unrelated"}});
    assert!(
        orders
            .on_futures_reply("add_order", (&ack).into(), 2, &mut events)
            .is_err()
    );
}

#[test]
fn kraken_futures_resting_order_cancel_does_not_wait_for_pending_cancel() {
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    venue.submit(futures_submit("pending", 0.01)).unwrap();
    wait_for_ws_method(&fake.state, "add_order");
    {
        let mut state = fake.state.lock().unwrap();
        state.hold_client_cancel_reply = true;
        state.open_orders.insert(
            "visible".into(),
            json!({"order_id":"visible","symbol":"PF_XBTUSD","exec_type":"new"}),
        );
    }
    fake.push_ws(json!({"channel":"executions","type":"update","sequence":4,"data":[]}));
    let deadline = Instant::now() + Duration::from_secs(3);
    while fake.state.lock().unwrap().cancelled_txids.is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    {
        let mut state = fake.state.lock().unwrap();
        state.hold_client_cancel_reply = false;
        assert_eq!(state.cancelled_txids, ["visible"]);
    }
    assert!(venue.verify_shutdown().is_err());
}

#[test]
fn kraken_futures_unavailable_margin_preserves_position_without_inventing_collateral() {
    let fake = FakeKraken::start();
    for unavailable in [true, false] {
        let mut state = fake.state.lock().unwrap();
        state.margin_unavailable = unavailable;
        state.omit_collateral = !unavailable;
        drop(state);
        let balances = super::live::futures::balances_with(
            "PF_XBTUSD",
            KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap(),
            &fake.rest_url,
            &fake.ws_url,
        )
        .unwrap();
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].kind, "position");
        assert_eq!(balances[0].amount, "-0.2");
    }
}

#[test]
fn kraken_futures_unbound_trade_blocks_later_orders_until_ack() {
    let (mut orders, first) = pending_futures_order();
    orders.queue_submit(futures_submit("b", 0.01), 0).unwrap();
    let second: Value = serde_json::from_str(&orders.next_requests("token")[0].text).unwrap();
    let mut events = vec![];
    let ack = json!({"req_id":second["req_id"],"success":true,"result":{"order_id":"v2"}});
    orders
        .on_futures_reply("add_order", (&ack).into(), 1, &mut events)
        .unwrap();
    events.clear();
    for (time, id) in [(2, "v1"), (3, "v2")] {
        let mut trade = futures_trade(id, 0.005);
        trade["order_id"] = json!(id);
        orders
            .on_futures_execution(serde_json::from_value(trade).unwrap(), time, &mut events)
            .unwrap();
        assert!(events.is_empty());
    }
    let ack = json!({"req_id":first["req_id"],"success":true,"result":{"order_id":"v1"}});
    orders
        .on_futures_reply("add_order", (&ack).into(), 4, &mut events)
        .unwrap();
    let times: Vec<_> = events
        .iter()
        .filter_map(|(event, t)| matches!(event.event, OrderEvent::Filled { .. }).then_some(*t))
        .collect();
    assert_eq!(times, [2, 3]);
}

#[test]
fn kraken_futures_empty_snapshot_alone_cannot_prove_cancellation() {
    let recording = crate::events::recording::Recording::start();
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    venue.submit(futures_submit("a", 0.005)).unwrap();
    let place = wait_for_ws_method(&fake.state, "add_order");
    fake.push_ws(json!({"method":"add_order","req_id":place["req_id"],"success":true,"result":{"order_id":"v1"}}));
    assert_eq!(poll_events_until(&mut venue, 1).len(), 1);
    let error = venue.verify_shutdown().unwrap_err();
    assert!(error.message().contains("accounting incomplete"), "{error}");
    // The account shows no open orders, so only the position is in doubt.
    let events = recording.take();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["event"], "strategy.position.unconfirmed");
    assert_eq!(events[0]["venue"], "kraken_futures");
}

#[test]
fn kraken_futures_shutdown_accounts_for_a_trade_racing_the_cancel() {
    let fake = FakeKraken::start();
    let mut venue = connect_futures(&fake).unwrap();
    venue.submit(futures_submit("a", 0.005)).unwrap();
    let place = wait_for_ws_method(&fake.state, "add_order");
    fake.push_ws(json!({"method":"add_order","req_id":place["req_id"],"success":true,"result":{"order_id":"v1"}}));
    poll_events_until(&mut venue, 1);
    std::thread::scope(|scope| {
        let done = scope.spawn(|| venue.verify_shutdown());
        wait_for_ws_method(&fake.state, "cancel_order");
        fake.push_ws(json!({"channel":"executions","type":"update","sequence":2,"data":[futures_trade("final",0.)]}));
        done.join().unwrap().unwrap();
    });
    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(&events[0].event,OrderEvent::Filled{fill_id,..} if fill_id.as_str()=="final"));
}

/// An IOC as `OrderManager` builds a strategy's: both fields say so.
#[test]
fn a_strategy_ioc_is_sent_as_ioc() {
    let units = super::units::OrderUnits {
        pair: "BTC/USD".into(),
        base: "BTC".into(),
        quote: "USD".into(),
        symbol: "BTCUSD".into(),
        wsname: None,
        altname: None,
        price_precision: 1,
        qty_precision: 8,
        tick_size: 0.1,
        min_quantity: 0.0001,
        min_notional: 5.0,
    };
    let spot = super::orders::KrakenOrders::new("KRAKEN.BTCUSD".into(), units, 0);
    let (mut futures, _) = pending_futures_order();
    let _ = futures.next_requests("token");
    for (mut orders, submit) in [
        (spot, submit_req("ioc", Side::Buy, 45_000.0, 0.01, false)),
        (futures, futures_submit("ioc", 0.01)),
    ] {
        let ioc = SubmitOrderRequest {
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            post_only: false,
            ..submit
        };
        orders.queue_submit(ioc, 0).unwrap();
        let sent: Value = serde_json::from_str(&orders.next_requests("token")[0].text).unwrap();
        assert_eq!(sent["params"]["time_in_force"], "ioc", "{sent}");
    }
}

fn sent_spot() -> (super::orders::KrakenOrders, String) {
    let units = super::units::OrderUnits {
        pair: "BTC/USD".into(),
        base: "BTC".into(),
        quote: "USD".into(),
        symbol: "BTCUSD".into(),
        wsname: None,
        altname: None,
        price_precision: 1,
        qty_precision: 8,
        tick_size: 0.1,
        min_quantity: 0.0001,
        min_notional: 5.0,
    };
    let mut spot = super::orders::KrakenOrders::new("KRAKEN.BTCUSD".into(), units, 0);
    spot.queue_submit(submit_req("test", Side::Buy, 45000., 0.01, false), 0)
        .unwrap();
    let request: Value = serde_json::from_str(&spot.next_requests("token")[0].text).unwrap();
    (
        spot,
        request["params"]["cl_ord_id"].as_str().unwrap().to_owned(),
    )
}

#[test]
fn generated_native_recovery_history() {
    use crate::recovery::{generated, native::Recovery};
    for schedule in generated::schedules() {
        let (mut spot, cid) = sent_spot();
        let mut recovery = Recovery::new(
            "Kraken",
            tokio::time::Instant::now() + Duration::from_secs(10),
            false,
        )
        .unwrap();
        schedule.replay("test",0.003,false,|page|{
            if page.reconnect {recovery.interrupt(page);}
            let mut data=vec![];
            for _ in page.cancellations(){
                data.push(json!({"exec_type":"canceled","cl_ord_id":cid,"order_id":"O","cum_qty":0.006}));
            }
            for trade in page.trades(){
                data.push(json!({"exec_type":"trade","cl_ord_id":cid,"order_id":"O","trade_id":trade,"last_qty":0.003,"last_price":45000.}));
            }
            let events=spot.on_message(&json!({"channel":"executions","data":data}),1).unwrap();
            (events.into_iter().map(|e|e.event).collect(),recovery.live_orders_ready(&spot.ledger).unwrap())
        });
        assert_eq!(spot.base_balance_lots(), 600000);
        assert!(
            recovery
                .balance(
                    Default::default(),
                    "BTC",
                    Ok(0.006),
                    spot.base_balance_lots() as f64 * 1e-8,
                    1e-10,
                    false
                )
                .unwrap()
        );
        recovery.drained().unwrap();
    }
}

#[test]
fn trade_beyond_terminal_total_does_not_change_balance() {
    let (mut spot, cid) = sent_spot();
    let message = json!({"channel":"executions","data":[
        {"exec_type":"canceled","cl_ord_id":cid,"cum_qty":0.003},
        {"exec_type":"trade","cl_ord_id":cid,"trade_id":1,"last_qty":0.006,"last_price":45000.}
    ]});
    assert!(spot.on_message(&message, 1).is_err());
    assert_eq!(spot.base_balance_lots(), 0);
    assert!(!spot.ledger.settled());
}

#[test]
fn final_trade_before_earlier_trade_keeps_order_outstanding() {
    let (mut spot, cid) = sent_spot();
    for (trade, status, done) in [(2, "filled", false), (1, "partially_filled", true)] {
        let message = json!({"channel":"executions","data":[
            {"exec_type":"trade","order_status":status,"cl_ord_id":cid,"trade_id":trade,
             "last_qty":0.005,"last_price":45000.}
        ]});
        let events = spot.on_message(&message, 1).unwrap();
        assert!(
            matches!(events.last().unwrap().event, OrderEvent::Filled { left_book, .. } if left_book == done)
        );
        assert_eq!(spot.ledger.settled(), done);
    }
    assert_eq!(spot.base_balance_lots(), 1_000_000);
}

#[test]
fn full_rest_trade_cannot_hide_conflicting_order_history() {
    use super::rest::{RestOrderInfo, RestTrade};
    let (mut spot, cid) = sent_spot();
    spot.bind_order_id(&cid, "O").unwrap();
    let mut trade = RestTrade {
        exec_id: "1".into(),
        order_id: "O".into(),
        price: 45000.,
        qty: 0.01,
        fee: 0.,
        maker: true,
        time_ns: 5,
    };
    spot.apply_rest_trade(&trade, 6).unwrap();
    assert!(spot.apply_rest_trade(&trade, 6).unwrap().is_empty());
    let mut info = RestOrderInfo {
        status: "closed".into(),
        vol_exec: 0.01,
        close_time_ns: Some(5),
    };
    assert!(
        spot.settle_from_rest(&cid, Some("O"), Some(&info), 6)
            .unwrap()
            .0
    );
    info.vol_exec = 0.005;
    assert!(
        spot.settle_from_rest(&cid, Some("O"), Some(&info), 6)
            .is_err()
    );
    trade.exec_id = "2".into();
    assert!(spot.apply_rest_trade(&trade, 6).is_err());
    assert_eq!(spot.base_balance_lots(), 1_000_000);
}

#[test]
fn closed_spot_order_checks_both_ids() {
    let (mut spot, cid) = sent_spot();
    let row = json!({"channel":"executions","data":[{"exec_type":"canceled","order_id":"O","cl_ord_id":cid,"cum_qty":0.}]});
    spot.on_message(&row, 1).unwrap();
    assert!(spot.on_message(&row, 2).unwrap().is_empty());
    for report in [
        json!({"exec_type":"canceled","order_id":"O","cum_qty":0.005}),
        json!({"exec_type":"new","cl_ord_id":cid}),
    ] {
        assert!(
            spot.on_message(&json!({"channel":"executions","data":[report]}), 2)
                .is_err()
        );
    }
}
