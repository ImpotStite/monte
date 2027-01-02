//! Fake-venue integration tests for Polymarket CLOB live order entry.
//!
//! Spins up a local mock HTTP + WebSocket server implementing Polymarket's CLOB
//! V2 endpoints (`/book`, `/markets/{id}`, `/order`, `/cancel-market-orders`,
//! `/data/orders`, `/data/order/{id}`, `/data/trades`, `/balance-allowance`)
//! and authenticated User WebSocket channel.

use super::live::{
    PolymarketBalanceParams, PolymarketLiveConfig, PolymarketNetwork,
    connect_polymarket_live_venue_with_limits, log_refused_final_cancels,
    read_polymarket_wallet_balances,
};
use super::signing::{PolymarketApiCredentials, PolymarketSignatureType};
use crate::live_session::RecoveryLimits;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

const TEST_PRIVATE_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const TEST_TOKEN_ID: &str =
    "680365523289402212777539161929193033256950430613224179496882687630311948288";
const TEST_CONDITION_ID: &str =
    "0xf6e7c89ec4b5d3c887ed9b70dfbcac9392e287367783ce475d32e8c16ed9f61c";
const TEST_INSTRUMENT: &str = "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172";

#[derive(Default)]
struct FakeClobState {
    next_order_seq: u64,
    open_orders: HashMap<String, Value>,
    order_statuses: HashMap<String, String>,
    trades: Vec<Value>,
    trade_reads: usize,
    trades_after: Option<u64>,
    fail_fee_read: bool,
    fail_trade_read: Option<usize>,
    conditional_balance_atoms: u128,
    collateral_balance_atoms: u128,
    reject_post_order_with: Option<(u16, String)>,
    unmatched_next_order: bool,
    cancel_market_orders_calls: usize,
    heartbeat_delay: Duration,
    order_delay: Duration,
    heartbeat_ids: Vec<Value>,
    heartbeat_mismatches: usize,
    http_requests: usize,
    ws_connections: usize,
    submitted_orders: Vec<Value>,
}

struct FakeClobServer {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeClobState>>,
    ws_tx: broadcast::Sender<String>,
    drop_ws_tx: broadcast::Sender<()>,
}

impl FakeClobServer {
    fn start(initial_state: FakeClobState) -> Self {
        let state = Arc::new(Mutex::new(initial_state));
        let (ws_tx, _) = broadcast::channel::<String>(64);
        let (drop_ws_tx, _) = broadcast::channel::<()>(16);

        let (rest_addr_tx, rest_addr_rx) = std::sync::mpsc::channel();
        let (ws_addr_tx, ws_addr_rx) = std::sync::mpsc::channel();

        let state_http = Arc::clone(&state);
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                rest_addr_tx.send(listener.local_addr().unwrap()).unwrap();
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let st = Arc::clone(&state_http);
                    tokio::spawn(async move {
                        handle_http_connection(&mut stream, &st).await;
                    });
                }
            });
        });

        let state_ws = Arc::clone(&state);
        let ws_tx_bg = ws_tx.clone();
        let drop_ws_bg = drop_ws_tx.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                ws_addr_tx.send(listener.local_addr().unwrap()).unwrap();
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let st = Arc::clone(&state_ws);
                    let mut rx = ws_tx_bg.subscribe();
                    let mut drop_rx = drop_ws_bg.subscribe();
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        {
                            let mut guard = st.lock().unwrap();
                            guard.ws_connections += 1;
                        }
                        loop {
                            tokio::select! {
                                msg = ws.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(txt))) if txt.trim() == "PING" => {
                                            let _ = ws.send(Message::Text("PONG".into())).await;
                                        }
                                        Some(Ok(Message::Text(_))) => {}
                                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                                        _ => {}
                                    }
                                }
                                push = rx.recv() => {
                                    if let Ok(payload) = push {
                                        if ws.send(Message::Text(payload.into())).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                _ = drop_rx.recv() => {
                                    let _ = ws.close(None).await;
                                    break;
                                }
                            }
                        }
                    });
                }
            });
        });

        let rest_addr = rest_addr_rx.recv().unwrap();
        let ws_addr = ws_addr_rx.recv().unwrap();
        Self {
            rest_url: format!("http://{rest_addr}"),
            ws_url: format!("ws://{ws_addr}/ws/user"),
            state,
            ws_tx,
            drop_ws_tx,
        }
    }

    fn config(&self) -> PolymarketLiveConfig {
        PolymarketLiveConfig {
            instrument: InstrumentId::from(TEST_INSTRUMENT),
            token_id: TEST_TOKEN_ID.to_owned(),
            tick_size: 0.01,
            network: PolymarketNetwork::Mainnet,
            signature_type: PolymarketSignatureType::Eoa,
            funder_address: None,
            private_key_hex: TEST_PRIVATE_KEY.to_owned(),
            credentials: PolymarketApiCredentials::new(
                "00000000-0000-0000-0000-000000000000".to_owned(),
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
                "test-passphrase".to_owned(),
            )
            .unwrap(),
            use_exchange_v3: false,
            enable_heartbeats: false,
            builder_code: None,
            rest_url_override: Some(self.rest_url.clone()),
            ws_url_override: Some(self.ws_url.clone()),
        }
    }
}

async fn handle_http_connection(
    stream: &mut tokio::net::TcpStream,
    state: &Arc<Mutex<FakeClobState>>,
) {
    let mut raw = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => raw.extend_from_slice(&chunk[..n]),
        }
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if raw.len() > 131_072 {
            return;
        }
    };
    let headers_str = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let content_length = headers_str
        .lines()
        .skip(1)
        .find_map(|line| {
            let (name, val) = line.split_once(':')?;
            if name.trim().eq_ignore_ascii_case("content-length") {
                val.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while raw.len() < body_start + content_length {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&chunk[..n]),
        }
    }
    let mut lines = headers_str.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let body_end = (body_start + content_length).min(raw.len());
    let body = String::from_utf8_lossy(&raw[body_start..body_end]);

    let (status, resp_body) = route_http(method, path, query, &body, state);
    if path == "/order" && method == "POST" {
        let delay = state.lock().unwrap().order_delay;
        tokio::time::sleep(delay).await;
    }
    if path == "/v1/heartbeats" {
        let delay = state.lock().unwrap().heartbeat_delay;
        tokio::time::sleep(delay).await;
    }
    let response = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
        resp_body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

fn route_http(
    method: &str,
    path: &str,
    query: &str,
    body: &str,
    state: &Arc<Mutex<FakeClobState>>,
) -> (u16, String) {
    let mut st = state.lock().unwrap();
    st.http_requests += 1;
    match (method, path) {
        ("POST", "/v1/heartbeats") => {
            let request: Value = serde_json::from_str(body).unwrap();
            st.heartbeat_ids.push(request["heartbeat_id"].clone());
            if st.heartbeat_mismatches > 0 {
                st.heartbeat_mismatches -= 1;
                return (
                    400,
                    json!({
                        "error_msg": "Invalid Heartbeat ID", "heartbeat_id": "expected"
                    })
                    .to_string(),
                );
            }
            (
                200,
                json!({"heartbeat_id": format!("id-{}", st.heartbeat_ids.len())}).to_string(),
            )
        }
        ("GET", "/book") => (
            200,
            json!({
                "market": TEST_CONDITION_ID,
                "asset_id": TEST_TOKEN_ID,
                "tick_size": "0.01",
                "min_order_size": "5",
                "neg_risk": false,
                "bids": [],
                "asks": []
            })
            .to_string(),
        ),
        ("GET", p) if p.starts_with("/markets/") => (
            200,
            json!({
                "condition_id": TEST_CONDITION_ID,
                "market_slug": "btc-updown-5m-1796977800",
                "enable_order_book": true,
                "closed": false,
                "archived": false,
                "neg_risk": false,
                "minimum_tick_size": 0.01,
                "minimum_order_size": 5.0,
                "tokens": [
                    { "token_id": TEST_TOKEN_ID, "outcome": "Up" }
                ]
            })
            .to_string(),
        ),
        ("GET", p) if p.starts_with("/clob-markets/") && st.fail_fee_read => {
            (503, "fee lookup unavailable".to_owned())
        }
        ("GET", p) if p == format!("/clob-markets/{TEST_CONDITION_ID}") => (
            200,
            json!({ "c": TEST_CONDITION_ID, "fd": { "r": 0.05, "e": 1, "to": true } }).to_string(),
        ),
        ("GET", "/balance-allowance") => {
            let bal = if query.contains("COLLATERAL") {
                st.collateral_balance_atoms
            } else if query.contains("CONDITIONAL-V2") == query.contains(TEST_TOKEN_ID) {
                st.conditional_balance_atoms
            } else {
                0
            };
            (200, json!({ "balance": bal.to_string() }).to_string())
        }
        ("GET", "/data/orders") => {
            let data: Vec<Value> = st.open_orders.values().cloned().collect();
            (
                200,
                json!({ "data": data, "next_cursor": "LTE=" }).to_string(),
            )
        }
        ("GET", p) if p.starts_with("/data/order/") => {
            let id = p.trim_start_matches("/data/order/");
            let status = st
                .order_statuses
                .get(id)
                .cloned()
                .unwrap_or_else(|| "CANCELED".to_owned());
            (
                200,
                json!({
                    "id": id,
                    "status": status,
                    "market": TEST_CONDITION_ID,
                    "asset_id": TEST_TOKEN_ID,
                    "side": "BUY",
                    "original_size": "10",
                    "size_matched": "0",
                    "price": "0.50"
                })
                .to_string(),
            )
        }
        ("GET", "/data/trades") => {
            st.trade_reads += 1;
            if st.fail_trade_read == Some(st.trade_reads) {
                return (503, json!({"errorMsg": "transient error"}).to_string());
            }
            st.trades_after = query
                .split('&')
                .find_map(|part| part.strip_prefix("after=")?.parse().ok());
            let trades: Vec<_> = st
                .trades
                .iter()
                .filter(|trade| {
                    let matched = trade["match_time"].as_u64();
                    matched
                        .zip(st.trades_after)
                        .is_none_or(|(time, after)| time > after)
                })
                .cloned()
                .map(|mut trade| {
                    let status = trade["status"].as_str().unwrap();
                    trade["status"] = json!(format!("TRADE_STATUS_{status}"));
                    trade
                })
                .collect();
            (
                200,
                json!({ "data": trades, "next_cursor": "LTE=" }).to_string(),
            )
        }
        ("POST", "/order") => {
            if let Some((code, msg)) = st.reject_post_order_with.take() {
                return (code, json!({ "errorMsg": msg }).to_string());
            }
            let posted = serde_json::from_str::<Value>(body).unwrap_or(Value::Null);
            let usdc = posted["order"]["makerAmount"].as_str().unwrap_or("");
            if posted["orderType"] == "FAK"
                && posted["order"]["side"] == "BUY"
                && !usdc.ends_with("0000")
            {
                let msg = "invalid amounts, the market buy orders maker amount supports a max \
                           accuracy of 2 decimals, taker amount a max of 4 decimals";
                return (400, json!({ "error": msg }).to_string());
            }
            st.submitted_orders.push(posted);
            st.next_order_seq += 1;
            let oid = format!("0xorder{:04}", st.next_order_seq);
            let status = if st.unmatched_next_order {
                st.unmatched_next_order = false;
                "unmatched"
            } else {
                st.open_orders.insert(
                    oid.clone(),
                    json!({
                        "id": oid,
                        "status": "LIVE",
                        "market": TEST_CONDITION_ID,
                        "asset_id": TEST_TOKEN_ID,
                        "side": "BUY",
                        "original_size": "10",
                        "size_matched": "0",
                        "price": "0.50"
                    }),
                );
                st.order_statuses.insert(oid.clone(), "LIVE".to_owned());
                "live"
            };
            (
                200,
                json!({
                    "success": true,
                    "orderID": oid,
                    "status": status,
                    "makingAmount": "",
                    "takingAmount": "",
                    "transactionsHashes": [],
                    "tradeIDs": []
                })
                .to_string(),
            )
        }
        ("DELETE", "/order") => {
            let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            let oid = parsed["orderID"].as_str().unwrap_or("").to_owned();
            if st.open_orders.remove(&oid).is_some() {
                st.order_statuses.insert(oid.clone(), "CANCELED".to_owned());
                (
                    200,
                    json!({ "canceled": [oid], "not_canceled": {} }).to_string(),
                )
            } else {
                (
                    200,
                    json!({
                        "canceled": [],
                        "not_canceled": { oid: "order already canceled" }
                    })
                    .to_string(),
                )
            }
        }
        ("DELETE", "/cancel-market-orders") => {
            st.cancel_market_orders_calls += 1;
            let mut canceled = Vec::new();
            let own_ids: Vec<String> = st
                .open_orders
                .iter()
                .filter(|(_, v)| v["asset_id"].as_str() == Some(TEST_TOKEN_ID))
                .map(|(k, _)| k.clone())
                .collect();
            for id in own_ids {
                st.open_orders.remove(&id);
                st.order_statuses.insert(id.clone(), "CANCELED".to_owned());
                canceled.push(id);
            }
            (
                200,
                json!({ "canceled": canceled, "not_canceled": {} }).to_string(),
            )
        }
        _ => (
            404,
            json!({ "error": format!("unhandled {method} {path}") }).to_string(),
        ),
    }
}

// Recovery can emit reconciled order events before the new socket opens.
fn wait_for_connections(server: &FakeClobServer, venue: &mut crate::WorkerVenue, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().ws_connections < count {
        venue.check_health().unwrap();
        assert!(
            Instant::now() < deadline,
            "expected WebSocket connection {count}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    venue.check_health().unwrap();
}

fn wait_for_events(venue: &mut crate::WorkerVenue, min_count: usize) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut events = Vec::new();
    while events.len() < min_count && Instant::now() < deadline {
        events.extend(venue.poll());
        if events.len() < min_count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    events
}

fn submit_req(
    id: &str,
    side: Side,
    price: f64,
    qty: f64,
    order_type: OrderType,
    post_only: bool,
) -> SubmitOrderRequest {
    let time_in_force = match order_type {
        OrderType::Limit => TimeInForce::Gtc,
        OrderType::Ioc => TimeInForce::Ioc,
    };
    SubmitOrderRequest {
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from(TEST_INSTRUMENT),
        side,
        price,
        quantity: qty,
        order_type,
        time_in_force,
        post_only,
        reference_price: None,
        timestamp: 1_000,
    }
}

fn cancel_req(
    id: &str,
    venue_order_id: Option<monte_core::VenueOrderId>,
    side: Side,
    timestamp: u64,
) -> CancelOrderRequest {
    CancelOrderRequest {
        internal_order_id: InternalOrderId::from(id),
        venue_order_id,
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from(TEST_INSTRUMENT),
        side,
        timestamp,
    }
}

#[tokio::test]
async fn direct_post_only_fak_is_rejected_without_an_http_request() {
    use super::rest::PolymarketRestClient;
    use super::signing::{PostOrderBody, SignedOrderWire};

    let server = FakeClobServer::start(FakeClobState::default());
    let client =
        PolymarketRestClient::new(&server.rest_url, [0; 20], server.config().credentials).unwrap();
    let body = PostOrderBody {
        order_type: "FAK",
        post_only: Some(true),
        owner: "test".into(),
        defer_exec: None,
        order: SignedOrderWire {
            salt: 1,
            maker: "maker".into(),
            signer: "signer".into(),
            token_id: TEST_TOKEN_ID.into(),
            maker_amount: "500000".into(),
            taker_amount: "1000000".into(),
            side: "BUY",
            expiration: "0".into(),
            signature_type: 0,
            timestamp: "1".into(),
            metadata: String::new(),
            builder: String::new(),
            signature: "test".into(),
        },
    };
    let error = client.post_order(&body).await.unwrap_err();
    assert!(error.message.contains("cannot be post_only"));
    assert_eq!(server.state.lock().unwrap().http_requests, 0);
}

fn with_stale_order() -> FakeClobState {
    let mut initial = FakeClobState::default();
    initial.conditional_balance_atoms = 10_000_000;
    // Seed a stale resting order on our token so startup cancels it.
    initial.open_orders.insert(
        "0xstale".to_owned(),
        json!({
            "id": "0xstale",
            "status": "LIVE",
            "market": TEST_CONDITION_ID,
            "asset_id": TEST_TOKEN_ID
        }),
    );
    initial
}

#[test]
fn startup_cancels_resting_orders_before_failing_fee_lookup() {
    let mut initial = with_stale_order();
    initial.fail_fee_read = true;
    let server = FakeClobServer::start(initial);
    let err = connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
        .err()
        .expect("startup must fail when fees are unavailable");
    assert!(err.to_string().contains("503"), "{err}");
    let state = server.state.lock().unwrap();
    assert_eq!(state.cancel_market_orders_calls, 1);
    assert!(state.open_orders.is_empty());
}

#[test]
fn wallet_balances_read_shares_of_either_protocol_version() {
    let ctf_token = "63563009510989471204377539732457086916124654411092982704760023438039220215330";
    let server = FakeClobServer::start(FakeClobState {
        conditional_balance_atoms: 10_000_000,
        ..Default::default()
    });
    for token_id in [ctf_token, TEST_TOKEN_ID] {
        let balances = read_polymarket_wallet_balances(&PolymarketBalanceParams {
            rest_url: server.rest_url.clone(),
            token_id: token_id.to_owned(),
            outcome_label: "Up".to_owned(),
            signer_address: [0; 20],
            signature_type: PolymarketSignatureType::Eoa,
            credentials: server.config().credentials,
        })
        .unwrap();
        assert_eq!(balances[0].amount, "10.000000", "{token_id}");
    }
}

#[test]
fn startup_fee_applies_to_taker_fill() {
    let server = FakeClobServer::start(FakeClobState::default());
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();
    venue
        .submit(submit_req(
            "take",
            Side::Buy,
            0.50,
            10.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let accepted = wait_for_events(&mut venue, 1);
    let OrderEvent::Accepted { venue_order_id, .. } = &accepted[0] else {
        panic!("expected acceptance, got {accepted:?}");
    };
    let trade = json!({
        "event_type": "trade",
        "id": "trade-taker",
        "market": TEST_CONDITION_ID,
        "asset_id": TEST_TOKEN_ID,
        "taker_order_id": venue_order_id.as_str(),
        "trader_side": "TAKER",
        "side": "BUY",
        "size": "5",
        "price": "0.50",
        "fee_rate_bps": "0",
        "status": "MATCHED"
    });
    server.ws_tx.send(trade.to_string()).unwrap();
    let fills = wait_for_events(&mut venue, 1);
    assert!(
        matches!(
            &fills[0],
            OrderEvent::Filled { liquidity: FillLiquidity::Aggressive, fee_quote, .. }
                if *fee_quote == 0.0625
        ),
        "expected market taker fee, got {fills:?}"
    );
}

#[test]
fn submits_fills_deduplicates_and_cancels_orders() {
    let server = FakeClobServer::start(with_stale_order());
    let (mut venue, info) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();
    assert_eq!(info.definition.token_id, TEST_TOKEN_ID);
    assert_eq!(server.state.lock().unwrap().cancel_market_orders_calls, 1);

    // Submit a resting GTC buy.
    venue
        .submit(submit_req(
            "ord-1",
            Side::Buy,
            0.50,
            10.0,
            OrderType::Limit,
            true,
        ))
        .unwrap();
    let events = wait_for_events(&mut venue, 1);
    let venue_id = match &events[0] {
        OrderEvent::Accepted {
            internal_order_id,
            venue_order_id,
            ..
        } => {
            assert_eq!(internal_order_id.as_str(), "ord-1");
            venue_order_id.clone()
        }
        other => panic!("expected Accepted, got {other:?}"),
    };

    // Push a MATCHED maker fill on User WS, then a duplicate CONFIRMED for the same trade.
    let trade_msg = |status: &str| {
        json!({
            "event_type": "trade",
            "id": "trade-1",
            "market": TEST_CONDITION_ID,
            "asset_id": TEST_TOKEN_ID,
            "side": "SELL",
            "size": "4",
            "price": "0.50",
            "status": status,
            "match_time_micro": "1796977861000000",
            "maker_orders": [{
                "order_id": venue_id.as_str(),
                "asset_id": TEST_TOKEN_ID,
                "matched_amount": "4",
                "price": "0.50"
            }]
        })
        .to_string()
    };
    server.ws_tx.send(trade_msg("MATCHED")).unwrap();
    server.ws_tx.send(trade_msg("CONFIRMED")).unwrap();

    let fill_events = wait_for_events(&mut venue, 1);
    assert_eq!(fill_events.len(), 1);
    match &fill_events[0] {
        OrderEvent::Filled {
            internal_order_id,
            liquidity,
            price,
            quantity,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(internal_order_id.as_str(), "ord-1");
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert_eq!(*price, 0.50);
            assert_eq!(*quantity, 4.0);
            assert_eq!(*fee_quote, 0.0);
            assert!(!left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // Cancel the remaining resting quantity.
    venue
        .cancel(cancel_req("ord-1", Some(venue_id), Side::Buy, 2_000))
        .unwrap();
    let cancel_events = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &cancel_events[0],
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "ord-1"
    ));
}

#[test]
fn startup_refuses_foreign_market_resting_orders() {
    let mut initial = FakeClobState::default();
    initial.open_orders.insert(
        "0xforeign".to_owned(),
        json!({
            "id": "0xforeign",
            "status": "LIVE",
            "market": "0x0000000000000000000000000000000000000000000000000000000000000099",
            "asset_id": "999999999"
        }),
    );
    let server = FakeClobServer::start(initial);
    let err = connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
        .err()
        .expect("expected startup to fail on foreign market order");
    assert!(
        err.to_string().contains("another market"),
        "expected foreign market error, got: {err}"
    );
}

#[test]
fn cancel_all_cancels_multiple_resting_orders() {
    let server = FakeClobServer::start(FakeClobState::default());
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();

    venue
        .submit(submit_req(
            "a",
            Side::Buy,
            0.45,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    venue
        .submit(submit_req(
            "b",
            Side::Sell,
            0.55,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let accepted = wait_for_events(&mut venue, 2);
    assert_eq!(accepted.len(), 2);

    venue
        .cancel_all(vec![
            cancel_req("a", None, Side::Buy, 3_000),
            cancel_req("b", None, Side::Sell, 3_000),
        ])
        .unwrap();
    let canceled = wait_for_events(&mut venue, 2);
    assert_eq!(canceled.len(), 2);
    assert!(
        canceled
            .iter()
            .all(|e| matches!(e, OrderEvent::CancelAccepted { .. }))
    );
}

#[test]
fn reconnect_preserves_heartbeat_and_retries_with_expected_id() {
    let server = FakeClobServer::start(Default::default());
    let mut config = server.config();
    config.enable_heartbeats = true;
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(config, RecoveryLimits::default()).unwrap();
    {
        let mut state = server.state.lock().unwrap();
        assert_eq!(state.heartbeat_ids, [json!("")]);
        state.heartbeat_mismatches = 1;
    }
    server.drop_ws_tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while server.state.lock().unwrap().heartbeat_ids.len() < 3 {
        venue.check_health().unwrap();
        assert!(
            Instant::now() < deadline,
            "heartbeat not restored on reconnect"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let state = server.state.lock().unwrap();
    assert_eq!(
        state.heartbeat_ids,
        [json!(""), json!("id-1"), json!("expected")]
    );
    assert_eq!(state.ws_connections, 2);
}

#[test]
fn slow_order_crossing_heartbeat_expiry_reconciles_before_queued_submit() {
    let server = FakeClobServer::start(FakeClobState {
        order_delay: Duration::from_secs(11),
        ..Default::default()
    });
    let mut config = server.config();
    config.enable_heartbeats = true;
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(config, RecoveryLimits::default()).unwrap();
    for id in ["slow", "queued"] {
        venue
            .submit(submit_req(
                id,
                Side::Buy,
                0.50,
                10.0,
                OrderType::Limit,
                true,
            ))
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(16);
    while server.state.lock().unwrap().heartbeat_ids.len() < 2 {
        venue.check_health().unwrap();
        assert!(Instant::now() < deadline, "heartbeat was not restored");
        std::thread::sleep(Duration::from_millis(20));
    }
    let state = server.state.lock().unwrap();
    assert_eq!(state.submitted_orders.len(), 1);
    assert_eq!(state.cancel_market_orders_calls, 1);
    assert_eq!(state.ws_connections, 2);
    assert!(state.open_orders.is_empty());
    assert!(venue.poll().iter().any(|event| matches!(
        event, OrderEvent::Rejected { internal_order_id, reason: RejectReason::Reconnecting(_), .. }
            if internal_order_id.as_str() == "queued"
    )));
}

#[test]
fn slow_heartbeat_does_not_enable_order_entry() {
    let server = FakeClobServer::start(FakeClobState {
        heartbeat_delay: Duration::from_secs(6),
        ..Default::default()
    });
    let mut config = server.config();
    config.enable_heartbeats = true;
    let error = connect_polymarket_live_venue_with_limits(config, RecoveryLimits::default())
        .err()
        .expect("delayed heartbeat must block startup");
    assert!(error.to_string().contains("heartbeat timed out"), "{error}");
}

#[test]
fn repeated_heartbeat_mismatch_blocks_startup_after_one_retry() {
    let server = FakeClobServer::start(FakeClobState {
        heartbeat_mismatches: 2,
        ..Default::default()
    });
    let mut config = server.config();
    config.enable_heartbeats = true;
    let error = connect_polymarket_live_venue_with_limits(config, RecoveryLimits::default())
        .err()
        .expect("startup must fail without a valid heartbeat");
    assert!(error.to_string().contains("heartbeat failed"), "{error}");
    assert_eq!(
        server.state.lock().unwrap().heartbeat_ids,
        [json!(""), json!("expected")]
    );
}

#[test]
fn reconnects_and_reconciles_missed_fill_and_canceled_order() {
    let mut initial = FakeClobState::default();
    initial.conditional_balance_atoms = 10_000_000;
    let server = FakeClobServer::start(initial);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(50),
    };
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), limits).unwrap();

    venue
        .submit(submit_req(
            "r1",
            Side::Buy,
            0.50,
            10.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    let venue_id = match &evs[0] {
        OrderEvent::Accepted { venue_order_id, .. } => venue_order_id.as_str().to_owned(),
        other => panic!("expected Accepted, got {other:?}"),
    };

    // Simulate a fill + cancel happening while the User WS is dropped.
    {
        let mut st = server.state.lock().unwrap();
        st.trades.push(json!({
            "id": "missed-trade-1",
            "taker_order_id": "",
            "market": TEST_CONDITION_ID,
            "asset_id": TEST_TOKEN_ID,
            "side": "SELL",
            "size": "5",
            "price": "0.50",
            "status": "CONFIRMED",
            "match_time_micro": "1796977865000000",
            "maker_orders": [{
                "order_id": venue_id,
                "asset_id": TEST_TOKEN_ID,
                "matched_amount": "5",
                "price": "0.50"
            }]
        }));
        st.order_statuses
            .insert(venue_id.clone(), "CANCELED".to_owned());
        st.open_orders.remove(&venue_id);
        // Balance increased from 10 to 15 shares due to the 5-share buy fill.
        st.conditional_balance_atoms = 15_000_000;
    }
    let _ = server.drop_ws_tx.send(());

    let recovered = wait_for_events(&mut venue, 2);
    assert!(
        recovered.iter().any(
            |e| matches!(e, OrderEvent::Filled { quantity, .. } if (*quantity - 5.0).abs() < 1e-9)
        ),
        "expected reconciled fill, got {recovered:?}"
    );
    assert!(
        recovered
            .iter()
            .any(|e| matches!(e, OrderEvent::Expired { .. })),
        "expected reconciled Expired for unsolicited cancel, got {recovered:?}"
    );
    wait_for_connections(&server, &mut venue, 2);
}

#[test]
fn reconnect_waits_for_individual_confirmations_when_failed_fills_offset() {
    let mut initial = FakeClobState::default();
    initial.conditional_balance_atoms = 10_000_000;
    let server = FakeClobServer::start(initial);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        // The second poll falls outside normal settlement but within
        // the grace period granted by the first FAILED trade.
        settle: Duration::from_millis(10),
        poll: Duration::from_millis(25),
    };
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), limits).unwrap();
    // Place both matches just inside the startup history window.
    let matched_at = server.state.lock().unwrap().trades_after.unwrap() + 1;
    for (id, side) in [("buy", Side::Buy), ("sell", Side::Sell)] {
        venue
            .submit(submit_req(id, side, 0.50, 5.0, OrderType::Limit, false))
            .unwrap();
        let accepted = wait_for_events(&mut venue, 1);
        let OrderEvent::Accepted { venue_order_id, .. } = &accepted[0] else {
            panic!("expected acceptance, got {accepted:?}");
        };
        let trade = json!({
            "event_type": "trade", "id": id, "market": TEST_CONDITION_ID,
            "asset_id": TEST_TOKEN_ID, "size": "5", "price": "0.50",
            "status": "MATCHED", "match_time": matched_at, "taker_order_id": venue_order_id.as_str()
        });
        server.ws_tx.send(trade.to_string()).unwrap();
        let fills = wait_for_events(&mut venue, 1);
        assert!(matches!(fills[0], OrderEvent::Filled { .. }));
        server.state.lock().unwrap().trades.push(trade);
    }
    // After a full second a fresh now-60 cutoff would hide both matches.
    // Recover once with net zero and neither trade confirmed.
    std::thread::sleep(Duration::from_secs(1));
    server.drop_ws_tx.send(()).unwrap();
    wait_for_connections(&server, &mut venue, 2);
    for trade in &mut server.state.lock().unwrap().trades {
        trade["status"] = json!("FAILED");
    }
    let reads = server.state.lock().unwrap().trade_reads;
    server.state.lock().unwrap().fail_trade_read = Some(reads + 2);
    server.drop_ws_tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        venue.check_health().unwrap();
        {
            let mut state = server.state.lock().unwrap();
            assert_eq!(state.ws_connections, 2, "reconnected before confirmation");
            if state.trade_reads >= reads + 3 {
                for trade in &mut state.trades {
                    trade["status"] = json!("CONFIRMED");
                }
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "expected a retry after a transient trade read error"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    wait_for_connections(&server, &mut venue, 3);
    assert!(venue.poll().is_empty(), "confirmation duplicated a fill");
}

/// The HTTP client returns only with the response, so `send_done_ts` stays
/// empty; the response still times the answer.
#[test]
fn a_rest_send_leaves_send_done_ts_empty() {
    let server = FakeClobServer::start(FakeClobState::default());
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();
    venue
        .submit(submit_req(
            "timed",
            Side::Buy,
            0.50,
            10.0,
            OrderType::Limit,
            false,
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
    let server = FakeClobServer::start(FakeClobState::default());
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();

    // 1. Local check rejection (off-tick price) -> timed with default (not sent).
    venue
        .submit(submit_req(
            "bad-tick",
            Side::Buy,
            0.505,
            10.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    // 2. Venue HTTP 400 rejection (post-only cross) -> timed with send_start.
    server.state.lock().unwrap().reject_post_order_with =
        Some((400, "invalid post-only order: crosses book".to_owned()));
    venue
        .submit(submit_req(
            "cross-po",
            Side::Buy,
            0.50,
            10.0,
            OrderType::Limit,
            true,
        ))
        .unwrap();
    // 3. Valid order -> timed with send_start.
    venue
        .submit(submit_req(
            "good-1",
            Side::Buy,
            0.50,
            10.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();

    let events = wait_for_events(&mut venue, 3);
    assert_eq!(events.len(), 3);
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
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
    assert!(matches!(&events[2], OrderEvent::Accepted { .. }));

    crate::worker::assert_send_timings(
        &mut venue,
        crate::worker::WriteTime::Unmeasured,
        [("bad-tick", false), ("cross-po", true), ("good-1", true)],
    );

    // 4. Cancel + CancelAll are also timed.
    let venue_id = match &events[2] {
        OrderEvent::Accepted { venue_order_id, .. } => Some(venue_order_id.clone()),
        _ => None,
    };
    venue
        .cancel(cancel_req("good-1", venue_id, Side::Buy, 4_000))
        .unwrap();
    let cancel_ev = wait_for_events(&mut venue, 1);
    assert!(matches!(&cancel_ev[0], OrderEvent::CancelAccepted { .. }));
    crate::worker::assert_send_timings(
        &mut venue,
        crate::worker::WriteTime::Unmeasured,
        [("good-1", true)],
    );

    venue
        .submit(submit_req(
            "good-2",
            Side::Buy,
            0.50,
            10.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let _ = wait_for_events(&mut venue, 1);
    crate::worker::assert_send_timings(
        &mut venue,
        crate::worker::WriteTime::Unmeasured,
        [("good-2", true)],
    );
    venue
        .cancel_all(vec![cancel_req("good-2", None, Side::Buy, 5_000)])
        .unwrap();
    let ca_ev = wait_for_events(&mut venue, 1);
    assert!(matches!(&ca_ev[0], OrderEvent::CancelAccepted { .. }));
    crate::worker::assert_send_timings(
        &mut venue,
        crate::worker::WriteTime::Unmeasured,
        [("good-2", true)],
    );
}

#[test]
fn graceful_shutdown_cancels_resting_orders_on_drop() {
    let server = FakeClobServer::start(FakeClobState::default());
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();

    venue
        .submit(submit_req(
            "shut-1",
            Side::Buy,
            0.45,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    assert!(matches!(&evs[0], OrderEvent::Accepted { .. }));
    assert_eq!(server.state.lock().unwrap().open_orders.len(), 1);

    // Dropping the venue triggers SessionEnd::Shutdown -> DELETE /cancel-market-orders.
    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let st = server.state.lock().unwrap();
        if st.cancel_market_orders_calls >= 1 && st.open_orders.is_empty() {
            return;
        }
        drop(st);
        std::thread::sleep(Duration::from_millis(20));
    }
    let st = server.state.lock().unwrap();
    panic!(
        "expected graceful shutdown to cancel resting order (calls={}, open={})",
        st.cancel_market_orders_calls,
        st.open_orders.len()
    );
}

#[test]
fn unmatched_ioc_emits_accepted_and_expired_and_local_rejects_work() {
    let mut initial = FakeClobState::default();
    initial.unmatched_next_order = true;
    let server = FakeClobServer::start(initial);
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();

    // 1. Unmatched IOC -> Accepted + Expired.
    venue
        .submit(submit_req(
            "ioc-unmatched",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Ioc,
            false,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 2);
    assert!(matches!(&evs[0], OrderEvent::Accepted { .. }));
    assert!(matches!(&evs[1], OrderEvent::Expired { .. }));

    // 2. post_only + IOC -> local InvalidOrder rejection.
    venue
        .submit(submit_req(
            "ioc-po",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Ioc,
            true,
        ))
        .unwrap();
    let evs2 = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &evs2[0],
        OrderEvent::Rejected {
            reason: RejectReason::InvalidOrder(_),
            ..
        }
    ));
}

#[test]
fn ioc_the_venue_refuses_as_unmatched_expires() {
    let mut initial = FakeClobState::default();
    initial.reject_post_order_with = Some((
        400,
        "no orders found to match with FAK order. FAK orders are partially filled or killed \
         if no match is found."
            .to_owned(),
    ));
    let server = FakeClobServer::start(initial);
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();

    venue
        .submit(submit_req(
            "ioc-missed",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Ioc,
            false,
        ))
        .unwrap();
    let events = wait_for_events(&mut venue, 1);
    assert!(
        matches!(&events[..], [OrderEvent::Expired { .. }]),
        "{events:?}"
    );
}

#[test]
fn an_ioc_buy_spends_whole_cents() {
    let server = FakeClobServer::start(FakeClobState::default());
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();

    for (side, price, quantity, maker, taker) in [
        (Side::Buy, 0.52, 10.01, "5200000", "10000000"),
        (Side::Buy, 0.07, 5.33, "370000", "5285700"),
        (Side::Buy, 0.52, 10.0, "5200000", "10000000"),
        (Side::Sell, 0.52, 10.01, "10010000", "5205200"),
    ] {
        let id = format!("{side:?}-{quantity}-{price}");
        venue
            .submit(submit_req(
                &id,
                side,
                price,
                quantity,
                OrderType::Ioc,
                false,
            ))
            .unwrap();
        let events = wait_for_events(&mut venue, 1);
        assert!(
            matches!(&events[..], [OrderEvent::Accepted { .. }]),
            "{events:?}"
        );
        let state = server.state.lock().unwrap();
        let order = &state.submitted_orders.last().unwrap()["order"];
        assert_eq!(order["makerAmount"], maker, "{id}");
        assert_eq!(order["takerAmount"], taker, "{id}");
    }
}

#[test]
fn ambiguous_submit_with_failed_complementary_maker_fill_cannot_report_not_sent() {
    let mut initial = FakeClobState::default();
    initial.reject_post_order_with = Some((500, "internal server error".to_owned()));
    let server = FakeClobServer::start(initial);
    let config = server.config();
    let owner = config.credentials.api_key.clone();
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(config, RecoveryLimits::default()).unwrap();
    // The submission response was lost. Only the maker leg identifies our
    // outcome, and settlement has not changed the balance yet.
    server.state.lock().unwrap().trades.push(json!({
        "id": "mint", "asset_id": "999999", "market": TEST_CONDITION_ID,
        "taker_order_id": "other", "trader_side": "MAKER", "status": "FAILED",
        "side": "BUY", "size": "5", "price": "0.50",
        "maker_orders": [{"order_id": "unknown", "asset_id": TEST_TOKEN_ID,
            "owner": owner, "side": "BUY", "matched_amount": "5", "price": "0.50"}]
    }));
    venue
        .submit(submit_req(
            "ambig",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(
            venue.poll().is_empty(),
            "unexpected outcome for ambiguous order"
        );
        if let Err(err) = venue.check_health() {
            assert!(err.to_string().contains("mint"), "{err}");
            break;
        }
        assert!(Instant::now() < deadline, "expected an unknown fill error");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn ambiguous_http_500_submit_triggers_recovery_and_emits_not_sent() {
    let mut initial = FakeClobState::default();
    initial.reject_post_order_with = Some((500, "internal server error".to_owned()));
    let server = FakeClobServer::start(initial);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(25),
    };
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), limits).unwrap();

    venue
        .submit(submit_req(
            "ambig-1",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &evs[0],
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::NotSent(_),
            ..
        } if internal_order_id.as_str() == "ambig-1"
    ));
    wait_for_connections(&server, &mut venue, 2);
    let st = server.state.lock().unwrap();
    assert!(
        st.cancel_market_orders_calls >= 1,
        "expected recovery cancel-market-orders sweep"
    );
}

#[test]
fn reconnect_balance_mismatch_stops_fatally_and_malformed_ws_triggers_fatal_sweep() {
    // 1. Persistent balance mismatch on reconnect fails fatally after settle deadline.
    let mut initial = FakeClobState::default();
    initial.conditional_balance_atoms = 10_000_000;
    let server = FakeClobServer::start(initial);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_millis(120),
        poll: Duration::from_millis(25),
    };
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), limits).unwrap();
    server.state.lock().unwrap().conditional_balance_atoms = 99_000_000;
    let _ = server.drop_ws_tx.send(());

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut err = None;
    while Instant::now() < deadline {
        let _ = venue.poll();
        if let Err(e) = venue.check_health() {
            err = Some(e);
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let err = err.expect("expected fatal balance mismatch error");
    assert!(
        err.to_string().contains("balance mismatch"),
        "unexpected fatal error: {err}"
    );

    // 2. Malformed User WS trade frame triggers fatal stop + unconditional cancel-market-orders sweep.
    let server2 = FakeClobServer::start(FakeClobState::default());
    let (mut venue2, _) =
        connect_polymarket_live_venue_with_limits(server2.config(), RecoveryLimits::default())
            .unwrap();
    let _ = server2
        .ws_tx
        .send(r#"{"event_type":"trade","id":12345}"#.to_owned());
    let deadline2 = Instant::now() + Duration::from_secs(5);
    let mut err2 = None;
    while Instant::now() < deadline2 {
        let _ = venue2.poll();
        if let Err(e) = venue2.check_health() {
            err2 = Some(e);
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let err2 = err2.expect("expected fatal decode error on malformed WS trade");
    assert!(
        err2.to_string().contains("decode trade event"),
        "unexpected fatal error: {err2}"
    );
    assert!(
        server2.state.lock().unwrap().cancel_market_orders_calls >= 1,
        "expected unconditional fatal cancel-market-orders sweep even with 0 tracked orders"
    );
}

#[test]
fn default_order_uses_zero_builder_and_opt_in_builder_code_is_wired() {
    let server_default = FakeClobServer::start(FakeClobState::default());
    let (mut venue_default, _) = connect_polymarket_live_venue_with_limits(
        server_default.config(),
        RecoveryLimits::default(),
    )
    .unwrap();
    venue_default
        .submit(submit_req(
            "b-default",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let _ = wait_for_events(&mut venue_default, 1);
    let default_orders = server_default
        .state
        .lock()
        .unwrap()
        .submitted_orders
        .clone();
    assert_eq!(default_orders.len(), 1);
    assert_eq!(
        default_orders[0]["order"]["builder"],
        "0x0000000000000000000000000000000000000000000000000000000000000000"
    );

    let server_attr = FakeClobServer::start(FakeClobState::default());
    let mut cfg = server_attr.config();
    cfg.builder_code =
        Some("0x0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef".to_owned());
    let (mut venue_attr, _) =
        connect_polymarket_live_venue_with_limits(cfg, RecoveryLimits::default()).unwrap();
    venue_attr
        .submit(submit_req(
            "b-attr",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let _ = wait_for_events(&mut venue_attr, 1);
    let attr_orders = server_attr.state.lock().unwrap().submitted_orders.clone();
    assert_eq!(attr_orders.len(), 1);
    assert_eq!(
        attr_orders[0]["order"]["builder"],
        "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    );
}

#[test]
fn rejects_invalid_builder_code_at_startup() {
    for bad in ["0x1234", "   "] {
        let server = FakeClobServer::start(FakeClobState::default());
        let mut cfg = server.config();
        cfg.builder_code = Some(bad.to_owned());
        let err = match connect_polymarket_live_venue_with_limits(cfg, RecoveryLimits::default()) {
            Ok(_) => panic!("expected invalid builder_code error for {bad:?}"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("builder_code"),
            "unexpected error for {bad:?}: {err}"
        );
        let st = server.state.lock().unwrap();
        assert_eq!(st.http_requests, 0, "expected no HTTP calls for {bad:?}");
        assert_eq!(st.ws_connections, 0, "expected no WS calls for {bad:?}");
    }
}

#[test]
fn nex_restart_rejects_do_not_trigger_ambiguous_disconnect_recovery() {
    let server = FakeClobServer::start(FakeClobState::default());
    let (mut venue, _) =
        connect_polymarket_live_venue_with_limits(server.config(), RecoveryLimits::default())
            .unwrap();
    wait_for_connections(&server, &mut venue, 1);
    assert_eq!(server.state.lock().unwrap().ws_connections, 1);

    // 1. HTTP 503 with post_only_mode is a definitive PostOnlyMode reject,
    // NOT an ambiguous 5xx that disconnects and runs cancel-market-orders recovery.
    server.state.lock().unwrap().reject_post_order_with = Some((
        503,
        "post_only_mode: crossing orders rejected during restart window".to_owned(),
    ));
    venue
        .submit(submit_req(
            "nex-503",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &evs[0],
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::PostOnlyMode(_),
            ..
        } if internal_order_id.as_str() == "nex-503"
    ));

    // 2. HTTP 425 Too Early maps to RateLimited without disconnecting.
    server.state.lock().unwrap().reject_post_order_with =
        Some((425, "matching engine restarting".to_owned()));
    venue
        .submit(submit_req(
            "nex-425",
            Side::Buy,
            0.50,
            5.0,
            OrderType::Limit,
            false,
        ))
        .unwrap();
    let evs2 = wait_for_events(&mut venue, 1);
    assert!(matches!(
        &evs2[0],
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::RateLimited(_),
            ..
        } if internal_order_id.as_str() == "nex-425"
    ));

    let st = server.state.lock().unwrap();
    assert_eq!(
        st.ws_connections, 1,
        "expected no WS reconnect on 503 post_only_mode or 425"
    );
    assert_eq!(
        st.cancel_market_orders_calls, 0,
        "expected no recovery cancel-market-orders sweep"
    );
}

/// A cancel-all that succeeds can still refuse orders, which then rest with
/// nothing managing them. One that has already ended does not.
#[test]
fn a_refused_final_cancel_is_logged_as_left_resting() {
    let recording = crate::events::recording::Recording::start();
    let response = serde_json::from_value(json!({
        "canceled": ["0x1"],
        "not_canceled": {
            "0x2": "order already canceled",
            "0x3": "order already matched",
            "0x4": "temporary error",
        },
    }))
    .unwrap();
    log_refused_final_cancels(&response);
    let events = recording.take();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["event"], "strategy.order.left_resting");
    assert_eq!(events[0]["error"], "0x4: temporary error");
}
