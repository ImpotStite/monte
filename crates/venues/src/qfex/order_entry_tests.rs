//! End-to-end tests for QFEX order entry against an in-process fake QFEX
//! Trade WebSocket + REST server (`/refdata`, `/user/positions`).

use crate::live_session::RecoveryLimits;
use crate::qfex::live::{QfexLiveConfig, connect_qfex_live_venue_with_limits};
use crate::qfex::orders::{
    QfexErrResponse, QfexFillResponse, QfexMarketRules, QfexOrderResponse, QfexOrderTracker,
    classify_order_status_reject,
};
use crate::qfex::wire::classify_err_response;
use crate::qfex::signing::{QfexCredentials, sign_hmac_hex};
use crate::qfex::{DEFINITION_SCHEMA_VERSION, MarketDefinition};
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

#[derive(Default)]
struct FakeState {
    /// Active resting orders on the fake exchange: order_id -> json order_response
    active_orders: HashMap<String, Value>,
    /// Historical trades returned by `get_user_trades`
    user_trades: Vec<Value>,
    /// Current position returned by `GET /user/positions`
    position: f64,
    /// Log of received WS command JSONs
    received_commands: Vec<Value>,
    /// Number of WS connections accepted
    ws_connections: usize,
    /// If true, drop the next WS connection immediately after receiving an add_order
    drop_after_next_add: bool,
    drop_after_next_cancel: bool,
    delayed_cancel: Option<String>,
    cancel_after_trade_response: bool,
    /// If set, auto-fill the order when `drop_after_next_add` fires (simulating missed fill across disconnect)
    fill_on_drop_qty: Option<(f64, f64)>,
    /// Drop this many connections that ask for open orders
    drop_order_queries: usize,
    /// If true, next modify_order returns CANNOT_MODIFY_ALO_WOULD_CROSS
    reject_next_modify_cross: bool,
    /// Counter for synthetic order IDs
    next_oid: u64,
    /// Whether `cancel_on_disconnect` was received
    cancel_on_disconnect_seen: bool,
}

struct FakeServer {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeState>>,
    _stop_tx: tokio::sync::oneshot::Sender<()>,
}

impl FakeServer {
    fn start(initial_state: FakeState) -> Self {
        let state = Arc::new(Mutex::new(initial_state));
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel(1);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server_state = Arc::clone(&state);

        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let state = server_state;
            // 1. Minimal HTTP server for /refdata and /user/positions
            let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_addr = http_listener.local_addr().unwrap();
            let http_state = Arc::clone(&state);
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = http_listener.accept().await else {
                        break;
                    };
                    let st = Arc::clone(&http_state);
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req
                            .lines()
                            .next()
                            .and_then(|l| l.split_whitespace().nth(1))
                            .unwrap_or("/");
                        let body = if path.starts_with("/refdata") {
                            json!({
                                "data": [{
                                    "clobPairId": "21",
                                    "symbol": "AAPL-USD",
                                    "base_asset": "AAPL",
                                    "quote_asset": "USD",
                                    "margin_asset": "USDC",
                                    "product_category": "EQUITY",
                                    "tick_size": "0.01",
                                    "lot_size": "0.001",
                                    "min_quantity": "0.01",
                                    "max_quantity": "10000000",
                                    "default_max_leverage": 20,
                                    "status": "ACTIVE"
                                }]
                            })
                            .to_string()
                        } else if path.starts_with("/user/positions") {
                            let pos = st.lock().unwrap().position;
                            json!({
                                "balance": {
                                    "available_balance": 10000.0,
                                    "deposit": 10000.0,
                                    "net_deposits": 10000.0,
                                    "order_margin": 0.0,
                                    "position_margin": 0.0,
                                    "realised_pnl": 0.0,
                                    "unrealised_pnl": 0.0,
                                    "net_funding": 0.0,
                                    "builder_rewards": 0.0
                                },
                                "positions": if pos != 0.0 {
                                    json!([{
                                        "symbol": "AAPL-USD",
                                        "position": pos,
                                        "average_price": 200.0,
                                        "realised_pnl": 0.0,
                                        "unrealised_pnl": 0.0,
                                        "net_funding": 0.0,
                                        "open_orders": 0,
                                        "open_quantity": 0.0,
                                        "leverage": 10.0,
                                        "margin": 0.0,
                                        "maintenance_margin": 0.0
                                    }])
                                } else {
                                    json!([])
                                }
                            })
                            .to_string()
                        } else {
                            "{}".to_string()
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    });
                }
            });

            // 2. Fake QFEX Trade WebSocket server
            let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_addr = ws_listener.local_addr().unwrap();
            let ws_state = Arc::clone(&state);
            tokio::spawn(async move {
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let st = Arc::clone(&ws_state);
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        {
                            let mut g = st.lock().unwrap();
                            g.ws_connections += 1;
                        }
                        while let Some(Ok(msg)) = ws.next().await {
                            let Message::Text(text) = msg else {
                                continue;
                            };
                            let Ok(val) = serde_json::from_str::<Value>(&text) else {
                                continue;
                            };
                            let kind = val.get("type").and_then(Value::as_str).unwrap_or("");
                            {
                                st.lock().unwrap().received_commands.push(val.clone());
                            }
                            match kind {
                                "auth" => {
                                    let hmac = &val["params"]["hmac"];
                                    let nonce = hmac["nonce"].as_str().unwrap_or("");
                                    let ts = hmac["unix_ts"].as_u64().unwrap_or(0);
                                    let sig = hmac["signature"].as_str().unwrap_or("");
                                    let expected = sign_hmac_hex("test-secret", nonce, ts);
                                    let ok = sig == expected;
                                    let _ = ws
                                        .send(Message::Text(
                                            json!({ "authenticated": ok }).to_string().into(),
                                        ))
                                        .await;
                                }
                                "cancel_on_disconnect" => {
                                    st.lock().unwrap().cancel_on_disconnect_seen = true;
                                    let _ = ws
                                        .send(Message::Text(
                                            json!({ "ack": { "incoming_message": val } })
                                                .to_string()
                                                .into(),
                                        ))
                                        .await;
                                }
                                "subscribe" => {
                                    if let Some(chs) =
                                        val["params"]["channels"].as_array()
                                    {
                                        for ch in chs {
                                            if let Some(name) = ch.as_str() {
                                                let _ = ws
                                                    .send(Message::Text(
                                                        json!({ "subscribed": name })
                                                            .to_string()
                                                            .into(),
                                                    ))
                                                    .await;
                                            }
                                        }
                                    }
                                }
                                "get_user_orders" => {
                                    let drop_now = {
                                        let mut g = st.lock().unwrap();
                                        let left = g.drop_order_queries;
                                        g.drop_order_queries = left.saturating_sub(1);
                                        left > 0
                                    };
                                    if drop_now {
                                        let _ = ws.close(None).await;
                                        return;
                                    }
                                    let sym_filter = val["params"]
                                        .get("symbol")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned);
                                    let orders: Vec<Value> = {
                                        let g = st.lock().unwrap();
                                        g.active_orders
                                            .values()
                                            .filter(|o| {
                                                sym_filter.as_deref().is_none_or(|s| {
                                                    o.get("symbol").and_then(Value::as_str)
                                                        == Some(s)
                                                })
                                            })
                                            .cloned()
                                            .collect()
                                    };
                                    let _ = ws
                                        .send(Message::Text(
                                            json!({
                                                "all_orders_response": {
                                                    "orders": orders,
                                                    "twaps": []
                                                }
                                            })
                                            .to_string()
                                            .into(),
                                        ))
                                        .await;
                                }
                                "get_user_trades" => {
                                    // The active-order snapshot still included this order.
                                    let cancelled = {
                                        let mut g = st.lock().unwrap();
                                        g.delayed_cancel.take().and_then(|id| g.active_orders.remove(&id))
                                    };
                                    let trades = st.lock().unwrap().user_trades.clone();
                                    let mut frames = vec![json!({ "user_trades_response": trades })];
                                    if let Some(mut order) = cancelled {
                                        order["status"] = json!("CANCELLED");
                                        frames.push(json!({ "order_response": order }));
                                        if !st.lock().unwrap().cancel_after_trade_response {
                                            frames.reverse();
                                        }
                                    }
                                    for frame in frames {
                                        ws.feed(Message::Text(frame.to_string().into())).await.unwrap();
                                    }
                                    ws.flush().await.unwrap();
                                }
                                "add_order" => {
                                    let p = &val["params"];
                                    let (oid, drop_now, fill_on_drop) = {
                                        let mut g = st.lock().unwrap();
                                        g.next_oid += 1;
                                        let oid = format!("oid-{}", g.next_oid);
                                        let drop_now = g.drop_after_next_add;
                                        g.drop_after_next_add = false;
                                        let fill = g.fill_on_drop_qty.take();
                                        if drop_now {
                                            if let Some((f_price, f_qty)) = fill {
                                                let side = p["side"].as_str().unwrap_or("BUY");
                                                g.position += if side == "BUY" { f_qty } else { -f_qty };
                                                let trade_id = format!("tr-drop-{}", g.next_oid);
                                                g.user_trades.push(json!({
                                                    "trade_id": trade_id,
                                                    "symbol": p["symbol"],
                                                    "price": f_price,
                                                    "quantity": f_qty,
                                                    "side": side,
                                                    "aggressor_side": if side == "BUY" { "SELL" } else { "BUY" },
                                                    "order_id": oid,
                                                    "client_order_id": p["client_order_id"],
                                                    "fee": 0.05,
                                                    "order_type": p["order_type"],
                                                    "execution_type": "NEW",
                                                    "timestamp": 1_797_057_500.123
                                                }));
                                            }
                                            (oid, true, fill)
                                        } else {
                                            let ord = json!({
                                                "order_id": oid,
                                                "client_order_id": p["client_order_id"],
                                                "symbol": p["symbol"],
                                                "status": "ACK",
                                                "quantity": p["quantity"],
                                                "quantity_remaining": p["quantity"],
                                                "price": p["price"],
                                                "side": p["side"],
                                                "type": p["order_type"],
                                                "time_in_force": p["order_time_in_force"],
                                                "reduce_only": p.get("reduce_only").and_then(Value::as_bool).unwrap_or(false),
                                                "update_time": 1_797_057_490.25
                                            });
                                            g.active_orders.insert(oid.clone(), ord);
                                            (oid, false, None)
                                        }
                                    };
                                    let _ = fill_on_drop;
                                    if drop_now {
                                        let _ = ws.close(None).await;
                                        return;
                                    }
                                    let ord = st
                                        .lock()
                                        .unwrap()
                                        .active_orders
                                        .get(&oid)
                                        .cloned()
                                        .unwrap();
                                    let _ = ws
                                        .send(Message::Text(
                                            json!({ "order_response": ord }).to_string().into(),
                                        ))
                                        .await;
                                }
                                "modify_order" => {
                                    let p = &val["params"];
                                    let old_oid = p["order_id"].as_str().unwrap_or("");
                                    let reject_cross = {
                                        let mut g = st.lock().unwrap();
                                        let r = g.reject_next_modify_cross;
                                        g.reject_next_modify_cross = false;
                                        r
                                    };
                                    if reject_cross {
                                        let cloid = st
                                            .lock()
                                            .unwrap()
                                            .active_orders
                                            .get(old_oid)
                                            .and_then(|o| o.get("client_order_id").cloned())
                                            .unwrap_or(Value::Null);
                                        let _ = ws
                                            .send(Message::Text(
                                                json!({
                                                    "order_response": {
                                                        "order_id": old_oid,
                                                        "client_order_id": cloid,
                                                        "symbol": p["symbol"],
                                                        "status": "CANNOT_MODIFY_ALO_WOULD_CROSS",
                                                        "update_time": 1_797_057_491.5
                                                    }
                                                })
                                                .to_string()
                                                .into(),
                                            ))
                                            .await;
                                    } else {
                                        let resp = {
                                            let mut g = st.lock().unwrap();
                                            let old = g.active_orders.remove(old_oid);
                                            g.next_oid += 1;
                                            let new_oid = format!("oid-{}", g.next_oid);
                                            let cloid = old
                                                .as_ref()
                                                .and_then(|o| o.get("client_order_id").cloned())
                                                .unwrap_or(Value::Null);
                                            let ord = json!({
                                                "order_id": new_oid,
                                                "client_order_id": cloid,
                                                "symbol": p["symbol"],
                                                "status": "MODIFIED",
                                                "quantity": p["quantity"],
                                                "quantity_remaining": p["quantity"],
                                                "price": p["price"],
                                                "side": p["side"],
                                                "type": p["order_type"],
                                                "reduce_only": p["reduce_only"],
                                                "update_time": 1_797_057_492.0
                                            });
                                            g.active_orders.insert(new_oid, ord.clone());
                                            ord
                                        };
                                        let _ = ws
                                            .send(Message::Text(
                                                json!({ "order_response": resp })
                                                    .to_string()
                                                    .into(),
                                            ))
                                            .await;
                                    }
                                }
                                "cancel_order" => {
                                    let p = &val["params"];
                                    let id = p["order_id"].as_str().unwrap_or("");
                                    let id_type = p["cancel_order_id_type"].as_str().unwrap_or("order_id");
                                    let removed = {
                                        let mut g = st.lock().unwrap();
                                        if g.drop_after_next_cancel {
                                            g.drop_after_next_cancel = false;
                                            g.delayed_cancel = Some(id.to_owned());
                                            break;
                                        }
                                        if id_type == "order_id" {
                                            g.active_orders.remove(id)
                                        } else {
                                            let key = g
                                                .active_orders
                                                .iter()
                                                .find(|(_, o)| {
                                                    o.get("client_order_id").and_then(Value::as_str)
                                                        == Some(id)
                                                })
                                                .map(|(k, _)| k.clone());
                                            key.and_then(|k| g.active_orders.remove(&k))
                                        }
                                    };
                                    if let Some(mut ord) = removed {
                                        ord["status"] = json!("CANCELLED");
                                        ord["update_time"] = json!(1_797_057_493.0);
                                        let _ = ws
                                            .send(Message::Text(
                                                json!({ "order_response": ord })
                                                    .to_string()
                                                    .into(),
                                            ))
                                            .await;
                                    }
                                }
                                _ => {}
                            }
                        }
                    });
                }
            });

            let _ = addr_tx.send((format!("http://{http_addr}"), format!("ws://{ws_addr}")));
            let _ = stop_rx.await;
            });
        });

        let (rest_url, ws_url) = addr_rx.recv().unwrap();
        Self {
            rest_url,
            ws_url,
            state,
            _stop_tx: stop_tx,
        }
    }

    fn config(&self) -> QfexLiveConfig {
        QfexLiveConfig {
            rest_url: self.rest_url.clone(),
            ws_url: self.ws_url.clone(),
            venue_symbol: "AAPL-USD".to_string(),
            instrument: InstrumentId::from("QFEX.AAPLUSDP"),
            expected_tick_size: Some(0.01),
            credentials: QfexCredentials::new("qfex_pub_test", "test-secret", None, None),
            dark: false,
            cancel_on_disconnect: true,
            strict_other_market_check: true,
        }
    }
}

fn submit_req(id: &str, side: Side, price: f64, qty: f64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from("QFEX.AAPLUSDP"),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: qty,
        post_only,
        reference_price: None,
    }
}

fn wait_for_events(
    venue: &mut impl ExecutionVenue,
    min_count: usize,
    timeout: Duration,
) -> Vec<OrderEvent> {
    let deadline = Instant::now() + timeout;
    let mut out = Vec::new();
    while out.len() < min_count && Instant::now() < deadline {
        out.extend(venue.poll_with_timing().into_iter().map(|e| e.event));
        if out.len() >= min_count {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    out
}

#[test]
fn startup_cancels_resting_orders_and_refuses_other_market() {
    // 1. Resting order in own market is cancelled at startup and position is read.
    let mut initial = FakeState {
        position: 2.5,
        ..Default::default()
    };
    initial.active_orders.insert(
        "stale-1".to_string(),
        json!({
            "order_id": "stale-1",
            "symbol": "AAPL-USD",
            "status": "ACK"
        }),
    );
    let server = FakeServer::start(initial);
    let (venue, info) =
        connect_qfex_live_venue_with_limits(server.config(), RecoveryLimits::default()).unwrap();
    assert_eq!(info.cancelled_at_startup, 1);
    assert_eq!(info.starting_position, 2.5);
    assert!(server.state.lock().unwrap().active_orders.is_empty());
    assert!(server.state.lock().unwrap().cancel_on_disconnect_seen);
    drop(venue);

    // 2. Resting order in another market causes startup refusal.
    let mut foreign = FakeState::default();
    foreign.active_orders.insert(
        "other-1".to_string(),
        json!({
            "order_id": "other-1",
            "symbol": "NVDA-USD",
            "status": "ACK"
        }),
    );
    let server2 = FakeServer::start(foreign);
    let err = connect_qfex_live_venue_with_limits(server2.config(), RecoveryLimits::default())
        .err()
        .expect("should refuse startup when another market has resting orders");
    assert!(err.to_string().contains("NVDA-USD"), "unexpected: {err}");
}

#[test]
fn submit_native_modify_reject_and_cancel_lifecycle() {
    let server = FakeServer::start(FakeState::default());
    let mut cfg = server.config();
    cfg.dark = true;
    let (mut venue, _) =
        connect_qfex_live_venue_with_limits(cfg, RecoveryLimits::default()).unwrap();

    // Submit post-only ALO order with dark: true
    venue
        .submit(submit_req("ord-1", Side::Buy, 200.05, 1.5, true))
        .unwrap();
    let evs = wait_for_events(&mut venue, 1, Duration::from_secs(3));
    let vid1 = match &evs[0] {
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
    // Verify wire add_order used ALO + GTC + dark: true
    {
        let g = server.state.lock().unwrap();
        let add = g
            .received_commands
            .iter()
            .find(|c| c["type"] == "add_order")
            .unwrap();
        assert_eq!(add["params"]["order_type"], "ALO");
        assert_eq!(add["params"]["order_time_in_force"], "GTC");
        assert_eq!(add["params"]["dark"], true);
    }

    // Rejected modify (ALO would cross) keeps parent resting
    server.state.lock().unwrap().reject_next_modify_cross = true;
    venue
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 2_000,
                internal_order_id: InternalOrderId::from("ord-1"),
                venue_order_id: Some(vid1.clone()),
                actor_id: ActorId::from("quoter"),
                instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                side: Side::Buy,
            },
            submit: submit_req("ord-2", Side::Buy, 201.00, 1.5, true),
        })
        .unwrap();
    let evs = wait_for_events(&mut venue, 2, Duration::from_secs(3));
    assert!(matches!(
        &evs[0],
        OrderEvent::CancelRejected {
            reason: RejectReason::BatchRolledBack,
            ..
        }
    ));
    assert!(matches!(
        &evs[1],
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));

    // Successful native modify replaces venue order_id
    venue
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 3_000,
                internal_order_id: InternalOrderId::from("ord-1"),
                venue_order_id: Some(vid1),
                actor_id: ActorId::from("quoter"),
                instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                side: Side::Buy,
            },
            submit: submit_req("ord-3", Side::Buy, 200.10, 2.0, true),
        })
        .unwrap();
    let evs = wait_for_events(&mut venue, 2, Duration::from_secs(3));
    assert!(matches!(
        &evs[0],
        OrderEvent::CancelAccepted {
            internal_order_id,
            ..
        } if internal_order_id.as_str() == "ord-1"
    ));
    let vid3 = match &evs[1] {
        OrderEvent::Accepted {
            internal_order_id,
            venue_order_id,
            ..
        } => {
            assert_eq!(internal_order_id.as_str(), "ord-3");
            venue_order_id.clone()
        }
        other => panic!("expected child Accepted, got {other:?}"),
    };

    // Cancel child uses its new venue order_id
    venue
        .cancel(CancelOrderRequest {
            timestamp: 4_000,
            internal_order_id: InternalOrderId::from("ord-3"),
            venue_order_id: Some(vid3),
            actor_id: ActorId::from("quoter"),
            instrument: InstrumentId::from("QFEX.AAPLUSDP"),
            side: Side::Buy,
        })
        .unwrap();
    let evs = wait_for_events(&mut venue, 1, Duration::from_secs(3));
    assert!(matches!(
        &evs[0],
        OrderEvent::CancelAccepted {
            internal_order_id,
            ..
        } if internal_order_id.as_str() == "ord-3"
    ));
}

#[test]
fn buffered_cancel_confirmation_precedes_inferred_rejection() {
    check_cancel_confirmation(false);
}

#[test]
fn cancel_confirmation_queued_after_trade_response_precedes_inferred_rejection() {
    check_cancel_confirmation(true);
}

fn check_cancel_confirmation(cancel_after_trade_response: bool) {
    let server = FakeServer::start(FakeState {
        drop_after_next_cancel: true,
        cancel_after_trade_response,
        ..Default::default()
    });
    let (mut venue, _) =
        connect_qfex_live_venue_with_limits(server.config(), RecoveryLimits::default()).unwrap();
    venue.submit(submit_req("pending", Side::Buy, 200.0, 1.25, true)).unwrap();
    let events = wait_for_events(&mut venue, 1, Duration::from_secs(3));
    let OrderEvent::Accepted { venue_order_id, .. } = &events[0] else {
        panic!("expected acceptance, got {events:?}");
    };
    venue.cancel(CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from("pending"),
        venue_order_id: Some(venue_order_id.clone()),
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from("QFEX.AAPLUSDP"),
        side: Side::Buy,
    }).unwrap();
    let events = wait_for_events(&mut venue, 1, Duration::from_secs(5));
    assert!(matches!(events.as_slice(), [OrderEvent::CancelAccepted { .. }]), "{events:?}");
    assert!(server.state.lock().unwrap().ws_connections >= 2);
    venue.check_health().unwrap();
}

#[test]
fn reconnect_recovery_reconciles_missed_fill_and_position() {
    let mut initial = FakeState::default();
    initial.drop_after_next_add = true;
    initial.fill_on_drop_qty = Some((200.0, 1.25));
    let server = FakeServer::start(initial);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(50),
    };
    let (mut venue, _) = connect_qfex_live_venue_with_limits(server.config(), limits).unwrap();

    // Send order -> fake server fills it and drops socket immediately.
    venue
        .submit(submit_req("ord-drop", Side::Buy, 200.0, 1.25, true))
        .unwrap();

    // Worker should reconnect, query get_user_trades + get_user_orders, confirm
    // position via GET /user/positions, and emit Accepted + Filled!
    let evs = wait_for_events(&mut venue, 2, Duration::from_secs(5));
    assert!(
        evs.iter().any(|e| matches!(
            e,
            OrderEvent::Filled {
                internal_order_id,
                quantity,
                fee_quote,
                liquidity: FillLiquidity::Passive,
                left_book: true,
                ..
            } if internal_order_id.as_str() == "ord-drop"
                && (*quantity - 1.25).abs() < 1e-9
                && (*fee_quote - 0.05).abs() < 1e-9
        )),
        "expected reconciled fill, got {evs:?}"
    );
    assert!(server.state.lock().unwrap().ws_connections >= 2);
}

#[test]
fn reconnect_recovery_survives_losing_the_new_connection() {
    let mut initial = FakeState::default();
    initial.drop_after_next_add = true;
    initial.fill_on_drop_qty = Some((200.0, 1.25));
    let server = FakeServer::start(initial);
    let limits = RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(50),
    };
    let (mut venue, _) = connect_qfex_live_venue_with_limits(server.config(), limits).unwrap();
    server.state.lock().unwrap().drop_order_queries = 1;
    venue
        .submit(submit_req("ord-drop", Side::Buy, 200.0, 1.25, true))
        .unwrap();

    let evs = wait_for_events(&mut venue, 2, Duration::from_secs(5));
    venue.check_health().unwrap();
    assert!(
        evs.iter().any(|e| matches!(e, OrderEvent::Filled { .. })),
        "{evs:?}"
    );
    assert_eq!(server.state.lock().unwrap().ws_connections, 3);
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let server = FakeServer::start(FakeState::default());
    let (mut venue, _) =
        connect_qfex_live_venue_with_limits(server.config(), RecoveryLimits::default()).unwrap();

    // 1. Locally rejected (off-tick price) -> default timing
    venue
        .submit(submit_req("bad-tick", Side::Buy, 200.005, 1.0, true))
        .unwrap();
    // 2. Sent order -> send_start_ts and send_done_ts set
    venue
        .submit(submit_req("good-1", Side::Buy, 200.01, 1.0, true))
        .unwrap();

    let evs = wait_for_events(&mut venue, 2, Duration::from_secs(3));
    assert!(matches!(
        &evs[0],
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    assert!(matches!(&evs[1], OrderEvent::Accepted { .. }));

    let timings = venue.poll_action_lifecycle_timestamps();
    let bad = timings
        .iter()
        .find(|t| t.internal_order_id.as_str() == "bad-tick")
        .expect("bad-tick must be timed");
    assert!(bad.timing.send_start_ts.is_none());
    let good = timings
        .iter()
        .find(|t| t.internal_order_id.as_str() == "good-1")
        .expect("good-1 must be timed");
    assert!(good.timing.send_start_ts.is_some());
    assert!(good.timing.send_done_ts.is_some());
}

#[test]
fn tracker_handles_soft_liquidation_fills_and_reject_classification() {
    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "QFEX.AAPLUSDP".to_string(),
        venue_symbol: "AAPL-USD".to_string(),
        clob_pair_id: Some("21".to_string()),
        base: "AAPL".to_string(),
        quote: "USD".to_string(),
        margin_asset: Some("USDC".to_string()),
        product_category: Some("EQUITY".to_string()),
        price_tick: "0.01".to_string(),
        quantity_step: "0.001".to_string(),
        min_quantity: Some("0.01".to_string()),
        max_quantity: Some("1000".to_string()),
        default_max_leverage: Some(20),
    };
    let rules = QfexMarketRules::from_definition(&def).unwrap();
    let mut tracker = QfexOrderTracker::new(rules, false, "abcd1234".to_string(), 0);

    let wire = tracker
        .prepare_submit(&submit_req("o1", Side::Sell, 200.0, 1.0, true), 100)
        .unwrap();
    let cloid = wire["params"]["client_order_id"]
        .as_str()
        .unwrap()
        .to_string();

    // ACK
    let ack_evs = tracker.on_order_response(
        &QfexOrderResponse {
            order_id: Some("vid-1".to_string()),
            client_order_id: Some(cloid.clone()),
            symbol: Some("AAPL-USD".to_string()),
            status: "ACK".to_string(),
            quantity: Some(1.0),
            quantity_remaining: Some(1.0),
            price: Some(200.0),
            side: Some("SELL".to_string()),
            order_type: Some("ALO".to_string()),
            time_in_force: Some("GTC".to_string()),
            reduce_only: Some(false),
            order_origin: None,
            update_time: Some(1_797_057_500.5),
            trade_id: None,
        },
        200,
    );
    assert_eq!(ack_evs.len(), 1);
    assert_eq!(ack_evs[0].venue_ts, Some(1_797_057_500_500_000_000));

    // Unsolicited soft-liquidation reduce_only conversion
    let conv_evs = tracker.on_order_response(
        &QfexOrderResponse {
            order_id: Some("vid-1".to_string()),
            client_order_id: Some(cloid.clone()),
            symbol: Some("AAPL-USD".to_string()),
            status: "MODIFIED".to_string(),
            quantity: Some(1.0),
            quantity_remaining: Some(1.0),
            price: Some(200.0),
            side: Some("SELL".to_string()),
            order_type: Some("ALO".to_string()),
            time_in_force: Some("GTC".to_string()),
            reduce_only: Some(true),
            order_origin: Some("SET_REDUCE_ONLY_ALL".to_string()),
            update_time: Some(1_797_057_501.0),
            trade_id: None,
        },
        300,
    );
    assert!(conv_evs.is_empty());

    // Subsequent modify must send reduce_only: true
    let mod_wire = tracker
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 400,
                    internal_order_id: InternalOrderId::from("o1"),
                    venue_order_id: Some(VenueOrderId::from("vid-1")),
                    actor_id: ActorId::from("quoter"),
                    instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                    side: Side::Sell,
                },
                submit: submit_req("o2", Side::Sell, 200.1, 1.0, true),
            },
            400,
        )
        .unwrap();
    assert_eq!(mod_wire["params"]["reduce_only"], true);

    // Liquidation fill is fatal
    let liq = tracker.on_fill(
        &QfexFillResponse {
            trade_id: "liq-1".to_string(),
            order_id: Some("vid-1".to_string()),
            client_order_id: Some(cloid),
            symbol: Some("AAPL-USD".to_string()),
            price: 200.0,
            quantity: 1.0,
            side: "SELL".to_string(),
            aggressor_side: Some("BUY".to_string()),
            fee: 0.0,
            order_type: Some("LIMIT".to_string()),
            remaining_quantity: Some(0.0),
            execution_type: Some("LIQUIDATION".to_string()),
            timestamp: Some(1_797_057_502.0),
        },
        500,
    );
    assert!(liq.is_err());

    // Reject classification sanity
    assert!(matches!(
        classify_order_status_reject("INVALID_TICK_SIZE_PRECISION_PRICE"),
        RejectReason::InvalidPrice(_)
    ));
    assert!(matches!(
        classify_order_status_reject("QUANTITY_LESS_THAN_MIN_QUANTITY"),
        RejectReason::InvalidSize(_)
    ));
    assert!(matches!(
        classify_order_status_reject("REJECTED_LESS_THAN_MIN_NOTIONAL"),
        RejectReason::BelowMinimumValue(_)
    ));
    assert!(matches!(
        classify_order_status_reject("RATE_LIMITED"),
        RejectReason::RateLimited(_)
    ));
    assert!(matches!(
        classify_err_response(&QfexErrResponse {
            error_code: "RateLimited".to_string(),
            message: Some("retry after 1s".to_string()),
            incoming_message: None,
        }),
        RejectReason::RateLimited(_)
    ));
}

fn aapl_def() -> crate::qfex::MarketDefinition {
    crate::qfex::MarketDefinition {
        schema_version: crate::qfex::DEFINITION_SCHEMA_VERSION,
        instrument: "QFEX.AAPLUSDP".to_string(),
        venue_symbol: "AAPL-USD".to_string(),
        clob_pair_id: Some("1".to_string()),
        base: "AAPL".to_string(),
        quote: "USD".to_string(),
        margin_asset: Some("USDC".to_string()),
        product_category: Some("EQUITY".to_string()),
        price_tick: "0.01".to_string(),
        quantity_step: "0.001".to_string(),
        min_quantity: Some("0.01".to_string()),
        max_quantity: Some("1000".to_string()),
        default_max_leverage: Some(20),
    }
}

fn order_resp(
    oid: &str,
    cloid: &str,
    status: &str,
    side: &str,
    price: f64,
    qty: f64,
    reduce_only: bool,
    order_origin: Option<&str>,
    update_time: f64,
) -> QfexOrderResponse {
    QfexOrderResponse {
        order_id: Some(oid.to_string()),
        client_order_id: Some(cloid.to_string()),
        symbol: Some("AAPL-USD".to_string()),
        status: status.to_string(),
        quantity: Some(qty),
        quantity_remaining: Some(qty),
        price: Some(price),
        side: Some(side.to_string()),
        order_type: Some("ALO".to_string()),
        time_in_force: Some("GTC".to_string()),
        reduce_only: Some(reduce_only),
        order_origin: order_origin.map(ToOwned::to_owned),
        update_time: Some(update_time),
        trade_id: None,
    }
}

#[test]
fn unrelated_submit_reject_does_not_hijack_pending_modify_and_empty_cloid_ignored() {
    let rules = QfexMarketRules::from_definition(&aapl_def()).unwrap();
    let mut tracker = QfexOrderTracker::new(rules, false, "sess".to_string(), 0);

    // Submit and ACK order 1.
    let w1 = tracker
        .prepare_submit(&submit_req("o1", Side::Buy, 200.0, 1.0, true), 100)
        .unwrap();
    let c1 = w1["params"]["client_order_id"].as_str().unwrap().to_string();
    tracker.on_order_response(
        &order_resp("vid-1", &c1, "ACK", "BUY", 200.0, 1.0, false, None, 1_797_057_500.0),
        150,
    );

    // Start a native modify on order 1 -> child o1_mod.
    tracker
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 200,
                    internal_order_id: InternalOrderId::from("o1"),
                    venue_order_id: Some(VenueOrderId::from("vid-1")),
                    actor_id: ActorId::from("quoter"),
                    instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                    side: Side::Buy,
                },
                submit: submit_req("o1_mod", Side::Buy, 200.1, 1.0, true),
            },
            200,
        )
        .unwrap();

    // Submit an unrelated order 2 which gets rejected with FAILED_MARGIN_CHECK.
    let w2 = tracker
        .prepare_submit(&submit_req("o2", Side::Sell, 201.0, 1.0, true), 210)
        .unwrap();
    let c2 = w2["params"]["client_order_id"].as_str().unwrap().to_string();
    let evs = tracker.on_order_response(
        &order_resp("vid-2", &c2, "FAILED_MARGIN_CHECK", "SELL", 201.0, 1.0, false, None, 1_797_057_500.1),
        220,
    );
    // Must reject o2 (NOT hijack o1_mod!).
    assert_eq!(evs.len(), 1);
    assert!(matches!(
        &evs[0].event,
        OrderEvent::Rejected { internal_order_id, .. } if internal_order_id.as_str() == "o2"
    ));

    // Now MODIFIED arrives for o1_mod with empty string client_order_id and new vid-1b.
    let mod_evs = tracker.on_order_response(
        &order_resp("vid-1b", "", "MODIFIED", "BUY", 200.1, 1.0, false, None, 1_797_057_500.2),
        230,
    );
    assert!(mod_evs.iter().any(|e| matches!(
        &e.event,
        OrderEvent::Accepted { internal_order_id, venue_order_id, .. }
            if internal_order_id.as_str() == "o1_mod" && venue_order_id.as_str() == "vid-1b"
    )));
    // Empty client_order_id must not have overwritten c1; open_orders has c1.
    let open = tracker.open_orders();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].2, c1);
}

#[test]
fn err_response_handles_string_incoming_message_and_soft_liq_modify_race() {
    let rules = QfexMarketRules::from_definition(&aapl_def()).unwrap();
    let mut tracker = QfexOrderTracker::new(rules, false, "sess".to_string(), 0);

    // Pre-ACK cancel uses client_order_id.
    let w1 = tracker
        .prepare_submit(&submit_req("o1", Side::Buy, 200.0, 1.0, true), 100)
        .unwrap();
    let c1 = w1["params"]["client_order_id"].as_str().unwrap().to_string();
    let cancel_wire = tracker
        .prepare_cancel(
            &CancelOrderRequest {
                timestamp: 110,
                internal_order_id: InternalOrderId::from("o1"),
                venue_order_id: None,
                actor_id: ActorId::from("quoter"),
                instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                side: Side::Buy,
            },
            110,
        )
        .unwrap();
    assert_eq!(cancel_wire["params"]["cancel_order_id_type"], "client_order_id");
    assert_eq!(cancel_wire["params"]["order_id"], c1);

    // String-encoded incoming_message in err frame correlates back to o2 submit reject.
    let w2 = tracker
        .prepare_submit(&submit_req("o2", Side::Buy, 200.0, 1.0, true), 120)
        .unwrap();
    let err_evs = tracker.on_err_response(
        &QfexErrResponse {
            error_code: "RateLimited".to_string(),
            message: Some("slow down".to_string()),
            incoming_message: Some(Value::String(w2.to_string())),
        },
        130,
    );
    assert_eq!(err_evs.len(), 1);
    assert!(matches!(
        &err_evs[0].event,
        OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::RateLimited(_),
            ..
        } if internal_order_id.as_str() == "o2"
    ));

    // Soft-liquidation race: ACK o3, start modify (reduce_only=false), receive
    // SET_REDUCE_ONLY_ALL (flips parent to reduce_only=true), then CANNOT_MODIFY_NO_SUCH_ORDER
    // must emit CancelRejected + Rejected (keeping parent alive) instead of parent_gone.
    let w3 = tracker
        .prepare_submit(&submit_req("o3", Side::Sell, 201.0, 1.0, true), 200)
        .unwrap();
    let c3 = w3["params"]["client_order_id"].as_str().unwrap().to_string();
    tracker.on_order_response(
        &order_resp("vid-3", &c3, "ACK", "SELL", 201.0, 1.0, false, None, 1_797_057_501.0),
        210,
    );
    tracker
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 220,
                    internal_order_id: InternalOrderId::from("o3"),
                    venue_order_id: Some(VenueOrderId::from("vid-3")),
                    actor_id: ActorId::from("quoter"),
                    instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                    side: Side::Sell,
                },
                submit: submit_req("o3_mod", Side::Sell, 201.1, 1.0, true),
            },
            220,
        )
        .unwrap();
    // open_orders prefers client_order_id (venue_id = None) while modify is pending.
    let o3_open = tracker
        .open_orders()
        .into_iter()
        .find(|(id, _, _)| id.as_str() == "o3")
        .unwrap();
    assert_eq!(o3_open.1, None);
    assert_eq!(o3_open.2, c3);

    // Exchange flips parent to reduce_only=true while modify is in flight.
    tracker.on_order_response(
        &order_resp(
            "vid-3",
            &c3,
            "MODIFIED",
            "SELL",
            201.0,
            1.0,
            true,
            Some("SET_REDUCE_ONLY_ALL"),
            1_797_057_501.1,
        ),
        225,
    );
    let race_evs = tracker.on_order_response(
        &order_resp(
            "vid-3",
            &c3,
            "CANNOT_MODIFY_NO_SUCH_ORDER",
            "SELL",
            201.1,
            1.0,
            false,
            None,
            1_797_057_501.2,
        ),
        230,
    );
    assert!(race_evs.iter().any(|e| matches!(
        &e.event,
        OrderEvent::CancelRejected { internal_order_id, .. } if internal_order_id.as_str() == "o3"
    )));
    assert!(race_evs.iter().any(|e| matches!(
        &e.event,
        OrderEvent::Rejected { internal_order_id, .. } if internal_order_id.as_str() == "o3_mod"
    )));
}

#[test]
fn partial_fill_blocks_modify_and_fill_dedup_unknown_wrong_symbol() {
    let rules = QfexMarketRules::from_definition(&aapl_def()).unwrap();
    let mut tracker = QfexOrderTracker::new(rules, false, "sess".to_string(), 0);
    let w1 = tracker
        .prepare_submit(&submit_req("o1", Side::Buy, 200.0, 2.0, true), 100)
        .unwrap();
    let c1 = w1["params"]["client_order_id"].as_str().unwrap().to_string();
    tracker.on_order_response(
        &order_resp("vid-1", &c1, "ACK", "BUY", 200.0, 2.0, false, None, 1_797_057_500.0),
        110,
    );

    let fill = QfexFillResponse {
        trade_id: "tr-1".to_string(),
        order_id: Some("vid-1".to_string()),
        client_order_id: Some(c1),
        symbol: Some("AAPL-USD".to_string()),
        price: 200.0,
        quantity: 0.5,
        side: "BUY".to_string(),
        aggressor_side: Some("SELL".to_string()),
        fee: 0.05,
        order_type: Some("ALO".to_string()),
        remaining_quantity: Some(1.5),
        execution_type: Some("NEW".to_string()),
        timestamp: Some(1_797_057_500.5),
    };
    let evs1 = tracker.on_fill(&fill, 120).unwrap();
    assert_eq!(evs1.len(), 1);
    assert_eq!(tracker.position_lots(), 500);
    // Duplicate trade_id is deduplicated cleanly.
    let evs_dup = tracker.on_fill(&fill, 121).unwrap();
    assert!(evs_dup.is_empty());
    assert_eq!(tracker.position_lots(), 500);

    // Partially filled order is rejected locally on modify (parent stays live).
    let mod_err = tracker
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 130,
                    internal_order_id: InternalOrderId::from("o1"),
                    venue_order_id: Some(VenueOrderId::from("vid-1")),
                    actor_id: ActorId::from("quoter"),
                    instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                    side: Side::Buy,
                },
                submit: submit_req("o1_mod", Side::Buy, 200.1, 1.5, true),
            },
            130,
        )
        .unwrap_err();
    assert!(mod_err.iter().any(|e| matches!(
        &e.event,
        OrderEvent::CancelRejected { internal_order_id, .. } if internal_order_id.as_str() == "o1"
    )));

    // Unknown-order fill is fatal.
    let mut unknown = fill.clone();
    unknown.trade_id = "tr-unknown".to_string();
    unknown.order_id = Some("vid-999".to_string());
    unknown.client_order_id = None;
    assert!(tracker.on_fill(&unknown, 140).is_err());

    // Wrong-symbol fill is fatal.
    let mut wrong_sym = fill;
    wrong_sym.trade_id = "tr-wrong-sym".to_string();
    wrong_sym.symbol = Some("NVDA-USD".to_string());
    assert!(tracker.on_fill(&wrong_sym, 150).is_err());
}

#[test]
fn rest_user_positions_sums_matching_symbols_and_computes_equity() {
    let resp: crate::qfex::rest::UserPositionsResponse = serde_json::from_value(json!({
        "balance": {
            "available_balance": 1000.0,
            "order_margin": 150.0,
            "position_margin": 250.0,
            "deposit": 900.0,
            "realised_pnl": 0.0,
            "unrealised_pnl": 0.0,
            "net_funding": 0.0
        },
        "positions": [
            { "symbol": "AAPL-USD", "position": 1.25 },
            { "symbol": "NVDA-USD", "position": 10.0 },
            { "symbol": "AAPL-USD", "position": -0.25 }
        ]
    }))
    .unwrap();
    assert!((resp.position_for("AAPL-USD") - 1.0).abs() < 1e-12);
    assert!((resp.position_for("TSLA-USD") - 0.0).abs() < 1e-12);
    let equity = resp.balance.available_balance
        + resp.balance.order_margin
        + resp.balance.position_margin;
    assert!((equity - 1400.0).abs() < 1e-12);
}

#[test]
fn reconnect_modify_landed_and_partial_fill_without_cloid() {
    let rules = QfexMarketRules::from_definition(&aapl_def()).unwrap();
    let mut tracker = QfexOrderTracker::new(rules, false, "sess".to_string(), 0);
    let w1 = tracker
        .prepare_submit(&submit_req("o1", Side::Buy, 200.0, 2.0, true), 100)
        .unwrap();
    let c1 = w1["params"]["client_order_id"].as_str().unwrap().to_string();
    tracker.on_order_response(
        &order_resp("vid-1", &c1, "ACK", "BUY", 200.0, 2.0, false, None, 1_797_057_500.0),
        110,
    );
    tracker
        .prepare_replace(
            &ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 120,
                    internal_order_id: InternalOrderId::from("o1"),
                    venue_order_id: Some(VenueOrderId::from("vid-1")),
                    actor_id: ActorId::from("quoter"),
                    instrument: InstrumentId::from("QFEX.AAPLUSDP"),
                    side: Side::Buy,
                },
                submit: submit_req("o1_mod", Side::Buy, 200.1, 2.0, true),
            },
            120,
        )
        .unwrap();

    // Disconnect happens; on reconnect, get_user_orders shows the replacement
    // resting under new order_id "vid-2" with the same client_order_id.
    let active = vec![order_resp(
        "vid-2",
        &c1,
        "PARTIAL_FILL",
        "BUY",
        200.1,
        2.0,
        false,
        None,
        1_797_057_501.0,
    )];
    let sync_evs = tracker.sync_active_orders_before_trades(&active, 200);
    assert!(sync_evs.iter().any(|e| matches!(
        &e.event,
        OrderEvent::Accepted { internal_order_id, venue_order_id, .. }
            if internal_order_id.as_str() == "o1_mod" && venue_order_id.as_str() == "vid-2"
    )));

    // get_user_trades returns a partial fill on "vid-2" with NO client_order_id.
    let trade = crate::qfex::orders::QfexUserTrade {
        trade_id: "tr-rec-1".to_string(),
        order_id: Some("vid-2".to_string()),
        client_order_id: None,
        symbol: Some("AAPL-USD".to_string()),
        price: 200.1,
        quantity: 0.5,
        side: "BUY".to_string(),
        aggressor_side: Some("SELL".to_string()),
        fee: 0.05,
        order_type: Some("ALO".to_string()),
        execution_type: Some("NEW".to_string()),
        timestamp: Some(1_797_057_501.5),
    };
    let fill_evs = tracker.on_user_trade(&trade, 210).unwrap();
    assert_eq!(fill_evs.len(), 1);
    assert!(matches!(
        &fill_evs[0].event,
        OrderEvent::Filled { internal_order_id, .. } if internal_order_id.as_str() == "o1_mod"
    ));
    assert_eq!(tracker.position_lots(), 500);

    // settle_after_reconnect keeps o1_mod resting cleanly.
    let settle_evs = tracker.settle_after_reconnect(&active, 220);
    assert!(settle_evs.is_empty());

    tracker.prepare_cancel(&CancelOrderRequest {
        timestamp: 230,
        internal_order_id: InternalOrderId::from("o1_mod"),
        venue_order_id: Some(VenueOrderId::from("vid-2")),
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from("QFEX.AAPLUSDP"),
        side: Side::Buy,
    }, 230).unwrap();
    assert!(tracker.settle_after_reconnect(&active, 240).is_empty());
    let events = tracker.release_pending_cancels(240);
    assert_eq!(events.len(), 1);
    assert!(matches!(&events[0].event, OrderEvent::CancelRejected { internal_order_id, .. }
        if internal_order_id.as_str() == "o1_mod"));
    assert!(tracker.release_pending_cancels(250).is_empty());
}

#[test]
fn ioc_terminal_before_fill_partial_fill_status_sub_epsilon_pos_and_seeded_trades() {
    let rules = QfexMarketRules::from_definition(&aapl_def()).unwrap();
    // Sub-1e-12 floating-point residual from summing positions maps cleanly to 0 lots.
    assert_eq!(rules.signed_position_to_lots(0.1 + 0.2 - 0.3).unwrap(), 0);

    let mut tracker = QfexOrderTracker::new(rules, false, "sess".to_string(), 0);

    // Pre-session trade seeded at startup is silently deduplicated on reconnect.
    tracker.seed_seen_trade_ids(["pre-session-1".to_string()]);
    let pre_trade = crate::qfex::orders::QfexUserTrade {
        trade_id: "pre-session-1".to_string(),
        order_id: Some("old-oid".to_string()),
        client_order_id: None,
        symbol: Some("AAPL-USD".to_string()),
        price: 200.0,
        quantity: 1.0,
        side: "BUY".to_string(),
        aggressor_side: Some("BUY".to_string()),
        fee: 0.0,
        order_type: Some("LIMIT".to_string()),
        execution_type: Some("NEW".to_string()),
        timestamp: Some(1_797_057_490.0),
    };
    assert!(tracker.on_user_trade(&pre_trade, 50).unwrap().is_empty());

    // IOC order receives IOC_PARTIALLY_FILLED (terminal) BEFORE fill_response;
    // the subsequent fill must NOT emit Accepted on the already-terminal order.
    // The request is an IOC as `OrderManager` builds a strategy's.
    let ioc = SubmitOrderRequest {
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        ..submit_req("ioc1", Side::Buy, 200.0, 2.0, false)
    };
    let w1 = tracker.prepare_submit(&ioc, 100).unwrap();
    assert_eq!(w1["params"]["order_time_in_force"], "IOC");
    let c1 = w1["params"]["client_order_id"].as_str().unwrap().to_string();
    let exp_evs = tracker.on_order_response(
        &order_resp(
            "vid-ioc",
            &c1,
            "IOC_PARTIALLY_FILLED",
            "BUY",
            200.0,
            2.0,
            false,
            None,
            1_797_057_500.0,
        ),
        110,
    );
    assert!(exp_evs
        .iter()
        .any(|e| matches!(&e.event, OrderEvent::Expired { .. })));
    let fill_evs = tracker
        .on_fill(
            &QfexFillResponse {
                trade_id: "tr-ioc-1".to_string(),
                order_id: Some("vid-ioc".to_string()),
                client_order_id: Some(c1),
                symbol: Some("AAPL-USD".to_string()),
                price: 200.0,
                quantity: 0.5,
                side: "BUY".to_string(),
                aggressor_side: Some("BUY".to_string()),
                fee: 0.1,
                order_type: Some("LIMIT".to_string()),
                remaining_quantity: Some(0.0),
                execution_type: Some("NEW".to_string()),
                timestamp: Some(1_797_057_500.1),
            },
            120,
        )
        .unwrap();
    assert!(!fill_evs
        .iter()
        .any(|e| matches!(&e.event, OrderEvent::Accepted { .. })));
    assert!(fill_evs
        .iter()
        .any(|e| matches!(&e.event, OrderEvent::Filled { .. })));

    // PARTIAL_FILL and PARTIALLY_FILLED order_responses on a resting order
    // must NOT fall into `_ =>` and falsely reject it.
    let w2 = tracker
        .prepare_submit(&submit_req("rest1", Side::Sell, 201.0, 2.0, true), 200)
        .unwrap();
    let c2 = w2["params"]["client_order_id"].as_str().unwrap().to_string();
    tracker.on_order_response(
        &order_resp("vid-r", &c2, "ACK", "SELL", 201.0, 2.0, false, None, 1_797_057_501.0),
        210,
    );
    for status in ["PARTIAL_FILL", "PARTIALLY_FILLED"] {
        let evs = tracker.on_order_response(
            &order_resp("vid-r", &c2, status, "SELL", 201.0, 2.0, false, None, 1_797_057_501.1),
            220,
        );
        assert!(evs.is_empty(), "{status} must not reject a resting order");
    }
}
