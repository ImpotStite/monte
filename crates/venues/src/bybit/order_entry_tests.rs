//! Bybit V5 order entry tests (spot and linear perpetuals) against a fake
//! Bybit REST + Private WS + Trade WS server.

use super::Category;
use super::live::{BybitLiveConfig, RecoveryLimits, spawn_live_venue_with};
use crate::worker::WorkerVenue;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, FundingPayment, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const API_KEY: &str = "test-bybit-key";
const API_SECRET: &str = "test-bybit-secret";

#[derive(Clone)]
struct FakeBybitState {
    category: Category,
    symbol: String,
    base: String,
    quote: String,
    tick_size: String,
    qty_step: String,
    min_qty: String,
    min_notional: String,
    /// Open orders returned by `/v5/order/realtime` (openOnly=0): `(category, symbol, orderId)`.
    open_orders: Vec<(Category, String, String)>,
    /// Linear position (`side`, `size`, `positionIdx`).
    linear_position: (String, String, i64),
    /// Spot base walletBalance.
    spot_base_balance: String,
    /// `set-leverage` retCode (0 or 110043).
    set_leverage_code: i64,
    /// Recorded calls.
    cancel_all_calls: usize,
    set_leverage_calls: Vec<String>,
    balance_calls: usize,
    /// Scripted order history by `orderLinkId` for recovery.
    rest_orders: HashMap<String, Value>,
    /// After a restart `/v5/order/realtime` no longer has closed orders.
    restarted: bool,
    /// Scripted executions for recovery `/v5/execution/list`.
    rest_executions: Vec<Value>,
    /// `startTime` of the last `/v5/execution/list` call.
    executions_start_ms: Option<u64>,
    /// Fail the next `/v5/execution/list` call.
    fail_next_executions: bool,
    /// Exchange time at startup, before which recovery reads nothing.
    server_time_ms: Option<u64>,
    /// Scripted Trade WS next error code for `order.create` or `order.cancel`.
    next_create_error: Option<(i64, String)>,
    next_cancel_error: Option<(i64, String)>,
    /// Whether `order.create` should auto-push a Private WS `New` update.
    auto_accept: bool,
    /// Whether `order.cancel` should auto-push a Private WS `Cancelled` update.
    auto_cancel: bool,
    /// Whether `POST /v5/order/cancel-all` should auto-push `Cancelled` updates
    /// for all tracked active orders.
    auto_cancel_all_updates: bool,
    /// Orders seen on Trade WS: `orderLinkId -> (orderId, side, price, qty, tif)`.
    live_orders: HashMap<String, (String, String, String, String, String)>,
    /// Recorded Trade WS ops received.
    trade_ops: Vec<String>,
    next_oid: u64,
    /// Channel to push arbitrary Private WS messages.
    private_tx: Option<mpsc::UnboundedSender<Value>>,
    /// Channel to push arbitrary Trade WS messages or close (`None`).
    trade_tx: Option<mpsc::UnboundedSender<Option<Value>>>,
}

impl FakeBybitState {
    fn linear() -> Self {
        Self {
            category: Category::Linear,
            symbol: "BTCUSDT".to_owned(),
            base: "BTC".to_owned(),
            quote: "USDT".to_owned(),
            tick_size: "0.10".to_owned(),
            qty_step: "0.001".to_owned(),
            min_qty: "0.001".to_owned(),
            min_notional: "5".to_owned(),
            open_orders: Vec::new(),
            linear_position: ("None".to_owned(), "0".to_owned(), 0),
            spot_base_balance: "0".to_owned(),
            set_leverage_code: 0,
            cancel_all_calls: 0,
            set_leverage_calls: Vec::new(),
            balance_calls: 0,
            rest_orders: HashMap::new(),
            restarted: false,
            rest_executions: Vec::new(),
            executions_start_ms: None,
            fail_next_executions: false,
            server_time_ms: None,
            next_create_error: None,
            next_cancel_error: None,
            auto_accept: true,
            auto_cancel: true,
            auto_cancel_all_updates: true,
            live_orders: HashMap::new(),
            trade_ops: Vec::new(),
            next_oid: 1000,
            private_tx: None,
            trade_tx: None,
        }
    }

    fn spot() -> Self {
        Self {
            category: Category::Spot,
            spot_base_balance: "1.0".to_owned(),
            ..Self::linear()
        }
    }
}

struct FakeBybitServer {
    rest_url: String,
    private_ws_url: String,
    trade_ws_url: String,
    state: Arc<Mutex<FakeBybitState>>,
    _shutdown: mpsc::UnboundedSender<()>,
}

impl FakeBybitServer {
    fn start(initial: FakeBybitState) -> Self {
        let state = Arc::new(Mutex::new(initial));
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel(1);
        let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
        let bg_state = state.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let rest_addr = rest_listener.local_addr().unwrap();
                let priv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let priv_addr = priv_listener.local_addr().unwrap();
                let trade_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let trade_addr = trade_listener.local_addr().unwrap();

                let rest_state = bg_state.clone();
                tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = rest_listener.accept().await else {
                            break;
                        };
                        let st = rest_state.clone();
                        tokio::spawn(handle_rest_conn(stream, st));
                    }
                });

                let priv_state = bg_state.clone();
                tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = priv_listener.accept().await else {
                            break;
                        };
                        let st = priv_state.clone();
                        tokio::spawn(handle_private_ws(stream, st));
                    }
                });

                let trade_state = bg_state.clone();
                tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = trade_listener.accept().await else {
                            break;
                        };
                        let st = trade_state.clone();
                        tokio::spawn(handle_trade_ws(stream, st));
                    }
                });

                let _ = addr_tx.send((
                    format!("http://{rest_addr}"),
                    format!("ws://{priv_addr}"),
                    format!("ws://{trade_addr}"),
                ));
                let _ = shutdown_rx.recv().await;
            });
        });
        let (rest_url, private_ws_url, trade_ws_url) = addr_rx.recv().unwrap();
        Self {
            rest_url,
            private_ws_url,
            trade_ws_url,
            state,
            _shutdown: shutdown_tx,
        }
    }

    fn config(&self) -> BybitLiveConfig {
        let st = self.state.lock().unwrap();
        let instrument = match st.category {
            Category::Spot => format!("BYBIT.{}", st.symbol),
            Category::Linear => format!("BYBIT.{}P", st.symbol),
        };
        BybitLiveConfig {
            instrument: InstrumentId::from(instrument),
            category: st.category,
            symbol: st.symbol.clone(),
            tick_size: st.tick_size.parse().unwrap(),
            leverage: (st.category == Category::Linear).then_some(5.0),
            rest_url: self.rest_url.clone(),
            private_ws_url: self.private_ws_url.clone(),
            trade_ws_url: self.trade_ws_url.clone(),
            api_key: API_KEY.to_owned(),
            api_secret: API_SECRET.to_owned(),
        }
    }

    fn push_private(&self, message: Value) {
        let tx = self.state.lock().unwrap().private_tx.clone().unwrap();
        tx.send(message).unwrap();
    }

    fn drop_trade_ws(&self) {
        let tx = self.state.lock().unwrap().trade_tx.clone().unwrap();
        let _ = tx.send(None);
    }

    fn push_trade(&self, message: Value) {
        let tx = self.state.lock().unwrap().trade_tx.clone().unwrap();
        let _ = tx.send(Some(message));
    }
}

async fn handle_rest_conn(mut stream: tokio::net::TcpStream, state: Arc<Mutex<FakeBybitState>>) {
    let mut buf = vec![0u8; 65_536];
    let n = match stream.read(&mut buf).await {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let body = req.split_once("\r\n\r\n").map_or("", |(_, b)| b);

    let json_body = {
        let mut st = state.lock().unwrap();
        match (method, path) {
            ("GET", "/v5/user/query-api") => json!({
                "retCode": 0,
                "retMsg": "OK",
                "result": { "userID": 424242 },
                "time": st.server_time_ms
            }),
            ("GET", "/v5/market/instruments-info") => {
                let item = match st.category {
                    Category::Spot => json!({
                        "symbol": st.symbol,
                        "status": "Trading",
                        "baseCoin": st.base,
                        "quoteCoin": st.quote,
                        "priceFilter": { "tickSize": st.tick_size },
                        "lotSizeFilter": {
                            "basePrecision": st.qty_step,
                            "minOrderQty": st.min_qty,
                            "minOrderAmt": st.min_notional
                        }
                    }),
                    Category::Linear => json!({
                        "symbol": st.symbol,
                        "contractType": "LinearPerpetual",
                        "status": "Trading",
                        "baseCoin": st.base,
                        "quoteCoin": st.quote,
                        "settleCoin": st.quote,
                        "priceFilter": { "tickSize": st.tick_size },
                        "lotSizeFilter": {
                            "qtyStep": st.qty_step,
                            "minOrderQty": st.min_qty,
                            "minNotionalValue": st.min_notional
                        },
                        "leverageFilter": {
                            "minLeverage": "1",
                            "maxLeverage": "100",
                            "leverageStep": "0.01"
                        }
                    }),
                };
                json!({
                    "retCode": 0,
                    "retMsg": "OK",
                    "result": { "category": st.category.as_str(), "list": [item] }
                })
            }
            ("GET", "/v5/order/realtime") => {
                if let Some(link) = query_param(query, "orderLinkId") {
                    let order = st.rest_orders.get(link).filter(|_| !st.restarted);
                    let list = order.cloned().into_iter().collect::<Vec<_>>();
                    json!({ "retCode": 0, "retMsg": "OK", "result": { "list": list } })
                } else {
                    let req_cat = query_param(query, "category").unwrap_or("");
                    let req_settle = query_param(query, "settleCoin");
                    if req_cat == "linear" && req_settle.is_some_and(|s| s != "USDT" && s != "USDC")
                    {
                        json!({ "retCode": 10001, "retMsg": "invalid settleCoin" })
                    } else {
                        let list: Vec<Value> = st
                            .open_orders
                            .iter()
                            .filter(|(cat, _, _)| {
                                cat.as_str() == req_cat
                                    && (req_cat != "linear"
                                        || req_settle.is_none()
                                        || req_settle == Some(st.quote.as_str()))
                            })
                            .map(|(_, sym, oid)| json!({ "symbol": sym, "orderId": oid }))
                            .collect();
                        json!({ "retCode": 0, "retMsg": "OK", "result": { "list": list } })
                    }
                }
            }
            ("GET", "/v5/order/history") => {
                let asked = query_param(query, "orderStatus");
                let list = query_param(query, "orderLinkId")
                    .and_then(|link| st.rest_orders.get(link).cloned())
                    .filter(|order| {
                        let status = order["orderStatus"].as_str().unwrap();
                        match asked {
                            Some(asked) => asked.split(',').any(|asked| asked == status),
                            None => !["Cancelled", "Rejected", "Deactivated"].contains(&status),
                        }
                    })
                    .into_iter()
                    .collect::<Vec<_>>();
                json!({ "retCode": 0, "retMsg": "OK", "result": { "list": list } })
            }
            ("GET", "/v5/execution/list") => {
                st.executions_start_ms =
                    query_param(query, "startTime").and_then(|start| start.parse().ok());
                if std::mem::take(&mut st.fail_next_executions) {
                    json!({ "retCode": 10016, "retMsg": "Internal error" })
                } else {
                    json!({ "retCode": 0, "retMsg": "OK", "result": { "list": st.rest_executions } })
                }
            }
            ("POST", "/v5/order/cancel-all") => {
                st.cancel_all_calls += 1;
                let sym = st.symbol.clone();
                let cat = st.category;
                st.open_orders.retain(|(c, s, _)| !(*c == cat && s == &sym));
                if st.auto_cancel_all_updates
                    && let Some(tx) = st.private_tx.clone()
                {
                    let cat = st.category.as_str().to_owned();
                    let active: Vec<_> = st.live_orders.drain().collect();
                    for (link_id, (oid, side, price, qty, tif)) in active {
                        let _ = tx.send(json!({
                            "topic": format!("order.{cat}"),
                            "data": [{
                                "category": cat,
                                "symbol": sym,
                                "orderId": oid,
                                "orderLinkId": link_id,
                                "side": side,
                                "price": price,
                                "qty": qty,
                                "timeInForce": tif,
                                "orderStatus": "Cancelled",
                                "cancelType": "CancelByUser",
                                "rejectReason": "EC_NoError",
                                "cumExecQty": "0",
                                "updatedTime": "1795000000500"
                            }]
                        }));
                    }
                }
                json!({ "retCode": 0, "retMsg": "OK", "result": { "list": [] } })
            }
            ("POST", "/v5/position/set-leverage") => {
                let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                if let Some(lev) = parsed["buyLeverage"].as_str() {
                    st.set_leverage_calls.push(lev.to_owned());
                }
                json!({ "retCode": st.set_leverage_code, "retMsg": "OK", "result": {} })
            }
            ("GET", "/v5/position/list") => {
                let (side, size, idx) = st.linear_position.clone();
                json!({
                    "retCode": 0,
                    "retMsg": "OK",
                    "result": {
                        "list": [{
                            "symbol": st.symbol,
                            "side": side,
                            "size": size,
                            "positionIdx": idx
                        }]
                    }
                })
            }
            ("GET", "/v5/account/wallet-balance") => {
                st.balance_calls += 1;
                json!({
                    "retCode": 0,
                    "retMsg": "OK",
                    "result": {
                        "list": [{
                            "accountType": "UNIFIED",
                            "coin": [
                                { "coin": st.base, "walletBalance": st.spot_base_balance, "equity": st.spot_base_balance },
                                { "coin": st.quote, "walletBalance": "10000", "equity": "10000" }
                            ]
                        }]
                    }
                })
            }
            _ => json!({ "retCode": 10001, "retMsg": format!("unhandled {method} {path}") }),
        }
    };

    let payload = json_body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

fn query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key).then_some(v)
    })
}

async fn handle_private_ws(stream: tokio::net::TcpStream, state: Arc<Mutex<FakeBybitState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.lock().unwrap().private_tx = Some(tx);
    loop {
        tokio::select! {
            frame = ws.next() => {
                let Some(Ok(Message::Text(text))) = frame else {
                    break;
                };
                let msg: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                match msg["op"].as_str().unwrap_or("") {
                    "auth" => {
                        let _ = ws.send(Message::Text(json!({"op": "auth", "success": true, "retCode": 0}).to_string().into())).await;
                    }
                    "subscribe" => {
                        let _ = ws.send(Message::Text(json!({"op": "subscribe", "success": true, "retCode": 0}).to_string().into())).await;
                    }
                    "ping" => {
                        let _ = ws.send(Message::Text(json!({"op": "pong", "retCode": 0}).to_string().into())).await;
                    }
                    _ => {}
                }
            }
            out = rx.recv() => {
                let Some(msg) = out else { break; };
                if ws.send(Message::Text(msg.to_string().into())).await.is_err() {
                    break;
                }
            }
        }
    }
}

async fn handle_trade_ws(stream: tokio::net::TcpStream, state: Arc<Mutex<FakeBybitState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<Option<Value>>();
    state.lock().unwrap().trade_tx = Some(tx);
    loop {
        tokio::select! {
            frame = ws.next() => {
                let Some(Ok(Message::Text(text))) = frame else {
                    break;
                };
                let msg: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                let op = msg["op"].as_str().unwrap_or("").to_owned();
                let req_id = msg["reqId"].as_str().unwrap_or("").to_owned();
                let reply = match op.as_str() {
                    "auth" => json!({"op": "auth", "retCode": 0, "retMsg": "OK"}),
                    "ping" => json!({"op": "pong", "retCode": 0, "retMsg": "OK"}),
                    "order.create" => {
                        let mut st = state.lock().unwrap();
                        st.trade_ops.push(op.clone());
                        if let Some((code, err_msg)) = st.next_create_error.take() {
                            json!({"reqId": req_id, "op": op, "retCode": code, "retMsg": err_msg})
                        } else {
                            let arg = &msg["args"][0];
                            st.next_oid += 1;
                            let oid = format!("oid-{}", st.next_oid);
                            let link = arg["orderLinkId"].as_str().unwrap_or("").to_owned();
                            let side = arg["side"].as_str().unwrap_or("Buy").to_owned();
                            let price = arg["price"].as_str().unwrap_or("0").to_owned();
                            let qty = arg["qty"].as_str().unwrap_or("0").to_owned();
                            let tif = arg["timeInForce"].as_str().unwrap_or("GTC").to_owned();
                            st.live_orders.insert(link.clone(), (oid.clone(), side.clone(), price.clone(), qty.clone(), tif.clone()));
                            if st.auto_accept
                                && let Some(ptx) = st.private_tx.clone()
                            {
                                let cat = st.category.as_str().to_owned();
                                let sym = st.symbol.clone();
                                let _ = ptx.send(json!({
                                    "topic": format!("order.{cat}"),
                                    "data": [{
                                        "category": cat,
                                        "symbol": sym,
                                        "orderId": oid,
                                        "orderLinkId": link,
                                        "side": side,
                                        "price": price,
                                        "qty": qty,
                                        "timeInForce": tif,
                                        "orderStatus": "New",
                                        "rejectReason": "EC_NoError",
                                        "cumExecQty": "0",
                                        "updatedTime": "1795000000100"
                                    }]
                                }));
                            }
                            json!({
                                "reqId": req_id,
                                "op": op,
                                "retCode": 0,
                                "retMsg": "OK",
                                "data": { "orderId": oid, "orderLinkId": link }
                            })
                        }
                    }
                    "order.create-batch" => {
                        let mut st = state.lock().unwrap();
                        st.trade_ops.push(op.clone());
                        let reqs = msg["args"][0]["request"].as_array().cloned().unwrap_or_default();
                        let mut data_list = Vec::new();
                        let mut ext_list = Vec::new();
                        for arg in reqs {
                            st.next_oid += 1;
                            let oid = format!("oid-{}", st.next_oid);
                            let link = arg["orderLinkId"].as_str().unwrap_or("").to_owned();
                            let side = arg["side"].as_str().unwrap_or("Buy").to_owned();
                            let price = arg["price"].as_str().unwrap_or("0").to_owned();
                            let qty = arg["qty"].as_str().unwrap_or("0").to_owned();
                            let tif = arg["timeInForce"].as_str().unwrap_or("GTC").to_owned();
                            st.live_orders.insert(link.clone(), (oid.clone(), side.clone(), price.clone(), qty.clone(), tif.clone()));
                            if st.auto_accept
                                && let Some(ptx) = st.private_tx.clone()
                            {
                                let cat = st.category.as_str().to_owned();
                                let sym = st.symbol.clone();
                                let _ = ptx.send(json!({
                                    "topic": format!("order.{cat}"),
                                    "data": [{
                                        "category": cat,
                                        "symbol": sym,
                                        "orderId": oid,
                                        "orderLinkId": link,
                                        "side": side,
                                        "price": price,
                                        "qty": qty,
                                        "timeInForce": tif,
                                        "orderStatus": "New",
                                        "rejectReason": "EC_NoError",
                                        "cumExecQty": "0",
                                        "updatedTime": "1795000000100"
                                    }]
                                }));
                            }
                            data_list.push(json!({"orderId": oid, "orderLinkId": link}));
                            ext_list.push(json!({"code": 0, "msg": "OK"}));
                        }
                        json!({
                            "reqId": req_id,
                            "op": op,
                            "retCode": 0,
                            "retMsg": "OK",
                            "data": { "list": data_list },
                            "retExtInfo": { "list": ext_list }
                        })
                    }
                    "order.cancel" => {
                        let mut st = state.lock().unwrap();
                        st.trade_ops.push(op.clone());
                        if let Some((code, err_msg)) = st.next_cancel_error.take() {
                            json!({"reqId": req_id, "op": op, "retCode": code, "retMsg": err_msg})
                        } else {
                            let arg = &msg["args"][0];
                            let target_oid = arg["orderId"].as_str().map(str::to_owned);
                            let target_link = arg["orderLinkId"].as_str().map(str::to_owned);
                            let removed = st.live_orders.iter().find_map(|(link, (oid, ..))| {
                                if target_oid.as_deref() == Some(oid.as_str())
                                    || target_link.as_deref() == Some(link.as_str())
                                {
                                    Some(link.clone())
                                } else {
                                    None
                                }
                            });
                            if st.auto_cancel
                                && let Some(link) = removed
                                && let Some((oid, side, price, qty, tif)) = st.live_orders.remove(&link)
                                && let Some(ptx) = st.private_tx.clone()
                            {
                                let cat = st.category.as_str().to_owned();
                                let sym = st.symbol.clone();
                                let _ = ptx.send(json!({
                                    "topic": format!("order.{cat}"),
                                    "data": [{
                                        "category": cat,
                                        "symbol": sym,
                                        "orderId": oid,
                                        "orderLinkId": link,
                                        "side": side,
                                        "price": price,
                                        "qty": qty,
                                        "timeInForce": tif,
                                        "orderStatus": "Cancelled",
                                        "cancelType": "CancelByUser",
                                        "rejectReason": "EC_NoError",
                                        "cumExecQty": "0",
                                        "updatedTime": "1795000000200"
                                    }]
                                }));
                            }
                            json!({"reqId": req_id, "op": op, "retCode": 0, "retMsg": "OK", "data": {}})
                        }
                    }
                    "order.cancel-batch" => {
                        let mut st = state.lock().unwrap();
                        st.trade_ops.push(op.clone());
                        let reqs = msg["args"][0]["request"].as_array().cloned().unwrap_or_default();
                        let ext_list: Vec<Value> = reqs.iter().map(|_| json!({"code": 0, "msg": "OK"})).collect();
                        json!({
                            "reqId": req_id,
                            "op": op,
                            "retCode": 0,
                            "retMsg": "OK",
                            "data": { "list": [] },
                            "retExtInfo": { "list": ext_list }
                        })
                    }
                    _ => json!({"reqId": req_id, "op": op, "retCode": 0, "retMsg": "OK"}),
                };
                if ws.send(Message::Text(reply.to_string().into())).await.is_err() {
                    break;
                }
            }
            out = rx.recv() => {
                match out {
                    Some(Some(msg)) => {
                        if ws.send(Message::Text(msg.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    _ => {
                        let _ = ws.close(None).await;
                        break;
                    }
                }
            }
        }
    }
}

fn fast_limits() -> RecoveryLimits {
    RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_millis(300),
        poll: Duration::from_millis(50),
    }
}

fn submit_req(
    instrument: &str,
    id: &str,
    side: Side,
    price: f64,
    qty: f64,
    tif: TimeInForce,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side,
        order_type: OrderType::Limit,
        time_in_force: tif,
        price,
        quantity: qty,
        post_only,
        reference_price: None,
    }
}

fn cancel_req(instrument: &str, id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side,
    }
}

fn wait_events(venue: &mut WorkerVenue, count: usize) -> Vec<OrderEvent> {
    let mut collected = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while collected.len() < count && Instant::now() < deadline {
        collected.extend(venue.poll());
        if collected.len() < count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    collected
}

#[test]
fn linear_startup_cancels_resting_sets_leverage_and_refuses_other_symbol() {
    // Other symbol resting -> refused.
    let mut other_state = FakeBybitState::linear();
    other_state
        .open_orders
        .push((Category::Linear, "ETHUSDT".to_owned(), "other-1".to_owned()));
    let other_server = FakeBybitServer::start(other_state);
    let err = spawn_live_venue_with(other_server.config(), fast_limits())
        .err()
        .expect("should refuse resting order on another symbol");
    assert!(err.message().contains("ETHUSDT"), "{}", err.message());

    // Own symbol resting + 110043 leverage already set -> succeeds and cancels.
    let mut own_state = FakeBybitState::linear();
    own_state
        .open_orders
        .push((Category::Linear, "BTCUSDT".to_owned(), "own-1".to_owned()));
    own_state.set_leverage_code = 110043;
    let server = FakeBybitServer::start(own_state);
    let (venue, info) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();
    assert_eq!(info.uid.as_deref(), Some("424242"));
    assert_eq!(server.state.lock().unwrap().cancel_all_calls, 1);
    assert_eq!(server.state.lock().unwrap().set_leverage_calls, ["5"]);
    drop(venue);
}

/// A Trade WS send records when its write returned. The REST cancel-all has
/// no such time: its client returns only with the response.
#[test]
fn only_the_websocket_sends_record_send_done_ts() {
    let server = FakeBybitServer::start(FakeBybitState::linear());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "timed",
            Side::Buy,
            80_000.0,
            0.002,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Measured,
    );
    venue
        .cancel_all(vec![cancel_req("BYBIT.BTCUSDTP", "timed", Side::Buy)])
        .unwrap();
    crate::worker::assert_sent_and_answered(
        &mut venue,
        "timed",
        crate::worker::WriteTime::Unmeasured,
    );
}

#[test]
fn linear_submit_fill_cancel_and_post_only_cross() {
    let server = FakeBybitServer::start(FakeBybitState::linear());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    // 1. Submit PostOnly limit -> Accepted, then filled (maker rebate).
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "o1",
            Side::Buy,
            80_000.0,
            0.002,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let accepted = wait_events(&mut venue, 1);
    assert!(matches!(
        accepted.as_slice(),
        [OrderEvent::Accepted { internal_order_id, .. }] if internal_order_id.as_str() == "o1"
    ));

    let link_id = server
        .state
        .lock()
        .unwrap()
        .live_orders
        .keys()
        .next()
        .unwrap()
        .clone();
    server.push_private(json!({
        "topic": "execution.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "execId": "exec-1",
            "orderId": "oid-1001",
            "orderLinkId": link_id,
            "side": "Buy",
            "execPrice": "80000.0",
            "execQty": "0.002",
            "execFee": "-0.016",
            "feeCurrency": "USDT",
            "isMaker": true,
            "execType": "Trade",
            "execTime": "1795000000300"
        }]
    }));
    // Duplicate execId must be ignored.
    server.push_private(json!({
        "topic": "execution.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "execId": "exec-1",
            "orderId": "oid-1001",
            "orderLinkId": link_id,
            "side": "Buy",
            "execPrice": "80000.0",
            "execQty": "0.002",
            "execFee": "-0.016",
            "feeCurrency": "USDT",
            "isMaker": true,
            "execType": "Trade",
            "execTime": "1795000000300"
        }]
    }));
    let fills = wait_events(&mut venue, 1);
    assert!(matches!(
        fills.as_slice(),
        [OrderEvent::Filled {
            internal_order_id,
            fill_id,
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price,
            quantity,
            fee_quote,
            left_book: true,
            ..
        }] if internal_order_id.as_str() == "o1"
            && fill_id == "exec-1"
            && (*price - 80_000.0).abs() < 1e-9
            && (*quantity - 0.002).abs() < 1e-9
            && (*fee_quote - (-0.016)).abs() < 1e-9
    ));

    // 2. PostOnly order that crosses on matching engine -> Rejected(PostOnlyWouldCross).
    server.state.lock().unwrap().auto_accept = false;
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "o2",
            Side::Sell,
            79_999.0,
            0.001,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    // Wait until Trade WS recorded o2.
    let link2 = loop {
        if let Some(k) = server
            .state
            .lock()
            .unwrap()
            .live_orders
            .keys()
            .find(|k| *k != &link_id)
            .cloned()
        {
            break k;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    server.push_private(json!({
        "topic": "order.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "orderId": "oid-1002",
            "orderLinkId": link2,
            "orderStatus": "Rejected",
            "rejectReason": "EC_PostOnlyWillTakeLiquidity",
            "cumExecQty": "0",
            "updatedTime": "1795000000400"
        }]
    }));
    let rejected = wait_events(&mut venue, 1);
    assert!(matches!(
        rejected.as_slice(),
        [OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }] if internal_order_id.as_str() == "o2"
    ));

    // 3. Rate limit on Trade WS -> RejectReason::RateLimited.
    server.state.lock().unwrap().next_create_error = Some((10006, "Too many visits".to_owned()));
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "o3",
            Side::Buy,
            80_000.0,
            0.001,
            TimeInForce::Gtc,
            false,
        ))
        .unwrap();
    let rl = wait_events(&mut venue, 1);
    assert!(matches!(
        rl.as_slice(),
        [OrderEvent::Rejected {
            internal_order_id,
            reason: RejectReason::RateLimited(_),
            ..
        }] if internal_order_id.as_str() == "o3"
    ));
}

#[test]
fn spot_buy_base_fee_and_reconnect_recovery_reconciles_balance() {
    let server = FakeBybitServer::start(FakeBybitState::spot());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    // Place a spot Buy order and receive a fill whose fee is charged in BTC (base coin).
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDT",
            "s1",
            Side::Buy,
            80_000.0,
            0.01,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let accepted = wait_events(&mut venue, 1);
    assert!(matches!(accepted.as_slice(), [OrderEvent::Accepted { .. }]));
    let link_id = server
        .state
        .lock()
        .unwrap()
        .live_orders
        .keys()
        .next()
        .unwrap()
        .clone();

    // Spot Buy: 0.01 BTC at 80,000, fee = 0.00001 BTC -> fee_quote = 0.8 USDT,
    // net BTC added to wallet = 0.01 - 0.00001 = 0.00999 -> total BTC = 1.00999.
    {
        let mut state = server.state.lock().unwrap();
        // The full execution removes this order before the reconnect sweep.
        assert!(state.live_orders.remove(&link_id).is_some());
        state.spot_base_balance = "1.00999".to_owned();
    }
    server.push_private(json!({
        "topic": "execution.spot",
        "data": [{
            "category": "spot",
            "symbol": "BTCUSDT",
            "execId": "spot-exec-1",
            "orderId": "oid-1001",
            "orderLinkId": link_id,
            "side": "Buy",
            "execPrice": "80000.0",
            "execQty": "0.01",
            "execFee": "0.00001",
            "feeCurrency": "BTC",
            "isMaker": true,
            "execType": "Trade",
            "execTime": "1795000000300"
        }]
    }));
    let fills = wait_events(&mut venue, 1);
    assert!(matches!(
        fills.as_slice(),
        [OrderEvent::Filled {
            fee_quote,
            quantity,
            ..
        }] if (*fee_quote - 0.8).abs() < 1e-9 && (*quantity - 0.01).abs() < 1e-9
    ));

    // Trigger Trade WS 10019 restart -> reconnects and confirms spot BTC balance == 1.00999.
    server.push_trade(json!({ "retCode": 10019, "retMsg": "ws trade restarting" }));
    std::thread::sleep(Duration::from_millis(200));
    venue.check_health().expect("recovery should succeed");
}

#[test]
fn spot_sell_rebate_in_base_coin_reconciles_after_reconnect() {
    let server = FakeBybitServer::start(FakeBybitState::spot());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDT",
            "s1",
            Side::Sell,
            80_000.0,
            0.01,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    assert!(matches!(
        wait_events(&mut venue, 1).as_slice(),
        [OrderEvent::Accepted { .. }]
    ));

    let (link_id, at_startup) = {
        let mut state = server.state.lock().unwrap();
        let link_id = state.live_orders.drain().next().unwrap().0;
        state.spot_base_balance = "0.9900001".to_owned();
        (link_id, state.balance_calls)
    };
    server.push_private(json!({
        "topic": "execution.spot",
        "data": [{
            "category": "spot",
            "symbol": "BTCUSDT",
            "execId": "spot-exec-1",
            "orderId": "oid-1001",
            "orderLinkId": link_id,
            "side": "Sell",
            "execPrice": "80000.0",
            "execQty": "0.01",
            "execFee": "-0.0000001",
            "feeRate": "-0.00001",
            "feeCurrency": "BTC",
            "isMaker": true,
            "execType": "Trade",
            "execTime": "1795000000300"
        }]
    }));
    assert!(matches!(
        wait_events(&mut venue, 1).as_slice(),
        [OrderEvent::Filled { fee_quote, .. }] if (*fee_quote + 0.008).abs() < 1e-9
    ));

    server.push_trade(json!({ "retCode": 10019, "retMsg": "ws trade restarting" }));
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.state.lock().unwrap().balance_calls == at_startup && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let resumed = (0..).take_while(|_| Instant::now() < deadline).any(|n| {
        venue.check_health().expect("recovery should succeed");
        let _ = venue.submit(submit_req(
            "BYBIT.BTCUSDT",
            &format!("after-{n}"),
            Side::Sell,
            80_000.0,
            0.01,
            TimeInForce::Gtc,
            true,
        ));
        matches!(
            wait_events(&mut venue, 1).as_slice(),
            [OrderEvent::Accepted { .. }]
        )
    });
    assert!(resumed, "recovery should succeed");
}

#[test]
fn reconnect_recovery_accepts_a_large_spot_balance() {
    let mut state = FakeBybitState::spot();
    state.spot_base_balance = "100000000".to_owned();
    let server = FakeBybitServer::start(state);
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();
    let balance_calls = || server.state.lock().unwrap().balance_calls;
    let at_startup = balance_calls();

    server.push_trade(json!({ "retCode": 10019, "retMsg": "ws trade restarting" }));
    let deadline = Instant::now() + Duration::from_secs(5);
    while balance_calls() == at_startup && venue.check_health().is_ok() && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    venue.check_health().expect("recovery should succeed");
    assert!(
        balance_calls() > at_startup,
        "recovery never read the balance"
    );

    // Orders are rejected until recovery has finished.
    let accepted = (0..).take_while(|_| Instant::now() < deadline).any(|n| {
        std::thread::sleep(Duration::from_millis(10));
        venue.check_health().expect("recovery should succeed");
        let _ = venue.submit(submit_req(
            "BYBIT.BTCUSDT",
            &format!("after-{n}"),
            Side::Buy,
            80_000.0,
            0.01,
            TimeInForce::Gtc,
            true,
        ));
        matches!(
            wait_events(&mut venue, 1).as_slice(),
            [OrderEvent::Accepted { .. }]
        )
    });
    assert!(accepted, "recovery should succeed");
}

#[test]
fn unknown_fill_is_fatal_and_sweeps_open_orders() {
    let server = FakeBybitServer::start(FakeBybitState::linear());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    server.push_private(json!({
        "topic": "execution.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "execId": "rogue-1",
            "orderId": "rogue-oid",
            "orderLinkId": "rogue-link",
            "side": "Buy",
            "execPrice": "80000.0",
            "execQty": "0.001",
            "execFee": "0.04",
            "feeCurrency": "USDT",
            "isMaker": false,
            "execType": "Trade",
            "execTime": "1795000000300"
        }]
    }));
    let deadline = Instant::now() + Duration::from_secs(3);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.check_health().is_err(), "unknown fill must be fatal");
    let sweep_deadline = Instant::now() + Duration::from_secs(3);
    while server.state.lock().unwrap().cancel_all_calls == 0 && Instant::now() < sweep_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        server.state.lock().unwrap().cancel_all_calls >= 1,
        "fatal must run cancel-all sweep"
    );
}

#[test]
fn cancel_all_cancels_every_open_order_and_every_request_is_timed_sent_or_not() {
    let server = FakeBybitServer::start(FakeBybitState::linear());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    // 1. Local check reject (off-tick price) -> timed locally.
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "bad-price",
            Side::Buy,
            80_000.05,
            0.001,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    // 2. Native modify -> rejected locally and timed.
    let replace = ReplaceOrderRequest {
        cancel: cancel_req("BYBIT.BTCUSDTP", "missing", Side::Buy),
        submit: submit_req(
            "BYBIT.BTCUSDTP",
            "replace-child",
            Side::Buy,
            80_000.0,
            0.001,
            TimeInForce::Gtc,
            true,
        ),
    };
    venue.replace(replace).unwrap();
    // 3. Valid submit -> sent over Trade WS and timed.
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "o-live",
            Side::Buy,
            80_000.0,
            0.001,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let _ = wait_events(&mut venue, 4); // bad-price rej, replace parent+child rej, o-live accepted

    // 4. CancelAll -> cancels o-live via REST /v5/order/cancel-all and times it.
    venue
        .cancel_all(vec![cancel_req("BYBIT.BTCUSDTP", "o-live", Side::Buy)])
        .unwrap();
    let cancelled = wait_events(&mut venue, 1);
    assert!(matches!(
        cancelled.as_slice(),
        [OrderEvent::CancelAccepted { internal_order_id, .. }] if internal_order_id.as_str() == "o-live"
    ));

    // Verify every single request received its action timing record.
    let mut timed_ids = std::collections::HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while timed_ids.len() < 3 && Instant::now() < deadline {
        for timed in venue.poll_action_lifecycle_timestamps() {
            timed_ids.insert(timed.internal_order_id.as_str().to_owned());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    for expected in ["bad-price", "replace-child", "o-live"] {
        assert!(
            timed_ids.contains(expected),
            "missing action timing for {expected}; got {timed_ids:?}"
        );
    }

    // Also test disconnect drop + recovery cleanly.
    server.drop_trade_ws();
    std::thread::sleep(Duration::from_millis(200));
    venue
        .check_health()
        .expect("clean disconnect should recover");
}

#[test]
fn individual_cancel_resting_pre_ack_retry_and_stale_flag_cleared() {
    let server = FakeBybitServer::start(FakeBybitState::linear());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    // 1. Normal resting cancel via Trade WS order.cancel.
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "c1",
            Side::Buy,
            80_000.0,
            0.001,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let ev = wait_events(&mut venue, 1);
    assert!(matches!(ev.as_slice(), [OrderEvent::Accepted { .. }]));
    venue
        .cancel(cancel_req("BYBIT.BTCUSDTP", "c1", Side::Buy))
        .unwrap();
    let cancelled = wait_events(&mut venue, 1);
    assert!(matches!(
        cancelled.as_slice(),
        [OrderEvent::CancelAccepted { internal_order_id, .. }] if internal_order_id.as_str() == "c1"
    ));

    // 2. Stale cancel_requested cleared after CancelRejected: subsequent venue
    // cancel must emit Expired, not CancelAccepted.
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "c2",
            Side::Buy,
            80_000.0,
            0.001,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let ev = wait_events(&mut venue, 1);
    assert!(matches!(ev.as_slice(), [OrderEvent::Accepted { .. }]));
    let link2 = server
        .state
        .lock()
        .unwrap()
        .live_orders
        .keys()
        .next()
        .unwrap()
        .clone();
    server.state.lock().unwrap().next_cancel_error = Some((10006, "Too many visits".to_owned()));
    venue
        .cancel(cancel_req("BYBIT.BTCUSDTP", "c2", Side::Buy))
        .unwrap();
    let rej = wait_events(&mut venue, 1);
    assert!(matches!(
        rej.as_slice(),
        [OrderEvent::CancelRejected {
            internal_order_id,
            reason: RejectReason::RateLimited(_),
            ..
        }] if internal_order_id.as_str() == "c2"
    ));
    // Now venue cancels c2 unsolicited (e.g. SMP / expiry) -> must be Expired!
    server.push_private(json!({
        "topic": "order.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "orderId": "oid-1002",
            "orderLinkId": link2,
            "orderStatus": "Cancelled",
            "cancelType": "CancelBySmp",
            "rejectReason": "EC_NoError",
            "cumExecQty": "0",
            "updatedTime": "1795000000500"
        }]
    }));
    let expired = wait_events(&mut venue, 1);
    assert!(matches!(
        expired.as_slice(),
        [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id.as_str() == "c2"
    ));
    server.state.lock().unwrap().live_orders.clear();

    // 3. Pre-ack cancel retry: submit without auto_accept, cancel before New
    // arrives and get 110001; once New arrives, worker retries cancel and succeeds.
    {
        let mut st = server.state.lock().unwrap();
        st.auto_accept = false;
        st.next_cancel_error = Some((110001, "Order does not exist".to_owned()));
    }
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "c3",
            Side::Buy,
            80_000.0,
            0.001,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let link3 = loop {
        if let Some(k) = server
            .state
            .lock()
            .unwrap()
            .live_orders
            .keys()
            .next()
            .cloned()
        {
            break k;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    venue
        .cancel(cancel_req("BYBIT.BTCUSDTP", "c3", Side::Buy))
        .unwrap();
    // Wait until the pre-ack cancel hit the server and consumed next_cancel_error.
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while server.state.lock().unwrap().next_cancel_error.is_some() && Instant::now() < wait_deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    // Now push New on private WS -> worker should emit Accepted and immediately retry cancel.
    server.push_private(json!({
        "topic": "order.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "orderId": "oid-1003",
            "orderLinkId": link3,
            "orderStatus": "New",
            "rejectReason": "EC_NoError",
            "cumExecQty": "0",
            "updatedTime": "1795000000600"
        }]
    }));
    let events = wait_events(&mut venue, 2);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { internal_order_id: id1, .. },
                OrderEvent::CancelAccepted { internal_order_id: id2, .. }
            ] if id1.as_str() == "c3" && id2.as_str() == "c3"
        ),
        "expected Accepted then CancelAccepted from pre-ack retry, got {events:?}"
    );
}

fn linear_orders() -> super::orders::BybitOrders {
    use super::MarketDefinition;
    use super::orders::BybitOrders;
    use super::units::OrderUnits;

    let def = MarketDefinition {
        schema_version: 2,
        instrument: "BYBIT.BTCUSDTP".to_owned(),
        category: Category::Linear,
        symbol: "BTCUSDT".to_owned(),
        base: "BTC".to_owned(),
        quote: "USDT".to_owned(),
        tick_size: "0.10".to_owned(),
        qty_step: "0.001".to_owned(),
        min_order_qty: Some("0.001".to_owned()),
        min_notional: Some("5".to_owned()),
    };
    let units = OrderUnits::from_definition(&def).unwrap();
    BybitOrders::new(InstrumentId::from("BYBIT.BTCUSDTP"), units, 1_000_000_000)
}

#[test]
fn cancel_all_retry_not_found_waits_for_private_cancel_report() {
    use super::orders::TradeReplyOutcome;

    for individual in [false, true] {
        let mut orders = linear_orders();
        let instrument = "BYBIT.BTCUSDTP";
        let request = submit_req(
            instrument,
            "early",
            Side::Buy,
            80_000.0,
            0.001,
            TimeInForce::Gtc,
            true,
        );
        assert!(orders.queue_submit(request, 10).is_empty());
        orders.next_outbound_frame(1_795_000_000_000).unwrap();
        let (_, link, _) = orders.open_order_link_ids().pop().unwrap();

        let update = |status: &str| {
            json!({
                "symbol": "BTCUSDT", "orderLinkId": link, "orderId": "oid-1",
                "orderStatus": status, "cumExecQty": "0"
            })
        };
        let mut events = Vec::new();
        if !individual {
            let (_, remote) =
                orders.prepare_cancel_all(&[cancel_req(instrument, "early", Side::Buy)], 11);
            assert_eq!(remote, [InternalOrderId::from("early")]);
            orders.confirm_cancel_all();
        }
        orders
            .apply_order_update(&update("New"), 12, &mut events)
            .unwrap();
        if individual {
            // The original cancel is queued when a second order triggers REST.
            let other = submit_req(
                instrument,
                "other",
                Side::Sell,
                81000.0,
                0.001,
                TimeInForce::Gtc,
                true,
            );
            assert!(orders.queue_submit(other, 12).is_empty());
            orders.next_outbound_frame(1_795_000_000_001).unwrap();
            assert!(
                orders
                    .queue_cancel(cancel_req(instrument, "early", Side::Buy), 12)
                    .is_empty()
            );
            let (_, remote) =
                orders.prepare_cancel_all(&[cancel_req(instrument, "other", Side::Sell)], 12);
            assert_eq!(remote, [InternalOrderId::from("other")]);
            orders.confirm_cancel_all();
        }
        let retry = orders.next_outbound_frame(1_795_000_000_001).unwrap();
        let frame: Value = serde_json::from_str(&retry.text).unwrap();
        let reply = json!({
            "reqId": frame["reqId"], "op": "order.cancel",
            "retCode": 110001, "retMsg": "order does not exist"
        });
        assert!(matches!(orders.on_trade_message(&reply, 13).unwrap(),
        TradeReplyOutcome::Events(ref rejected) if rejected.is_empty()));
        orders
            .apply_order_update(&update("Cancelled"), 14, &mut events)
            .unwrap();
        assert_eq!(events.len(), 2);
        assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
        assert!(matches!(events[1].event, OrderEvent::CancelAccepted { .. }));
    }
}

/// Fills arrive on another socket, so the refusal can come first. The order
/// must wait for its fill: three `OrderNotLive` stop the strategy.
#[test]
fn a_cancel_refused_after_a_fill_waits_for_the_fill() {
    use super::orders::TradeReplyOutcome;
    let mut orders = linear_orders();
    let instrument = "BYBIT.BTCUSDTP";
    let submit = submit_req(
        instrument,
        "c1",
        Side::Buy,
        80_000.0,
        0.001,
        TimeInForce::Gtc,
        true,
    );
    assert!(orders.queue_submit(submit, 10).is_empty());
    orders.next_outbound_frame(1_795_000_000_000).unwrap();
    let (_, link, _) = orders.open_order_link_ids().into_iter().next().unwrap();
    let mut events = Vec::new();
    let update = json!({
        "category": "linear", "symbol": "BTCUSDT", "orderId": "oid-1", "orderLinkId": link,
        "orderStatus": "New", "rejectReason": "EC_NoError", "cumExecQty": "0",
        "updatedTime": "1795000000001"
    });
    orders.apply_order_update(&update, 11, &mut events).unwrap();
    assert!(
        orders
            .queue_cancel(cancel_req(instrument, "c1", Side::Buy), 12)
            .is_empty()
    );
    let sent = orders.next_outbound_frame(1_795_000_000_002).unwrap();
    let sent: Value = serde_json::from_str(&sent.text).unwrap();
    let missing = json!({
        "reqId": sent["reqId"], "op": "order.cancel",
        "retCode": 110001, "retMsg": "order not exists or too late to cancel"
    });
    let TradeReplyOutcome::Events(events) = orders.on_trade_message(&missing, 13).unwrap() else {
        panic!("expected a refused cancel");
    };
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

#[test]
fn shutdown_does_not_acknowledge_cancels_for_iocs() {
    let mut orders = linear_orders();
    let instrument = "BYBIT.BTCUSDTP";
    for (id, tif) in [("rest", TimeInForce::Gtc), ("sent", TimeInForce::Ioc)] {
        assert!(
            orders
                .queue_submit(
                    submit_req(instrument, id, Side::Buy, 80_000.0, 0.001, tif, false),
                    10,
                )
                .is_empty()
        );
    }
    orders.next_outbound_frame(1_795_000_000_000).unwrap();
    let (_, link, _) = orders
        .open_order_link_ids()
        .into_iter()
        .find(|(id, _, _)| id.as_str() == "sent")
        .unwrap();
    assert!(
        orders
            .queue_submit(
                submit_req(
                    instrument,
                    "queued",
                    Side::Buy,
                    80_000.0,
                    0.001,
                    TimeInForce::Ioc,
                    false
                ),
                11,
            )
            .is_empty()
    );
    let (events, remote) =
        orders.prepare_cancel_all(&[cancel_req(instrument, "rest", Side::Buy)], 12);
    assert_eq!(remote, [InternalOrderId::from("rest")]);
    assert_eq!(events.len(), 1);
    assert!(matches!(&events[0].event, OrderEvent::Rejected {
        internal_order_id, reason: RejectReason::NotSent(_), ..
    } if internal_order_id.as_str() == "queued"));
    let mut reports = Vec::new();
    orders.apply_order_update(&json!({
        "symbol": "BTCUSDT", "orderLinkId": link, "orderStatus": "Cancelled", "cumExecQty": "0"
    }), 13, &mut reports).unwrap();
    assert!(
        matches!(&reports[0].event, OrderEvent::Expired { internal_order_id, .. }
        if internal_order_id.as_str() == "sent")
    );
    assert!(orders.next_outbound_frame(1_795_000_000_010).is_none());
}

#[test]
fn batch_create_partial_failure_handles_ret_ext_info() {
    use super::orders::TradeReplyOutcome;
    let mut orders = linear_orders();

    assert!(
        orders
            .queue_submit(
                submit_req(
                    "BYBIT.BTCUSDTP",
                    "b1",
                    Side::Buy,
                    80_000.0,
                    0.001,
                    TimeInForce::Gtc,
                    true
                ),
                10,
            )
            .is_empty()
    );
    assert!(
        orders
            .queue_submit(
                submit_req(
                    "BYBIT.BTCUSDTP",
                    "b2",
                    Side::Sell,
                    80_100.0,
                    0.001,
                    TimeInForce::Gtc,
                    true
                ),
                11,
            )
            .is_empty()
    );

    let frame = orders.next_outbound_frame(1_795_000_000_000).unwrap();
    assert_eq!(frame.internal_order_ids.len(), 2);
    let sent: Value = serde_json::from_str(&frame.text).unwrap();
    assert_eq!(sent["op"], "order.create-batch");
    let req_id = sent["reqId"].as_str().unwrap().to_owned();

    // First order succeeds (code 0), second fails (110017 invalid qty).
    let reply = json!({
        "reqId": req_id,
        "op": "order.create-batch",
        "retCode": 0,
        "retMsg": "OK",
        "data": { "list": [{ "orderId": "oid-b1" }, {}] },
        "retExtInfo": {
            "list": [
                { "code": 0, "msg": "OK" },
                { "code": 110017, "msg": "Order qty is invalid" }
            ]
        }
    });
    let outcome = orders.on_trade_message(&reply, 20).unwrap();
    match outcome {
        TradeReplyOutcome::Events(events) => {
            assert_eq!(events.len(), 1);
            assert!(matches!(
                &events[0].event,
                OrderEvent::Rejected {
                    internal_order_id,
                    reason: RejectReason::InvalidSize(_),
                    ..
                } if internal_order_id.as_str() == "b2"
            ));
        }
        TradeReplyOutcome::Reconnect(reason) => panic!("unexpected reconnect: {reason}"),
    }
    // b1 is still open waiting for Private WS New; b2 is closed.
    assert_eq!(orders.open_order_link_ids().len(), 1);
    assert_eq!(orders.open_order_link_ids()[0].0.as_str(), "b1");
}

#[test]
fn ioc_partial_fill_and_zero_fill_expire_cleanly() {
    let mut state = FakeBybitState::linear();
    state.auto_accept = false;
    let server = FakeBybitServer::start(state);
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    // 1. IOC partial fill + PartiallyFilledCanceled -> Accepted, Filled(left_book: false), Expired.
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "ioc1",
            Side::Buy,
            80_000.0,
            0.002,
            TimeInForce::Ioc,
            false,
        ))
        .unwrap();
    let (link1, oid1) = loop {
        if let Some((link, (oid, ..))) = server.state.lock().unwrap().live_orders.iter().next() {
            break (link.clone(), oid.clone());
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    server.push_private(json!({
        "topic": "execution.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "execId": "ioc-exec-1",
            "orderId": oid1,
            "orderLinkId": link1,
            "side": "Buy",
            "execPrice": "80000.0",
            "execQty": "0.001",
            "execFee": "0.044",
            "feeCurrency": "USDT",
            "isMaker": false,
            "execType": "Trade",
            "execTime": "1795000000300"
        }]
    }));
    server.push_private(json!({
        "topic": "order.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "orderId": oid1,
            "orderLinkId": link1,
            "orderStatus": "PartiallyFilledCanceled",
            "cancelType": "CancelByUser",
            "rejectReason": "EC_NoImmediateQtyToFill",
            "cumExecQty": "0.001",
            "updatedTime": "1795000000301"
        }]
    }));
    let events = wait_events(&mut venue, 3);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::Accepted { internal_order_id: id1, .. },
                OrderEvent::Filled { internal_order_id: id2, left_book: false, .. },
                OrderEvent::Expired { internal_order_id: id3, .. }
            ] if id1.as_str() == "ioc1" && id2.as_str() == "ioc1" && id3.as_str() == "ioc1"
        ),
        "expected Accepted, Filled(left_book: false), Expired; got {events:?}"
    );
    server.state.lock().unwrap().live_orders.clear();

    // 2. IOC zero fill with no prior acknowledgment expires immediately.
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "ioc2",
            Side::Sell,
            80_500.0,
            0.001,
            TimeInForce::Ioc,
            false,
        ))
        .unwrap();
    let (link2, oid2) = loop {
        if let Some((link, (oid, ..))) = server.state.lock().unwrap().live_orders.iter().next() {
            break (link.clone(), oid.clone());
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    server.push_private(json!({
        "topic": "order.linear",
        "data": [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "orderId": oid2,
            "orderLinkId": link2,
            "orderStatus": "Cancelled",
            "cancelType": "CancelByUser",
            "rejectReason": "EC_NoImmediateQtyToFill",
            "cumExecQty": "0",
            "updatedTime": "1795000000400"
        }]
    }));
    let events2 = wait_events(&mut venue, 1);
    assert!(
        matches!(
            events2.as_slice(),
            [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id.as_str() == "ioc2"
        ),
        "expected Expired for zero-fill IOC; got {events2:?}"
    );
}

#[test]
fn reconnect_recovery_settles_open_orders_and_detects_position_mismatch() {
    let mut state = FakeBybitState::linear();
    state.auto_cancel_all_updates = false;
    let server = FakeBybitServer::start(state);
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    // Submit an order and let it rest.
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "rec1",
            Side::Buy,
            80_000.0,
            0.002,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let ev = wait_events(&mut venue, 1);
    assert!(matches!(ev.as_slice(), [OrderEvent::Accepted { .. }]));
    let link_id = server
        .state
        .lock()
        .unwrap()
        .live_orders
        .keys()
        .next()
        .unwrap()
        .clone();

    // Script REST execution + order history + matching linear position for recovery.
    {
        let mut st = server.state.lock().unwrap();
        st.rest_executions.push(json!({
            "category": "linear",
            "symbol": "BTCUSDT",
            "execId": "rec-exec-1",
            "orderId": "oid-1001",
            "orderLinkId": link_id,
            "side": "Buy",
            "execPrice": "80000.0",
            "execQty": "0.002",
            "execFee": "0.032",
            "feeCurrency": "USDT",
            "isMaker": true,
            "execType": "Trade",
            "execTime": "1795000000500"
        }));
        st.rest_orders.insert(
            link_id.clone(),
            json!({
                "category": "linear",
                "symbol": "BTCUSDT",
                "orderId": "oid-1001",
                "orderLinkId": link_id,
                "orderStatus": "Filled",
                "rejectReason": "EC_NoError",
                "cumExecQty": "0.002",
                "updatedTime": "1795000000501"
            }),
        );
        st.linear_position = ("Buy".to_owned(), "0.002".to_owned(), 0);
    }

    // Drop Trade WS -> recovery settles rec1 from REST and confirms position == 0.002.
    server.drop_trade_ws();
    let settled = wait_events(&mut venue, 1);
    assert!(matches!(
        settled.as_slice(),
        [OrderEvent::Filled {
            internal_order_id,
            fill_id,
            left_book: true,
            ..
        }] if internal_order_id.as_str() == "rec1" && fill_id == "rec-exec-1"
    ));
    std::thread::sleep(Duration::from_millis(150));
    venue
        .check_health()
        .expect("recovery with matching position should succeed");

    // Now corrupt the account position and disconnect again -> must be fatal.
    server.state.lock().unwrap().linear_position = ("Buy".to_owned(), "0.999".to_owned(), 0);
    server.drop_trade_ws();
    let deadline = Instant::now() + Duration::from_secs(7);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        venue.check_health().is_err(),
        "unexplained position mismatch during recovery must be fatal"
    );
}

#[test]
fn recovery_settles_an_order_cancelled_before_a_bybit_restart() {
    let mut state = FakeBybitState::linear();
    state.auto_cancel_all_updates = false;
    let server = FakeBybitServer::start(state);
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();
    venue
        .submit(submit_req(
            "BYBIT.BTCUSDTP",
            "gone",
            Side::Buy,
            80_000.0,
            0.002,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let accepted = wait_events(&mut venue, 1);
    assert!(matches!(accepted.as_slice(), [OrderEvent::Accepted { .. }]));
    {
        let mut st = server.state.lock().unwrap();
        let link_id = st.live_orders.keys().next().unwrap().clone();
        let order = json!({
            "category": "linear",
            "symbol": "BTCUSDT",
            "orderId": "oid-1001",
            "orderLinkId": link_id,
            "orderStatus": "Cancelled",
            "cancelType": "CancelByUser",
            "rejectReason": "EC_NoError",
            "cumExecQty": "0",
            "updatedTime": "1795000000501"
        });
        st.rest_orders.insert(link_id, order);
        st.restarted = true;
    }
    server.drop_trade_ws();
    let settled = wait_events(&mut venue, 1);
    assert!(
        matches!(settled.as_slice(), [OrderEvent::Expired { internal_order_id, .. }]
            if internal_order_id.as_str() == "gone"),
        "{settled:?} {:?}",
        venue.check_health()
    );
    std::thread::sleep(Duration::from_millis(150));
    venue
        .check_health()
        .expect("the order was cancelled, not lost");
}

#[test]
fn startup_refuses_hedge_mode_and_cross_category_resting_orders() {
    // Hedge mode (positionIdx != 0) refused at startup.
    let mut hedge = FakeBybitState::linear();
    hedge.linear_position = ("Buy".to_owned(), "0.001".to_owned(), 1);
    let hedge_server = FakeBybitServer::start(hedge);
    let err = spawn_live_venue_with(hedge_server.config(), fast_limits())
        .err()
        .expect("hedge mode must be refused");
    assert!(
        err.message().contains("positionIdx") || err.message().contains("hedge"),
        "{}",
        err.message()
    );

    // Cross-category resting order (spot order open when starting linear) refused.
    let mut cross = FakeBybitState::linear();
    cross.open_orders.push((
        Category::Spot,
        "BTCUSDT".to_owned(),
        "spot-open-1".to_owned(),
    ));
    let cross_server = FakeBybitServer::start(cross);
    let err = spawn_live_venue_with(cross_server.config(), fast_limits())
        .err()
        .expect("cross-category resting order must be refused");
    assert!(err.message().contains("spot"), "{}", err.message());
}

/// A linear funding execution. A positive `fee` is funding we pay.
fn funding(exec_id: &str, fee: &str) -> Value {
    json!({
        "category": "linear",
        "symbol": "BTCUSDT",
        "execId": exec_id,
        "orderId": "",
        "orderLinkId": "",
        "side": "Buy",
        "execPrice": "80000.0",
        "execQty": "0.001",
        "execFee": fee,
        "feeCurrency": "USDT",
        "isMaker": false,
        "execType": "Funding",
        "execTime": "1795000000300"
    })
}

fn wait_funding(venue: &mut WorkerVenue) -> FundingPayment {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        venue.check_health().unwrap();
        let mut payments = venue.poll_funding();
        if let Some(payment) = payments.pop() {
            assert!(payments.is_empty(), "counted twice: {payments:?}");
            return payment;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("no funding reported");
}

/// With no order open, recovery still reads the funding settled since the
/// last message of the lost stream, and repeats a read that fails.
#[test]
fn recovery_counts_funding_settled_while_disconnected() {
    let server = FakeBybitServer::start(FakeBybitState {
        server_time_ms: Some(1),
        ..FakeBybitState::linear()
    });
    let limits = RecoveryLimits {
        settle: Duration::from_secs(5),
        ..fast_limits()
    };
    let (mut venue, _) = spawn_live_venue_with(server.config(), limits).unwrap();
    server.push_private(json!({
        "topic": "execution.linear",
        "data": [funding("funding-1", "0.01")]
    }));
    assert_eq!(wait_funding(&mut venue).quote, -0.01);

    std::thread::sleep(Duration::from_millis(20));
    let connected_ms = super::signing::now_unix_ms();
    {
        let mut state = server.state.lock().unwrap();
        state.rest_executions = vec![funding("funding-2", "-0.02"), funding("funding-1", "0.01")];
        state.fail_next_executions = true;
    }
    server.drop_trade_ws();

    assert_eq!(wait_funding(&mut venue).quote, 0.02);
    let start_ms = server.state.lock().unwrap().executions_start_ms.unwrap();
    assert!(
        start_ms + 5_000 <= connected_ms,
        "{start_ms} {connected_ms}"
    );
}

#[test]
fn liquidation_is_fatal_and_funding_is_counted_once() {
    let server = FakeBybitServer::start(FakeBybitState::linear());
    let (mut venue, _) = spawn_live_venue_with(server.config(), fast_limits()).unwrap();

    // Bybit repeats an execution; one without an amount is not counted.
    server.push_private(json!({
        "topic": "execution.linear",
        "data": [funding("funding-0", ""), funding("funding-1", "0.01"), funding("funding-1", "0.01")]
    }));
    assert_eq!(
        wait_funding(&mut venue),
        FundingPayment {
            instrument: InstrumentId::from("BYBIT.BTCUSDTP"),
            quote: -0.01,
            timestamp: 1_795_000_000_300_000_000,
        }
    );
    assert!(venue.poll().is_empty());

    // BustTrade / liquidation is fatal, but funding beside it is counted.
    server.push_private(json!({
        "topic": "execution.linear",
        "data": [funding("funding-2", "0.03"), {
            "category": "linear",
            "symbol": "BTCUSDT",
            "execId": "liq-1",
            "orderId": "liq-oid",
            "orderLinkId": "",
            "side": "Sell",
            "execPrice": "70000.0",
            "execQty": "0.001",
            "execFee": "0.05",
            "feeCurrency": "USDT",
            "isMaker": false,
            "execType": "BustTrade",
            "execTime": "1795000000400"
        }]
    }));
    let deadline = Instant::now() + Duration::from_secs(3);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        venue.check_health().is_err(),
        "BustTrade liquidation must be fatal"
    );
    let payments = venue.poll_funding();
    assert_eq!(
        payments
            .iter()
            .map(|payment| payment.quote)
            .collect::<Vec<_>>(),
        [-0.03]
    );
}

#[test]
fn ambiguous_trade_ws_error_triggers_recovery_and_live_rejected_order_is_fatal() {
    use super::MarketDefinition;
    use super::orders::{BybitOrders, TradeReplyOutcome};
    use super::units::OrderUnits;

    let def = MarketDefinition {
        schema_version: 2,
        instrument: "BYBIT.BTCUSDTP".to_owned(),
        category: Category::Linear,
        symbol: "BTCUSDT".to_owned(),
        base: "BTC".to_owned(),
        quote: "USDT".to_owned(),
        tick_size: "0.10".to_owned(),
        qty_step: "0.001".to_owned(),
        min_order_qty: Some("0.001".to_owned()),
        min_notional: Some("5".to_owned()),
    };
    let units = OrderUnits::from_definition(&def).unwrap();
    let mut orders = BybitOrders::new(InstrumentId::from("BYBIT.BTCUSDTP"), units, 1_000_000_000);

    // 1. Trade WS 10016 on single submit -> Reconnect (order stays open for recovery).
    assert!(
        orders
            .queue_submit(
                submit_req(
                    "BYBIT.BTCUSDTP",
                    "amb1",
                    Side::Buy,
                    80_000.0,
                    0.001,
                    TimeInForce::Gtc,
                    true
                ),
                10,
            )
            .is_empty()
    );
    let frame = orders.next_outbound_frame(1_795_000_000_000).unwrap();
    let sent: Value = serde_json::from_str(&frame.text).unwrap();
    let req_id = sent["reqId"].as_str().unwrap().to_owned();
    let outcome = orders
        .on_trade_message(
            &json!({"reqId": req_id, "op": "order.create", "retCode": 10016, "retMsg": "Service restarting"}),
            20,
        )
        .unwrap();
    assert!(matches!(outcome, TradeReplyOutcome::Reconnect(_)));
    assert_eq!(orders.open_order_link_ids().len(), 1);
    assert_eq!(orders.open_order_link_ids()[0].0.as_str(), "amb1");

    // 2. Batch submit with missing retExtInfo entry -> Reconnect (orders stay open).
    assert!(
        orders
            .queue_submit(
                submit_req(
                    "BYBIT.BTCUSDTP",
                    "amb2",
                    Side::Buy,
                    80_000.0,
                    0.001,
                    TimeInForce::Gtc,
                    true
                ),
                21,
            )
            .is_empty()
    );
    assert!(
        orders
            .queue_submit(
                submit_req(
                    "BYBIT.BTCUSDTP",
                    "amb3",
                    Side::Sell,
                    80_100.0,
                    0.001,
                    TimeInForce::Gtc,
                    true
                ),
                22,
            )
            .is_empty()
    );
    let frame2 = orders.next_outbound_frame(1_795_000_000_001).unwrap();
    let sent2: Value = serde_json::from_str(&frame2.text).unwrap();
    let req_id2 = sent2["reqId"].as_str().unwrap().to_owned();
    let outcome2 = orders
        .on_trade_message(
            &json!({
                "reqId": req_id2,
                "op": "order.create-batch",
                "retCode": 0,
                "retMsg": "OK",
                "data": { "list": [{ "orderId": "oid-amb2" }] },
                "retExtInfo": { "list": [{ "code": 0, "msg": "OK" }] }
            }),
            25,
        )
        .unwrap();
    assert!(matches!(outcome2, TradeReplyOutcome::Reconnect(_)));
    assert_eq!(orders.open_order_link_ids().len(), 3);

    // 3. Definite Trade WS reject followed by a live Private WS New -> fatal error.
    assert!(
        orders
            .queue_submit(
                submit_req(
                    "BYBIT.BTCUSDTP",
                    "rej1",
                    Side::Buy,
                    80_000.0,
                    0.001,
                    TimeInForce::Gtc,
                    true
                ),
                30,
            )
            .is_empty()
    );
    let frame3 = orders.next_outbound_frame(1_795_000_000_002).unwrap();
    let sent3: Value = serde_json::from_str(&frame3.text).unwrap();
    let req_id3 = sent3["reqId"].as_str().unwrap().to_owned();
    let link_id3 = sent3["args"][0]["orderLinkId"].as_str().unwrap().to_owned();
    let outcome3 = orders
        .on_trade_message(
            &json!({
                "reqId": req_id3,
                "op": "order.create",
                "retCode": 110017,
                "retMsg": "bad qty",
                "header": { "Timenow": "1795000000450" }
            }),
            35,
        )
        .unwrap();
    match outcome3 {
        TradeReplyOutcome::Events(evs) => {
            assert_eq!(evs.len(), 1);
            assert_eq!(evs[0].venue_ts, Some(1_795_000_000_450_000_000));
        }
        TradeReplyOutcome::Reconnect(reason) => panic!("unexpected reconnect: {reason}"),
    }
    let mut events = Vec::new();
    let err = orders
        .apply_order_update(
            &json!({
                "category": "linear",
                "symbol": "BTCUSDT",
                "orderId": "oid-ghost",
                "orderLinkId": link_id3,
                "orderStatus": "Filled",
                "cumExecQty": "0.001",
                "updatedTime": "1795000000500"
            }),
            40,
            &mut events,
        )
        .unwrap_err();
    assert!(
        err.message().contains("locally rejected order"),
        "{}",
        err.message()
    );

    // 4. Non-USDT/USDC spot pair (ETHBTC) starts up without querying invalid linear settleCoin=BTC.
    let mut ethbtc = FakeBybitState::spot();
    ethbtc.symbol = "ETHBTC".to_owned();
    ethbtc.base = "ETH".to_owned();
    ethbtc.quote = "BTC".to_owned();
    ethbtc.tick_size = "0.00001".to_owned();
    let ethbtc_server = FakeBybitServer::start(ethbtc);
    let (venue, _) = spawn_live_venue_with(ethbtc_server.config(), fast_limits())
        .expect("non-USDT/USDC spot pair must start up cleanly");
    drop(venue);
}

#[test]
fn cancel_all_waits_for_partial_execution_despite_late_retry_error() {
    use super::orders::TradeReplyOutcome;

    // The terminal report can itself be the first acknowledgment, or it
    // can arrive after New caused a targeted retry to go out.
    for new_first in [false, true] {
        let mut orders = linear_orders();
        let instrument = "BYBIT.BTCUSDTP";
        let request = submit_req(
            instrument,
            "a",
            Side::Buy,
            80_000.0,
            0.010,
            TimeInForce::Gtc,
            true,
        );
        assert!(orders.queue_submit(request, 10).is_empty());
        orders.next_outbound_frame(1_795_000_000_000).unwrap();
        let (_, link, _) = orders.open_order_link_ids().pop().unwrap();
        orders.prepare_cancel_all(&[cancel_req(instrument, "a", Side::Buy)], 11);
        orders.confirm_cancel_all();

        let mut events = Vec::new();
        let update = |status: &str, filled: &str| {
            json!({
                "symbol": "BTCUSDT", "orderLinkId": link, "orderId": "oid",
                "orderStatus": status, "cumExecQty": filled
            })
        };
        let retry = if new_first {
            orders
                .apply_order_update(&update("New", "0"), 12, &mut events)
                .unwrap();
            Some(orders.next_outbound_frame(1_795_000_000_001).unwrap())
        } else {
            None
        };
        orders
            .apply_order_update(&update("Cancelled", "0.003"), 13, &mut events)
            .unwrap();
        assert!(orders.next_outbound_frame(1_795_000_000_002).is_none());
        if let Some(retry) = retry {
            let frame: Value = serde_json::from_str(&retry.text).unwrap();
            let reply = json!({
                "reqId": frame["reqId"], "op": "order.cancel",
                "retCode": 10006, "retMsg": "rate limit"
            });
            assert!(matches!(orders.on_trade_message(&reply, 14).unwrap(),
                TradeReplyOutcome::Events(rejected) if rejected.is_empty()));
        }
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
        let execution = json!({
            "symbol": "BTCUSDT", "orderLinkId": link, "orderId": "oid", "execId": "one",
            "execQty": "0.003", "execPrice": "80000.0", "side": "Buy"
        });
        orders.apply_execution(&execution, 15, &mut events).unwrap();
        assert_eq!(events.len(), 3);
        assert!(matches!(
            events[1].event,
            OrderEvent::Filled {
                left_book: false,
                ..
            }
        ));
        assert!(matches!(events[2].event, OrderEvent::CancelAccepted { .. }));
        assert!(!orders.has_open_orders());
    }
}

#[test]
fn cancel_all_full_execution_as_first_ack_drops_queued_retry() {
    let mut orders = linear_orders();
    let instrument = "BYBIT.BTCUSDTP";
    let request = submit_req(
        instrument,
        "a",
        Side::Buy,
        80_000.0,
        0.010,
        TimeInForce::Gtc,
        true,
    );
    assert!(orders.queue_submit(request, 10).is_empty());
    orders.next_outbound_frame(1_795_000_000_000).unwrap();
    let (_, link, _) = orders.open_order_link_ids().pop().unwrap();
    orders.prepare_cancel_all(&[cancel_req(instrument, "a", Side::Buy)], 11);
    orders.confirm_cancel_all();

    let mut events = Vec::new();
    let execution = json!({
        "symbol": "BTCUSDT", "orderLinkId": link, "orderId": "oid", "execId": "one",
        "execQty": "0.010", "execPrice": "80000.0", "side": "Buy"
    });

    orders.apply_execution(&execution, 15, &mut events).unwrap();
    assert!(!orders.has_open_orders());
    assert!(orders.next_outbound_frame(1_795_000_000_002).is_none());
}

#[test]
fn generated_native_recovery_history() {
    use crate::recovery::{generated, native::Recovery};
    for schedule in generated::schedules() {
        let mut orders = linear_orders();
        let request = submit_req(
            "BYBIT.BTCUSDTP",
            "test",
            Side::Buy,
            80000.,
            0.003,
            TimeInForce::Gtc,
            true,
        );
        assert!(orders.queue_submit(request, 10).is_empty());
        orders.next_outbound_frame(1_795_000_000_000).unwrap();
        let (_, link, _) = orders.open_order_link_ids().pop().unwrap();
        let mut recovery = Recovery::new(
            "Bybit",
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            false,
        )
        .unwrap();

        schedule.replay("test", 0.001, false, |page| {
            if page.reconnect {
                recovery.interrupt(page);
                assert!(!recovery.live_orders_ready(&orders.ledger).unwrap());
            }
            let mut events = vec![];
            for _ in page.cancellations() {
                let row = json!({
                    "symbol": "BTCUSDT", "orderLinkId": link, "orderId": "oid",
                    "orderStatus": "Cancelled", "cumExecQty": "0.002"
                });
                orders.apply_order_update(&row, 1, &mut events).unwrap();
            }
            for id in page.trades() {
                let fill = json!({
                    "symbol": "BTCUSDT", "orderLinkId": link, "orderId": "oid",
                    "execId": id.to_string(), "execQty": "0.001", "execPrice": "80000",
                    "side": "Buy"
                });
                orders.apply_execution(&fill, 1, &mut events).unwrap();
            }
            let ready = recovery.live_orders_ready(&orders.ledger).unwrap();
            (events.into_iter().map(|e| e.event).collect(), ready)
        });
        let projected = crate::recovery::driver::units(orders.expected_position(), 0.001).unwrap();
        assert!(
            recovery
                .position(Default::default(), Ok(2), projected, false, |n| n
                    .to_string())
                .unwrap()
        );
        recovery.drained().unwrap();
    }
}

#[test]
fn terminal_total_bounds_execution_before_position_or_publication() {
    let mut orders = linear_orders();
    let request = submit_req(
        "BYBIT.BTCUSDTP",
        "test",
        Side::Buy,
        80000.,
        0.003,
        TimeInForce::Gtc,
        true,
    );
    assert!(orders.queue_submit(request, 10).is_empty());
    orders.next_outbound_frame(1_795_000_000_000).unwrap();
    let (_, link, _) = orders.open_order_link_ids().pop().unwrap();
    let mut events = vec![];
    let mut row = json!({"symbol":"BTCUSDT","orderLinkId":link,"orderStatus":"Cancelled"});
    assert!(orders.apply_order_update(&row, 1, &mut events).is_err());
    assert!(events.is_empty());
    row["cumExecQty"] = json!("0.002");
    orders.apply_order_update(&row, 2, &mut events).unwrap();
    events.clear();
    row["cumExecQty"] = json!("0");
    assert!(orders.apply_order_update(&row, 3, &mut events).is_err());
    let mut fill = json!({"symbol":"BTCUSDT","orderLinkId":link,"execId":"f","execQty":"0.003","execPrice":"80000","side":"Buy"});
    assert!(orders.apply_execution(&fill, 4, &mut events).is_err());
    assert!(events.is_empty());
    assert_eq!(orders.expected_position(), 0.);
    assert!(!orders.ledger.settled());
    fill["execQty"] = json!("0.002");
    orders.apply_execution(&fill, 5, &mut events).unwrap();
    assert_eq!(orders.expected_position(), 0.002);
    assert!(orders.ledger.settled());
}

#[test]
fn late_reports_check_the_closed_total_and_exchange_time() {
    let mut orders = linear_orders();
    let request = submit_req(
        "BYBIT.BTCUSDTP",
        "late",
        Side::Buy,
        80000.,
        0.003,
        TimeInForce::Gtc,
        true,
    );
    assert!(orders.queue_submit(request, 10).is_empty());
    orders.next_outbound_frame(1_795_000_000_000).unwrap();
    let (_, link, _) = orders.open_order_link_ids().pop().unwrap();
    let update = |status: &str, qty: &str, time: &str| {
        json!({"symbol":"BTCUSDT","orderLinkId":link,
        "orderId":"oid","orderStatus":status,"cumExecQty":qty,"updatedTime":time})
    };
    let mut events = vec![];
    orders
        .apply_order_update(&update("Cancelled", "0", "20"), 1, &mut events)
        .unwrap();
    events.clear();
    orders
        .apply_order_update(&update("New", "0", "10"), 2, &mut events)
        .unwrap();
    orders
        .apply_order_update(&update("Cancelled", "0", "30"), 3, &mut events)
        .unwrap();
    assert!(
        orders
            .apply_order_update(&update("Cancelled", "0.001", "30"), 4, &mut events)
            .is_err()
    );
    assert!(
        orders
            .apply_order_update(&update("New", "0", "31"), 5, &mut events)
            .is_err()
    );
    assert!(events.is_empty());
}
