//! A fake Arcus for the order-entry tests: one account whose orders, fills
//! and position change only through the requests it is sent and the test's
//! own instructions, never through what the worker reports. It refuses what
//! the venue would. Reply and event shapes are those captured on testnet on
//! 2026-12-28, except fills, which are the documented shape.
use super::rules::tests::market;
use crate::recovery_conformance::Account;
use ed25519_dalek::{Signature, SigningKey, VerifyingKey};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

pub(super) const ADDRESS: &str = "0xabcdef0123456789abcdef0123456789abcdef01";
pub(super) const SEED: [u8; 32] = [7; 32];
/// Size steps per BTC.
const STEPS: f64 = 1e8;

pub(super) fn api_key() -> String {
    hex::encode(SigningKey::from_bytes(&SEED).verifying_key().as_bytes())
}

pub(super) fn now_us() -> u64 {
    crate::worker::now_timestamp_ns() / 1_000
}

/// What happens to the next placement or cancel.
#[derive(Clone, Debug)]
pub(super) enum Fault {
    /// Refused by the gateway with this status and error object.
    Refuse(u16, Value),
    /// Refused by the matching engine for this reason, after an ACK.
    Reject(&'static str),
    /// Taken, but the connection drops with neither reply nor report.
    LoseReply,
    /// The connection drops before the venue reads it.
    LoseRequest,
    /// Taken, but answered with a gateway error.
    Unknown,
    /// Taken and acknowledged, but never reported.
    Unreported,
    /// Fills this much on arrival. An IOC's rest is canceled.
    Fill(f64),
}

#[derive(Clone, Debug)]
pub(super) struct Order {
    pub(super) id: String,
    pub(super) client: String,
    pub(super) market: u32,
    pub(super) side: String,
    pub(super) price: String,
    pub(super) size: i64,
    pub(super) filled: i64,
    pub(super) tif: String,
    pub(super) status: &'static str,
    pub(super) reason: Option<&'static str>,
    pub(super) created: u64,
    pub(super) updated: u64,
}

fn text(steps: i64) -> String {
    let sign = if steps < 0 { "-" } else { "" };
    format!(
        "{sign}{}",
        crate::units::decimal_text(steps.unsigned_abs().into(), 8)
    )
}

impl Order {
    pub(super) fn row(&self) -> Value {
        let mut row = json!({
            "orderId": self.id, "clientId": self.client, "marketId": self.market,
            "marketDisplayName": "BTC-USD", "side": self.side, "type": "LIMIT",
            "status": self.status, "price": self.price, "originalSize": text(self.size),
            "filledSize": text(self.filled), "remainingSize": text(self.size - self.filled),
            "timeInForce": self.tif, "createdAt": self.created, "updatedAt": self.updated,
            "sequenceNumber": 1,
        });
        if let Some(reason) = self.reason {
            let field = if self.status == "REJECTED" {
                "rejectionReason"
            } else {
                "cancelReason"
            };
            row[field] = json!(reason);
        }
        row
    }
}

pub(super) enum Control {
    Send(String),
    Drop,
}

pub(super) struct Venue {
    pub(super) orders: Vec<Order>,
    pub(super) fills: Vec<Value>,
    pub(super) position: i64,
    pub(super) funding: Vec<Value>,
    pub(super) on_place: VecDeque<Fault>,
    pub(super) on_cancel: VecDeque<Fault>,
    /// Every order and cancel sent, as `place <TIF> <client ID>` or
    /// `cancel <order ID>`, and `REST cancel <order ID>`.
    pub(super) requests: Vec<String>,
    /// The switch's deadline, and every time it was set.
    pub(super) switch: Option<u64>,
    pub(super) switch_calls: Vec<Option<u64>>,
    pub(super) refuse_switch: bool,
    /// Reads of each listing that fail before one succeeds.
    pub(super) failing: BTreeMap<&'static str, usize>,
    /// Answer every read of the listing with 429 for this many ms, once.
    pub(super) throttle_read: Option<(&'static str, u64)>,
    pub(super) reads: Vec<(String, u64)>,
    /// Leave fills or history out of what REST returns.
    pub(super) hide_fills: bool,
    pub(super) hide_orders: bool,
    /// Answer every read of fills with a full page.
    pub(super) endless_fills: bool,
    /// Leave every order out of the open orders, as a lagging listing does.
    pub(super) hide_open: bool,
    /// Fill this much of an order just before its REST cancel arrives.
    pub(super) fill_before_rest_cancel: Option<f64>,
    pub(super) refuse_connections: usize,
    pub(super) connections: usize,
    pub(super) mute: bool,
    pub(super) key_status: &'static str,
    pub(super) key_expires_ms: u64,
    pub(super) key_index: u8,
    pub(super) clock_offset_ns: i64,
    pub(super) market: Value,
    pub(super) conformance: Option<Account>,
    pub(super) socket: Option<mpsc::UnboundedSender<Control>>,
    pub(super) timestamps: HashSet<u64>,
    pub(super) next: u64,
    /// Requests the venue would refuse, which fail the test.
    pub(super) violations: Vec<String>,
}

impl Default for Venue {
    fn default() -> Self {
        let info = market();
        Self {
            orders: vec![],
            fills: vec![],
            position: 0,
            funding: vec![],
            on_place: VecDeque::new(),
            on_cancel: VecDeque::new(),
            requests: vec![],
            switch: None,
            switch_calls: vec![],
            refuse_switch: false,
            failing: BTreeMap::new(),
            throttle_read: None,
            reads: vec![],
            hide_fills: false,
            hide_orders: false,
            endless_fills: false,
            hide_open: false,
            fill_before_rest_cancel: None,
            refuse_connections: 0,
            connections: 0,
            mute: false,
            key_status: "ACTIVE",
            key_expires_ms: now_us() / 1_000 + 86_400_000,
            key_index: 0,
            clock_offset_ns: 0,
            market: json!({
                "marketDisplayName": info.market_display_name, "marketId": info.market_id,
                "status": info.status, "type": info.kind, "category": info.category,
                "baseAsset": info.base_asset, "quoteAsset": info.quote_asset,
                "tickSize": info.tick_size, "stepSize": info.step_size,
                "tickTiers": info.tick_tiers, "minOrderNotional": info.min_order_notional,
                "minOrderSize": info.min_order_size, "maxOrderSize": info.max_order_size,
            }),
            conformance: None,
            socket: None,
            timestamps: HashSet::new(),
            next: 0,
            violations: vec![],
        }
    }
}

impl Venue {
    fn push(&self, channel: &str, contents: Value) {
        let message = json!({
            "type": "channel_data", "channel": channel, "id": ADDRESS, "accountIndex": 0,
            "contents": contents,
        });
        self.raw(message.to_string());
    }

    pub(super) fn raw(&self, message: String) {
        if let Some(socket) = &self.socket {
            let _ = socket.send(Control::Send(message));
        }
    }

    pub(super) fn drop_connection(&mut self) {
        if let Some(socket) = self.socket.take() {
            let _ = socket.send(Control::Drop);
        }
    }

    pub(super) fn report(&self, index: usize) {
        self.push("orders", self.orders[index].row());
    }

    pub(super) fn report_fill(&self, index: usize) {
        self.push(
            "userFills",
            json!({"isSnapshot": false, "fills": [self.fills[index]]}),
        );
    }

    pub(super) fn pay_funding(&mut self, payment: &str, time: u64) {
        let row = json!({
            "marketId": 1, "marketDisplayName": "BTC-USD", "fundingRate": "0.00001234",
            "size": "0.5", "payment": payment, "time": time,
        });
        self.push("funding", row.clone());
        self.funding.insert(0, row);
    }

    pub(super) fn open_order(&mut self, client: &str, market: u32) -> usize {
        self.next += 1;
        let now = now_us();
        self.orders.push(Order {
            id: format!("{:016x}", 0xa000 + self.next),
            client: client.into(),
            market,
            side: "BUY".into(),
            price: "50000".into(),
            size: 200_000,
            filled: 0,
            tif: "ALO".into(),
            status: "OPEN",
            reason: None,
            created: now,
            updated: now,
        });
        self.orders.len() - 1
    }

    /// Trade `size` BTC of an order. Reports nothing by itself.
    pub(super) fn fill(&mut self, index: usize, size: f64, role: &str) -> usize {
        let steps = (size * STEPS).round() as i64;
        self.next += 1;
        let now = now_us();
        let order = &mut self.orders[index];
        order.filled += steps;
        order.updated = now;
        assert!(order.filled <= order.size);
        if order.filled == order.size {
            order.status = "FILLED";
        }
        self.position += if order.side == "BUY" { steps } else { -steps };
        self.fills.push(json!({
            "tradeId": (18_000_000 + self.next).to_string(), "orderId": order.id,
            "clientId": order.client, "marketId": order.market, "marketDisplayName": "BTC-USD",
            "side": order.side, "originalSize": text(order.size), "size": text(steps),
            "price": order.price, "fee": "0.015", "closedPnl": "0", "role": role,
            "remainingSize": text(order.size - order.filled), "positionEffect": "OPEN_LONG",
            "createdAt": now, "sequenceNumber": 5001,
        }));
        self.fills.len() - 1
    }

    pub(super) fn end(&mut self, index: usize, status: &'static str, reason: Option<&'static str>) {
        let order = &mut self.orders[index];
        order.status = status;
        order.reason = reason;
        order.updated = now_us();
    }

    pub(super) fn open(&self) -> Vec<&Order> {
        self.orders
            .iter()
            .filter(|order| order.status == "OPEN")
            .collect()
    }

    fn violation(&mut self, what: String) {
        eprintln!("fake Arcus: {what}");
        self.violations.push(what);
    }

    /// Check a signature over `message`, and that its timestamp is new.
    fn check_signature(&mut self, message: &str, key: &str, timestamp: &str, signature: &str) {
        let bytes: [u8; 32] = hex::decode(key).unwrap().try_into().unwrap();
        let signature: [u8; 64] = hex::decode(signature).unwrap().try_into().unwrap();
        let valid = VerifyingKey::from_bytes(&bytes)
            .unwrap()
            .verify_strict(message.as_bytes(), &Signature::from_bytes(&signature))
            .is_ok();
        let time: u64 = timestamp.parse().unwrap();
        let skew = time.abs_diff(crate::worker::now_timestamp_ns());
        if key != api_key() || !valid || skew > 30_000_000_000 {
            self.violation(format!("bad signature or timestamp for {message}"));
        }
        if !self.timestamps.insert(time) {
            self.violation(format!("timestamp {timestamp} used twice"));
        }
    }

    fn post(&mut self, frame: &Value, session: &str) {
        let request = &frame["request"];
        let kind = request["type"].as_str().unwrap().to_owned();
        let payload = request["payload"].clone();
        let id = frame["id"].as_u64().unwrap();
        let timestamp = request["timestamp"].as_str().unwrap();
        if payload["address"] != ADDRESS || payload["accountIndex"] != 0 {
            self.violation(format!("wrong account in {payload}"));
        }
        let message = match kind.as_str() {
            "placeOrder" => placement(&payload, timestamp, session),
            "cancelOrder" => cancel(&payload, timestamp, Some(session)),
            _ => return self.violation(format!("unexpected request {kind}")),
        };
        let key = request["apiKey"].as_str().unwrap();
        self.check_signature(
            &message,
            key,
            timestamp,
            request["signature"].as_str().unwrap(),
        );
        if kind == "placeOrder" {
            self.place(id, &payload);
        } else {
            self.cancel(id, payload["orderId"].as_str().unwrap());
        }
    }

    fn reply(&self, method: &str, id: u64, status: u16, field: &str, value: Value) {
        let pool = if method == "placeOrder" {
            "order"
        } else {
            "cancel"
        };
        let mut reply = json!({
            "method": method, "id": id, "status": status,
            "rateLimit": {"pool": pool, "remaining": 19_970},
        });
        reply[field] = value;
        self.raw(reply.to_string());
    }

    fn place(&mut self, id: u64, payload: &Value) {
        let get = |field: &str| payload[field].as_str().unwrap().to_owned();
        let (tif, client) = (get("timeInForce"), get("clientId"));
        self.requests.push(format!("place {tif} {client}"));
        if get("goodTilTime").parse::<u64>().unwrap() < now_us() + 31 * 86_400_000_000 {
            self.violation("goodTilTime is under a month away".into());
        }
        let fault = self.on_place.pop_front();
        match &fault {
            Some(Fault::Refuse(status, error)) => {
                return self.reply("placeOrder", id, *status, "error", error.clone());
            }
            Some(Fault::LoseRequest) => return self.drop_connection(),
            _ => {}
        }
        if self.orders.iter().any(|order| order.client == client) {
            self.violation(format!("client ID {client} used twice"));
        }
        let index = self.open_order(&client, 1);
        let order = &mut self.orders[index];
        order.side = get("orderSide");
        order.price = get("price");
        order.size = (get("quantity").parse::<f64>().unwrap() * STEPS).round() as i64;
        order.tif = tif;
        let (venue, ioc) = (order.id.clone(), order.tif == "IOC");

        if let Some(account) = &mut self.conformance {
            // Fill the previous order as this one arrives, both unreported.
            let previous = account.place(venue, client).map(|(id, _)| id.clone());
            if let Some(previous) = previous {
                let index = self
                    .orders
                    .iter()
                    .position(|order| order.id == previous)
                    .unwrap();
                let left = self.orders[index].size - self.orders[index].filled;
                self.fill(index, left as f64 / STEPS, "MAKER");
            }
            return self.reply("placeOrder", id, 500, "error", gateway_error("Internal"));
        }
        let ack = json!({
            "type": "LIMIT", "status": "ACK", "orderId": venue, "clientId": client, "marketId": 1,
        });
        let mut fill = None;
        match fault {
            Some(Fault::LoseReply) => return self.drop_connection(),
            Some(Fault::Unknown) => {
                return self.reply("placeOrder", id, 502, "error", gateway_error("Internal"));
            }
            Some(Fault::Unreported) => return self.reply("placeOrder", id, 202, "result", ack),
            Some(Fault::Reject(reason)) => self.end(index, "REJECTED", Some(reason)),
            Some(Fault::Fill(size)) => fill = Some(self.fill(index, size, "TAKER")),
            _ => {}
        }
        if ioc && self.orders[index].status == "OPEN" {
            self.end(index, "CANCELED", Some("IOC_UNFILLED"));
        }
        self.reply("placeOrder", id, 202, "result", ack);
        self.report(index);
        if let Some(fill) = fill {
            self.report_fill(fill);
        }
    }

    /// Apply a cancel. Returns the order's index if one was open.
    fn take_off(&mut self, venue: &str) -> Option<usize> {
        let index = self
            .orders
            .iter()
            .position(|order| order.id == venue && order.status == "OPEN")?;
        self.end(index, "CANCELED", None);
        Some(index)
    }

    fn cancel(&mut self, id: u64, venue: &str) {
        self.requests.push(format!("cancel {venue}"));
        if let Some(account) = &mut self.conformance {
            let lost = account.cancel(venue, false);
            if !account.open {
                self.take_off(venue);
            }
            if lost {
                return self.drop_connection();
            }
        }
        let fault = self.on_cancel.pop_front();
        match &fault {
            Some(Fault::Refuse(status, error)) => {
                return self.reply("cancelOrder", id, *status, "error", error.clone());
            }
            Some(Fault::LoseRequest) => return self.drop_connection(),
            _ => {}
        }
        let index = self.take_off(venue);
        match fault {
            Some(Fault::LoseReply) => return self.drop_connection(),
            Some(Fault::Unknown) => {
                return self.reply("cancelOrder", id, 502, "error", gateway_error("Internal"));
            }
            _ => {}
        }
        self.reply(
            "cancelOrder",
            id,
            202,
            "result",
            json!({"status": "CANCEL_ACKNOWLEDGED"}),
        );
        match index {
            _ if matches!(fault, Some(Fault::Unreported)) => {}
            Some(index) => self.report(index),
            None => self.push(
                "orders",
                json!({
                    "orderId": venue, "marketId": 0, "marketDisplayName": "MARKET-0",
                    "side": "BUY", "type": "LIMIT", "status": "REJECTED", "price": "0",
                    "originalSize": "0", "filledSize": "0", "remainingSize": "0",
                    "timeInForce": "GTC", "rejectionReason": "ORDER_NOT_FOUND",
                    "createdAt": now_us(), "updatedAt": now_us(), "sequenceNumber": 41,
                }),
            ),
        }
    }

    fn http(&mut self, request: &Http) -> Option<(u16, Value)> {
        let path = request.path.as_str();
        let query = |name: &str| request.query.get(name).map(String::as_str);
        let number = |name: &str| query(name).and_then(|text| text.parse::<u64>().ok());
        self.reads
            .push((path.to_owned(), number("from").unwrap_or(0)));
        if let Some((listing, wait)) = self.throttle_read
            && path.ends_with(listing)
        {
            self.throttle_read = None;
            let error = json!({
                "error": "rate limited", "reason": "ip", "retryAfterMs": wait, "clientId": "",
            });
            return Some((429, error));
        }
        if let Some((_, left)) = self
            .failing
            .iter_mut()
            .find(|(name, _)| path.ends_with(**name))
            && *left > 0
        {
            *left -= 1;
            return None;
        }
        // Newest first, inclusive bounds, at most 1,000 rows.
        let page = |mut rows: Vec<Value>, time: &str| {
            rows.sort_by_key(|row| std::cmp::Reverse(row[time].as_u64()));
            rows.retain(|row| {
                let at = row[time].as_u64().unwrap();
                at >= number("from").unwrap_or(0) && at <= number("to").unwrap_or(u64::MAX)
            });
            rows.truncate(number("limit").unwrap_or(1_000).min(1_000) as usize);
            rows
        };
        let body = match path {
            "/v1/time" => {
                let now = crate::worker::now_timestamp_ns() as i64 + self.clock_offset_ns;
                json!({"timeNs": now})
            }
            "/v1/markets" => json!({"markets": [self.market]}),
            "/v1/apiKeys" => json!({"apiKeys": [{
                "apiKey": api_key(), "address": ADDRESS, "accountIndex": self.key_index,
                "allSubaccounts": false, "status": self.key_status,
                "validUntil": self.key_expires_ms,
            }]}),
            "/v1/openOrders" => {
                let mut hidden = self.hide_open;
                if let Some(account) = &mut self.conformance {
                    if account.fail_read() {
                        return None;
                    }
                    hidden = account.snapshot().is_none();
                }
                let open = self
                    .open()
                    .iter()
                    .filter(|_| !hidden)
                    .map(|order| order.row())
                    .collect();
                json!({"orders": page(open, "createdAt")})
            }
            "/v1/orders" => {
                let mut rows: Vec<_> = self.orders.iter().map(Order::row).collect();
                if let Some(account) = &mut self.conformance
                    && (account.hide_history() || (account.open && account.hidden))
                {
                    rows.pop();
                }
                if self.hide_orders {
                    rows.clear();
                }
                json!({"orders": page(rows, "updatedAt")})
            }
            "/v1/fills" if self.endless_fills => {
                let to = number("to").unwrap_or_else(now_us);
                let row = |n| {
                    json!({
                        "tradeId": format!("{to}-{n}"), "orderId": "1", "clientId": "", "marketId": 1,
                        "side": "BUY", "size": "1", "price": "1", "fee": "0", "role": "MAKER",
                        "createdAt": to - n,
                    })
                };
                json!({"fills": (0..1_000).map(row).collect::<Vec<_>>()})
            }
            "/v1/fills" => {
                let rows = if self.hide_fills {
                    vec![]
                } else {
                    self.fills.clone()
                };
                json!({"fills": page(rows, "createdAt")})
            }
            "/v1/positions" => {
                let mut positions = json!({});
                if self.position != 0 {
                    positions["1"] = json!({"marketId": 1, "size": text(self.position)});
                }
                json!({"positions": positions})
            }
            "/v1/account" => json!({"equity": "101.5", "netQuoteBalance": "1.5"}),
            "/v1/cancelOrder" => {
                let body: Value = serde_json::from_str(&request.body).unwrap();
                let message = cancel(&body, &request.headers["x-timestamp"], None);
                self.check_headers(&message, request);
                let venue = body["orderId"].as_str().unwrap().to_owned();
                self.requests.push(format!("REST cancel {venue}"));
                if let Some(account) = &mut self.conformance
                    && account.open
                {
                    account.cancel(&venue, false);
                }
                if let Some(size) = self.fill_before_rest_cancel
                    && let Some(index) = self
                        .orders
                        .iter()
                        .position(|order| order.id == venue && order.status == "OPEN")
                {
                    self.fill(index, size, "MAKER");
                }
                self.take_off(&venue);
                json!({"orderId": venue, "status": "CANCELED"})
            }
            "/v1/scheduleCancel" => {
                let time = &request.headers["x-timestamp"];
                let body: Value = serde_json::from_str(&request.body).unwrap();
                // `serde_json` sorts a `Value`'s keys, as the venue does.
                self.check_headers(&format!("{time}scheduleCancel{body}"), request);
                if self.refuse_switch {
                    return Some((503, json!({"error": "try later"})));
                }
                let at = body["time"].as_u64();
                if at.is_some_and(|at| {
                    !(5_000_000..=300_000_000).contains(&(at.saturating_sub(now_us())))
                }) {
                    self.violation(format!("switch time {at:?} is out of range"));
                }
                self.switch = at;
                self.switch_calls.push(at);
                json!({"status": if at.is_some() { "scheduled" } else { "disarmed" }})
            }
            _ => {
                self.violation(format!("unexpected request {path}"));
                return Some((404, json!({"error": "not found"})));
            }
        };
        Some((200, body))
    }

    fn check_headers(&mut self, message: &str, request: &Http) {
        let header = |name: &str| request.headers[name].as_str();
        self.check_signature(
            message,
            header("x-api-key"),
            header("x-timestamp"),
            header("x-signature"),
        );
    }
}

pub(super) fn gateway_error(kind: &str) -> Value {
    json!({"type": "APIError", "message": "gateway", "errorSource": "Order", "errorType": kind})
}

/// Rebuild the signed message from the request, as the venue does.
fn placement(payload: &Value, timestamp: &str, session: &str) -> String {
    let get = |field: &str| payload[field].as_str().unwrap();
    let units = |field: &str, step: f64| (get(field).parse::<f64>().unwrap() / step).round() as u64;
    json!({
        "ad": payload["address"], "ai": payload["accountIndex"], "c": payload["clientId"],
        "ct": timestamp.parse::<u64>().unwrap(),
        "g": get("goodTilTime").parse::<u64>().unwrap() * 1_000,
        "m": payload["marketId"], "op": 1, "p": units("price", 0.1),
        "q": units("quantity", 1e-8), "r": 0, "s": u8::from(get("orderSide") == "SELL"),
        "sid": session, "v": 1,
        "t": match get("timeInForce") { "GTT" => 0, "IOC" => 2, "ALO" => 3, other => panic!("{other}") },
    })
    .to_string()
}

fn cancel(payload: &Value, timestamp: &str, session: Option<&str>) -> String {
    let mut message = json!({
        "ad": payload["address"], "ai": payload["accountIndex"], "m": payload["marketId"],
        "ct": timestamp.parse::<u64>().unwrap(), "id": payload["orderId"], "op": 2, "v": 1,
    });
    if let Some(session) = session {
        message["sid"] = json!(session);
    }
    message.to_string()
}

struct Http {
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: String,
}

pub(super) struct Server {
    pub(super) address: String,
    venue: Arc<Mutex<Venue>>,
    _stop: tokio::sync::oneshot::Sender<()>,
}

impl Server {
    pub(super) fn start(venue: Venue) -> Self {
        let venue = Arc::new(Mutex::new(venue));
        let state = Arc::clone(&venue);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (bound, address) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                bound
                    .send(listener.local_addr().unwrap().to_string())
                    .unwrap();
                tokio::spawn(async move {
                    while let Ok((stream, _)) = listener.accept().await {
                        tokio::spawn(serve(stream, Arc::clone(&state)));
                    }
                });
                let _ = stopped.await;
            });
        });
        let address = address.recv().unwrap();
        Self {
            address,
            venue,
            _stop: stop,
        }
    }

    pub(super) fn venue(&self) -> MutexGuard<'_, Venue> {
        self.venue.lock().unwrap()
    }

    #[track_caller]
    pub(super) fn wait(&self, what: &str, done: impl Fn(&Venue) -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(8);
        while !done(&self.venue()) {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            std::thread::sleep(Duration::from_millis(3));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let venue = self.venue.lock().unwrap();
            assert!(venue.violations.is_empty(), "{:?}", venue.violations);
        }
    }
}

async fn serve(mut stream: TcpStream, venue: Arc<Mutex<Venue>>) {
    let mut head = vec![0; 16_384];
    let end = loop {
        let Ok(read @ 1..) = stream.peek(&mut head).await else {
            return;
        };
        if let Some(end) = head[..read]
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
        {
            break end + 4;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    let text = String::from_utf8_lossy(&head[..end]).into_owned();
    let mut lines = text.split("\r\n");
    let target = lines.next().unwrap().split(' ').nth(1).unwrap().to_owned();
    let headers: BTreeMap<_, _> = lines
        .filter_map(|line| line.split_once(": "))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
        .collect();
    if headers.contains_key("upgrade") {
        assert!(target.ends_with("/ws?session=1"), "{target}");
        return socket(stream, venue).await;
    }
    stream.read_exact(&mut head[..end]).await.unwrap();
    let length = headers
        .get("content-length")
        .map_or(0, |text| text.parse().unwrap());
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.unwrap();
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let request = Http {
        path: path.to_owned(),
        query: query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
        headers,
        body: String::from_utf8(body).unwrap(),
    };
    // A failed read closes the connection without an answer.
    let Some((status, body)) = venue.lock().unwrap().http(&request) else {
        return;
    };
    let body = body.to_string();
    let reply = format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(reply.as_bytes()).await;
}

async fn socket(stream: TcpStream, venue: Arc<Mutex<Venue>>) {
    {
        let mut venue = venue.lock().unwrap();
        venue.connections += 1;
        if venue.refuse_connections > 0 {
            venue.refuse_connections -= 1;
            return;
        }
    }
    let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut controls) = mpsc::unbounded_channel();
    let session = {
        let mut venue = venue.lock().unwrap();
        venue.socket = Some(tx);
        format!("session-{}", venue.connections)
    };
    let hello = json!({
        "type": "connected", "connection_id": "1", "session_id": session, "session_mode": true,
    });
    socket
        .send(Message::Text(hello.to_string().into()))
        .await
        .unwrap();
    let mut last_id = 0;
    loop {
        let frame = tokio::select! {
            biased;
            control = controls.recv() => match control {
                Some(Control::Send(text)) => {
                    let _ = socket.send(Message::Text(text.into())).await;
                    continue;
                }
                Some(Control::Drop) | None => return,
            },
            frame = socket.next() => frame,
        };
        if venue.lock().unwrap().mute {
            // Alive as a TCP connection, but answering nothing.
            std::future::pending::<()>().await;
        }
        let Some(Ok(frame)) = frame else { return };
        let Message::Text(text) = frame else { continue };
        let frame: Value = serde_json::from_str(&text).unwrap();
        let mut venue = venue.lock().unwrap();
        if frame["type"] == "subscribe" {
            let channel = frame["channel"].as_str().unwrap();
            let contents = match channel {
                "orders" => json!({"isSnapshot": true, "openOrders": [], "recentClosedOrders": []}),
                "userFills" => json!({
                    "isSnapshot": true,
                    "fills": venue.fills.last().into_iter().collect::<Vec<_>>(),
                }),
                "funding" => json!({"isSnapshot": true, "fundingPayments": venue.funding}),
                other => panic!("{other}"),
            };
            assert_eq!(
                (&frame["id"], &frame["accountIndex"]),
                (&json!(ADDRESS), &json!(0))
            );
            venue.raw(
                json!({
                    "type": "subscribed", "channel": channel, "id": ADDRESS, "accountIndex": 0,
                    "contents": contents,
                })
                .to_string(),
            );
        } else {
            let id = frame["id"].as_u64().unwrap();
            if id <= last_id {
                venue.violation(format!("request ID {id} after {last_id}"));
            }
            last_id = id;
            venue.post(&frame, &session);
        }
    }
}
