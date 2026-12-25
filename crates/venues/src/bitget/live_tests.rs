//! The live Bitget session against a fake Bitget websocket and REST venue.

use super::live::rest::BitgetRest;
use super::live::{
    BitgetLiveConfig as Config, TIMING, Timing, fetch_bitget_account_uid, spawn_live_venue_with,
};
use super::order_tests::{INSTRUMENT, SYMBOL, T, answer, brief, definition, fill, order, push};
use super::orders::CodeKind;
use super::units::OrderUnits;
use super::{BitgetCredentials, BitgetNetwork, block_on};
use crate::live_session::RecoveryLimits;
use crate::worker::WorkerVenue;
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, OrderEvent, ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const FUTURES: &str = "USDT-FUTURES";
const CANCEL_ALL: &str = "trade/cancel-symbol-order";
const COUNTDOWN: &str = "trade/countdown-cancel-all";

/// What the fake venue holds, and what it was asked.
#[derive(Default)]
pub(crate) struct State {
    settings: Value,
    /// Every order, placed over the websocket or elsewhere.
    orders: Vec<Value>,
    fills: Vec<Value>,
    pub(crate) position: Value,
    page_size: usize,
    /// Answers `(route, status, code, data)` given instead of the next ones.
    scripted: Vec<(&'static str, u16, &'static str, Value)>,
    /// REST lists and `cancel-symbol-order` miss the orders.
    hidden: bool,
    /// Websocket requests `(connection, name)` left unanswered; 0 is any.
    mute: Vec<(usize, &'static str)>,
    calls: Vec<(String, Value)>,
    /// Websocket requests by connection, named by their topic or op.
    frames: Vec<(usize, String, Value)>,
    conns: Vec<UnboundedSender<Message>>,
}

impl State {
    fn rest_elsewhere(&mut self, category: &str, symbol: &str, count: usize) {
        self.orders.extend((0..count).map(|n| {
            json!({"category": category, "symbol": symbol, "orderId": format!("o{n}"),
                   "clientOid": "", "orderStatus": "live"})
        }));
    }

    fn called(&self, route: &str) -> usize {
        self.calls.iter().filter(|(to, _)| to == route).count()
    }

    fn sent(&self, conn: usize, name: &str) -> usize {
        let frames = self.frames.iter();
        frames.filter(|f| f.0 == conn && f.1 == name).count()
    }

    /// Cancel the live orders whose `key` is in `ids`; a line for each.
    fn cancel(&mut self, key: &str, ids: &[&Value]) -> Vec<Value> {
        let mut lines = Vec::new();
        for row in &mut self.orders {
            if row["orderStatus"] == "live" && ids.contains(&&row[key]) {
                row["orderStatus"] = json!("cancelled");
                lines.push(json!({"orderId": row["orderId"], "clientOid": row["clientOid"]}));
            }
        }
        lines
    }

    /// A REST answer's HTTP status, code, and data.
    fn rest(&mut self, path: &str, body: Value) -> (u16, &'static str, Value) {
        let (route, query) = path.split_once('?').unwrap_or((path, ""));
        let route = route.trim_start_matches("/api/v3/");
        self.calls.push((route.to_owned(), body.clone()));
        if let Some(at) = self.scripted.iter().position(|answer| answer.0 == route) {
            let (_, status, code, data) = self.scripted.remove(at);
            return (status, code, data);
        }
        let param = |name: &str| {
            let mut pairs = query.split('&').filter_map(|pair| pair.split_once('='));
            pairs.find(|(key, _)| *key == name).map(|(_, value)| value)
        };
        // As Bitget does, the last page still names a cursor.
        let page = |rows: Vec<&Value>| {
            let from = param("cursor").map_or(0, |cursor| cursor.parse().unwrap());
            let page: Vec<_> = rows.into_iter().skip(from).take(self.page_size).collect();
            let cursor = (!page.is_empty()).then(|| (from + page.len()).to_string());
            json!({"list": page, "cursor": cursor})
        };
        let is = |row: &Value, key| {
            let have = row[key].as_str().unwrap();
            param(key).is_none_or(|want| have.eq_ignore_ascii_case(want))
        };
        let data = match route {
            "account/settings" => self.settings.clone(),
            "market/instruments" => json!([{
                "symbol": SYMBOL, "category": FUTURES, "baseCoin": "ETH", "quoteCoin": "USDT",
                "pricePrecision": "2", "quantityPrecision": "2", "priceMultiplier": "0.01",
                "quantityMultiplier": "0.01", "minOrderQty": "0.01", "minOrderAmount": "5",
                "type": "perpetual", "status": "online"
            }]),
            "trade/unfilled-orders" => {
                let open = self.orders.iter().filter(|row| {
                    let live = row["orderStatus"] == "live" && !self.hidden;
                    live && is(row, "category") && is(row, "symbol")
                });
                page(open.collect())
            }
            "trade/fills" => page(self.fills.iter().collect()),
            "trade/order-info" => json!(self.orders.iter().find(|row| is(row, "clientOid"))),
            "trade/cancel-batch" => {
                let orders = body.as_array().into_iter().flatten();
                let ids: Vec<_> = orders.map(|order| &order["orderId"]).collect();
                json!(self.cancel("orderId", &ids))
            }
            "trade/cancel-order" => json!(self.cancel("orderId", &[&body["orderId"]]).pop()),
            CANCEL_ALL if !self.hidden => match self.cancel("symbol", &[&json!(SYMBOL)]) {
                lines if lines.is_empty() => Value::Null,
                lines => json!({"list": lines}),
            },
            "account/set-leverage" => {
                self.settings["symbolConfigList"][0]["leverage"] = body["leverage"].clone();
                json!("success")
            }
            "position/current-position" => json!({"list": self.position}),
            COUNTDOWN => json!("success"),
            _ => Value::Null,
        };
        // Mainnet answers a cancel or a read of what is not there this way.
        if data.is_null() {
            return (400, "25204", data);
        }
        (200, "00000", data)
    }

    fn websocket(&mut self, conn: usize, text: &str) -> Vec<Message> {
        let frame: Value = serde_json::from_str(text).unwrap_or_else(|_| json!({"op": text}));
        let name = frame["topic"].as_str().or(frame["op"].as_str()).unwrap();
        self.frames.push((conn, name.to_owned(), frame.clone()));
        if self.mute.contains(&(conn, name)) || self.mute.contains(&(0, name)) {
            return Vec::new();
        }
        let args = frame["args"].as_array().into_iter().flatten();
        let answers = match name {
            "ping" => return vec![Message::text("pong")],
            "login" => vec![json!({"event": "login", "code": 0})],
            "subscribe" => args
                .map(|arg| json!({"event": "subscribe", "arg": arg}))
                .collect(),
            "place-order" => {
                let cloid = frame["args"][0]["clientOid"].as_str().unwrap();
                let row = order(cloid, "live", "0", 0);
                self.orders.push(row.clone());
                vec![answer(&frame, "0"), push("order", row)]
            }
            _ => {
                let ids: Vec<_> = args.map(|arg| &arg["clientOid"]).collect();
                let lines = self.cancel("clientOid", &ids);
                let code = if lines.is_empty() { "25204" } else { "0" };
                let mut answers = vec![answer(&frame, code)];
                for line in lines {
                    let cloid = line["clientOid"].as_str().unwrap();
                    answers.push(push("order", order(cloid, "cancelled", "0", 500)));
                }
                answers
            }
        };
        let text = |answer: &Value| Message::text(answer.to_string());
        answers.iter().map(text).collect()
    }
}

/// A Bitget account behind REST and a private websocket, on loopback.
pub(crate) struct Fake {
    pub(crate) network: BitgetNetwork,
    state: Arc<Mutex<State>>,
}

impl Fake {
    pub(crate) fn start(setup: impl FnOnce(&mut State)) -> Self {
        let mut state = State::default();
        let contract = json!({"category": FUTURES, "symbol": SYMBOL, "marginMode": "crossed",
                              "leverage": "5"});
        state.settings = json!({"uid": "uid-1", "accountMode": "unified",
                                "holdMode": "one_way_mode", "symbolConfigList": [contract]});
        state.page_size = 100;
        setup(&mut state);
        let state = Arc::new(Mutex::new(state));
        let shared = Arc::clone(&state);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (rest_url, ws_url) = (format!("http://{address}"), format!("ws://{address}/ws"));
        let serve = async move {
            listener.set_nonblocking(true).unwrap();
            let listener = TcpListener::from_std(listener).unwrap();
            while let Ok((stream, _)) = listener.accept().await {
                let mut start = [0; 7];
                let _ = stream.peek(&mut start).await;
                match &start {
                    b"GET /ws" => tokio::spawn(serve_websocket(stream, Arc::clone(&shared))),
                    _ => tokio::spawn(serve_rest(stream, Arc::clone(&shared))),
                };
            }
        };
        std::thread::spawn(move || block_on(serve));
        let network = BitgetNetwork::new(Some(&rest_url), Some(&ws_url)).unwrap();
        Self { network, state }
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Give this instead of the next answer on `route`; status 0 gives none.
    pub(crate) fn answer(&self, route: &'static str, status: u16, code: &'static str, data: Value) {
        self.state().scripted.push((route, status, code, data));
    }

    fn rest<T>(&self, call: impl AsyncFnOnce(BitgetRest) -> T) -> T {
        let rest = BitgetRest::new(&self.network.rest_url, BitgetCredentials::default()).unwrap();
        block_on(call(rest)).unwrap()
    }

    /// The bodies `route` was sent.
    fn calls(&self, route: &str) -> Vec<Value> {
        let mut calls = self.state().calls.clone();
        calls.retain(|(to, _)| to == route);
        calls.into_iter().map(|(_, body)| body).collect()
    }

    fn send(&self, conn: usize, frame: &Value) {
        let frame = Message::text(frame.to_string());
        self.state().conns[conn - 1].send(frame).unwrap();
    }

    fn push(&self, conn: usize, topic: &str, row: Value) {
        self.send(conn, &push(topic, row));
    }

    fn close(&self, conn: usize) {
        let close = Message::Close(None);
        self.state().conns[conn - 1].send(close).unwrap();
    }

    fn wait(&self, what: &str, done: impl Fn(&State) -> bool) {
        until(what, || done(&self.state()));
    }

    fn wait_conns(&self, count: usize) {
        self.wait("a connection", |state| state.conns.len() >= count);
    }

    fn is_clear(&self) -> bool {
        let orders = self.state().orders.clone();
        orders.iter().all(|row| row["orderStatus"] == "cancelled")
    }
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + ms(10_000);
    while !done() {
        assert!(Instant::now() < deadline, "waited in vain for {what}");
        std::thread::sleep(ms(5));
    }
}

async fn serve_rest(mut stream: TcpStream, state: Arc<Mutex<State>>) {
    let mut read = Vec::new();
    while stream.read_buf(&mut read).await.unwrap_or(0) > 0 {
        let text = String::from_utf8_lossy(&read);
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let length = head.split("content-length: ").nth(1).unwrap_or("0");
        if body.len() < length.lines().next().unwrap().parse().unwrap() {
            continue;
        }
        let path = head.split(' ').nth(1).unwrap();
        let body = serde_json::from_str(body).unwrap_or_default();
        let (status, code, data) = state.lock().unwrap().rest(path, body);
        let answer = json!({"code": code, "msg": "as asked", "requestTime": T, "data": data});
        let answer = match (status, code) {
            (0, _) => std::future::pending().await,
            // A page that is not Bitget's answer.
            (_, "") => "<html>".to_owned(),
            _ => answer.to_string(),
        };
        let length = answer.len();
        let head = format!("HTTP/1.1 {status} X\r\nContent-Length: {length}\r\n\r\n");
        let _ = stream.write_all(format!("{head}{answer}").as_bytes()).await;
        read.clear();
    }
}

async fn serve_websocket(stream: TcpStream, state: Arc<Mutex<State>>) {
    let mut socket = accept_async(stream).await.unwrap();
    let (sender, mut pushes) = unbounded_channel();
    state.lock().unwrap().conns.push(sender);
    let conn = state.lock().unwrap().conns.len();
    loop {
        let answers = tokio::select! {
            Some(push) = pushes.recv() => vec![push],
            Some(Ok(frame)) = socket.next() => match frame {
                Message::Text(text) => state.lock().unwrap().websocket(conn, &text),
                Message::Close(_) => {
                    let close = (conn, "close".to_owned(), Value::Null);
                    state.lock().unwrap().frames.push(close);
                    Vec::new()
                }
                _ => Vec::new(),
            },
            else => return,
        };
        for answer in answers {
            let _ = socket.send(answer).await;
        }
    }
}

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// A live venue on `fake`, and the events it reported as `<order> <brief>`.
struct Live {
    venue: WorkerVenue,
    seen: Vec<String>,
}

impl Live {
    fn start(fake: &Fake, change: impl FnOnce(&mut Config, &mut Timing)) -> Result<Self, String> {
        let mut config = Config {
            instrument: InstrumentId::from(INSTRUMENT),
            symbol: SYMBOL.to_owned(),
            tick_size: 0.01,
            network: fake.network.clone(),
            credentials: BitgetCredentials::default(),
            leverage: 5,
            set_leverage_at_startup: false,
            dead_man_switch: true,
            batch_cancel_per_sec: 5,
            orders_per_second: None,
        };
        let mut timing = TIMING;
        (timing.ping, timing.pong_timeout) = (ms(150), ms(400));
        (timing.handshake, timing.rotation_retry) = (ms(600), ms(300));
        (timing.dcp_refresh, timing.watchdog) = (ms(300), ms(50));
        change(&mut config, &mut timing);
        let mut lim = RecoveryLimits::default();
        (lim.reconnect, lim.settle, lim.poll) = (ms(5_000), ms(5_000), ms(50));
        let (venue, _) = spawn_live_venue_with(config, lim, timing).map_err(|e| e.to_string())?;
        let seen = Vec::new();
        Ok(Self { venue, seen })
    }

    fn on(fake: &Fake) -> Self {
        Self::start(fake, |_, _| {}).unwrap()
    }

    fn rotating(fake: &Fake, after: Duration) -> Self {
        Self::start(fake, |_, timing| timing.rotate_after = after).unwrap()
    }

    fn submit(&mut self, id: &str, price: f64) {
        self.venue.submit(submit_request(id, price)).unwrap();
    }

    /// Place an order and wait until it rests.
    fn place(&mut self, id: &str) {
        self.submit(id, 1000.0);
        self.wait(&format!("{id} accepted"));
    }

    fn cancel(&mut self, ids: &[&str]) {
        let requests = ids.iter().map(|id| cancel_request(id)).collect();
        self.venue.cancel_all(requests).unwrap();
        for id in ids {
            self.wait(&format!("{id} cancelled"));
        }
    }

    /// Wait until `event` was reported; it must be just once.
    fn wait(&mut self, event: &str) {
        until(event, || {
            let polled = self.venue.poll();
            let text = |event| format!("{} {}", OrderEvent::internal_order_id(event), brief(event));
            self.seen.extend(polled.iter().map(text));
            self.seen.iter().any(|seen| seen == event)
        });
        let times = self.seen.iter().filter(|seen| *seen == event).count();
        assert_eq!(times, 1, "{event}");
    }

    fn healthy(&mut self) {
        self.venue.check_health().unwrap();
    }

    fn fails(&mut self, why: &str) {
        until(why, || self.venue.check_health().is_err());
        let error = self.venue.check_health().unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    }
}

fn submit_request(id: &str, price: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(INSTRUMENT),
        side: Side::Buy,
        order_type: OrderType::Limit,
        price,
        quantity: 0.02,
        time_in_force: TimeInForce::Gtc,
        post_only: true,
        reference_price: None,
    }
}

fn cancel_request(id: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(INSTRUMENT),
        side: Side::Buy,
    }
}

/// Every refusal comes before anything is changed, whatever else startup would
/// have set; an order elsewhere is found on a later page too.
#[test]
fn startup_refuses_an_unfit_account_before_changing_anything() {
    for (why, setting, value) in [
        ("uid", "/uid", ""),
        ("unified", "/accountMode", "classic"),
        ("one_way_mode", "/holdMode", "hedge_mode"),
        ("crossed", "/symbolConfigList/0/marginMode", "isolated"),
        ("leverage", "/symbolConfigList/0/leverage", "10"),
        ("USDT-FUTURES", "/symbolConfigList/0/leverage", "10"),
        ("SPOT", "/symbolConfigList/0/leverage", "10"),
        ("MARGIN", "/symbolConfigList/0/leverage", "10"),
        ("COIN-FUTURES", "/symbolConfigList/0/leverage", "10"),
        ("USDC-FUTURES", "/symbolConfigList/0/leverage", "10"),
    ] {
        let fake = Fake::start(|state| {
            *state.settings.pointer_mut(setting).unwrap() = json!(value);
            state.page_size = 30;
            state.rest_elsewhere(FUTURES, SYMBOL, 100);
            if [FUTURES, "SPOT", "MARGIN", "COIN-FUTURES", "USDC-FUTURES"].contains(&why) {
                state.rest_elsewhere(why, "BTCUSDT", 1);
            }
        });
        let set = why != "leverage";
        let started = Live::start(&fake, |config, _| config.set_leverage_at_startup = set);
        let error = started.err().expect(why);
        assert!(error.contains(why), "{why}: {error}");
        let state = fake.state();
        let posts = state.calls.iter().filter(|(_, body)| !body.is_null());
        assert_eq!((posts.count(), state.conns.len()), (0, 0), "{why}");
    }
    // Nor does reading the account's `uid`, for the runtime's lock.
    let fake = Fake::start(|_| {});
    let uid = fetch_bitget_account_uid(&fake.network, &BitgetCredentials::default());
    assert_eq!((uid.as_deref(), fake.state().calls.len()), (Ok("uid-1"), 1));
}

#[test]
fn direct_callers_cannot_bypass_endpoint_checks() {
    let bad = "http://example.com";
    assert!(BitgetRest::new(bad, BitgetCredentials::default()).is_err());
    let fake = Fake::start(|_| {});
    let start = Live::start(&fake, |config, _| {
        config.network.ws_url = "ws://example.com".into()
    });
    assert!(start.err().unwrap().contains("wss://"));
    assert!(fake.state().calls.is_empty());
}

#[test]
fn an_empty_page_with_a_cursor_does_not_end_the_scan() {
    let fake = Fake::start(|_| {});
    let route = "trade/unfilled-orders";
    fake.answer(route, 200, "00000", json!({"list": [], "cursor": "1"}));
    fake.answer(
        route,
        200,
        "00000",
        json!({"list": [{"symbol": "BTCUSDT", "orderId": "a"}]}),
    );
    let error = Live::start(&fake, |_, _| {}).err().unwrap();
    assert!(error.contains("BTCUSDT"), "{error}");
}

#[test]
fn malformed_rest_pages_cannot_confirm_an_empty_account() {
    for route in ["trade/unfilled-orders", "position/current-position"] {
        let fake = Fake::start(|_| {});
        fake.answer(route, 200, "00000", json!({}));
        let error = Live::start(&fake, |_, _| {}).err().unwrap();
        assert!(error.contains("missing list"), "{error}");
    }
    let fake = Fake::start(|_| {});
    for _ in 0..2 {
        fake.answer(
            "trade/unfilled-orders",
            200,
            "00000",
            json!({
                "list": [{"symbol": SYMBOL, "orderId": "a"}], "cursor": "same"
            }),
        );
    }
    let error = Live::start(&fake, |_, _| {}).err().unwrap();
    assert!(error.contains("repeated a page cursor"), "{error}");
}

#[test]
fn empty_sweep_does_not_disarm_while_a_placement_can_still_land() {
    let fake = Fake::start(|state| state.mute.push((1, "place-order")));
    let mut live = Live::on(&fake);
    live.submit("a", 1000.0);
    fake.wait("placement", |state| state.sent(1, "place-order") > 0);
    fake.push(1, "order", order("someone-else", "live", "0", 0));
    live.fails("did not place");
    drop(live);
    assert!(!fake.calls(CANCEL_ALL).is_empty());
    assert!(
        fake.calls(COUNTDOWN)
            .iter()
            .all(|body| body["countdown"] != "0")
    );
}

#[test]
fn startup_clears_the_contract_and_shutdown_disarms_the_dead_man_switch() {
    let fake = Fake::start(|state| {
        state.settings["symbolConfigList"][0]["leverage"] = json!("10");
        state.rest_elsewhere(FUTURES, SYMBOL, 3);
    });
    let mut live = Live::start(&fake, |config, _| config.set_leverage_at_startup = true).unwrap();
    assert_eq!(fake.calls("account/set-leverage")[0]["leverage"], "5");
    assert_eq!(fake.calls("trade/cancel-batch")[0][2]["orderId"], "o2");
    assert!(fake.is_clear());
    live.place("a");
    live.place("b");
    fake.wait("a refresh", |state| state.called(COUNTDOWN) >= 2);
    drop(live);
    assert!(fake.is_clear() && fake.state().sent(1, "batch-cancel") > 0);
    let countdowns = fake.calls(COUNTDOWN);
    assert_eq!(countdowns[0], json!({"countdown": "30"}));
    assert_eq!(countdowns.last(), Some(&json!({"countdown": "0"})));
}

#[test]
fn the_dead_man_switch_must_arm_unless_it_is_off() {
    let fake = Fake::start(|_| {});
    fake.answer(COUNTDOWN, 400, "40054", Value::Null);
    let error = Live::start(&fake, |_, _| {}).err().unwrap();
    assert!(error.contains("dead-man switch"), "{error}");
    let mut live = Live::start(&fake, |config, _| config.dead_man_switch = false).unwrap();
    live.place("a");
    std::thread::sleep(ms(400));
    drop(live);
    assert_eq!(fake.state().called(COUNTDOWN), 1, "only at first");
}

/// A modify is refused, the parent resting on until it is cancelled.
#[test]
fn every_request_is_timed_sent_or_not() {
    let fake = Fake::start(|_| {});
    let mut live = Live::on(&fake);
    live.submit("bad", 1000.005);
    live.wait("bad rejected InvalidPrice");
    live.place("ok");
    let (cancel, submit) = (cancel_request("ok"), submit_request("child", 999.0));
    let replace = ReplaceOrderRequest { cancel, submit };
    live.venue.replace(replace).unwrap();
    live.wait("child rejected InvalidOrder");
    live.cancel(&["ok"]);
    crate::worker::assert_timings_unordered(
        &mut live.venue,
        [
            ("bad", false),
            ("child", false),
            ("ok", true),
            ("ok", true),
        ],
    );
}

/// Past the `batch-cancel` cap cancels go one by one at once, and a cap on all
/// orders of two a second still lets openings go.
#[test]
fn rate_caps_degrade_batches_and_let_openings_go() {
    let fake = Fake::start(|_| {});
    let mut live = Live::start(&fake, |config, _| config.batch_cancel_per_sec = 1).unwrap();
    for id in ["a", "b", "c", "d"] {
        live.place(id);
    }
    live.cancel(&["a", "b"]);
    live.cancel(&["c", "d"]);
    assert_eq!(fake.state().sent(1, "batch-cancel"), 1);
    assert_eq!(fake.state().sent(1, "cancel-order"), 2);
    let mut live = Live::start(&fake, |config, _| config.orders_per_second = Some(2)).unwrap();
    live.place("e");
    live.place("f");
}

/// The sweep cancels the order (the strategy never asked, so it expires), also
/// one that reached the book after it.
#[test]
fn a_lost_connection_is_swept_settled_and_armed_again() {
    for trouble in ["missed pong", "closed", "late order"] {
        let mute = if trouble == "missed pong" { "ping" } else { "" };
        let fake = Fake::start(|state| state.mute.push((1, mute)));
        let mut live = Live::start(&fake, |_, timing| timing.dcp_refresh = ms(3_600_000)).unwrap();
        live.place("a");
        if mute.is_empty() {
            fake.state().hidden = trouble == "late order";
            fake.close(1);
        }
        live.wait("a expired");
        fake.wait("arming", |state| state.called(COUNTDOWN) == 2);
        assert!(fake.is_clear(), "{trouble}");
        live.healthy();
    }
}

#[test]
fn recovery_deadline_bounds_a_hung_order_read() {
    let fake = Fake::start(|_| {});
    let mut live = Live::on(&fake);
    live.place("a");
    fake.answer("trade/order-info", 0, "", Value::Null);
    fake.close(1);
    live.fails("recovery deadline exceeded");
}

/// Arming the switch again, safe to run twice, is also retried when an answer is
/// lost or leaves the outcome unknown; a missing permission is fatal at once.
#[test]
fn recovery_retries_what_may_pass_and_not_a_refusal() {
    for (route, status, code, calls) in [
        (CANCEL_ALL, 429, "429", 3),
        (COUNTDOWN, 429, "429", 4),
        (COUNTDOWN, 502, "", 4),
        (COUNTDOWN, 200, "40010", 4),
        (COUNTDOWN, 500, "45001", 4),
        (COUNTDOWN, 400, "40054", 2),
    ] {
        let fake = Fake::start(|_| {});
        // Only startup and recovery arm the switch.
        let mut live = Live::start(&fake, |_, timing| timing.dcp_refresh = ms(3_600_000)).unwrap();
        for _ in 0..2 {
            fake.answer(route, status, code, Value::Null);
        }
        fake.close(1);
        if code == "40054" {
            live.fails("dead-man switch");
        } else {
            fake.wait(code, |state| state.called(route) >= calls);
            std::thread::sleep(ms(100));
            live.healthy();
        }
        let mut made = fake.calls(route);
        made.retain(|call| call["countdown"] != "0");
        assert_eq!(made.len(), calls, "{route} {code}");
    }
}

/// The switch stays armed while REST cancels are refused and the order rests.
#[test]
fn a_foreign_order_stops_the_venue_and_sweeps_its_orders() {
    for stuck in [false, true] {
        let fake = Fake::start(|_| {});
        let mut live = Live::on(&fake);
        live.place("a");
        for route in [CANCEL_ALL, "trade/cancel-batch", "trade/cancel-order"] {
            (0..300 * usize::from(stuck)).for_each(|_| fake.answer(route, 400, "40054", json!(0)));
        }
        fake.push(1, "order", order("someone-else", "live", "0", 0));
        live.fails("did not place");
        drop(live);
        let disarmed = fake.calls(COUNTDOWN).pop().unwrap()["countdown"] == "0";
        assert_eq!((disarmed, fake.is_clear()), (!stuck, !stuck));
    }
}

/// A connection error the new connection reports while recovery runs (its first
/// position reads disagree, so it polls) is not swallowed. A position the fills
/// never explain is fatal.
#[test]
fn a_connection_error_during_recovery_starts_another() {
    let fake = Fake::start(|_| {});
    let mut live = Live::on(&fake);
    let off = json!([{"symbol": SYMBOL, "posSide": "long", "total": "0.01"}]);
    for _ in 0..6 {
        fake.answer("position/current-position", 200, "00000", off.clone());
    }
    fake.close(1);
    fake.wait("a subscription", |state| state.sent(2, "subscribe") > 0);
    let error = json!({"event": "error", "code": "30001", "msg": "connection fault"});
    fake.send(2, &error);
    // Only the resumed session sends pings. Let it finish reconciliation
    // before introducing a persistent mismatch on the next recovery.
    fake.wait("a ping", |state| state.sent(3, "ping") > 0);
    live.healthy();
    let reads = fake.state().called("position/current-position");
    fake.state().position = off;
    fake.close(3);
    until("fatal position mismatch", || {
        live.venue.check_health().is_err()
    });
    let error = live.venue.check_health().unwrap_err().to_string();
    // The outer deadline can interrupt the last poll before it reports the
    // mismatch. In either case recovery must retry the read and fail closed.
    assert!(fake.state().called("position/current-position") >= reads + 2);
    assert!(
        error.contains("the fills add up to 0") || error.contains("recovery deadline exceeded"),
        "{error}"
    );
}

#[test]
fn rotation_keeps_trading_and_retries_a_stalled_connection() {
    let fake = Fake::start(|state| state.mute.push((2, "login")));
    let mut live = Live::rotating(&fake, ms(300));
    live.place("a");
    live.place("b");
    fake.wait_conns(2);
    live.cancel(&["a"]);
    // A connection standing by is pinged too. Orders have moved to the third
    // once the first is closed.
    fake.wait("the switch", |state| state.sent(1, "close") > 0);
    live.cancel(&["b"]);
    assert_eq!(fake.state().sent(1, "cancel-order"), 1);
    live.healthy();
}

/// Every fill the second connection alone carries is booked, and a copy on the
/// old one not counted twice. Lost before the switch, it is tried again.
#[test]
fn rotation_reads_both_connections_until_it_switches() {
    let fake = Fake::start(|_| {});
    let mut live = Live::rotating(&fake, ms(1_000));
    let ids: Vec<String> = (0..60).map(|n| format!("h{n}")).collect();
    for id in &ids {
        live.submit(id, 1000.0);
    }
    live.wait("h59 accepted");
    // An unanswered placement keeps the session from switching.
    fake.state().mute.push((0, "place-order"));
    live.submit("held", 1000.0);
    fake.wait_conns(2);
    fake.wait("a ping", |state| state.sent(2, "ping") > 0);
    let booked = fake.state().orders.clone();
    for (n, row) in booked.iter().enumerate() {
        let cloid = row["clientOid"].as_str().unwrap();
        let row = fill(cloid, &format!("e{n}"), "0.02", "0.002");
        fake.push(2, "fill", row.clone());
        fake.push(2, "order", order(cloid, "filled", "0.02", 600));
        fake.push(1, "fill", row);
    }
    for id in &ids {
        live.wait(&format!("{id} Buy 0.02 at 1000 fee 0.002 Passive whole"));
    }
    fake.wait("more pings", |state| state.sent(2, "ping") > 3);
    // No switch while a request is unanswered.
    assert_eq!(fake.state().sent(2, "place-order"), 0);
    fake.close(2);
    fake.wait_conns(3);
    live.healthy();
}

/// A connection's 24-hour clock starts when it opened, not when it took over:
/// one that waited past `rotate_after` is itself replaced after the switch.
#[test]
fn the_rotation_clock_counts_from_when_the_connection_opened() {
    let fake = Fake::start(|state| state.mute.push((0, "place-order")));
    let mut live = Live::rotating(&fake, ms(1_000));
    live.submit("held", 1000.0);
    fake.wait_conns(2);
    std::thread::sleep(ms(1_300));
    assert_eq!(fake.state().conns.len(), 2);
    let frames = fake.state().frames.clone();
    let place = frames.iter().find(|(_, name, _)| name == "place-order");
    let place = &place.unwrap().2;
    let cloid = place["args"][0]["clientOid"].as_str().unwrap();
    fake.send(1, &answer(place, "0"));
    fake.push(1, "order", order(cloid, "live", "0", 0));
    live.wait("held accepted");
    let switched = Instant::now();
    fake.wait_conns(3);
    assert!(switched.elapsed() < ms(900), "{:?}", switched.elapsed());
    live.healthy();
}

#[test]
fn position_rows_are_read_whole_or_refused() {
    let fake = Fake::start(|_| {});
    let units = OrderUnits::from_definition(&definition()).unwrap();
    let mainnet = json!([{
        "category": FUTURES, "symbol": SYMBOL, "marginCoin": "USDT", "posSide": "long",
        "holdMode": "one_way_mode", "marginMode": "crossed", "leverage": "20", "total": "0.01",
        "available": "0.01", "avgPrice": "1475.09", "openFeeTotal": "-0.0033927"
    }]);
    let row = |side, total| json!([{"symbol": SYMBOL, "posSide": side, "total": total}]);
    let other = json!([{"symbol": "BTCUSDT", "posSide": "long", "total": "1"}]);
    let nameless = json!([{"posSide": "long", "total": "0.05"}]);
    let hedged = json!([{"symbol": SYMBOL, "holdMode": "hedge_mode"}]);
    for (list, want) in [
        (json!(null), Ok(0)),
        (json!([]), Ok(0)),
        (mainnet, Ok(1)),
        (row("short", Some("0.05")), Ok(-5)),
        (other, Ok(0)),
        (row("long", None), Err("total")),
        (row("net", Some("-0.05")), Err("posSide")),
        (row("long", Some("0.005")), Err("multiple")),
        (nameless, Err("symbol")),
        (hedged, Err("hedge")),
        (json!("busy"), Err("for a list")),
    ] {
        fake.state().position = list.clone();
        let read = fake.rest(async |rest| rest.position_steps(&units).await);
        match want {
            Ok(steps) => assert_eq!(read, Ok(steps), "{list}"),
            Err(why) => assert!(read.is_err_and(|error| error.contains(why)), "{list}"),
        }
    }
}

/// Short pages do not end a list, and a `fills` answer that ignored its `orderId`
/// keeps only that order's rows.
#[test]
fn lists_are_read_to_the_end_and_never_cut_short() {
    let fake = Fake::start(|state| {
        state.page_size = 30;
        state.rest_elsewhere(FUTURES, SYMBOL, 70);
        let of = |n| if n % 2 == 0 { "a" } else { "b" };
        let fills = (0..60).map(|n| fill(of(n), &n.to_string(), "0.01", "0.001"));
        state.fills = fills.collect();
    });
    let open = || fake.rest(async |rest| rest.open_orders(FUTURES, None).await);
    let fills = || fake.rest(async |rest| rest.fills("oid-a").await);
    assert_eq!(open().unwrap().len(), 70);
    let read = fills().unwrap();
    let read = read.iter().map(|fill| fill["execId"].clone());
    assert!(read.eq((0..60).step_by(2).map(|n| json!(n.to_string()))));
    fake.state().page_size = 1;
    let cut = open().unwrap_err();
    assert_eq!(cut.kind, CodeKind::Refused);
    assert!(cut.text.contains("pages") && fills().is_err());
}

/// Cancels go one by one past a refused batch and a refused order. Then
/// `cancel-symbol-order`, also with nothing resting (`25204`).
#[test]
fn rest_cancels_try_every_order_until_the_deadline() {
    let single = "trade/cancel-order";
    for (hangs, failed, tried) in [(false, "1 of 4", 4), (true, "4 of 4", 2)] {
        let fake = Fake::start(|state| state.rest_elsewhere(FUTURES, SYMBOL, 4));
        fake.answer("trade/cancel-batch", 400, "22002", Value::Null);
        fake.answer(single, 400, "22002", Value::Null);
        if hangs {
            fake.answer(single, 0, "", Value::Null);
        }
        let started = Instant::now();
        let error = fake.rest(async |rest| {
            let orders = rest.open_orders(FUTURES, Some(SYMBOL)).await.unwrap();
            let deadline = tokio::time::Instant::now() + ms(800);
            rest.cancel_orders(&orders, deadline).await.unwrap_err()
        });
        // Unbounded, the hung cancel would wait out the 15 s request timeout.
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(error.contains(failed) && error.contains("o0"), "{error}");
        assert_eq!(error.contains("deadline"), hangs, "{error}");
        assert_eq!(fake.calls(single).len(), tried);
        for _ in 0..2 {
            let all = fake.rest(async |rest| rest.cancel_symbol_orders(SYMBOL).await);
            assert_eq!(all, Ok(Vec::new()));
        }
        assert!(fake.is_clear());
    }
}
