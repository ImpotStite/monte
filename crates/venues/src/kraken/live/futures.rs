//! Unified WebSocket v2. A lost private stream stops trading. A fresh
//! authenticated connection sweeps only this product's remaining orders.
use super::*;
use crate::events::UncleanShutdown;
use crate::kraken::orders::Reply;
use crate::kraken::{DEFAULT_REST_URL, orders::futures::Execution};
use crate::kraken_futures::{Instruments, REST};
use crate::live_session::send_json;
use crate::wallet_balances::WalletBalance;
use serde::Deserialize;
use tokio::runtime::Runtime;

const URL: &str = "wss://uws.kraken.com/v2/private";
const NAME: &str = "Kraken Futures";

#[derive(Deserialize)]
struct Positions {
    futures: Vec<Position>,
}
#[derive(Deserialize)]
struct Position {
    tradeable: String,
    #[serde(deserialize_with = "decimal")]
    size: f64,
}

fn decimal<'de, D: serde::Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    let value = Value::deserialize(d)?;
    number(&value).ok_or_else(|| serde::de::Error::custom("invalid Kraken decimal"))
}

fn number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|n| n.is_finite())
}

impl Positions {
    fn size(&self, symbol: &str) -> Option<f64> {
        self.futures
            .iter()
            .find(|p| p.tradeable == symbol)
            .map(|p| p.size)
    }
}

#[derive(Deserialize)]
struct ResultFields<'a> {
    order_id: Option<&'a str>,
}

#[derive(Deserialize)]
struct Frame<'a> {
    method: Option<&'a str>,
    req_id: Option<u64>,
    success: Option<bool>,
    time_in: Option<&'a str>,
    #[serde(borrow)]
    result: Option<ResultFields<'a>>,
    channel: Option<&'a str>,
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    sequence: Option<u64>,
    error: Option<&'a str>,
    #[serde(borrow)]
    data: Option<&'a serde_json::value::RawValue>,
}

const POSITION_GRACE: Duration = Duration::from_secs(3);

/// Both streams can lead, lag, or skip intermediate totals. A matching
/// total confirms the prefix of each stream up to that observation.
#[derive(Default)]
struct PositionStream {
    lots: i128,
    pending: std::collections::VecDeque<(Instant, i128)>,
}

impl PositionStream {
    fn advance(&mut self, lots: i128, other: &mut Self, now: Instant) {
        if lots == self.lots {
            return;
        }
        self.lots = lots;
        if lots == other.lots {
            self.pending.clear();
            other.pending.clear();
        } else if let Some(index) = other.pending.iter().position(|&(_, value)| value == lots) {
            self.pending.clear();
            other.pending.drain(..=index);
        } else {
            self.pending.push_back((now, lots));
        }
    }
}

pub(super) enum Phase {
    Trading,
    Canceling,
}

pub(super) struct State {
    sequence: u64,
    blocked_since: Option<Instant>,
    positions: PositionStream,
    fills: PositionStream,
}
impl State {
    fn new(sequence: u64, lots: i128) -> Self {
        let stream = || PositionStream {
            lots,
            ..Default::default()
        };
        Self {
            sequence,
            blocked_since: None,
            positions: stream(),
            fills: stream(),
        }
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        [self.positions.pending.front(), self.fills.pending.front()]
            .into_iter()
            .flatten()
            .map(|(at, _)| *at + POSITION_GRACE)
            .chain(self.blocked_since.map(|at| at + POSITION_GRACE))
            .min()
    }

    pub(super) fn dispatch(
        &mut self,
        text: &str,
        orders: &mut KrakenOrders,
        output: &WorkerOutput,
        phase: Phase,
    ) -> Result<(), ExecutionError> {
        let now = now_timestamp_ns();
        let frame: Frame =
            serde_json::from_str(text).map_err(|e| ExecutionError::new(e.to_string()))?;
        // Cleanup cancels have no tracked request. Their replies cannot tell
        // us whether a trade raced the cancel. Wait for terminal executions.
        if matches!(phase, Phase::Canceling) && frame.method == Some("cancel_order") {
            return Ok(());
        }
        let mut events = Vec::new();
        let result = self.observe(frame, orders, now, &mut events);
        // A later failure does not undo executions already applied.
        if !events.is_empty() {
            output.emit_observed(events);
        }
        result
    }

    fn observe(
        &mut self,
        frame: Frame<'_>,
        orders: &mut KrakenOrders,
        now: u64,
        events: &mut Vec<(VenueEvent, u64)>,
    ) -> Result<(), ExecutionError> {
        match frame.channel {
            Some("executions" | "positions") => {
                if frame.kind != Some("update") || frame.error.is_some() {
                    return Err(ExecutionError::new("invalid private update"));
                }
                let data = frame
                    .data
                    .ok_or_else(|| ExecutionError::new("missing private data"))?
                    .get();
                if frame.channel == Some("executions") {
                    if frame.sequence != self.sequence.checked_add(1) {
                        return Err(ExecutionError::new("Kraken Futures executions gap"));
                    }
                    self.sequence += 1;
                    // Decode one item at a time so a malformed later execution
                    // cannot suppress an earlier valid fill.
                    let items: Vec<&serde_json::value::RawValue> = serde_json::from_str(data)
                        .map_err(|e| ExecutionError::new(e.to_string()))?;
                    for raw in items {
                        let item: Execution = serde_json::from_str(raw.get())
                            .map_err(|e| ExecutionError::new(e.to_string()))?;
                        orders.on_futures_execution(item, now, events)?;
                    }
                } else {
                    let positions: Positions = serde_json::from_str(data)
                        .map_err(|e| ExecutionError::new(e.to_string()))?;
                    if let Some(size) = positions.size(&orders.units().pair) {
                        let lots = orders
                            .units()
                            .signed_quantity_to_lots(size)
                            .map_err(ExecutionError::new)?;
                        self.positions
                            .advance(lots, &mut self.fills, Instant::now());
                    }
                }
            }
            Some("heartbeat" | "status") => {}
            _ => {
                // Subscription replies can follow their snapshots.
                if frame.error.is_none()
                    && (frame.method == Some("pong")
                        || (frame.method == Some("subscribe") && frame.success == Some(true)))
                {
                    return Ok(());
                }
                let method = frame
                    .method
                    .ok_or_else(|| ExecutionError::new("missing Kraken Futures method"))?;
                let success = frame
                    .success
                    .ok_or_else(|| ExecutionError::new("missing Kraken Futures result status"))?;
                let order_id = frame.result.and_then(|r| r.order_id);
                if (success && frame.error.is_some())
                    || (!success && (frame.error.is_none() || order_id.is_some()))
                {
                    return Err(ExecutionError::new("ambiguous Kraken Futures reply"));
                }
                let reply = Reply {
                    req_id: frame.req_id,
                    time_in: frame.time_in,
                    success,
                    order_id,
                    error: frame.error,
                };
                orders.on_futures_reply(method, reply, now, events)?;
            }
        }
        if orders.execution_blocked() {
            self.blocked_since.get_or_insert_with(Instant::now);
        } else {
            self.blocked_since = None;
        }
        // Preserve intermediate totals within a frame, including parked
        // fills released together by an acknowledgment.
        for (event, _) in events {
            if let OrderEvent::Filled { side, quantity, .. } = &event.event {
                let lots = orders
                    .units()
                    .signed_quantity_to_lots(*quantity)
                    .map_err(ExecutionError::new)?;
                let signed = if *side == monte_core::Side::Buy {
                    lots
                } else {
                    -lots
                };
                self.fills.advance(
                    self.fills.lots + signed,
                    &mut self.positions,
                    Instant::now(),
                );
            }
        }
        debug_assert_eq!(self.fills.lots, orders.base_balance_lots());
        Ok(())
    }
}

async fn subscribe(socket: &mut Socket, token: &str, channel: &str) -> Result<(), String> {
    let mut params = json!({"channel":channel,"asset_class":"derivatives","token":token});
    if channel == "executions" {
        params["snap_orders"] = json!(true);
        params["snap_trades"] = json!(false);
    }
    send_json(socket, &json!({"method":"subscribe","params":params})).await
}

async fn snapshot(socket: &mut Socket, channel: &str) -> Result<Value, String> {
    loop {
        let m = next_json(socket, NAME).await?;
        if channel == "margin" && m["channel"] == channel && m["error"] == "margin_unavailable" {
            return Ok(m);
        }
        if m["success"] == false || !m["error"].is_null() {
            return Err(format!("Kraken Futures {channel} refused: {}", m["error"]));
        }
        if m["channel"] == channel
            && (m["type"] == "snapshot" || (channel == "margin" && m["type"] == "multi_collateral"))
        {
            return Ok(m);
        }
        if m["type"] == "update"
            && matches!(m["channel"].as_str(), Some("executions" | "positions"))
        {
            return Err("account changed during Kraken Futures startup".into());
        }
    }
}

async fn read_position(socket: &mut Socket, token: &str, symbol: &str) -> Result<f64, String> {
    subscribe(socket, token, "positions").await?;
    let mut m = snapshot(socket, "positions").await?;
    let positions: Positions =
        serde_json::from_value(m["data"].take()).map_err(|e| e.to_string())?;
    Ok(positions.size(symbol).unwrap_or(0.))
}

pub fn balances(symbol: &str, creds: KrakenCredentials) -> Result<Vec<WalletBalance>, String> {
    balances_with(symbol, creds, DEFAULT_REST_URL, URL)
}

pub(crate) fn balances_with(
    symbol: &str,
    creds: KrakenCredentials,
    auth: &str,
    url: &str,
) -> Result<Vec<WalletBalance>, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    rt.block_on(within(HANDSHAKE_TIMEOUT, NAME, async {
        let rest = Rest::new(auth, creds)?;
        let token = rest.ws_token().await?;
        let mut socket = connect(url).await?;
        subscribe(&mut socket, &token, "margin").await?;
        let margin = snapshot(&mut socket, "margin").await?;
        let mut balances = Vec::new();
        if margin["error"] == "margin_unavailable" {
            eprintln!("Kraken Futures margin unavailable, reporting position only");
        } else if let Some(collateral) = number(&margin["data"]["collateral_value"]) {
            balances.push(WalletBalance {
                asset: "USD".into(),
                amount: collateral.to_string(),
                kind: "deposited collateral".into(),
            });
        } else if margin["data"].get("collateral_value").is_some() {
            return Err("invalid collateral".into());
        }
        let size = read_position(&mut socket, &token, symbol).await?;
        balances.push(WalletBalance {
            asset: symbol.into(),
            amount: size.to_string(),
            kind: "position".into(),
        });
        Ok(balances)
    }))
}

#[derive(Deserialize)]
struct Resting {
    symbol: String,
    order_id: String,
}

struct Account {
    socket: Socket,
    token: String,
    sequence: u64,
    orders: Vec<Resting>,
    cancel_request: u64,
}
impl Account {
    async fn open(rest: &Rest, url: &str) -> Result<Self, String> {
        let token = rest.ws_token().await?;
        let mut socket = connect(url).await?;
        subscribe(&mut socket, &token, "executions").await?;
        let mut m = snapshot(&mut socket, "executions").await?;
        let sequence = m["sequence"]
            .as_u64()
            .ok_or("missing executions sequence")?;
        let orders = serde_json::from_value(m["data"].take()).map_err(|e| e.to_string())?;
        Ok(Self {
            socket,
            token,
            sequence,
            orders,
            cancel_request: 0,
        })
    }
    async fn send_cancels(
        &mut self,
        field: &str,
        ids: &[String],
        outstanding: &mut std::collections::HashMap<u64, usize>,
    ) -> Result<(), String> {
        for chunk in ids.chunks(50) {
            self.cancel_request += 1;
            let request = json!({
                "method": "cancel_order",
                "req_id": self.cancel_request,
                "params": {"asset_class":"derivatives", "token":self.token, (field):chunk}
            });
            send_json(&mut self.socket, &request).await?;
            outstanding.insert(self.cancel_request, chunk.len());
        }
        Ok(())
    }

    async fn await_cancels(
        &mut self,
        mut outstanding: std::collections::HashMap<u64, usize>,
    ) -> Result<(), String> {
        // One reply per ID, possibly interleaved. The next account snapshot
        // independently verifies whether the orders actually disappeared.
        while !outstanding.is_empty() {
            let m = next_json(&mut self.socket, NAME).await?;
            if m["method"] == "cancel_order"
                && let Some(id) = m["req_id"].as_u64()
                && let Some(remaining) = outstanding.get_mut(&id)
            {
                if !m["success"].is_boolean() {
                    return Err("invalid Kraken Futures cancel response".into());
                }
                *remaining -= 1;
                if *remaining == 0 {
                    outstanding.remove(&id);
                }
            }
        }
        Ok(())
    }

    async fn cancel_by(&mut self, field: &str, ids: &[String]) -> Result<(), String> {
        for chunk in ids.chunks(50) {
            let mut outstanding = Default::default();
            self.send_cancels(field, chunk, &mut outstanding).await?;
            self.await_cancels(outstanding).await?;
        }
        Ok(())
    }
}

struct Startup<'a> {
    runtime: &'a Runtime,
    rest: &'a Rest,
    url: &'a str,
    symbol: &'a str,
    account: Option<Account>,
}
impl RestingAtStartup for Startup<'_> {
    type Order = String;
    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        self.account.take();
        let account = self
            .runtime
            .block_on(within(
                HANDSHAKE_TIMEOUT,
                NAME,
                Account::open(self.rest, self.url),
            ))
            .map_err(ExecutionError::new)?;
        let mut open = RestingOrders::own_only(vec![]);
        for order in &account.orders {
            if order.symbol == self.symbol {
                open.own.push(order.order_id.clone())
            } else {
                open.other_market = Some(ExecutionError::new(format!(
                    "resting Kraken Futures order on {}",
                    order.symbol
                )))
            }
        }
        self.account = Some(account);
        Ok(open)
    }
    fn cancel(&mut self, orders: &[String]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(within(
                HANDSHAKE_TIMEOUT,
                NAME,
                self.account.as_mut().unwrap().cancel_by("order_id", orders),
            ))
            .map_err(ExecutionError::new)
    }
}

/// A stalled write or close on the old connection must not consume the
/// cleanup budget. Drop the old operation before starting the fresh sweep.
pub(in crate::kraken) async fn cleanup(
    old_socket: impl Future<Output = ()>,
    fresh_sweep: impl Future<Output = Result<(), String>>,
) -> Result<(), String> {
    within(HANDSHAKE_TIMEOUT, "Kraken Futures cleanup", async {
        let _ = tokio::time::timeout(Duration::from_millis(500), old_socket).await;
        fresh_sweep.await
    })
    .await
}

impl Session {
    async fn run_futures(mut self) {
        // A private stream loss ends trading. Only the cleanup reconnects.
        let (failure, connected) = match self.trade().await {
            SessionEnd::Shutdown if !self.orders.has_open_orders() => return,
            SessionEnd::Shutdown => (None, true),
            SessionEnd::Disconnected(reason) => (Some(ExecutionError::new(reason)), false),
            SessionEnd::Fatal { error, connected } => (Some(error), connected),
        };
        if let Some(error) = failure {
            self.output.stop(error);
            self.untimed.drain(&self.output);
        }

        let pending = self.orders.pending_placement_ids();
        let symbol = self.orders.units().pair.clone();
        // Drop a failed socket without flushing any buffered writes.
        let drain = cancel_and_drain(
            connected.then_some(self.socket),
            &self.ws_token,
            &mut self.orders,
            self.futures.as_mut().expect("Futures session"),
            &self.output,
        );
        let fresh = Box::pin(sweep(&self.rest, &self.websocket_url, &symbol, pending));
        let swept = cleanup(drain, fresh).await;
        let result = swept.map_err(UncleanShutdown::from).and_then(|()| {
            // An empty snapshot proves no open orders remain. Only the
            // original stream can account for the fills on those orders.
            if !self.output.is_stopped()
                && (self.orders.has_open_orders() || self.orders.execution_blocked())
            {
                return Err(UncleanShutdown::FillsUnconfirmed(
                    "shutdown execution accounting incomplete".to_owned(),
                ));
            }
            Ok(())
        });
        if let Err(error) = result {
            error.log(NAME);
            let error = format!("Kraken Futures cleanup failed: {error}");
            self.output.cleanup_failed(ExecutionError::new(error));
        }
        crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output).await;
    }
}

/// Own the socket so timeout also releases it before the fresh sweep starts.
async fn cancel_and_drain(
    socket: Option<Socket>,
    token: &str,
    orders: &mut KrakenOrders,
    state: &mut State,
    output: &WorkerOutput,
) {
    let Some(mut socket) = socket else { return };
    for text in orders.cancel_all_open_requests(token) {
        let _ = send_text(&mut socket, text).await;
    }
    while !output.is_stopped() && orders.has_open_orders() {
        let frame = socket.next().await;
        match read_frame(&mut socket, frame, NAME).await {
            Ok(Some(text)) => {
                if state
                    .dispatch(&text, orders, output, Phase::Canceling)
                    .is_err()
                {
                    break;
                }
            }
            Ok(None) => continue,
            Err(_) => break,
        }
    }
    let _ = socket.close(None).await;
}

/// A disconnected socket can leave a placement racing the first snapshot.
/// Recheck for five seconds when acknowledgments were outstanding. The
/// outer cleanup timeout also bounds all reconnects, cancels and backoff.
async fn sweep(rest: &Rest, url: &str, symbol: &str, pending: Vec<String>) -> Result<(), String> {
    let settle_by = Instant::now() + Duration::from_secs(5);
    let mut cancel_pending = !pending.is_empty();
    let mut delay = Duration::from_millis(250);
    loop {
        let settled = pending.is_empty() || Instant::now() >= settle_by;
        let attempt = async {
            let mut account = Account::open(rest, url).await?;
            let snapshot_before_cancel = cancel_pending;
            let ids: Vec<_> = account
                .orders
                .iter()
                .filter(|o| o.symbol == symbol)
                .map(|o| o.order_id.clone())
                .collect();
            let mut outstanding = Default::default();
            account
                .send_cancels("order_id", &ids, &mut outstanding)
                .await?;
            if cancel_pending {
                account
                    .send_cancels("cl_ord_id", &pending, &mut outstanding)
                    .await?;
            }
            account.await_cancels(outstanding).await?;
            cancel_pending = false;
            Ok(ids.is_empty() && settled && !snapshot_before_cancel)
        };
        match within(
            Duration::from_secs(4),
            "Kraken Futures sweep attempt",
            Box::pin(attempt),
        )
        .await
        {
            Ok(true) => return Ok(()),
            Ok(false) => (),
            Err(error) => crate::events::order_cancel_failed(Some("kraken_futures"), None, &error),
        }
        sleep(if settled {
            delay
        } else {
            delay.min(settle_by.saturating_duration_since(Instant::now()))
        })
        .await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

pub fn connect_live(
    instrument: InstrumentId,
    symbol: String,
    tick: f64,
    creds: KrakenCredentials,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    connect_with(
        instrument,
        symbol,
        tick,
        creds,
        DEFAULT_REST_URL.into(),
        REST.into(),
        URL.into(),
    )
}

pub(crate) fn connect_with(
    instrument: InstrumentId,
    symbol: String,
    tick: f64,
    creds: KrakenCredentials,
    auth: String,
    products_url: String,
    url: String,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (tx, commands) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        NAME,
        "kraken-futures-oe",
        tx,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            let rest = Rest::new(&auth, creds)?;
            let products: Instruments = runtime.block_on(crate::market_rest::get_json(
                &rest.client,
                NAME,
                &format!("{products_url}/instruments"),
            ))?;
            let definition = products.resolve(&symbol)?;
            if instrument.as_str() != definition.instrument {
                return Err(format!("expected {}", definition.instrument));
            }
            let units = OrderUnits {
                pair: symbol.clone(),
                base: definition.base.clone(),
                quote: definition.quote.clone(),
                symbol: definition.symbol().into(),
                altname: None,
                wsname: None,
                price_precision: definition.price_precision,
                qty_precision: definition.qty_precision,
                tick_size: definition
                    .tick_size
                    .as_deref()
                    .unwrap()
                    .parse()
                    .map_err(|_| "invalid tick")?,
                min_quantity: definition
                    .min_base_amount
                    .as_deref()
                    .unwrap()
                    .parse()
                    .map_err(|_| "invalid step")?,
                min_notional: 0.,
            };
            units.check_tick_size(tick)?;
            let mut startup = Startup {
                runtime,
                rest: &rest,
                url: &url,
                symbol: &symbol,
                account: None,
            };
            cancel_resting_at_startup(&mut startup, NAME).map_err(|e| e.to_string())?;
            let Account {
                mut socket,
                token,
                sequence,
                ..
            } = startup.account.unwrap();
            let size = runtime.block_on(within(
                HANDSHAKE_TIMEOUT,
                NAME,
                read_position(&mut socket, &token, &symbol),
            ))?;
            let position = units.signed_quantity_to_lots(size)?;
            let mut orders = KrakenOrders::new(instrument, units, now_timestamp_ns());
            orders.set_base_balance_lots(position);
            let session = Session {
                futures: Some(State::new(sequence, position)),
                websocket_url: url,
                rest,
                limits: RecoveryLimits::default(),
                orders,
                ws_token: token,
                socket,
                commands,
                output,
                untimed: UntimedRequests::default(),
                last_frame: Instant::now(),
            };
            Ok((definition, session.run_futures()))
        },
    )
    .map(|(venue, definition)| (venue.with_verified_shutdown(), definition))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kraken_futures_lagging_positions_and_fills_confirm_older_totals() {
        let start = Instant::now();
        for positions_lead in [false, true] {
            let mut state = State::new(1, 0);
            for n in 1..=50 {
                let now = start + Duration::from_millis(n * 100);
                let (first, second) = if positions_lead {
                    (&mut state.positions, &mut state.fills)
                } else {
                    (&mut state.fills, &mut state.positions)
                };
                first.advance(n as i128, second, now);
                if n > 1 {
                    second.advance(n as i128 - 1, first, now + Duration::from_millis(50));
                }
                assert_eq!(state.deadline(), Some(now + POSITION_GRACE));
            }
            state
                .positions
                .advance(50, &mut state.fills, start + Duration::from_secs(6));
            state
                .fills
                .advance(50, &mut state.positions, start + Duration::from_secs(6));
            assert_eq!(state.deadline(), None);
        }
    }

    #[test]
    fn kraken_futures_unexplained_position_keeps_original_deadline() {
        let now = Instant::now();
        let mut state = State::new(1, 0);
        state.positions.advance(7, &mut state.fills, now);
        state
            .fills
            .advance(1, &mut state.positions, now + Duration::from_secs(1));
        state
            .positions
            .advance(8, &mut state.fills, now + Duration::from_secs(2));
        assert_eq!(state.deadline(), Some(now + POSITION_GRACE));
    }

    #[test]
    fn kraken_futures_active_socket_write_cannot_stall_the_worker() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let deadline = Instant::now() + Duration::from_millis(10);
                let error = active_io::<()>(Some(deadline), std::future::pending())
                    .await
                    .unwrap_err();
                assert!(error.contains("timed out"));
            });
    }
}
