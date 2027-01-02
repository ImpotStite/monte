//! Bitget UTA v3 order entry for USDT-settled perpetuals over the private
//! websocket, on a `bitget-oe` worker thread.
//!
//! Startup first only reads: the account's modes and leverage, the contract, and
//! every open order of the account, refusing to start on one in any other
//! market. Only then may it set leverage (when configured), cancel the
//! contract's resting orders, open the websocket, and arm the account's
//! dead-man switch.
//!
//! Cancels leave first, then placements that reduce the position, then the
//! rest. Ready cancels share `batch-cancel` frames while their own rate cap
//! allows, and go one by one otherwise.
//!
//! Bitget drops a connection after 24 hours, so after 23 a second one is opened
//! and subscribed while the first keeps trading; both are read until the session
//! is quiet, then orders move to the new one and the old one is closed.

mod pacer;
mod recovery;
pub(crate) mod rest;

use self::pacer::Pacer;
use self::rest::{BitgetRest, CATEGORY, RestingBitgetOrders};
use super::orders::{BitgetOrders, Frame, MAX_IN_FLIGHT, Now, OrderRead, scalar};
use super::signing::BitgetCredentials;
use super::units::OrderUnits;
use super::{BitgetNetwork, MarketDefinition, MarketId, block_on, fetch_definitions};
use crate::live_session::{
    RecoveryLimits, SessionEnd, Socket, connect, disconnected, drain_commands_after_fatal, fatal,
    read_frame, send_text, spawn_session_with, within,
};
use crate::resting_at_startup::cancel_resting_at_startup;
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::future::{Fuse, FusedFuture};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_core::endpoint_url::{EndpointTransport, check_endpoint_url};
use monte_execution::{ExecutionError, RejectReason};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::pin::Pin;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

const VENUE: &str = "Bitget";
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// The account-wide dead-man switch's countdown.
const DEAD_MAN_SWITCH_SECS: u64 = 30;
/// `batch-cancel` frames a second unless configured, well below the
/// `rateLimit.limit` of 30 mainnet reports on its answers.
pub const DEFAULT_BATCH_CANCEL_PER_SEC: u32 = 5;
const DEAD_MAN_SWITCH_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ROTATION_DEFER: Duration = Duration::from_secs(30 * 60);
const MAX_CONCURRENT_READS: usize = 4;
const SETTINGS: &str = "/api/v3/account/settings";
const SUBSCRIBE: &str = r#"{"op":"subscribe","args":[{"instType":"UTA","topic":"order"},{"instType":"UTA","topic":"fill"}]}"#;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T>>>;

/// The session's clocks; shortened in tests.
#[derive(Clone, Copy, Debug)]
pub(super) struct Timing {
    pub(super) ping: Duration,
    pub(super) pong_timeout: Duration,
    pub(super) handshake: Duration,
    pub(super) dcp_refresh: Duration,
    pub(super) watchdog: Duration,
    pub(super) rotate_after: Duration,
    pub(super) rotation_retry: Duration,
}

pub(super) const TIMING: Timing = Timing {
    ping: Duration::from_secs(20),
    pong_timeout: Duration::from_secs(10),
    handshake: Duration::from_secs(15),
    dcp_refresh: Duration::from_secs(15),
    watchdog: Duration::from_secs(1),
    rotate_after: Duration::from_secs(23 * 3600),
    rotation_retry: Duration::from_secs(30),
};

/// Everything the worker needs to trade one Bitget USDT-settled perpetual; the
/// settings are those of `BitgetVenueConfig`.
#[derive(Clone, Debug)]
pub struct BitgetLiveConfig {
    pub instrument: InstrumentId,
    pub symbol: String,
    pub tick_size: f64,
    pub network: BitgetNetwork,
    pub credentials: BitgetCredentials,
    pub leverage: u32,
    pub set_leverage_at_startup: bool,
    pub dead_man_switch: bool,
    pub batch_cancel_per_sec: u32,
    pub orders_per_second: Option<u32>,
}

/// The account `uid` the key trades, read without changing anything.
pub fn fetch_bitget_account_uid(
    network: &BitgetNetwork,
    credentials: &BitgetCredentials,
) -> Result<String, String> {
    let rest = BitgetRest::new(&network.rest_url, credentials.clone())?;
    let settings = block_on(rest.get(SETTINGS))??;
    scalar(&settings, "uid").ok_or_else(|| "Bitget account settings carry no uid".to_owned())
}

/// Check the account, open the session, and start the `bitget-oe` worker.
pub fn connect_bitget_live_venue(
    config: BitgetLiveConfig,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    spawn_live_venue_with(config, RecoveryLimits::default(), TIMING)
}

pub(super) fn spawn_live_venue_with(
    config: BitgetLiveConfig,
    limits: RecoveryLimits,
    timing: Timing,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (commands, received) = mpsc::channel(COMMAND_CAPACITY);
    let start = move |runtime: &_, output| {
        let started = start(runtime, config, limits, timing, received, output);
        started.map(|(definition, session)| (definition, session.run()))
    };
    spawn_session_with(VENUE, "bitget-oe", commands, STARTUP_TIMEOUT, start)
}

/// Check the account's modes; the contract's leverage there.
fn check_settings(settings: &Value, symbol: &str) -> Result<String, String> {
    let contracts = settings["symbolConfigList"].as_array();
    let contract = contracts
        .into_iter()
        .flatten()
        .find(|row| row["symbol"] == symbol && row["category"] == CATEGORY);
    let contract = contract.ok_or_else(|| format!("Bitget settings do not list {symbol}"))?;
    for (row, field, required) in [
        (settings, "accountMode", "unified"),
        (settings, "holdMode", "one_way_mode"),
        (contract, "marginMode", "crossed"),
    ] {
        let mode = scalar(row, field).unwrap_or_default();
        if !mode.eq_ignore_ascii_case(required) {
            return Err(format!("Bitget {field} is {mode:?}, not {required}"));
        }
    }
    scalar(settings, "uid").ok_or("Bitget account settings carry no uid")?;
    // As a whole number, which Bitget may write with decimals.
    let leverage = scalar(contract, "leverage").and_then(|text| text.parse::<f64>().ok());
    Ok(leverage.unwrap_or_default().to_string())
}

/// The read-only checks, then leverage, the first change on the exchange.
async fn check_account(
    rest: &BitgetRest,
    config: &BitgetLiveConfig,
) -> Result<MarketDefinition, String> {
    let symbol = &config.symbol;
    let mut leverage = check_settings(&rest.get(SETTINGS).await?, symbol)?;
    let market = [MarketId::perp(symbol)];
    let (client, url) = (reqwest::Client::new(), &config.network.rest_url);
    let listed = fetch_definitions(&client, url, &market);
    let mut listed = within(TIMING.handshake, "Bitget instruments", listed).await?;
    let definition = listed.pop().ok_or("no Bitget definition")?;
    if definition.instrument != config.instrument.as_str() {
        let (listed, configured) = (definition.instrument, &config.instrument);
        return Err(format!("Bitget {symbol} is {listed}, not {configured}"));
    }
    OrderUnits::from_definition(&definition)?.check_tick_size(config.tick_size)?;
    if let (_, Some(foreign)) = rest.scan_open_orders(symbol).await? {
        return Err(foreign);
    }
    let wanted = config.leverage.to_string();
    if leverage != wanted && config.set_leverage_at_startup {
        let body = json!({"category": CATEGORY, "symbol": symbol, "leverage": wanted});
        rest.post("/api/v3/account/set-leverage", body).await?;
        leverage = check_settings(&rest.get(SETTINGS).await?, symbol)?;
    }
    if leverage != wanted {
        let why = format!("Bitget {symbol} leverage is {leverage}, not {wanted}");
        return Err(why);
    }
    Ok(definition)
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: BitgetLiveConfig,
    limits: RecoveryLimits,
    timing: Timing,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(MarketDefinition, Session), String> {
    check_endpoint_url(&config.network.ws_url, EndpointTransport::WebSocket)?;
    if !config.dead_man_switch {
        crate::events::dead_man_switch_off(VENUE, "disabled in the config");
    }
    let rest = BitgetRest::new(&config.network.rest_url, config.credentials.clone())?;
    let definition = runtime.block_on(check_account(&rest, &config))?;
    let mut resting = RestingBitgetOrders(runtime, &rest, &config.symbol);
    cancel_resting_at_startup(&mut resting, VENUE).map_err(|error| error.message().to_owned())?;

    let units = OrderUnits::from_definition(&definition)?;
    let instrument = config.instrument.clone();
    let mut orders = BitgetOrders::new(instrument, units, now_timestamp_ns());
    let (live, backlog) = runtime.block_on(async {
        orders.position_steps = rest.position_steps(&orders.units).await?;
        let opened = open_session(config.clone(), timing.handshake).await?;
        if config.dead_man_switch {
            let armed = rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS).await;
            armed.map_err(|error| format!("cannot arm the dead-man switch: {}", error.text))?;
        }
        Ok::<_, String>(opened)
    })?;
    let mut session = Session {
        pacer: Pacer::new(config.batch_cancel_per_sec, config.orders_per_second),
        config,
        rest,
        limits,
        timing,
        orders,
        live,
        rotation: Rotation::Waiting(Instant::now()),
        reads: FuturesUnordered::new(),
        dcp_refresh: Fuse::terminated(),
        commands,
        output,
        untimed: UntimedRequests::default(),
        epoch: Instant::now(),
    };
    let backlog = session.on_texts(backlog);
    backlog.map_err(|end| format!("{end:?}"))?;
    Ok((definition, session))
}

/// One private websocket and its heartbeat.
struct Conn {
    socket: Socket,
    /// When it was subscribed: Bitget's 24-hour limit counts from here, however
    /// long it then waited to carry orders.
    opened: Instant,
    /// When the `"pong"` of the last `"ping"` is due, until it comes.
    pong_by: Option<Instant>,
}

impl Conn {
    /// The next text, or `None` for a `"pong"` or a frame without one.
    async fn next(&mut self) -> Result<Option<Utf8Bytes>, String> {
        let frame = self.socket.next().await;
        let text = read_frame(&mut self.socket, frame, VENUE).await?;
        if text.as_ref().is_some_and(|text| text.as_str() == "pong") {
            self.pong_by = None;
            return Ok(None);
        }
        Ok(text)
    }

    async fn ping(&mut self, timeout: Duration) -> Result<(), String> {
        within(
            WRITE_TIMEOUT,
            "Bitget ping",
            send_text(&mut self.socket, "ping"),
        )
        .await?;
        self.pong_by.get_or_insert(Instant::now() + timeout);
        Ok(())
    }
}

type Opened = Result<(Conn, Vec<Utf8Bytes>), String>;

/// Open a private websocket, log in, and subscribe to `order` and `fill`; the
/// pushes that came before both were confirmed are returned, never dropped.
async fn open_session(config: BitgetLiveConfig, limit: Duration) -> Opened {
    within(limit, "Bitget login and subscriptions", async {
        let mut conn = Conn {
            socket: connect(&config.network.ws_url).await?,
            opened: Instant::now(),
            pong_by: None,
        };
        let seconds = (now_timestamp_ns() / 1_000_000_000).to_string();
        let login = config.credentials.ws_login_frame(&seconds);
        send_text(&mut conn.socket, login).await?;
        let mut backlog = Vec::new();
        let (mut order, mut fill) = (false, false);
        while !(order && fill) {
            let Some(text) = conn.next().await? else {
                continue;
            };
            let value: Value = serde_json::from_str(&text)
                .map_err(|error| format!("Bitget sent invalid JSON ({error}): {text}"))?;
            match (value["event"].as_str(), value["arg"]["topic"].as_str()) {
                (Some("login"), _) if scalar(&value, "code").as_deref() == Some("0") => {
                    send_text(&mut conn.socket, SUBSCRIBE).await?;
                }
                (Some("login" | "error"), _) => {
                    return Err(format!("Bitget refused the session: {text}"));
                }
                (Some("subscribe"), Some("order")) => order = true,
                (Some("subscribe"), Some("fill")) => fill = true,
                (Some(_), _) => {}
                (None, _) => backlog.push(text),
            }
        }
        conn.opened = Instant::now();
        Ok((conn, backlog))
    })
    .await
}

/// The planned move to a fresh connection.
enum Rotation {
    /// Open one once the live connection is old enough, not before this.
    Waiting(Instant),
    Connecting(BoxFuture<Opened>),
    /// Subscribed, and read beside the live one until the session is quiet.
    Ready(Conn),
}

impl Rotation {
    /// The texts its connection delivers next, a new one's backlog included.
    async fn next(&mut self) -> Result<Vec<Utf8Bytes>, String> {
        match self {
            Self::Waiting(_) => std::future::pending().await,
            Self::Connecting(opening) => {
                let (conn, backlog) = opening.await?;
                *self = Self::Ready(conn);
                Ok(backlog)
            }
            Self::Ready(conn) => Ok(conn.next().await?.into_iter().collect()),
        }
    }
}

struct Session {
    config: BitgetLiveConfig,
    rest: BitgetRest,
    limits: RecoveryLimits,
    timing: Timing,
    orders: BitgetOrders,
    live: Conn,
    rotation: Rotation,
    reads: FuturesUnordered<BoxFuture<(String, OrderRead)>>,
    dcp_refresh: Fuse<BoxFuture<Result<(), String>>>,
    pacer: Pacer,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
    epoch: Instant,
}

impl Session {
    fn now(&self) -> Now {
        let mono_ms = self.epoch.elapsed().as_millis() as u64;
        let wall = now_timestamp_ns();
        Now { wall, mono_ms }
    }

    async fn run(mut self) {
        let mut lost = None;
        let end = loop {
            let Err(end) = self.trade(lost).await;
            let SessionEnd::Disconnected(reason) = end else {
                break end;
            };
            lost = Some(reason);
        };
        let failed = if let SessionEnd::Fatal { error, .. } = end {
            eprintln!("{VENUE} venue stopping: {error}");
            self.output.stop(error);
            self.untimed.drain(&self.output);
            true
        } else {
            self.cancel_at_shutdown().await;
            false
        };
        // Disarmed only once Bitget lists no order on the contract.
        match self.sweep(Instant::now() + self.limits.settle).await {
            Ok(()) if self.config.dead_man_switch && self.orders.has_unconfirmed_placement() => {
                crate::events::dead_man_switch_left_armed(VENUE, "a placement is unconfirmed");
            }
            Ok(()) if self.config.dead_man_switch => {
                self.finish_refresh().await;
                if let Err(error) = self.rest.countdown_cancel_all(0).await {
                    crate::events::dead_man_switch_left_armed(VENUE, &error.text);
                }
            }
            Ok(()) => {}
            Err(error) => crate::events::order_left_resting(VENUE, &error),
        }
        if failed {
            drain_commands_after_fatal(&mut self.commands, &self.output).await;
        } else {
            let _ = tokio::time::timeout(WRITE_TIMEOUT, self.live.socket.close(None)).await;
        }
    }

    /// Trade until the session ends, once recovered from what was `lost`.
    async fn trade(&mut self, lost: Option<String>) -> Result<Infallible, SessionEnd> {
        if let Some(reason) = lost {
            self.recover(reason).await?;
        }
        let timing = self.timing;
        let timers = [timing.ping, timing.dcp_refresh, timing.watchdog];
        let [mut ping, mut dcp, mut watchdog] = timers.map(|period| {
            let mut timer = interval_at(Instant::now() + period, period);
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
            timer
        });
        loop {
            if let Some(reason) = self.orders.needs_recovery.take() {
                return Err(disconnected(reason));
            }
            self.flush().await?;
            let orders = &self.orders;
            self.untimed.settle(&self.output, |id| orders.is_queued(id));
            self.start_reads();
            let now = Instant::now();
            let pace = if self.orders.has_queued_work() {
                self.pacer.wait(self.orders.next_is_urgent(), now)
            } else {
                None
            };
            let pong_by = self.live.pong_by;
            tokio::select! {
                biased;
                text = self.live.next() => self.on_live(text)?,
                command = self.commands.recv() => {
                    self.handle_command(command.ok_or(SessionEnd::Shutdown)?);
                    while let Ok(more) = self.commands.try_recv() {
                        self.handle_command(more);
                    }
                }
                texts = self.rotation.next() => match texts {
                    Ok(texts) => self.on_texts(texts)?,
                    Err(reason) => self.lose_rotation(&reason),
                },
                Some((cloid, read)) = self.reads.next() => {
                    let result = self.orders.on_read(&cloid, &read, false, self.now());
                    self.report(result)?;
                }
                refreshed = &mut self.dcp_refresh => refreshed.map_err(disconnected)?,
                _ = ping.tick() => {
                    self.live.ping(timing.pong_timeout).await.map_err(disconnected)?;
                    if let Rotation::Ready(conn) = &mut self.rotation
                        && let Err(reason) = conn.ping(timing.pong_timeout).await
                    {
                        self.lose_rotation(&reason);
                    }
                }
                _ = dcp.tick(), if self.config.dead_man_switch => {
                    let rest = self.rest.clone();
                    let refresh = async move {
                        Ok(rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS).await?)
                    };
                    let what = "the Bitget dead-man switch refresh";
                    let refresh = within(DEAD_MAN_SWITCH_TIMEOUT, what, refresh);
                    self.dcp_refresh = (Box::pin(refresh) as BoxFuture<_>).fuse();
                }
                _ = watchdog.tick() => {
                    self.orders.tick(self.now());
                    self.rotate().await?;
                }
                () = sleep_until(pong_by.unwrap_or(now)), if pong_by.is_some() => {
                    return Err(disconnected(format!("{VENUE} websocket missed its pong")));
                }
                () = sleep(pace.unwrap_or_default()), if pace.is_some() => {}
            }
        }
    }

    fn report<T>(&mut self, result: Result<T, ExecutionError>) -> Result<T, SessionEnd> {
        let events = self.orders.take_events();
        if !events.is_empty() {
            self.output.emit_all(events);
        }
        result.map_err(fatal)
    }

    fn on_text(&mut self, text: &str) -> Result<(), SessionEnd> {
        let result = self.orders.on_text(text, self.now());
        self.report(result)
    }

    fn on_texts(&mut self, texts: Vec<Utf8Bytes>) -> Result<(), SessionEnd> {
        texts.iter().try_for_each(|text| self.on_text(text))
    }

    fn on_live(&mut self, text: Result<Option<Utf8Bytes>, String>) -> Result<(), SessionEnd> {
        let text = text.map_err(disconnected)?;
        text.map_or(Ok(()), |text| self.on_text(&text))
    }

    /// The new connection was lost before orders moved to it: try again later.
    fn lose_rotation(&mut self, reason: &str) {
        crate::events::connection_rotate_failed(VENUE, reason);
        self.rotation = Rotation::Waiting(Instant::now() + self.timing.rotation_retry);
    }

    async fn rotate(&mut self) -> Result<(), SessionEnd> {
        let now = Instant::now();
        let timing = self.timing;
        let age = now.saturating_duration_since(self.live.opened);
        if age >= timing.rotate_after + MAX_ROTATION_DEFER {
            let why = format!("{VENUE} rotation deferred past {age:?}");
            return Err(disconnected(why));
        }
        match &mut self.rotation {
            Rotation::Waiting(from) if age >= timing.rotate_after && now >= *from => {
                let opening = open_session(self.config.clone(), timing.handshake);
                self.rotation = Rotation::Connecting(Box::pin(opening));
            }
            Rotation::Ready(conn) if conn.pong_by.is_some_and(|by| now >= by) => {
                self.lose_rotation("missed its pong");
            }
            Rotation::Ready(conn) if self.orders.is_quiescent() && self.reads.is_empty() => {
                // Subscribed since before, it hears all the old one would.
                std::mem::swap(conn, &mut self.live);
                let _ = tokio::time::timeout(WRITE_TIMEOUT, conn.socket.send(Message::Close(None)))
                    .await;
                eprintln!("{VENUE} websocket rotated to a new connection");
                self.rotation = Rotation::Waiting(now);
            }
            _ => {}
        }
        Ok(())
    }

    fn handle_command(&mut self, command: WorkerCommand) {
        self.untimed.take(&command);
        let now = self.now();
        match command {
            WorkerCommand::Submit(request) => self.orders.submit(request, now),
            WorkerCommand::Cancel(request) => self.orders.cancel(&request.internal_order_id, now),
            WorkerCommand::CancelAll(requests) => {
                for request in &requests {
                    self.orders.cancel(&request.internal_order_id, now);
                }
            }
            // `ModifySupport::Unsupported`: the parent keeps resting.
            WorkerCommand::Replace(_) => {
                let reason = "Bitget adapter does not modify orders".to_owned();
                let events = command.rejected(now.wall, RejectReason::InvalidOrder(reason));
                self.output.emit_all(events);
            }
        }
        let _ = self.report(Ok(()));
    }

    /// Write every queued request the pacing allows, in priority order.
    async fn flush(&mut self) -> Result<(), SessionEnd> {
        while self.orders.in_flight.len() < MAX_IN_FLIGHT {
            let clock = Instant::now();
            let now = self.now();
            let budget = self.pacer.available(clock);
            if budget == 0 {
                return Ok(());
            }
            let frame = match self.orders.ready_cancels().min(budget) {
                0 => {
                    let opening = self.pacer.opening_allowed(clock);
                    self.orders.build_submit(opening, now)
                }
                ready => {
                    let batch = ready >= 2 && self.pacer.take_batch(clock);
                    self.orders.build_cancel(if batch { ready } else { 1 }, now)
                }
            };
            let Some(frame) = frame else {
                return Ok(());
            };
            self.pacer.spend(frame.orders, clock);
            self.send(frame).await?;
        }
        Ok(())
    }

    async fn send(&mut self, frame: Frame) -> Result<(), SessionEnd> {
        let start = now_timestamp_ns();
        let write = send_text(&mut self.live.socket, frame.text);
        let result = within(WRITE_TIMEOUT, "Bitget order write", write).await;
        let done = result.is_ok().then(now_timestamp_ns);
        self.untimed.sent(&self.output, &frame.ids, start, done);
        result.map_err(|error| disconnected(format!("{VENUE} send failed: {error}")))
    }

    fn start_reads(&mut self) {
        let free = MAX_CONCURRENT_READS - self.reads.len();
        for client_oid in self.orders.take_due_reads(self.now(), free) {
            let rest = self.rest.clone();
            let read = async move {
                let read = rest.read_order(&client_oid).await;
                (client_oid, read)
            };
            self.reads.push(Box::pin(read));
        }
    }

    /// Wait for a refresh under way, so that it cannot run after what follows.
    async fn finish_refresh(&mut self) {
        if !self.dcp_refresh.is_terminated() {
            let _ = (&mut self.dcp_refresh).await;
        }
    }
}
