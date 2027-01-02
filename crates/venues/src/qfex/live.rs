//! QFEX live order-entry adapter running on its own `qfex-oe` worker thread.
//!
//! Transport: authenticated Trade WebSocket (`wss://trade.qfex.com?api_key=...`)
//! for all order placement, native modifies, cancels, `get_user_orders`,
//! `get_user_trades`, and real-time `order_responses` + `fills` streams; plus
//! authenticated REST (`GET /user/positions`) for startup position and
//! reconnect position reconciliation.

mod recovery;

use crate::live_session::{
    Interrupt, RecoveryLimits, SessionEnd, Socket, connect, disconnected,
    drain_commands_during_recovery, next_json, read_frame, retry_until_or_shutdown, send_text,
    spawn_session_with, wait_poll_commands, within,
};
use crate::qfex::orders::{
    QfexErrResponse, QfexFillResponse, QfexMarketRules, QfexOrderResponse, QfexOrderTracker,
    QfexUserTrade,
};
use crate::qfex::rest::QfexRestClient;
use crate::qfex::signing::{
    QfexCredentials, build_ws_auth_message, random_nonce_hex, trade_ws_url_with_key,
};
use crate::qfex::{MarketDefinition, resolve_market};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{COMMAND_CAPACITY, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns};
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActionLifecycleTimestamps, InstrumentId, Timestamp};
use monte_execution::{ExecutionError, RejectReason};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tokio_tungstenite::tungstenite::Message;

const VENUE_NAME: &str = "QFEX";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const QUERY_TIMEOUT: Duration = Duration::from_secs(15);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const SILENCE_LIMIT: Duration = Duration::from_secs(60);

/// Configuration for a live QFEX order-entry session on one instrument.
#[derive(Clone, Debug)]
pub struct QfexLiveConfig {
    pub rest_url: String,
    pub ws_url: String,
    pub venue_symbol: String,
    pub instrument: InstrumentId,
    /// Optional configured tick size to verify against QFEX `/refdata` at startup.
    pub expected_tick_size: Option<f64>,
    pub credentials: QfexCredentials,
    /// Whether to set `dark: true` on `add_order` (private resting / private-only IOC).
    pub dark: bool,
    /// Whether to enable QFEX `cancel_on_disconnect: true` upon authentication.
    pub cancel_on_disconnect: bool,
    /// If true, refuse to start when the account rests orders on any other symbol.
    pub strict_other_market_check: bool,
}

/// Metadata returned to the strategy runtime once QFEX startup succeeds.
#[derive(Clone, Debug)]
pub struct QfexStartupInfo {
    pub definition: MarketDefinition,
    pub starting_position: f64,
    pub cancelled_at_startup: usize,
}

/// Connect to QFEX, validate the instrument & tick against `/refdata`,
/// cancel resting orders via `resting_at_startup`, read the starting position,
/// and spawn the `qfex-oe` worker thread.
pub fn connect_qfex_live_venue(
    config: QfexLiveConfig,
) -> Result<(WorkerVenue, QfexStartupInfo), ExecutionError> {
    connect_qfex_live_venue_with_limits(config, RecoveryLimits::default())
}

pub(crate) fn connect_qfex_live_venue_with_limits(
    config: QfexLiveConfig,
    recovery_limits: RecoveryLimits,
) -> Result<(WorkerVenue, QfexStartupInfo), ExecutionError> {
    connect_with_startup_timeout(config, recovery_limits, STARTUP_TIMEOUT)
}

pub(super) fn connect_with_startup_timeout(
    config: QfexLiveConfig,
    recovery_limits: RecoveryLimits,
    startup_timeout: Duration,
) -> Result<(WorkerVenue, QfexStartupInfo), ExecutionError> {
    // A cancel can finish just before the deadline. Allow for the shared sweep's
    // one-second settle delay and time to report liquidation to the caller.
    let deadline = Instant::now() + startup_timeout.saturating_sub(Duration::from_secs(2));
    let (cmd_tx, cmd_rx) = mpsc::channel::<WorkerCommand>(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE_NAME,
        "qfex-oe",
        cmd_tx,
        startup_timeout,
        move |runtime, output| {
            let rest = QfexRestClient::new(&config.rest_url, config.credentials.clone())?;
            let (info, session) = startup_session(
                runtime,
                config,
                rest,
                cmd_rx,
                output,
                recovery_limits,
                deadline,
            )?;
            Ok((info, session.run()))
        },
    )
}

fn startup_session(
    runtime: &Runtime,
    config: QfexLiveConfig,
    rest: QfexRestClient,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    recovery_limits: RecoveryLimits,
    deadline: Instant,
) -> Result<(QfexStartupInfo, QfexSession), String> {
    // 1. Validate instrument and tick size against QFEX `/refdata`.
    let def = runtime.block_on(resolve_market(
        rest.http(),
        rest.base_url(),
        &config.venue_symbol,
    ))?;
    if def.instrument != config.instrument.as_str() {
        return Err(format!(
            "QFEX /refdata resolved {} to {}, expected {}",
            config.venue_symbol, def.instrument, config.instrument
        ));
    }
    let rules = QfexMarketRules::from_definition(&def)?;
    if let Some(expected_tick) = config.expected_tick_size {
        let actual_tick = rules.price_tick.value();
        if (actual_tick - expected_tick).abs() > actual_tick * 1e-6 {
            return Err(format!(
                "QFEX {} tick_size mismatch: venue reports {}, config expects {}",
                config.venue_symbol, actual_tick, expected_tick
            ));
        }
    }

    // 2. Connect, authenticate, enable cancel_on_disconnect, subscribe channels.
    let mut liquidation = None;
    let mut socket = runtime
        .block_on(async {
            let connect =
                open_authenticated_socket(&config, LiveFrames::StartupCleanup(&mut liquidation));
            tokio::time::timeout_at(deadline, connect)
                .await
                .map_err(|_| "QFEX startup connection timed out".to_owned())?
                .map_err(SocketError::message)
        })
        .map_err(|err| match liquidation {
            Some(reason) => format!("{reason}; startup cleanup unconfirmed: {err}"),
            None => err,
        })?;

    // 3. Cancel resting orders via shared `resting_at_startup` policy.
    let cancelled_at_startup = {
        let mut startup_view = QfexStartupOrders {
            runtime,
            deadline,
            liquidation,
            socket: &mut socket,
            venue_symbol: &config.venue_symbol,
            strict_other_market_check: config.strict_other_market_check,
        };
        let sweep = cancel_resting_at_startup(&mut startup_view, VENUE_NAME);
        if let Some(reason) = startup_view.liquidation {
            return Err(match sweep {
                Ok(_) => reason.to_owned(),
                Err(err) => format!("{reason}; startup cleanup unconfirmed: {err}"),
            });
        }
        sweep.map_err(|err| err.to_string())?
    };

    // 4. Read starting position from authenticated REST `/user/positions`.
    let positions = runtime.block_on(rest.fetch_user_positions())?;
    let starting_position = positions.position_for(&config.venue_symbol);
    let starting_position_lots = rules.signed_position_to_lots(starting_position)?;

    let session_tag = random_nonce_hex()[..8].to_string();
    let mut tracker =
        QfexOrderTracker::new(rules, config.dark, session_tag, starting_position_lots);
    let session_start_unix_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
        .saturating_sub(60);

    // 5. Seed `seen_trade_ids` with any pre-session trades inside the 60 s
    //    clock-skew cushion (already included in `starting_position`) so the
    //    first reconnect does not treat them as unknown-order fills.
    let pre_session_trades = runtime
        .block_on(query_user_trades(
            &mut socket,
            session_start_unix_ts,
            LiveFrames::StartupTrades,
        ))
        .map_err(SocketError::message)?;
    tracker.seed_seen_trade_ids(pre_session_trades.into_iter().map(|t| t.trade_id));

    let info = QfexStartupInfo {
        definition: def,
        starting_position,
        cancelled_at_startup,
    };
    let session = QfexSession {
        config,
        rest,
        socket: Some(socket),
        tracker,
        commands,
        output,
        recovery_limits,
        session_start_unix_ts,
    };
    Ok((info, session))
}

struct QfexStartupOrders<'a> {
    runtime: &'a Runtime,
    deadline: Instant,
    liquidation: Option<&'static str>,
    socket: &'a mut Socket,
    venue_symbol: &'a str,
    strict_other_market_check: bool,
}

impl RestingAtStartup for QfexStartupOrders<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let orders = self
            .runtime
            .block_on(async {
                let query = query_user_orders(
                    self.socket,
                    None,
                    LiveFrames::StartupCleanup(&mut self.liquidation),
                );
                tokio::time::timeout_at(self.deadline, query).await
            })
            .map_err(|_| ExecutionError::new("QFEX startup order query timed out"))?
            .map_err(|err| ExecutionError::new(err.message()))?;
        let mut own = Vec::new();
        let mut foreign = Vec::new();
        for o in orders {
            let sym = o.symbol.as_deref().unwrap_or("");
            if sym == self.venue_symbol {
                if let Some(oid) = o.order_id.filter(|s| !s.is_empty()) {
                    own.push(oid);
                }
            } else if !sym.is_empty() {
                foreign.push(format!("{sym}:{}", o.order_id.as_deref().unwrap_or("?")));
            }
        }
        let other_market = if self.strict_other_market_check && !foreign.is_empty() {
            Some(ExecutionError::new(format!(
                "QFEX account has resting orders on another market: {}",
                foreign.join(", ")
            )))
        } else {
            None
        };
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(async {
                let cancel = cancel_order_ids_on_socket(
                    self.socket,
                    self.venue_symbol,
                    orders,
                    &mut self.liquidation,
                );
                tokio::time::timeout_at(self.deadline, cancel).await
            })
            .map_err(|_| ExecutionError::new("QFEX startup cancellation timed out"))?
            .map_err(ExecutionError::new)
    }
}

async fn open_authenticated_socket(
    config: &QfexLiveConfig,
    mut frames: LiveFrames<'_>,
) -> Result<Socket, SocketError> {
    let mut socket = authenticate(config).await.map_err(SocketError::Retry)?;
    let sub = json!({
        "type": "subscribe",
        "params": { "channels": ["order_responses", "fills"] }
    });
    send_text(&mut socket, sub.to_string())
        .await
        .map_err(SocketError::Retry)?;
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let mut sub_orders = false;
        let mut sub_fills = false;
        while !(sub_orders && sub_fills) {
            let msg = next_json(&mut socket, VENUE_NAME)
                .await
                .map_err(SocketError::Retry)?;
            if let Some(err) = msg.get("err") {
                return Err(SocketError::Retry(format!(
                    "QFEX subscribe rejected: {err}"
                )));
            }
            frames.observe(&msg)?;
            match msg.get("subscribed").and_then(Value::as_str) {
                Some("order_responses") => sub_orders = true,
                Some("fills") => sub_fills = true,
                _ => {}
            }
        }
        Ok(socket)
    })
    .await
    .map_err(|_| SocketError::Retry("timed out waiting for QFEX Trade WS subscribe".to_owned()))?
}

async fn authenticate(config: &QfexLiveConfig) -> Result<Socket, String> {
    let url = trade_ws_url_with_key(&config.ws_url, &config.credentials.api_key);
    let mut socket = connect(&url).await?;

    // Authenticate within 1 minute of connecting.
    let nonce = random_nonce_hex();
    let unix_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| format!("system clock before UNIX_EPOCH: {err}"))?
        .as_secs();
    let auth_msg = build_ws_auth_message(&config.credentials, &nonce, unix_ts);
    send_text(&mut socket, auth_msg.to_string()).await?;

    within(HANDSHAKE_TIMEOUT, "QFEX Trade WS auth", async {
        loop {
            let msg = next_json(&mut socket, VENUE_NAME).await?;
            if let Some(err) = msg.get("err") {
                return Err(format!("QFEX auth rejected: {err}"));
            }
            if matches!(
                msg.get("type").and_then(Value::as_str),
                Some("Err" | "error")
            ) {
                return Err(format!("QFEX auth rejected: {msg}"));
            }
            if msg.get("authenticated").and_then(Value::as_bool) == Some(true) {
                return Ok(());
            }
            if msg.get("authenticated").and_then(Value::as_bool) == Some(false) {
                return Err(format!("QFEX auth failed: {msg}"));
            }
            // `authenticate.md` also documents `{"type":"auth","result":"success"}`.
            if msg.get("type").and_then(Value::as_str) == Some("auth") {
                match msg.get("result").and_then(Value::as_str) {
                    Some("success") => return Ok(()),
                    Some(_) => return Err(format!("QFEX auth failed: {msg}")),
                    None => {}
                }
            }
        }
    })
    .await?;

    // Optional cancel_on_disconnect preference.
    if config.cancel_on_disconnect {
        let cod = json!({
            "type": "cancel_on_disconnect",
            "params": { "cancel_on_disconnect": true }
        });
        send_text(&mut socket, cod.to_string()).await?;
        within(HANDSHAKE_TIMEOUT, "QFEX cancel_on_disconnect", async {
            loop {
                let msg = next_json(&mut socket, VENUE_NAME).await?;
                if let Some(err) = msg.get("err") {
                    return Err(format!("QFEX cancel_on_disconnect rejected: {err}"));
                }
                if msg.get("ack").is_some() {
                    return Ok(());
                }
            }
        })
        .await?;
    }

    Ok(socket)
}

const QUERY_PAGE_LIMIT: usize = 500;

fn liquidation_notice(msg: &Value) -> Option<&'static str> {
    if msg["order_response"]["status"] == "USER_IN_LIQUIDATION" {
        Some("QFEX reported USER_IN_LIQUIDATION on order_response")
    } else if msg["fill_response"]["execution_type"] == "LIQUIDATION" {
        Some("QFEX reported LIQUIDATION on fill_response")
    } else {
        None
    }
}

enum LiveFrames<'a> {
    // Refuse startup only after attempting to cancel and confirm our resting orders.
    StartupCleanup(&'a mut Option<&'static str>),
    StartupTrades,
    Recovery(&'a mut Vec<String>),
}

impl LiveFrames<'_> {
    fn observe(&mut self, msg: &Value) -> Result<(), SocketError> {
        if let Some(notice) = liquidation_notice(msg) {
            if let Self::StartupCleanup(reason) = self {
                reason.get_or_insert(notice);
            } else {
                return Err(SocketError::Liquidation(notice));
            }
        }
        if let Self::Recovery(buf) = self {
            let is_live = msg.get("order_response").is_some()
                || msg.get("fill_response").is_some()
                || msg.get("err").is_some()
                || matches!(
                    msg.get("type").and_then(Value::as_str),
                    Some("Err" | "error")
                );
            if is_live {
                buf.push(msg.to_string());
            }
        }
        Ok(())
    }
}

enum SocketError {
    Retry(String),
    Liquidation(&'static str),
}

impl SocketError {
    fn message(self) -> String {
        match self {
            Self::Retry(reason) => reason,
            Self::Liquidation(reason) => reason.to_owned(),
        }
    }
}

// During recovery a liquidation notice must stop the worker even if the query never completes.
async fn query_page(
    socket: &mut Socket,
    query: &str,
    response: &str,
    frames: &mut LiveFrames<'_>,
) -> Result<Value, SocketError> {
    tokio::time::timeout(QUERY_TIMEOUT, async {
        loop {
            let mut msg = next_json(socket, VENUE_NAME)
                .await
                .map_err(SocketError::Retry)?;
            if let Some(err) = msg.get("err") {
                return Err(SocketError::Retry(format!("QFEX {query} failed: {err}")));
            }
            frames.observe(&msg)?;
            if let Some(page) = msg.get_mut(response) {
                return Ok(page.take());
            }
        }
    })
    .await
    .map_err(|_| SocketError::Retry(format!("timed out waiting for QFEX {query}")))?
}

async fn query_user_orders(
    socket: &mut Socket,
    symbol: Option<&str>,
    mut frames: LiveFrames<'_>,
) -> Result<Vec<QfexOrderResponse>, SocketError> {
    let mut all_orders = Vec::new();
    let mut offset: usize = 0;
    loop {
        let mut params = serde_json::Map::new();
        params.insert("limit".to_string(), json!(QUERY_PAGE_LIMIT));
        params.insert("offset".to_string(), json!(offset));
        if let Some(sym) = symbol {
            params.insert("symbol".to_string(), Value::String(sym.to_string()));
        }
        let req = json!({
            "type": "get_user_orders",
            "params": Value::Object(params),
        });
        send_text(socket, req.to_string())
            .await
            .map_err(SocketError::Retry)?;
        let mut value = query_page(
            socket,
            "get_user_orders",
            "all_orders_response",
            &mut frames,
        )
        .await?;
        let orders = value
            .get_mut("orders")
            .ok_or_else(|| SocketError::Retry("QFEX response missing orders".to_owned()))?;
        let page: Vec<QfexOrderResponse> =
            serde_json::from_value(orders.take()).map_err(|err| {
                SocketError::Retry(format!("bad QFEX all_orders_response.orders: {err}"))
            })?;
        let count = page.len();
        all_orders.extend(page);
        if count < QUERY_PAGE_LIMIT {
            break;
        }
        offset += count;
    }
    Ok(all_orders)
}

async fn query_user_trades(
    socket: &mut Socket,
    start_ts: u64,
    mut frames: LiveFrames<'_>,
) -> Result<Vec<QfexUserTrade>, SocketError> {
    let mut all_trades = Vec::new();
    let mut offset: usize = 0;
    loop {
        let req = json!({
            "type": "get_user_trades",
            "params": {
                "limit": QUERY_PAGE_LIMIT,
                "offset": offset,
                "start_ts": start_ts,
            }
        });
        send_text(socket, req.to_string())
            .await
            .map_err(SocketError::Retry)?;
        let value = query_page(
            socket,
            "get_user_trades",
            "user_trades_response",
            &mut frames,
        )
        .await?;
        let page: Vec<QfexUserTrade> = serde_json::from_value(value)
            .map_err(|err| SocketError::Retry(format!("bad QFEX user_trades_response: {err}")))?;
        let count = page.len();
        all_trades.extend(page);
        if count < QUERY_PAGE_LIMIT {
            break;
        }
        offset += count;
    }
    Ok(all_trades)
}

async fn cancel_order_ids_on_socket(
    socket: &mut Socket,
    venue_symbol: &str,
    order_ids: &[String],
    liquidation: &mut Option<&'static str>,
) -> Result<(), String> {
    if order_ids.is_empty() {
        return Ok(());
    }
    let mut pending: std::collections::HashSet<String> = order_ids.iter().cloned().collect();
    for oid in order_ids {
        let cancel = json!({
            "type": "cancel_order",
            "params": {
                "symbol": venue_symbol,
                "order_id": oid,
                "cancel_order_id_type": "order_id",
            }
        });
        send_text(socket, cancel.to_string()).await?;
    }
    // Wait until QFEX answers every cancel (order_response or matching err),
    // matching `RestingAtStartup::cancel`'s contract.
    within(QUERY_TIMEOUT, "QFEX startup cancel replies", async {
        while !pending.is_empty() {
            let msg = next_json(socket, VENUE_NAME).await?;
            LiveFrames::StartupCleanup(liquidation)
                .observe(&msg)
                .map_err(SocketError::message)?;
            if let Some(order_val) = msg.get("order_response")
                && let Some(oid) = order_val.get("order_id").and_then(Value::as_str)
            {
                pending.remove(oid);
                continue;
            }
            if let Some(err_val) = msg.get("err") {
                let incoming = match err_val.get("incoming_message") {
                    Some(Value::String(s)) => serde_json::from_str::<Value>(s).ok(),
                    Some(v) => Some(v.clone()),
                    None => None,
                };
                if let Some(oid) = incoming
                    .as_ref()
                    .and_then(|m| m.get("params"))
                    .and_then(|p| p.get("order_id"))
                    .and_then(Value::as_str)
                {
                    pending.remove(oid);
                } else {
                    return Err(format!("QFEX startup cancel failed: {err_val}"));
                }
            }
        }
        Ok(())
    })
    .await
}

struct QfexSession {
    config: QfexLiveConfig,
    rest: QfexRestClient,
    socket: Option<Socket>,
    tracker: QfexOrderTracker,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    recovery_limits: RecoveryLimits,
    session_start_unix_ts: u64,
}

impl QfexSession {
    async fn run(mut self) {
        loop {
            let end = self.run_connected().await;
            match end {
                SessionEnd::Shutdown => {
                    self.cancel_open_orders_best_effort().await;
                    return;
                }
                SessionEnd::Fatal { error, connected } => {
                    if connected {
                        self.cancel_open_orders_best_effort().await;
                    }
                    self.output.stop(error);
                    self.drain_after_fatal().await;
                    return;
                }
                SessionEnd::Disconnected(reason) => {
                    crate::events::connection_dropped(VENUE_NAME, &reason);
                    let started = Instant::now();
                    self.socket = None;
                    match self.recover().await {
                        Ok(()) => {
                            crate::events::connection_restored_at(
                                VENUE_NAME,
                                started.elapsed(),
                                &self
                                    .tracker
                                    .rules()
                                    .format_signed_lots(self.tracker.position_lots()),
                            );
                        }
                        Err(Interrupt::Shutdown) => {
                            self.cancel_open_orders_best_effort().await;
                            return;
                        }
                        Err(Interrupt::Lost(err)) => {
                            self.output
                                .stop(ExecutionError::new(format!("QFEX recovery failed: {err}")));
                            self.drain_after_fatal().await;
                            return;
                        }
                        Err(Interrupt::Failed(err)) => {
                            self.cancel_open_orders_best_effort().await;
                            self.output.stop(err);
                            self.drain_after_fatal().await;
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn run_connected(&mut self) -> SessionEnd {
        let mut ping = interval(PING_INTERVAL);
        ping.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut last_recv = Instant::now();

        loop {
            let Some(socket) = self.socket.as_mut() else {
                return disconnected("QFEX socket missing".to_string());
            };
            tokio::select! {
                biased;
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return SessionEnd::Shutdown;
                    };
                    if let Err(end) = self.handle_command(command).await {
                        return end;
                    }
                }
                frame = socket.next() => {
                    match read_frame(socket, frame, VENUE_NAME).await {
                        Ok(Some(text)) => {
                            last_recv = Instant::now();
                            if let Err(err) = self.handle_text(&text) {
                                return SessionEnd::Fatal { error: err, connected: true };
                            }
                        }
                        Ok(None) => {
                            last_recv = Instant::now();
                        }
                        Err(err) => return disconnected(err),
                    }
                }
                _ = ping.tick() => {
                    if last_recv.elapsed() > SILENCE_LIMIT {
                        return disconnected(format!(
                            "QFEX Trade WS silent for {}s",
                            SILENCE_LIMIT.as_secs()
                        ));
                    }
                    if let Some(socket) = self.socket.as_mut()
                        && let Err(err) = socket.send(Message::Ping(Vec::new().into())).await
                    {
                        return disconnected(format!("QFEX ping failed: {err}"));
                    }
                }
            }
        }
    }

    async fn handle_command(&mut self, command: WorkerCommand) -> Result<(), SessionEnd> {
        let local_ts = now_timestamp_ns();
        match command {
            WorkerCommand::Submit(req) => {
                let order_id = req.internal_order_id.clone();
                match self.tracker.prepare_submit(&req, local_ts) {
                    Ok(wire) => self.send_timed(vec![order_id], wire, local_ts).await,
                    Err(events) => {
                        self.output
                            .time(order_id, ActionLifecycleTimestamps::default());
                        self.output.emit_all(events);
                        Ok(())
                    }
                }
            }
            WorkerCommand::Replace(req) => {
                let child_id = req.submit.internal_order_id.clone();
                match self.tracker.prepare_replace(&req, local_ts) {
                    Ok(wire) => self.send_timed(vec![child_id], wire, local_ts).await,
                    Err(events) => {
                        self.output
                            .time(child_id, ActionLifecycleTimestamps::default());
                        self.output.emit_all(events);
                        Ok(())
                    }
                }
            }
            WorkerCommand::Cancel(req) => {
                let order_id = req.internal_order_id.clone();
                match self.tracker.prepare_cancel(&req, local_ts) {
                    Ok(wire) => self.send_timed(vec![order_id], wire, local_ts).await,
                    Err(events) => {
                        self.output
                            .time(order_id, ActionLifecycleTimestamps::default());
                        self.output.emit_all(events);
                        Ok(())
                    }
                }
            }
            WorkerCommand::CancelAll(requests) => {
                // QFEX `cancel_all_orders` is account-wide (no symbol filter),
                // so send one `cancel_order` per order on this instrument.
                let mut iter = requests.into_iter();
                while let Some(req) = iter.next() {
                    let order_id = req.internal_order_id.clone();
                    match self.tracker.prepare_cancel(&req, local_ts) {
                        Ok(wire) => {
                            if let Err(end) = self.send_timed(vec![order_id], wire, local_ts).await
                            {
                                // Time and reject every remaining request in the batch so
                                // no deferred action record is ever stranded.
                                let reject_ts = now_timestamp_ns();
                                let reason = RejectReason::NotSent(
                                    "QFEX disconnected during CancelAll".to_string(),
                                );
                                for rem in iter {
                                    let rem_id = rem.internal_order_id.clone();
                                    self.output
                                        .time(rem_id.clone(), ActionLifecycleTimestamps::default());
                                    self.output.emit_all(vec![crate::worker::VenueEvent::local(
                                        monte_execution::OrderEvent::CancelRejected {
                                            timestamp: reject_ts,
                                            internal_order_id: rem_id,
                                            reason: reason.clone(),
                                            transaction_hash: None,
                                        },
                                    )]);
                                }
                                return Err(end);
                            }
                        }
                        Err(events) => {
                            self.output
                                .time(order_id, ActionLifecycleTimestamps::default());
                            self.output.emit_all(events);
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// Send `wire` for `order_ids`, taken from the strategy at `received`.
    async fn send_timed(
        &mut self,
        order_ids: Vec<monte_core::InternalOrderId>,
        wire: Value,
        received: Timestamp,
    ) -> Result<(), SessionEnd> {
        let text = wire.to_string();
        let send_start_ts = now_timestamp_ns();
        let send_res = match self.socket.as_mut() {
            Some(socket) => send_text(socket, text).await,
            None => Err("QFEX socket not connected".to_string()),
        };
        let send_done_ts = now_timestamp_ns();
        let timing = ActionLifecycleTimestamps {
            worker_receive_ts: Some(received),
            send_start_ts: Some(send_start_ts),
            send_done_ts: Some(send_done_ts),
            ..ActionLifecycleTimestamps::default()
        };
        for id in order_ids {
            self.output.time(id, timing);
        }
        send_res.map_err(|err| disconnected(format!("QFEX send failed: {err}")))
    }

    fn handle_text(&mut self, text: &str) -> Result<(), ExecutionError> {
        let msg: Value = serde_json::from_str(text)
            .map_err(|err| ExecutionError::new(format!("QFEX invalid JSON ({err}): {text}")))?;
        let local_ts = now_timestamp_ns();

        if let Some(order_val) = msg.get("order_response") {
            let resp: QfexOrderResponse = serde_json::from_value(order_val.clone())
                .map_err(|err| ExecutionError::new(format!("bad QFEX order_response: {err}")))?;
            if resp.status == "USER_IN_LIQUIDATION" {
                return Err(ExecutionError::new(
                    "QFEX reported USER_IN_LIQUIDATION on order_response",
                ));
            }
            let events = self.tracker.on_order_response(&resp, local_ts)?;
            if !events.is_empty() {
                self.output.emit_all(events);
            }
            return Ok(());
        }

        if let Some(fill_val) = msg.get("fill_response") {
            let fill: QfexFillResponse = serde_json::from_value(fill_val.clone())
                .map_err(|err| ExecutionError::new(format!("bad QFEX fill_response: {err}")))?;
            let events = self.tracker.on_fill(&fill, local_ts)?;
            if !events.is_empty() {
                self.output.emit_all(events);
            }
            return Ok(());
        }

        let err_val = msg.get("err").or_else(|| {
            matches!(
                msg.get("type").and_then(Value::as_str),
                Some("Err" | "error")
            )
            .then_some(&msg)
        });
        if let Some(err_val) = err_val {
            let err: QfexErrResponse = serde_json::from_value(err_val.clone())
                .map_err(|e| ExecutionError::new(format!("bad QFEX err frame: {e}")))?;
            let events = self.tracker.on_err_response(&err, local_ts);
            if !events.is_empty() {
                self.output.emit_all(events);
            }
            return Ok(());
        }

        // Ignore position_response, balance_response, ack, subscribed, etc.
        Ok(())
    }

    async fn cancel_open_orders_best_effort(&mut self) {
        if !self.tracker.has_open_orders() {
            return;
        }
        let open = self.tracker.open_orders();
        let Some(socket) = self.socket.as_mut() else {
            crate::events::order_left_resting(VENUE_NAME, "not connected");
            return;
        };
        for (_, venue_id, cloid) in open {
            let (id, id_type) = match venue_id {
                Some(vid) => (vid, "order_id"),
                None => (cloid, "client_order_id"),
            };
            let wire = self.tracker.build_cancel_wire(&id, id_type);
            if let Err(err) = send_text(socket, wire.to_string()).await {
                crate::events::order_left_resting(VENUE_NAME, format_args!("{id}: {err}"));
                break;
            }
        }
    }

    async fn drain_after_fatal(&mut self) {
        while let Some(command) = self.commands.recv().await {
            let reason = RejectReason::NotSent("QFEX venue in fatal state".to_string());
            let now = now_timestamp_ns();
            for id in command.internal_order_ids() {
                self.output
                    .time(id.clone(), ActionLifecycleTimestamps::default());
            }
            self.output.emit_all(command.rejected(now, reason));
        }
    }
}
