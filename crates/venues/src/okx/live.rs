//! OKX order entry (spot and perpetual swaps) over the private WebSocket, on
//! an `okx-oe` worker thread.
//!
//! Startup reads the instrument from `/api/v5/public/instruments`, checks that
//! the configured instrument ID and tick fit it, checks `net_mode` for perps,
//! cancels resting orders through [`crate::resting_at_startup`] (refusing to
//! start if another instrument has open orders), sets cross-margin leverage
//! for perps, reads the starting position (perps) or base balance (spot), and
//! opens the authenticated private WebSocket subscribed to the `orders`
//! channel.
//!
//! Requests are batched up to 20 per WebSocket message (`batch-cancel-orders`,
//! `batch-amend-orders`, `batch-orders`), with `send_start_ts` / `send_done_ts`
//! recorded around each socket write and [`UntimedRequests`] ensuring every
//! request is timed whether sent or refused locally. Startup also arms OKX's
//! `cancel-all-after` dead-man switch, refreshes it on the heartbeat loop, and
//! disarms it only after a clean sweep.

mod recovery;

use super::orders::{CancelAction, MAX_BATCH_SIZE, OkxOrders};
use super::signing::{OkxCredentials, rest_timestamp_now, ws_timestamp_now};
use super::units::OrderUnits;
use super::{Instruments, MarketDefinition, MarketId, MarketKind, resolve};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, fatal as session_fatal, next_json, read_frame,
    send_json, send_text, spawn_session_with, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::StreamExt;
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, OrderEvent};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, sleep};

const VENUE: &str = "OKX";

/// Bounds each REST call and each step of the WebSocket handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// Total startup budget.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// OKX closes a silent WebSocket after 30 s, and the dead-man switch fires
/// after `DEAD_MAN_SWITCH_TIMEOUT_SECS`; ping and refresh well inside both.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
/// Venue-side `cancel-all-after` dead-man switch horizon in seconds (OKX
/// accepts `0` to disable or `[10, 120]`). Refreshed every `HEARTBEAT_INTERVAL`.
pub(super) const DEAD_MAN_SWITCH_TIMEOUT_SECS: u64 = 30;
/// Bounds each periodic dead-man switch refresh so a hung HTTP call surfaces
/// well before `DEAD_MAN_SWITCH_TIMEOUT_SECS` fires on the exchange.
const DEAD_MAN_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);
/// No frame (including `"pong"`) for this long means the connection is dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(50);

type DeadManRefreshFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// Everything the worker needs to trade one OKX spot pair or perpetual swap.
#[derive(Clone, Debug)]
pub struct OkxLiveConfig {
    pub instrument: InstrumentId,
    /// OKX instrument ID, e.g. `BTC-USDT` or `BTC-USDT-SWAP`.
    pub inst_id: String,
    pub tick_size: f64,
    pub rest_url: String,
    pub websocket_url: String,
    pub credentials: OkxCredentials,
    /// Cross-margin leverage for perps; `None` for spot.
    pub leverage: Option<u32>,
}

/// Metadata returned to the runtime at startup once the venue connects.
#[derive(Clone, Debug)]
pub struct OkxStartupInfo {
    pub definition: MarketDefinition,
    pub base_lot_step: f64,
    pub min_base_quantity: f64,
    /// OKX account / sub-account `uid` from `/api/v5/account/config`.
    pub account_uid: String,
}

/// Read the OKX account / sub-account `uid` from `/api/v5/account/config`
/// before startup mutates the account (cancelling resting orders or setting
/// leverage), so the runtime can claim the account lock first.
pub fn fetch_okx_account_uid(
    rest_url: &str,
    credentials: &OkxCredentials,
) -> Result<String, ExecutionError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| ExecutionError::new(format!("OKX runtime init failed: {error}")))?;
    let rest = OkxRestClient::new(rest_url, credentials.clone()).map_err(ExecutionError::new)?;
    let (uid, _) = runtime
        .block_on(rest.account_config())
        .map_err(ExecutionError::new)?;
    uid.ok_or_else(|| {
        ExecutionError::new("OKX /api/v5/account/config response missing account uid")
    })
}

/// Check the account, open the session, and start the `okx-oe` worker.
pub fn connect_okx_live_venue(
    config: OkxLiveConfig,
) -> Result<(WorkerVenue, OkxStartupInfo), ExecutionError> {
    spawn_live_venue_with_heartbeat(config, RecoveryLimits::default(), HEARTBEAT_INTERVAL)
}

#[cfg(test)]
pub(crate) fn spawn_live_venue_with(
    config: OkxLiveConfig,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, OkxStartupInfo), ExecutionError> {
    spawn_live_venue_with_heartbeat(config, limits, HEARTBEAT_INTERVAL)
}

pub(crate) fn spawn_live_venue_with_heartbeat(
    config: OkxLiveConfig,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
) -> Result<(WorkerVenue, OkxStartupInfo), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "okx-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(
                runtime,
                config,
                limits,
                heartbeat_interval,
                command_rx,
                output,
            )
            .map(|(info, session)| (info, session.run()))
        },
    )
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: OkxLiveConfig,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(OkxStartupInfo, Session), String> {
    let kind = MarketKind::of(&config.inst_id);
    match (kind, config.leverage) {
        (MarketKind::Perp, None) => {
            return Err("OKX perpetual requires leverage".to_owned());
        }
        (MarketKind::Spot, Some(_)) => {
            return Err("OKX spot does not take leverage".to_owned());
        }
        _ => {}
    }

    let rest = OkxRestClient::new(&config.rest_url, config.credentials.clone())?;
    let (definition, units) = runtime.block_on(rest.resolve_instrument(&config))?;
    units.check_tick_size(config.tick_size)?;

    let (account_uid, pos_mode) = runtime.block_on(rest.account_config())?;
    let account_uid = account_uid
        .ok_or_else(|| "OKX /api/v5/account/config response missing account uid".to_owned())?;
    if let (MarketKind::Perp, Some(leverage)) = (kind, config.leverage) {
        if let Some(max_lever) = units.max_leverage() {
            if leverage == 0 || leverage > max_lever {
                return Err(format!(
                    "configured leverage {leverage} exceeds OKX {} max leverage {max_lever}",
                    config.inst_id
                ));
            }
        }
        if pos_mode != "net_mode" {
            return Err(format!(
                "OKX account posMode is {pos_mode:?}; net_mode is required for perpetual trading"
            ));
        }
    }

    cancel_resting_at_startup(
        &mut RestingOkxOrders {
            runtime,
            rest: &rest,
            inst_id: &config.inst_id,
        },
        VENUE,
    )
    .map_err(|error| error.message().to_owned())?;

    let mut orders = OkxOrders::new(config.instrument.clone(), units, now_timestamp_ns());
    let socket = runtime.block_on(async {
        if let (MarketKind::Perp, Some(leverage)) = (kind, config.leverage) {
            rest.set_leverage(&config.inst_id, leverage).await?;
            let pos_lots = rest.position_lots(orders.units()).await?;
            orders.set_position_lots(pos_lots);
        } else {
            let base_bal = rest.base_balance(orders.units().base()).await?;
            orders.set_base_balance(base_bal);
        }
        let socket = open_session(
            &config.websocket_url,
            &config.credentials,
            kind,
            &config.inst_id,
        )
        .await?;
        rest.cancel_all_after(DEAD_MAN_SWITCH_TIMEOUT_SECS)
            .await
            .map_err(|error| format!("cannot arm OKX dead-man switch: {error}"))?;
        Ok::<Socket, String>(socket)
    })?;

    let info = OkxStartupInfo {
        definition,
        base_lot_step: orders.units().base_lot_step(),
        min_base_quantity: orders.units().min_base_quantity(),
        account_uid,
    };
    let session = Session {
        websocket_url: config.websocket_url,
        credentials: config.credentials,
        rest,
        limits,
        heartbeat_interval,
        dms_refresh: None,
        orders,
        socket,
        commands,
        output,
        untimed: UntimedRequests::default(),
        last_frame: Instant::now(),
    };
    Ok((info, session))
}

struct Session {
    websocket_url: String,
    credentials: OkxCredentials,
    rest: OkxRestClient,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
    dms_refresh: Option<DeadManRefreshFuture>,
    orders: OkxOrders,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
    last_frame: Instant,
}

impl Session {
    async fn run(mut self) {
        let mut end = self.trade().await;
        while let SessionEnd::Disconnected(reason) = end {
            end = match self.recover(reason).await {
                Ok(()) => self.trade().await,
                Err(end) => end,
            };
        }
        match end {
            SessionEnd::Disconnected(_) => unreachable!("recovered above"),
            SessionEnd::Shutdown => {
                let clean = if self.orders.has_open_orders() {
                    self.cancel_everything(true).await
                } else {
                    true
                };
                if clean {
                    self.disarm_dead_man_switch().await;
                }
                let _ = self.socket.close(None).await;
            }
            SessionEnd::Fatal { error, connected } => {
                eprintln!("OKX venue stopping: {error}");
                self.output.stop(error);
                self.untimed.drain(&self.output);
                let clean = self.cancel_everything(connected).await;
                if clean {
                    self.disarm_dead_man_switch().await;
                }
                crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output)
                    .await;
            }
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval_at(
            Instant::now() + self.heartbeat_interval,
            self.heartbeat_interval,
        );
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            if let Err(end) = self.flush().await {
                return end;
            }
            let orders = &self.orders;
            self.untimed.settle(&self.output, |id| orders.is_queued(id));

            let silence_deadline = self.last_frame + SILENCE_LIMIT;
            tokio::select! {
                biased;
                frame = self.socket.next() => {
                    match read_frame(&mut self.socket, frame, VENUE).await {
                        Ok(Some(text)) => {
                            self.last_frame = Instant::now();
                            if text.as_str() == "pong" {
                                continue;
                            }
                            let parsed: Value = match serde_json::from_str(&text) {
                                Ok(v) => v,
                                Err(error) => {
                                    return session_fatal(ExecutionError::new(format!(
                                        "OKX sent invalid JSON ({error}): {text}"
                                    )));
                                }
                            };
                            match self.orders.on_message(&parsed, now_timestamp_ns()) {
                                Ok(events) => {
                                    if !events.is_empty() {
                                        self.output.emit_all(events);
                                    }
                                    if let Some(reason) = self.orders.take_needs_recovery() {
                                        return disconnected(reason);
                                    }
                                }
                                Err(error) => {
                                    return SessionEnd::Fatal {
                                        error,
                                        connected: true,
                                    };
                                }
                            }
                        }
                        Ok(None) => {
                            self.last_frame = Instant::now();
                        }
                        Err(reason) => return disconnected(reason),
                    }
                }
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return SessionEnd::Shutdown;
                    };
                    self.handle_command(command);
                    // Drain any immediately ready commands so they batch into
                    // one WebSocket frame.
                    while let Ok(more) = self.commands.try_recv() {
                        self.handle_command(more);
                    }
                }
                result = async { self.dms_refresh.as_mut().unwrap().await }, if self.dms_refresh.is_some() => {
                    self.dms_refresh = None;
                    if let Err(error) = result {
                        return disconnected(format!(
                            "OKX dead-man switch refresh failed: {error}"
                        ));
                    }
                }
                _ = heartbeat.tick() => {
                    if let Err(error) = send_text(&mut self.socket, "ping").await {
                        return disconnected(format!("OKX ping failed: {error}"));
                    }
                    if self.dms_refresh.is_some() {
                        return disconnected(
                            "OKX dead-man switch refresh did not finish before next heartbeat"
                                .to_owned(),
                        );
                    }
                    let rest = self.rest.clone();
                    self.dms_refresh = Some(Box::pin(async move {
                        within(
                            DEAD_MAN_REFRESH_TIMEOUT,
                            "OKX dead-man switch refresh",
                            async move {
                                rest.cancel_all_after(DEAD_MAN_SWITCH_TIMEOUT_SECS).await
                            },
                        )
                        .await
                    }));
                }
                _ = sleep(silence_deadline.saturating_duration_since(Instant::now())) => {
                    return disconnected(format!(
                        "OKX websocket silent for {} s",
                        SILENCE_LIMIT.as_secs()
                    ));
                }
            }
        }
    }

    fn handle_command(&mut self, command: WorkerCommand) {
        self.untimed.take(&command);
        let now = now_timestamp_ns();
        match command {
            WorkerCommand::Submit(request) => {
                let id = request.internal_order_id.clone();
                if let Err(reason) = self.orders.queue_submit(request) {
                    self.output.emit(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: id,
                        reason,
                        transaction_hash: None,
                    });
                }
            }
            WorkerCommand::Replace(request) => {
                if let Err(events) = self.orders.queue_replace(request, now) {
                    self.output.emit_all(events);
                }
            }
            WorkerCommand::Cancel(request) => {
                self.handle_cancel(&request, now);
            }
            WorkerCommand::CancelAll(requests) => {
                for request in &requests {
                    self.handle_cancel(request, now);
                }
            }
        }
    }

    fn handle_cancel(&mut self, request: &monte_execution::CancelOrderRequest, now: u64) {
        let mut extra = Vec::new();
        match self.orders.queue_cancel(request, now, &mut extra) {
            CancelAction::Queued | CancelAction::Deferred => {
                if !extra.is_empty() {
                    self.output.emit_all(extra);
                }
            }
            CancelAction::CancelledLocally(_) => {
                extra.push(
                    OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id: request.internal_order_id.clone(),
                        transaction_hash: None,
                    }
                    .into(),
                );
                self.output.emit_all(extra);
            }
            CancelAction::Refused(reason) => {
                extra.push(
                    OrderEvent::CancelRejected {
                        timestamp: now,
                        internal_order_id: request.internal_order_id.clone(),
                        reason,
                        transaction_hash: None,
                    }
                    .into(),
                );
                self.output.emit_all(extra);
            }
        }
    }

    async fn flush(&mut self) -> Result<(), SessionEnd> {
        while let Some(post) = self.orders.next_post() {
            let start = now_timestamp_ns();
            let result = send_text(&mut self.socket, post.text).await;
            let done = result.is_ok().then(now_timestamp_ns);
            self.untimed.sent(&self.output, &post.requests, start, done);
            if let Err(error) = result {
                return Err(disconnected(format!("OKX send failed: {error}")));
            }
        }
        Ok(())
    }

    /// Cancel open orders on the socket and sweep pending orders over REST.
    /// Returns `true` when the REST sweep confirmed no orders remain resting.
    async fn cancel_everything(&mut self, connected: bool) -> bool {
        if connected {
            for post in self.orders.cancel_all_posts() {
                if let Err(error) = send_text(&mut self.socket, post).await {
                    eprintln!("{VENUE} cancel_everything WS send failed: {error}");
                }
            }
        }
        let inst_id = self.orders.units().inst_id().to_owned();
        match self.rest.pending_orders_for(&inst_id).await {
            Ok(pending) if !pending.is_empty() => {
                if let Err(error) = self.rest.cancel_batch_by_ord_id(&inst_id, &pending).await {
                    eprintln!("{VENUE} cancel_everything REST sweep failed: {error}");
                    return false;
                }
                true
            }
            Ok(_) => true,
            Err(error) => {
                eprintln!("{VENUE} cancel_everything pending orders read failed: {error}");
                false
            }
        }
    }

    /// Drain any in-flight refresh future (bounded by `DEAD_MAN_REFRESH_TIMEOUT`)
    /// so it cannot race with a subsequent disarm or re-arm.
    pub(super) async fn drain_dead_man_refresh(&mut self) {
        if let Some(refresh) = self.dms_refresh.take() {
            let _ = refresh.await;
        }
    }

    /// Disarm OKX's `cancel-all-after` dead-man switch (`timeOut: "0"`) after
    /// a clean sweep.
    async fn disarm_dead_man_switch(&mut self) {
        self.drain_dead_man_refresh().await;
        if let Err(error) = self.rest.cancel_all_after(0).await {
            eprintln!("{VENUE} could not disarm dead-man switch: {error}");
        }
    }
}

/// Open an authenticated OKX private WebSocket and subscribe to `orders`.
pub(super) async fn open_session(
    websocket_url: &str,
    credentials: &OkxCredentials,
    kind: MarketKind,
    inst_id: &str,
) -> Result<Socket, String> {
    let mut socket = connect(websocket_url).await?;
    let login = credentials.ws_login_message(&ws_timestamp_now());
    within(
        HANDSHAKE_TIMEOUT,
        "OKX login send",
        send_json(&mut socket, &login),
    )
    .await?;
    let reply = within(
        HANDSHAKE_TIMEOUT,
        "OKX login reply",
        next_json(&mut socket, VENUE),
    )
    .await?;
    if reply["event"].as_str() != Some("login") || reply["code"].as_str() != Some("0") {
        return Err(format!("OKX login refused: {reply}"));
    }

    let subscribe = json!({
        "op": "subscribe",
        "args": [{
            "channel": "orders",
            "instType": kind.inst_type(),
            "instId": inst_id,
        }]
    });
    within(
        HANDSHAKE_TIMEOUT,
        "OKX orders subscribe send",
        send_json(&mut socket, &subscribe),
    )
    .await?;
    let sub_reply = within(
        HANDSHAKE_TIMEOUT,
        "OKX orders subscribe reply",
        next_json(&mut socket, VENUE),
    )
    .await?;
    if sub_reply["event"].as_str() != Some("subscribe") {
        return Err(format!("OKX orders subscribe refused: {sub_reply}"));
    }
    Ok(socket)
}

/// Authenticated OKX v5 REST client for startup, recovery, and shutdown sweeps.
#[derive(Clone)]
pub(crate) struct OkxRestClient {
    http: reqwest::Client,
    base_url: String,
    credentials: OkxCredentials,
}

impl OkxRestClient {
    pub(crate) fn new(base_url: &str, credentials: OkxCredentials) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(HANDSHAKE_TIMEOUT)
            .build()
            .map_err(|e| format!("cannot build OKX HTTP client: {e}"))?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            credentials,
        })
    }

    /// Send a signed OKX REST request and return the parsed JSON envelope
    /// without checking OKX's `code` field.
    async fn send_private(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
        what: &str,
    ) -> Result<Value, String> {
        let url = format!("{}{path}", self.base_url);
        let ts = rest_timestamp_now();
        let body_str = body.unwrap_or("");
        let headers = self.credentials.rest_headers(&ts, method, path, body_str);
        let mut req = match method {
            "POST" => self
                .http
                .post(&url)
                .header("content-type", "application/json")
                .body(body_str.to_owned()),
            _ => self.http.get(&url),
        };
        for (name, value) in headers {
            req = req.header(name, value);
        }
        let response = req.send().await.map_err(|e| format!("{what}: {e}"))?;
        let status = response.status();
        let text = response.text().await.map_err(|e| format!("{what}: {e}"))?;
        if !status.is_success() {
            return Err(format!("{what} HTTP {status}: {text}"));
        }
        serde_json::from_str(&text).map_err(|e| format!("{what}: invalid JSON ({e}): {text}"))
    }

    async fn get_private(&self, path: &str, what: &str) -> Result<Value, String> {
        let value = self.send_private("GET", path, None, what).await?;
        check_okx_code(&value, what)?;
        Ok(value)
    }

    async fn post_private(&self, path: &str, body: &Value, what: &str) -> Result<Value, String> {
        let body_str = body.to_string();
        let value = self
            .send_private("POST", path, Some(&body_str), what)
            .await?;
        check_okx_code(&value, what)?;
        Ok(value)
    }

    async fn resolve_instrument(
        &self,
        config: &OkxLiveConfig,
    ) -> Result<(MarketDefinition, OrderUnits), String> {
        let kind = MarketKind::of(&config.inst_id);
        let url = format!(
            "{}/api/v5/public/instruments?instType={}&instId={}",
            self.base_url,
            kind.inst_type(),
            config.inst_id
        );
        let mut req = self.http.get(&url);
        if self.credentials.simulated {
            req = req.header("x-simulated-trading", "1");
        }
        let response = req
            .send()
            .await
            .map_err(|e| format!("OKX instruments lookup failed: {e}"))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|e| format!("OKX instruments body failed: {e}"))?;
        if !status.is_success() {
            return Err(format!("OKX instruments HTTP {status}: {text}"));
        }
        let parsed: Instruments = serde_json::from_str(&text)
            .map_err(|e| format!("OKX instruments invalid JSON ({e}): {text}"))?;
        if parsed.code != "0" {
            return Err(format!(
                "OKX instruments refused ({}): {}",
                parsed.code, parsed.msg
            ));
        }
        let inst = parsed
            .data
            .iter()
            .find(|i| i.inst_id == config.inst_id)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "OKX lists no {} instrument {}",
                    kind.inst_type(),
                    config.inst_id
                )
            })?;
        let listed = BTreeMap::from([(kind, parsed.data)]);
        let definitions = resolve(
            &[MarketId {
                inst_id: config.inst_id.clone(),
            }],
            &listed,
        )?;
        let definition = definitions.into_iter().next().unwrap();
        if definition.instrument != config.instrument.as_str() {
            return Err(format!(
                "OKX {} resolves to {}, not configured {}",
                config.inst_id, definition.instrument, config.instrument
            ));
        }
        let units = OrderUnits::from_instrument(&definition, &inst)?;
        Ok((definition, units))
    }

    async fn account_config(&self) -> Result<(Option<String>, String), String> {
        let value = self
            .get_private("/api/v5/account/config", "OKX account config")
            .await?;
        let row = value["data"].as_array().and_then(|arr| arr.first());
        let uid = row
            .and_then(|r| r["uid"].as_str())
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned);
        let pos_mode = row
            .and_then(|r| r["posMode"].as_str())
            .unwrap_or("")
            .to_owned();
        Ok((uid, pos_mode))
    }

    async fn set_leverage(&self, inst_id: &str, leverage: u32) -> Result<(), String> {
        let body = json!({
            "instId": inst_id,
            "lever": leverage.to_string(),
            "mgnMode": "cross",
        });
        self.post_private("/api/v5/account/set-leverage", &body, "OKX set leverage")
            .await?;
        Ok(())
    }

    /// Arm (`10..=120`) or disarm (`0`) OKX's `cancel-all-after` dead-man
    /// switch.
    pub(super) async fn cancel_all_after(&self, timeout_secs: u64) -> Result<(), String> {
        let body = json!({
            "timeOut": timeout_secs.to_string(),
        });
        self.post_private(
            "/api/v5/trade/cancel-all-after",
            &body,
            "OKX cancel-all-after",
        )
        .await?;
        Ok(())
    }

    /// Paginate an OKX list endpoint (`orders-pending`, `trade/fills`) using
    /// its `after` cursor (100 items per page, bounded to 50 pages).
    async fn get_paginated(
        &self,
        base_path: &str,
        cursor_field: &str,
        what: &str,
    ) -> Result<Vec<Value>, String> {
        const PAGE_LIMIT: usize = 100;
        const MAX_PAGES: usize = 50;
        let sep = if base_path.contains('?') { '&' } else { '?' };
        let mut all = Vec::new();
        let mut after: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let path = match &after {
                Some(cursor) => format!("{base_path}{sep}limit={PAGE_LIMIT}&after={cursor}"),
                None => format!("{base_path}{sep}limit={PAGE_LIMIT}"),
            };
            let value = self.get_private(&path, what).await?;
            let rows = value["data"]
                .as_array()
                .ok_or_else(|| format!("{what} missing data array"))?;
            let count = rows.len();
            let next_cursor = rows
                .last()
                .and_then(|row| row[cursor_field].as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            all.extend(rows.iter().cloned());
            if count < PAGE_LIMIT || next_cursor.is_none() || next_cursor == after {
                break;
            }
            after = next_cursor;
        }
        Ok(all)
    }

    /// List ALL pending orders on the account (across all instruments).
    async fn all_pending_orders(&self) -> Result<Vec<(String, String)>, String> {
        let rows = self
            .get_paginated(
                "/api/v5/trade/orders-pending",
                "ordId",
                "OKX pending orders",
            )
            .await?;
        Ok(rows
            .iter()
            .filter_map(|row| {
                Some((
                    row["instId"].as_str()?.to_owned(),
                    row["ordId"].as_str()?.to_owned(),
                ))
            })
            .collect())
    }

    async fn pending_orders_for(&self, inst_id: &str) -> Result<Vec<String>, String> {
        let path = format!("/api/v5/trade/orders-pending?instId={inst_id}");
        let rows = self
            .get_paginated(&path, "ordId", "OKX pending orders")
            .await?;
        rows.iter()
            .map(|row| {
                row["ordId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| "OKX pending order missing ordId".to_owned())
            })
            .collect()
    }

    /// Cancel orders by `ordId` in chunks of 20. Tolerates OKX `code: "1"`
    /// when individual items were already filled/cancelled (`51400`/`51401`/`51402`).
    pub(super) async fn cancel_batch_by_ord_id(
        &self,
        inst_id: &str,
        ord_ids: &[String],
    ) -> Result<(), String> {
        let mut first_error: Option<String> = None;
        for chunk in ord_ids.chunks(MAX_BATCH_SIZE) {
            let body: Vec<Value> = chunk
                .iter()
                .map(|ord_id| json!({"instId": inst_id, "ordId": ord_id}))
                .collect();
            let body_str = Value::Array(body).to_string();
            let resp = match self
                .send_private(
                    "POST",
                    "/api/v5/trade/cancel-batch-orders",
                    Some(&body_str),
                    "OKX cancel batch orders",
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    first_error.get_or_insert(e);
                    continue;
                }
            };
            let top_code = resp["code"].as_str().unwrap_or("");
            if top_code == "0" {
                continue;
            }
            // Check per-item `sCode`: tolerate `0` and already-gone (`51400`/`51401`/`51402`).
            if let Some(items) = resp["data"].as_array().filter(|a| !a.is_empty()) {
                for item in items {
                    let s_code = item["sCode"].as_str().unwrap_or(top_code);
                    if !matches!(s_code, "0" | "51400" | "51401" | "51402") {
                        let s_msg = item["sMsg"].as_str().unwrap_or("");
                        first_error.get_or_insert_with(|| {
                            format!("OKX cancel batch orders refused ({s_code}): {s_msg}")
                        });
                    }
                }
            } else {
                let top_msg = resp["msg"].as_str().unwrap_or("");
                first_error.get_or_insert_with(|| {
                    format!("OKX cancel batch orders refused ({top_code}): {top_msg}")
                });
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    pub(super) async fn cancel_batch_by_cl_ord_id(
        &self,
        inst_id: &str,
        cl_ord_ids: &[String],
    ) -> Result<(), String> {
        for chunk in cl_ord_ids.chunks(MAX_BATCH_SIZE) {
            let body: Vec<Value> = chunk
                .iter()
                .map(|cl_ord_id| json!({"instId": inst_id, "clOrdId": cl_ord_id}))
                .collect();
            let body_str = Value::Array(body).to_string();
            // OKX returns code "1" if some orders in the batch are already
            // gone (51400); ignore per-order not-found during recovery/sweep.
            let _ = self
                .send_private(
                    "POST",
                    "/api/v5/trade/cancel-batch-orders",
                    Some(&body_str),
                    "OKX cancel batch orders",
                )
                .await?;
        }
        Ok(())
    }

    /// Query a single order's status by `clOrdId`. Returns `Ok(None)` if OKX
    /// says the order does not exist (`51603`).
    pub(super) async fn order_status(
        &self,
        inst_id: &str,
        cl_ord_id: &str,
    ) -> Result<Option<Value>, String> {
        let path = format!("/api/v5/trade/order?instId={inst_id}&clOrdId={cl_ord_id}");
        let value = self
            .send_private("GET", &path, None, "OKX order status")
            .await?;
        if value["code"].as_str() == Some("51603") {
            return Ok(None);
        }
        check_okx_code(&value, "OKX order status")?;
        Ok(value["data"]
            .as_array()
            .and_then(|arr| arr.first())
            .cloned())
    }

    pub(super) async fn fills_for_order(
        &self,
        inst_id: &str,
        ord_id: &str,
    ) -> Result<Vec<Value>, String> {
        let path = format!("/api/v5/trade/fills?instId={inst_id}&ordId={ord_id}");
        self.get_paginated(&path, "billId", "OKX order fills").await
    }

    pub(super) async fn position_lots(&self, units: &OrderUnits) -> Result<i128, String> {
        let path = format!("/api/v5/account/positions?instId={}", units.inst_id());
        let value = self.get_private(&path, "OKX positions").await?;
        let rows = value["data"]
            .as_array()
            .ok_or_else(|| "OKX positions missing data array".to_owned())?;
        let mut total: i128 = 0;
        for row in rows {
            if row["instId"].as_str() != Some(units.inst_id()) {
                continue;
            }
            let pos_str = row["pos"].as_str().unwrap_or("0");
            total += units.parse_wire_signed_lots(pos_str)?;
        }
        Ok(total)
    }

    pub(super) async fn base_balance(&self, base_ccy: &str) -> Result<f64, String> {
        let path = format!("/api/v5/account/balance?ccy={base_ccy}");
        let value = self.get_private(&path, "OKX balance").await?;
        let raw = super::extract_ccy_balance(&value, base_ccy).unwrap_or("0");
        raw.parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .ok_or_else(|| format!("invalid OKX balance {raw:?} for {base_ccy}"))
    }
}

fn check_okx_code(value: &Value, what: &str) -> Result<(), String> {
    let code = value["code"].as_str().unwrap_or("");
    if code != "0" {
        let msg = value["msg"].as_str().unwrap_or("");
        return Err(format!("{what} refused ({code}): {msg}"));
    }
    Ok(())
}

struct RestingOkxOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a OkxRestClient,
    inst_id: &'a str,
}

impl RestingAtStartup for RestingOkxOrders<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        let all = self
            .runtime
            .block_on(self.rest.all_pending_orders())
            .map_err(ExecutionError::new)?;
        let mut own = Vec::new();
        let mut other_market = None;
        for (inst_id, ord_id) in all {
            if inst_id != self.inst_id {
                if other_market.is_none() {
                    other_market = Some(ExecutionError::new(format!(
                        "OKX account has resting order {ord_id} on another instrument {inst_id} \
                         (configured {})",
                        self.inst_id
                    )));
                }
                continue;
            }
            own.push(ord_id);
        }
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[String]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(self.rest.cancel_batch_by_ord_id(self.inst_id, orders))
            .map_err(ExecutionError::new)
    }
}
