//! Travix live order entry on a dedicated `travix-oe` worker thread.
//!
//! Startup:
//! 1. Validates the configured instrument and tick size against Travix's
//!    `MarketDefinition`.
//! 2. Authenticates via EVM wallet login (`POST /api/v1/auth/nonce` + EIP-191
//!    `personal_sign` + `POST /api/v1/auth/connect`) -> Bearer JWT.
//! 3. Cancels any resting orders on our market via [`cancel_resting_at_startup`]
//!    and refuses to start if an order rests in another market.
//! 4. Reads the starting position from `GET /api/v1/position` and seeds
//!    pre-existing trades from `GET /api/v1/order/trades`.
//! 5. Opens the private WebSocket (`wss://.../ws`), sends
//!    `{"type": "auth", "token": "<jwt>"}`, and waits for `authenticated`.
//!
//! Main loop:
//! - Handles `WorkerCommand`s (`Submit`, `Cancel`, `Replace` -> rejected as
//!   unsupported, `CancelAll` -> per-order cancels). Requests go out
//!   concurrently, so replies and private updates can arrive in any order.
//! - Times every request with `WorkerOutput::time` (`send_start_ts` just
//!   before each HTTP send; `send_done_ts` stays empty, since the client
//!   returns only with the reply; default timing for locally refused or
//!   dropped commands) and tracks all queued requests via `UntimedRequests`.
//! - Receives real-time `v1_orders/<user_id>` and `v1_positions/<user_id>`
//!   frames on the private WebSocket, syncing exact fill IDs and fees from
//!   `GET /api/v1/order/trades` on fill notifications, without holding up
//!   requests. A trade REST does not list yet is read again briefly.
//! - Recovers a lost or silent connection (or expired JWT) by re-logging in,
//!   reconnecting the private WebSocket, and reconciling open orders, fills,
//!   and position via `RecoveryManager`.
//! - Waits for requests in flight before recovering or stopping, so none can
//!   take effect unseen.
//! - Cancels every open order on shutdown or on a fatal error.

use super::MarketDefinition;
use super::orders::recovery::Recovery;
use super::orders::{TravixOrders, WsOrderUpdate, WsPositionUpdate};
use super::requests::{DEFAULT_MAX_IN_FLIGHT, TradeReads, WriteDone, WriteKind, Writes};
use super::rest::{AuthSession, RestClient, UserTradeRecord, net_position_for_pair};
use super::signing::TravixSigner;
use super::units::MarketUnits;
use crate::events::Attempt;
use crate::live_session::{Interrupt, reject_command_during_recovery};
use crate::live_session::{
    RecoveryLimits, SessionEnd, Socket, connect, disconnected, drain_commands_during_recovery,
    fatal, next_json, read_frame, retry_until_or_shutdown, send_json, spawn_session,
    wait_poll_commands, within,
};
use crate::recovery::{Reply, Step};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{FutureExt, StreamExt};
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, RejectReason};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::task::JoinError;
use tokio::time::Instant;

const VENUE: &str = "Travix";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);
const SILENCE_LIMIT: Duration = Duration::from_secs(60);
/// Default leverage when neither config nor venue specifies one.
const DEFAULT_LEVERAGE: u32 = 5;
/// Cross margin (`2`) by default; `1` is isolated.
const DEFAULT_MARGIN_TYPE: u8 = 2;

/// Everything the venue needs to trade one Travix perpetual contract.
#[derive(Clone)]
pub struct TravixLiveConfig {
    pub instrument: InstrumentId,
    pub definition: MarketDefinition,
    pub tick_size: f64,
    pub rest_url: String,
    pub websocket_url: String,
    pub private_key_hex: String,
    /// Optional leverage override (defaults to market's `default_leverage` or 5).
    pub leverage: Option<u32>,
    /// `1` = isolated, `2` = cross (defaults to `2`).
    pub margin_type: Option<u8>,
    /// The most submits, and separately cancels, in flight (defaults to `16`).
    pub max_requests_in_flight: Option<usize>,
}

/// Check the account, cancel resting orders, open the private WebSocket
/// session, and start the worker thread.
pub fn connect_travix_live_venue(config: TravixLiveConfig) -> Result<WorkerVenue, ExecutionError> {
    let signer =
        TravixSigner::from_private_key_hex(&config.private_key_hex).map_err(ExecutionError::new)?;
    spawn_live_venue_with(config, signer, RecoveryLimits::default())
}

pub(crate) fn spawn_live_venue_with(
    config: TravixLiveConfig,
    signer: TravixSigner,
    limits: RecoveryLimits,
) -> Result<WorkerVenue, ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session(
        VENUE,
        "travix-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, signer, limits, command_rx, output).map(Session::run)
        },
    )
}

fn validate_config(config: &TravixLiveConfig) -> Result<MarketUnits, String> {
    if config.definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "Travix names pair {} {}, not {}",
            config.definition.venue_symbol, config.definition.instrument, config.instrument
        ));
    }
    let units = MarketUnits::new(&config.definition)?;
    units.check_tick_size(config.tick_size)?;
    if let Some(lev) = config.leverage {
        if lev == 0 {
            return Err("Travix leverage must be > 0".to_string());
        }
        if let Some(max_lev) = config.definition.max_leverage
            && lev > max_lev
        {
            return Err(format!(
                "Travix leverage {lev} exceeds market max_leverage {max_lev}"
            ));
        }
    }
    if config.max_requests_in_flight == Some(0) {
        return Err("Travix max_requests_in_flight must be > 0".to_string());
    }
    if let Some(mt) = config.margin_type
        && mt != 1
        && mt != 2
    {
        return Err(format!(
            "Travix margin_type must be 1 (isolated) or 2 (cross), got {mt}"
        ));
    }
    Ok(units)
}

struct StartupResting<'a> {
    runtime: &'a Runtime,
    rest: &'a RestClient,
    token: &'a str,
    venue_symbol: &'a str,
    pair_id: i64,
}

impl RestingAtStartup for StartupResting<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let orders = self
            .runtime
            .block_on(self.rest.open_orders(self.token, None))
            .map_err(ExecutionError::new)?;
        let mut own = Vec::new();
        let mut foreign = Vec::new();
        for order in orders {
            let oid = order.order_id_str();
            if order.pair_name.eq_ignore_ascii_case(self.venue_symbol)
                || order.contract_pair_id == Some(self.pair_id)
            {
                if oid.is_empty() {
                    return Err(ExecutionError::new(
                        "Travix GET /api/v1/order returned a resting order with empty order_id",
                    ));
                }
                own.push(oid);
            } else {
                foreign.push(format!("{}({oid})", order.pair_name));
            }
        }
        let other_market = if foreign.is_empty() {
            None
        } else {
            Some(ExecutionError::new(format!(
                "Travix account has resting orders in other markets: {}",
                foreign.join(", ")
            )))
        };
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError> {
        for order_id in orders {
            match self
                .runtime
                .block_on(self.rest.cancel_order(self.token, order_id, self.pair_id))
                .map_err(ExecutionError::new)?
            {
                Ok(_)
                | Err(RejectReason::OrderNotLive(_))
                | Err(RejectReason::OrderAlreadyFilled) => {}
                Err(reason) => {
                    return Err(ExecutionError::new(format!(
                        "Travix startup cancel of {order_id} refused: {reason}"
                    )));
                }
            }
        }
        Ok(())
    }
}

fn start(
    runtime: &Runtime,
    config: TravixLiveConfig,
    signer: TravixSigner,
    limits: RecoveryLimits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<Session, String> {
    let units = validate_config(&config)?;
    let rest = RestClient::new(&config.rest_url)?;
    let auth = runtime.block_on(rest.login(&signer))?;

    let mut startup_resting = StartupResting {
        runtime,
        rest: &rest,
        token: &auth.token,
        venue_symbol: &config.definition.venue_symbol,
        pair_id: config.definition.pair_id,
    };
    cancel_resting_at_startup(&mut startup_resting, VENUE).map_err(|err| err.to_string())?;

    let positions = runtime.block_on(rest.positions(&auth.token))?;
    let starting_position = net_position_for_pair(&positions, &config.definition.venue_symbol)?;

    let preexisting_trades =
        runtime.block_on(rest.recent_trades(&auth.token, &config.definition.venue_symbol, 100))?;
    // A trade we cannot identify now would look like a new fill later.
    let preexisting_trades = preexisting_trades
        .iter()
        .map(|trade| trade.dedupe_key())
        .collect::<Result<Vec<_>, _>>()?;

    let socket = runtime.block_on(open_authenticated_socket(
        &config.websocket_url,
        &auth.token,
    ))?;

    let leverage = config
        .leverage
        .or(config.definition.default_leverage)
        .unwrap_or(DEFAULT_LEVERAGE)
        .max(1);
    let margin_type = config.margin_type.unwrap_or(DEFAULT_MARGIN_TYPE);
    let session_tag = now_timestamp_ns() as u64;
    let orders = TravixOrders::new(
        config.instrument.clone(),
        config.definition.venue_symbol.clone(),
        config.definition.pair_id,
        units,
        leverage,
        margin_type,
        session_tag,
        starting_position,
        preexisting_trades,
    );

    Ok(Session {
        websocket_url: config.websocket_url,
        signer,
        rest,
        auth,
        orders,
        socket: Some(socket),
        commands,
        output,
        limits,
        untimed: UntimedRequests::default(),
        writes: Writes::new(
            config
                .max_requests_in_flight
                .unwrap_or(DEFAULT_MAX_IN_FLIGHT),
        ),
        trades: TradeReads::default(),
    })
}

async fn open_authenticated_socket(ws_url: &str, token: &str) -> Result<Socket, String> {
    let mut socket = connect(ws_url).await?;
    send_json(&mut socket, &json!({ "type": "auth", "token": token })).await?;
    within(HANDSHAKE_TIMEOUT, "waiting for Travix WS auth", async {
        loop {
            let msg = next_json(&mut socket, VENUE).await?;
            match msg.get("type").and_then(Value::as_str) {
                Some("authenticated") => return Ok(()),
                Some("welcome" | "pong") => continue,
                Some("error") => {
                    let code = msg.get("code").and_then(Value::as_i64).unwrap_or(-1);
                    let detail = msg
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("auth failed");
                    return Err(format!("Travix WS auth error {code}: {detail}"));
                }
                _ => continue,
            }
        }
    })
    .await?;
    Ok(socket)
}

/// An order whose cancel failed, and may still be open.
struct FailedCancel {
    id: String,
    cause: String,
    login_expired: bool,
}

/// Send a cancel for each order, several at a time. Returns those that failed,
/// except orders the venue says have already ended.
async fn cancel_each(
    rest: &RestClient,
    token: &str,
    ids: Vec<String>,
    pair_id: i64,
    max_in_flight: usize,
) -> Vec<FailedCancel> {
    futures_util::stream::iter(ids)
        .map(|id| async move {
            let (cause, login_expired) = match rest.cancel_order(token, &id, pair_id).await {
                Ok(Ok(_))
                | Ok(Err(RejectReason::OrderAlreadyFilled | RejectReason::OrderNotLive(_))) => {
                    return None;
                }
                Ok(Err(reason)) => (format!("{reason:?}"), false),
                Err(error) => {
                    let login_expired = error.contains("401");
                    (error, login_expired)
                }
            };
            Some(FailedCancel {
                id,
                cause,
                login_expired,
            })
        })
        .buffer_unordered(max_in_flight)
        .filter_map(std::future::ready)
        .collect()
        .await
}

struct Session {
    websocket_url: String,
    signer: TravixSigner,
    rest: RestClient,
    auth: AuthSession,
    orders: TravixOrders,
    socket: Option<Socket>,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    limits: RecoveryLimits,
    untimed: UntimedRequests,
    writes: Writes,
    trades: TradeReads,
}

impl Session {
    async fn run(mut self) {
        loop {
            let mut end = self.run_connected().await;
            if let SessionEnd::Disconnected(reason) = end {
                crate::events::connection_dropped(VENUE, &reason);
                end = match self.finish_writes().await {
                    Ok(true) => match Box::pin(self.recover()).await {
                        Ok(Some(socket)) => {
                            self.socket = Some(socket);
                            crate::events::connection_restored(VENUE);
                            continue;
                        }
                        // Channel closed (graceful shutdown) during recovery.
                        Ok(None) => SessionEnd::Shutdown,
                        Err(error) => fatal(error),
                    },
                    Ok(false) => SessionEnd::Shutdown,
                    Err(error) => fatal(error),
                };
            }
            if !self.writes.all_answered() {
                // Cancel what we know of now, since an answer can take as long
                // as the HTTP timeout. A submit in flight may still rest after
                // this sweep, so sweep again once all are answered.
                self.cancel_all_best_effort(false).await;
                let _ = self.finish_writes().await;
            }
            self.cancel_all_best_effort(true).await;
            self.drain_untimed_with_default();
            if let SessionEnd::Fatal { error, .. } = end {
                self.output.stop(error);
                crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output)
                    .await;
            }
            return;
        }
    }

    async fn run_connected(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_inbound = Instant::now();

        loop {
            self.send_queued();
            self.trades
                .start(&self.rest, &self.auth.token, self.orders.venue_symbol());
            let retry_at = self.trades.retry_at();
            let Some(socket) = self.socket.as_mut() else {
                return disconnected("socket closed".to_string());
            };
            let end = tokio::select! {
                biased;
                frame = socket.next() => {
                    last_inbound = Instant::now();
                    match read_frame(socket, frame, VENUE).await {
                        Ok(Some(text)) => self.handle_ws_text(&text),
                        Ok(None) => None,
                        Err(reason) => Some(disconnected(reason)),
                    }
                }
                Some(done) = self.writes.next() => self.handle_write(done),
                Some(page) = self.trades.next() => self.handle_trades(page),
                cmd = self.commands.recv() => match cmd {
                    Some(cmd) => {
                        self.queue_command(cmd);
                        None
                    }
                    None => Some(SessionEnd::Shutdown),
                },
                () = tokio::time::sleep_until(retry_at.unwrap_or_else(Instant::now)),
                    if retry_at.is_some() =>
                {
                    self.trades.request();
                    None
                }
                _ = heartbeat.tick() => {
                    if last_inbound.elapsed() > SILENCE_LIMIT {
                        Some(disconnected(format!("WS silent for {}s", SILENCE_LIMIT.as_secs())))
                    } else {
                        let ping = send_json(socket, &json!({ "type": "ping" })).await;
                        ping.err().map(|err| disconnected(format!("ping failed: {err}")))
                    }
                }
            };
            if let Some(end) = end {
                return end;
            }
        }
    }

    fn queue_command(&mut self, cmd: WorkerCommand) {
        self.untimed.take(&cmd);
        match cmd {
            WorkerCommand::Submit(req) => self.writes.queue_submit(req),
            WorkerCommand::Cancel(req) => self.writes.queue_cancel(req),
            WorkerCommand::CancelAll(requests) => {
                for req in requests {
                    self.writes.queue_cancel(req);
                }
            }
            WorkerCommand::Replace(req) => {
                self.untimed
                    .not_sent(&self.output, &req.submit.internal_order_id);
                self.output.emit_all(WorkerCommand::Replace(req).rejected(
                    now_timestamp_ns(),
                    RejectReason::InvalidOrder(
                        "Travix adapter does not support native modify".to_string(),
                    ),
                ));
            }
        }
    }

    /// Send queued requests up to the limits, cancels first.
    fn send_queued(&mut self) {
        while let Some(req) = self.writes.next_cancel() {
            match self.orders.prepare_cancel(&req) {
                Ok((venue_id, pair_id)) => self.writes.send_cancel(
                    self.rest.clone(),
                    self.auth.token.clone(),
                    req.internal_order_id,
                    venue_id,
                    pair_id,
                ),
                Err(reason) => self.refuse(WorkerCommand::Cancel(req), reason),
            }
        }
        while let Some(req) = self.writes.next_submit() {
            match self.orders.prepare_submit(&req) {
                Ok(body) => self.writes.send_submit(
                    self.rest.clone(),
                    self.auth.token.clone(),
                    req.internal_order_id,
                    body,
                ),
                Err(reason) => self.refuse(WorkerCommand::Submit(req), reason),
            }
        }
    }

    /// Answer a queued request that will not be sent.
    fn refuse(&mut self, command: WorkerCommand, reason: RejectReason) {
        for id in command.internal_order_ids() {
            self.untimed.not_sent(&self.output, id);
        }
        self.output
            .emit_all(command.rejected(now_timestamp_ns(), reason));
    }

    fn handle_write(&mut self, done: Result<WriteDone, JoinError>) -> Option<SessionEnd> {
        let done = match done {
            Ok(done) => done,
            Err(error) => {
                return Some(fatal(ExecutionError::new(format!(
                    "Travix request failed: {error}"
                ))));
            }
        };
        let WriteDone {
            kind,
            id,
            send_start_ts,
            reply_ts,
            result,
        } = done;
        self.untimed.sent(&self.output, [&id], send_start_ts, None);
        match (kind, result) {
            (WriteKind::Submit, Ok(Ok(ack))) => {
                match self.orders.on_submit_ack(&id, &ack, reply_ts) {
                    Ok(events) => self.output.emit_all(events),
                    Err(error) => return Some(fatal(error)),
                }
            }
            (WriteKind::Submit, Ok(Err(reason))) => {
                let reconnect = matches!(reason, RejectReason::Reconnecting(_));
                match self.orders.on_submit_reject(&id, reason, reply_ts) {
                    Ok(events) => self.output.emit_all(events),
                    Err(conflict) => return Some(disconnected(conflict)),
                }
                if reconnect {
                    return Some(disconnected(
                        "Travix submit authentication refused".to_owned(),
                    ));
                }
            }
            // CancelAccepted is emitted when WS v1_orders confirms CANCELED
            // or when history confirms the final quantity during recovery.
            (WriteKind::Cancel, Ok(Ok(_ack))) => {}
            (WriteKind::Cancel, Ok(Err(reason))) => {
                self.output
                    .emit_all(self.orders.on_cancel_reject(&id, reason, reply_ts));
            }
            // The request may have reached the venue.
            (_, Err(err)) => return Some(disconnected(err)),
        }
        None
    }

    /// Refuse requests not yet sent, then wait for the answer to each one that
    /// was. Without this, a request could take effect after recovery or the
    /// final sweep had read the account. Returns `false` if the strategy has
    /// dropped the venue.
    async fn finish_writes(&mut self) -> Result<bool, ExecutionError> {
        for command in self.writes.take_queued() {
            let reason =
                RejectReason::Reconnecting(format!("{VENUE} is recovering its connection"));
            self.refuse(command, reason);
        }
        let mut open = true;
        let mut failed = None;
        while !self.writes.all_answered() {
            tokio::select! {
                biased;
                Some(done) = self.writes.next() => {
                    if let Some(SessionEnd::Fatal { error, .. }) = self.handle_write(done) {
                        failed.get_or_insert(error);
                    }
                }
                command = self.commands.recv(), if open => match command {
                    Some(command) => reject_command_during_recovery(command, &self.output, VENUE),
                    None => open = false,
                },
            }
        }
        failed.map_or(Ok(open), Err)
    }

    fn account_update(&self, text: &str) -> Result<Option<WsOrderUpdate>, Interrupt> {
        let msg: Value = serde_json::from_str(text)
            .map_err(|_| Interrupt::Lost("malformed Travix account message".into()))?;
        match msg.get("type").and_then(Value::as_str) {
            Some("error") => {
                let code = msg.get("code").and_then(Value::as_i64).unwrap_or(-1);
                if matches!(code, 4001 | 4002 | 4004) {
                    return Err(Interrupt::Lost(format!("WS auth expired (code {code})")));
                }
                return Ok(None);
            }
            Some("channel_data") => {}
            _ => return Ok(None),
        }
        let channel = msg
            .get("channel")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let contents = &msg["contents"];
        if channel.starts_with("v1_orders/") {
            return serde_json::from_value(contents.clone())
                .map(Some)
                .map_err(|_| Interrupt::Lost("malformed Travix order update".into()));
        }
        // A reversed fill would leave our position wrong. Its format is
        // unknown, so stop instead of guessing.
        if channel.starts_with("v1_trade_reverted") {
            return Err(Interrupt::Failed(ExecutionError::new(
                "Travix reversed a trade, which the adapter cannot account for",
            )));
        }
        if channel.starts_with("v1_positions/") {
            let mut contents_obj = contents.clone();
            if let (Some(obj), Some(ws_ev)) = (
                contents_obj.as_object_mut(),
                msg.get("event").and_then(Value::as_str),
            ) {
                obj.entry("ws_event".to_string())
                    .or_insert_with(|| Value::String(ws_ev.to_string()));
            }
            if let Ok(update) = serde_json::from_value::<WsPositionUpdate>(contents_obj)
                && let Err(error) = self.orders.on_ws_position_update(&update)
            {
                return Err(Interrupt::Failed(error));
            }
        }
        Ok(None)
    }

    fn handle_ws_text(&mut self, text: &str) -> Option<SessionEnd> {
        let update = match self.account_update(text) {
            Ok(Some(order)) => order,
            Ok(None) => return None,
            Err(Interrupt::Lost(reason)) => return Some(disconnected(reason)),
            Err(Interrupt::Failed(err)) => return Some(fatal(err)),
            Err(Interrupt::Shutdown) => return Some(SessionEnd::Shutdown),
        };
        let result = match self.orders.on_ws_order_update(&update, now_timestamp_ns()) {
            Ok(result) => result,
            Err(error) => return Some(fatal(error)),
        };
        self.output.emit_all(result.events);
        if result.needs_recovery {
            return Some(disconnected(
                "Travix cancellation missing final size".into(),
            ));
        }
        if result.needs_trade_sync {
            self.trades.request();
        }
        None
    }

    fn handle_trades(
        &mut self,
        page: Result<Result<Vec<UserTradeRecord>, String>, JoinError>,
    ) -> Option<SessionEnd> {
        let trades = match page {
            Ok(Ok(trades)) => trades,
            Ok(Err(err)) => return Some(disconnected(format!("trade sync failed: {err}"))),
            Err(error) => {
                return Some(fatal(ExecutionError::new(format!(
                    "Travix trade read failed: {error}"
                ))));
            }
        };
        let mut events = Vec::new();
        let result = self
            .orders
            .apply_trades(&trades, now_timestamp_ns(), &mut events);
        self.output.emit_all(events);
        if let Err(error) = result {
            return Some(fatal(error));
        }
        let (missing, held) = (self.orders.has_missing_fills(), self.orders.holds_trades());
        (!self.trades.settle(missing, held))
            .then(|| disconnected("Travix trades behind reported fills".to_owned()))
    }

    async fn reconnect(&mut self, deadline: Instant) -> Result<Option<Socket>, ExecutionError> {
        let result = retry_until_or_shutdown(
            deadline,
            Attempt::Reconnect("Travix"),
            &mut self.commands,
            &self.output,
            VENUE,
            async || {
                let auth = self.rest.login(&self.signer).await?;
                let socket = open_authenticated_socket(&self.websocket_url, &auth.token).await?;
                Ok((auth, socket))
            },
        )
        .await;
        let Some(result) = result else {
            return Ok(None);
        };
        let (auth, socket) = result.map_err(ExecutionError::new)?;
        self.auth = auth;
        Ok(Some(socket))
    }

    async fn recover(&mut self) -> Result<Option<Socket>, ExecutionError> {
        self.trades = TradeReads::default();
        self.orders.forget_unowned_trades();
        // A failed HTTP request may leave private updates queued on the old socket.
        let mut updates = Vec::new();
        if let Some(mut old) = self.socket.take() {
            while let Some(Some(Ok(frame))) = old.next().now_or_never() {
                if let tokio_tungstenite::tungstenite::Message::Text(text) = frame {
                    match self.account_update(&text) {
                        Ok(Some(order)) => updates.push(order),
                        Err(Interrupt::Failed(err)) => return Err(err),
                        _ => {}
                    }
                }
            }
        }
        let Some(socket) = self
            .reconnect(Instant::now() + self.limits.reconnect)
            .await?
        else {
            return Ok(None);
        };
        // Subsequent logins, requests and backoff all share the original budget.
        let deadline = Instant::now() + self.limits.settle;
        let result =
            tokio::time::timeout_at(deadline, self.settle(socket, updates, deadline)).await;
        match result {
            Ok(Ok(socket)) if Instant::now() < deadline => Ok(Some(socket)),
            Ok(Err(Interrupt::Shutdown)) => Ok(None),
            Ok(Err(Interrupt::Failed(err))) if Instant::now() < deadline => Err(err),
            Ok(Err(Interrupt::Lost(reason))) => Err(ExecutionError::new(reason)),
            _ => Err(self.settlement_timeout()),
        }
    }

    fn settlement_timeout(&self) -> ExecutionError {
        if self.orders.has_unresolved_submit() {
            ExecutionError::new("Travix submit still unresolved after reconnect")
        } else {
            ExecutionError::new("Travix settlement timed out after reconnect")
        }
    }

    async fn settle(
        &mut self,
        mut socket: Socket,
        mut updates: Vec<WsOrderUpdate>,
        deadline: Instant,
    ) -> Result<Socket, Interrupt> {
        let mut recovery = Recovery::start(&self.orders, deadline).map_err(Interrupt::Failed)?;
        let mut backoff = Duration::from_millis(250);
        while let Some(step) = recovery.episode.step {
            if step == Step::Connect {
                wait_poll_commands(backoff, &mut self.commands, &self.output, VENUE).await?;
                backoff = (backoff * 2).min(Duration::from_secs(5));
                socket = self
                    .reconnect(deadline)
                    .await
                    .map_err(Interrupt::Failed)?
                    .ok_or(Interrupt::Shutdown)?;
                recovery
                    .episode
                    .reply(Reply::Connected)
                    .map_err(Interrupt::Failed)?;
                continue;
            }
            match self
                .recovery_step(&mut socket, &mut updates, &mut recovery, step)
                .await
            {
                Ok(()) => {}
                Err(Interrupt::Lost(err)) => {
                    crate::events::connection_reconnect_failed(VENUE, &err);
                    recovery.episode.lost().map_err(Interrupt::Failed)?;
                }
                Err(other) => return Err(other),
            }
        }
        Ok(socket)
    }

    async fn recovery_step(
        &mut self,
        socket: &mut Socket,
        updates: &mut Vec<WsOrderUpdate>,
        recovery: &mut Recovery,
        step: Step,
    ) -> Result<(), Interrupt> {
        let rest = self.rest.clone();
        let token = self.auth.token.clone();
        let pair = self.orders.venue_symbol().to_owned();
        match step {
            Step::Read => {
                let open = self
                    .monitor(socket, updates, rest.open_orders(&token, Some(&pair)))
                    .await?;
                let read = recovery
                    .open(&mut self.orders, &open, updates)
                    .map_err(Interrupt::Failed)?;
                let trades = self
                    .monitor(socket, updates, rest.recent_trades(&token, &pair, 100))
                    .await?;
                let events = recovery
                    .reconcile(&mut self.orders, read, &trades, updates, now_timestamp_ns())
                    .map_err(Interrupt::Failed)?;
                self.output.emit_all(events);

                // Publish attributable executions before waiting for additional
                // evidence. Carry any terminal reports into the next fresh read.
                if recovery.episode.step == Some(Step::Read)
                    && recovery.needs_history(&open, &self.orders)
                {
                    let rows = self
                        .monitor(socket, updates, rest.order_history(&token, &pair))
                        .await?;
                    recovery.remember_history(rows);
                }
            }
            Step::Position => {
                let positions = self
                    .monitor(socket, updates, rest.positions(&token))
                    .await?;
                if !updates.is_empty() {
                    recovery.episode.invalidate().map_err(Interrupt::Failed)?;
                    return Ok(());
                }
                let position = net_position_for_pair(&positions, &pair).map_err(Interrupt::Lost)?;
                recovery.position(position).map_err(Interrupt::Failed)?;
            }
            Step::Drain => {
                if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
                    return Err(Interrupt::Shutdown);
                }
                self.output.emit_all(
                    recovery
                        .drain(&mut self.orders, now_timestamp_ns())
                        .map_err(Interrupt::Failed)?,
                );
            }
            Step::Connect | Step::Arm => {
                unreachable!("Travix keeps orders without a dead-man switch")
            }
        }
        if recovery.episode.step == Some(Step::Read) {
            let poll = self.limits.poll;
            self.monitor(socket, updates, async {
                tokio::time::sleep(poll).await;
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    // Keep accepting evidence and refusing stale commands while REST is in flight.
    async fn monitor<T>(
        &mut self,
        socket: &mut Socket,
        updates: &mut Vec<WsOrderUpdate>,
        operation: impl Future<Output = Result<T, String>>,
    ) -> Result<T, Interrupt> {
        tokio::pin!(operation);
        loop {
            tokio::select! {
                biased;
                frame = socket.next() => {
                    if let Some(text) = read_frame(socket, frame, VENUE).await.map_err(Interrupt::Lost)?
                        && let Some(order) = self.account_update(&text)?
                    {
                        updates.push(order);
                    }
                }
                result = &mut operation => return result.map_err(Interrupt::Lost),
                command = self.commands.recv() => {
                    let command = command.ok_or(Interrupt::Shutdown)?;
                    reject_command_during_recovery(command, &self.output, VENUE);
                }
            }
        }
    }

    /// `last` when no other sweep follows, so what fails is left resting.
    async fn cancel_all_best_effort(&mut self, last: bool) {
        let pair_id = self.orders.pair_id();
        let limit = self.writes.max_in_flight();
        let mut token = self.auth.token.clone();
        let mut seen = std::collections::HashSet::new();

        // First cancel all locally tracked venue order IDs.
        let ids: Vec<_> = self
            .orders
            .active_venue_order_ids()
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        seen.extend(ids.iter().cloned());
        let mut failed = cancel_each(&self.rest, &token, ids, pair_id, limit).await;
        if failed.iter().any(|cancel| cancel.login_expired)
            && let Ok(fresh) = self.rest.login(&self.signer).await
        {
            token = fresh.token;
            let expired = failed.extract_if(.., |cancel| cancel.login_expired);
            let ids = expired.map(|cancel| cancel.id).collect();
            failed.extend(cancel_each(&self.rest, &token, ids, pair_id, limit).await);
        }

        // Then sweep GET /api/v1/order for this market to catch any order whose
        // submit ack was lost before shutdown/fatal.
        let open = match self
            .rest
            .open_orders(&token, Some(self.orders.venue_symbol()))
            .await
        {
            Ok(orders) => Ok(orders),
            Err(_) => match self.rest.login(&self.signer).await {
                Ok(fresh) => {
                    token = fresh.token;
                    self.rest
                        .open_orders(&token, Some(self.orders.venue_symbol()))
                        .await
                }
                Err(err) => Err(err),
            },
        };
        if let Err(error) = &open {
            let cause = format_args!("open orders: {error}");
            if last {
                crate::events::order_left_resting(VENUE, cause);
            } else {
                crate::events::order_cancel_failed(Some(VENUE), None, cause);
            }
        }
        if let Ok(orders) = open {
            let found = orders.iter().map(|order| order.order_id_str());
            let ids = found
                .filter(|id| !id.is_empty() && seen.insert(id.clone()))
                .collect();
            failed.extend(cancel_each(&self.rest, &token, ids, pair_id, limit).await);
        }
        for FailedCancel { id, cause, .. } in failed {
            if last {
                crate::events::order_left_resting(VENUE, format_args!("{id}: {cause}"));
            } else {
                crate::events::order_cancel_failed(Some(VENUE), Some(&id), cause);
            }
        }
    }

    fn drain_untimed_with_default(&mut self) {
        self.untimed.settle(&self.output, |_| false);
    }
}
