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
//!    pre-existing trade IDs from `GET /api/v1/order/trades`.
//! 5. Opens the private WebSocket (`wss://.../ws`), sends
//!    `{"type": "auth", "token": "<jwt>"}`, and waits for `authenticated`.
//!
//! Main loop:
//! - Handles `WorkerCommand`s (`Submit`, `Cancel`, `Replace` -> rejected as
//!   unsupported, `CancelAll` -> per-order cancels).
//! - Times every request with `WorkerOutput::time` (`send_start_ts` /
//!   `send_done_ts` around HTTP sends, default timing for locally refused or
//!   dropped commands) and tracks all queued requests via `UntimedRequests`.
//! - Receives real-time `v1_orders/<user_id>` and `v1_positions/<user_id>`
//!   frames on the private WebSocket, syncing exact fill IDs and fees from
//!   `GET /api/v1/order/trades` on fill notifications.
//! - Recovers a lost or silent connection (or expired JWT) by re-logging in,
//!   reconnecting the private WebSocket, and reconciling open orders, fills,
//!   and position via `TravixOrders::reconcile_recovery`.
//! - Cancels every open order on shutdown or on a fatal error.

use super::MarketDefinition;
use super::orders::{TravixOrders, WsOrderUpdate, WsPositionUpdate};
use super::rest::{AuthSession, RestClient, net_position_for_pair};
use super::signing::TravixSigner;
use super::units::MarketUnits;
use crate::live_session::{
    RecoveryLimits, SessionEnd, Socket, connect, disconnected,
    drain_commands_during_recovery, fatal, next_json, read_frame, retry_until_or_shutdown,
    send_json, spawn_session, wait_poll_commands, within,
};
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
}

/// Check the account, cancel resting orders, open the private WebSocket
/// session, and start the worker thread.
pub fn connect_travix_live_venue(
    config: TravixLiveConfig,
) -> Result<WorkerVenue, ExecutionError> {
    let signer = TravixSigner::from_private_key_hex(&config.private_key_hex)
        .map_err(ExecutionError::new)?;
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

    let preexisting_trades = runtime.block_on(rest.recent_trades(
        &auth.token,
        &config.definition.venue_symbol,
        100,
    ))?;
    let preexisting_ids: Vec<String> = preexisting_trades
        .into_iter()
        .map(|t| t.trade_id_str())
        .filter(|id| !id.is_empty())
        .collect();

    let socket = runtime.block_on(open_authenticated_socket(&config.websocket_url, &auth.token))?;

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
        preexisting_ids,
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
}

impl Session {
    async fn run(mut self) {
        loop {
            let end = self.run_connected().await;
            match end {
                SessionEnd::Shutdown => {
                    self.cancel_all_best_effort().await;
                    self.drain_untimed_with_default();
                    return;
                }
                SessionEnd::Fatal { error, .. } => {
                    self.cancel_all_best_effort().await;
                    self.drain_untimed_with_default();
                    self.output.stop(error);
                    crate::live_session::drain_commands_after_fatal(
                        &mut self.commands,
                        &self.output,
                    )
                    .await;
                    return;
                }
                SessionEnd::Disconnected(reason) => {
                    self.socket = None;
                    eprintln!("Travix order entry disconnected ({reason}); recovering");
                    match self.recover().await {
                        Ok(Some(socket)) => {
                            self.socket = Some(socket);
                        }
                        Ok(None) => {
                            // Channel closed (graceful shutdown) during recovery.
                            self.cancel_all_best_effort().await;
                            self.drain_untimed_with_default();
                            return;
                        }
                        Err(error) => {
                            self.cancel_all_best_effort().await;
                            self.drain_untimed_with_default();
                            self.output.stop(error);
                            crate::live_session::drain_commands_after_fatal(
                                &mut self.commands,
                                &self.output,
                            )
                            .await;
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn run_connected(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_inbound = Instant::now();

        loop {
            let Some(socket) = self.socket.as_mut() else {
                return disconnected("socket closed".to_string());
            };
            tokio::select! {
                cmd = self.commands.recv() => {
                    let Some(cmd) = cmd else {
                        return SessionEnd::Shutdown;
                    };
                    if let Some(end) = self.handle_command(cmd).await {
                        return end;
                    }
                }
                _ = heartbeat.tick() => {
                    if last_inbound.elapsed() > SILENCE_LIMIT {
                        return disconnected(format!("WS silent for {}s", SILENCE_LIMIT.as_secs()));
                    }
                    if let Err(err) = send_json(socket, &json!({ "type": "ping" })).await {
                        return disconnected(format!("ping failed: {err}"));
                    }
                }
                frame = socket.next() => {
                    last_inbound = Instant::now();
                    match read_frame(socket, frame, VENUE).await {
                        Ok(Some(text)) => {
                            if let Some(end) = self.handle_ws_text(&text).await {
                                return end;
                            }
                        }
                        Ok(None) => continue,
                        Err(reason) => return disconnected(reason),
                    }
                }
            }
        }
    }

    async fn handle_command(&mut self, cmd: WorkerCommand) -> Option<SessionEnd> {
        self.untimed.take(&cmd);
        match cmd {
            WorkerCommand::Submit(req) => {
                let body = match self.orders.prepare_submit(&req) {
                    Ok(body) => body,
                    Err(reason) => {
                        self.untimed.not_sent(&self.output, &req.internal_order_id);
                        self.output.emit(
                            crate::worker::VenueEvent::local(monte_execution::OrderEvent::Rejected {
                                timestamp: now_timestamp_ns(),
                                internal_order_id: req.internal_order_id,
                                reason,
                                transaction_hash: None,
                            }),
                        );
                        return None;
                    }
                };
                let send_start_ts = now_timestamp_ns();
                let resp = self.rest.place_order(&self.auth.token, &body).await;
                let send_done_ts = now_timestamp_ns();
                self.untimed.sent(
                    &self.output,
                    [&req.internal_order_id],
                    send_start_ts,
                    resp.is_ok().then_some(send_done_ts),
                );
                match resp {
                    Ok(Ok(ack)) => {
                        let events =
                            self.orders
                                .on_submit_ack(&req.internal_order_id, &ack, send_done_ts);
                        for ev in events {
                            self.output.emit(ev);
                        }
                    }
                    Ok(Err(reason)) => {
                        let reconnect = matches!(reason, RejectReason::Reconnecting(_));
                        let events = self.orders.on_submit_reject(
                            &req.internal_order_id,
                            reason,
                            send_done_ts,
                        );
                        for ev in events {
                            self.output.emit(ev);
                        }
                        if reconnect {
                            return Some(disconnected("Travix submit authentication refused".to_owned()));
                        }
                    }
                    Err(err) => {
                        // The submit may have reached the venue.
                        return Some(disconnected(err));
                    }
                }
            }
            WorkerCommand::Cancel(req) => {
                if let Err(err) = self.send_cancel(req).await {
                    return Some(disconnected(err));
                }
            }
            WorkerCommand::Replace(req) => {
                self.untimed.not_sent(&self.output, &req.submit.internal_order_id);
                let events = WorkerCommand::Replace(req).rejected(
                    now_timestamp_ns(),
                    RejectReason::InvalidOrder(
                        "Travix adapter does not support native modify".to_string(),
                    ),
                );
                for ev in events {
                    self.output.emit(ev);
                }
            }
            WorkerCommand::CancelAll(requests) => {
                // Already taken all IDs in `self.untimed.take(&cmd)` above;
                // process each cancel without double-taking.
                let mut iter = requests.into_iter();
                while let Some(req) = iter.next() {
                    if let Err(err) = self.send_cancel(req).await {
                        let now = now_timestamp_ns();
                        for remaining in iter {
                            self.untimed
                                .not_sent(&self.output, &remaining.internal_order_id);
                            self.output.emit(crate::worker::VenueEvent::local(
                                monte_execution::OrderEvent::CancelRejected {
                                    timestamp: now,
                                    internal_order_id: remaining.internal_order_id,
                                    reason: RejectReason::NotSent(
                                        "Travix disconnected during cancel-all".to_string(),
                                    ),
                                    transaction_hash: None,
                                },
                            ));
                        }
                        self.drain_untimed_with_default();
                        return Some(disconnected(err));
                    }
                }
            }
        }
        None
    }

    async fn send_cancel(&mut self, req: monte_execution::CancelOrderRequest) -> Result<(), String> {
        let (venue_id, pair_id) = match self.orders.prepare_cancel(&req) {
            Ok(pair) => pair,
            Err(reason) => {
                self.untimed.not_sent(&self.output, &req.internal_order_id);
                self.output.emit(crate::worker::VenueEvent::local(
                    monte_execution::OrderEvent::CancelRejected {
                        timestamp: now_timestamp_ns(),
                        internal_order_id: req.internal_order_id,
                        reason,
                        transaction_hash: None,
                    },
                ));
                return Ok(());
            }
        };
        let send_start_ts = now_timestamp_ns();
        let resp = self
            .rest
            .cancel_order(&self.auth.token, &venue_id, pair_id)
            .await;
        let send_done_ts = now_timestamp_ns();
        self.untimed.sent(
            &self.output,
            [&req.internal_order_id],
            send_start_ts,
            resp.is_ok().then_some(send_done_ts),
        );
        match resp {
            Ok(Ok(_ack)) => {
                // CancelAccepted is emitted when WS v1_orders confirms CANCELED
                // (or during recovery if the order is no longer open).
                Ok(())
            }
            Ok(Err(reason)) => {
                let events =
                    self.orders
                        .on_cancel_reject(&req.internal_order_id, reason, send_done_ts);
                for ev in events {
                    self.output.emit(ev);
                }
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    async fn handle_ws_text(&mut self, text: &str) -> Option<SessionEnd> {
        let msg: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => return None,
        };
        match msg.get("type").and_then(Value::as_str) {
            Some("pong" | "welcome" | "authenticated" | "subscribed" | "unsubscribed") => {
                return None;
            }
            Some("error") => {
                let code = msg.get("code").and_then(Value::as_i64).unwrap_or(-1);
                if matches!(code, 4001 | 4002 | 4004) {
                    return Some(disconnected(format!("WS auth expired (code {code})")));
                }
                return None;
            }
            Some("channel_data") => {}
            _ => return None,
        }
        let channel = msg.get("channel").and_then(Value::as_str)?;
        let contents = msg.get("contents")?;
        let now = now_timestamp_ns();

        if channel.starts_with("v1_orders/") {
            let update: WsOrderUpdate = match serde_json::from_value(contents.clone()) {
                Ok(u) => u,
                Err(_) => return None,
            };
            match self.orders.on_ws_order_update(&update, now) {
                Ok(res) => {
                    for ev in res.events {
                        self.output.emit(ev);
                    }
                    if res.needs_trade_sync {
                        if let Some(end) = self.sync_trades().await {
                            return Some(end);
                        }
                        // During recovery the settlement loop already polls trades.
                        if self.socket.is_some() && self.orders.has_missing_fills() {
                            return Some(disconnected("Travix trades behind reported fills".to_owned()));
                        }
                    }
                }
                Err(error) => return Some(fatal(error)),
            }
        } else if channel.starts_with("v1_positions/") {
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
                return Some(fatal(error));
            }
        }
        None
    }

    async fn sync_trades(&mut self) -> Option<SessionEnd> {
        let trades = match self
            .rest
            .recent_trades(&self.auth.token, self.orders.venue_symbol(), 100)
            .await
        {
            Ok(trades) => trades,
            Err(err) => return Some(disconnected(format!("trade sync failed: {err}"))),
        };
        let now = now_timestamp_ns();
        match self.orders.apply_trades(&trades, now) {
            Ok(events) => {
                for ev in events {
                    self.output.emit(ev);
                }
                None
            }
            Err(error) => Some(fatal(error)),
        }
    }

    async fn reconnect(&mut self, deadline: Instant) -> Result<Option<Socket>, ExecutionError> {
        let result = retry_until_or_shutdown(
            deadline,
            "Travix reconnect",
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
        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let Some(socket) = self.reconnect(reconnect_deadline).await? else {
            return Ok(None);
        };
        // All settlement attempts share one deadline, including authentication
        // on a replacement socket after a transient read failure.
        let deadline = Instant::now() + self.limits.settle;
        let socket = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => return Err(self.settlement_timeout()),
            result = self.settle_with_retries(socket, deadline) => result?,
        };
        if Instant::now() >= deadline {
            return Err(self.settlement_timeout());
        }
        // Refuse anything queued during the final position read.
        if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
            return Ok(None);
        }
        Ok(socket)
    }

    fn settlement_timeout(&self) -> ExecutionError {
        if self.orders.has_unresolved_submit() {
            ExecutionError::new("Travix submit still unresolved after reconnect")
        } else {
            ExecutionError::new("Travix settlement timed out after reconnect")
        }
    }

    async fn settle_with_retries(
        &mut self,
        mut socket: Socket,
        deadline: Instant,
    ) -> Result<Option<Socket>, ExecutionError> {
        let mut backoff = Duration::from_millis(250);
        loop {
            match self.settle(socket, deadline).await {
                Ok(result) => return Ok(result),
                Err(RecoveryAttemptError::Fatal(err)) => return Err(err),
                Err(RecoveryAttemptError::Transient(err)) => {
                    eprintln!("Travix settlement read failed ({err}); reconnecting");
                }
            }
            if wait_poll_commands(backoff, &mut self.commands, &self.output, VENUE)
                .await
                .is_err()
            {
                return Ok(None);
            }
            backoff = (backoff * 2).min(Duration::from_secs(5));
            let Some(new_socket) = self.reconnect(deadline).await? else {
                return Ok(None);
            };
            socket = new_socket;
        }
    }

    async fn replay_recovery_frames(
        &mut self,
        socket: &mut Socket,
    ) -> Result<(), RecoveryAttemptError> {
        while let Some(frame) = socket.next().now_or_never() {
            let Some(text) = read_frame(socket, frame, VENUE)
                .await
                .map_err(RecoveryAttemptError::Transient)?
            else {
                continue;
            };
            match self.handle_ws_text(&text).await {
                None => {}
                Some(SessionEnd::Disconnected(reason)) => {
                    return Err(RecoveryAttemptError::Transient(reason));
                }
                Some(SessionEnd::Fatal { error, .. }) => {
                    return Err(RecoveryAttemptError::Fatal(error));
                }
                Some(SessionEnd::Shutdown) => unreachable!("WS frames cannot request shutdown"),
            }
        }
        Ok(())
    }

    async fn settle(
        &mut self,
        mut socket: Socket,
        settle_deadline: Instant,
    ) -> Result<Option<Socket>, RecoveryAttemptError> {
        loop {
            let open_orders = self
                .rest
                .open_orders(&self.auth.token, Some(self.orders.venue_symbol()))
                .await
                .map_err(RecoveryAttemptError::Transient)?;
            let recent_trades = self
                .rest
                .recent_trades(&self.auth.token, self.orders.venue_symbol(), 100)
                .await
                .map_err(RecoveryAttemptError::Transient)?;

            if Instant::now() >= settle_deadline {
                return Err(RecoveryAttemptError::Fatal(self.settlement_timeout()));
            }
            let events = self
                .orders
                .reconcile_open_orders_and_trades(&open_orders, &recent_trades, now_timestamp_ns())
                .map_err(RecoveryAttemptError::Fatal)?;
            for ev in events {
                self.output.emit(ev);
            }

            // REST may only show a partial fill. The socket can already have
            // the terminal cancellation for the remaining quantity.
            self.replay_recovery_frames(&mut socket).await?;
            if !self.orders.has_unresolved_submit() {
                let positions = self
                    .rest
                    .positions(&self.auth.token)
                    .await
                    .map_err(RecoveryAttemptError::Transient)?;
                let position = net_position_for_pair(&positions, self.orders.venue_symbol())
                    .map_err(RecoveryAttemptError::Transient)?;
                self.replay_recovery_frames(&mut socket).await?;
                if self.orders.check_position(position).is_ok()
                    && !self.orders.has_stale_open_orders(&open_orders)
                {
                    for event in self
                        .orders
                        .finish_recovery(&open_orders, now_timestamp_ns())
                    {
                        self.output.emit(event);
                    }
                    return Ok(Some(socket));
                }
            }
            if wait_poll_commands(self.limits.poll, &mut self.commands, &self.output, VENUE)
                .await
                .is_err()
            {
                return Ok(None);
            }
        }
    }

    async fn cancel_all_best_effort(&mut self) {
        let pair_id = self.orders.pair_id();
        let mut token = self.auth.token.clone();
        let mut seen = std::collections::HashSet::new();

        // First cancel all locally tracked venue order IDs.
        for (_internal_id, venue_id) in self.orders.active_venue_order_ids() {
            seen.insert(venue_id.clone());
            if let Err(err) = self.rest.cancel_order(&token, &venue_id, pair_id).await
                && err.contains("401")
                && let Ok(fresh) = self.rest.login(&self.signer).await
            {
                token = fresh.token;
                let _ = self.rest.cancel_order(&token, &venue_id, pair_id).await;
            }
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
        if let Ok(orders) = open {
            for order in orders {
                let vid = order.order_id_str();
                if !vid.is_empty() && seen.insert(vid.clone()) {
                    let _ = self.rest.cancel_order(&token, &vid, pair_id).await;
                }
            }
        }
    }

    fn drain_untimed_with_default(&mut self) {
        self.untimed.settle(&self.output, |_| false);
    }
}

enum RecoveryAttemptError {
    Transient(String),
    Fatal(ExecutionError),
}
