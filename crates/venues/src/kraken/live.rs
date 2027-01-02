//! Kraken Spot order entry over authenticated WebSocket v2, on a worker thread.
//!
//! Startup checks the pair on `AssetPairs`, verifies the configured instrument
//! and tick, cancels any orders the account already rests on the pair (refusing
//! to start if any order rests on another pair), reads the starting base
//! balance, fetches a WebSocket token via `GetWebSocketsToken`, and subscribes
//! to the `executions` channel.
//!
//! Normal trading sends `add_order` and `cancel_order` over the socket, timing
//! every request, and refreshes the WebSocket token in the background every 10
//! minutes (retrying every 30 seconds on failure) before Kraken's 15-minute
//! expiry. A lost or silent connection is recovered in [`recovery`].

pub(crate) mod futures;
mod recovery;

use super::MarketDefinition;
use super::orders::{CancelAction, KrakenOrders};
use super::rest::{OpenOrder, Rest};
use super::signing::KrakenCredentials;
use super::units::OrderUnits;
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, next_json, read_frame, send_text,
    spawn_session_with, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, VenueEvent, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns,
};
use futures_util::StreamExt;
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

const VENUE: &str = "Kraken";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const SILENCE_LIMIT: Duration = Duration::from_secs(50);
/// Kraken WS tokens expire after 15 minutes; refresh proactively every 10 minutes.
const TOKEN_REFRESH_INTERVAL: Duration = Duration::from_secs(600);
/// Retry interval when a proactive WS token refresh fails.
const TOKEN_REFRESH_RETRY: Duration = Duration::from_secs(30);

/// Everything the worker needs to trade one Kraken spot pair.
#[derive(Clone)]
pub struct KrakenLiveConfig {
    pub instrument: InstrumentId,
    /// WebSocket v2 pair, e.g. `BTC/USD`.
    pub pair: String,
    pub tick_size: f64,
    pub rest_url: String,
    pub websocket_url: String,
    pub api_key: String,
    pub api_secret_b64: String,
}

/// Check the account, cancel resting orders, open the authenticated WS v2
/// session, and start the worker thread. Sends no orders.
pub fn connect_kraken_live_venue(
    config: KrakenLiveConfig,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let creds = KrakenCredentials::new(&config.api_key, &config.api_secret_b64)
        .map_err(ExecutionError::new)?;
    spawn_live_venue_with(config, creds, RecoveryLimits::default())
}

pub(crate) fn spawn_live_venue_with(
    config: KrakenLiveConfig,
    creds: KrakenCredentials,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "kraken-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, creds, limits, command_rx, output)
                .map(|(definition, session)| (definition, session.run_spot()))
        },
    )
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: KrakenLiveConfig,
    creds: KrakenCredentials,
    limits: RecoveryLimits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(MarketDefinition, Session), String> {
    let rest = Rest::new(&config.rest_url, creds)?;
    let (definition, units) =
        runtime.block_on(rest.fetch_pair_units(&config.pair, config.instrument.as_str()))?;
    units.check_tick_size(config.tick_size)?;

    cancel_resting_at_startup(
        &mut RestingKrakenOrders {
            runtime,
            rest: &rest,
            units: &units,
        },
        VENUE,
    )
    .map_err(|error| error.message().to_owned())?;

    let mut orders = KrakenOrders::new(config.instrument, units, now_timestamp_ns());
    let (base_balance, _quote_balance) =
        runtime.block_on(rest.balances(&orders.units().base, &orders.units().quote))?;
    let base_lots = orders.units().signed_quantity_to_lots(base_balance)?;
    orders.set_base_balance_lots(base_lots);

    let (ws_token, socket) = runtime.block_on(async {
        let token = rest.ws_token().await?;
        let socket = open_session(&config.websocket_url, &token).await?;
        Ok::<_, String>((token, socket))
    })?;

    Ok((
        definition,
        Session {
            futures: None,
            websocket_url: config.websocket_url,
            rest,
            limits,
            orders,
            ws_token,
            socket,
            commands,
            output,
            untimed: UntimedRequests::default(),
            last_frame: Instant::now(),
        },
    ))
}

struct Session {
    futures: Option<futures::State>,
    websocket_url: String,
    rest: Rest,
    limits: RecoveryLimits,
    orders: KrakenOrders,
    ws_token: String,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
    last_frame: Instant,
}

/// While a socket write is pending the session cannot poll shutdown or
/// silence. Include automatic pong writes in the same Futures deadline.
async fn active_io<T>(
    deadline: Option<Instant>,
    operation: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    match deadline {
        Some(at) => tokio::time::timeout_at(at, operation)
            .await
            .map_err(|_| "Kraken Futures socket write timed out".to_owned())?,
        None => operation.await,
    }
}

impl Session {
    async fn run_spot(mut self) {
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
                if self.orders.has_open_orders() {
                    self.cancel_everything(true).await;
                }
                let _ = self.socket.close(None).await;
            }
            SessionEnd::Fatal { error, connected } => {
                eprintln!("Kraken venue stopping: {error}");
                self.output.stop(error);
                self.untimed.drain(&self.output);
                self.cancel_everything(connected).await;
                crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output)
                    .await;
            }
        }
    }

    fn write_deadline(&self) -> Option<Instant> {
        self.futures.as_ref().map(|state| {
            let deadline = Instant::now() + Duration::from_secs(2);
            state.deadline().map_or(deadline, |at| deadline.min(at))
        })
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        heartbeat.tick().await;
        let mut next_token_refresh = Instant::now() + TOKEN_REFRESH_INTERVAL;
        let mut token_task: Option<JoinHandle<Result<String, String>>> = None;

        loop {
            if let Err(end) = self.flush().await {
                if let Some(task) = token_task.take() {
                    task.abort();
                }
                return end;
            }
            let orders = &self.orders;
            self.untimed
                .settle(&self.output, |internal_id| orders.is_queued(internal_id));

            let silence = self.last_frame + SILENCE_LIMIT;
            let token_due = token_task.is_none();
            let position_deadline = self.futures.as_ref().and_then(futures::State::deadline);
            let request_deadline = self.orders.reply_deadline();
            tokio::select! {
                _ = tokio::time::sleep_until(request_deadline.unwrap_or(silence)), if request_deadline.is_some() => {
                    if let Some(task) = token_task.take() {
                        task.abort();
                    }
                    return disconnected("Kraken Futures order reply timed out".into());
                }
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        if let Some(task) = token_task.take() {
                            task.abort();
                        }
                        return SessionEnd::Shutdown;
                    };
                    self.handle_command(command);
                    while let Ok(command) = self.commands.try_recv() {
                        self.handle_command(command);
                    }
                }
                frame = self.socket.next() => {
                    match active_io(self.write_deadline(), read_frame(&mut self.socket, frame, VENUE)).await {
                        Ok(Some(text)) => {
                            self.last_frame = Instant::now();
                            if let Err(end) = self.on_text(&text) {
                                if let Some(task) = token_task.take() {
                                    task.abort();
                                }
                                return end;
                            }
                        }
                        Ok(None) => {
                            self.last_frame = Instant::now();
                        }
                        Err(reason) => {
                            if let Some(task) = token_task.take() {
                                task.abort();
                            }
                            return disconnected(reason);
                        }
                    }
                }
                _ = heartbeat.tick() => {
                    let req_id = self.orders.next_req_id();
                    let ping = json!({"method": "ping", "req_id": req_id}).to_string();
                    if let Err(error) = active_io(self.write_deadline(), send_text(&mut self.socket, ping)).await {
                        if let Some(task) = token_task.take() {
                            task.abort();
                        }
                        return disconnected(format!("Kraken ping failed: {error}"));
                    }
                }
                _ = sleep(next_token_refresh.saturating_duration_since(Instant::now())), if token_due => {
                    let rest = self.rest.clone();
                    token_task = Some(tokio::spawn(async move { rest.ws_token().await }));
                }
                res = async { token_task.as_mut().expect("guarded").await }, if token_task.is_some() => {
                    token_task = None;
                    match res {
                        Ok(Ok(token)) => {
                            self.ws_token = token;
                            next_token_refresh = Instant::now() + TOKEN_REFRESH_INTERVAL;
                        }
                        Ok(Err(error)) => {
                            crate::events::connection_rotate_failed(VENUE, format_args!("token refresh: {error}"));
                            next_token_refresh = Instant::now() + TOKEN_REFRESH_RETRY;
                        }
                        Err(error) => {
                            crate::events::connection_rotate_failed(VENUE, format_args!("token refresh task: {error}"));
                            next_token_refresh = Instant::now() + TOKEN_REFRESH_RETRY;
                        }
                    }
                }
                _ = tokio::time::sleep_until(position_deadline.unwrap_or(silence)), if position_deadline.is_some() => {
                    if let Some(task) = token_task.take() {
                        task.abort();
                    }
                    return SessionEnd::Fatal {
                        error: ExecutionError::new("Kraken Futures position unexplained by fills"),
                        connected: true,
                    };
                }
                _ = sleep(silence.saturating_duration_since(Instant::now())) => {
                    if let Some(task) = token_task.take() {
                        task.abort();
                    }
                    return disconnected(format!(
                        "Kraken silent for {}s",
                        SILENCE_LIMIT.as_secs()
                    ));
                }
            }
        }
    }

    fn handle_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        if self.futures.is_some() && self.commands.is_closed() {
            self.output.answered_locally(&command);
            self.output.emit_all(command.rejected(
                now,
                RejectReason::NotSent("Kraken Futures shutting down".into()),
            ));
            return;
        }
        self.untimed.take(&command);
        let now_unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        match command {
            WorkerCommand::Submit(request) => {
                let internal_id = request.internal_order_id.clone();
                if let Err(reason) = self.orders.queue_submit(request, now_unix_secs) {
                    self.output.emit(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: internal_id,
                        reason,
                        transaction_hash: None,
                    }));
                }
            }
            WorkerCommand::Cancel(request) => self.handle_cancel(request, now),
            WorkerCommand::CancelAll(requests) => {
                for request in requests {
                    self.handle_cancel(request, now);
                }
            }
            WorkerCommand::Replace(request) => {
                let reason = RejectReason::InvalidOrder(
                    "Kraken spot adapter does not support native modify".to_owned(),
                );
                let events = WorkerCommand::Replace(request).rejected(now, reason);
                self.output.emit_all(events);
            }
        }
    }

    fn handle_cancel(&mut self, request: monte_execution::CancelOrderRequest, now: u64) {
        let internal_id = request.internal_order_id.clone();
        match self.orders.queue_cancel(request) {
            CancelAction::Queued | CancelAction::Deferred => {}
            CancelAction::CancelledLocally => {
                self.output
                    .emit(VenueEvent::local(OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id: internal_id,
                        transaction_hash: None,
                    }));
            }
            CancelAction::Refused(reason) => {
                self.output
                    .emit(VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: now,
                        internal_order_id: internal_id,
                        reason,
                        transaction_hash: None,
                    }));
            }
        }
    }

    async fn flush(&mut self) -> Result<(), SessionEnd> {
        let deadline = self.write_deadline();
        loop {
            // Closing the sender leaves buffered commands readable. Check at
            // the wire boundary, including between writes of a queued batch.
            if self.futures.is_some() && self.commands.is_closed() {
                while let Ok(command) = self.commands.try_recv() {
                    self.handle_command(command);
                }
                self.output
                    .emit_all(self.orders.reject_unsent(now_timestamp_ns()));
                self.untimed.drain(&self.output);
                return Err(SessionEnd::Shutdown);
            }
            let requests = if self.futures.is_some() {
                self.orders.request_batch(&self.ws_token, 1)
            } else {
                self.orders.next_requests(&self.ws_token)
            };
            if requests.is_empty() {
                return Ok(());
            }
            for req in requests {
                let send_start = now_timestamp_ns();
                let result = active_io(deadline, send_text(&mut self.socket, req.text)).await;
                let send_done = result.is_ok().then(now_timestamp_ns);
                self.untimed
                    .sent(&self.output, &req.requests, send_start, send_done);
                if let Err(error) = result {
                    return Err(disconnected(format!("Kraken send failed: {error}")));
                }
            }
        }
    }

    fn on_text(&mut self, text: &str) -> Result<(), SessionEnd> {
        if let Some(state) = &mut self.futures {
            return state
                .dispatch(
                    text,
                    &mut self.orders,
                    &self.output,
                    futures::Phase::Trading,
                )
                .map_err(|error| SessionEnd::Fatal {
                    error,
                    connected: true,
                });
        }
        let value: Value = match serde_json::from_str(text) {
            Ok(value) => value,
            Err(error) => {
                return Err(disconnected(format!(
                    "Kraken sent invalid JSON ({error}): {text}"
                )));
            }
        };
        let now = now_timestamp_ns();
        match self.orders.on_message(&value, now) {
            Ok(events) => {
                if !events.is_empty() {
                    self.output.emit_all(events);
                }
                Ok(())
            }
            Err(error) => Err(SessionEnd::Fatal {
                error,
                connected: true,
            }),
        }
    }

    /// Cancel open orders over the socket (if connected) and then sweep this
    /// pair's remaining orders over REST (ignoring orders on other pairs so
    /// cleanup never aborts early).
    async fn cancel_everything(&mut self, connected: bool) {
        if connected {
            for text in self.orders.cancel_all_open_requests(&self.ws_token) {
                let _ = send_text(&mut self.socket, text).await;
            }
        }
        match self.rest.open_orders(self.orders.units(), false).await {
            Ok(open) => {
                for order in open {
                    if let Err(error) = self.rest.cancel_order_by_txid(&order.order_id).await {
                        crate::events::order_left_resting(
                            VENUE,
                            format_args!("{}: {error}", order.order_id),
                        );
                    }
                }
            }
            Err(error) => {
                crate::events::order_left_resting(VENUE, format_args!("open orders: {error}"));
            }
        }
    }
}

/// Connect to Kraken's authenticated WebSocket v2 endpoint and subscribe to
/// `executions`.
pub(super) async fn open_session(websocket_url: &str, token: &str) -> Result<Socket, String> {
    let mut socket = connect(websocket_url).await?;
    let subscribe = json!({
        "method": "subscribe",
        "params": {
            "channel": "executions",
            "snap_orders": false,
            "snap_trades": false,
            "order_status": true,
            "token": token,
        },
        "req_id": 1,
    })
    .to_string();
    within(
        HANDSHAKE_TIMEOUT,
        "Kraken subscribe send",
        send_text(&mut socket, subscribe),
    )
    .await?;

    within(
        HANDSHAKE_TIMEOUT,
        "Kraken executions subscribe ack",
        async {
            loop {
                let msg = next_json(&mut socket, VENUE).await?;
                if msg["method"].as_str() == Some("subscribe")
                    && msg["result"]["channel"].as_str() == Some("executions")
                {
                    if msg["success"].as_bool() == Some(true) {
                        return Ok(());
                    }
                    let error = msg["error"].as_str().unwrap_or("unknown subscribe error");
                    return Err(format!("Kraken executions subscribe refused: {error}"));
                }
                if msg["method"].as_str() == Some("subscribe")
                    && msg["success"].as_bool() == Some(false)
                {
                    let error = msg["error"].as_str().unwrap_or("unknown subscribe error");
                    return Err(format!("Kraken subscribe refused: {error}"));
                }
            }
        },
    )
    .await?;

    Ok(socket)
}

struct RestingKrakenOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a Rest,
    units: &'a OrderUnits,
}

impl RestingAtStartup for RestingKrakenOrders<'_> {
    type Order = OpenOrder;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let (own, other_pair) = self
            .runtime
            .block_on(self.rest.open_orders_partitioned(self.units))
            .map_err(ExecutionError::new)?;
        Ok(RestingOrders::with_other_market(
            own,
            other_pair.map(ExecutionError::new),
        ))
    }

    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(async {
                for order in orders {
                    self.rest.cancel_order_by_txid(&order.order_id).await?;
                }
                Ok::<(), String>(())
            })
            .map_err(ExecutionError::new)
    }
}
