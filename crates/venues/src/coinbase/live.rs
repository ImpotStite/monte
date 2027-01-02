//! Coinbase Advanced Trade spot order entry, on a worker thread (`coinbase-oe`).
//!
//! Startup checks the product on `GET /api/v3/brokerage/products/{product_id}`
//! (verifying `SPOT`, tradability, canonical instrument ID, and tick size),
//! cancels any orders resting on the product (refusing to start if the account
//! rests orders on another product), reads the starting base balance, and opens
//! the authenticated `user` + `heartbeats` WebSocket.
//!
//! From then on, submits go over `POST /api/v3/brokerage/orders` and cancels
//! are batched over `POST /api/v3/brokerage/orders/batch_cancel`, while fills,
//! cancels, and terminal states arrive on the `user` WebSocket channel. A lost
//! or silent WebSocket, a sequence gap, or an ambiguous REST send triggers
//! recovery (reconnect, cancel resting orders, settle open orders from REST,
//! and confirm the base balance). Any order or fill the strategy did not place,
//! an auth error, or an unrecoverable balance mismatch is fatal and cancels
//! open orders on the product before stopping.

mod recovery;
pub(crate) mod rest;

use super::orders::{
    CoinbaseOrders, CreateOrderReply, PreparedCancel, PreparedSubmit, WsUserOrder,
    classify_cancel_failure,
};
use super::signing::CoinbaseSigner;
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, drain_commands_after_fatal, fatal, next_json,
    read_frame, send_json, spawn_session, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, Stamp, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActionLifecycleTimestamps, InstrumentId, InternalOrderId, Timestamp};
use monte_execution::{ExecutionError, RejectReason};
pub(crate) use rest::Rest;
use rest::{RestCancelOutcome, RestCreateOutcome, RestError};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

pub(super) const VENUE: &str = "Coinbase";

/// Default production Advanced Trade REST base URL.
pub const DEFAULT_BROKERAGE_REST_URL: &str = "https://api.coinbase.com";
/// Default production Advanced Trade User WebSocket URL.
pub const DEFAULT_USER_WS_URL: &str = "wss://advanced-trade-ws-user.coinbase.com";

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const SILENCE_LIMIT: Duration = Duration::from_secs(60);
const SHUTDOWN_SEND_GRACE: Duration = Duration::from_secs(5);

/// Everything the worker needs to trade one Coinbase spot product.
#[derive(Clone)]
pub struct CoinbaseLiveConfig {
    pub instrument: InstrumentId,
    /// Native Coinbase product ID, e.g. `MON-USD` or `BTC-USD`.
    pub product_id: String,
    pub tick_size: f64,
    /// Advanced Trade REST base URL (`https://api.coinbase.com`).
    pub rest_url: String,
    /// Advanced Trade authenticated user WebSocket URL
    /// (`wss://advanced-trade-ws-user.coinbase.com`).
    pub websocket_url: String,
    /// CDP API key name (`organizations/{org}/apiKeys/{key}` or UUID).
    pub api_key_name: String,
    /// CDP API private key (Ed25519 PKCS#8 PEM / raw base64, or ECDSA P-256 PEM).
    pub private_key: String,
}

/// Check the product and account, cancel resting orders, open the `user`
/// WebSocket, and start the worker thread. Places no order.
pub fn connect_coinbase_live_venue(
    config: CoinbaseLiveConfig,
) -> Result<WorkerVenue, ExecutionError> {
    let signer = CoinbaseSigner::new(&config.api_key_name, &config.private_key)
        .map_err(ExecutionError::new)?;
    spawn_live_venue_with(config, signer, RecoveryLimits::default())
}

/// Start the worker with custom recovery limits (used by tests).
pub(crate) fn spawn_live_venue_with(
    config: CoinbaseLiveConfig,
    signer: CoinbaseSigner,
    limits: RecoveryLimits,
) -> Result<WorkerVenue, ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session(
        VENUE,
        "coinbase-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, signer, limits, command_rx, output).map(Session::run)
        },
    )
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: CoinbaseLiveConfig,
    signer: CoinbaseSigner,
    limits: RecoveryLimits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<Session, String> {
    let rest = Rest::new(&config.rest_url, signer.clone())?;
    let units = runtime.block_on(async {
        let product = rest.get_product(&config.product_id).await?;
        let (definition, units) = product.into_spot_definition()?;
        if definition.instrument != config.instrument.as_str() {
            return Err(format!(
                "Coinbase names product {} {}, not {}",
                config.product_id, definition.instrument, config.instrument
            ));
        }
        units.check_tick_size(config.tick_size)?;
        Ok::<_, String>(units)
    })?;

    // Cancel resting orders on our product; refuse orders on other products.
    let mut startup = StartupSweeper {
        rest: &rest,
        product_id: &config.product_id,
        runtime,
    };
    cancel_resting_at_startup(&mut startup, VENUE).map_err(|e| e.to_string())?;

    let (initial_base_balance, socket, next_seq) = runtime.block_on(async {
        let initial_base = rest.currency_balance(&units.base_currency).await?;
        let (socket, next_seq) =
            open_user_socket(&config.websocket_url, &config.product_id, &signer).await?;
        Ok::<_, String>((initial_base, socket, next_seq))
    })?;

    let orders = CoinbaseOrders::new(
        config.instrument.clone(),
        units,
        now_timestamp_ns(),
        initial_base_balance,
    );

    Ok(Session {
        websocket_url: config.websocket_url,
        rest,
        signer,
        orders,
        commands,
        output,
        limits,
        socket: Some(socket),
        expected_seq: next_seq,
    })
}

struct StartupSweeper<'a> {
    rest: &'a Rest,
    product_id: &'a str,
    runtime: &'a tokio::runtime::Runtime,
}

impl RestingAtStartup for StartupSweeper<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        let orders = self
            .runtime
            .block_on(self.rest.list_open_orders())
            .map_err(ExecutionError::new)?;
        let mut ours = Vec::new();
        let mut other_market = None;
        for order in orders {
            if order.product_id != self.product_id {
                if other_market.is_none() {
                    let product = if order.product_id.is_empty() {
                        "<empty>"
                    } else {
                        &order.product_id
                    };
                    other_market = Some(ExecutionError::new(format!(
                        "{VENUE}: account has resting order {} on another product {product} \
                         (expected {})",
                        order.order_id, self.product_id
                    )));
                }
                continue;
            }
            if !order.order_id.is_empty() {
                ours.push(order.order_id);
            }
        }
        Ok(RestingOrders::with_other_market(ours, other_market))
    }

    fn cancel(&mut self, orders: &[String]) -> Result<(), ExecutionError> {
        for chunk in orders.chunks(50) {
            self.runtime
                .block_on(self.rest.batch_cancel(chunk))
                .map_err(|e| ExecutionError::new(format!("startup cancel failed: {e:?}")))?;
        }
        Ok(())
    }
}

/// Connect to Coinbase's authenticated user WebSocket and subscribe to `user`
/// and `heartbeats` for `product_id`.
pub(super) async fn open_user_socket(
    websocket_url: &str,
    product_id: &str,
    signer: &CoinbaseSigner,
) -> Result<(Socket, Option<u64>), String> {
    let mut socket = connect(websocket_url).await?;
    let user_jwt = signer.build_ws_jwt()?;
    send_json(
        &mut socket,
        &json!({
            "type": "subscribe",
            "product_ids": [product_id],
            "channel": "user",
            "jwt": user_jwt,
        }),
    )
    .await?;

    let hb_jwt = signer.build_ws_jwt()?;
    send_json(
        &mut socket,
        &json!({
            "type": "subscribe",
            "product_ids": [product_id],
            "channel": "heartbeats",
            "jwt": hb_jwt,
        }),
    )
    .await?;

    // Wait until both `user` and `heartbeats` subscriptions are confirmed,
    // failing fast on an auth/subscribe error frame.
    let next_seq = within(HANDSHAKE_TIMEOUT, "Coinbase user subscription", async {
        let mut user_confirmed = false;
        let mut heartbeats_confirmed = false;
        let mut last_seq = None;
        loop {
            let msg = next_json(&mut socket, VENUE).await?;
            if msg["type"].as_str() == Some("error") {
                let reason = msg["message"]
                    .as_str()
                    .or_else(|| msg["reason"].as_str())
                    .unwrap_or("subscription rejected");
                return Err(format!("Coinbase user WebSocket error: {reason}"));
            }
            if let Some(seq) = msg["sequence_num"].as_u64() {
                last_seq = Some(seq + 1);
            }
            match msg["channel"].as_str() {
                Some("user") => user_confirmed = true,
                Some("heartbeats") => heartbeats_confirmed = true,
                Some("subscriptions") => {
                    if let Some(events) = msg["events"].as_array() {
                        for event in events {
                            if let Some(subs) = event["subscriptions"].as_object() {
                                if subs.contains_key("user") {
                                    user_confirmed = true;
                                }
                                if subs.contains_key("heartbeats") {
                                    heartbeats_confirmed = true;
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
            if user_confirmed && heartbeats_confirmed {
                return Ok(last_seq);
            }
        }
    })
    .await?;

    Ok((socket, next_seq))
}

enum RestTaskResult {
    Create {
        internal_order_id: InternalOrderId,
        result: Result<RestCreateOutcome, RestError>,
    },
    Cancel {
        cancels: Vec<PreparedCancel>,
        result: Result<RestCancelOutcome, RestError>,
    },
}

struct Session {
    websocket_url: String,
    rest: Rest,
    signer: CoinbaseSigner,
    orders: CoinbaseOrders,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    limits: RecoveryLimits,
    socket: Option<Socket>,
    expected_seq: Option<u64>,
}

impl Session {
    async fn run(mut self) {
        let mut untimed = UntimedRequests::default();
        loop {
            let Some(socket) = self.socket.take() else {
                break;
            };
            match self.run_connected(socket, &mut untimed).await {
                SessionEnd::Shutdown => {
                    untimed.drain(&self.output);
                    if self.orders.has_open_orders() {
                        self.cancel_everything().await;
                    }
                    return;
                }
                SessionEnd::Fatal { error, .. } => {
                    untimed.drain(&self.output);
                    self.output.stop(error);
                    self.cancel_everything().await;
                    drain_commands_after_fatal(&mut self.commands, &self.output).await;
                    return;
                }
                SessionEnd::Disconnected(cause) => {
                    untimed.drain(&self.output);
                    match recovery::recover(
                        &self.websocket_url,
                        &self.rest,
                        &self.signer,
                        &mut self.orders,
                        &mut self.commands,
                        &mut self.output,
                        self.limits,
                        &cause,
                    )
                    .await
                    {
                        Ok(Some((socket, next_seq))) => {
                            self.socket = Some(socket);
                            self.expected_seq = next_seq;
                            crate::events::connection_restored(VENUE);
                        }
                        Ok(None) => {
                            if self.orders.has_open_orders() {
                                self.cancel_everything().await;
                            }
                            return;
                        }
                        Err(error) => {
                            self.output.stop(error);
                            self.cancel_everything().await;
                            drain_commands_after_fatal(&mut self.commands, &self.output).await;
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn run_connected(
        &mut self,
        mut socket: Socket,
        untimed: &mut UntimedRequests,
    ) -> SessionEnd {
        let mut in_flight: JoinSet<RestTaskResult> = JoinSet::new();
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        heartbeat.tick().await; // consume immediate tick
        let mut last_frame_at = Instant::now();

        loop {
            tokio::select! {
                biased;

                // 1. Inbound WebSocket frames (fills, cancels, heartbeats).
                frame = socket.next() => {
                    match read_frame(&mut socket, frame, VENUE).await {
                        Ok(Some(text)) => {
                            last_frame_at = Instant::now();
                            if let Some(end) = self.handle_ws_text(&text) {
                                in_flight.abort_all();
                                return end;
                            }
                        }
                        Ok(None) => {
                            // Control frame (Ping/Pong) does not reset the
                            // application-level silence timer; Coinbase's
                            // `heartbeats` channel delivers JSON frames ~1/s.
                        }
                        Err(reason) => {
                            in_flight.abort_all();
                            return disconnected(reason);
                        }
                    }
                }

                // 2. Completed REST requests (CreateOrder / batch_cancel).
                Some(joined) = in_flight.join_next(), if !in_flight.is_empty() => {
                    match joined {
                        Ok(task_result) => {
                            if let Some(end) = self.handle_rest_result(task_result, untimed) {
                                in_flight.abort_all();
                                return end;
                            }
                        }
                        Err(join_err) => {
                            in_flight.abort_all();
                            return fatal(ExecutionError::new(format!(
                                "{VENUE} REST task panicked: {join_err}"
                            )));
                        }
                    }
                }

                // 3. Commands from the strategy thread.
                maybe_cmd = self.commands.recv() => {
                    let Some(first) = maybe_cmd else {
                        // Strategy dropped the venue: wait briefly for any
                        // in-flight cancels to complete.
                        self.drain_in_flight_on_shutdown(&mut in_flight, untimed).await;
                        return SessionEnd::Shutdown;
                    };
                    let mut batch = vec![first];
                    while let Ok(cmd) = self.commands.try_recv() {
                        batch.push(cmd);
                    }
                    self.dispatch_commands(batch, &mut in_flight, untimed);
                }

                // 4. Keepalive ping & silence detection.
                _ = heartbeat.tick() => {
                    if last_frame_at.elapsed() >= SILENCE_LIMIT {
                        in_flight.abort_all();
                        return disconnected(format!(
                            "{VENUE} user WebSocket silent for {:?}",
                            SILENCE_LIMIT
                        ));
                    }
                    if let Err(error) = socket.send(Message::Ping(Vec::new().into())).await {
                        in_flight.abort_all();
                        return disconnected(format!("{VENUE} ping failed: {error}"));
                    }
                }
            }
        }
    }

    fn dispatch_commands(
        &mut self,
        commands: Vec<WorkerCommand>,
        in_flight: &mut JoinSet<RestTaskResult>,
        untimed: &mut UntimedRequests,
    ) {
        let mut submits: Vec<PreparedSubmit> = Vec::new();
        let mut cancels: Vec<PreparedCancel> = Vec::new();
        let received = now_timestamp_ns();

        for command in commands {
            let now = now_timestamp_ns();
            match command {
                WorkerCommand::Submit(request) => match self.orders.prepare_submit(request, now) {
                    Ok(prepared) => {
                        untimed.take_id(prepared.internal_order_id.clone(), received);
                        submits.push(prepared);
                    }
                    Err(event) => {
                        self.output.time(
                            event.event.internal_order_id().clone(),
                            ActionLifecycleTimestamps::default(),
                        );
                        self.output.emit(event);
                    }
                },
                WorkerCommand::Cancel(request) => match self.orders.prepare_cancel(request, now) {
                    Ok(prepared) => {
                        untimed.take_id(prepared.internal_order_id.clone(), received);
                        cancels.push(prepared);
                    }
                    Err(event) => {
                        self.output.time(
                            event.event.internal_order_id().clone(),
                            ActionLifecycleTimestamps::default(),
                        );
                        self.output.emit(event);
                    }
                },
                WorkerCommand::CancelAll(requests) => {
                    for request in requests {
                        match self.orders.prepare_cancel(request, now) {
                            Ok(prepared) => {
                                untimed.take_id(prepared.internal_order_id.clone(), received);
                                cancels.push(prepared);
                            }
                            Err(event) => {
                                self.output.time(
                                    event.event.internal_order_id().clone(),
                                    ActionLifecycleTimestamps::default(),
                                );
                                self.output.emit(event);
                            }
                        }
                    }
                }
                WorkerCommand::Replace(request) => {
                    let cmd = WorkerCommand::Replace(request);
                    let events = cmd.rejected(
                        now,
                        RejectReason::InvalidOrder(
                            "Coinbase spot order entry does not support native modify".to_owned(),
                        ),
                    );
                    self.output.answered_locally(&cmd);
                    self.output.emit_all(events);
                }
            }
        }

        // Batch queued cancels into one `batch_cancel` call (chunks of 50).
        for chunk in cancels.chunks(50) {
            let chunk_vec = chunk.to_vec();
            let order_ids: Vec<String> =
                chunk_vec.iter().map(|c| c.venue_order_id.clone()).collect();
            let rest = self.rest.clone();
            in_flight.spawn(async move {
                let result = rest.batch_cancel(&order_ids).await;
                RestTaskResult::Cancel {
                    cancels: chunk_vec,
                    result,
                }
            });
        }

        // Send each submit concurrently over REST.
        for submit in submits {
            let rest = self.rest.clone();
            in_flight.spawn(async move {
                let result = rest.create_order(&submit.payload).await;
                RestTaskResult::Create {
                    internal_order_id: submit.internal_order_id,
                    result,
                }
            });
        }
    }

    fn handle_rest_result(
        &mut self,
        result: RestTaskResult,
        untimed: &mut UntimedRequests,
    ) -> Option<SessionEnd> {
        let now = now_timestamp_ns();
        match result {
            RestTaskResult::Create {
                internal_order_id,
                result,
            } => match result {
                Ok(outcome) => {
                    untimed.sent(
                        &self.output,
                        [&internal_order_id],
                        outcome.send_start_ts,
                        None,
                    );
                    let events =
                        self.orders
                            .apply_create_reply(&internal_order_id, outcome.reply, now);
                    events
                        .map(|events| self.output.emit_all(events))
                        .err()
                        .map(fatal)
                }
                Err(RestError::RateLimited {
                    message,
                    send_start_ts,
                }) => {
                    untimed.sent(&self.output, [&internal_order_id], send_start_ts, None);
                    let events = self.orders.apply_create_reply(
                        &internal_order_id,
                        CreateOrderReply::Rejected {
                            reason: RejectReason::RateLimited(message),
                        },
                        now,
                    );
                    events
                        .map(|events| self.output.emit_all(events))
                        .err()
                        .map(fatal)
                }
                Err(RestError::Auth {
                    message,
                    send_start_ts,
                }) => {
                    if let Some(start) = send_start_ts {
                        untimed.sent(&self.output, [&internal_order_id], start, None);
                    } else {
                        untimed.not_sent(&self.output, &internal_order_id);
                    }
                    Some(fatal(ExecutionError::new(message)))
                }
                Err(RestError::Transport {
                    message,
                    send_start_ts,
                }) => {
                    untimed.sent(&self.output, [&internal_order_id], send_start_ts, None);
                    Some(disconnected(message))
                }
            },
            RestTaskResult::Cancel { cancels, result } => {
                let ids: Vec<&InternalOrderId> =
                    cancels.iter().map(|c| &c.internal_order_id).collect();
                match result {
                    Ok(outcome) => {
                        untimed.sent(&self.output, ids, outcome.send_start_ts, None);
                        let mut seen =
                            std::collections::HashSet::with_capacity(outcome.results.len());
                        for item in &outcome.results {
                            seen.insert(item.order_id.as_str());
                            if let Some(event) = self.orders.apply_cancel_result(item, now) {
                                self.output.emit(event);
                            }
                        }
                        for cancel in &cancels {
                            if !seen.contains(cancel.venue_order_id.as_str()) {
                                let events = self.orders.mark_cancel_failed(
                                    &cancel.internal_order_id,
                                    RejectReason::VenueError(
                                        "order omitted from Coinbase batch_cancel results"
                                            .to_owned(),
                                    ),
                                    now,
                                );
                                self.output.emit_all(events);
                            }
                        }
                        None
                    }
                    Err(RestError::RateLimited {
                        message,
                        send_start_ts,
                    }) => {
                        untimed.sent(&self.output, ids, send_start_ts, None);
                        let events = self.orders.reject_cancels(
                            &cancels,
                            RejectReason::RateLimited(message),
                            now,
                        );
                        self.output.emit_all(events);
                        None
                    }
                    Err(RestError::Auth {
                        message,
                        send_start_ts,
                    }) => {
                        if let Some(start) = send_start_ts {
                            untimed.sent(&self.output, ids, start, None);
                        } else {
                            for id in ids {
                                untimed.not_sent(&self.output, id);
                            }
                        }
                        Some(fatal(ExecutionError::new(message)))
                    }
                    Err(RestError::Transport {
                        message,
                        send_start_ts,
                    }) => {
                        untimed.sent(&self.output, ids, send_start_ts, None);
                        Some(disconnected(message))
                    }
                }
            }
        }
    }

    fn handle_ws_text(&mut self, text: &str) -> Option<SessionEnd> {
        let msg: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(error) => {
                return Some(disconnected(format!(
                    "{VENUE} sent invalid JSON ({error}): {text}"
                )));
            }
        };
        if msg["type"].as_str() == Some("error") {
            let reason = msg["message"]
                .as_str()
                .or_else(|| msg["reason"].as_str())
                .unwrap_or("unknown websocket error");
            return Some(fatal(ExecutionError::new(format!(
                "{VENUE} user WebSocket error: {reason}"
            ))));
        }
        if let Some(seq) = msg["sequence_num"].as_u64() {
            if let Some(expected) = self.expected_seq
                && seq != expected
            {
                return Some(disconnected(format!(
                    "{VENUE} user WebSocket sequence gap: expected {expected}, got {seq}"
                )));
            }
            self.expected_seq = Some(seq + 1);
        }
        if msg["channel"].as_str() != Some("user") {
            return None;
        }
        let now = now_timestamp_ns();
        let stamp =
            parse_rfc3339_ns(msg["timestamp"].as_str()).map_or(Stamp::Local(now), Stamp::Venue);
        let events = msg["events"].as_array()?;
        for event in events {
            let Some(orders) = event["orders"].as_array() else {
                continue;
            };
            for raw in orders {
                let ws_order: WsUserOrder = match serde_json::from_value(raw.clone()) {
                    Ok(o) => o,
                    Err(error) => {
                        return Some(fatal(ExecutionError::new(format!(
                            "{VENUE} malformed user order event: {error}"
                        ))));
                    }
                };
                match self.orders.apply_order_update(&ws_order, stamp) {
                    Ok(order_events) => self.output.emit_all(order_events),
                    Err(error) => return Some(fatal(error)),
                }
            }
        }
        None
    }

    async fn drain_in_flight_on_shutdown(
        &mut self,
        in_flight: &mut JoinSet<RestTaskResult>,
        untimed: &mut UntimedRequests,
    ) {
        let deadline = Instant::now() + SHUTDOWN_SEND_GRACE;
        while !in_flight.is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                in_flight.abort_all();
                break;
            }
            match tokio::time::timeout(remaining, in_flight.join_next()).await {
                Ok(Some(Ok(result))) => {
                    let _ = self.handle_rest_result(result, untimed);
                }
                _ => {
                    in_flight.abort_all();
                    break;
                }
            }
        }
    }

    /// Best-effort cancel of every open order on our product over REST (called
    /// on fatal errors and when dropping the venue with orders open). Runs up
    /// to two rounds so an order that landed right after `abort_all()` is
    /// still caught.
    async fn cancel_everything(&self) {
        let known = self.orders.open_venue_order_ids();
        cancel_all_resting(&self.rest, self.orders.product_id(), known).await;
    }
}

/// [`Session::cancel_everything`], given the `known` open orders' venue IDs.
pub(super) async fn cancel_all_resting(rest: &Rest, product_id: &str, mut known: Vec<String>) {
    for round in 0..2 {
        let mut ids = std::mem::take(&mut known);
        match rest.list_open_orders_for(Some(product_id)).await {
            Ok(remote) => {
                for order in remote {
                    if !order.order_id.is_empty() && !ids.contains(&order.order_id) {
                        ids.push(order.order_id);
                    }
                }
            }
            Err(error) => {
                let cause = format!("open orders: {error}");
                // With nothing to cancel, this returns below.
                if round == 0 && !ids.is_empty() {
                    crate::events::order_cancel_failed(Some(VENUE), None, cause);
                } else {
                    crate::events::order_left_resting(VENUE, cause);
                }
            }
        }
        if ids.is_empty() {
            return;
        }
        for chunk in ids.chunks(50) {
            match rest.batch_cancel(chunk).await {
                Ok(outcome) => {
                    for item in outcome.results.iter().filter(|item| !item.success) {
                        let (id, reason) = (&item.order_id, &item.failure_reason);
                        if round == 0 {
                            crate::events::order_cancel_failed(Some(VENUE), Some(id), reason);
                        } else if !matches!(
                            classify_cancel_failure(reason),
                            RejectReason::OrderAlreadyFilled | RejectReason::OrderNotLive(_)
                        ) {
                            crate::events::order_left_resting(
                                VENUE,
                                format_args!("{id}: {reason}"),
                            );
                        }
                    }
                }
                Err(error) if round == 0 => {
                    crate::events::order_cancel_failed(
                        Some(VENUE),
                        None,
                        format_args!("{error:?}"),
                    );
                }
                Err(error) => {
                    crate::events::order_left_resting(VENUE, format_args!("{error:?}"));
                }
            }
        }
        if round == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

pub(super) fn parse_rfc3339_ns(text: Option<&str>) -> Option<Timestamp> {
    let text = text?.trim();
    if text.is_empty() {
        return None;
    }
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()?
        .timestamp_nanos_opt()
        .and_then(|ns| u64::try_from(ns).ok())
}
