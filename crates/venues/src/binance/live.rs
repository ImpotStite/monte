//! Binance order entry over WebSocket API + User Data Stream, on a worker thread.
//!
//! - **Spot**: one WebSocket API connection (`wss://ws-api.binance.com:443/ws-api/v3`)
//!   handles both order requests (`order.place`, `order.cancel`,
//!   `order.cancelReplace`, `openOrders.cancelAll`) and user data events
//!   (`executionReport`) subscribed via `userDataStream.subscribe.signature`.
//! - **USD-M Perpetual**: the Futures WebSocket API
//!   (`wss://ws-fapi.binance.com/ws-fapi/v1`) handles order requests
//!   (`order.place`, `order.cancel`, `order.modify`), REST handles
//!   `DELETE /fapi/v1/allOpenOrders`, and a dedicated listenKey User Data Stream
//!   (`wss://fstream.binance.com/private/ws/<listenKey>`, kept alive every 30 min)
//!   delivers `ORDER_TRADE_UPDATE` and `ACCOUNT_UPDATE`.

mod recovery;
mod rest;

use self::rest::Rest;
use super::orders::{BinanceOrders, CancelAllAction, OutboundWsRequest};
use super::signing::BinanceSigner;
use super::units::OrderUnits;
use super::{Category, MarketDefinition};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    Interrupt, SessionEnd, Socket, connect, disconnected, fatal, next_json, read_frame, send_text,
    spawn_session_with, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, RejectReason};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, interval};
use tokio_tungstenite::tungstenite::Message;

const VENUE: &str = "Binance";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const SILENCE_LIMIT: Duration = Duration::from_secs(60);
const LISTEN_KEY_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30 * 60);
/// Binance closes WebSocket connections after 24 h; proactively rotate sockets
/// at 23 h when no WS API requests are in flight so resting quotes stay live.
const PLANNED_RECONNECT_INTERVAL: Duration = Duration::from_secs(23 * 3600);
/// How soon to try a planned rotation again while requests are in flight.
const ROTATION_RETRY_BUSY: Duration = Duration::from_millis(100);
/// How soon to try a planned rotation again after it failed to connect.
const ROTATION_RETRY_FAILED: Duration = Duration::from_secs(30);
/// How long to keep reading a rotated-out socket for events Binance sent on it
/// before the new one took over.
const ROTATION_DRAIN_LIMIT: Duration = Duration::from_secs(5);

/// Everything needed to trade one Binance Spot or USD-M perpetual market live.
#[derive(Clone)]
pub struct BinanceLiveConfig {
    pub instrument: InstrumentId,
    pub category: Category,
    /// Binance symbol as the venue spells it, e.g. `BTCUSDT`.
    pub symbol: String,
    pub tick_size: f64,
    /// USD-M perpetual only: initial leverage to set at startup.
    pub leverage: Option<u32>,
    pub rest_url: String,
    pub ws_api_url: String,
    /// USD-M perpetual only: base URL for `/ws/<listenKey>` (e.g.
    /// `wss://fstream.binance.com/private/ws`).
    pub usdm_user_stream_url: Option<String>,
    pub api_key: String,
    pub api_secret: String,
}

/// Check the market and account, cancel any resting orders on the symbol, open
/// the trading session, and return `(WorkerVenue, MarketDefinition)`.
pub fn connect_binance_live_venue(
    config: BinanceLiveConfig,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    spawn_live_venue_with(config, RecoveryLimits::default())
}

pub(crate) fn spawn_live_venue_with(
    config: BinanceLiveConfig,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    spawn_live_venue_rotating(config, limits, PLANNED_RECONNECT_INTERVAL)
}

/// [`spawn_live_venue_with`], rotating the WebSocket session every
/// `rotate_after` instead of every 23 h.
pub(crate) fn spawn_live_venue_rotating(
    config: BinanceLiveConfig,
    limits: RecoveryLimits,
    rotate_after: Duration,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "binance-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, limits, rotate_after, command_rx, output)
                .map(|(definition, session)| (definition, session.run()))
        },
    )
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: BinanceLiveConfig,
    limits: RecoveryLimits,
    rotate_after: Duration,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(MarketDefinition, Session), String> {
    let signer_orders = BinanceSigner::new(config.api_key.clone(), config.api_secret.clone())?;
    let signer_rest = BinanceSigner::new(config.api_key, config.api_secret)?;
    let rest = Rest::new(
        &config.rest_url,
        config.category,
        config.symbol.clone(),
        signer_rest,
    )?;

    runtime.block_on(rest.sync_server_time())?;
    let definition = runtime.block_on(rest.fetch_definition())?;
    if definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "configured instrument {} does not match Binance {} {} ({})",
            config.instrument,
            config.category.as_str(),
            config.symbol,
            definition.instrument
        ));
    }
    let units = OrderUnits::from_definition(&definition)?;
    units.check_tick_size(config.tick_size)?;

    if config.category == Category::Perp {
        let leverage = config
            .leverage
            .ok_or_else(|| "Binance perp requires leverage".to_owned())?;
        runtime.block_on(async {
            rest.check_perp_one_way_mode().await?;
            rest.set_perp_leverage(leverage).await
        })?;
    }

    cancel_resting_at_startup(
        &mut RestingBinanceOrders {
            runtime,
            rest: &rest,
        },
        VENUE,
    )
    .map_err(|e| e.message().to_owned())?;

    let mut orders = BinanceOrders::new(
        config.instrument.clone(),
        config.category,
        config.symbol.clone(),
        definition.base.clone(),
        definition.quote.clone(),
        units,
        signer_orders,
        now_timestamp_ns(),
    );

    let session_start_ms = rest.adjusted_now_ms();
    let (ws_api, user_stream) = runtime.block_on(async {
        match config.category {
            Category::Perp => {
                let pos = rest.read_perp_position(&orders.units).await?;
                orders.set_starting_perp_position(pos);
            }
            Category::Spot => {
                let bal = rest.read_spot_base_balance(&definition.base).await?;
                orders.set_starting_spot_base_balance(bal);
            }
        }
        open_sockets(
            config.category,
            &config.ws_api_url,
            config.usdm_user_stream_url.as_deref(),
            &rest,
            &orders.signer,
        )
        .await
    })?;

    let now = Instant::now();
    Ok((
        definition,
        Session {
            category: config.category,
            ws_api_url: config.ws_api_url,
            usdm_user_stream_url: config.usdm_user_stream_url,
            rest,
            limits,
            rotate_after,
            orders,
            ws_api,
            user_stream,
            commands,
            output,
            untimed: UntimedRequests::default(),
            last_ws_api_frame: now,
            last_user_stream_frame: now,
            session_start_ms,
        },
    ))
}

async fn open_sockets(
    category: Category,
    ws_api_url: &str,
    usdm_user_stream_url: Option<&str>,
    rest: &Rest,
    signer: &BinanceSigner,
) -> Result<(Socket, Option<Socket>), String> {
    let mut ws_api = connect(ws_api_url).await?;
    match category {
        Category::Spot => {
            // Subscribe to Spot User Data Stream directly over the WS API.
            let mut params = BTreeMap::new();
            signer.sign_ws_params(&mut params, rest.adjusted_now_ms());
            let sub_req = json!({
                "id": "sub_user_data",
                "method": "userDataStream.subscribe.signature",
                "params": params,
            });
            within(
                HANDSHAKE_TIMEOUT,
                "Binance Spot userDataStream.subscribe.signature",
                async {
                    send_text(&mut ws_api, sub_req.to_string()).await?;
                    loop {
                        let msg = next_json(&mut ws_api, VENUE).await?;
                        if msg["id"].as_str() == Some("sub_user_data") {
                            let status = msg["status"].as_u64().unwrap_or(0);
                            if status == 200 {
                                return Ok(());
                            }
                            return Err(format!(
                                "userDataStream.subscribe.signature refused ({status}): {msg}"
                            ));
                        }
                    }
                },
            )
            .await?;
            Ok((ws_api, None))
        }
        Category::Perp => {
            let base = usdm_user_stream_url
                .ok_or_else(|| "Binance perp requires usdm_user_stream_url".to_owned())?;
            let listen_key = rest.create_listen_key().await?;
            let stream_url = format!("{}/{listen_key}", base.trim_end_matches('/'));
            // The listenKey grants read access to the account's user data
            // stream, so keep it out of errors that reach the logs.
            let user_stream = connect(&stream_url)
                .await
                .map_err(|error| error.replace(&listen_key, "<listenKey>"))?;
            Ok((ws_api, Some(user_stream)))
        }
    }
}

struct RestingBinanceOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a Rest,
}

impl RestingAtStartup for RestingBinanceOrders<'_> {
    type Order = u64;

    fn resting_orders(&mut self) -> Result<RestingOrders<u64>, ExecutionError> {
        let all = self
            .runtime
            .block_on(self.rest.all_open_orders())
            .map_err(ExecutionError::new)?;
        let mut own = Vec::new();
        let mut other_market = None;
        for (symbol, oid) in all {
            if symbol != self.rest.symbol() {
                if other_market.is_none() {
                    other_market = Some(ExecutionError::new(format!(
                        "Binance {} account has an open order (orderId={oid}) in another market \
                         {symbol}; refuse to start on a shared or misconfigured account",
                        self.rest.category().as_str()
                    )));
                }
                continue;
            }
            own.push(oid);
        }
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, _orders: &[u64]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(self.rest.cancel_all_open_orders())
            .map_err(ExecutionError::new)
    }
}

struct Session {
    category: Category,
    ws_api_url: String,
    usdm_user_stream_url: Option<String>,
    rest: Rest,
    limits: RecoveryLimits,
    rotate_after: Duration,
    orders: BinanceOrders,
    ws_api: Socket,
    user_stream: Option<Socket>,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
    last_ws_api_frame: Instant,
    last_user_stream_frame: Instant,
    session_start_ms: u64,
}

impl Session {
    async fn run(mut self) {
        let mut end = self.trade().await;
        while let SessionEnd::Disconnected(reason) = end {
            match self.recover(reason).await {
                Ok(()) => end = self.trade().await,
                Err(Interrupt::Lost(reason)) => end = SessionEnd::Disconnected(reason),
                Err(Interrupt::Shutdown) => {
                    end = SessionEnd::Shutdown;
                    break;
                }
                Err(Interrupt::Failed(error)) => {
                    end = fatal(error);
                    break;
                }
            }
        }
        match end {
            SessionEnd::Shutdown => {
                if let Err(error) = self.rest.cancel_all_open_orders().await {
                    eprintln!("Binance shutdown cancel_all_open_orders failed: {error}");
                }
                self.untimed.drain(&self.output);
            }
            SessionEnd::Fatal { error, .. } => {
                self.output.stop(error);
                if let Err(cancel_error) = self.rest.cancel_all_open_orders().await {
                    eprintln!("Binance fatal cancel_all_open_orders failed: {cancel_error}");
                }
                self.untimed.drain(&self.output);
                self.drain_after_fatal().await;
            }
            SessionEnd::Disconnected(_) => unreachable!(),
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        const MAX_KEEPALIVE_FAILURES: u8 = 3;

        let mut heartbeat = interval(HEARTBEAT_INTERVAL);
        heartbeat.tick().await;
        let mut keepalive = interval(LISTEN_KEY_KEEPALIVE_INTERVAL);
        keepalive.tick().await;
        let mut keepalive_needed = false;
        let mut keepalive_failures: u8 = 0;
        let rotation = tokio::time::sleep(self.rotate_after);
        tokio::pin!(rotation);

        loop {
            tokio::select! {
                cmd = self.commands.recv() => {
                    let Some(command) = cmd else {
                        return SessionEnd::Shutdown;
                    };
                    if let Some(end) = self.handle_command(command).await {
                        return end;
                    }
                }
                frame = self.ws_api.next() => {
                    match read_frame(&mut self.ws_api, frame, VENUE).await {
                        Ok(Some(text)) => {
                            self.last_ws_api_frame = Instant::now();
                            if let Some(end) = self.handle_ws_api_text(&text).await {
                                return end;
                            }
                        }
                        Ok(None) => {
                            self.last_ws_api_frame = Instant::now();
                        }
                        Err(reason) => return disconnected(reason),
                    }
                }
                frame = next_optional_frame(&mut self.user_stream), if self.user_stream.is_some() => {
                    let socket = self.user_stream.as_mut().expect("guarded by is_some");
                    match read_frame(socket, frame, VENUE).await {
                        Ok(Some(text)) => {
                            self.last_user_stream_frame = Instant::now();
                            if let Some(end) = self.handle_user_stream_text(&text).await {
                                return end;
                            }
                        }
                        Ok(None) => {
                            self.last_user_stream_frame = Instant::now();
                        }
                        Err(reason) => return disconnected(reason),
                    }
                }
                _ = heartbeat.tick() => {
                    if self.last_ws_api_frame.elapsed() >= SILENCE_LIMIT {
                        return disconnected("Binance ws_api connection silent".to_owned());
                    }
                    if self.user_stream.is_some()
                        && self.last_user_stream_frame.elapsed() >= SILENCE_LIMIT
                    {
                        return disconnected("Binance user stream connection silent".to_owned());
                    }
                    if let Err(e) = self.ws_api.send(Message::Ping(Vec::new().into())).await {
                        return disconnected(format!("Binance ws_api ping failed: {e}"));
                    }
                    if let Some(ref mut stream) = self.user_stream
                        && let Err(e) = stream.send(Message::Ping(Vec::new().into())).await
                    {
                        return disconnected(format!("Binance user stream ping failed: {e}"));
                    }
                    if keepalive_needed {
                        match self.rest.keepalive_listen_key().await {
                            Ok(()) => {
                                keepalive_needed = false;
                                keepalive_failures = 0;
                            }
                            Err(error) => {
                                keepalive_failures += 1;
                                if keepalive_failures >= MAX_KEEPALIVE_FAILURES {
                                    return disconnected(error);
                                }
                                eprintln!(
                                    "Binance listenKey keepalive retry {keepalive_failures}/\
                                     {MAX_KEEPALIVE_FAILURES} failed: {error}"
                                );
                            }
                        }
                    }
                }
                _ = &mut rotation => {
                    if !self.orders.inflight.is_empty() {
                        rotation.as_mut().reset(Instant::now() + ROTATION_RETRY_BUSY);
                        continue;
                    }
                    match self.rotate_sockets().await {
                        Ok(None) => {
                            rotation.as_mut().reset(Instant::now() + self.rotate_after);
                            keepalive_needed = false;
                            keepalive_failures = 0;
                            eprintln!("Binance: rotated WebSocket session before 24 h limit");
                        }
                        Ok(Some(end)) => return end,
                        Err(error) => {
                            rotation.as_mut().reset(Instant::now() + ROTATION_RETRY_FAILED);
                            eprintln!("Binance planned reconnect failed (will retry): {error}");
                        }
                    }
                }
                _ = keepalive.tick(), if self.category == Category::Perp => {
                    match self.rest.keepalive_listen_key().await {
                        Ok(()) => {
                            keepalive_needed = false;
                            keepalive_failures = 0;
                        }
                        Err(error) => {
                            keepalive_needed = true;
                            keepalive_failures = 1;
                            eprintln!(
                                "Binance listenKey keepalive failed (will retry): {error}"
                            );
                        }
                    }
                }
            }
        }
    }

    /// Open fresh WebSocket connection(s) before dropping the existing ones so
    /// resting orders stay on the book across Binance's 24 h connection limit.
    ///
    /// Nothing reads the old sockets while the new ones connect, so events
    /// Binance sent on them in that time wait there unread. Once the new ones
    /// carry the user data stream, the old ones are closed and read to their
    /// end, so no fill or order update is lost; an event sent on both is
    /// applied once, by trade ID and the terminal-order guards. Returns the
    /// session's end if one of those events ends it.
    async fn rotate_sockets(&mut self) -> Result<Option<SessionEnd>, String> {
        if let Err(error) = self.rest.sync_server_time().await {
            eprintln!("Binance rotate_sockets sync_server_time failed: {error}");
        }
        let (ws_api, user_stream) = open_sockets(
            self.category,
            &self.ws_api_url,
            self.usdm_user_stream_url.as_deref(),
            &self.rest,
            &self.orders.signer,
        )
        .await?;
        let old_ws_api = std::mem::replace(&mut self.ws_api, ws_api);
        let old_user_stream = std::mem::replace(&mut self.user_stream, user_stream);
        let now = Instant::now();
        self.last_ws_api_frame = now;
        self.last_user_stream_frame = now;
        // Spot user data events ride the WS API socket; USD-M ones the user
        // stream socket. Replies cannot be pending: rotation waits for an
        // empty in-flight set.
        if let Some(end) = self.drain_rotated_out(old_ws_api, Category::Spot).await {
            return Ok(Some(end));
        }
        if let Some(old) = old_user_stream
            && let Some(end) = self.drain_rotated_out(old, Category::Perp).await
        {
            return Ok(Some(end));
        }
        Ok(None)
    }

    /// Close a rotated-out socket and apply the user data events still on it,
    /// reading until Binance closes it or [`ROTATION_DRAIN_LIMIT`] passes.
    /// `carries` names the category whose user data events this socket
    /// carries; a Spot WS API socket's stream ends with `eventStreamTerminated`
    /// here, which is expected and not a disconnect.
    async fn drain_rotated_out(
        &mut self,
        mut socket: Socket,
        carries: Category,
    ) -> Option<SessionEnd> {
        if carries != self.category {
            let _ = socket.close(None).await;
            return None;
        }
        if let Err(error) = socket.send(Message::Close(None)).await {
            eprintln!("Binance rotated-out socket close failed: {error}");
        }
        let deadline = Instant::now() + ROTATION_DRAIN_LIMIT;
        loop {
            let frame = match tokio::time::timeout_at(deadline, socket.next()).await {
                Ok(frame) => frame,
                Err(_) => {
                    eprintln!(
                        "Binance rotated-out socket did not close within {ROTATION_DRAIN_LIMIT:?}"
                    );
                    return None;
                }
            };
            let text = match frame {
                Some(Ok(Message::Text(text))) => text.to_string(),
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return None,
                Some(Ok(_)) => continue,
            };
            let Ok(msg) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let now_ns = now_timestamp_ns();
            let applied = match carries {
                Category::Spot => {
                    let event = if msg.get("event").is_some() {
                        &msg["event"]
                    } else {
                        &msg
                    };
                    if msg.get("id").is_some()
                        || matches!(
                            event["e"].as_str(),
                            Some("eventStreamTerminated" | "serverShutdown")
                        )
                    {
                        continue;
                    }
                    self.orders.on_spot_stream_event(&msg, now_ns)
                }
                Category::Perp => {
                    if msg["e"].as_str() == Some("listenKeyExpired") {
                        continue;
                    }
                    self.orders.on_perp_stream_event(&msg, now_ns)
                }
            };
            match applied {
                Ok(events) => {
                    if !events.is_empty() {
                        self.output.emit_all(events);
                    }
                }
                Err(error) => return Some(fatal(error)),
            }
        }
    }

    async fn handle_command(&mut self, command: WorkerCommand) -> Option<SessionEnd> {
        let now_ns = now_timestamp_ns();
        let timestamp_ms = self.rest.adjusted_now_ms();
        self.untimed.take(&command);

        match &command {
            WorkerCommand::Submit(req) => {
                match self.orders.prepare_submit(req, now_ns, timestamp_ms) {
                    Ok(ws_req) => self.send_ws_request(ws_req).await,
                    Err(events) => {
                        self.untimed.drain(&self.output);
                        self.output.emit_all(events);
                        None
                    }
                }
            }
            WorkerCommand::Cancel(req) => {
                match self.orders.prepare_cancel(req, now_ns, timestamp_ms) {
                    Ok(ws_req) => self.send_ws_request(ws_req).await,
                    Err(events) => {
                        self.untimed.drain(&self.output);
                        self.output.emit_all(events);
                        None
                    }
                }
            }
            WorkerCommand::Replace(req) => {
                match self.orders.prepare_replace(req, now_ns, timestamp_ms) {
                    Ok(ws_req) => self.send_ws_request(ws_req).await,
                    Err(events) => {
                        self.untimed.drain(&self.output);
                        self.output.emit_all(events);
                        None
                    }
                }
            }
            WorkerCommand::CancelAll(reqs) => {
                match self.orders.prepare_cancel_all(reqs, timestamp_ms) {
                    CancelAllAction::NothingOpen => {
                        self.untimed.drain(&self.output);
                        None
                    }
                    CancelAllAction::Ws(ws_req) => self.send_ws_request(ws_req).await,
                    CancelAllAction::Rest { internal_order_ids } => {
                        let started = now_timestamp_ns();
                        let result = self.rest.cancel_all_open_orders_raw().await;
                        let reply_ts = now_timestamp_ns();
                        // The HTTP client returns only with the response, so
                        // nothing measures when the request was written.
                        self.untimed
                            .sent(&self.output, &internal_order_ids, started, None);
                        self.untimed.drain(&self.output);
                        let events = self.orders.on_rest_cancel_all_result(
                            &internal_order_ids,
                            result,
                            reply_ts,
                        );
                        if !events.is_empty() {
                            self.output.emit_all(events);
                        }
                        if let Some(reason) = self.orders.take_needs_recovery() {
                            return Some(disconnected(reason));
                        }
                        None
                    }
                }
            }
        }
    }

    async fn send_ws_request(&mut self, req: OutboundWsRequest) -> Option<SessionEnd> {
        let started = now_timestamp_ns();
        match send_text(&mut self.ws_api, req.payload).await {
            Ok(()) => {
                let done = now_timestamp_ns();
                self.untimed
                    .sent(&self.output, &req.internal_order_ids, started, Some(done));
                self.untimed.drain(&self.output);
                None
            }
            Err(error) => {
                self.untimed
                    .sent(&self.output, &req.internal_order_ids, started, None);
                self.untimed.drain(&self.output);
                Some(disconnected(format!("Binance ws_api send failed: {error}")))
            }
        }
    }

    async fn handle_ws_api_text(&mut self, text: &str) -> Option<SessionEnd> {
        let msg: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(error) => {
                return Some(disconnected(format!(
                    "Binance ws_api invalid JSON ({error}): {text}"
                )));
            }
        };
        let now_ns = now_timestamp_ns();
        if msg.get("id").is_some() {
            match self.orders.on_ws_reply(&msg, now_ns) {
                Ok(events) => {
                    if !events.is_empty() {
                        self.output.emit_all(events);
                    }
                    if let Some(reason) = self.orders.take_needs_recovery() {
                        return Some(disconnected(reason));
                    }
                }
                Err(error) => return Some(fatal(error)),
            }
            return self.send_deferred_cancels().await;
        }
        // Spot user data events arrive on the same WS API socket.
        if self.category == Category::Spot {
            let event = if msg.get("event").is_some() {
                &msg["event"]
            } else {
                &msg
            };
            if event["e"].as_str() == Some("eventStreamTerminated")
                || event["e"].as_str() == Some("serverShutdown")
            {
                return Some(disconnected(format!(
                    "Binance Spot stream event: {}",
                    event["e"]
                )));
            }
            match self.orders.on_spot_stream_event(&msg, now_ns) {
                Ok(events) => {
                    if !events.is_empty() {
                        self.output.emit_all(events);
                        return self.send_deferred_cancels().await;
                    }
                }
                Err(error) => return Some(fatal(error)),
            }
        }
        None
    }

    async fn handle_user_stream_text(&mut self, text: &str) -> Option<SessionEnd> {
        let msg: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(error) => {
                return Some(disconnected(format!(
                    "Binance user stream invalid JSON ({error}): {text}"
                )));
            }
        };
        if msg["e"].as_str() == Some("listenKeyExpired") {
            return Some(disconnected("Binance listenKeyExpired".to_owned()));
        }
        let now_ns = now_timestamp_ns();
        match self.orders.on_perp_stream_event(&msg, now_ns) {
            Ok(events) => {
                if !events.is_empty() {
                    self.output.emit_all(events);
                    return self.send_deferred_cancels().await;
                }
                None
            }
            Err(error) => Some(fatal(error)),
        }
    }

    // Either the placement reply or a user data event can confirm an order first.
    async fn send_deferred_cancels(&mut self) -> Option<SessionEnd> {
        let deferred = self
            .orders
            .drain_deferred_cancels(self.rest.adjusted_now_ms());
        for req in deferred {
            if let Err(error) = send_text(&mut self.ws_api, req.payload).await {
                return Some(disconnected(format!(
                    "Binance deferred cancel send failed: {error}"
                )));
            }
        }
        None
    }

    /// After a fatal error, keep draining commands until the strategy drops the
    /// venue so every command gets timed and rejected cleanly.
    async fn drain_after_fatal(&mut self) {
        while let Some(command) = self.commands.recv().await {
            let events = command.rejected(
                now_timestamp_ns(),
                RejectReason::NotSent("Binance venue stopped after fatal error".to_owned()),
            );
            self.output.answered_locally(&command);
            self.output.emit_all(events);
        }
    }
}

async fn next_optional_frame(
    stream: &mut Option<Socket>,
) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
    match stream.as_mut() {
        Some(socket) => socket.next().await,
        None => std::future::pending().await,
    }
}
