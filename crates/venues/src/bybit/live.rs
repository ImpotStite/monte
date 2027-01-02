//! Bybit V5 order entry (spot and linear perpetuals) on a `bybit-oe` worker
//! thread.
//!
//! Uses two authenticated websockets and REST:
//! - Private WS (`/v5/private`): `order.<category>` and `execution.<category>`.
//! - Trade WS (`/v5/trade`): `order.create`, `order.cancel`, and their batches.
//! - REST (`/v5/...`): startup checks, leverage, `cancel-all`, and recovery.

mod recovery;

use super::orders::{
    BybitOrders, TradeReplyOutcome, non_empty_str, parse_coin_wallet_balance, parse_linear_position,
};
use super::signing::{BybitSigner, now_unix_ms};
use super::units::OrderUnits;
use super::{Category, MarketDefinition, MarketId, check_ret_code, fetch_instrument_info, resolve};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, drain_commands_after_fatal, fatal, next_json,
    read_frame, send_json, send_text, spawn_session_with, within,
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
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

const VENUE: &str = "Bybit";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// Bybit recommends pinging private and trade websockets every 20 seconds.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
/// No frame on either socket for this long means the connection is dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(50);

/// Everything the worker needs to trade one Bybit spot or linear perpetual.
#[derive(Clone)]
pub struct BybitLiveConfig {
    pub instrument: InstrumentId,
    pub category: Category,
    pub symbol: String,
    pub tick_size: f64,
    /// Linear perpetual only (`Some` for linear, `None` for spot).
    pub leverage: Option<f64>,
    pub rest_url: String,
    pub private_ws_url: String,
    pub trade_ws_url: String,
    pub api_key: String,
    pub api_secret: String,
}

/// Startup metadata returned to the runtime once the session is ready.
#[derive(Clone, Debug)]
pub struct BybitStartupInfo {
    pub definition: MarketDefinition,
    pub uid: Option<String>,
}

/// Connect to Bybit, run startup checks and cancels, and start the `bybit-oe`
/// worker thread. Places no order.
pub fn connect_bybit_live_venue(
    config: BybitLiveConfig,
) -> Result<(WorkerVenue, BybitStartupInfo), ExecutionError> {
    spawn_live_venue_with(config, RecoveryLimits::default())
}

pub(crate) fn spawn_live_venue_with(
    config: BybitLiveConfig,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, BybitStartupInfo), ExecutionError> {
    let signer =
        BybitSigner::new(&config.api_key, &config.api_secret).map_err(ExecutionError::new)?;
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "bybit-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, signer, limits, command_rx, output)
                .map(|(info, session)| (info, session.run()))
        },
    )
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: BybitLiveConfig,
    signer: BybitSigner,
    limits: RecoveryLimits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(BybitStartupInfo, Session), String> {
    let rest = Rest::new(&config.rest_url, signer.clone())?;
    let (uid, server_time_ms, definition, units, leverage_str) = runtime.block_on(async {
        let (uid, server_time_ms) = rest.query_api_uid().await?;
        let market = MarketId {
            category: config.category,
            symbol: config.symbol.clone(),
        };
        let info = fetch_instrument_info(&rest.http, &rest.rest_url, &market).await?;
        if let Some(status) = info.status.as_deref()
            && status != "Trading"
        {
            return Err(format!(
                "Bybit {} {} status is {status:?}, not \"Trading\"",
                config.category.as_str(),
                config.symbol
            ));
        }
        let mut listed = BTreeMap::new();
        listed.insert(config.category, vec![info.clone()]);
        let definition = resolve(&[market], &listed)?
            .into_iter()
            .next()
            .ok_or_else(|| format!("Bybit failed to resolve {}", config.symbol))?;
        if definition.instrument != config.instrument.as_str() {
            return Err(format!(
                "configured instrument {} does not match Bybit {} {} ({})",
                config.instrument,
                config.category.as_str(),
                config.symbol,
                definition.instrument
            ));
        }
        let units = OrderUnits::from_definition(&definition)?;
        units.check_tick_size(config.tick_size)?;
        let leverage_str = match (config.category, config.leverage) {
            (Category::Linear, Some(lev)) => {
                Some(units.check_leverage(lev, info.leverage_filter.as_ref())?)
            }
            (Category::Linear, None) => {
                return Err("venue.leverage is required for Bybit linear perpetuals".to_owned());
            }
            (Category::Spot, Some(_)) => {
                return Err("venue.leverage is not used for Bybit spot".to_owned());
            }
            (Category::Spot, None) => None,
        };
        Ok::<_, String>((uid, server_time_ms, definition, units, leverage_str))
    })?;

    cancel_resting_at_startup(
        &mut RestingBybitOrders {
            runtime,
            rest: &rest,
            category: config.category,
            symbol: &config.symbol,
            quote: &definition.quote,
        },
        VENUE,
    )
    .map_err(|error| error.message().to_owned())?;

    let mut orders = BybitOrders::new(config.instrument.clone(), units, now_timestamp_ns());

    let (private_ws, trade_ws) = runtime.block_on(async {
        if let Some(lev) = leverage_str.as_deref() {
            rest.set_leverage(&config.symbol, lev).await?;
        }
        let initial = match config.category {
            Category::Linear => rest.linear_position(&config.symbol).await?,
            Category::Spot => rest.spot_base_balance(&definition.base).await?,
        };
        orders.set_initial_position(initial);
        let private_ws = open_private_ws(&config.private_ws_url, &signer, config.category).await?;
        let trade_ws = open_trade_ws(&config.trade_ws_url, &signer).await?;
        Ok::<_, String>((private_ws, trade_ws))
    })?;

    let info = BybitStartupInfo { definition, uid };
    let session = Session {
        private_ws_url: config.private_ws_url,
        trade_ws_url: config.trade_ws_url,
        category: config.category,
        signer,
        rest,
        limits,
        orders,
        private_ws,
        trade_ws,
        commands,
        output,
        untimed: UntimedRequests::default(),
        last_private_frame: Instant::now(),
        last_trade_frame: Instant::now(),
        started_ms: server_time_ms.unwrap_or_else(now_unix_ms),
        stream_lost_ms: None,
    };
    Ok((info, session))
}

struct Session {
    private_ws_url: String,
    trade_ws_url: String,
    category: Category,
    signer: BybitSigner,
    rest: Rest,
    limits: RecoveryLimits,
    orders: BybitOrders,
    private_ws: Socket,
    trade_ws: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
    last_private_frame: Instant,
    last_trade_frame: Instant,
    started_ms: u64,
    /// When the private stream last sent a message before it was lost, until
    /// the funding settled since is read.
    stream_lost_ms: Option<u64>,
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
                self.cancel_all_sweep().await;
                let _ = self.trade_ws.close(None).await;
                let _ = self.private_ws.close(None).await;
            }
            SessionEnd::Fatal { error, .. } => {
                eprintln!("Bybit venue stopping: {error}");
                // Funding in the message that failed still counts.
                self.emit(Vec::new());
                self.output.stop(error);
                self.untimed.drain(&self.output);
                self.cancel_all_sweep().await;
                drain_commands_after_fatal(&mut self.commands, &self.output).await;
            }
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        // Consume the immediate first tick so we ping after HEARTBEAT_INTERVAL.
        heartbeat.tick().await;
        loop {
            if let Err(end) = self.flush().await {
                return end;
            }
            let orders = &self.orders;
            self.untimed.settle(&self.output, |internal_order_id| {
                orders.is_queued(internal_order_id)
            });

            tokio::select! {
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return SessionEnd::Shutdown;
                    };
                    if let Err(end) = self.take_command(command).await {
                        return end;
                    }
                    // Drain any commands already queued together to batch them.
                    while let Ok(command) = self.commands.try_recv() {
                        if let Err(end) = self.take_command(command).await {
                            return end;
                        }
                    }
                }
                frame = self.private_ws.next() => {
                    match read_frame(&mut self.private_ws, frame, "Bybit private WS").await {
                        Ok(Some(text)) => {
                            self.last_private_frame = Instant::now();
                            if let Err(end) = self.handle_private_text(&text) {
                                return end;
                            }
                        }
                        Ok(None) => {
                            self.last_private_frame = Instant::now();
                        }
                        Err(reason) => return disconnected(reason),
                    }
                }
                frame = self.trade_ws.next() => {
                    match read_frame(&mut self.trade_ws, frame, "Bybit trade WS").await {
                        Ok(Some(text)) => {
                            self.last_trade_frame = Instant::now();
                            if let Err(end) = self.handle_trade_text(&text) {
                                return end;
                            }
                        }
                        Ok(None) => {
                            self.last_trade_frame = Instant::now();
                        }
                        Err(reason) => return disconnected(reason),
                    }
                }
                _ = heartbeat.tick() => {
                    let now = Instant::now();
                    if now.duration_since(self.last_private_frame) > SILENCE_LIMIT {
                        return disconnected("Bybit private WS went silent".to_owned());
                    }
                    if now.duration_since(self.last_trade_frame) > SILENCE_LIMIT {
                        return disconnected("Bybit trade WS went silent".to_owned());
                    }
                    if let Err(error) = send_text(&mut self.private_ws, r#"{"op":"ping"}"#).await {
                        return disconnected(format!("Bybit private WS ping failed: {error}"));
                    }
                    if let Err(error) = send_text(&mut self.trade_ws, r#"{"op":"ping"}"#).await {
                        return disconnected(format!("Bybit trade WS ping failed: {error}"));
                    }
                }
            }
        }
    }

    async fn take_command(&mut self, command: WorkerCommand) -> Result<(), SessionEnd> {
        let now = now_timestamp_ns();
        self.untimed.take(&command);
        match command {
            WorkerCommand::Submit(request) => {
                let events = self.orders.queue_submit(request, now);
                self.emit(events);
            }
            WorkerCommand::Cancel(request) => {
                let events = self.orders.queue_cancel(request, now);
                self.emit(events);
            }
            WorkerCommand::Replace(request) => {
                let events = request
                    .replacement()
                    .rejected(
                        now,
                        RejectReason::InvalidOrder(
                            "Bybit does not support native modify".to_owned(),
                        ),
                        None,
                    )
                    .into_iter()
                    .map(VenueEvent::local)
                    .collect();
                self.emit(events);
            }
            WorkerCommand::CancelAll(requests) => {
                let (local_events, remote_ids) = self.orders.prepare_cancel_all(&requests, now);
                self.emit(local_events);
                if !remote_ids.is_empty() {
                    let send_start = now_timestamp_ns();
                    let result = self
                        .rest
                        .cancel_all(self.category, &self.orders.units().symbol)
                        .await;
                    // The HTTP client returns only with the response, so
                    // nothing measures when the request was written.
                    self.untimed
                        .sent(&self.output, &remote_ids, send_start, None);
                    if let Err(error) = result {
                        self.orders.clear_cancel_requested(&remote_ids);
                        let reject_ts = now_timestamp_ns();
                        let reason = if error.contains("10006") || error.contains("429") {
                            RejectReason::RateLimited(error)
                        } else {
                            RejectReason::VenueError(error)
                        };
                        let events = remote_ids
                            .into_iter()
                            .map(|internal_order_id| {
                                VenueEvent::local(OrderEvent::CancelRejected {
                                    timestamp: reject_ts,
                                    internal_order_id,
                                    reason: reason.clone(),
                                    transaction_hash: None,
                                })
                            })
                            .collect();
                        self.emit(events);
                    } else {
                        self.orders.confirm_cancel_all();
                    }
                }
            }
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), SessionEnd> {
        while let Some(frame) = self.orders.next_outbound_frame(now_unix_ms()) {
            let send_start = now_timestamp_ns();
            let result = send_text(&mut self.trade_ws, frame.text).await;
            let send_done = now_timestamp_ns();
            self.untimed.sent(
                &self.output,
                &frame.internal_order_ids,
                send_start,
                result.is_ok().then_some(send_done),
            );
            if let Err(error) = result {
                return Err(disconnected(format!("Bybit trade WS send failed: {error}")));
            }
        }
        Ok(())
    }

    fn handle_private_text(&mut self, text: &str) -> Result<(), SessionEnd> {
        let message: Value = serde_json::from_str(text).map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Bybit private WS sent invalid JSON ({error}): {text}"
            )))
        })?;
        let now = now_timestamp_ns();
        let events = self
            .orders
            .on_private_message(&message, now)
            .map_err(fatal)?;
        self.emit(events);
        Ok(())
    }

    fn handle_trade_text(&mut self, text: &str) -> Result<(), SessionEnd> {
        let message: Value = serde_json::from_str(text).map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Bybit trade WS sent invalid JSON ({error}): {text}"
            )))
        })?;
        let now = now_timestamp_ns();
        match self.orders.on_trade_message(&message, now).map_err(fatal)? {
            TradeReplyOutcome::Events(events) => {
                self.emit(events);
                Ok(())
            }
            TradeReplyOutcome::Reconnect(reason) => Err(disconnected(reason)),
        }
    }

    fn emit(&mut self, events: Vec<VenueEvent>) {
        for payment in self.orders.take_funding() {
            self.output.funding(payment);
        }
        if !events.is_empty() {
            self.output.emit_all(events);
        }
    }

    async fn cancel_all_sweep(&self) {
        if let Err(error) = self
            .rest
            .cancel_all(self.category, &self.orders.units().symbol)
            .await
        {
            crate::events::order_left_resting(
                VENUE,
                format_args!(
                    "{} {}: {error}",
                    self.category.as_str(),
                    self.orders.units().symbol
                ),
            );
        }
    }
}

/// Authenticated Bybit V5 REST client.
pub(crate) struct Rest {
    pub(crate) http: reqwest::Client,
    pub(crate) rest_url: String,
    signer: BybitSigner,
}

impl Rest {
    pub(crate) fn new(rest_url: &str, signer: BybitSigner) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(HANDSHAKE_TIMEOUT)
            .build()
            .map_err(|error| format!("Bybit HTTP client: {error}"))?;
        Ok(Self {
            http,
            rest_url: rest_url.trim_end_matches('/').to_owned(),
            signer,
        })
    }

    async fn signed_get(&self, path: &str, query: &str, what: &str) -> Result<Value, String> {
        let url = if query.is_empty() {
            format!("{}{path}", self.rest_url)
        } else {
            format!("{}{path}?{query}", self.rest_url)
        };
        let mut req = self.http.get(&url);
        for (name, val) in self.signer.rest_headers(now_unix_ms(), query) {
            req = req.header(name, val);
        }
        let response = req
            .send()
            .await
            .map_err(|error| format!("{what}: {error}"))?;
        parse_rest_response(response, what).await
    }

    async fn signed_post(&self, path: &str, body: &Value, what: &str) -> Result<Value, String> {
        let body_str = body.to_string();
        let url = format!("{}{path}", self.rest_url);
        let mut req = self
            .http
            .post(&url)
            .header("content-type", "application/json");
        for (name, val) in self.signer.rest_headers(now_unix_ms(), &body_str) {
            req = req.header(name, val);
        }
        let response = req
            .body(body_str)
            .send()
            .await
            .map_err(|error| format!("{what}: {error}"))?;
        parse_rest_response(response, what).await
    }

    /// Validate credentials and read the account's UID (`userID`) and Bybit's
    /// server timestamp (`time`, in milliseconds).
    pub(crate) async fn query_api_uid(&self) -> Result<(Option<String>, Option<u64>), String> {
        let value = self
            .signed_get("/v5/user/query-api", "", "Bybit query-api")
            .await?;
        check_ret_code(&value, "Bybit query-api")?;
        let uid = value["result"]["userID"]
            .as_i64()
            .map(|id| id.to_string())
            .or_else(|| non_empty_str(&value["result"]["userID"]).map(str::to_owned));
        let server_time_ms = value["time"].as_u64();
        Ok((uid, server_time_ms))
    }

    // Only emptiness matters here. One row suffices to require another sweep.
    async fn open_on_symbol(&self, category: Category, symbol: &str) -> Result<Vec<Value>, String> {
        let query = format!(
            "category={}&symbol={symbol}&openOnly=0&limit=1",
            category.as_str()
        );
        let value = self
            .signed_get("/v5/order/realtime", &query, "Bybit open orders")
            .await?;
        check_ret_code(&value, "Bybit open orders")?;
        let list = value["result"]["list"]
            .as_array()
            .ok_or("missing Bybit order list")?;
        if list.is_empty() && non_empty_str(&value["result"]["nextPageCursor"]).is_some() {
            return Err("incomplete Bybit order list".into());
        }
        Ok(list.clone())
    }

    /// Regular open orders across spot and linear (`USDT`, `USDC`, plus
    /// `extra_linear_settle_coin` if a linear contract settles in another coin),
    /// paginated via `nextPageCursor`.
    pub(crate) async fn open_orders_all_markets(
        &self,
        extra_linear_settle_coin: Option<&str>,
    ) -> Result<Vec<(Category, String, String)>, String> {
        let mut queries: Vec<(Category, String)> = vec![
            (
                Category::Spot,
                "category=spot&openOnly=0&limit=50".to_owned(),
            ),
            (
                Category::Linear,
                "category=linear&settleCoin=USDT&openOnly=0&limit=50".to_owned(),
            ),
            (
                Category::Linear,
                "category=linear&settleCoin=USDC&openOnly=0&limit=50".to_owned(),
            ),
        ];
        if let Some(settle) = extra_linear_settle_coin
            && !settle.is_empty()
            && settle != "USDT"
            && settle != "USDC"
        {
            queries.push((
                Category::Linear,
                format!("category=linear&settleCoin={settle}&openOnly=0&limit=50"),
            ));
        }
        let mut all = Vec::new();
        for (category, base_query) in queries {
            let mut cursor: Option<String> = None;
            for page in 0..MAX_REST_PAGES {
                let query = match &cursor {
                    Some(c) => format!("{base_query}&cursor={}", percent_encode_query_value(c)),
                    None => base_query.clone(),
                };
                let value = self
                    .signed_get("/v5/order/realtime", &query, "Bybit open orders")
                    .await?;
                check_ret_code(&value, "Bybit open orders")?;
                if let Some(list) = value["result"]["list"].as_array() {
                    for item in list {
                        if let (Some(symbol), Some(order_id)) =
                            (item["symbol"].as_str(), item["orderId"].as_str())
                        {
                            all.push((category, symbol.to_owned(), order_id.to_owned()));
                        }
                    }
                }
                match non_empty_str(&value["result"]["nextPageCursor"]) {
                    Some(next) if cursor.as_deref() != Some(next) => {
                        if page + 1 == MAX_REST_PAGES {
                            eprintln!(
                                "Bybit open orders pagination hit {MAX_REST_PAGES}-page cap ({base_query}); remaining pages truncated"
                            );
                        }
                        cursor = Some(next.to_owned());
                    }
                    _ => break,
                }
            }
        }
        Ok(all)
    }

    pub(crate) async fn cancel_all(&self, category: Category, symbol: &str) -> Result<(), String> {
        let value = self
            .signed_post(
                "/v5/order/cancel-all",
                &json!({
                    "category": category.as_str(),
                    "symbol": symbol,
                }),
                "Bybit cancel-all",
            )
            .await?;
        check_ret_code(&value, "Bybit cancel-all")
    }

    pub(crate) async fn set_leverage(&self, symbol: &str, leverage: &str) -> Result<(), String> {
        let value = self
            .signed_post(
                "/v5/position/set-leverage",
                &json!({
                    "category": "linear",
                    "symbol": symbol,
                    "buyLeverage": leverage,
                    "sellLeverage": leverage,
                }),
                "Bybit set-leverage",
            )
            .await?;
        let code = value["retCode"].as_i64().unwrap_or(-1);
        // 110043: "leverage not modified" (already at the requested leverage).
        if code == 0 || code == 110043 {
            Ok(())
        } else {
            let msg = value["retMsg"].as_str().unwrap_or("");
            Err(format!("Bybit set-leverage refused ({code}): {msg}"))
        }
    }

    pub(crate) async fn linear_position(&self, symbol: &str) -> Result<f64, String> {
        let query = format!("category=linear&symbol={symbol}");
        let value = self
            .signed_get("/v5/position/list", &query, "Bybit position/list")
            .await?;
        check_ret_code(&value, "Bybit position/list")?;
        parse_linear_position(&value, symbol)
    }

    pub(crate) async fn spot_base_balance(&self, base_coin: &str) -> Result<f64, String> {
        let query = format!("accountType=UNIFIED&coin={base_coin}");
        let value = self
            .signed_get("/v5/account/wallet-balance", &query, "Bybit wallet-balance")
            .await?;
        check_ret_code(&value, "Bybit wallet-balance")?;
        parse_coin_wallet_balance(&value, base_coin)
    }

    pub(crate) async fn order_by_link_id(
        &self,
        category: Category,
        symbol: &str,
        order_link_id: &str,
    ) -> Result<Option<Value>, String> {
        let query = format!(
            "category={}&symbol={symbol}&orderLinkId={order_link_id}",
            category.as_str()
        );
        let realtime = self
            .signed_get("/v5/order/realtime", &query, "Bybit order/realtime")
            .await?;
        check_ret_code(&realtime, "Bybit order/realtime")?;
        if let Some(item) = realtime["result"]["list"]
            .as_array()
            .and_then(|list| list.first())
            .cloned()
        {
            return Ok(Some(item));
        }
        // After a Bybit restart only the history has closed orders, and it
        // leaves these statuses out unless they are asked for.
        for statuses in ["", "&orderStatus=Cancelled,Rejected,Deactivated"] {
            let query = format!("{query}{statuses}");
            let history = self
                .signed_get("/v5/order/history", &query, "Bybit order/history")
                .await?;
            check_ret_code(&history, "Bybit order/history")?;
            if let Some(item) = history["result"]["list"]
                .as_array()
                .and_then(|list| list.first())
            {
                return Ok(Some(item.clone()));
            }
        }
        Ok(None)
    }

    pub(crate) async fn executions_since(
        &self,
        category: Category,
        symbol: &str,
        start_time_ms: u64,
    ) -> Result<Vec<Value>, String> {
        let base_query = format!(
            "category={}&symbol={symbol}&startTime={start_time_ms}&limit=100",
            category.as_str()
        );
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for page in 0..MAX_REST_PAGES {
            let query = match &cursor {
                Some(c) => format!("{base_query}&cursor={}", percent_encode_query_value(c)),
                None => base_query.clone(),
            };
            let value = self
                .signed_get("/v5/execution/list", &query, "Bybit execution/list")
                .await?;
            check_ret_code(&value, "Bybit execution/list")?;
            if let Some(list) = value["result"]["list"].as_array() {
                all.extend(list.iter().cloned());
            }
            match non_empty_str(&value["result"]["nextPageCursor"]) {
                Some(next) if cursor.as_deref() != Some(next) => {
                    if page + 1 == MAX_REST_PAGES {
                        eprintln!(
                            "Bybit execution/list pagination hit {MAX_REST_PAGES}-page cap ({base_query}); oldest fills may be truncated"
                        );
                    }
                    cursor = Some(next.to_owned());
                }
                _ => break,
            }
        }
        Ok(all)
    }
}

const MAX_REST_PAGES: usize = 20;

fn percent_encode_query_value(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

async fn parse_rest_response(response: reqwest::Response, what: &str) -> Result<Value, String> {
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|error| format!("{what}: {error}"))?;
    if !status.is_success() {
        return Err(format!("{what} refused ({status}): {text}"));
    }
    serde_json::from_str(&text).map_err(|error| format!("{what}: {error}: {text}"))
}

struct RestingBybitOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a Rest,
    category: Category,
    symbol: &'a str,
    quote: &'a str,
}

impl RestingAtStartup for RestingBybitOrders<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        let extra_linear_settle = (self.category == Category::Linear).then_some(self.quote);
        let orders = self
            .runtime
            .block_on(self.rest.open_orders_all_markets(extra_linear_settle))
            .map_err(ExecutionError::new)?;
        let mut own = Vec::new();
        let mut other_market = None;
        for (category, symbol, order_id) in orders {
            if category != self.category || symbol != self.symbol {
                if other_market.is_none() {
                    other_market = Some(ExecutionError::new(format!(
                        "Bybit account has a resting {} order on another market {symbol} ({order_id})",
                        category.as_str()
                    )));
                }
                continue;
            }
            own.push(order_id);
        }
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, _orders: &[String]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(self.rest.cancel_all(self.category, self.symbol))
            .map_err(ExecutionError::new)
    }
}

pub(super) async fn open_private_ws(
    url: &str,
    signer: &BybitSigner,
    category: Category,
) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    authenticate_ws(&mut socket, signer, "Bybit private WS").await?;
    let topics = [
        format!("order.{}", category.as_str()),
        format!("execution.{}", category.as_str()),
    ];
    send_json(&mut socket, &json!({ "op": "subscribe", "args": topics })).await?;
    let reply = within(
        HANDSHAKE_TIMEOUT,
        "Bybit private WS subscribe reply",
        next_json(&mut socket, "Bybit private WS"),
    )
    .await?;
    if reply["success"].as_bool() != Some(true) && reply["retCode"].as_i64() != Some(0) {
        return Err(format!("Bybit private WS subscribe refused: {reply}"));
    }
    Ok(socket)
}

pub(super) async fn open_trade_ws(url: &str, signer: &BybitSigner) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    authenticate_ws(&mut socket, signer, "Bybit trade WS").await?;
    Ok(socket)
}

async fn authenticate_ws(
    socket: &mut Socket,
    signer: &BybitSigner,
    label: &str,
) -> Result<(), String> {
    let expires_ms = now_unix_ms() + 10_000;
    let sig = signer.sign_ws_auth(expires_ms);
    send_json(
        socket,
        &json!({
            "op": "auth",
            "args": [signer.api_key(), expires_ms, sig],
        }),
    )
    .await?;
    let reply = within(
        HANDSHAKE_TIMEOUT,
        &format!("{label} auth reply"),
        next_json(socket, label),
    )
    .await?;
    let ok = reply["success"].as_bool() == Some(true) || reply["retCode"].as_i64() == Some(0);
    if !ok {
        return Err(format!("{label} auth refused: {reply}"));
    }
    Ok(())
}
