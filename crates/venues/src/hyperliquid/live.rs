//! Hyperliquid order entry over its websocket, on a worker thread.
//!
//! Startup reads the market from `meta` (main-dex perps) or `outcomeMeta`
//! (HIP-4 outcomes), checks that the configured instrument and tick fit it,
//! cancels the orders the account already rests on it (see
//! [`crate::resting_at_startup`]), sets cross-margin leverage for perps, and
//! reads the account's position (`clearinghouseState` for perps,
//! `spotClearinghouseState` for HIP-4 outcomes). It then opens the websocket
//! and subscribes to the account's `orderUpdates` and `userFills`. From then
//! on, the worker sends the strategy's requests as signed `post`s on that
//! socket, batched per flush (see [`super::orders`]), and turns replies,
//! updates, and fills into order events. Nothing paces requests here: one over
//! the venue's limits comes back as a rejection like any other.
//!
//! Each `batchModify` entry keeps the original cloid. Its reply gives
//! the oid used to route subsequent fills and updates (see [`super::orders`]).
//!
//! Hyperliquid drops connections without notice, so a lost or silent one is
//! recovered: the worker reconnects, cancels every order, and settles them
//! from the venue's order status and fill history (see [`recovery`]).
//! Anything the order state cannot account for is fatal, and so is a
//! recovery that fails. On a fatal, and when the strategy drops the venue
//! with orders open, the worker cancels them over the socket and then sweeps
//! the coin over REST, so nothing is left resting while the strategy shuts
//! down. Startup also arms Hyperliquid's `scheduleCancel` dead-man switch
//! (when the account meets Hyperliquid's volume threshold), refreshes it on
//! the heartbeat loop, and disarms it only after a clean sweep.

mod recovery;

use super::orders::{CancelAction, HyperliquidOrders};
use super::signing::HyperliquidSigner;
use super::units::OrderUnits;
use super::wire::Wire;
use super::{MarketKind, fetch_metas, outcome_asset_id, resolve};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, next_json, post_json, read_frame, send_text,
    spawn_session_with, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, OrderEvent};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, sleep};
use tokio_tungstenite::tungstenite::Message;

const VENUE: &str = "Hyperliquid";

/// Bounds each request and each step of the handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// How long startup may take in all before the venue gives up.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// The venue closes a connection it has heard nothing on for 60 s, and the
/// dead-man switch fires after `DEAD_MAN_SWITCH_TIMEOUT`; ping and refresh
/// well inside both.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
/// Venue-side `scheduleCancel` dead-man switch horizon (Hyperliquid requires
/// at least 5 s). Refreshed every `HEARTBEAT_INTERVAL`.
pub(super) const DEAD_MAN_SWITCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Bounds each periodic dead-man switch refresh so a hung HTTP call surfaces
/// well before `DEAD_MAN_SWITCH_TIMEOUT` fires on the exchange.
const DEAD_MAN_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);
/// No frame at all for this long, pongs included, means the connection is
/// dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(50);
/// An unanswered post can leave fills waiting for an oid even on a
/// healthy socket. Reconnect and settle it from history after 15 seconds.
const POST_TIMEOUT_NS: u64 = 15_000_000_000;
/// How long a closing cancel-all waits for its reply.
const CANCEL_ALL_TIMEOUT: Duration = Duration::from_secs(5);

type DeadManRefreshFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// Hyperliquid rejects `scheduleCancel` on accounts below $1M cumulative
/// volume. When this specific error occurs at startup, disable the dead-man
/// switch with a warning rather than blocking low-volume/testnet accounts.
fn is_volume_gate_error(error: &str) -> bool {
    error.to_ascii_lowercase().contains("enough volume traded")
}

/// Everything the venue needs to trade one Hyperliquid main-dex perp or HIP-4
/// outcome market.
#[derive(Clone)]
pub struct HyperliquidLiveConfig {
    pub instrument: InstrumentId,
    /// The Hyperliquid coin: a main-dex perp (`BTC`) or a HIP-4 outcome side
    /// (`#713380`).
    pub coin: String,
    pub tick_size: f64,
    /// The API root, e.g. `https://api.hyperliquid.xyz`, serving `/info`
    /// and `/exchange`.
    pub api_url: String,
    pub websocket_url: String,
    /// Signs for mainnet (`source` `a`) or testnet (`b`).
    pub mainnet: bool,
    pub private_key_hex: String,
    /// The account traded, when the key is an API wallet the account
    /// approved; `None` when the key is the account's own.
    pub account: Option<String>,
    /// Cross-margin leverage for a perp, e.g. `Some(5)` for 5x. Startup sets it
    /// on the account, so every order is margined at it. Must be `None` for
    /// fully-collateralized HIP-4 outcomes.
    pub leverage: Option<u32>,
}

/// Check the account, open the session, and start the venue. Sends no order.
pub fn connect_hyperliquid_live_venue(
    config: HyperliquidLiveConfig,
) -> Result<(WorkerVenue, u32), ExecutionError> {
    let signer = HyperliquidSigner::new(&config.private_key_hex, config.mainnet)
        .map_err(ExecutionError::new)?;
    spawn_live_venue_with_sz_decimals(
        config,
        signer,
        RecoveryLimits::default(),
        HEARTBEAT_INTERVAL,
    )
}

/// Start the worker and wait for its session to open, returning the venue and
/// the coin's `sz_decimals` read at startup.
fn spawn_live_venue_with_sz_decimals(
    config: HyperliquidLiveConfig,
    signer: HyperliquidSigner,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
) -> Result<(WorkerVenue, u32), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "hyperliquid-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(
                runtime,
                config,
                signer,
                limits,
                heartbeat_interval,
                command_rx,
                output,
            )
            .map(|session| {
                let sz_decimals = session.orders.units().sz_decimals();
                (sz_decimals, session.run())
            })
        },
    )
}

/// Start the worker and wait for its session to open.
#[cfg(test)]
pub(crate) fn spawn_live_venue_with(
    config: HyperliquidLiveConfig,
    signer: HyperliquidSigner,
    limits: RecoveryLimits,
) -> Result<WorkerVenue, ExecutionError> {
    spawn_live_venue_with_sz_decimals(config, signer, limits, HEARTBEAT_INTERVAL)
        .map(|(venue, _)| venue)
}

/// Start the worker with a custom heartbeat interval for dead-man switch tests.
#[cfg(test)]
pub(crate) fn spawn_live_venue_with_heartbeat(
    config: HyperliquidLiveConfig,
    signer: HyperliquidSigner,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
) -> Result<WorkerVenue, ExecutionError> {
    spawn_live_venue_with_sz_decimals(config, signer, limits, heartbeat_interval)
        .map(|(venue, _)| venue)
}

/// Everything before the session trades. See the module docs.
fn start(
    runtime: &tokio::runtime::Runtime,
    config: HyperliquidLiveConfig,
    signer: HyperliquidSigner,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<Session, String> {
    let account = config
        .account
        .clone()
        .unwrap_or_else(|| signer.address_hex())
        .to_ascii_lowercase();
    let rest = Rest::new(&config.api_url, account.clone())?;
    let (units, mid) = runtime.block_on(rest.listing(&config, signer.address_hex()))?;
    units.check_tick_size(config.tick_size, mid)?;
    let mut orders = HyperliquidOrders::new(
        config.instrument.clone(),
        units,
        signer,
        &account,
        now_timestamp_ns(),
    );
    cancel_resting_at_startup(
        &mut RestingHyperliquidOrders {
            runtime,
            rest: &rest,
            orders: &mut orders,
        },
        "Hyperliquid",
    )
    .map_err(|error| error.message().to_owned())?;
    let (socket, dms_enabled) = runtime.block_on(async {
        if let Some(leverage) = config.leverage {
            rest.set_leverage(&mut orders, leverage).await?;
        }
        // Nothing rests yet, so nothing can move the position before the
        // session opens.
        orders.set_position(rest.position(&orders).await?);
        rest.log_request_budget().await;
        let socket = open_session(&config.websocket_url, &rest.account).await?;
        let dms_enabled = match rest
            .schedule_cancel(&mut orders, Some(DEAD_MAN_SWITCH_TIMEOUT))
            .await
        {
            Ok(()) => true,
            Err(error) if is_volume_gate_error(&error) => {
                eprintln!(
                    "WARNING: Hyperliquid dead-man switch disabled because account is below \
                     Hyperliquid's cumulative volume threshold ({error}); relying on process \
                     liveness and alerting"
                );
                false
            }
            Err(error) => {
                return Err(format!("cannot arm Hyperliquid dead-man switch: {error}"));
            }
        };
        Ok::<(Socket, bool), String>((socket, dms_enabled))
    })?;
    Ok(Session {
        websocket_url: config.websocket_url,
        rest,
        limits,
        heartbeat_interval,
        dms_enabled,
        dms_refresh: None,
        orders,
        socket,
        commands,
        output,
        untimed: UntimedRequests::default(),
        last_frame: Instant::now(),
    })
}

struct Session {
    websocket_url: String,
    rest: Rest,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
    dms_enabled: bool,
    dms_refresh: Option<DeadManRefreshFuture>,
    orders: HyperliquidOrders,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    /// Requests taken but not yet timed: timed when their post goes out, or
    /// as soon as nothing will be sent for them.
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
        // No `open` update comes after this, so the accepts waiting for one
        // are written without it.
        self.orders.release_all_venue_times();
        self.emit_venue_times();
        match end {
            SessionEnd::Disconnected(_) => unreachable!("recovered above"),
            SessionEnd::Shutdown => {
                // Graceful shutdown cancels each order; this catches any left.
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
                eprintln!("Hyperliquid venue stopping: {error}");
                self.output.stop(error);
                self.untimed.drain(&self.output);
                let clean = self.cancel_everything(connected).await;
                if clean {
                    self.disarm_dead_man_switch().await;
                }
                // Requests already queued are dropped; the venue refuses more.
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
            self.untimed.settle(&self.output, |internal_order_id| {
                orders.is_queued(internal_order_id)
            });
            // Accepts whose `open` update has not come in time get no venue
            // time.
            let now = now_timestamp_ns();
            self.orders.release_due_venue_times(now);
            self.emit_venue_times();
            let post_due = self
                .orders
                .oldest_post_sent()
                .map(|sent| sent.saturating_add(POST_TIMEOUT_NS));
            if post_due.is_some_and(|due| now >= due) {
                return disconnected("Hyperliquid post reply timed out".to_owned());
            }
            let next_due = self
                .orders
                .next_accept_due()
                .into_iter()
                .chain(post_due)
                .min();
            let deadline = async move {
                match next_due {
                    Some(due) => sleep(Duration::from_nanos(due.saturating_sub(now))).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = deadline => {}
                frame = self.socket.next() => {
                    if let Err(end) = self.on_frame(frame).await {
                        return end;
                    }
                }
                command = self.commands.recv() => match command {
                    Some(command) => {
                        self.on_command(command);
                        // Take whatever else is already queued, so requests
                        // the strategy sent together go out as one batch.
                        // Flush first if a buffered replace targets an order
                        // still waiting to be sent, so pipelined replaces do
                        // not reject their own unsent parent while in-flight
                        // capacity is available.
                        while let Ok(command) = self.commands.try_recv() {
                            if matches!(
                                &command,
                                WorkerCommand::Replace(req)
                                    if self.orders.has_unsent_order(&req.cancel.internal_order_id)
                            ) && let Err(end) = self.flush().await
                            {
                                self.output.answered_locally(&command);
                                self.output.emit_all(command.rejected(
                                    now_timestamp_ns(),
                                    monte_execution::RejectReason::NotSent(
                                        "Hyperliquid connection lost before replace was sent"
                                            .to_owned(),
                                    ),
                                ));
                                return end;
                            }
                            self.on_command(command);
                        }
                    }
                    None => return SessionEnd::Shutdown,
                },
                result = async { self.dms_refresh.as_mut().unwrap().await }, if self.dms_refresh.is_some() => {
                    self.dms_refresh = None;
                    if let Err(error) = result {
                        return disconnected(format!(
                            "Hyperliquid dead-man switch refresh failed: {error}"
                        ));
                    }
                }
                _ = heartbeat.tick() => {
                    if self.last_frame.elapsed() > SILENCE_LIMIT {
                        return disconnected(format!(
                            "Hyperliquid sent nothing for {}s",
                            SILENCE_LIMIT.as_secs()
                        ));
                    }
                    if let Err(error) = send_text(&mut self.socket, r#"{"method":"ping"}"#).await {
                        return disconnected(format!("Hyperliquid ping failed: {error}"));
                    }
                    if self.dms_enabled {
                        if self.dms_refresh.is_some() {
                            return disconnected(
                                "Hyperliquid dead-man switch refresh did not finish before next heartbeat"
                                    .to_owned(),
                            );
                        }
                        match self.start_dead_man_refresh() {
                            Ok(future) => self.dms_refresh = Some(future),
                            Err(error) => {
                                return SessionEnd::Fatal {
                                    error,
                                    connected: true,
                                };
                            }
                        }
                    }
                }
            }
        }
    }

    fn on_command(&mut self, command: WorkerCommand) {
        self.untimed.take(&command);
        self.apply(command);
    }

    fn apply(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Submit(request) => {
                if let Err(reason) = self.orders.submit(request, now) {
                    self.output.emit_all(command.rejected(now, reason));
                }
            }
            WorkerCommand::Cancel(request) => match self.orders.cancel(request) {
                CancelAction::Queued | CancelAction::Deferred => {}
                CancelAction::CancelledLocally(ids) => {
                    self.output
                        .emit_all(ids.into_iter().map(|internal_order_id| {
                            OrderEvent::CancelAccepted {
                                timestamp: now,
                                internal_order_id,
                                transaction_hash: None,
                            }
                        }));
                }
                CancelAction::Refused(reason) => {
                    self.output.emit_all(command.rejected(now, reason));
                }
            },
            WorkerCommand::Replace(request) => {
                if let Err(reason) = self.orders.replace(request, now) {
                    self.output.emit_all(command.rejected(now, reason));
                }
            }
            // No cancel-all: the cancels go out together, as one batch.
            WorkerCommand::CancelAll(cancels) => {
                for cancel in cancels {
                    self.apply(WorkerCommand::Cancel(cancel.clone()));
                }
            }
        }
    }

    async fn on_frame(
        &mut self,
        frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<(), SessionEnd> {
        self.last_frame = Instant::now();
        let Some(text) = read_frame(&mut self.socket, frame, VENUE)
            .await
            .map_err(disconnected)?
        else {
            return Ok(());
        };
        let events = self
            .orders
            .on_text(&text, now_timestamp_ns())
            .map_err(|error| SessionEnd::Fatal {
                error,
                connected: true,
            })?;
        self.emit_venue_times();
        self.output.emit_all(events);
        Ok(())
    }

    /// Send the venue times the order state has found. They go ahead of the
    /// events found with them, which can be later events of the same orders.
    pub(super) fn emit_venue_times(&mut self) {
        for time in self.orders.take_venue_times() {
            self.output
                .venue_time(time.internal_order_id, time.venue_ts);
        }
    }

    /// Sign and send what the order state has queued.
    async fn flush(&mut self) -> Result<(), SessionEnd> {
        if !self.orders.has_queued() {
            return Ok(());
        }
        let posts = self
            .orders
            .take_posts(now_timestamp_ns())
            .map_err(|error| SessionEnd::Fatal {
                error: ExecutionError::new(error),
                connected: true,
            })?;
        for post in posts {
            // Signing is done: the time is the write's alone. The reply is
            // the venue's answer, timed as each event is.
            let started = now_timestamp_ns();
            let sent = send_text(&mut self.socket, post.text).await;
            let done = sent.is_ok().then(now_timestamp_ns);
            self.untimed
                .sent(&self.output, &post.requests, started, done);
            if let Err(error) = sent {
                return Err(disconnected(format!("Hyperliquid send failed: {error}")));
            }
        }
        Ok(())
    }

    /// Cancel everything on the coin before the venue stops: every open order
    /// by cloid over the socket while it is `connected`, then whatever still
    /// rests over REST. The sweep catches an order the state does not know
    /// of, and a placement still in flight that landed after the cancel-all,
    /// which, unlike the strategy's own cancels, cannot wait for it.
    ///
    /// Returns `true` when the REST sweep confirmed no orders remain resting.
    async fn cancel_everything(&mut self, connected: bool) -> bool {
        let on_socket = if connected {
            self.cancel_all_on_socket().await
        } else {
            Err("connection lost".to_owned())
        };
        match self.rest.cancel_resting(&mut self.orders).await {
            Ok(()) => true,
            Err(error) => {
                let socket = on_socket.err().unwrap_or_else(|| "cancelled".to_owned());
                eprintln!(
                    "Hyperliquid could not sweep resting orders ({error}; over the socket: \
                     {socket}); check the account by hand"
                );
                false
            }
        }
    }

    /// Sign a `scheduleCancel` refresh synchronously and return a non-blocking
    /// future bounded by `DEAD_MAN_REFRESH_TIMEOUT` that posts it over REST
    /// without stalling the trading loop.
    fn start_dead_man_refresh(&mut self) -> Result<DeadManRefreshFuture, ExecutionError> {
        let now = now_timestamp_ns();
        let trigger_ms = (now / 1_000_000).saturating_add(DEAD_MAN_SWITCH_TIMEOUT.as_millis() as u64);
        let body = self
            .orders
            .exchange_body(schedule_cancel_action(Some(trigger_ms)), now)
            .map_err(ExecutionError::new)?;
        let rest = self.rest.clone();
        Ok(Box::pin(async move {
            within(
                DEAD_MAN_REFRESH_TIMEOUT,
                "Hyperliquid dead-man switch refresh",
                async move { rest.send_exchange_body(body).await.map(|_| ()) },
            )
            .await
        }))
    }

    /// Drain any in-flight refresh future (bounded by `DEAD_MAN_REFRESH_TIMEOUT`)
    /// so it cannot race with a subsequent disarm or re-arm.
    pub(super) async fn drain_dead_man_refresh(&mut self) {
        if let Some(refresh) = self.dms_refresh.take() {
            let _ = refresh.await;
        }
    }

    /// Disarm the `scheduleCancel` dead-man switch after a clean sweep.
    async fn disarm_dead_man_switch(&mut self) {
        self.drain_dead_man_refresh().await;
        if !self.dms_enabled {
            return;
        }
        if let Err(error) = self.rest.schedule_cancel(&mut self.orders, None).await {
            eprintln!("Hyperliquid could not disarm dead-man switch: {error}");
        }
    }

    /// Cancel every open order over the socket and wait for each reply.
    async fn cancel_all_on_socket(&mut self) -> Result<(), String> {
        let mut first_error = None;
        for (id, post) in self.orders.cancel_all_posts(now_timestamp_ns())? {
            send_text(&mut self.socket, post).await?;
            let reply = expect_post_reply(&mut self.socket, id, CANCEL_ALL_TIMEOUT).await?;
            if reply["response"]["payload"]["status"] != "ok" && first_error.is_none() {
                first_error = Some(format!("Hyperliquid cancel-all failed: {reply}"));
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// Build a Hyperliquid `scheduleCancel` L1 action. Passing `Some(trigger_ms)`
/// arms/refreshes the dead-man switch at that Unix millisecond timestamp;
/// `None` omits `time` to disarm it.
pub(crate) fn schedule_cancel_action(trigger_ms: Option<u64>) -> Wire {
    match trigger_ms {
        Some(time) => Wire::Map(vec![
            ("type", Wire::StaticStr("scheduleCancel")),
            ("time", Wire::UInt(time)),
        ]),
        None => Wire::Map(vec![("type", Wire::StaticStr("scheduleCancel"))]),
    }
}

/// Connect and subscribe to the account's order updates and fills.
async fn open_session(url: &str, account: &str) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    for kind in ["orderUpdates", "userFills"] {
        let subscribe =
            json!({"method": "subscribe", "subscription": {"type": kind, "user": account}});
        send_text(&mut socket, subscribe.to_string()).await?;
    }
    let mut pending = vec!["orderUpdates", "userFills"];
    within(HANDSHAKE_TIMEOUT, "the subscriptions", async {
        while !pending.is_empty() {
            let message = next_json(&mut socket, VENUE).await?;
            match message["channel"].as_str() {
                Some("subscriptionResponse") => {
                    let kind = message["data"]["subscription"]["type"].as_str();
                    pending.retain(|pending| Some(*pending) != kind);
                }
                Some("error") => {
                    return Err(format!(
                        "Hyperliquid refused a subscription: {}",
                        message["data"]
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    })
    .await?;
    Ok(socket)
}

/// Read until the reply to post `id`, skipping everything else.
async fn expect_post_reply(socket: &mut Socket, id: u64, limit: Duration) -> Result<Value, String> {
    within(limit, "a post reply", async {
        loop {
            let message = next_json(socket, VENUE).await?;
            if message["channel"] == "post" && message["data"]["id"].as_u64() == Some(id) {
                return Ok(message["data"].clone());
            }
        }
    })
    .await
}

/// Hyperliquid's REST API for one account: info reads, and signed actions.
#[derive(Clone)]
pub(crate) struct Rest {
    client: reqwest::Client,
    api_url: String,
    /// The account traded, lowercase.
    account: String,
}

impl Rest {
    pub(crate) fn new(api_url: &str, account: String) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(HANDSHAKE_TIMEOUT)
            .build()
            .map_err(|error| format!("cannot build the Hyperliquid REST client: {error}"))?;
        Ok(Self {
            client,
            api_url: api_url.trim_end_matches('/').to_owned(),
            account,
        })
    }

    fn info_url(&self) -> String {
        format!("{}/info", self.api_url)
    }

    async fn post(&self, path: &str, body: String) -> Result<Value, String> {
        let url = format!("{}/{path}", self.api_url);
        post_json(&self.client, &url, &format!("{VENUE} {path}"), body).await
    }

    pub(crate) async fn info(&self, request: Value) -> Result<Value, String> {
        self.post("info", request.to_string()).await
    }

    /// Post an already-signed `/exchange` body and check `"status": "ok"`.
    async fn send_exchange_body(&self, body: String) -> Result<Value, String> {
        let reply = self.post("exchange", body).await?;
        if reply["status"] != "ok" {
            return Err(format!(
                "Hyperliquid refused the action: {}",
                reply["response"]
            ));
        }
        Ok(reply["response"].clone())
    }

    /// Sign `action` and send it to `/exchange`; the reply's `response` on
    /// success.
    async fn exchange(
        &self,
        orders: &mut HyperliquidOrders,
        action: Wire,
    ) -> Result<Value, String> {
        let body = orders.exchange_body(action, now_timestamp_ns())?;
        self.send_exchange_body(body).await
    }

    /// Arm (`Some(timeout)`) or disarm (`None`) Hyperliquid's `scheduleCancel`
    /// dead-man switch.
    pub(super) async fn schedule_cancel(
        &self,
        orders: &mut HyperliquidOrders,
        timeout: Option<Duration>,
    ) -> Result<(), String> {
        let trigger_ms =
            timeout.map(|d| (now_timestamp_ns() / 1_000_000).saturating_add(d.as_millis() as u64));
        self.exchange(orders, schedule_cancel_action(trigger_ms))
            .await
            .map(|_| ())
    }

    /// The market's units and optional mid price (perps only), after checking
    /// that `config` names a listed main-dex perp or HIP-4 outcome under its
    /// instrument ID.
    async fn listing(
        &self,
        config: &HyperliquidLiveConfig,
        signer: String,
    ) -> Result<(OrderUnits, Option<f64>), String> {
        let coin = config.coin.as_str();
        let coins = [coin.to_owned()];
        let (spot, perps, outcomes) = fetch_metas(&self.client, &self.info_url(), &coins).await?;
        let definition = resolve(&coins, &spot, &perps, outcomes.as_ref())?.remove(0);
        if definition.instrument != config.instrument.as_str() {
            return Err(format!(
                "Hyperliquid names {coin} {}, not {}",
                definition.instrument, config.instrument
            ));
        }
        let units = match definition.kind {
            MarketKind::Perp if definition.dex.is_none() => {
                let leverage = config.leverage.ok_or_else(|| {
                    format!("Hyperliquid main-dex perp {coin} requires leverage")
                })?;
                // A main-dex perp's asset index is its place in the dex's universe.
                let (asset, listing) = perps[""]
                    .universe
                    .iter()
                    .enumerate()
                    .find(|(_, asset)| asset.name == coin)
                    .ok_or_else(|| format!("Hyperliquid lists no perp {coin}"))?;
                if listing.is_delisted {
                    return Err(format!("Hyperliquid {coin} is delisted"));
                }
                if let Some(max) = listing.max_leverage
                    && leverage > max
                {
                    return Err(format!(
                        "leverage {leverage}x is above Hyperliquid's {max}x maximum for {coin}"
                    ));
                }
                let asset = u32::try_from(asset)
                    .map_err(|_| format!("{coin} asset index out of range"))?;
                OrderUnits::new(asset, coin, definition.sz_decimals)
            }
            MarketKind::Outcome => {
                if config.leverage.is_some() {
                    return Err(format!(
                        "Hyperliquid HIP-4 outcome {coin} is fully collateralized and takes no leverage"
                    ));
                }
                if definition.quote != "USDC" {
                    return Err(format!(
                        "Hyperliquid HIP-4 outcome {coin} quotes in {}, not USDC",
                        definition.quote
                    ));
                }
                let outcome_id = definition
                    .outcome_id
                    .ok_or_else(|| format!("Hyperliquid outcome {coin} missing outcome_id"))?;
                let side = definition
                    .outcome_side
                    .ok_or_else(|| format!("Hyperliquid outcome {coin} missing outcome_side"))?;
                let asset = outcome_asset_id(outcome_id, side)?;
                OrderUnits::new_outcome(asset, coin)
            }
            MarketKind::Perp | MarketKind::Spot => {
                return Err(format!(
                    "Hyperliquid {coin} is neither a main-dex perp nor a HIP-4 outcome; order entry trades only those"
                ));
            }
        };
        let mid = if units.kind() == MarketKind::Outcome {
            None
        } else {
            let mids = self.info(json!({"type": "allMids"})).await?;
            let mid = mids[coin]
                .as_str()
                .and_then(|text| text.parse::<f64>().ok())
                .ok_or_else(|| format!("Hyperliquid has no mid price for {coin}"))?;
            Some(mid)
        };
        eprintln!(
            "Hyperliquid: trading {coin} (asset {}) for account {} with signer {signer}",
            units.asset, self.account
        );
        Ok((units, mid))
    }

    /// Set the coin's cross-margin leverage.
    async fn set_leverage(
        &self,
        orders: &mut HyperliquidOrders,
        leverage: u32,
    ) -> Result<(), String> {
        let action = Wire::Map(vec![
            ("type", Wire::str("updateLeverage")),
            ("asset", Wire::UInt(u64::from(orders.units().asset))),
            ("isCross", Wire::Bool(true)),
            ("leverage", Wire::UInt(u64::from(leverage))),
        ]);
        self.exchange(orders, action)
            .await
            .map_err(|error| format!("cannot set {leverage}x leverage: {error}"))?;
        eprintln!(
            "Hyperliquid: {} leverage is {leverage}x cross",
            orders.units().coin
        );
        Ok(())
    }

    /// The account's position in the coin, in lots. Perps read `clearinghouseState`;
    /// HIP-4 outcomes read the `+<encoding>` share balance from `spotClearinghouseState`.
    pub(crate) async fn position(&self, orders: &HyperliquidOrders) -> Result<i128, String> {
        if orders.units().kind() == MarketKind::Outcome {
            let balance_coin = orders.units().balance_coin().ok_or_else(|| {
                format!(
                    "Hyperliquid outcome {} has no balance token",
                    orders.units().coin
                )
            })?;
            let state = self
                .info(json!({"type": "spotClearinghouseState", "user": self.account}))
                .await?;
            orders.spot_balance_position(&state, &balance_coin)
        } else {
            let state = self
                .info(json!({"type": "clearinghouseState", "user": self.account}))
                .await?;
            orders.state_position(&state)
        }
    }

    /// Log how much of the account's request budget is spent: past its cap,
    /// the venue allows one action every 10 s.
    async fn log_request_budget(&self) {
        match self
            .info(json!({"type": "userRateLimit", "user": self.account}))
            .await
        {
            Ok(limit) => eprintln!(
                "Hyperliquid: {} of {} address requests used (cumulative volume {})",
                limit["nRequestsUsed"], limit["nRequestsCap"], limit["cumVlm"]
            ),
            Err(error) => eprintln!("Hyperliquid: cannot read the request budget: {error}"),
        }
    }

    /// The account's resting orders, on every coin of the main dex.
    async fn open_orders(&self) -> Result<Vec<Value>, String> {
        let reply = self
            .info(json!({"type": "openOrders", "user": self.account}))
            .await?;
        reply
            .as_array()
            .cloned()
            .ok_or_else(|| format!("Hyperliquid openOrders: unexpected reply {reply}"))
    }

    /// Cancel `oids` on the coin by the venue's order IDs. An order already
    /// gone is not an error. Every chunk is attempted even if an earlier chunk
    /// reports an error, so a single failure does not leave later chunks
    /// resting on the book.
    async fn cancel_oids(
        &self,
        orders: &mut HyperliquidOrders,
        oids: &[u64],
    ) -> Result<(), String> {
        if oids.is_empty() {
            return Ok(());
        }
        let asset = u64::from(orders.units().asset);
        let mut first_error = None;
        for chunk in oids.chunks(super::orders::MAX_BATCH_SIZE) {
            let cancels = chunk
                .iter()
                .map(|oid| Wire::Map(vec![("a", Wire::UInt(asset)), ("o", Wire::UInt(*oid))]))
                .collect();
            let action = Wire::Map(vec![
                ("type", Wire::str("cancel")),
                ("cancels", Wire::Array(cancels)),
            ]);
            let response = match self.exchange(orders, action).await {
                Ok(response) => response,
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    continue;
                }
            };
            if let Some(statuses) = response["data"]["statuses"].as_array() {
                for status in statuses {
                    if let Some(error) = status["error"].as_str()
                        && !error.contains("already canceled")
                        && !error.contains("never placed")
                        && first_error.is_none()
                    {
                        first_error = Some(format!("Hyperliquid cancel failed: {error}"));
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Cancel everything the account rests on the coin.
    async fn cancel_resting(&self, orders: &mut HyperliquidOrders) -> Result<(), String> {
        let coin = orders.units().coin.clone();
        let oids: Vec<u64> = self
            .open_orders()
            .await?
            .iter()
            .filter(|order| order["coin"] == coin.as_str())
            .filter_map(|order| order["oid"].as_u64())
            .collect();
        self.cancel_oids(orders, &oids).await?;
        eprintln!("Hyperliquid cancelled {} resting {coin} orders", oids.len());
        Ok(())
    }
}

/// One order the account rests, as `openOrders` lists it; only printed.
#[derive(Debug)]
#[allow(dead_code)]
struct RestingHyperliquidOrder(Value);

/// The account's orders at startup: listed by `openOrders`, and cancelled by
/// `oid`. An order on another coin is reported so startup still refuses after
/// cancelling this coin's orders.
struct RestingHyperliquidOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a Rest,
    orders: &'a mut HyperliquidOrders,
}

impl RestingAtStartup for RestingHyperliquidOrders<'_> {
    type Order = RestingHyperliquidOrder;

    fn resting_orders(&mut self) -> Result<RestingOrders<RestingHyperliquidOrder>, ExecutionError> {
        let resting = self
            .runtime
            .block_on(self.rest.open_orders())
            .map_err(ExecutionError::new)?;
        let coin = self.orders.units().coin.as_str();
        let mut own = Vec::new();
        let mut other_market = None;
        for order in resting {
            if order["coin"] != coin {
                if other_market.is_none() {
                    other_market = Some(ExecutionError::new(format!(
                        "account {} rests a Hyperliquid {} order, not this strategy's {coin}; one \
                         account trades one strategy",
                        self.rest.account, order["coin"]
                    )));
                }
                continue;
            }
            own.push(RestingHyperliquidOrder(order));
        }
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, resting: &[RestingHyperliquidOrder]) -> Result<(), ExecutionError> {
        let oids: Vec<u64> = resting
            .iter()
            .filter_map(|order| order.0["oid"].as_u64())
            .collect();
        self.runtime
            .block_on(self.rest.cancel_oids(self.orders, &oids))
            .map_err(ExecutionError::new)
    }
}
