//! Hyperliquid order entry over its websocket, on a worker thread.
//!
//! Startup reads the market from `meta` (main-dex perps) or `outcomeMeta`
//! (HIP-4 outcomes), checks that the configured instrument and tick fit it,
//! cancels the orders the account already rests on it (see
//! [`crate::resting_at_startup`]), and sets cross-margin leverage for perps.
//! After subscribing to `orderUpdates` and `userFills`, it sweeps again and
//! reads the account's position (`clearinghouseState` for perps,
//! `spotClearinghouseState` for HIP-4 outcomes). From then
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
//! recovery that fails. On a fatal or shutdown the worker cancels its
//! open orders over the socket and sweeps the coin over REST. A sweep
//! cannot rule out a late placement. Each startup
//! reconciles visible orders and the current position afresh.
//! Startup also arms Hyperliquid's `scheduleCancel` dead-man switch
//! unless disabled by configuration or a permitted refusal, refreshes it on
//! the heartbeat loop, and disarms it only after a clean sweep with no
//! pending reconciliation.

mod funding;
mod recovery;

use self::funding::Funding;
use super::orders::{CancelAction, HyperliquidOrders};
use super::signing::HyperliquidSigner;
use super::units::OrderUnits;
use super::wire::Wire;
use super::{MarketKind, fetch_metas, outcome_asset_id, resolve};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    RecoveryShutdown, SessionEnd, Socket, connect, disconnected, next_json, post_json, read_frame,
    recovery_channel, send_text, spawn_session_with, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::StreamExt;
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, OrderEvent};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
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

/// How the session manages the Hyperliquid dead-man switch at startup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DmsRefusalPolicy {
    /// Require a successful arm.
    Strict,
    /// By default, tolerate explicit volume and request budget refusals.
    /// Remember them for later sessions on the same network and account.
    Warn,
    /// Never send scheduleCancel for this session.
    Off,
}

impl DmsRefusalPolicy {
    fn from_env() -> Self {
        match std::env::var("MONTE_HL_DMS_REFUSAL_POLICY").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("warn") => Self::Warn,
            Ok("off") => Self::Off,
            _ => Self::Strict,
        }
    }
}

// The account is the normalized traded address, which can differ from the signer.
static DMS_REFUSALS: Mutex<BTreeSet<(bool, String)>> = Mutex::new(BTreeSet::new());

fn is_dms_refusal(reply: &Value) -> bool {
    reply["status"] == "err"
        && reply["response"].as_str().is_some_and(|reason| {
            let reason = reason.to_ascii_lowercase();
            reason.contains("enough volume traded")
                || reason.contains("too many cumulative requests")
        })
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
    /// The sub-account or vault traded, when the strategy trades one:
    /// Hyperliquid's `vaultAddress`, hashed into and sent with every action.
    /// The key is then the master account's own key or an API wallet the
    /// master approved; orders, fills, position and rate limit are read at
    /// this address, and `account` is not used.
    pub vault_address: Option<String>,
    /// Cross-margin leverage for a perp, e.g. `Some(5)` for 5x. Startup sets it
    /// on the account, so every order is margined at it. Must be `None` for
    /// fully-collateralized HIP-4 outcomes.
    pub leverage: Option<u32>,
    /// Skip the startup arm and run this session without the dead-man switch
    /// regardless of the refusal policy.
    pub skip_dead_man_arm: bool,
    /// Pin the dead-man-switch refusal policy for this venue; `None` resolves
    /// from env `MONTE_HL_DMS_REFUSAL_POLICY` at session build (default `warn`).
    pub dms_refusal_policy: Option<DmsRefusalPolicy>,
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
    let (commands, command_rx, shutdown) = recovery_channel(COMMAND_CAPACITY);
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
                (sz_decimals, session.run(shutdown))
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
    mut signer: HyperliquidSigner,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<Session, String> {
    if let Some(vault) = config.vault_address.as_deref() {
        signer.trade_vault(vault)?;
    }
    let account = config
        .vault_address
        .clone()
        .or_else(|| config.account.clone())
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
    let subscribes_to_funding = orders.subscribes_to_funding();
    let mut funding = Funding::new(
        config.instrument.clone(),
        orders.units().coin.clone(),
        now_timestamp_ns() / 1_000_000,
    );
    let sweep = |orders: &mut HyperliquidOrders| {
        cancel_resting_at_startup(
            &mut RestingHyperliquidOrders {
                runtime,
                rest: &rest,
                orders,
            },
            "Hyperliquid",
        )
        .map_err(|error| error.message().to_owned())
    };
    sweep(&mut orders)?;
    let mut updates = Vec::new();
    let socket = runtime.block_on(async {
        if let Some(leverage) = config.leverage {
            rest.set_leverage(&mut orders, leverage).await?;
        }
        tokio::join!(rest.log_request_budget(), rest.log_account_mode());
        open_session(
            &config.websocket_url,
            &rest.account,
            subscribes_to_funding,
            |message| {
                if matches!(
                    message["channel"].as_str(),
                    Some("orderUpdates" | "userFundings")
                ) {
                    updates.push(message);
                }
            },
        )
        .await
    })?;
    for update in updates {
        for payment in funding.on_message(&update) {
            output.funding(payment);
        }
        orders
            .on_text(&update.to_string(), now_timestamp_ns())
            .map_err(|error| error.to_string())?;
    }
    // An order from an earlier process may become visible during startup.
    // Sweep again after subscribing, then take the position as our baseline.
    sweep(&mut orders)?;
    let dms_enabled = runtime.block_on(async {
        orders.set_position(rest.position(&orders).await?);
        rest.arm_at_startup(&mut orders, &config)
            .await
            .map_err(|error| format!("cannot arm Hyperliquid dead-man switch: {error}"))
    })?;
    Ok(Session {
        settling_orders: false,
        handshake_updates: Vec::new(),
        websocket_url: config.websocket_url,
        rest,
        limits,
        heartbeat_interval,
        dms_enabled,
        dms_refresh: None,
        orders,
        funding,
        socket,
        commands,
        output,
        untimed: UntimedRequests::default(),
        last_frame: Instant::now(),
    })
}

struct Session {
    /// Keep the dead-man switch armed if settlement is interrupted.
    settling_orders: bool,
    // Shutdown can drop the reconnect future while its socket is still
    // waiting for a subscription or cancellation acknowledgment.
    handshake_updates: Vec<Value>,
    websocket_url: String,
    rest: Rest,
    limits: RecoveryLimits,
    heartbeat_interval: Duration,
    dms_enabled: bool,
    dms_refresh: Option<DeadManRefreshFuture>,
    orders: HyperliquidOrders,
    funding: Funding,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    /// Requests taken but not yet timed: timed when their post goes out, or
    /// as soon as nothing will be sent for them.
    untimed: UntimedRequests,
    last_frame: Instant,
}

impl Session {
    async fn run(mut self, mut shutdown: RecoveryShutdown) {
        let mut interrupted = false;
        let mut end = self.trade().await;
        while let SessionEnd::Disconnected(reason) = end {
            end = match shutdown.during(self.recover(reason)).await {
                Ok(()) => self.trade().await,
                Err(SessionEnd::Shutdown) => {
                    interrupted = true;
                    if let Err(error) = self.apply_handshake_updates() {
                        eprintln!("Hyperliquid update during shutdown: {error}");
                    }
                    SessionEnd::Shutdown
                }
                Err(end) => end,
            };
        }
        // Signing can fail after draining queues but before any write.
        let unsent = self.orders.reject_unsent(now_timestamp_ns());
        self.output.emit_all(unsent);
        // Fatal errors and a dropped command channel can bypass recover().
        // An empty sweep cannot settle a placement that might still arrive.
        let unresolved = self.settling_orders
            || self.orders.history_required()
            || self.orders.unexpected_oids().next().is_some()
            || self.orders.has_unresolved_transmission();
        if unresolved && self.orders.has_open_orders() {
            crate::events::order_state_unknown(
                VENUE,
                format_args!(
                    "stopping with unresolved orders: {}",
                    self.orders.unsettled_orders()
                ),
            );
        }
        // No `open` update comes after this, so the accepts waiting for one
        // are written without it.
        self.orders.release_all_venue_times();
        self.emit_venue_times();
        match end {
            SessionEnd::Disconnected(_) => unreachable!("recovered above"),
            SessionEnd::Shutdown => {
                // Graceful shutdown cancels each order; this catches any left.
                // An interrupted handshake or re-arm has an unknown
                // outcome. Keep protection armed and bound the stale socket.
                let limit = if interrupted {
                    self.limits.poll
                } else {
                    HANDSHAKE_TIMEOUT
                };
                let clean = self.cancel_everything(true, limit).await;
                if clean && !interrupted && !unresolved {
                    self.disarm_dead_man_switch().await;
                }
                if !interrupted {
                    let _ = self.socket.close(None).await;
                }
            }
            SessionEnd::Fatal { error, connected } => {
                eprintln!("Hyperliquid venue stopping: {error}");
                self.output.stop(error);
                self.untimed.drain(&self.output);
                let clean = self.cancel_everything(connected, HANDSHAKE_TIMEOUT).await;
                if clean && !unresolved {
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
            // Check before flushing any strategy request, including on the first
            // iteration after startup or recovery.
            if self.orders.history_required() || self.orders.unexpected_oids().next().is_some() {
                return disconnected(format!(
                    "unexpected open orders {:?}",
                    self.orders.unexpected_oids().collect::<Vec<_>>()
                ));
            }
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
        self.apply_update(&text).map_err(|error| SessionEnd::Fatal {
            error,
            connected: true,
        })
    }

    fn apply_update(&mut self, text: &str) -> Result<(), ExecutionError> {
        let events = self.orders.on_text(text, now_timestamp_ns())?;
        self.emit_venue_times();
        self.output.emit_all(events);
        for payment in self.funding.on_text(text) {
            self.output.funding(payment);
        }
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
            self.orders.mark_sending(post.id);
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
    async fn cancel_everything(&mut self, connected: bool, limit: Duration) -> bool {
        let on_socket = if connected {
            within(limit, "closing cancels", self.cancel_all_on_socket()).await
        } else {
            Err("connection lost".to_owned())
        };
        let sweep = async {
            let visible = self.rest.cancel_resting(&mut self.orders, limit).await?;
            if visible != 0
                && !within(limit, "shutdown confirmation", self.rest.open_orders())
                    .await?
                    .is_empty()
            {
                return Err("openOrders still contains orders after shutdown cancels".to_owned());
            }
            Ok::<(), String>(())
        };
        match sweep.await {
            Ok(()) => true,
            Err(error) => {
                let socket = on_socket.err().unwrap_or_else(|| "cancelled".to_owned());
                crate::events::order_left_resting(
                    VENUE,
                    format_args!("{error}; over the socket: {socket}"),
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
        let trigger_ms =
            (now / 1_000_000).saturating_add(DEAD_MAN_SWITCH_TIMEOUT.as_millis() as u64);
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
            crate::events::dead_man_switch_left_armed(VENUE, &error);
        }
    }

    /// Cancel every open order over the socket and wait for each reply.
    async fn cancel_all_on_socket(&mut self) -> Result<(), String> {
        let mut first_error = None;
        for (id, post, count) in self.orders.cancel_all_posts(now_timestamp_ns())? {
            send_text(&mut self.socket, post).await?;
            let reply = expect_post_reply(&mut self.socket, id, CANCEL_ALL_TIMEOUT, |_| {}).await?;
            if let Err(error) = check_cancel_reply(&reply, count) {
                first_error.get_or_insert(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

fn check_cancel_reply(reply: &Value, count: usize) -> Result<(), String> {
    let payload = &reply["response"]["payload"];
    if payload["status"] != "ok" {
        return Err(format!("Hyperliquid refused the cancel-all: {reply}"));
    }
    check_cancel_statuses(&payload["response"], count)
}

/// MissingOrder can mean the cancel overtook the placement. Both it and
/// success allow reconciliation to proceed, but neither settles an order.
fn check_cancel_statuses(response: &Value, count: usize) -> Result<(), String> {
    let statuses = response["data"]["statuses"]
        .as_array()
        .filter(|statuses| statuses.len() == count)
        .ok_or_else(|| format!("Hyperliquid malformed cancel reply: {response}"))?;
    for status in statuses {
        if status != "success"
            && !status["error"].as_str().is_some_and(|error| {
                error.contains("already canceled") || error.contains("never placed")
            })
        {
            return Err(format!("Hyperliquid cancel failed: {status}"));
        }
    }
    Ok(())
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

/// Connect and subscribe to the account's order updates and fills, plus
/// funding payments for perps.
async fn open_session(
    url: &str,
    account: &str,
    subscribes_to_funding: bool,
    mut on_update: impl FnMut(Value),
) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    let mut kinds = vec!["orderUpdates", "userFills"];
    if subscribes_to_funding {
        kinds.push("userFundings");
    }
    for kind in &kinds {
        let subscribe =
            json!({"method": "subscribe", "subscription": {"type": kind, "user": account}});
        send_text(&mut socket, subscribe.to_string()).await?;
    }
    let mut pending = kinds;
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
                _ => on_update(message),
            }
        }
        Ok(())
    })
    .await?;
    Ok(socket)
}

/// Forward intervening account updates while waiting for the post reply.
async fn expect_post_reply(
    socket: &mut Socket,
    id: u64,
    limit: Duration,
    mut on_update: impl FnMut(Value),
) -> Result<Value, String> {
    within(limit, "a post reply", async {
        loop {
            let message = next_json(socket, VENUE).await?;
            if message["channel"] == "post" && message["data"]["id"].as_u64() == Some(id) {
                return Ok(message["data"].clone());
            }
            on_update(message);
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

/// What to log for a `userAbstraction` reply, or `None` in Standard mode, which
/// reads `disabled` once chosen and `default` before that. Hyperliquid
/// prioritizes cancels and post-only orders only for Standard accounts.
pub(crate) fn account_mode_message(reply: Result<Value, String>) -> Option<String> {
    let error = match reply {
        Ok(Value::String(mode)) if mode == "default" || mode == "disabled" => return None,
        Ok(Value::String(mode)) => {
            return Some(format!(
                "WARNING: Hyperliquid account mode is {mode}: cancels and post-only orders \
                 are slower without mempool priority. Switch the account to Manual (Standard) mode"
            ));
        }
        Ok(other) => format!("unexpected reply {other}"),
        Err(error) => error,
    };
    Some(format!(
        "Hyperliquid: cannot read the account mode: {error}"
    ))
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
        Self::exchange_response(self.post("exchange", body).await?)
    }

    fn exchange_response(reply: Value) -> Result<Value, String> {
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

    async fn arm_at_startup(
        &self,
        orders: &mut HyperliquidOrders,
        config: &HyperliquidLiveConfig,
    ) -> Result<bool, String> {
        let policy = config
            .dms_refusal_policy
            .unwrap_or_else(DmsRefusalPolicy::from_env);
        if config.skip_dead_man_arm || policy == DmsRefusalPolicy::Off {
            return Ok(false);
        }
        let key = (config.mainnet, self.account.clone());
        if policy == DmsRefusalPolicy::Warn && DMS_REFUSALS.lock().unwrap().contains(&key) {
            return Ok(false);
        }
        // Transport and decoding errors can include the response body. Only a
        // decoded exchange refusal may disable the switch.
        let reply = self
            .schedule_cancel_reply(orders, Some(DEAD_MAN_SWITCH_TIMEOUT))
            .await?;
        if policy == DmsRefusalPolicy::Warn && is_dms_refusal(&reply) {
            DMS_REFUSALS.lock().unwrap().insert(key);
            crate::events::dead_man_switch_off(
                VENUE,
                format_args!(
                    "account {}: refused scheduleCancel: {}",
                    self.account, reply["response"]
                ),
            );
            return Ok(false);
        }
        Self::exchange_response(reply)?;
        Ok(true)
    }

    /// Arm (`Some(timeout)`) or disarm (`None`) Hyperliquid's `scheduleCancel`
    /// dead-man switch.
    pub(super) async fn schedule_cancel(
        &self,
        orders: &mut HyperliquidOrders,
        timeout: Option<Duration>,
    ) -> Result<(), String> {
        Self::exchange_response(self.schedule_cancel_reply(orders, timeout).await?).map(|_| ())
    }

    async fn schedule_cancel_reply(
        &self,
        orders: &mut HyperliquidOrders,
        timeout: Option<Duration>,
    ) -> Result<Value, String> {
        let now = now_timestamp_ns();
        let trigger_ms = timeout.map(|d| (now / 1_000_000).saturating_add(d.as_millis() as u64));
        let body = orders.exchange_body(schedule_cancel_action(trigger_ms), now)?;
        self.post("exchange", body).await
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
                let leverage = config
                    .leverage
                    .ok_or_else(|| format!("Hyperliquid main-dex perp {coin} requires leverage"))?;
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
                let asset =
                    u32::try_from(asset).map_err(|_| format!("{coin} asset index out of range"))?;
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
        let state = self.info(self.position_request(orders)).await?;
        Self::parse_position(orders, &state)
    }

    fn position_request(&self, orders: &HyperliquidOrders) -> Value {
        let kind = if orders.units().kind() == MarketKind::Outcome {
            "spotClearinghouseState"
        } else {
            "clearinghouseState"
        };
        json!({"type": kind, "user": self.account})
    }

    fn parse_position(orders: &HyperliquidOrders, state: &Value) -> Result<i128, String> {
        if orders.units().kind() == MarketKind::Outcome {
            let balance_coin = orders.units().balance_coin().ok_or_else(|| {
                format!(
                    "Hyperliquid outcome {} has no balance token",
                    orders.units().coin
                )
            })?;
            orders.spot_balance_position(state, &balance_coin)
        } else {
            orders.state_position(state)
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

    /// Warn if the account's mode slows its orders. It can still trade, so a
    /// slow mode or a failed read does not stop startup.
    async fn log_account_mode(&self) {
        let reply = self
            .info(json!({"type": "userAbstraction", "user": self.account}))
            .await;
        if let Some(message) = account_mode_message(reply) {
            eprintln!("{message}");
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
        per_chunk: Duration,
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
            if let Err(error) = within(
                per_chunk,
                "Hyperliquid cancel",
                self.exchange(orders, action),
            )
            .await
            .and_then(|response| check_cancel_statuses(&response, chunk.len()))
            {
                first_error.get_or_insert(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Cancel orders observed on the coin through either stream. Count all
    /// visible rows so only a fresh, empty account snapshot can disarm.
    async fn cancel_resting(
        &self,
        orders: &mut HyperliquidOrders,
        limit: Duration,
    ) -> Result<usize, String> {
        // Even if discovery times out, cancel IDs from earlier observations.
        let snapshot = within(limit, "Hyperliquid openOrders", self.open_orders()).await;
        let coin = orders.units().coin.clone();
        let mut oids = Vec::new();
        let mut malformed = false;
        for order in snapshot.iter().flatten() {
            match order["coin"].as_str() {
                Some(name) if name == coin => match order["oid"].as_u64() {
                    Some(oid) => {
                        // Keep evidence even if cancellation or another row fails.
                        let time = order["timestamp"]
                            .as_u64()
                            .unwrap_or_else(|| now_timestamp_ns() / 1_000_000);
                        orders.observe_resting(oid, time);
                        oids.push(oid);
                    }
                    None => malformed = true,
                },
                Some(name) if !name.trim().is_empty() => {}
                _ => malformed = true,
            }
        }
        // Ownership can remain unknown while a placement is unresolved.
        // Keep targeting every potentially resting ID even on a failed read.
        oids.extend(orders.sweep_oids());
        oids.sort_unstable();
        oids.dedup();
        self.cancel_oids(orders, &oids, limit).await?;
        let visible = snapshot?.len();
        if malformed {
            return Err("Hyperliquid openOrders missing coin or venue order ID".to_owned());
        }
        if !oids.is_empty() {
            eprintln!(
                "Hyperliquid requested cancellation of {} resting {coin} orders",
                oids.len()
            );
        }
        Ok(visible)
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
            .block_on(self.rest.cancel_oids(self.orders, &oids, HANDSHAKE_TIMEOUT))
            .map_err(ExecutionError::new)?;
        if oids.len() != resting.len() {
            return Err(ExecutionError::new(
                "Hyperliquid openOrders missing venue order ID",
            ));
        }
        Ok(())
    }
}
