//! Based (Atlas) order entry over REST + listenKey User Data Stream, on a
//! dedicated worker thread (`based-oe`).
//!
//! Because Based API exposes REST for order actions (`POST/DELETE/PUT /fapi/v1/order`,
//! `DELETE /fapi/v1/allOpenOrders`, `POST /fapi/v1/countdownCancelAll`) and a
//! listenKey WebSocket (`wss://api.based.trade/ws/<listenKey>`) for real-time
//! `ORDER_TRADE_UPDATE` and `ACCOUNT_UPDATE` events, order requests run
//! concurrently on a `JoinSet` so the User Data Stream loop is never blocked.

mod recovery;
mod rest;

use self::rest::Rest;
use super::orders::{BasedOrders, RestCallResult, UserStreamFrame, parse_user_frame};
use super::signing::BasedSigner;
use super::{Category, MarketDefinition};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    Interrupt, SessionEnd, Socket, connect, disconnected, fatal, read_frame, spawn_session_with,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActionLifecycleTimestamps, InstrumentId, InternalOrderId};
use monte_execution::ExecutionError;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, interval};
use tokio_tungstenite::tungstenite::Message;

const VENUE: &str = "Based";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const SILENCE_LIMIT: Duration = Duration::from_secs(60);
const LISTEN_KEY_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30 * 60);
const MAX_KEEPALIVE_FAILURES: u32 = 3;
/// Based closes WebSocket connections after 24 h; proactively rotate at 23 h.
const PLANNED_RECONNECT_INTERVAL: Duration = Duration::from_secs(23 * 3600);
/// Maximum time to drain buffered frames from a rotated-out user stream socket.
const ROTATION_DRAIN_LIMIT: Duration = Duration::from_secs(5);
/// Maximum time to wait for `userStreamResync` after `userStreamGap` before reconciling.
const STREAM_GAP_TIMEOUT: Duration = Duration::from_secs(15);
/// Per-symbol server-side dead-man switch horizon (`POST /fapi/v1/countdownCancelAll`).
const DEAD_MAN_HORIZON_MS: u64 = 30_000;
/// Refresh the dead-man switch every 15 s (half the 30 s horizon).
const DEAD_MAN_REFRESH_INTERVAL: Duration = Duration::from_secs(15);

/// Everything needed to trade one Based perpetual (or spot) market live.
#[derive(Clone)]
pub struct BasedLiveConfig {
    pub instrument: InstrumentId,
    pub category: Category,
    /// Based symbol as `exchangeInfo` spells it, e.g. `BTCUSDT`.
    pub symbol: String,
    pub tick_size: f64,
    /// Perpetual only: leverage cap set at startup (`POST /fapi/v1/leverage`).
    pub leverage: Option<u32>,
    /// REST base URL (`https://api.based.trade` or `https://api-testnet.based.trade`).
    pub rest_url: String,
    /// Base URL for `/ws/<listenKey>` (`wss://api.based.trade/ws`).
    pub user_stream_url: String,
    pub api_key: String,
    pub api_secret: String,
}

/// Check the market and account, cancel resting orders, open the User Data
/// Stream, arm the dead-man switch, and start the worker thread.
pub fn connect_based_live_venue(
    config: BasedLiveConfig,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    spawn_live_venue_with(config, RecoveryLimits::default())
}

pub(crate) fn spawn_live_venue_with(
    config: BasedLiveConfig,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    spawn_live_venue_configured(
        config,
        limits,
        PLANNED_RECONNECT_INTERVAL,
        DEAD_MAN_REFRESH_INTERVAL,
    )
}

pub(crate) fn spawn_live_venue_configured(
    config: BasedLiveConfig,
    limits: RecoveryLimits,
    rotate_after: Duration,
    dead_man_refresh: Duration,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "based-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(
                runtime,
                config,
                limits,
                rotate_after,
                dead_man_refresh,
                command_rx,
                output,
            )
            .map(|(definition, session)| (definition, session.run()))
        },
    )
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: BasedLiveConfig,
    limits: RecoveryLimits,
    rotate_after: Duration,
    dead_man_refresh: Duration,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(MarketDefinition, Session), String> {
    let signer = BasedSigner::new(config.api_key, config.api_secret)?;
    let rest = Rest::new(&config.rest_url, config.category, config.symbol.clone(), signer)?;

    runtime.block_on(rest.sync_server_time())?;
    let definition = runtime.block_on(rest.fetch_definition())?;
    if definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "configured instrument {} does not match Based {} {} ({})",
            config.instrument,
            config.category.as_str(),
            config.symbol,
            definition.instrument
        ));
    }
    let units = super::units::units_from_definition(&definition)?;
    units.check_tick_size(config.tick_size)?;

    if config.category == Category::Perp {
        let leverage = config
            .leverage
            .ok_or_else(|| "Based perpetual requires leverage".to_owned())?;
        runtime.block_on(async {
            rest.check_perp_one_way_mode().await?;
            rest.set_perp_leverage(leverage).await
        })?;
    }

    cancel_resting_at_startup(
        &mut RestingBasedOrders {
            runtime,
            rest: &rest,
        },
        VENUE,
    )
    .map_err(|e| e.message().to_owned())?;

    let mut orders = BasedOrders::new(
        config.instrument.clone(),
        config.category,
        config.symbol.clone(),
        definition.base.clone(),
        definition.quote.clone(),
        units,
        now_timestamp_ns(),
    );

    let session_start_ms = rest.adjusted_now_ms();
    let (user_stream, listen_key) = runtime.block_on(async {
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
        let (ws, listen_key) = open_user_stream(&config.user_stream_url, &rest).await?;
        if config.category == Category::Perp {
            rest.countdown_cancel_all(DEAD_MAN_HORIZON_MS)
                .await
                .map_err(|e| format!("startup dead-man switch failed: {e}"))?;
        }
        Ok::<_, String>((ws, listen_key))
    })?;

    let now = Instant::now();
    Ok((
        definition,
        Session {
            category: config.category,
            user_stream_url: config.user_stream_url,
            rest,
            limits,
            rotate_after,
            dead_man_refresh,
            orders,
            user_stream,
            listen_key,
            inflight_rest: JoinSet::new(),
            commands,
            output,
            untimed: UntimedRequests::default(),
            last_user_stream_frame: now,
            user_stream_connected_at: now,
            stream_gap_since: None,
            keepalive_needed: false,
            keepalive_failures: 0,
            keepalive_inflight: false,
            session_start_ms,
        },
    ))
}

async fn open_user_stream(
    user_stream_url: &str,
    rest: &Rest,
) -> Result<(Socket, String), String> {
    let listen_key = rest.create_listen_key().await?;
    let url = format!("{}/{}", user_stream_url.trim_end_matches('/'), listen_key);
    let ws = connect(&url).await?;
    Ok((ws, listen_key))
}

struct RestingBasedOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a Rest,
}

impl RestingAtStartup for RestingBasedOrders<'_> {
    type Order = u64;

    fn resting_orders(&mut self) -> Result<RestingOrders<u64>, ExecutionError> {
        let all = self
            .runtime
            .block_on(self.rest.all_open_orders())
            .map_err(ExecutionError::new)?;
        let mut ours = Vec::new();
        let mut other_market = None;
        for (sym, oid) in all {
            if sym == self.rest.symbol() {
                ours.push(oid);
            } else if other_market.is_none() {
                other_market = Some(ExecutionError::new(format!(
                    "Based account has resting order {oid} on another symbol {sym} (expected {})",
                    self.rest.symbol()
                )));
            }
        }
        Ok(RestingOrders::with_other_market(ours, other_market))
    }

    fn cancel(&mut self, _orders: &[u64]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(self.rest.cancel_all_open_orders())
            .map_err(ExecutionError::new)
    }
}

enum RestTaskDone {
    Submit {
        internal_order_id: InternalOrderId,
        send_start_ts: u64,
        send_done_ts: u64,
        result: RestCallResult,
    },
    Cancel {
        internal_order_id: InternalOrderId,
        send_start_ts: u64,
        send_done_ts: u64,
        result: RestCallResult,
    },
    Modify {
        parent_id: InternalOrderId,
        child_id: InternalOrderId,
        send_start_ts: u64,
        send_done_ts: u64,
        result: RestCallResult,
    },
    CancelAll {
        internal_order_ids: Vec<InternalOrderId>,
        send_start_ts: u64,
        send_done_ts: u64,
        result: RestCallResult,
    },
    DeadManRefresh(Result<(), String>),
    Keepalive(Result<(), String>),
}

struct Session {
    category: Category,
    user_stream_url: String,
    rest: Rest,
    limits: RecoveryLimits,
    rotate_after: Duration,
    dead_man_refresh: Duration,
    orders: BasedOrders,
    user_stream: Socket,
    listen_key: String,
    inflight_rest: JoinSet<RestTaskDone>,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
    last_user_stream_frame: Instant,
    user_stream_connected_at: Instant,
    stream_gap_since: Option<Instant>,
    keepalive_needed: bool,
    keepalive_failures: u32,
    keepalive_inflight: bool,
    session_start_ms: u64,
}

impl Session {
    async fn run(mut self) {
        let mut heartbeat = interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut keepalive = interval(LISTEN_KEY_KEEPALIVE_INTERVAL);
        keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        keepalive.tick().await;
        let mut dead_man_tick = interval(self.dead_man_refresh);
        dead_man_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        dead_man_tick.tick().await;

        let end = loop {
            match self
                .step(&mut heartbeat, &mut keepalive, &mut dead_man_tick)
                .await
            {
                Ok(()) => {}
                Err(SessionEnd::Shutdown) => break SessionEnd::Shutdown,
                Err(SessionEnd::Fatal { error, connected }) => {
                    break SessionEnd::Fatal { error, connected };
                }
                Err(SessionEnd::Disconnected(reason)) => match self.recover(reason).await {
                    Ok(()) => {
                        dead_man_tick.reset();
                        keepalive.reset();
                    }
                    Err(Interrupt::Shutdown) => break SessionEnd::Shutdown,
                    Err(Interrupt::Lost(msg)) => {
                        break fatal(ExecutionError::new(msg));
                    }
                    Err(Interrupt::Failed(error)) => break fatal(error),
                },
            }
        };

        self.shutdown(end).await;
    }

    async fn step(
        &mut self,
        heartbeat: &mut tokio::time::Interval,
        keepalive: &mut tokio::time::Interval,
        dead_man_tick: &mut tokio::time::Interval,
    ) -> Result<(), SessionEnd> {
        tokio::select! {
            cmd = self.commands.recv() => {
                match cmd {
                    Some(command) => self.handle_command(command)?,
                    None => return Err(SessionEnd::Shutdown),
                }
            }
            Some(joined) = self.inflight_rest.join_next() => {
                let done = joined.map_err(|e| disconnected(format!("REST task join error: {e}")))?;
                self.handle_rest_done(done)?;
            }
            frame = self.user_stream.next() => {
                self.handle_user_stream_frame(frame).await?;
            }
            _ = heartbeat.tick() => {
                if self.last_user_stream_frame.elapsed() > SILENCE_LIMIT {
                    return Err(disconnected(format!(
                        "Based user stream silent for {:?}",
                        self.last_user_stream_frame.elapsed()
                    )));
                }
                if let Some(since) = self.stream_gap_since
                    && since.elapsed() > STREAM_GAP_TIMEOUT
                {
                    return Err(disconnected(format!(
                        "Based userStreamGap unresolved for {:?}; reconciling",
                        since.elapsed()
                    )));
                }
                if self.user_stream_connected_at.elapsed() >= self.rotate_after {
                    self.rotate_user_stream(dead_man_tick).await?;
                }
                self.user_stream
                    .send(Message::Ping(Vec::new().into()))
                    .await
                    .map_err(|e| disconnected(format!("Based user stream ping failed: {e}")))?;
                if self.keepalive_needed && !self.keepalive_inflight {
                    self.spawn_keepalive();
                }
            }
            _ = keepalive.tick() => {
                if !self.keepalive_inflight {
                    self.spawn_keepalive();
                }
            }
            _ = dead_man_tick.tick(), if self.category == Category::Perp => {
                let rest = self.rest.clone();
                self.inflight_rest.spawn(async move {
                    RestTaskDone::DeadManRefresh(rest.countdown_cancel_all(DEAD_MAN_HORIZON_MS).await)
                });
            }
        }
        if let Some(reason) = self.orders.take_needs_recovery() {
            return Err(disconnected(reason));
        }
        Ok(())
    }

    fn spawn_keepalive(&mut self) {
        self.keepalive_inflight = true;
        let rest = self.rest.clone();
        let listen_key = self.listen_key.clone();
        self.inflight_rest.spawn(async move {
            RestTaskDone::Keepalive(rest.keepalive_listen_key(&listen_key).await)
        });
    }

    fn spawn_deferred_cancels(&mut self) {
        for deferred in self.orders.drain_deferred_cancels() {
            let rest = self.rest.clone();
            self.inflight_rest.spawn(async move {
                let (send_start_ts, send_done_ts, result) =
                    rest.cancel_order(&deferred.params).await;
                RestTaskDone::Cancel {
                    internal_order_id: deferred.internal_order_id,
                    send_start_ts,
                    send_done_ts,
                    result,
                }
            });
        }
    }

    fn handle_command(&mut self, command: WorkerCommand) -> Result<(), SessionEnd> {
        let now_ns = now_timestamp_ns();
        match command {
            WorkerCommand::Submit(request) => {
                let id = request.internal_order_id.clone();
                match self.orders.submit(&request, now_ns) {
                    Ok(prepared) => {
                        self.untimed.take_id(id, now_ns);
                        let rest = self.rest.clone();
                        self.inflight_rest.spawn(async move {
                            let (send_start_ts, send_done_ts, result) =
                                rest.place_order(&prepared.params).await;
                            RestTaskDone::Submit {
                                internal_order_id: prepared.internal_order_id,
                                send_start_ts,
                                send_done_ts,
                                result,
                            }
                        });
                    }
                    Err(events) => {
                        self.output.time(id, ActionLifecycleTimestamps::default());
                        self.output.emit_all(events);
                    }
                }
            }
            WorkerCommand::Cancel(request) => {
                let id = request.internal_order_id.clone();
                match self.orders.cancel(&request, now_ns) {
                    Ok(prepared) => {
                        self.untimed.take_id(id, now_ns);
                        let rest = self.rest.clone();
                        self.inflight_rest.spawn(async move {
                            let (send_start_ts, send_done_ts, result) =
                                rest.cancel_order(&prepared.params).await;
                            RestTaskDone::Cancel {
                                internal_order_id: prepared.internal_order_id,
                                send_start_ts,
                                send_done_ts,
                                result,
                            }
                        });
                    }
                    Err(events) => {
                        self.output.time(id, ActionLifecycleTimestamps::default());
                        self.output.emit_all(events);
                    }
                }
            }
            WorkerCommand::Replace(request) => {
                let child_id = request.submit.internal_order_id.clone();
                match self.orders.replace(&request, now_ns) {
                    Ok(prepared) => {
                        self.untimed.take_id(child_id, now_ns);
                        let rest = self.rest.clone();
                        self.inflight_rest.spawn(async move {
                            let (send_start_ts, send_done_ts, result) =
                                rest.modify_order(&prepared.params).await;
                            RestTaskDone::Modify {
                                parent_id: prepared.parent_id,
                                child_id: prepared.child_id,
                                send_start_ts,
                                send_done_ts,
                                result,
                            }
                        });
                    }
                    Err(events) => {
                        self.output
                            .time(child_id, ActionLifecycleTimestamps::default());
                        self.output.emit_all(events);
                    }
                }
            }
            WorkerCommand::CancelAll(requests) => {
                let (covered, uncovered) = self.orders.prepare_cancel_all(&requests);
                for id in uncovered {
                    self.output.time(id, ActionLifecycleTimestamps::default());
                }
                if covered.is_empty() && !self.orders.has_open_orders() {
                    return Ok(());
                }
                for id in &covered {
                    self.untimed.take_id(id.clone(), now_ns);
                }
                let rest = self.rest.clone();
                self.inflight_rest.spawn(async move {
                    let (send_start_ts, send_done_ts, result) =
                        rest.cancel_all_open_orders_timed().await;
                    RestTaskDone::CancelAll {
                        internal_order_ids: covered,
                        send_start_ts,
                        send_done_ts,
                        result,
                    }
                });
            }
        }
        Ok(())
    }

    fn handle_rest_done(&mut self, done: RestTaskDone) -> Result<(), SessionEnd> {
        let now_ns = now_timestamp_ns();
        match done {
            RestTaskDone::Submit {
                internal_order_id,
                send_start_ts,
                send_done_ts,
                result,
            } => {
                self.untimed.sent(
                    &self.output,
                    [&internal_order_id],
                    send_start_ts,
                    Some(send_done_ts),
                );
                let events = self
                    .orders
                    .on_submit_reply(&internal_order_id, result, now_ns)
                    .map_err(fatal)?;
                self.output.emit_all(events);
                self.spawn_deferred_cancels();
            }
            RestTaskDone::Cancel {
                internal_order_id,
                send_start_ts,
                send_done_ts,
                result,
            } => {
                self.untimed.sent(
                    &self.output,
                    [&internal_order_id],
                    send_start_ts,
                    Some(send_done_ts),
                );
                let events = self
                    .orders
                    .on_cancel_reply(&internal_order_id, result, now_ns)
                    .map_err(fatal)?;
                self.output.emit_all(events);
                self.spawn_deferred_cancels();
            }
            RestTaskDone::Modify {
                parent_id,
                child_id,
                send_start_ts,
                send_done_ts,
                result,
            } => {
                self.untimed
                    .sent(&self.output, [&child_id], send_start_ts, Some(send_done_ts));
                let events = self
                    .orders
                    .on_modify_reply(&parent_id, &child_id, result, now_ns)
                    .map_err(fatal)?;
                self.output.emit_all(events);
                self.spawn_deferred_cancels();
            }
            RestTaskDone::CancelAll {
                internal_order_ids,
                send_start_ts,
                send_done_ts,
                result,
            } => {
                self.untimed.sent(
                    &self.output,
                    internal_order_ids.iter(),
                    send_start_ts,
                    Some(send_done_ts),
                );
                let events = self
                    .orders
                    .on_cancel_all_reply(&internal_order_ids, result, now_ns)
                    .map_err(fatal)?;
                self.output.emit_all(events);
                self.spawn_deferred_cancels();
            }
            RestTaskDone::DeadManRefresh(Ok(())) => {}
            RestTaskDone::DeadManRefresh(Err(err)) => {
                return Err(disconnected(format!(
                    "Based dead-man switch refresh failed: {err}"
                )));
            }
            RestTaskDone::Keepalive(Ok(())) => {
                self.keepalive_inflight = false;
                self.keepalive_needed = false;
                self.keepalive_failures = 0;
            }
            RestTaskDone::Keepalive(Err(err)) => {
                self.keepalive_inflight = false;
                self.keepalive_failures += 1;
                if self.keepalive_failures >= MAX_KEEPALIVE_FAILURES {
                    return Err(disconnected(format!(
                        "Based listenKey keepalive failed {MAX_KEEPALIVE_FAILURES} times: {err}"
                    )));
                }
                self.keepalive_needed = true;
                eprintln!(
                    "Based listenKey keepalive failed ({}/{MAX_KEEPALIVE_FAILURES}, will retry): \
                     {err}",
                    self.keepalive_failures
                );
            }
        }
        Ok(())
    }

    async fn handle_user_stream_frame(
        &mut self,
        frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<(), SessionEnd> {
        let Some(text) = read_frame(&mut self.user_stream, frame, VENUE)
            .await
            .map_err(disconnected)?
        else {
            self.last_user_stream_frame = Instant::now();
            return Ok(());
        };
        self.last_user_stream_frame = Instant::now();
        let frame = parse_user_frame(&text)
            .map_err(|e| disconnected(format!("Based user stream invalid JSON: {e}")))?;
        match frame {
            UserStreamFrame::ListenKeyExpired => {
                Err(disconnected("Based listenKeyExpired".to_owned()))
            }
            UserStreamFrame::UserStreamGap => {
                self.stream_gap_since.get_or_insert_with(Instant::now);
                self.orders.mark_stream_gap();
                eprintln!("Based: userStreamGap received; waiting for resync");
                Ok(())
            }
            UserStreamFrame::UserStreamResync { complete, reason } => {
                self.stream_gap_since = None;
                if !complete {
                    return Err(disconnected(format!(
                        "Based incomplete userStreamResync (r={:?}); reconciling by REST",
                        reason.as_deref()
                    )));
                }
                self.orders.clear_stream_gap();
                Ok(())
            }
            UserStreamFrame::OrderUpdate(update) => {
                let now_ns = now_timestamp_ns();
                let events = self
                    .orders
                    .on_stream_update(update, now_ns)
                    .map_err(fatal)?;
                self.output.emit_all(events);
                self.spawn_deferred_cancels();
                Ok(())
            }
            UserStreamFrame::Other => Ok(()),
        }
    }

    /// Open a fresh user stream before the 24 h connection limit, then close
    /// and drain the rotated-out socket so buffered fills/updates sent during
    /// the handshake are never lost.
    async fn rotate_user_stream(
        &mut self,
        dead_man_tick: &mut tokio::time::Interval,
    ) -> Result<(), SessionEnd> {
        // Refresh the 30 s dead-man switch before blocking on rotation I/O so
        // resting orders cannot be cancelled if handshake + drain takes >15 s.
        if self.category == Category::Perp {
            self.rest
                .countdown_cancel_all(DEAD_MAN_HORIZON_MS)
                .await
                .map_err(|e| disconnected(format!("Based pre-rotation dead-man refresh failed: {e}")))?;
        }
        if let Err(error) = self.rest.sync_server_time().await {
            eprintln!("Based rotate_user_stream sync_server_time failed: {error}");
        }
        let (new_ws, new_listen_key) = open_user_stream(&self.user_stream_url, &self.rest)
            .await
            .map_err(|e| disconnected(format!("Based planned rotation failed: {e}")))?;
        if self.category == Category::Perp {
            self.rest
                .countdown_cancel_all(DEAD_MAN_HORIZON_MS)
                .await
                .map_err(|e| disconnected(format!("Based post-rotation dead-man refresh failed: {e}")))?;
            dead_man_tick.reset();
        }
        let old_ws = std::mem::replace(&mut self.user_stream, new_ws);
        self.listen_key = new_listen_key;
        self.user_stream_connected_at = Instant::now();
        self.last_user_stream_frame = Instant::now();
        self.stream_gap_since = None;
        self.keepalive_needed = false;
        self.keepalive_failures = 0;
        self.drain_rotated_out(old_ws).await
    }

    async fn drain_rotated_out(&mut self, mut socket: Socket) -> Result<(), SessionEnd> {
        if let Err(error) = socket.send(Message::Close(None)).await {
            eprintln!("Based rotated-out socket close failed: {error}");
        }
        let deadline = Instant::now() + ROTATION_DRAIN_LIMIT;
        loop {
            let frame = match tokio::time::timeout_at(deadline, socket.next()).await {
                Ok(frame) => frame,
                Err(_) => {
                    eprintln!(
                        "Based rotated-out socket did not close within {ROTATION_DRAIN_LIMIT:?}"
                    );
                    return Ok(());
                }
            };
            let text = match frame {
                Some(Ok(Message::Text(text))) => text.to_string(),
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return Ok(()),
                Some(Ok(_)) => continue,
            };
            let Ok(UserStreamFrame::OrderUpdate(update)) = parse_user_frame(&text) else {
                continue;
            };
            let now_ns = now_timestamp_ns();
            let events = self
                .orders
                .on_stream_update(update, now_ns)
                .map_err(fatal)?;
            self.output.emit_all(events);
            self.spawn_deferred_cancels();
        }
    }

    async fn shutdown(mut self, end: SessionEnd) {
        self.inflight_rest.abort_all();
        while self.inflight_rest.join_next().await.is_some() {}
        self.untimed.drain(&self.output);

        let sweep_ok = if self.orders.has_open_orders() || matches!(end, SessionEnd::Fatal { .. }) {
            match self.rest.cancel_all_open_orders().await {
                Ok(()) => true,
                Err(error) => {
                    eprintln!("Based shutdown cancel-all failed: {error}");
                    false
                }
            }
        } else {
            true
        };

        // Disarm the dead-man switch only after a clean sweep so resting orders
        // are still protected if the shutdown sweep failed.
        if sweep_ok && self.category == Category::Perp {
            let _ = self.rest.countdown_cancel_all(0).await;
        }
        self.rest.delete_listen_key(&self.listen_key).await;
        let _ = self.user_stream.close(None).await;

        if let SessionEnd::Fatal { error, .. } = end {
            self.output.stop(error);
            crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output).await;
        }
    }
}
