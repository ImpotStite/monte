//! Lighter order entry for one perp, on a worker thread.
//!
//! Startup checks that the configured instrument and tick fit the market's
//! definition, verifies each public key and the maker-only assignment for a
//! split pair, reads each transaction nonce, cancels the orders the account already rests on
//! the market (see [`crate::resting_at_startup`]), reads the account's
//! position, and reads recent trades to seed `seen_trades`. It then opens the
//! websocket and subscribes to the account's orders on the market
//! (`account_orders`), its trades (`account_all_trades`), and its
//! transactions' outcomes (`account_tx`).
//!
//! From then on, the worker signs the strategy's requests into batches (see
//! [`super::orders`]) and sends them over the WebSocket (`jsonapi/sendtx`,
//! `jsonapi/sendtxbatch`), pipelining up to [`super::orders::MAX_IN_FLIGHT_TXS`]
//! transactions per key in flight without waiting for earlier replies, so nonces reach
//! the venue in order without queueing behind HTTP round trips. Nothing else
//! paces requests: one over the account's rate limit comes back as a
//! rejection like any other.
//!
//! Every transaction waits out the account tier's speed bump before it
//! executes: on a Premium account none for a cancel or a post-only order and
//! 140 ms for an order that takes; on a Standard account 300 ms for a cancel
//! or an order that takes, none for a post-only order; and the API key's transactions run in
//! nonce order, so a post-only order sent after a cancel waits for it.
//!
//! Auth tokens for the private channels last 7 hours, so every 6 hours the
//! worker renews the subscribed primary connection. The taker connection
//! has no subscriptions or expiring token.
//!
//! A lost or silent connection, or a batch whose reply never came, is
//! recovered (see [`recovery`]). Anything the order state cannot account for
//! is fatal, and so is a recovery that fails. On a fatal, and when the
//! strategy drops the venue with orders open, the worker cancels every order
//! on the market, so nothing is left resting while the strategy shuts down.

mod recovery;
mod rest;

use super::orders::{CancelAction, LighterOrders, OutgoingBatch, SendReply, SendReplyView};
use super::signing::{LighterSigner, refill::Refill};
use super::tx::{TxContext, auth_token};
use super::units::MarketUnits;
use super::{MarketDefinition, MarketKind};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    RecoveryShutdown, SessionEnd, Socket, connect, disconnected, next_json, read_frame,
    recovery_channel, send_json, send_text, spawn_session, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
pub(crate) use rest::Rest;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::{Message, protocol::frame::coding::CloseCode};

const VENUE: &str = "Lighter";

/// Bounds each step of the handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// How long startup may take in all before the venue gives up.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// The venue closes a connection it has heard nothing on for 2 minutes; ping
/// well inside that. Websocket pings do not count against message limits.
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 20_000 });
/// No frame at all for this long, pongs included, means the connection is
/// dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(60);
/// Bounds waiting for a WebSocket `jsonapi/sendtx` / `jsonapi/sendtxbatch`
/// reply before recovering the connection.
const SEND_REPLY_TIMEOUT: Duration = Duration::from_secs(10);
/// Bounds a nonce read started before an order needs it, which normally takes
/// 10-20 ms. An order queued meanwhile then starts its own read.
const EARLY_NONCE_TIMEOUT: Duration = Duration::from_secs(1);
/// An auth token's life, in seconds; the venue takes up to 8 hours.
const AUTH_LIFETIME_S: i64 = 7 * 60 * 60;
/// How often the connection is replaced, to renew its subscriptions' auth.
const CONNECTION_LIFETIME: Duration = Duration::from_secs(6 * 60 * 60);
/// Total time to verify overlap, drain updates and close the old socket.
const RENEWAL_DRAIN_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 5 });
/// A read's auth token is renewed once this old.
const AUTH_REUSE: Duration = Duration::from_secs(60 * 60);
/// How long shutdown waits for in-flight WS send replies and a final flush of
/// queued cancels before falling back to `cancel_everything`.
const SHUTDOWN_SEND_GRACE: Duration = Duration::from_secs(5);

/// How the primary key is used and which restrictions startup must verify.
#[derive(Clone)]
pub enum LighterKeyMode {
    /// Legacy single-key configurations skip the restrictions endpoint.
    Legacy,
    Generic,
    SplitMakerTaker {
        taker_index: u8,
        taker_secret: String,
    },
}

/// Everything the venue needs to trade one Lighter perp.
#[derive(Clone)]
pub struct LighterLiveConfig {
    pub instrument: InstrumentId,
    /// The market, as `orderBooks` describes it (see
    /// [`super::fetch_definitions`]).
    pub definition: MarketDefinition,
    pub tick_size: f64,
    /// The REST root, e.g. `https://mainnet.zklighter.elliot.ai`.
    pub rest_url: String,
    pub websocket_url: String,
    /// 304 on mainnet, 300 on testnet.
    pub chain_id: u32,
    /// The API key's private key in hex: 32 bytes for ECDSA, 40 for Schnorr.
    pub api_private_key_hex: String,
    pub account_index: i64,
    pub api_key_index: u8,
    pub key_mode: LighterKeyMode,
}

/// Check the account, open the session, and start the venue. Sends no order.
pub fn connect_lighter_live_venue(
    config: LighterLiveConfig,
) -> Result<WorkerVenue, ExecutionError> {
    let signer = LighterSigner::new(&config.api_private_key_hex).map_err(ExecutionError::new)?;
    spawn_live_venue_with(config, signer, RecoveryLimits::default())
}

/// Start the worker and wait for its session to open.
pub(crate) fn spawn_live_venue_with(
    config: LighterLiveConfig,
    signer: LighterSigner,
    limits: RecoveryLimits,
) -> Result<WorkerVenue, ExecutionError> {
    let (commands, command_rx, shutdown) = recovery_channel(COMMAND_CAPACITY);
    spawn_session(
        VENUE,
        "lighter-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, signer, limits, command_rx, output)
                .map(|session| session.run(shutdown))
        },
    )
}

/// The market's units, after checking that `config` names it as the venue
/// does and its tick fits.
fn market_units(config: &LighterLiveConfig) -> Result<MarketUnits, String> {
    let definition = &config.definition;
    if definition.kind != MarketKind::Perp {
        return Err(format!(
            "Lighter market {} is not a perp; order entry trades only perps",
            definition.market_index
        ));
    }
    if definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "Lighter names market {} {}, not {}",
            definition.market_index, definition.instrument, config.instrument
        ));
    }
    let units = MarketUnits::new(definition)?;
    units.check_tick_size(config.tick_size)?;
    Ok(units)
}

/// Everything before the session trades. See the module docs.
fn start(
    runtime: &tokio::runtime::Runtime,
    config: LighterLiveConfig,
    signer: LighterSigner,
    limits: RecoveryLimits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<Session, String> {
    let units = market_units(&config)?;
    let rest = Rest::new(&config.rest_url, config.account_index, config.api_key_index)?;
    let context = TxContext {
        chain_id: config.chain_id,
        account_index: config.account_index,
        api_key_index: config.api_key_index,
    };
    let public_key = signer.public_key_hex();
    let mut orders = LighterOrders::new(
        config.instrument.clone(),
        units,
        signer,
        context,
        now_timestamp_ns(),
    );
    runtime.block_on(async {
        let registered = rest.api_key_public().await?;
        if registered != public_key {
            return Err(format!(
                "Lighter account {} holds another public key for API key {} than this \
                 private key's",
                config.account_index, config.api_key_index
            ));
        }
        orders.set_next_nonce(rest.next_nonce().await?);
        Ok::<(), String>(())
    })?;
    eprintln!(
        "Lighter: trading {} (market {}) for account {} with API key {}",
        config.instrument,
        config.definition.market_index,
        config.account_index,
        config.api_key_index
    );
    let mut auth = AuthCache::default();
    // Verify explicit roles before cancelling any resting orders.
    let taker_rest = runtime.block_on(async {
        match &config.key_mode {
            LighterKeyMode::Legacy => Ok(None),
            LighterKeyMode::Generic => {
                let indexes = rest.maker_only_indexes(&auth.fresh(&mut orders)?).await?;
                if indexes.contains(&config.api_key_index) {
                    return Err(format!(
                        "Lighter generic key {} is maker-only",
                        config.api_key_index
                    ));
                }
                Ok(None)
            }
            LighterKeyMode::SplitMakerTaker {
                taker_index,
                taker_secret,
            } => {
                let taker = Rest::new(&config.rest_url, config.account_index, *taker_index)?;
                let signer = LighterSigner::new(taker_secret)?;
                if *taker_index == config.api_key_index
                    || signer.public_key_hex() == public_key
                    || taker.api_key_public().await? != signer.public_key_hex()
                {
                    return Err(
                        "Lighter taker key must be distinct and match the account".to_owned()
                    );
                }
                let indexes = rest.maker_only_indexes(&auth.fresh(&mut orders)?).await?;
                if !indexes.contains(&config.api_key_index) || indexes.contains(taker_index) {
                    return Err(format!(
                        "Lighter requires maker-only key {} and unrestricted key {taker_index}",
                        config.api_key_index
                    ));
                }
                orders.add_taker(signer, *taker_index, taker.next_nonce().await?);
                Ok(Some(taker))
            }
        }
    })?;
    cancel_resting_at_startup(
        &mut RestingLighterOrders {
            runtime,
            rest: &rest,
            orders: &mut orders,
            auth: &mut auth,
        },
        VENUE,
    )
    .map_err(|error| error.message().to_owned())?;
    orders.presume_sweeps_resolved();
    let socket = runtime.block_on(async {
        // Nothing rests yet, so nothing can move the position before the
        // session opens.
        let account = rest.account().await?;
        let position = orders.account_position(&account)?;
        orders.set_position(position);
        eprintln!("Lighter: position {}", orders.position_text(position));
        let token = auth.fresh(&mut orders)?;
        let startup_ms = now_timestamp_ns() / 1_000_000;
        let prior_trades = rest
            .trades_since(
                orders.units().market_index,
                startup_ms.saturating_sub(recovery::TRADE_LOOKBACK_MS),
                &token,
            )
            .await?;
        orders.seed_seen_trades(&prior_trades);
        open_session(
            &config.websocket_url,
            &rest,
            orders.units().market_index,
            &token,
            |_| {},
        )
        .await
    })?;
    let taker = if let Some(rest) = taker_rest {
        Some(TakerConnection {
            socket: runtime.block_on(connect(&config.websocket_url))?,
            rest,
            last_frame: Instant::now(),
        })
    } else {
        None
    };
    while orders.precompute_one()? {}
    Ok(Session {
        refill: Refill::new()?,
        websocket_url: config.websocket_url,
        rest,
        limits,
        orders,
        socket,
        taker,
        commands,
        output,
        auth,
        untimed: UntimedRequests::default(),
        last_frame: Instant::now(),
        opened: Instant::now(),
    })
}

/// An auth token, reused for reads until it is an hour old.
#[derive(Default)]
struct AuthCache {
    token: Option<(String, Instant)>,
}

impl AuthCache {
    /// A token for reads: the cached one while recent.
    fn get(&mut self, orders: &mut LighterOrders) -> Result<String, String> {
        match &self.token {
            Some((token, made)) if made.elapsed() < AUTH_REUSE => Ok(token.clone()),
            _ => self.fresh(orders),
        }
    }

    /// A new token, good for [`AUTH_LIFETIME_S`].
    fn fresh(&mut self, orders: &mut LighterOrders) -> Result<String, String> {
        let deadline = (now_timestamp_ns() / 1_000_000_000) as i64 + AUTH_LIFETIME_S;
        let context = *orders.context();
        let token = auth_token(&context, orders.signer(), deadline)?;
        self.token = Some((token.clone(), Instant::now()));
        Ok(token)
    }
}

/// Only the primary socket subscribes to account-wide updates. The second
/// socket carries taker requests and their send replies, never another book.
struct TakerConnection {
    socket: Socket,
    rest: Rest,
    last_frame: Instant,
}
type Frame = Option<Result<Message, tokio_tungstenite::tungstenite::Error>>;

// Split sessions poll one outstanding write per socket. A select branch
// can be dropped after start_send, so persist the flush phase and original
// deadline across polls. Never resubmit a partially written frame.
struct PendingWrite {
    message: Option<Message>,
    batch: Option<OutgoingBatch>,
    started: u64,
    deadline: Instant,
}

impl PendingWrite {
    fn new(message: Message, batch: Option<OutgoingBatch>) -> Self {
        Self {
            message: Some(message),
            batch,
            started: now_timestamp_ns(),
            deadline: Instant::now() + SEND_REPLY_TIMEOUT,
        }
    }

    async fn finish<S>(&mut self, socket: &mut S) -> Result<(), String>
    where
        S: futures_util::Sink<Message> + Unpin,
        S::Error: std::fmt::Display,
    {
        tokio::time::timeout_at(self.deadline, async {
            if self.message.is_some() {
                std::future::poll_fn(|cx| socket.poll_ready_unpin(cx)).await?;
                socket.start_send_unpin(self.message.take().unwrap())?;
            }
            socket.flush().await
        })
        .await
        .map_err(|_| "Lighter socket write timed out".to_owned())?
        .map_err(|error| format!("Lighter socket write failed: {error}"))
    }
}

#[derive(Default)]
struct Transport {
    writes: [Option<PendingWrite>; 2],
    sent_at: VecDeque<(String, Instant)>,
}

enum IoEvent {
    Read(Frame),
    Written(Result<(), String>),
}

async fn next_io(
    primary: &mut Socket,
    taker: &mut Option<TakerConnection>,
    transport: &mut Transport,
) -> (usize, IoEvent) {
    if let Some(taker) = taker {
        next_split_io(primary, &mut taker.socket, transport).await
    } else {
        (0, IoEvent::Read(primary.next().await))
    }
}

async fn next_split_io<S>(
    primary: &mut tokio_tungstenite::WebSocketStream<S>,
    taker: &mut tokio_tungstenite::WebSocketStream<S>,
    transport: &mut Transport,
) -> (usize, IoEvent)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    async fn poll_socket<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        socket: &mut tokio_tungstenite::WebSocketStream<S>,
        write: &mut Option<PendingWrite>,
    ) -> IoEvent {
        match write {
            Some(write) => IoEvent::Written(write.finish(socket).await),
            None => IoEvent::Read(socket.next().await),
        }
    }
    let [maker_write, taker_write] = &mut transport.writes;
    tokio::select! {
        event = poll_socket(primary, maker_write) => (0, event),
        event = poll_socket(taker, taker_write) => (1, event),
    }
}

struct Session {
    refill: Refill,
    taker: Option<TakerConnection>,
    websocket_url: String,
    rest: Rest,
    limits: RecoveryLimits,
    orders: LighterOrders,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    auth: AuthCache,
    /// Requests taken but not yet timed: timed when their batch goes out,
    /// or as soon as nothing will be sent for them.
    untimed: UntimedRequests,
    last_frame: Instant,
    /// When the current connection was opened.
    opened: Instant,
}

impl Session {
    async fn run(mut self, mut shutdown: RecoveryShutdown) {
        let mut interrupted = false;
        let mut end = self.trade().await;
        while let SessionEnd::Disconnected(reason) = end {
            end = match shutdown.during(Box::pin(self.recover(reason))).await {
                Ok(()) => self.trade().await,
                Err(SessionEnd::Shutdown) => {
                    interrupted = true;
                    SessionEnd::Shutdown
                }
                Err(end) => end,
            };
        }
        match end {
            SessionEnd::Disconnected(_) => unreachable!("recovered above"),
            SessionEnd::Shutdown => {
                // Graceful shutdown cancels each order; this catches any left.
                if self.orders.has_open_orders() {
                    self.cancel_everything(interrupted).await;
                }
                if !interrupted {
                    let _ = self.socket.close(None).await;
                }
            }
            SessionEnd::Fatal { error, .. } => {
                eprintln!("Lighter venue stopping: {error}");
                self.output.stop(error);
                self.untimed.drain(&self.output);
                self.cancel_everything(false).await;
                // Requests already queued are dropped; the venue refuses more.
                crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output)
                    .await;
            }
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        // A nonce read can take an HTTP round trip. Keep processing the
        // other key and account updates while it is outstanding.
        let mut refreshes = futures_util::stream::FuturesUnordered::new();
        let mut refreshing = [false; 2];
        // A key whose early read failed waits until an order needs its nonce.
        let mut early_failed = [false; 2];
        let mut transport = Transport::default();
        loop {
            if let Err(end) = self.flush(&mut transport).await {
                return end;
            }
            for (key, rest) in std::iter::once(&self.rest)
                .chain(self.taker.iter().map(|t| &t.rest))
                .enumerate()
            {
                let needed = self.orders.refresh_needed(key);
                let early = !needed && !early_failed[key] && self.orders.early_refresh_needed(key);
                if !refreshing[key] && (needed || early) {
                    refreshing[key] = true;
                    let rest = rest.clone();
                    refreshes.push(async move {
                        let read = rest.next_nonce();
                        let result = if early {
                            within(EARLY_NONCE_TIMEOUT, "an early nonce read", read).await
                        } else {
                            read.await
                        };
                        (key, early, result)
                    });
                }
            }
            let orders = &self.orders;
            self.untimed.settle(&self.output, |internal_order_id| {
                orders.is_queued(internal_order_id)
                    || transport.writes.iter().flatten().any(|w| {
                        w.batch
                            .as_ref()
                            .is_some_and(|b| b.requests.contains(internal_order_id))
                    })
            });
            let next_deadline = transport
                .sent_at
                .front()
                .map(|(_, at)| *at + SEND_REPLY_TIMEOUT);
            let needs_precompute = !self.refill.busy() && self.orders.needs_precompute();
            tokio::select! {
                biased;
                command = self.commands.recv() => match command {
                    Some(command) => {
                        self.on_command(command);
                        // Take whatever else is already queued, so requests
                        // the strategy sent together go out as one batch.
                        while let Ok(command) = self.commands.try_recv() {
                            self.on_command(command);
                        }
                    }
                    None => {
                        self.drain_on_shutdown(&mut transport).await;
                        return SessionEnd::Shutdown;
                    }
                },
                Some((key, early, result)) = refreshes.next(), if !refreshes.is_empty() => {
                    refreshing[key] = false;
                    early_failed[key] = early && result.is_err();
                    match result {
                        Ok(nonce) => self.orders.reset_nonce(key, nonce),
                        // An order queued meanwhile starts its own read.
                        Err(error) if early => eprintln!("Lighter early nonce read failed: {error}"),
                        Err(error) => return disconnected(format!("Lighter nonce read failed: {error}")),
                    }
                }
                frame = next_io(&mut self.socket, &mut self.taker, &mut transport) => {
                    if let Err(end) = self.on_frame(frame, &mut transport).await {
                        return end;
                    }
                }
                _ = async {
                    match next_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    return disconnected("Lighter send reply timed out".to_owned());
                }
                _ = heartbeat.tick() => {
                    if self.last_frame.elapsed() > SILENCE_LIMIT {
                        return disconnected(format!(
                            "Lighter sent nothing for {}s",
                            SILENCE_LIMIT.as_secs()
                        ));
                    }
                    if let Some(taker) = &self.taker {
                        if taker.last_frame.elapsed() > SILENCE_LIMIT {
                            return disconnected("Lighter taker socket timed out".to_owned());
                        }
                        for write in &mut transport.writes {
                            write.get_or_insert_with(|| PendingWrite::new(Message::Ping(Vec::new().into()), None));
                        }
                    } else if let Err(error) = self.socket.send(Message::Ping(Vec::new().into())).await {
                        return disconnected(format!("Lighter ping failed: {error}"));
                    }
                    if self.opened.elapsed() >= CONNECTION_LIFETIME
                        && !self.orders.has_in_flight()
                        && let Err(end) = self.renew_connection().await
                    {
                        return end;
                    }
                }
                result = self.refill.next() => match result {
                    Ok((key, item)) => self.orders.finish_refill(key, item),
                    Err(error) => return SessionEnd::Fatal {
                        error: ExecutionError::new(error),
                        connected: true,
                    },
                },
                _ = tokio::task::yield_now(), if needs_precompute => {
                    if let Err(error) = self.orders.start_refill(&mut self.refill) {
                        return SessionEnd::Fatal {
                            error: ExecutionError::new(error),
                            connected: true,
                        };
                    }
                }
            }
        }
    }

    /// Flush any queued shutdown cancels over WebSocket and wait briefly
    /// (bounded by `SHUTDOWN_SEND_GRACE`) for in-flight send replies before
    /// returning to `run()`, so an in-flight placement cannot race
    /// `cancel_everything`'s nonce and queued shutdown cancels are not dropped.
    async fn drain_on_shutdown(&mut self, transport: &mut Transport) {
        if let Err(error) = self.flush(transport).await {
            crate::events::order_cancel_failed(Some(VENUE), None, format_args!("{error:?}"));
        }
        let deadline = Instant::now() + SHUTDOWN_SEND_GRACE;
        while self.orders.has_in_flight() || transport.writes.iter().any(Option::is_some) {
            match tokio::time::timeout_at(
                deadline,
                next_io(&mut self.socket, &mut self.taker, transport),
            )
            .await
            {
                Ok(frame) => {
                    if self.on_frame(frame, transport).await.is_err() {
                        break;
                    }
                    if let Err(error) = self.flush(transport).await {
                        crate::events::order_cancel_failed(
                            Some(VENUE),
                            None,
                            format_args!("{error:?}"),
                        );
                    }
                }
                Err(_) => break,
            }
        }
        self.untimed.drain(&self.output);
    }

    fn on_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        self.untimed.take(&command);
        match &command {
            WorkerCommand::Submit(request) => {
                if let Err(reason) = self.orders.submit(request, now) {
                    self.output.emit_all(command.rejected(now, reason));
                }
            }
            WorkerCommand::Cancel(request) => match self.orders.cancel(request) {
                CancelAction::Queued | CancelAction::Deferred => {}
                CancelAction::CancelledLocally => {
                    self.output.emit(OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id: request.internal_order_id.clone(),
                        transaction_hash: None,
                    });
                }
                CancelAction::Refused(reason) => {
                    self.output.emit_all(command.rejected(now, reason));
                }
            },
            // The capability table gives Lighter no modify, so the order
            // manager never sends one.
            WorkerCommand::Replace(_) => self.output.emit_all(command.rejected(
                now,
                RejectReason::InvalidOrder("Lighter order entry does not modify orders".to_owned()),
            )),
            // One `CancelAllOrders` for the market for already-sent orders;
            // unsent orders are cancelled locally and Lighter reports each
            // resting order it removes.
            WorkerCommand::CancelAll(cancels) => {
                let events = self.orders.cancel_all(cancels, now);
                if !events.is_empty() {
                    self.output.emit_all(events);
                }
            }
        }
    }

    async fn on_frame(
        &mut self,
        (key, event): (usize, IoEvent),
        transport: &mut Transport,
    ) -> Result<(), SessionEnd> {
        let frame = match event {
            IoEvent::Written(result) => {
                let write = transport.writes[key].take().expect("pending write");
                if let Some(batch) = write.batch {
                    self.untimed.sent(
                        &self.output,
                        &batch.requests,
                        write.started,
                        result.is_ok().then(now_timestamp_ns),
                    );
                    transport.sent_at.push_back((batch.id, Instant::now()));
                }
                return result.map_err(disconnected);
            }
            IoEvent::Read(frame) => frame,
        };
        let split = self.taker.is_some();
        let socket = if key == 0 {
            self.last_frame = Instant::now();
            &mut self.socket
        } else {
            let taker = self.taker.as_mut().expect("frame from taker socket");
            taker.last_frame = Instant::now();
            &mut taker.socket
        };
        if split && let Some(Ok(Message::Ping(payload))) = &frame {
            transport.writes[key] = Some(PendingWrite::new(Message::Pong(payload.clone()), None));
            return Ok(());
        }
        let Some(text) = read_frame(socket, frame, VENUE)
            .await
            .map_err(disconnected)?
        else {
            return Ok(());
        };
        let message: WsFrame<'_> =
            serde_json::from_str(&text).map_err(|error| SessionEnd::Fatal {
                error: ExecutionError::new(format!("Lighter sent invalid JSON ({error}): {text}")),
                connected: true,
            })?;
        // Replies to `jsonapi/sendtx` / `jsonapi/sendtxbatch` carry our request
        // `id`, including refusals (`{"error":{"code":...,"message":...},"id":...}`).
        // Match them before `error_frame` so normal transaction rejections are
        // handled as order/cancel rejections instead of triggering `SessionEnd::Fatal`.
        if let Some(id) = message.id.as_deref()
            && self.orders.has_in_flight_id(id)
        {
            if let Some(pos) = transport
                .sent_at
                .iter()
                .position(|(sent_id, _)| sent_id == id)
            {
                transport.sent_at.remove(pos);
            }
            let reply = ws_send_reply_view(&message, &text);
            let events = self
                .orders
                .on_send_reply_view(id, reply, now_timestamp_ns())
                .map_err(|error| SessionEnd::Fatal {
                    error,
                    connected: true,
                })?;
            self.output.emit_all(events);
            return Ok(());
        }
        self.on_account_frame(&message, &text)
    }

    fn on_account_frame(&mut self, message: &WsFrame<'_>, text: &str) -> Result<(), SessionEnd> {
        if let Some(error) = message.error.filter(|raw| raw.get() != "null") {
            return Err(SessionEnd::Fatal {
                error: ExecutionError::new(format!("Lighter websocket error: {error}")),
                connected: true,
            });
        }
        if message.kind.as_deref() == Some("error") {
            return Err(SessionEnd::Fatal {
                error: ExecutionError::new(format!("Lighter websocket error: {text}")),
                connected: true,
            });
        }
        let events = self
            .orders
            .on_ws_frame(
                message.kind.as_deref().unwrap_or_default(),
                message.channel.as_deref().unwrap_or_default(),
                message.orders,
                message.trades,
                message.txs,
                now_timestamp_ns(),
            )
            .map_err(|error| SessionEnd::Fatal {
                error,
                connected: true,
            })?;
        self.output.emit_all(events);
        Ok(())
    }

    /// Sign and send queued batches over WebSocket (`jsonapi/sendtx` /
    /// `jsonapi/sendtxbatch`), pipelining up to `MAX_IN_FLIGHT_TXS` without
    /// waiting for earlier replies.
    async fn flush(&mut self, transport: &mut Transport) -> Result<(), SessionEnd> {
        for key in 0..=usize::from(self.taker.is_some()) {
            if transport.writes[key].is_some() {
                continue;
            }
            while let Some(batch) = self
                .orders
                .take_for_flush(&mut self.refill, key, now_timestamp_ns())
                .map_err(|error| SessionEnd::Fatal {
                    error: ExecutionError::new(error),
                    connected: true,
                })?
            {
                let text = batch.ws_message();
                if self.taker.is_some() {
                    transport.writes[key] =
                        Some(PendingWrite::new(Message::Text(text.into()), Some(batch)));
                    break;
                }
                let started = now_timestamp_ns();
                let sent = send_text(&mut self.socket, text).await;
                let done = sent.is_ok().then(now_timestamp_ns);
                self.untimed
                    .sent(&self.output, &batch.requests, started, done);
                if let Err(error) = sent {
                    return Err(disconnected(format!("Lighter send failed: {error}")));
                }
                transport.sent_at.push_back((batch.id, Instant::now()));
            }
        }
        Ok(())
    }

    /// Replace the connection with a freshly subscribed one, so the private
    /// channels never outlive their auth token.
    async fn renew_connection(&mut self) -> Result<(), SessionEnd> {
        let token = self
            .auth
            .fresh(&mut self.orders)
            .map_err(|error| SessionEnd::Fatal {
                error: ExecutionError::new(error),
                connected: true,
            })?;
        let market = self.orders.units().market_index;
        // Only the primary has expiring subscriptions. The unauthenticated
        // taker socket stays connected across primary token renewals.
        match open_session(&self.websocket_url, &self.rest, market, &token, |_| {}).await {
            Ok(socket) => {
                let old = std::mem::replace(&mut self.socket, socket);
                self.opened = Instant::now();
                self.last_frame = Instant::now();
                self.drain_replaced(old).await
            }
            // Recovery reconnects, and settles anything missed meanwhile.
            Err(error) => Err(disconnected(format!("Lighter renewal failed: {error}"))),
        }
    }

    /// Close a replaced connection and apply the updates sent on it while the
    /// new one was opening. One sent on both is applied once.
    async fn drain_replaced(&mut self, mut old: Socket) -> Result<(), SessionEnd> {
        // The replacement handshake consumes snapshots without applying them.
        // If the drain is incomplete, reconcile against trade history.
        let deadline = Instant::now() + RENEWAL_DRAIN_LIMIT;
        let timed_out = || disconnected("Lighter renewal drain timed out".to_owned());
        // A peer Close could have been queued before the replacement subscribed.
        // Only a Pong for this probe proves the old socket was still live then.
        // Heartbeat Pings have empty payloads.
        let probe = now_timestamp_ns().to_be_bytes();
        let mut overlap_confirmed = false;
        tokio::time::timeout_at(deadline, old.send(Message::Ping(probe.to_vec().into())))
            .await
            .map_err(|_| timed_out())?
            .map_err(|error| disconnected(format!("Lighter renewal ping failed: {error}")))?;
        // A ready stream can keep winning over timeout_at even past the deadline.
        while Instant::now() < deadline {
            let text = match tokio::time::timeout_at(deadline, old.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => text,
                Ok(Some(Ok(Message::Pong(payload))))
                    if !overlap_confirmed && payload[..] == probe =>
                {
                    overlap_confirmed = true;
                    tokio::time::timeout_at(deadline, old.send(Message::Close(None)))
                        .await
                        .map_err(|_| timed_out())?
                        .map_err(|error| {
                            disconnected(format!("Lighter replaced socket close failed: {error}"))
                        })?;
                    continue;
                }
                Ok(Some(Ok(Message::Close(frame)))) => {
                    if !overlap_confirmed {
                        return Err(disconnected(
                            "Lighter replaced socket closed before renewal pong".to_owned(),
                        ));
                    }
                    if let Some(frame) = frame
                        && frame.code != CloseCode::Normal
                    {
                        return Err(disconnected(format!(
                            "Lighter replaced socket closed: {frame}"
                        )));
                    }
                    return Ok(());
                }
                Ok(Some(Ok(_))) => continue,
                Ok(Some(Err(error))) => {
                    return Err(disconnected(format!(
                        "Lighter renewal drain failed: {error}"
                    )));
                }
                Ok(None) => {
                    return Err(disconnected(
                        "Lighter replaced socket ended without close".to_owned(),
                    ));
                }
                Err(_) => break,
            };
            let message = serde_json::from_str(&text)
                .map_err(|error| disconnected(format!("Lighter invalid renewal frame: {error}")))?;
            self.on_account_frame(&message, &text)?;
        }
        Err(timed_out())
    }

    /// A maker sweep can overtake a non-post-only GTC. When such an order
    /// is outstanding, also sequence a sweep behind it on the taker key.
    /// A stalled nonce read or send on either key must leave the other free.
    async fn cancel_everything(&mut self, interrupted: bool) {
        let taker = self.taker.as_ref().filter(|_| self.orders.has_taker_gtc());
        let orders = tokio::sync::Mutex::new(&mut self.orders);
        let keys = std::iter::once(&self.rest).chain(taker.map(|t| &t.rest));
        let sweeps = keys.enumerate().map(|(key, rest)| {
            let sweep = sweep_key(&orders, key, rest);
            async move {
                let result = if interrupted {
                    within(SHUTDOWN_SEND_GRACE, "Lighter shutdown sweep", sweep).await
                } else {
                    sweep.await
                };
                if let Err(error) = result {
                    crate::events::order_left_resting(VENUE, format_args!("key {key}: {error}"));
                }
            }
        });
        futures_util::future::join_all(sweeps).await;
    }
}

/// Re-read the nonce even when shutdown interrupted a previous send.
/// The signing state is shared, but no lock spans a network wait.
async fn sweep_key(
    orders: &tokio::sync::Mutex<&mut LighterOrders>,
    key: usize,
    rest: &Rest,
) -> Result<(), String> {
    let nonce = rest.next_nonce().await?;
    let batch = {
        let mut orders = orders.lock().await;
        orders.reset_nonce(key, nonce);
        orders.cancel_all_batch(key, now_timestamp_ns())?
    };
    let reply = match rest.send(&batch).await {
        Ok(reply) => reply,
        Err(error) => {
            orders.lock().await.abandon_sweep(&batch.id);
            return Err(error);
        }
    };
    let refused = matches!(reply, SendReply::Refused { .. });
    let mut orders = orders.lock().await;
    orders.sweep_reply(&batch, &reply);
    orders
        .on_send_reply_for(&batch.id, reply.clone(), now_timestamp_ns())
        .map_err(|error| error.to_string())?;
    if refused {
        return Err(format!("Lighter refused the cancel-all: {reply:?}"));
    }
    Ok(())
}

/// An error frame's error: `{"error": {...}}` or `{"type": "error", ...}`.
fn error_frame(message: &Value) -> Option<&Value> {
    message
        .get("error")
        .filter(|error| !error.is_null())
        .or_else(|| (message["type"] == "error").then_some(message))
}

#[derive(Deserialize)]
struct WsFrame<'a> {
    #[serde(rename = "type", default)]
    kind: Option<Cow<'a, str>>,
    #[serde(default)]
    channel: Option<Cow<'a, str>>,
    #[serde(default)]
    id: Option<Cow<'a, str>>,
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    message: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    error: Option<&'a RawValue>,
    #[serde(borrow, default)]
    tx_hash: Option<&'a RawValue>,
    #[serde(borrow, default)]
    orders: Option<&'a RawValue>,
    #[serde(borrow, default)]
    trades: Option<&'a RawValue>,
    #[serde(borrow, default)]
    txs: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsError<'a> {
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    message: Option<Cow<'a, str>>,
}

/// Convert a WebSocket `jsonapi/sendtx` / `jsonapi/sendtxbatch` reply frame
/// (matched by `id`) into a [`SendReplyView`] without building a `Value` tree.
///
/// Lighter returns `{"error":{"code":...,"message":"..."},"id":"..."}` on
/// refusal and `{"code":200,"id":"...","tx_hash":...}` on acceptance.
fn ws_send_reply_view<'a>(
    frame: &'a WsFrame<'a>,
    raw_text: &'a tokio_tungstenite::tungstenite::Utf8Bytes,
) -> SendReplyView<'a> {
    if let Some(error_raw) = frame.error.filter(|raw| raw.get() != "null") {
        let parsed = serde_json::from_str::<WsError<'a>>(error_raw.get()).ok();
        let code = parsed.as_ref().and_then(|e| e.code);
        let message = parsed
            .and_then(|e| e.message)
            .unwrap_or_else(|| Cow::Borrowed(error_raw.get()));
        return SendReplyView::Refused { code, message };
    }
    if frame.code == Some(200) {
        let hashes = frame.tx_hash.map(parse_raw_hashes).unwrap_or_default();
        SendReplyView::Accepted {
            hashes,
            raw: raw_text,
        }
    } else {
        SendReplyView::Refused {
            code: frame.code,
            message: frame
                .message
                .as_deref()
                .map(Cow::Borrowed)
                .unwrap_or(Cow::Borrowed(raw_text.as_str())),
        }
    }
}

fn parse_raw_hashes<'a>(raw: &'a RawValue) -> Vec<Cow<'a, str>> {
    let text = raw.get();
    match text.as_bytes().first() {
        Some(b'"') => serde_json::from_str::<Cow<'a, str>>(text)
            .map(|hash| vec![hash])
            .unwrap_or_default(),
        Some(b'[') => serde_json::from_str::<Vec<Cow<'a, str>>>(text).unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// Connect and subscribe to the account's orders on `market_index`, its
/// trades, and its transactions.
async fn open_session(
    url: &str,
    rest: &Rest,
    market_index: i64,
    auth: &str,
    mut observe: impl FnMut(Value),
) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    let account = rest.account_index;
    let subscriptions = [
        json!({"type": "subscribe", "channel": format!("account_orders/{market_index}/{account}"), "auth": auth}),
        json!({"type": "subscribe", "channel": format!("account_all_trades/{account}")}),
        json!({"type": "subscribe", "channel": format!("account_tx/{account}"), "auth": auth}),
    ];
    for subscribe in &subscriptions {
        send_json(&mut socket, subscribe).await?;
    }
    // The order and trade channels answer with a snapshot; the transaction
    // channel sends only updates.
    let mut pending = vec!["account_orders", "account_all_trades"];
    within(HANDSHAKE_TIMEOUT, "the subscriptions", async {
        while !pending.is_empty() {
            let message = next_json(&mut socket, VENUE).await?;
            if let Some(error) = error_frame(&message) {
                return Err(format!("Lighter refused a subscription: {error}"));
            }
            let kind = message["type"].as_str().unwrap_or_default();
            if let Some(channel) = kind
                .strip_prefix("subscribed/")
                .or_else(|| kind.strip_prefix("update/"))
            {
                pending.retain(|pending| *pending != channel);
                observe(message);
            }
        }
        Ok(())
    })
    .await?;
    Ok(socket)
}

/// One order the account rests, as `accountActiveOrders` lists it; only
/// printed.
#[derive(Debug)]
#[allow(dead_code)]
struct RestingLighterOrder(Value);

/// The account's orders at startup: listed by `accountActiveOrders` across
/// every market, and cancelled by the venue's order index (orders placed in
/// the app have no client order index). An order on another market is reported
/// so startup still refuses after cancelling this market's orders.
struct RestingLighterOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a Rest,
    orders: &'a mut LighterOrders,
    auth: &'a mut AuthCache,
}

impl RestingAtStartup for RestingLighterOrders<'_> {
    type Order = RestingLighterOrder;

    fn resting_orders(&mut self) -> Result<RestingOrders<RestingLighterOrder>, ExecutionError> {
        let token = self.auth.get(self.orders).map_err(ExecutionError::new)?;
        let resting = self
            .runtime
            .block_on(self.rest.active_orders(None, &token))
            .map_err(ExecutionError::new)?;
        let market = self.orders.units().market_index;
        let mut own = Vec::new();
        let mut other_market = None;
        for order in resting {
            if order["market_index"].as_i64() != Some(market) {
                if other_market.is_none() {
                    other_market = Some(ExecutionError::new(format!(
                        "Lighter account {} rests an order on market {}, not this strategy's \
                         {market}; one account trades one strategy",
                        self.rest.account_index, order["market_index"]
                    )));
                }
                continue;
            }
            own.push(RestingLighterOrder(order));
        }
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, resting: &[RestingLighterOrder]) -> Result<(), ExecutionError> {
        let indexes: Vec<i64> = resting
            .iter()
            .filter_map(|order| order.0["order_index"].as_i64())
            .collect();
        if indexes.is_empty() {
            return Ok(());
        }
        self.runtime
            .block_on(async {
                for chunk in indexes.chunks(super::orders::MAX_BATCH) {
                    let batch = self
                        .orders
                        .startup_cancel_batch(chunk, now_timestamp_ns())?;
                    match self.rest.send(&batch).await? {
                        SendReply::Accepted(_) => {}
                        SendReply::Refused { code, message } => {
                            // No nonce was consumed; read it again.
                            self.orders.set_next_nonce(self.rest.next_nonce().await?);
                            return Err(format!(
                                "Lighter refused the startup cancels ({code:?}): {message}"
                            ));
                        }
                    }
                }
                Ok(())
            })
            .map_err(ExecutionError::new)
    }
}

/// A session past its connection's lifetime, which starts once `begin` ends.
#[cfg(test)]
pub(super) fn spawn_for_renewal(
    config: LighterLiveConfig,
    begin: tokio::sync::oneshot::Receiver<()>,
) -> Result<WorkerVenue, ExecutionError> {
    let (commands, rx, shutdown) = recovery_channel(COMMAND_CAPACITY);
    spawn_session(
        VENUE,
        "lighter-renew",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            let signer = LighterSigner::new(&config.api_private_key_hex)?;
            let mut session = start(
                runtime,
                config,
                signer,
                RecoveryLimits::default(),
                rx,
                output,
            )?;
            session.opened -= CONNECTION_LIFETIME;
            Ok(async move {
                let _ = begin.await;
                session.run(shutdown).await;
            })
        },
    )
}

#[cfg(test)]
mod write_tests {
    use super::*;
    use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};

    #[tokio::test]
    async fn lighter_blocked_taker_write_does_not_stall_maker_cancel() {
        let (a, b) = tokio::io::duplex(256);
        let mut maker = WebSocketStream::from_raw_socket(a, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(b, Role::Server, None).await;
        let (a, _blocked) = tokio::io::duplex(1);
        let mut taker = WebSocketStream::from_raw_socket(a, Role::Client, None).await;
        let mut io = Transport::default();
        io.writes[1] = Some(PendingWrite::new(Message::text("take"), None));
        // Interrupt a partially written frame, just as a new command would.
        assert!(
            tokio::time::timeout(
                Duration::from_millis(10),
                next_split_io(&mut maker, &mut taker, &mut io)
            )
            .await
            .is_err()
        );
        assert!(io.writes[1].as_ref().unwrap().message.is_none());
        io.writes[0] = Some(PendingWrite::new(Message::text("cancel"), None));
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            next_split_io(&mut maker, &mut taker, &mut io),
        )
        .await
        .unwrap();
        assert!(matches!(result, (0, IoEvent::Written(Ok(())))));
        assert_eq!(peer.next().await.unwrap().unwrap(), Message::text("cancel"));
        io.writes[0] = None;
        io.writes[1].as_mut().unwrap().deadline = Instant::now();
        assert!(matches!(
            next_split_io(&mut maker, &mut taker, &mut io).await,
            (1, IoEvent::Written(Err(_)))
        ));
    }
}
