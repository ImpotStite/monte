//! Arcus order entry, on the `arcus-oe` worker thread. Orders and cancels go
//! over one session-mode WebSocket, which also carries the account's order,
//! fill and funding reports. A reply only says the matching engine was sent
//! the request, so every outcome comes from a report. REST reads the account
//! to start and to recover, and cancels what is left when stopping.
use super::orders::{Orders, is_ioc};
use super::recovery::{Read, Recovery, Streamed};
use super::rest::Rest;
use super::rules::MarketRules;
use super::signing::{
    ArcusAccount, ArcusKey, Placement, TimeInForce, cancel_message, placement_message,
};
use super::switch::{self, Switch};
use super::wire::{
    Answer, Channel, FundingRow, Signed, ThrottleScope, Update, cancel_request, parse,
    place_request,
};
use super::{REST, VENUE, WS};
use crate::events::{Attempt, UncleanShutdown};
use crate::live_session::{
    Interrupt, SessionEnd, Socket, connect, disconnected, drain_commands_after_fatal,
    drain_commands_during_recovery, fatal, read_frame, retry_until_or_shutdown, send_text,
    spawn_session_with, wait_poll_commands, within,
};
use crate::recovery::{Reply, Step};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{FutureExt, SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId};
use monte_execution::{
    ExecutionError, FundingPayment, OrderEvent, RejectReason, SubmitOrderRequest,
};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout_at};
use tokio_tungstenite::tungstenite::Message;

pub const TESTNET_REST: &str = "https://api.testnet.arcus.xyz";
pub const TESTNET_WS: &str = "wss://api.testnet.arcus.xyz/v1/ws";

const STARTUP_LIMIT: Duration = Duration::from_secs(45);
const HANDSHAKE_LIMIT: Duration = Duration::from_secs(10);
const RECOVERY_LIMIT: Duration = Duration::from_secs(60);
const RECOVERY_POLL: Duration = Duration::from_millis(250);
/// Limits the cancels sent when stopping.
const CLEANUP_LIMIT: Duration = Duration::from_secs(10);
/// Limits settling the orders those cancels ended.
#[cfg(not(test))]
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
#[cfg(test)]
const SETTLE_LIMIT: Duration = Duration::from_secs(2);
/// How long stopping waits for placements still without an outcome.
const LAST_REPORTS: Duration = Duration::from_secs(2);
/// How long reconnecting waits for replies still due on the old connection.
const LAST_REPLIES: Duration = Duration::from_secs(1);
const PING: Duration = Duration::from_secs(1);
/// The venue answers each ping, so this much silence means a dead connection.
const SILENCE_LIMIT: Duration = Duration::from_secs(3);
/// The venue cuts connections after 24 h. Reconnect first, at a moment when
/// no order is waiting for a report, or at the last at any moment.
const RECONNECT_AFTER: Duration = Duration::from_secs(12 * 3_600);
const RECONNECT_BY: Duration = Duration::from_secs(23 * 3_600);
/// Every order must expire, no sooner than a month ahead.
const ORDER_LIFETIME_US: u64 = 40 * 86_400 * 1_000_000;
/// Stop while the key can still sign the last cancels.
const KEY_EXPIRY_MARGIN_MS: u64 = 10 * 60 * 1_000;
/// How far before the last word from the venue recovery reads its history.
const HISTORY_OVERLAP_US: u64 = 60_000_000;
/// Fills this recent before starting are known not to be this session's.
const PRIOR_FILLS_US: u64 = 5 * 60_000_000;

#[derive(Clone)]
pub struct ArcusLiveConfig {
    pub instrument: InstrumentId,
    /// The venue's name for the market, e.g. `BTC-USD`.
    pub market: String,
    pub tick_size: f64,
    pub rest_url: String,
    pub websocket_url: String,
    pub account: ArcusAccount,
    pub key: ArcusKey,
}

impl ArcusLiveConfig {
    /// The venue's `(REST, WebSocket)` addresses.
    pub fn urls(testnet: bool) -> (&'static str, &'static str) {
        if testnet {
            (TESTNET_REST, TESTNET_WS)
        } else {
            (REST, WS)
        }
    }
}

/// What starting up learned about the market and account.
#[derive(Clone, Debug)]
pub struct ArcusStartup {
    /// Signed base units.
    pub starting_position: f64,
    pub definition: super::MarketDefinition,
}

fn wall_us() -> u64 {
    now_timestamp_ns() / 1_000
}

/// Check the market, key and account, cancel resting orders, arm the
/// dead-man switch, and start the worker.
pub fn connect_arcus_live_venue(
    config: ArcusLiveConfig,
) -> Result<(WorkerVenue, ArcusStartup), ExecutionError> {
    connect_with_recovery_limit(config, RECOVERY_LIMIT)
}

pub(super) fn connect_with_recovery_limit(
    config: ArcusLiveConfig,
    recovery_limit: Duration,
) -> Result<(WorkerVenue, ArcusStartup), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "arcus-oe",
        commands,
        STARTUP_LIMIT,
        move |runtime, output| {
            let (startup, session, switch) =
                start(runtime, config, recovery_limit, command_rx, output)?;
            Ok((startup, session.run(switch)))
        },
    )
    .map(|(venue, startup)| (venue.with_verified_shutdown(), startup))
}

struct AtStartup<'a> {
    runtime: &'a Runtime,
    rest: &'a Rest,
    market_id: u32,
}

impl RestingAtStartup for AtStartup<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<String>, ExecutionError> {
        let open = self.runtime.block_on(self.rest.open_orders());
        let (own, other): (Vec<_>, Vec<_>) = open
            .map_err(ExecutionError::new)?
            .into_iter()
            .partition(|row| row.market_id == self.market_id);
        let other_market = other.first().map(|row| {
            ExecutionError::new(format!(
                "the Arcus account has {} open orders in other markets, such as {} in market {}",
                other.len(),
                row.order_id,
                row.market_id
            ))
        });
        let own = own.into_iter().map(|row| row.order_id).collect();
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[String]) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(cancel_each(self.rest, self.market_id, orders))
            .map_err(ExecutionError::new)
    }
}

/// Cancel `orders` over REST. Canceling one already gone succeeds.
async fn cancel_each(rest: &Rest, market_id: u32, orders: &[String]) -> Result<(), String> {
    cancel_unacknowledged(rest, market_id, &mut orders.to_vec()).await
}

/// Cancel `orders`, keeping only those whose cancel was not acknowledged.
async fn cancel_unacknowledged(
    rest: &Rest,
    market_id: u32,
    orders: &mut Vec<String>,
) -> Result<(), String> {
    let mut replies = futures_util::stream::iter(std::mem::take(orders))
        .map(|order| async move {
            let reply = rest.cancel(market_id, &order).await;
            (order, reply)
        })
        .buffer_unordered(16);
    let mut result = Ok(());
    while let Some((order, reply)) = replies.next().await {
        let problem = match reply {
            Ok(Answer::Acknowledged(_)) => continue,
            Ok(refused) => format!("refused: {refused:?}"),
            Err(error) => format!("failed: {error}"),
        };
        result = Err(format!("Arcus cancel of {order} {problem}"));
        orders.push(order);
    }
    result
}

fn start(
    runtime: &Runtime,
    config: ArcusLiveConfig,
    recovery_limit: Duration,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(ArcusStartup, Session, Switch), String> {
    let rest = Rest::new(&config.rest_url, config.account, config.key)?;
    runtime.block_on(rest.check_clock())?;
    let market = runtime.block_on(rest.market(&config.market))?;
    market.check_trading()?;
    let definition = market.definition()?;
    if definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "Arcus market {} is {}, not {}",
            config.market, definition.instrument, config.instrument
        ));
    }
    let rules = MarketRules::new(&market)?;
    rules.check_tick(config.tick_size)?;
    let key_expires_ms = runtime.block_on(rest.check_key())?;
    if expiring(key_expires_ms) {
        return Err("the Arcus API key expires within 10 minutes".into());
    }

    let market_id = market.market_id;
    let mut resting = AtStartup {
        runtime,
        rest: &rest,
        market_id,
    };
    cancel_resting_at_startup(&mut resting, VENUE).map_err(|error| error.to_string())?;
    let fires_at = runtime.block_on(switch::arm(&rest, market_id))?;
    // Subscribe first, so nothing falls between the reads and the reports.
    let connection = runtime.block_on(Connection::open(&config.websocket_url, &rest.account))?;
    let seen = runtime.block_on(rest.fills_since(wall_us().saturating_sub(PRIOR_FILLS_US)))?;
    let position = rules.signed_steps(&runtime.block_on(rest.position(market_id))?)?;

    let startup = ArcusStartup {
        starting_position: rules.base(position),
        definition,
    };
    let funding_seen = connection
        .early
        .iter()
        .filter_map(|update| match update {
            Update::Funding(rows) => Some(rows),
            _ => None,
        })
        .flatten()
        .filter(|row| row.market_id == market_id)
        .map(|row| row.time)
        .collect();
    let switch = Switch::armed(rest.clone(), market_id, fires_at);
    let session = Session {
        websocket_url: config.websocket_url,
        instrument: config.instrument,
        recovery_limit,
        orders: Orders::new(market_id, rules, position, seen),
        rest,
        market_id,
        connection,
        posts: HashMap::new(),
        placements_after: None,
        cancels_after: None,
        funding_seen,
        key_expires_ms,
        commands,
        output,
        untimed: UntimedRequests::default(),
    };
    Ok((startup, session, switch))
}

fn expiring(key_expires_ms: Option<u64>) -> bool {
    key_expires_ms.is_some_and(|at| at < wall_us() / 1_000 + KEY_EXPIRY_MARGIN_MS)
}

/// A session-mode connection subscribed to the account.
struct Connection {
    socket: Socket,
    session_id: String,
    opened: Instant,
    last_heard: Instant,
    /// Epoch microseconds.
    last_heard_us: u64,
    last_request: u64,
    /// What arrived while subscribing.
    early: Vec<Update>,
}

impl Connection {
    async fn open(url: &str, account: &ArcusAccount) -> Result<Self, String> {
        let mut socket = connect(&format!("{url}?session=1")).await?;
        let mut session_id = None;
        let mut early = Vec::new();
        let mut waiting: HashSet<_> = Channel::ALL.into();
        within(HANDSHAKE_LIMIT, "the Arcus subscriptions", async {
            while !waiting.is_empty() || session_id.is_none() {
                let frame = socket.next().await;
                let Some(text) = read_frame(&mut socket, frame, VENUE).await? else {
                    continue;
                };
                for update in parse(&text).map_err(|error| error.to_string())? {
                    match update {
                        Update::Connected { session_id: id } => {
                            session_id = Some(id);
                            for channel in Channel::ALL {
                                send_text(&mut socket, channel.subscribe(account)).await?;
                            }
                        }
                        Update::Subscribed(channel) => {
                            waiting.remove(&channel);
                        }
                        Update::Error(text) => {
                            return Err(format!("Arcus refused a subscription: {text}"));
                        }
                        other => early.push(other),
                    }
                }
            }
            Ok(())
        })
        .await?;
        Ok(Self {
            socket,
            session_id: session_id.ok_or("Arcus sent no session ID")?,
            opened: Instant::now(),
            last_heard: Instant::now(),
            last_heard_us: wall_us(),
            last_request: 0,
            early,
        })
    }
}

/// A request whose reply is still to come.
enum Posted {
    Place(InternalOrderId),
    Cancel(InternalOrderId),
}

struct Session {
    websocket_url: String,
    instrument: InstrumentId,
    recovery_limit: Duration,
    rest: Rest,
    market_id: u32,
    orders: Orders,
    connection: Connection,
    /// By request ID on this connection.
    posts: HashMap<u64, Posted>,
    /// No placement, or no cancel, may be sent before these. The venue limits
    /// them separately.
    placements_after: Option<Instant>,
    cancels_after: Option<Instant>,
    /// Times of the payments already reported.
    funding_seen: HashSet<u64>,
    key_expires_ms: Option<u64>,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
}

impl Session {
    async fn run(mut self, mut switch: Switch) {
        let error = loop {
            let end = tokio::select! {
                biased;
                error = switch.keep() => fatal(error),
                end = self.trade() => end,
            };
            let reason = match end {
                SessionEnd::Disconnected(reason) => reason,
                SessionEnd::Shutdown => {
                    self.last_reports().await;
                    break None;
                }
                SessionEnd::Fatal { error, .. } => break Some(error),
            };
            crate::events::connection_dropped(VENUE, &reason);
            if let Err(error) = self.finish_connection().await {
                break Some(error);
            }
            let deadline = Instant::now() + self.recovery_limit;
            // Outlives a recovery cut short, whose funding still counts.
            let mut streamed = Streamed::default();
            let result = tokio::select! {
                biased;
                error = switch.keep() => Err(Interrupt::Failed(error)),
                // Kept off the worker's stack.
                result = timeout_at(deadline, Box::pin(self.recover(deadline, &mut streamed))) => {
                    result.unwrap_or_else(|_| Err(Interrupt::Lost("timed out".into())))
                }
            };
            let funding = self.funding(streamed.funding).map_err(Interrupt::Failed);
            match result.and(funding) {
                Ok(()) => crate::events::connection_restored(VENUE),
                Err(Interrupt::Shutdown) => break None,
                Err(Interrupt::Failed(error)) => break Some(error),
                Err(Interrupt::Lost(error)) => {
                    break Some(ExecutionError::new(format!(
                        "Arcus did not recover from \"{reason}\": {error}"
                    )));
                }
            }
        };
        self.untimed.drain(&self.output);
        let stopped = error.is_some();
        if let Some(error) = error {
            self.output.stop(error);
        }
        self.clean_up(switch).await;
        if stopped {
            drain_commands_after_fatal(&mut self.commands, &self.output).await;
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut ping = interval(PING);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let result = tokio::select! {
                // Liveness first: a busy queue must not hide a dead connection.
                biased;
                _ = ping.tick() => self.check().await,
                command = self.commands.recv() => match command {
                    Some(command) => self.send(command).await,
                    None => Err(SessionEnd::Shutdown),
                },
                frame = self.connection.socket.next() => {
                    self.connection.last_heard = Instant::now();
                    self.connection.last_heard_us = wall_us();
                    match read_frame(&mut self.connection.socket, frame, VENUE).await {
                        Ok(Some(text)) => self.receive(&text),
                        Ok(None) => Ok(()),
                        Err(error) => Err(disconnected(error)),
                    }
                }
            };
            if let Err(end) = result {
                return end;
            }
        }
    }

    /// Once a second: what no message will tell us.
    async fn check(&mut self) -> Result<(), SessionEnd> {
        if self.connection.last_heard.elapsed() > SILENCE_LIMIT {
            return Err(disconnected("Arcus went silent".into()));
        }
        if let Some(id) = self.orders.overdue() {
            return Err(disconnected(format!(
                "Arcus did not report on order {id:?}"
            )));
        }
        if expiring(self.key_expires_ms) {
            return Err(fatal(ExecutionError::new(
                "the Arcus API key is about to expire",
            )));
        }
        let age = self.connection.opened.elapsed();
        if age > RECONNECT_BY || (age > RECONNECT_AFTER && self.orders.longest_wait().is_none()) {
            return Err(disconnected("the connection is near its age limit".into()));
        }
        self.orders.forget_old();
        self.connection
            .socket
            .send(Message::Ping(Vec::new().into()))
            .await
            .map_err(|error| disconnected(format!("Arcus ping failed: {error}")))
    }

    async fn send(&mut self, command: WorkerCommand) -> Result<(), SessionEnd> {
        self.untimed.take(&command);
        match command {
            WorkerCommand::Submit(request) => self.place(request).await,
            WorkerCommand::Cancel(request) => self.cancel(request.internal_order_id).await,
            WorkerCommand::CancelAll(requests) => {
                for request in requests {
                    self.cancel(request.internal_order_id).await?;
                }
                Ok(())
            }
            // The strategy never sends one: `venue_capabilities` rules it out.
            WorkerCommand::Replace(_) => {
                let reason = RejectReason::InvalidOrder("Arcus orders are not modified".into());
                self.output
                    .emit_all(command.rejected(now_timestamp_ns(), reason));
                self.untimed.drain(&self.output);
                Ok(())
            }
        }
    }

    fn rejected(&self, id: InternalOrderId, reason: RejectReason) {
        self.output.emit(OrderEvent::Rejected {
            timestamp: now_timestamp_ns(),
            internal_order_id: id,
            reason,
            transaction_hash: None,
        });
    }

    fn cancel_rejected(&self, id: InternalOrderId, reason: RejectReason) {
        self.output.emit(OrderEvent::CancelRejected {
            timestamp: now_timestamp_ns(),
            internal_order_id: id,
            reason,
            transaction_hash: None,
        });
    }

    /// Why nothing may be sent yet on an allowance quiet until `after`.
    fn throttled(&self, after: Option<Instant>) -> Option<RejectReason> {
        let until = after.max(self.rest.ip.until())?;
        let wait = until.checked_duration_since(Instant::now())?;
        Some(RejectReason::RateLimited(format!(
            "Arcus is rate limiting for another {} ms",
            wait.as_millis()
        )))
    }

    async fn place(&mut self, request: SubmitOrderRequest) -> Result<(), SessionEnd> {
        let id = request.internal_order_id.clone();
        let quantized = match self.throttled(self.placements_after) {
            Some(reason) => Err(reason),
            None => self.orders.rules.quantize(request.price, request.quantity),
        };
        let order = match quantized {
            Ok(order) => order,
            Err(reason) => {
                self.untimed.not_sent(&self.output, &id);
                self.rejected(id, reason);
                return Ok(());
            }
        };
        let client = self.orders.submit(&request, &order);
        let placement = Placement {
            market_id: self.market_id,
            client_id: &client,
            good_til_us: wall_us() + ORDER_LIFETIME_US,
            price_ticks: order.price_ticks,
            size_steps: order.size_steps,
            side: request.side,
            time_in_force: match (is_ioc(&request), request.post_only) {
                (true, _) => TimeInForce::Ioc,
                (false, true) => TimeInForce::Alo,
                (false, false) => TimeInForce::Gtt,
            },
        };
        let account = &self.rest.account;
        let timestamp = self.rest.clock.next();
        let session = Some(self.connection.session_id.as_str());
        let message = placement_message(account, &placement, timestamp, session);
        let signed = self.signed(&message, timestamp);
        let text = place_request(account, &placement, &order.price, &order.size, signed);
        self.post(text, Posted::Place(id)).await
    }

    async fn cancel(&mut self, id: InternalOrderId) -> Result<(), SessionEnd> {
        let target = match self.throttled(self.cancels_after) {
            Some(reason) => Err(reason),
            None => self.orders.cancel(&id),
        };
        let order = match target {
            Ok(order) => order,
            Err(reason) => {
                self.untimed.not_sent(&self.output, &id);
                self.cancel_rejected(id, reason);
                return Ok(());
            }
        };
        let account = &self.rest.account;
        let timestamp = self.rest.clock.next();
        let session = Some(self.connection.session_id.as_str());
        let message = cancel_message(account, self.market_id, &order, timestamp, session);
        let signed = self.signed(&message, timestamp);
        let text = cancel_request(account, self.market_id, &order, signed);
        self.post(text, Posted::Cancel(id)).await
    }

    fn signed(&self, message: &str, timestamp: u64) -> Signed<'_> {
        Signed {
            id: self.connection.last_request + 1,
            api_key: self.rest.key.api_key(),
            timestamp,
            signature: self.rest.key.sign(message),
        }
    }

    async fn post(&mut self, text: String, posted: Posted) -> Result<(), SessionEnd> {
        self.connection.last_request += 1;
        let started = now_timestamp_ns();
        let sent = send_text(&mut self.connection.socket, text).await;
        let done = sent.is_ok().then(now_timestamp_ns);
        let (Posted::Place(id) | Posted::Cancel(id)) = &posted;
        self.untimed.sent(&self.output, [id], started, done);
        self.posts.insert(self.connection.last_request, posted);
        // Part of it may have left, so a failed write is not a refusal.
        sent.map_err(|error| disconnected(format!("Arcus send failed: {error}")))
    }

    fn receive(&mut self, text: &str) -> Result<(), SessionEnd> {
        for update in parse(text).map_err(fatal)? {
            let now = now_timestamp_ns();
            match update {
                Update::Order(row) => {
                    let events = self.orders.on_order(&row, now)?;
                    self.output.emit_all(events);
                }
                Update::Fills(rows) => {
                    for row in &rows {
                        let events = self.orders.on_fill(row, now).map_err(fatal)?;
                        self.output.emit_all(events);
                    }
                }
                Update::Funding(rows) => self.funding(rows).map_err(fatal)?,
                Update::Reply { id, answer } => self.answered(id, answer)?,
                Update::Error(text) => {
                    return Err(disconnected(format!("Arcus refused a message: {text}")));
                }
                Update::Connected { .. } | Update::Subscribed(_) | Update::Ignored => {}
            }
        }
        Ok(())
    }

    fn answered(&mut self, request: u64, answer: Answer) -> Result<(), SessionEnd> {
        let Some(posted) = self.posts.remove(&request) else {
            return Err(disconnected(format!(
                "Arcus answered unknown request {request}"
            )));
        };
        let reason = match answer {
            // Only a report says what became of it. The ID makes the order
            // recognizable in one that names no client ID.
            Answer::Acknowledged(order) => {
                if let (Posted::Place(id), Some(order)) = (&posted, order) {
                    self.orders.bind(id, &order).map_err(fatal)?;
                }
                return Ok(());
            }
            Answer::Unknown(text) => return Err(disconnected(text)),
            Answer::Refused(reason) => reason,
            Answer::Throttled(ThrottleScope::Ip, wait, reason) => {
                self.rest.ip.throttled(wait);
                reason
            }
            Answer::Throttled(ThrottleScope::Pool, wait, reason) => {
                let after = match posted {
                    Posted::Place(_) => &mut self.placements_after,
                    Posted::Cancel(_) => &mut self.cancels_after,
                };
                // Of overlapping throttles, the later end holds.
                *after = (*after).max(Some(Instant::now() + wait));
                reason
            }
        };
        match posted {
            Posted::Place(id) => {
                if self.orders.refuse(&id).map_err(fatal)? {
                    self.rejected(id, reason);
                }
            }
            Posted::Cancel(id) => {
                if self.orders.cancel_refused(&id) {
                    self.cancel_rejected(id, reason);
                }
            }
        }
        Ok(())
    }

    fn funding(&mut self, rows: Vec<FundingRow>) -> Result<(), ExecutionError> {
        for row in rows {
            if row.market_id != self.market_id || !self.funding_seen.insert(row.time) {
                continue;
            }
            let quote = row
                .payment
                .parse()
                .ok()
                .filter(|quote: &f64| quote.is_finite())
                .ok_or_else(|| {
                    ExecutionError::new(format!("invalid Arcus funding payment {:?}", row.payment))
                })?;
            self.output.funding(FundingPayment {
                instrument: self.instrument.clone(),
                quote,
                timestamp: row.time * 1_000,
            });
        }
        Ok(())
    }

    /// Take what the old connection still has to say. A refusal of a placement
    /// is proof nothing else will give, so if the connection still works, wait
    /// a moment for the replies due on it.
    async fn finish_connection(&mut self) -> Result<(), ExecutionError> {
        let deadline = Instant::now() + LAST_REPLIES;
        loop {
            let socket = &mut self.connection.socket;
            let frame = if self.posts.is_empty() {
                socket.next().now_or_never()
            } else {
                timeout_at(deadline, socket.next()).await.ok()
            };
            let Some(frame) = frame else { break };
            match read_frame(socket, frame, VENUE).await {
                Ok(Some(text)) => {
                    self.connection.last_heard_us = wall_us();
                    if let Err(SessionEnd::Fatal { error, .. }) = self.receive(&text) {
                        return Err(error);
                    }
                }
                Ok(None) => {}
                Err(_) => break,
            }
        }
        self.posts.clear();
        Ok(())
    }

    /// How far back the account's records may hold something unreported.
    fn history_start(&self) -> u64 {
        let waiting = self.orders.longest_wait().unwrap_or_default().as_micros() as u64;
        self.connection
            .last_heard_us
            .min(wall_us().saturating_sub(waiting))
            .saturating_sub(HISTORY_OVERLAP_US)
    }

    /// Reconnect and settle every order from the account's own records. Both
    /// a resting order and an unanswered placement are kept, never resent.
    /// The caller reports the funding left in `streamed`, however this ends.
    async fn recover(
        &mut self,
        deadline: Instant,
        streamed: &mut Streamed,
    ) -> Result<(), Interrupt> {
        let since = self.history_start();
        let mut recovery = Recovery::start(&self.orders, deadline).map_err(Interrupt::Failed)?;
        let Self {
            rest,
            orders,
            commands,
            output,
            market_id,
            ..
        } = self;
        let market_id = *market_id;
        while let Some(step) = recovery.driver.step {
            if step == Step::Connect {
                let mut connection = retry_until_or_shutdown(
                    deadline,
                    Attempt::Reconnect("Arcus"),
                    commands,
                    output,
                    VENUE,
                    || Connection::open(&self.websocket_url, &rest.account),
                )
                .await
                .ok_or(Interrupt::Shutdown)?
                .map_err(Interrupt::Lost)?;
                for update in connection.early.drain(..) {
                    streamed.push(update).map_err(Interrupt::Failed)?;
                }
                // Nothing since the old connection is settled yet, which
                // matters if recovery is cut short.
                connection.last_heard_us = self.connection.last_heard_us;
                self.connection = connection;
                recovery
                    .reply(Reply::Connected, orders, output)
                    .map_err(Interrupt::Failed)?;
                continue;
            }
            let socket = &mut self.connection.socket;
            let finished = match step {
                Step::Connect => unreachable!("handled above"),
                Step::Read => {
                    let read = retry_until_or_shutdown(
                        deadline,
                        Attempt::Recover("Arcus", "reads"),
                        commands,
                        output,
                        VENUE,
                        async || read_account(rest, orders, since).await,
                    );
                    match streamed.during(socket, settled(read)).await? {
                        Some(read) => {
                            let read = read.map_err(Interrupt::Failed)?;
                            recovery
                                .reconcile(read, streamed, orders, output)
                                .map_err(Interrupt::Failed)?;
                            true
                        }
                        None => false,
                    }
                }
                Step::Position => {
                    let read = retry_until_or_shutdown(
                        deadline,
                        Attempt::Recover("Arcus", "position"),
                        commands,
                        output,
                        VENUE,
                        async || orders.rules.signed_steps(&rest.position(market_id).await?),
                    );
                    match streamed.during(socket, settled(read)).await? {
                        Some(_) if streamed.changed() => {
                            recovery.driver.invalidate().map_err(Interrupt::Failed)?;
                            true
                        }
                        Some(position) => {
                            recovery
                                .reply(Reply::Position(position), orders, output)
                                .map_err(Interrupt::Failed)?;
                            true
                        }
                        None => false,
                    }
                }
                Step::Arm => {
                    let arm = retry_until_or_shutdown(
                        deadline,
                        Attempt::Recover("Arcus", "dead-man switch"),
                        commands,
                        output,
                        VENUE,
                        || switch::arm(rest, market_id),
                    );
                    match streamed.during(socket, settled(arm)).await? {
                        Some(_) if streamed.changed() => {
                            recovery.driver.invalidate().map_err(Interrupt::Failed)?;
                            true
                        }
                        Some(_) => {
                            recovery
                                .reply(Reply::Armed, orders, output)
                                .map_err(Interrupt::Failed)?;
                            true
                        }
                        None => false,
                    }
                }
                Step::Drain => {
                    if drain_commands_during_recovery(commands, output, VENUE) {
                        return Err(Interrupt::Shutdown);
                    }
                    recovery
                        .reply(Reply::Drained, orders, output)
                        .map_err(Interrupt::Failed)?;
                    true
                }
            };
            if !finished {
                recovery.driver.lost().map_err(Interrupt::Failed)?;
            } else if recovery.driver.step == Some(Step::Read) {
                let pause = wait_poll_commands(RECOVERY_POLL, commands, output, VENUE);
                if streamed.during(socket, pause).await?.is_none() {
                    recovery.driver.lost().map_err(Interrupt::Failed)?;
                }
            }
        }
        self.connection.last_heard = Instant::now();
        self.connection.last_heard_us = wall_us();
        Ok(())
    }

    /// Give placements still without an outcome a moment to get one, so they
    /// can be canceled by ID instead of being left to the dead-man switch.
    async fn last_reports(&mut self) {
        let deadline = Instant::now() + LAST_REPORTS;
        while self.orders.uncertain() {
            let Ok(frame) = timeout_at(deadline, self.connection.socket.next()).await else {
                return;
            };
            match read_frame(&mut self.connection.socket, frame, VENUE).await {
                Ok(Some(text)) if self.receive(&text).is_ok() => {}
                Ok(None) => {}
                _ => return,
            }
        }
    }

    /// Cancel everything in the market, confirm the book is empty, report how
    /// each order ended, and only then disarm the switch. It stays armed after
    /// any failure: an order may still be open, or arrive late.
    async fn clean_up(&mut self, switch: Switch) {
        let known = self
            .orders
            .orders
            .values()
            .filter(|order| order.core.active())
            .filter_map(|order| order.venue.clone())
            .collect();
        let mut problem = String::from("no answer");
        let swept = timeout_at(
            Instant::now() + CLEANUP_LIMIT,
            sweep(&self.rest, self.market_id, known, &mut problem),
        )
        .await;
        if swept.is_err() {
            crate::events::order_left_resting(VENUE, &problem);
            self.output.cleanup_failed(ExecutionError::new(format!(
                "Arcus orders may still be open until the dead-man switch cancels them, \
                 and their last fills are unreported: {problem}"
            )));
            return;
        }
        if let Err(error) = self.settle_last().await {
            error.log(VENUE);
            self.output.cleanup_failed(ExecutionError::new(format!(
                "Arcus did not confirm how the last orders ended, so fills may be unreported: {error}"
            )));
            return;
        }
        switch.stop().await;
        if let Err(error) = self.rest.set_switch(self.market_id, None).await {
            crate::events::dead_man_switch_left_armed(VENUE, &error);
        }
    }

    /// Report how the orders just canceled ended. An order can fill before its
    /// cancel arrives, and nobody reads the connection's reports any more, so
    /// this settles them from the account's records as [`Self::recover`] does.
    async fn settle_last(&mut self) -> Result<(), UncleanShutdown> {
        if self
            .orders
            .orders
            .values()
            .all(|order| order.core.accounted())
        {
            return Ok(());
        }
        let since = self.history_start();
        let deadline = Instant::now() + SETTLE_LIMIT;
        let mut problem = String::from("no answer");
        let mut late_open = false;
        let settling = settle_canceled(
            &self.rest,
            &mut self.orders,
            &self.output,
            since,
            deadline,
            &mut problem,
            &mut late_open,
        );
        let error = match timeout_at(deadline, Box::pin(settling)).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => error.to_string(),
            Err(_) => problem,
        };
        // A placement with no outcome can still arrive and rest.
        Err(if late_open || self.orders.uncertain() {
            UncleanShutdown::OrdersResting(error)
        } else {
            UncleanShutdown::FillsUnconfirmed(error)
        })
    }
}

/// Read what happened to the account since `since`. The inner error is one no
/// retry can fix.
async fn read_account(
    rest: &Rest,
    orders: &mut Orders,
    since: u64,
) -> Result<Result<Read, ExecutionError>, String> {
    // Open orders first: one that ends during the reads is then in the history.
    let open = match orders.remember_open(rest.open_orders().await?) {
        Ok(open) => open,
        Err(error) => return Ok(Err(error)),
    };
    for row in rest.orders_since(since).await? {
        if let Err(error) = orders.remember(row) {
            return Ok(Err(error));
        }
    }
    let fills = rest.fills_since(since).await?;
    Ok(Ok(Read { open, fills }))
}

/// Read the account until every order has ended, its fills are all reported
/// and the position agrees with them. `problem` says what is still missing, and
/// `late_open` whether the last listing it read had open orders.
async fn settle_canceled(
    rest: &Rest,
    orders: &mut Orders,
    output: &WorkerOutput,
    since: u64,
    deadline: Instant,
    problem: &mut String,
    late_open: &mut bool,
) -> Result<(), ExecutionError> {
    let market_id = orders.market_id;
    let mut recovery = Recovery::start(orders, deadline)?;
    recovery.reply(Reply::Connected, orders, output)?;
    loop {
        match read_account(rest, orders, since).await {
            Ok(read) => {
                let read = read?;
                // A placement that arrived after the sweep.
                let late: Vec<_> = read
                    .open
                    .iter()
                    .filter_map(|id| orders.orders[id].venue.clone())
                    .collect();
                *late_open = !late.is_empty();
                recovery.reconcile(read, &mut Streamed::default(), orders, output)?;
                if !late.is_empty() {
                    *problem = format!("{} orders are still open", late.len());
                    if let Err(error) = cancel_each(rest, market_id, &late).await {
                        *problem = error;
                    }
                } else if recovery.driver.step == Some(Step::Position) {
                    match rest.position(market_id).await {
                        Ok(position) => {
                            let position = orders
                                .rules
                                .signed_steps(&position)
                                .map_err(ExecutionError::new)?;
                            recovery.reply(Reply::Position(position), orders, output)?;
                            if recovery.driver.step == Some(Step::Arm) {
                                return Ok(());
                            }
                            *problem = "the position does not match the fills".into();
                        }
                        Err(error) => *problem = error,
                    }
                } else {
                    *problem = "an order or fill is missing from Arcus's records".into();
                }
            }
            Err(error) => *problem = error,
        }
        if recovery.driver.step != Some(Step::Read) {
            recovery.driver.invalidate()?;
        }
        sleep(RECOVERY_POLL).await;
    }
}

/// The value of a read, or why recovery ends with it.
async fn settled<T>(read: impl Future<Output = Option<Result<T, String>>>) -> Result<T, Interrupt> {
    read.await
        .ok_or(Interrupt::Shutdown)?
        .map_err(Interrupt::Lost)
}

/// Cancel the market's orders until the account lists none and every cancel
/// was acknowledged. `orders` are canceled listed or not: a listing can lag, so
/// an empty one does not make up for a failed cancel. Canceling an order that
/// is already gone changes nothing.
async fn sweep(rest: &Rest, market_id: u32, mut orders: Vec<String>, problem: &mut String) {
    loop {
        let canceled = cancel_unacknowledged(rest, market_id, &mut orders).await;
        match rest.open_orders().await {
            Ok(rows) => {
                for row in rows {
                    if row.market_id == market_id && !orders.contains(&row.order_id) {
                        orders.push(row.order_id);
                    }
                }
                if orders.is_empty() {
                    return;
                }
                *problem = canceled
                    .err()
                    .unwrap_or_else(|| format!("{} orders are still open", orders.len()));
            }
            Err(error) => *problem = error,
        }
        sleep(RECOVERY_POLL).await;
    }
}
