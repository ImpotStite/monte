//! HelloTrade order entry over its trading websocket, on a worker thread.
//!
//! Startup cancels the orders the account already rests on the instrument
//! (see [`crate::resting_at_startup`]), reads the instrument's units from the
//! public `instruments` channel, sets the configured leverage, reads the
//! account's position, then authenticates and subscribes to execution
//! reports. After that the worker sends the strategy's requests as they come
//! and turns replies and execution reports into order events. Nothing paces requests here: one over the
//! venue's rate limit comes back as a `rate_limited` rejection.
//!
//! A replace is sent as a cancel and then a new order. HelloTrade's own
//! `replaceOrder` keeps the order's IDs, which the order manager's separate
//! parent and child orders cannot follow.
//!
//! A lost or silent connection is recovered: the worker reconnects, cancels
//! every order, and settles them from the venue's order history and account
//! (see [`recovery`]). Anything the order state cannot account for is fatal,
//! and so is a recovery that fails. On a fatal, the worker cancels every order
//! on the instrument, over a fresh session if the old one is gone, so nothing
//! is left resting while the strategy shuts down.

mod recovery;

use super::instrument::{Instrument, OrderUnits};
use super::orders::{CancelAction, HelloTradeOrders};
use super::signing::HelloTradeSigner;
use crate::evm::eip712::Eip712Domain;
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, next_json, read_frame, send_json, send_text,
    spawn_session_with, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId};
use monte_execution::{ExecutionError, FeeBps};
use recovery::Rest;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

const VENUE: &str = "HelloTrade";

/// Bounds each step of the session handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// How long startup may take in all before the venue gives up.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
/// The venue drops a connection idle for 30 s; ping well inside that.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
/// No frame at all for this long means the connection is dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(30);
/// How long a closing cancel-all waits for its acknowledgment.
const CANCEL_ALL_TIMEOUT: Duration = Duration::from_secs(5);

/// Everything the venue needs to trade one HelloTrade instrument.
#[derive(Clone)]
pub struct HelloTradeLiveConfig {
    pub instrument: InstrumentId,
    /// HelloTrade's symbol for the instrument, e.g. `BTC`.
    pub native_id: String,
    pub tick_size: f64,
    pub trading_url: String,
    pub market_data_url: String,
    pub api_url: String,
    pub vault_domain: Eip712Domain,
    pub private_key_hex: String,
    pub fees: FeeBps,
    /// Cross-margin leverage for the instrument, e.g. 5 for 5x. Startup sets
    /// it on the account, so every order is margined at it.
    pub leverage: u32,
}

/// Check the account, open the session, and start the venue. Sends no order.
pub fn connect_hellotrade_live_venue(
    config: HelloTradeLiveConfig,
) -> Result<(WorkerVenue, Instrument), ExecutionError> {
    let signer = HelloTradeSigner::new(&config.private_key_hex, &config.vault_domain)
        .map_err(ExecutionError::new)?;
    cancel_resting_at_startup(
        &mut RestingHelloTradeOrders {
            config: &config,
            signer: &signer,
        },
        "HelloTrade",
    )?;
    spawn_live_venue_with_instrument(config, signer, RecoveryLimits::default())
}

fn spawn_live_venue_with_instrument(
    config: HelloTradeLiveConfig,
    signer: HelloTradeSigner,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, Instrument), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "hellotrade-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            runtime
                .block_on(start(config, signer, limits, command_rx, output))
                .map(|(session, instrument)| (instrument, session.run()))
        },
    )
}

/// Start the worker and wait for its session to open.
#[cfg(test)]
pub(crate) fn spawn_live_venue(
    config: HelloTradeLiveConfig,
    signer: HelloTradeSigner,
) -> Result<WorkerVenue, ExecutionError> {
    spawn_live_venue_with(config, signer, RecoveryLimits::default())
}

#[cfg(test)]
pub(crate) fn spawn_live_venue_with(
    config: HelloTradeLiveConfig,
    signer: HelloTradeSigner,
    limits: RecoveryLimits,
) -> Result<WorkerVenue, ExecutionError> {
    spawn_live_venue_with_instrument(config, signer, limits).map(|(venue, _)| venue)
}

/// Everything before the session trades. See the module docs.
async fn start(
    config: HelloTradeLiveConfig,
    signer: HelloTradeSigner,
    limits: RecoveryLimits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(Session, Instrument), String> {
    let (rest, orders, socket, instrument) = async {
        let rest = Rest::new(&config.api_url, signer.account_hex().to_ascii_lowercase())?;
        let instrument = fetch_instrument(&config.market_data_url, &config.native_id).await?;
        let units = OrderUnits::new(&config.native_id, &instrument)?;
        units.check_tick_size(config.tick_size)?;
        if let Some(max) = instrument.max_leverage
            && f64::from(config.leverage) > max
        {
            return Err(format!(
                "leverage {}x is above HelloTrade's {max}x maximum for {}",
                config.leverage, config.native_id
            ));
        }
        let mut orders = HelloTradeOrders::new(
            config.instrument.clone(),
            units,
            signer,
            config.fees,
            now_timestamp_ns(),
        );
        rest.set_leverage(&mut orders, config.leverage, limits.poll)
            .await?;
        // Nothing rests yet, so nothing can move the position before the
        // session opens.
        orders.set_position(rest.position(&orders).await?);
        let socket = open_session(&config.trading_url, &mut orders, true).await?;
        Ok::<_, String>((rest, orders, socket, instrument))
    }
    .await?;
    Ok((
        Session {
            trading_url: config.trading_url,
            rest,
            limits,
            orders,
            socket,
            commands,
            output,
            outbox: VecDeque::new(),
            untimed: UntimedRequests::default(),
            last_frame: Instant::now(),
        },
        instrument,
    ))
}

struct Session {
    trading_url: String,
    rest: Rest,
    limits: RecoveryLimits,
    orders: HelloTradeOrders,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    /// Requests to send, oldest first, each with its placement's trader order
    /// ID (if it is a `placeOrder`) and the strategy's requests it carries.
    outbox: VecDeque<(String, Option<u64>, Vec<InternalOrderId>)>,
    /// Requests taken but not yet timed: timed when their message goes out,
    /// or as soon as nothing will be sent for them.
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
        match end {
            SessionEnd::Disconnected(_) => unreachable!("recovered above"),
            SessionEnd::Shutdown => {
                // Graceful shutdown sent a `cancelAll`; this catches any order
                // still open when its grace ran out.
                if self.orders.has_open_orders() {
                    if let Err(error) = self.cancel_all_on_socket().await {
                        eprintln!("HelloTrade shutdown cancelAll failed: {error}");
                    }
                }
                let _ = self.socket.close(None).await;
            }
            SessionEnd::Fatal { error, connected } => {
                eprintln!("HelloTrade venue stopping: {error}");
                self.output.stop(error);
                let cancelled = if connected {
                    self.cancel_all_on_socket().await
                } else {
                    Err("connection lost".to_owned())
                };
                if let Err(first) = cancelled {
                    if let Err(error) = self.cancel_all_on_new_session().await {
                        eprintln!(
                            "HelloTrade could not cancel resting orders ({first}; then {error}); \
                             check the account by hand"
                        );
                    }
                }
                self.untimed.drain(&self.output);
                // Requests already queued are dropped; the venue refuses more.
                crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output)
                    .await;
            }
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        loop {
            if let Err(end) = self.flush().await {
                return end;
            }
            let orders = &self.orders;
            self.untimed.settle(&self.output, |internal_order_id| {
                orders.cancel_waits(internal_order_id)
            });
            tokio::select! {
                biased;
                command = self.commands.recv() => match command {
                    Some(command) => {
                        if let Err(end) = self.on_command(command).await {
                            return end;
                        }
                    }
                    None => return SessionEnd::Shutdown,
                },
                frame = self.socket.next() => {
                    if let Err(end) = self.on_frame(frame).await {
                        return end;
                    }
                }
                _ = heartbeat.tick() => {
                    if self.last_frame.elapsed() > SILENCE_LIMIT {
                        return disconnected(format!(
                            "HelloTrade sent nothing for {}s",
                            SILENCE_LIMIT.as_secs()
                        ));
                    }
                    if let Err(error) = self.socket.send(Message::Ping(Vec::new().into())).await {
                        return disconnected(format!("HelloTrade ping failed: {error}"));
                    }
                }
            }
        }
    }

    async fn on_command(&mut self, command: WorkerCommand) -> Result<(), SessionEnd> {
        self.untimed.take(&command);
        match command {
            WorkerCommand::Replace(request) => {
                // Flush the signed cancel onto the socket before spending
                // ~25 us signing the replacement submit, so cancels hit the
                // exchange immediately.
                self.apply(WorkerCommand::Cancel(request.cancel));
                if let Err(end) = self.flush().await {
                    let now = now_timestamp_ns();
                    let submit = WorkerCommand::Submit(request.submit);
                    self.output.emit_all(submit.rejected(
                        now,
                        monte_execution::RejectReason::NotSent(
                            "HelloTrade connection lost".to_owned(),
                        ),
                    ));
                    let orders = &self.orders;
                    self.untimed.settle(&self.output, |internal_order_id| {
                        orders.cancel_waits(internal_order_id)
                    });
                    return Err(end);
                }
                self.apply(WorkerCommand::Submit(request.submit));
            }
            other => self.apply(other),
        }
        Ok(())
    }

    fn apply(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Submit(request) => match self.orders.submit(request, now) {
                Ok(placement) => self.outbox.push_back((
                    placement.message,
                    Some(placement.trader_order_id),
                    vec![request.internal_order_id.clone()],
                )),
                Err(reason) => self.output.emit_all(command.rejected(now, reason)),
            },
            WorkerCommand::Cancel(request) => match self.orders.cancel(request, now) {
                CancelAction::Send(message) => {
                    self.outbox
                        .push_back((message, None, vec![request.internal_order_id.clone()]))
                }
                CancelAction::Deferred => {}
                CancelAction::Refused(reason) => {
                    self.output.emit_all(command.rejected(now, reason));
                }
            },
            WorkerCommand::Replace(request) => {
                self.apply(WorkerCommand::Cancel(request.cancel.clone()));
                self.apply(WorkerCommand::Submit(request.submit.clone()));
            }
            WorkerCommand::CancelAll(requests) => {
                let (message, rejected) = self.orders.cancel_all_of(requests, now);
                if let Some(batch) = message {
                    self.outbox.push_back((batch.message, None, batch.covered));
                }
                self.output.emit_all(rejected);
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
        let reaction = self
            .orders
            .on_text(&text, now_timestamp_ns())
            .map_err(|error| SessionEnd::Fatal {
                error,
                connected: true,
            })?;
        self.output.emit_all(reaction.events);
        self.outbox.extend(
            reaction
                .send
                .into_iter()
                .map(|(internal_order_id, message)| (message, None, vec![internal_order_id])),
        );
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), SessionEnd> {
        while let Some((message, _, requests)) = self.outbox.pop_front() {
            // Signing and serialization are done: the time is the write's alone.
            // The venue's reply is its answer, timed as each event is.
            let started = now_timestamp_ns();
            let sent = send_text(&mut self.socket, message).await;
            let done = sent.is_ok().then(now_timestamp_ns);
            self.untimed.sent(&self.output, &requests, started, done);
            if let Err(error) = sent {
                return Err(disconnected(format!("HelloTrade send failed: {error}")));
            }
        }
        Ok(())
    }

    async fn cancel_all_on_socket(&mut self) -> Result<(), String> {
        let message = self.orders.cancel_all(now_timestamp_ns())?;
        cancel_all(&mut self.socket, message).await
    }

    async fn cancel_all_on_new_session(&mut self) -> Result<(), String> {
        cancel_all_on_new_session(&self.trading_url, &mut self.orders).await
    }
}

/// Cancel every order for the instrument over a session opened for it alone.
async fn cancel_all_on_new_session(
    trading_url: &str,
    orders: &mut HelloTradeOrders,
) -> Result<(), String> {
    let mut socket = open_session(trading_url, orders, false).await?;
    let message = orders.cancel_all(now_timestamp_ns())?;
    let result = cancel_all(&mut socket, message).await;
    let _ = socket.close(None).await;
    result
}

async fn cancel_all(socket: &mut Socket, message: String) -> Result<(), String> {
    send_text(socket, message).await?;
    let reply = expect_reply(socket, "massCanceled", CANCEL_ALL_TIMEOUT).await?;
    eprintln!(
        "HelloTrade cancelled {} resting orders",
        reply["numberOfOrders"]
    );
    Ok(())
}

/// Connect, authenticate, and optionally subscribe to execution reports.
async fn open_session(
    url: &str,
    orders: &mut HelloTradeOrders,
    subscribe: bool,
) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    let authenticate = orders.authenticate(now_timestamp_ns())?;
    send_json(&mut socket, &authenticate).await?;
    expect_reply(&mut socket, "authenticateSuccess", HANDSHAKE_TIMEOUT).await?;
    if subscribe {
        send_json(&mut socket, &json!({"type": "subscribeTrading"})).await?;
        expect_reply(&mut socket, "subscribeTradingSuccess", HANDSHAKE_TIMEOUT).await?;
    }
    Ok(socket)
}

/// The instrument's metadata from the public `instruments` channel.
pub(super) async fn fetch_instrument(url: &str, native_id: &str) -> Result<Instrument, String> {
    let mut socket = connect(url).await?;
    send_json(
        &mut socket,
        &json!({"type": "subscribe", "channel": "instruments"}),
    )
    .await?;
    let found = within(HANDSHAKE_TIMEOUT, "the instrument list", async {
        loop {
            let message = next_json(&mut socket, VENUE).await?;
            if message["type"] == "error" {
                return Err(format!(
                    "HelloTrade instruments subscription failed: {message}"
                ));
            }
            if message["type"] != "marketData" || message["channel"] != "instruments" {
                continue;
            }
            let data = &message["data"];
            if data["lastMessage"] == "Y" {
                return Err(format!("HelloTrade does not list instrument {native_id}"));
            }
            if data["symbol"] == native_id {
                return Instrument::parse(data)
                    .map_err(|error| format!("HelloTrade {native_id} metadata: {error}"));
            }
        }
    })
    .await;
    let _ = socket.close(None).await;
    found
}

/// One order the account rests, as `open_orders` lists it; only printed.
#[derive(Debug)]
#[allow(dead_code)]
pub(super) struct RestingHelloTradeOrder(Value);

/// The account's orders at startup: listed by the REST `open_orders`, and
/// cancelled with one signed `cancelAll` for the instrument over a session of
/// their own, before the worker opens its own. An order on another instrument
/// is reported so startup still refuses after cancelling this instrument.
pub(super) struct RestingHelloTradeOrders<'a> {
    pub(super) config: &'a HelloTradeLiveConfig,
    pub(super) signer: &'a HelloTradeSigner,
}

impl RestingAtStartup for RestingHelloTradeOrders<'_> {
    type Order = RestingHelloTradeOrder;

    fn resting_orders(&mut self) -> Result<RestingOrders<RestingHelloTradeOrder>, ExecutionError> {
        let account = self.signer.account_hex().to_ascii_lowercase();
        let url = format!(
            "{}/open_orders?wallet={account}",
            self.config.api_url.trim_end_matches('/')
        );
        let response: Value = reqwest::blocking::Client::builder()
            .timeout(HANDSHAKE_TIMEOUT)
            .build()
            .and_then(|client| client.get(&url).send())
            .and_then(reqwest::blocking::Response::error_for_status)
            .and_then(reqwest::blocking::Response::json)
            .map_err(|error| ExecutionError::new(format!("HelloTrade open orders: {error}")))?;
        let orders = response["orders"].as_array().ok_or_else(|| {
            ExecutionError::new(format!(
                "HelloTrade open orders: unexpected reply {response}"
            ))
        })?;
        let native_id = self.config.native_id.as_str();
        let mut own = Vec::new();
        let mut other_market = None;
        for order in orders {
            if order["instrument"] != native_id {
                if other_market.is_none() {
                    other_market = Some(ExecutionError::new(format!(
                        "account {account} rests a HelloTrade {} order, not this strategy's \
                         {native_id}; one wallet trades one strategy",
                        order["instrument"]
                    )));
                }
                continue;
            }
            own.push(RestingHelloTradeOrder(order.clone()));
        }
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, _orders: &[RestingHelloTradeOrder]) -> Result<(), ExecutionError> {
        let config = self.config;
        let signer = self.signer.clone();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| {
                ExecutionError::new(format!("cannot start the async runtime: {error}"))
            })?;
        runtime
            .block_on(async {
                let instrument =
                    fetch_instrument(&config.market_data_url, &config.native_id).await?;
                let mut orders = HelloTradeOrders::new(
                    config.instrument.clone(),
                    OrderUnits::new(&config.native_id, &instrument)?,
                    signer,
                    config.fees,
                    now_timestamp_ns(),
                );
                cancel_all_on_new_session(&config.trading_url, &mut orders).await
            })
            .map_err(ExecutionError::new)
    }
}

/// Read until a reply of type `expected`. An `error` reply fails the step;
/// anything else, such as the resting-order snapshot, is skipped.
pub(super) async fn expect_reply(
    socket: &mut Socket,
    expected: &str,
    limit: Duration,
) -> Result<Value, String> {
    within(limit, expected, async {
        loop {
            let message = next_json(socket, VENUE).await?;
            match message["type"].as_str() {
                Some(kind) if kind == expected => return Ok(message),
                Some("error") => return Err(describe_error(&message)),
                _ => {}
            }
        }
    })
    .await
}

fn describe_error(message: &Value) -> String {
    let code = message["code"].as_i64().unwrap_or_default();
    let text = message["message"].as_str().unwrap_or_default();
    match code {
        4015 => format!("error 4015: this wallet has no app access; apply an invite code ({text})"),
        _ => format!("error {code}: {text}"),
    }
}
