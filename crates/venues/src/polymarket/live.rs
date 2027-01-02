//! Live Polymarket CLOB order entry running on a dedicated `polymarket-oe`
//! worker thread (`WorkerVenue`).
//!
//! - **Startup:** validates the configured instrument and tick size against
//!   Polymarket's `/book` and `/markets/{condition_id}`, cancels any resting
//!   orders in this market through `resting_at_startup` (refusing to start if
//!   orders rest in another market), seeds existing trade IDs so historical
//!   fills are never misread on reconnect, reads the starting conditional share
//!   balance, and connects to the authenticated User WebSocket.
//! - **Orders:** submits EIP-712 signed V2/V3 orders over `POST /order`,
//!   cancels via `DELETE /order`, and handles `CancelAll` via
//!   `DELETE /cancel-market-orders` scoped to `(condition_id, token_id)`.
//! - **Timestamps:** times every request via `UntimedRequests` +
//!   `WorkerOutput::time` (`send_start_ts` after signing; `send_done_ts` stays
//!   empty, since the HTTP client returns only with the reply; default timing
//!   for local refusals/drops).
//! - **Recovery:** on User WS disconnect or 30 s silence, reconnects with
//!   backoff, reconciles every open order (`GET /data/order/{id}`) and recent
//!   fills (`GET /data/trades`), verifies the share balance matches
//!   `starting_balance + session_net_fill_qty`, and fails fatally on any
//!   unexplained fill or balance mismatch. On fatal or shutdown with open
//!   orders, cancels all orders on the market.

use super::orders::{PolymarketOrderTracker, WsOrderMessage, WsTradeMessage};
use super::rest::{
    CancelOrdersResponse, PolymarketMarketInfo, PolymarketRestClient, classify_cancel_reject,
    classify_submit_reject, is_definitive_submit_reject, is_unmatched_fak,
};
use super::signing::{
    AMOY_CHAIN_ID, POLYGON_CHAIN_ID, PolymarketApiCredentials, PolymarketSignatureType,
    PolymarketSigner, PostOrderBody, UnsignedOrderV2, parse_builder_code,
};
use super::units::quantize_limit_order;
use super::{DEFAULT_REST_URL, DEFAULT_USER_WS_URL};
use crate::events::Attempt;
use crate::live_session::{
    self, RecoveryLimits, SessionEnd, Socket, connect, drain_commands_after_fatal,
    drain_commands_during_recovery, retry_until_or_shutdown, send_json, send_text,
    spawn_session_with,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::wallet_balances::WalletBalance;
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, VenueEvent, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns,
};
use futures_util::StreamExt;
use monte_core::{InstrumentId, OrderType, TimeInForce};
use monte_execution::{ExecutionError, OrderEvent, RejectReason, SubmitOrderRequest};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::{Instant, interval};
use tokio_tungstenite::tungstenite::Message;

const VENUE_NAME: &str = "Polymarket";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const WS_PING_INTERVAL: Duration = Duration::from_secs(10);
const WS_SILENCE_TIMEOUT: Duration = Duration::from_secs(30);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const HEARTBEAT_EXPIRY: Duration = Duration::from_secs(10);
const FAILED_SETTLEMENT_GRACE: Duration = Duration::from_secs(90);
const BALANCE_TOLERANCE: f64 = 1e-4;

/// Polymarket network selection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PolymarketNetwork {
    #[default]
    Mainnet,
    Amoy,
}

impl PolymarketNetwork {
    pub fn chain_id(self) -> u64 {
        match self {
            Self::Mainnet => POLYGON_CHAIN_ID,
            Self::Amoy => AMOY_CHAIN_ID,
        }
    }

    pub fn default_rest_url(self) -> &'static str {
        DEFAULT_REST_URL
    }

    pub fn default_user_ws_url(self) -> &'static str {
        DEFAULT_USER_WS_URL
    }
}

/// Configuration for connecting a live Polymarket order-entry worker.
#[derive(Clone, Debug)]
pub struct PolymarketLiveConfig {
    pub instrument: InstrumentId,
    pub token_id: String,
    pub tick_size: f64,
    pub network: PolymarketNetwork,
    pub signature_type: PolymarketSignatureType,
    pub funder_address: Option<String>,
    pub private_key_hex: String,
    pub credentials: PolymarketApiCredentials,
    /// When `true`, signs against ExchangeV3 (domain version `"3"`); defaults to
    /// `false` (CTF Exchange V2 / NegRisk V2, domain version `"2"`).
    pub use_exchange_v3: bool,
    /// When `true`, sends `POST /v1/heartbeats` every 5 s to keep Polymarket's
    /// server-side dead-man's switch alive.
    pub enable_heartbeats: bool,
    /// Optional `0x`-prefixed 32-byte (`bytes32`) Polymarket builder attribution
    /// code included in signed V2/V3 orders (`Order.builder`). Defaults to
    /// `None` (`0x00..00`, unattributed).
    pub builder_code: Option<String>,
    pub rest_url_override: Option<String>,
    pub ws_url_override: Option<String>,
}

/// Parameters for reading Polymarket wallet balances (outcome shares + USDC/pUSD).
#[derive(Clone, Debug)]
pub struct PolymarketBalanceParams {
    pub rest_url: String,
    pub token_id: String,
    pub outcome_label: String,
    pub signer_address: [u8; 20],
    pub signature_type: PolymarketSignatureType,
    pub credentials: PolymarketApiCredentials,
}

/// Synchronous wallet balance read for `wallet_balances.rs` and `venue_position.rs`.
/// Returns the conditional outcome share balance first (base) and collateral
/// USDC/pUSD second (quote), matching every other spot venue reader.
pub fn read_polymarket_wallet_balances(
    params: &PolymarketBalanceParams,
) -> Result<Vec<WalletBalance>, String> {
    let client = PolymarketRestClient::new(
        &params.rest_url,
        params.signer_address,
        params.credentials.clone(),
    )?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build Polymarket balance runtime: {e}"))?;
    rt.block_on(async {
        let shares = client
            .get_balance("CONDITIONAL", Some(&params.token_id), params.signature_type)
            .await
            .map_err(|e| format!("Polymarket CONDITIONAL balance: {e}"))?;
        let collateral = client
            .get_balance("COLLATERAL", None, params.signature_type)
            .await
            .map_err(|e| format!("Polymarket COLLATERAL balance: {e}"))?;
        Ok(vec![
            WalletBalance {
                asset: params.outcome_label.clone(),
                kind: "deposited".to_owned(),
                amount: format!("{shares:.6}"),
            },
            WalletBalance {
                asset: "USDC".to_owned(),
                kind: "deposited".to_owned(),
                amount: format!("{collateral:.6}"),
            },
        ])
    })
}

/// Connect to Polymarket CLOB, run startup validation and resting-order cleanup,
/// and spawn the `polymarket-oe` worker thread.
pub fn connect_polymarket_live_venue(
    config: PolymarketLiveConfig,
) -> Result<(WorkerVenue, PolymarketMarketInfo), ExecutionError> {
    connect_polymarket_live_venue_with_limits(config, RecoveryLimits::default())
}

pub(crate) fn connect_polymarket_live_venue_with_limits(
    config: PolymarketLiveConfig,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, PolymarketMarketInfo), ExecutionError> {
    let (tx, rx) = mpsc::channel::<WorkerCommand>(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE_NAME,
        "polymarket-oe",
        tx,
        STARTUP_TIMEOUT,
        move |rt, output| {
            let rest_url = config
                .rest_url_override
                .clone()
                .unwrap_or_else(|| config.network.default_rest_url().to_owned());
            let ws_url = config
                .ws_url_override
                .clone()
                .unwrap_or_else(|| config.network.default_user_ws_url().to_owned());

            let builder = match config.builder_code.as_deref() {
                Some(raw) => parse_builder_code(raw)?,
                None => [0u8; 32],
            };

            let signer = PolymarketSigner::new(
                &config.private_key_hex,
                config.funder_address.as_deref(),
                config.signature_type,
                config.network.chain_id(),
            )?;
            let rest = PolymarketRestClient::new(
                &rest_url,
                signer.signer_address(),
                config.credentials.clone(),
            )?;

            let info = rt.block_on(rest.fetch_market_info(
                &config.token_id,
                config.instrument.as_str(),
                config.tick_size,
            ))?;

            // Cancel any resting orders in our market and refuse to start if
            // orders rest in another market.
            let mut startup_cleaner = PolymarketStartupCleaner {
                rt,
                rest: &rest,
                token_id: &config.token_id,
                condition_id: &info.definition.condition_id,
            };
            cancel_resting_at_startup(&mut startup_cleaner, VENUE_NAME)
                .map_err(|e| e.to_string())?;

            // A fee endpoint outage must not prevent cleanup of stale orders.
            let taker_fee = rt.block_on(rest.fetch_taker_fee(&info.definition.condition_id))?;

            // Capture session start timestamp (with 60s clock-skew buffer) for bounded
            // trade reconciliation on reconnect.
            let session_start_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| (d.as_secs() as i64).saturating_sub(60))
                .unwrap_or(0);

            // Read starting conditional share balance and seed existing trade IDs.
            let (starting_balance, existing_trades) = rt.block_on(async {
                let bal = rest
                    .get_balance(
                        "CONDITIONAL",
                        Some(&config.token_id),
                        signer.signature_type(),
                    )
                    .await
                    .map_err(|e| format!("failed to read starting share balance: {e}"))?;
                let trades = rest
                    .get_trades(
                        Some(&info.definition.condition_id),
                        None,
                        Some(session_start_secs),
                    )
                    .await
                    .map_err(|e| format!("failed to read existing trades: {e}"))?;
                Ok::<_, String>((bal, trades))
            })?;

            // Connect and subscribe to the User WebSocket before returning ready.
            let socket = rt.block_on(connect_and_subscribe_user_ws(
                &ws_url,
                &config.credentials,
                &info.definition.condition_id,
            ))?;

            let mut tracker = PolymarketOrderTracker::new(
                config.token_id.clone(),
                info.definition.condition_id.clone(),
            )
            .with_owner(config.credentials.api_key.clone())
            .with_taker_fee(taker_fee);
            tracker.seed_existing_trades(&existing_trades);

            let mut worker = PolymarketWorker {
                instrument: config.instrument,
                ws_url,
                rest,
                signer,
                credentials: config.credentials,
                info: info.clone(),
                use_exchange_v3: config.use_exchange_v3,
                enable_heartbeats: config.enable_heartbeats,
                builder,
                starting_balance,
                session_start_secs,
                tracker,
                untimed: UntimedRequests::default(),
                next_salt: initial_salt(),
                heartbeat_id: None,
                heartbeat_started: Instant::now(),
                pending_ambiguous_submit: None,
                limits,
            };

            rt.block_on(worker.refresh_heartbeat())?;
            Ok((info, worker.run(socket, rx, output)))
        },
    )
}

fn initial_salt() -> u64 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(1);
    // Keep within JS safe integer range (< 2^53) as Polymarket's server parses JSON numbers.
    (now_ms & 0x0000_FFFF_FFFF_FFFF).max(1)
}

struct PolymarketStartupCleaner<'a> {
    rt: &'a tokio::runtime::Runtime,
    rest: &'a PolymarketRestClient,
    token_id: &'a str,
    condition_id: &'a str,
}

impl RestingAtStartup for PolymarketStartupCleaner<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let all = self
            .rt
            .block_on(self.rest.get_open_orders(None, None))
            .map_err(|e| ExecutionError::new(format!("Polymarket GET /data/orders: {e}")))?;
        let mut own = Vec::new();
        let mut foreign = Vec::new();
        for order in all {
            if order.asset_id == self.token_id {
                own.push(order.id);
            } else {
                foreign.push(format!("{} (asset {})", order.id, order.asset_id));
            }
        }
        let other_market = if foreign.is_empty() {
            None
        } else {
            Some(ExecutionError::new(format!(
                "Polymarket account has {} resting order(s) in another market: {}",
                foreign.len(),
                foreign.join(", ")
            )))
        };
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError> {
        if orders.is_empty() {
            return Ok(());
        }
        self.rt
            .block_on(
                self.rest
                    .cancel_market_orders(self.condition_id, self.token_id),
            )
            .map_err(|e| ExecutionError::new(format!("Polymarket startup cancel failed: {e}")))?;
        Ok(())
    }
}

async fn connect_and_subscribe_user_ws(
    ws_url: &str,
    creds: &PolymarketApiCredentials,
    condition_id: &str,
) -> Result<Socket, String> {
    let mut socket = connect(ws_url).await?;
    let sub = json!({
        "auth": {
            "apiKey": creds.api_key,
            "secret": creds.secret(),
            "passphrase": creds.passphrase(),
        },
        "type": "user",
        "markets": [condition_id],
    });
    send_json(&mut socket, &sub).await?;
    Ok(socket)
}

struct PolymarketWorker {
    instrument: InstrumentId,
    ws_url: String,
    rest: PolymarketRestClient,
    signer: PolymarketSigner,
    credentials: PolymarketApiCredentials,
    info: PolymarketMarketInfo,
    use_exchange_v3: bool,
    enable_heartbeats: bool,
    builder: [u8; 32],
    starting_balance: f64,
    session_start_secs: i64,
    tracker: PolymarketOrderTracker,
    untimed: UntimedRequests,
    next_salt: u64,
    heartbeat_id: Option<String>,
    heartbeat_started: Instant,
    pending_ambiguous_submit: Option<(monte_core::InternalOrderId, String)>,
    limits: RecoveryLimits,
}

impl PolymarketWorker {
    async fn run(
        mut self,
        mut socket: Socket,
        mut commands: mpsc::Receiver<WorkerCommand>,
        mut output: WorkerOutput,
    ) {
        loop {
            match self.run_session(&mut socket, &mut commands, &output).await {
                SessionEnd::Shutdown => {
                    self.cancel_all_on_exit(false).await;
                    self.untimed.drain(&output);
                    return;
                }
                SessionEnd::Fatal { error, .. } => {
                    self.cancel_all_on_exit(true).await;
                    self.untimed.drain(&output);
                    output.stop(error);
                    drain_commands_after_fatal(&mut commands, &output).await;
                    return;
                }
                SessionEnd::Disconnected(reason) => {
                    crate::events::connection_dropped(VENUE_NAME, &reason);
                    self.untimed.drain(&output);
                    match self.recover(&mut commands, &mut output).await {
                        Ok(Some(new_socket)) => {
                            socket = new_socket;
                            crate::events::connection_restored(VENUE_NAME);
                        }
                        Ok(None) => {
                            self.cancel_all_on_exit(false).await;
                            return;
                        }
                        Err(error) => {
                            self.cancel_all_on_exit(true).await;
                            output.stop(error);
                            drain_commands_after_fatal(&mut commands, &output).await;
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn refresh_heartbeat(&mut self) -> Result<(), String> {
        if self.enable_heartbeats {
            // Request start is a conservative lower bound on acceptance time.
            let started = Instant::now();
            let response = tokio::time::timeout(
                HEARTBEAT_INTERVAL,
                self.rest.post_heartbeat(self.heartbeat_id.as_deref()),
            )
            .await
            .map_err(|_| "Polymarket heartbeat timed out".to_owned())?
            .map_err(|err| format!("Polymarket heartbeat failed: {err}"))?;
            self.heartbeat_id = Some(response.heartbeat_id);
            self.heartbeat_started = started;
        }
        Ok(())
    }

    async fn run_session(
        &mut self,
        socket: &mut Socket,
        commands: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
    ) -> SessionEnd {
        let mut ping_tick = interval(WS_PING_INTERVAL);
        ping_tick.tick().await;
        let mut last_rx = Instant::now();

        loop {
            // A REST command can block this loop longer than the registration
            // lasts. A later successful heartbeat cannot undo a queued cancel-all.
            let refresh_at = self.heartbeat_started + HEARTBEAT_INTERVAL;
            let expires_at = self.heartbeat_started + HEARTBEAT_EXPIRY;
            if self.enable_heartbeats && Instant::now() >= refresh_at {
                if Instant::now() >= expires_at {
                    return live_session::disconnected("heartbeat may have expired".to_owned());
                }
                match tokio::time::timeout_at(expires_at, self.refresh_heartbeat()).await {
                    Ok(Ok(())) if Instant::now() < expires_at => continue,
                    Ok(Err(err)) => return live_session::disconnected(err),
                    _ => {
                        return live_session::disconnected(
                            "heartbeat renewal crossed expiry".to_owned(),
                        );
                    }
                }
            }
            tokio::select! {
                cmd = commands.recv() => {
                    let Some(command) = cmd else {
                        return SessionEnd::Shutdown;
                    };
                    // The worker may have been suspended while waiting in select.
                    if self.enable_heartbeats && Instant::now() >= expires_at {
                        live_session::reject_command_during_recovery(command, output, VENUE_NAME);
                        return live_session::disconnected("heartbeat may have expired".to_owned());
                    }
                    match self.handle_command(command, output).await {
                        Ok(None) => {}
                        Ok(Some(end)) => return end,
                        Err(err) => return live_session::fatal(err),
                    }
                }
                frame = socket.next() => {
                    match frame {
                        Some(Ok(Message::Text(text))) => {
                            last_rx = Instant::now();
                            let trimmed = text.trim();
                            if trimmed.eq_ignore_ascii_case("PONG") || trimmed.is_empty() {
                                continue;
                            }
                            if let Err(err) = self.handle_ws_text(trimmed, output) {
                                return live_session::fatal(err);
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            last_rx = Instant::now();
                            let _ = futures_util::SinkExt::send(socket, Message::Pong(payload)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {
                            last_rx = Instant::now();
                        }
                        Some(Ok(Message::Close(frame))) => {
                            return live_session::disconnected(format!("closed: {frame:?}"));
                        }
                        Some(Ok(_)) => {
                            last_rx = Instant::now();
                        }
                        Some(Err(err)) => {
                            return live_session::disconnected(format!("read error: {err}"));
                        }
                        None => {
                            return live_session::disconnected("EOF".to_owned());
                        }
                    }
                }
                _ = ping_tick.tick() => {
                    if last_rx.elapsed() > WS_SILENCE_TIMEOUT {
                        return live_session::disconnected(format!(
                            "no User WS frame for {}s",
                            WS_SILENCE_TIMEOUT.as_secs()
                        ));
                    }
                    let stale_failed = self
                        .tracker
                        .expired_failed_trades(std::time::Instant::now(), FAILED_SETTLEMENT_GRACE);
                    if !stale_failed.is_empty() {
                        return live_session::disconnected(format!(
                            "Polymarket trade(s) {} remained FAILED past {}s settlement grace; reconciling balance",
                            stale_failed.join(", "),
                            FAILED_SETTLEMENT_GRACE.as_secs()
                        ));
                    }
                    if let Err(err) = send_text(socket, "PING").await {
                        return live_session::disconnected(format!("PING failed: {err}"));
                    }
                }
                _ = tokio::time::sleep_until(refresh_at), if self.enable_heartbeats => {}
            }
        }
    }

    async fn handle_command(
        &mut self,
        command: WorkerCommand,
        output: &WorkerOutput,
    ) -> Result<Option<SessionEnd>, ExecutionError> {
        self.untimed.take(&command);
        match command {
            WorkerCommand::Submit(request) => self.handle_submit(request, output).await,
            WorkerCommand::Cancel(request) => {
                self.handle_cancel(request, output).await?;
                Ok(None)
            }
            WorkerCommand::CancelAll(requests) => {
                self.handle_cancel_all(requests, output).await?;
                Ok(None)
            }
            WorkerCommand::Replace(request) => {
                let now = now_timestamp_ns();
                let reason = RejectReason::InvalidOrder(
                    "Polymarket does not support native order modify".to_owned(),
                );
                let id = request.submit.internal_order_id.clone();
                output.emit_all(
                    request
                        .replacement()
                        .rejected(now, reason, None)
                        .into_iter()
                        .map(VenueEvent::local),
                );
                self.untimed.not_sent(output, &id);
                Ok(None)
            }
        }
    }

    async fn handle_submit(
        &mut self,
        request: SubmitOrderRequest,
        output: &WorkerOutput,
    ) -> Result<Option<SessionEnd>, ExecutionError> {
        let internal_id = request.internal_order_id.clone();
        if request.instrument != self.instrument {
            output.emit(VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: internal_id.clone(),
                reason: RejectReason::InvalidOrder(format!(
                    "order instrument {} does not match {}",
                    request.instrument, self.instrument
                )),
                transaction_hash: None,
            }));
            self.untimed.not_sent(output, &internal_id);
            return Ok(None);
        }

        let (order_type_str, post_only) =
            match (request.order_type, request.time_in_force, request.post_only) {
                (OrderType::Limit, TimeInForce::Gtc, true) => ("GTC", Some(true)),
                (OrderType::Limit, TimeInForce::Gtc, false) => ("GTC", None),
                (OrderType::Ioc, _, false) | (OrderType::Limit, TimeInForce::Ioc, false) => {
                    ("FAK", None)
                }
                (OrderType::Ioc, _, true) | (OrderType::Limit, TimeInForce::Ioc, true) => {
                    output.emit(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now_timestamp_ns(),
                        internal_order_id: internal_id.clone(),
                        reason: RejectReason::InvalidOrder(
                            "postOnly is only supported on GTC/GTD orders on Polymarket".to_owned(),
                        ),
                        transaction_hash: None,
                    }));
                    self.untimed.not_sent(output, &internal_id);
                    return Ok(None);
                }
            };

        let mut quantized = quantize_limit_order(
            request.side,
            request.price,
            request.quantity,
            self.info.rounding,
            self.info.min_order_size,
        );
        if order_type_str == "FAK" {
            quantized = quantized.and_then(|amounts| amounts.for_ioc(self.info.rounding));
        }
        let quantized = match quantized {
            Ok(q) => q,
            Err(reason) => {
                output.emit(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: internal_id.clone(),
                    reason,
                    transaction_hash: None,
                }));
                self.untimed.not_sent(output, &internal_id);
                return Ok(None);
            }
        };

        let salt = self.next_salt;
        self.next_salt = self.next_salt.wrapping_add(1).max(1);
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let unsigned = UnsignedOrderV2 {
            salt,
            maker: self.signer.funder_address(),
            signer: self.signer.order_signer_address(),
            token_id: self.info.definition.token_id.clone(),
            maker_amount: quantized.maker_amount,
            taker_amount: quantized.taker_amount,
            side: quantized.side,
            signature_type: self.signer.signature_type(),
            timestamp_ms,
            metadata: [0u8; 32],
            builder: self.builder,
            expiration: 0,
        };
        let signed = match self.signer.sign_order_v2(
            &unsigned,
            self.info.definition.neg_risk,
            self.use_exchange_v3,
        ) {
            Ok(s) => s,
            Err(err) => {
                output.emit(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_timestamp_ns(),
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::InvalidOrder(err),
                    transaction_hash: None,
                }));
                self.untimed.not_sent(output, &internal_id);
                return Ok(None);
            }
        };
        let body = PostOrderBody {
            order: signed,
            order_type: order_type_str,
            owner: self.credentials.api_key.clone(),
            post_only,
            defer_exec: None,
        };

        let send_start = now_timestamp_ns();
        let result = self.rest.post_order(&body).await;
        let reply_ts = now_timestamp_ns();
        self.untimed.sent(output, [&internal_id], send_start, None);

        match result {
            Ok(resp) => {
                let events = self.tracker.on_post_order_response(&request, resp)?;
                output.emit_all(events);
                Ok(None)
            }
            Err(err) => {
                // Definitive 4xx errors (including 425 Too Early) and 503 post_only_mode
                // guarantee the order was not accepted.
                if let Some(status) = err.status
                    && is_definitive_submit_reject(status, &err.message)
                {
                    if is_unmatched_fak(&err.message) {
                        output.emit(VenueEvent::local(OrderEvent::Expired {
                            timestamp: reply_ts,
                            internal_order_id: internal_id,
                            transaction_hash: None,
                        }));
                        return Ok(None);
                    }
                    let reason = classify_submit_reject(Some(status), &err.message);
                    output.emit(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: reply_ts,
                        internal_order_id: internal_id,
                        reason,
                        transaction_hash: None,
                    }));
                    return Ok(None);
                }
                // Transport failures, 5xx, or 2xx decode failures are ambiguous:
                // the order may have landed on the CLOB. Enter recovery to cancel
                // resting orders and reconcile trades + balance before resuming.
                let detail = err.to_string();
                self.pending_ambiguous_submit = Some((internal_id, detail.clone()));
                Ok(Some(live_session::disconnected(format!(
                    "ambiguous POST /order result: {detail}"
                ))))
            }
        }
    }

    async fn handle_cancel(
        &mut self,
        request: monte_execution::CancelOrderRequest,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let internal_id = request.internal_order_id.clone();
        let Some(venue_id) = self
            .tracker
            .mark_cancel_requested(&internal_id)
            .or_else(|| {
                request
                    .venue_order_id
                    .as_ref()
                    .map(|v| v.as_str().to_owned())
            })
        else {
            output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: internal_id.clone(),
                reason: RejectReason::OrderNotLive("missing Polymarket venue order ID".to_owned()),
                transaction_hash: None,
            }));
            self.untimed.not_sent(output, &internal_id);
            return Ok(());
        };

        let send_start = now_timestamp_ns();
        let result = self.rest.cancel_order(&venue_id).await;
        let reply_ts = now_timestamp_ns();
        self.untimed.sent(output, [&internal_id], send_start, None);

        match result {
            Ok(resp) => {
                let events = self
                    .tracker
                    .on_cancel_order_response(&internal_id, &venue_id, resp);
                output.emit_all(events);
            }
            Err(err) => {
                self.tracker.clear_cancel_requested(&internal_id);
                let reason = match err.status {
                    Some(status) => classify_cancel_reject(Some(status), &err.message),
                    None => RejectReason::NotSent(err.message),
                };
                output.emit(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: reply_ts,
                    internal_order_id: internal_id,
                    reason,
                    transaction_hash: None,
                }));
            }
        }
        Ok(())
    }

    async fn handle_cancel_all(
        &mut self,
        requests: Vec<monte_execution::CancelOrderRequest>,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let ids: Vec<_> = requests
            .iter()
            .map(|r| r.internal_order_id.clone())
            .collect();
        self.tracker.mark_cancel_all_requested(&ids);

        let send_start = now_timestamp_ns();
        let result = self
            .rest
            .cancel_market_orders(
                &self.info.definition.condition_id,
                &self.info.definition.token_id,
            )
            .await;
        let reply_ts = now_timestamp_ns();
        self.untimed.sent(output, ids.iter(), send_start, None);

        match result {
            Ok(resp) => {
                let events = self.tracker.on_cancel_all_response(&ids, resp);
                output.emit_all(events);
            }
            Err(err) => {
                let reason = match err.status {
                    Some(status) => classify_cancel_reject(Some(status), &err.message),
                    None => RejectReason::NotSent(err.message),
                };
                let events = self.tracker.on_cancel_all_error(&ids, reason, reply_ts);
                output.emit_all(events);
            }
        }
        Ok(())
    }

    fn handle_ws_text(&mut self, text: &str, output: &WorkerOutput) -> Result<(), ExecutionError> {
        let value: Value = serde_json::from_str(text).map_err(|err| {
            ExecutionError::new(format!("Polymarket User WS invalid JSON frame: {err}"))
        })?;
        if let Some(arr) = value.as_array() {
            for item in arr {
                self.handle_ws_value(item, output)?;
            }
        } else if value.is_object() {
            self.handle_ws_value(&value, output)?;
        }
        Ok(())
    }

    fn handle_ws_value(
        &mut self,
        value: &Value,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let Some(event_type) = value.get("event_type").and_then(Value::as_str) else {
            return Ok(());
        };
        match event_type {
            "order" => {
                let msg = serde_json::from_value::<WsOrderMessage>(value.clone()).map_err(|e| {
                    ExecutionError::new(format!(
                        "Polymarket User WS failed to decode order event: {e}"
                    ))
                })?;
                let events = self.tracker.on_ws_order(&msg)?;
                output.emit_all(events);
            }
            "trade" => {
                let msg = serde_json::from_value::<WsTradeMessage>(value.clone()).map_err(|e| {
                    ExecutionError::new(format!(
                        "Polymarket User WS failed to decode trade event: {e}"
                    ))
                })?;
                let events = self.tracker.on_ws_trade(&msg)?;
                output.emit_all(events);
            }
            _ => {}
        }
        Ok(())
    }

    // A failure can arrive on the user stream or first appear in REST.
    // Keep the extension through transient read errors and balance convergence.
    fn settlement_deadline(&self, deadline: Instant) -> Instant {
        match self.tracker.oldest_failed_trade() {
            Some(first) => deadline.max(Instant::from_std(first + FAILED_SETTLEMENT_GRACE)),
            None => deadline,
        }
    }

    /// Run one REST settlement pass. Return a reason to retry, or None when
    /// settled. Tracker errors are fatal and bypass the retry loop.
    async fn poll_settlement(
        &mut self,
        output: &WorkerOutput,
        cancel_sent: &mut bool,
        recovery: &mut crate::recovery::native::Recovery,
    ) -> Result<Option<String>, ExecutionError> {
        let market = &self.info.definition.condition_id;
        let token = &self.info.definition.token_id;
        if !*cancel_sent || self.tracker.has_open_orders() {
            match self.rest.cancel_market_orders(market, token).await {
                Ok(resp) if resp.not_canceled.is_empty() => *cancel_sent = true,
                Ok(resp) => {
                    return Ok(Some(format!(
                        "Polymarket reconnect cancel-market-orders left {} order(s) uncanceled",
                        resp.not_canceled.len()
                    )));
                }
                Err(err) => {
                    return Ok(Some(format!(
                        "Polymarket reconnect cancel-market-orders: {err}"
                    )));
                }
            }
        }

        // Query the whole condition to include Mint/Merge maker fills where
        // the taker traded the complementary outcome.
        let trades = match self
            .rest
            .get_trades(Some(market), None, Some(self.session_start_secs))
            .await
        {
            Ok(trades) => trades,
            Err(err) => return Ok(Some(format!("Polymarket reconnect trades read: {err}"))),
        };
        for trade in &trades {
            output.emit_all(self.tracker.reconcile_trade(trade)?);
        }

        for venue_id in self.tracker.open_venue_order_ids() {
            let record = match self.rest.get_order(&venue_id).await {
                Ok(record) => record,
                Err(err) => {
                    return Ok(Some(format!(
                        "Polymarket reconnect order read ({venue_id}): {err}"
                    )));
                }
            };
            output.emit_all(
                self.tracker
                    .reconcile_order_status(&venue_id, record.as_ref())?,
            );
        }

        // Opposing unsettled fills can net to zero on the balance check.
        if self.tracker.oldest_failed_trade().is_some() {
            let pending = self
                .tracker
                .expired_failed_trades(std::time::Instant::now(), Duration::ZERO);
            return Ok(Some(format!(
                "Polymarket settlement still unconfirmed for trades {pending:?}"
            )));
        }
        if self.tracker.has_open_orders() {
            return Ok(Some(format!(
                "Polymarket reconnect still has {} unsettled open order(s)",
                self.tracker.open_venue_order_ids().len()
            )));
        }

        // Even a successful cancel can race a placement on the old socket.
        {
            match self.rest.get_open_orders(Some(market), Some(token)).await {
                Ok(open) if open.is_empty() => {}
                Ok(open) => {
                    *cancel_sent = false;
                    return Ok(Some(format!(
                        "Polymarket reconnect still sees {} live venue order(s) after cancellation",
                        open.len()
                    )));
                }
                Err(err) => {
                    return Ok(Some(format!(
                        "Polymarket reconnect open-orders read: {err}"
                    )));
                }
            }
        }

        let actual_balance = match self
            .rest
            .get_balance("CONDITIONAL", Some(token), self.signer.signature_type())
            .await
        {
            Ok(balance) => balance,
            Err(err) => return Ok(Some(format!("Polymarket reconnect balance read: {err}"))),
        };
        let expected_balance = self.starting_balance + self.tracker.session_net_fill_qty();
        if !recovery.orders_ready(self.tracker.exposure()?)? {
            return Ok(Some("Polymarket recovery still owes order events".into()));
        }
        let book = crate::recovery::native::Book::swept(
            self.tracker.has_open_orders() || self.tracker.oldest_failed_trade().is_some(),
        );
        if recovery.balance(
            book,
            "shares",
            Ok(actual_balance),
            expected_balance,
            BALANCE_TOLERANCE,
            false,
        )? {
            return Ok(None);
        }
        Ok(Some(format!(
            "Polymarket balance mismatch after reconnect: expected {expected_balance:.6} shares, account holds {actual_balance:.6}"
        )))
    }

    async fn recover(
        &mut self,
        commands: &mut mpsc::Receiver<WorkerCommand>,
        output: &mut WorkerOutput,
    ) -> Result<Option<Socket>, ExecutionError> {
        // Cancel resting orders on this market and poll until all fills, order
        // states, and on-chain CONDITIONAL balances settle.
        let mut settle_deadline = self.settlement_deadline(Instant::now() + self.limits.settle);
        let mut cancel_sent = false;
        // The worker may extend settlement only for a failed trade. Its
        // ordinary deadline still bounds every other retry.
        let mut recovery = crate::recovery::native::Recovery::new(
            VENUE_NAME,
            settle_deadline + FAILED_SETTLEMENT_GRACE,
            true,
        )?;
        recovery.watch(output, self.tracker.exposure()?);

        loop {
            if drain_commands_during_recovery(commands, output, VENUE_NAME) {
                return Ok(None);
            }
            let Some(reason) = self
                .poll_settlement(output, &mut cancel_sent, &mut recovery)
                .await?
            else {
                break;
            };
            settle_deadline = self.settlement_deadline(settle_deadline);
            if Instant::now() >= settle_deadline {
                return Err(ExecutionError::new(reason));
            }
            if live_session::wait_poll_commands(self.limits.poll, commands, output, VENUE_NAME)
                .await
                .is_err()
            {
                return Ok(None);
            }
        }

        if let Some((pending_id, detail)) = self.pending_ambiguous_submit.take() {
            output.emit(VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_timestamp_ns(),
                internal_order_id: pending_id,
                reason: RejectReason::NotSent(detail),
                transaction_hash: None,
            }));
        }
        // REST filters by match time, so a balance match alone cannot
        // safely advance the window past an unconfirmed trade.
        if self.tracker.all_fills_confirmed()
            && let Ok(d) = SystemTime::now().duration_since(UNIX_EPOCH)
        {
            self.session_start_secs = (d.as_secs() as i64).saturating_sub(60);
        }

        // Open and subscribe a fresh User WS after REST settlement completes so
        // the new socket never idles out during slow on-chain settlement.
        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let ws_url = self.ws_url.clone();
        let creds = self.credentials.clone();
        let condition_id = self.info.definition.condition_id.clone();

        let socket = match retry_until_or_shutdown(
            reconnect_deadline,
            Attempt::Reconnect("Polymarket"),
            commands,
            output,
            VENUE_NAME,
            || connect_and_subscribe_user_ws(&ws_url, &creds, &condition_id),
        )
        .await
        {
            Some(Ok(s)) => s,
            None => return Ok(None),
            Some(Err(err)) => return Err(ExecutionError::new(err)),
        };

        // A User WS reconnect does not reset the API key's heartbeat.
        self.refresh_heartbeat()
            .await
            .map_err(ExecutionError::new)?;
        recovery.armed()?;
        if drain_commands_during_recovery(commands, output, VENUE_NAME) {
            return Ok(None);
        }

        recovery.drained()?;
        Ok(Some(socket))
    }

    async fn cancel_all_on_exit(&self, force: bool) {
        if !force && !self.tracker.has_open_orders() && self.pending_ambiguous_submit.is_none() {
            return;
        }
        let cancelled = self
            .rest
            .cancel_market_orders(
                &self.info.definition.condition_id,
                &self.info.definition.token_id,
            )
            .await;
        match cancelled {
            Ok(response) => log_refused_final_cancels(&response),
            Err(error) => crate::events::order_left_resting(VENUE_NAME, &error),
        }
    }
}

/// A cancel-all can succeed and still refuse some orders. One refused because
/// it has already filled or ended is not resting.
pub(super) fn log_refused_final_cancels(response: &CancelOrdersResponse) {
    for (id, reason) in &response.not_canceled {
        if !matches!(
            classify_cancel_reject(None, reason),
            RejectReason::OrderAlreadyFilled | RejectReason::OrderNotLive(_)
        ) {
            crate::events::order_left_resting(VENUE_NAME, format_args!("{id}: {reason}"));
        }
    }
}
