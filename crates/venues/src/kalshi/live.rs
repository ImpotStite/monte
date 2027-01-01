//! Live Kalshi order entry running on a dedicated `kalshi-oe` worker thread
//! (`WorkerVenue`), supporting both Event (`trade-api/v2`) and Perp/Margin
//! (`trade-api/v2/margin`) markets.
//!
//! - **Startup:** resolves the configured ticker against Kalshi REST, checks
//!   the instrument ID, active status, and tick grid, cancels resting orders
//!   on this ticker through `resting_at_startup` (refusing to start if orders
//!   rest on another market), seeds recent `trade_id`s, reads the starting
//!   position, and connects to the authenticated User WebSocket (`fill` +
//!   `user_orders`).
//! - **Orders:** submits via `POST /portfolio/events/orders` or
//!   `POST /margin/orders`, cancels via `DELETE .../orders/{order_id}`, and
//!   modifies natively via `POST .../orders/{order_id}/amend`.
//! - **Timestamps:** times every request via `UntimedRequests` +
//!   `WorkerOutput::time` (`send_start_ts` immediately before HTTP dispatch,
//!   after signing; `send_done_ts` stays empty, since the HTTP client returns
//!   only with the reply; default timing on local refusals or drops).
//! - **Recovery:** on User WS disconnect or 45 s silence, rejects submits
//!   while reconnecting, reconnects with backoff, reconciles missed fills and
//!   open orders via REST, verifies the position matches
//!   `starting_position + session_net_fills`, and fails fatally on any
//!   unexplained fill or position mismatch.

mod cleanup;

use super::orders::{KalshiOrderTracker, WsFillMsg, WsPrivateFrame, WsUserOrderMsg};
use super::rest::{
    KalshiAmendOrderParams, KalshiCreateOrderParams, KalshiMarketInfo, KalshiRestClient,
    KalshiRestOrder, SelfTradePrevention, classify_kalshi_error, now_unix_ms,
};
use super::signing::{
    HEADER_ACCESS_KEY, HEADER_ACCESS_SIGNATURE, HEADER_ACCESS_TIMESTAMP, KalshiCredentials,
    KalshiSigner,
};
use super::units::{QTY_SCALE, signed_lots_to_contracts};
use super::{KalshiCategory, KalshiEnvironment};
use crate::live_session::{
    RecoveryLimits, SessionEnd, Socket, drain_commands_after_fatal, drain_commands_during_recovery,
    retry_until_or_shutdown, send_text, spawn_session_with, wait_poll_commands,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::wallet_balances::WalletBalance;
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use cleanup::cancel_all_open_orders;
use futures_util::{FutureExt, StreamExt};
use monte_core::{InstrumentId, TimeInForce};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, interval};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

const VENUE_NAME: &str = "Kalshi";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const WS_SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(10);
const WS_PING_INTERVAL: Duration = Duration::from_secs(15);
const WS_SILENCE_TIMEOUT: Duration = Duration::from_secs(45);
const POSITION_TOLERANCE: f64 = 1e-4;
pub(super) const FILL_LOOKBACK_SECS: i64 = 300;
// Fills, positions and resting orders can all agree on the pre-disconnect
// state. Allow REST to catch up after the new subscription covers future fills.
const REST_SETTLE_DELAY: Duration = Duration::from_millis(500);
const RECONCILE_MAX_ATTEMPTS: usize = 5;
const RECONCILE_RETRY_DELAY: Duration = Duration::from_millis(150);

/// Configuration for connecting a live Kalshi order-entry worker.
#[derive(Clone, Debug)]
pub struct KalshiLiveConfig {
    pub instrument: InstrumentId,
    pub category: KalshiCategory,
    pub ticker: String,
    pub tick_size: f64,
    pub environment: KalshiEnvironment,
    pub credentials: KalshiCredentials,
    pub subaccount: Option<u32>,
    pub self_trade_prevention: SelfTradePrevention,
    pub cancel_order_on_pause: bool,
    pub rest_url_override: Option<String>,
    pub user_ws_url_override: Option<String>,
}

/// Startup metadata returned to the runtime builder.
#[derive(Clone, Debug)]
pub struct KalshiStartupInfo {
    pub market: KalshiMarketInfo,
    /// Raw account position in base units (signed: positive = long YES / long
    /// perp, negative = short YES / short perp). For event markets, the runtime
    /// subtracts `target_base_quantity`.
    pub raw_position: f64,
}

/// Parameters for reading Kalshi wallet balances.
#[derive(Clone, Debug)]
pub struct KalshiBalanceParams {
    pub rest_url: String,
    pub category: KalshiCategory,
    pub ticker: String,
    pub instrument_label: String,
    pub subaccount: Option<u32>,
    pub credentials: KalshiCredentials,
}

/// Read Kalshi USD cash balance (and current position in base units).
pub fn fetch_kalshi_balances(params: &KalshiBalanceParams) -> Result<Vec<WalletBalance>, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build Kalshi balance runtime: {e}"))?;
    rt.block_on(async {
        let signer = KalshiSigner::from_credentials(&params.credentials)?;
        let client = KalshiRestClient::new(&params.rest_url, Some(signer))?;
        let bal = client
            .get_balance(params.category, params.subaccount)
            .await
            .map_err(|e| format!("Kalshi get_balance failed: {}", e.summary()))?;
        let pos = client
            .get_position(params.category, &params.ticker, params.subaccount)
            .await
            .map_err(|e| format!("Kalshi get_position failed: {}", e.summary()))?;
        let contract_size = match params.category {
            KalshiCategory::Event => 1.0,
            KalshiCategory::Perp => {
                client
                    .fetch_market(params.category, &params.ticker)
                    .await
                    .map_err(|e| format!("Kalshi fetch_market failed: {e}"))?
                    .rules
                    .contract_size
            }
        };
        let base_pos = pos * contract_size;
        Ok(vec![
            WalletBalance {
                asset: params.instrument_label.clone(),
                amount: format!("{base_pos}"),
                kind: "position".to_owned(),
            },
            WalletBalance {
                asset: "USD".to_owned(),
                amount: format!("{:.4}", bal.available_dollars),
                kind: "available".to_owned(),
            },
        ])
    })
}

/// Connect to Kalshi, run startup checks and resting-order cleanup, and spawn
/// the `kalshi-oe` worker thread.
pub fn connect_kalshi_live_venue(
    config: KalshiLiveConfig,
) -> Result<(WorkerVenue, KalshiStartupInfo), String> {
    let (cmd_tx, commands) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE_NAME,
        "kalshi-oe",
        cmd_tx,
        STARTUP_TIMEOUT + Duration::from_secs(5),
        move |rt, mut output| {
            let rest_url = config
                .rest_url_override
                .clone()
                .unwrap_or_else(|| config.environment.default_rest_url().to_owned());
            let ws_url = config.user_ws_url_override.clone().unwrap_or_else(|| {
                config
                    .environment
                    .default_user_ws_url(config.category)
                    .to_owned()
            });
            let signer = KalshiSigner::from_credentials(&config.credentials)?;
            let rest = KalshiRestClient::new(&rest_url, Some(signer))?;

            let market = rt
                .block_on(async {
                    tokio::time::timeout(
                        STARTUP_TIMEOUT,
                        rest.fetch_market(config.category, &config.ticker),
                    )
                    .await
                })
                .map_err(|_| "Kalshi startup market lookup timed out".to_owned())??;

            if market.definition.instrument != config.instrument.as_str() {
                return Err(format!(
                    "Kalshi ticker {} resolves to {}, expected configured instrument {}",
                    config.ticker, market.definition.instrument, config.instrument
                ));
            }
            if !market.status.is_empty()
                && !matches!(
                    market.status.to_ascii_lowercase().as_str(),
                    "active" | "open" | "initialized"
                )
            {
                return Err(format!(
                    "Kalshi market {} has non-tradable status {:?}",
                    config.ticker, market.status
                ));
            }
            if !market.rules.matches_configured_tick(config.tick_size) {
                return Err(format!(
                    "configured tick_size {} does not match Kalshi market {} tick grid (min_tick={})",
                    config.tick_size, config.ticker, market.definition.tick_size
                ));
            }

            // Cancel resting orders on this ticker; refuse to start if any
            // order rests on another market.
            let mut startup_ctx = StartupCancelCtx {
                rt,
                rest: &rest,
                category: config.category,
                ticker: &config.ticker,
                subaccount: config.subaccount,
            };
            cancel_resting_at_startup(&mut startup_ctx, VENUE_NAME)
                .map_err(|e| format!("Kalshi startup resting-order check failed: {e}"))?;

            let min_fill_ts_secs =
                ((now_unix_ms() / 1_000) as i64).saturating_sub(FILL_LOOKBACK_SECS);
            let initial_fills = rt
                .block_on(async {
                    tokio::time::timeout(
                        STARTUP_TIMEOUT,
                        rest.list_fills(
                            config.category,
                            &config.ticker,
                            Some(min_fill_ts_secs),
                            config.subaccount,
                        ),
                    )
                    .await
                })
                .map_err(|_| "Kalshi startup fills lookup timed out".to_owned())?
                .map_err(|e| format!("Kalshi startup list_fills failed: {}", e.summary()))?;

            let raw_position = rt
                .block_on(async {
                    tokio::time::timeout(
                        STARTUP_TIMEOUT,
                        rest.get_position(config.category, &config.ticker, config.subaccount),
                    )
                    .await
                })
                .map_err(|_| "Kalshi startup position lookup timed out".to_owned())?
                .map_err(|e| format!("Kalshi startup get_position failed: {}", e.summary()))?;

            let mut socket = rt
                .block_on(async {
                    tokio::time::timeout(
                        STARTUP_TIMEOUT,
                        connect_and_subscribe_user_ws(
                            &ws_url,
                            rest.signer().unwrap(),
                            &config.ticker,
                        ),
                    )
                    .await
                })
                .map_err(|_| "Kalshi startup User WS connect timed out".to_owned())??;

            let starting_lots = (raw_position * QTY_SCALE as f64).round() as i128;
            let base_position = market.rules.wire_qty_to_base(raw_position);
            let session_tag = format!("{:x}", now_unix_ms() & 0xffff_ffff);
            let mut tracker =
                KalshiOrderTracker::new(market.rules.clone(), session_tag, starting_lots);
            tracker.seed_trade_ids(&initial_fills, now_timestamp_ns());

            let startup_info = KalshiStartupInfo {
                market,
                raw_position: base_position,
            };

            let state = SessionState {
                config,
                ws_url,
                rest,
                tracker,
                min_fill_ts_secs,
            };

            Ok((startup_info, async move {
                run_loop(state, &mut socket, commands, &mut output).await;
            }))
        },
    )
    .map_err(|e| e.to_string())
}

struct StartupCancelCtx<'a> {
    rt: &'a tokio::runtime::Runtime,
    rest: &'a KalshiRestClient,
    category: KalshiCategory,
    ticker: &'a str,
    subaccount: Option<u32>,
}

impl RestingAtStartup for StartupCancelCtx<'_> {
    type Order = KalshiRestOrder;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let orders = self
            .rt
            .block_on(self.rest.list_open_orders(
                self.category,
                None,
                self.subaccount,
            ))
            .map_err(|e| ExecutionError::new(e.summary()))?;
        let mut own = Vec::new();
        let mut other_markets = Vec::new();
        for o in orders {
            if o.ticker.eq_ignore_ascii_case(self.ticker) {
                own.push(o);
            } else {
                other_markets.push(o.ticker);
            }
        }
        let other_market = if other_markets.is_empty() {
            None
        } else {
            Some(ExecutionError::new(format!(
                "refusing to start Kalshi {}: resting orders found on other market(s): {}",
                self.ticker,
                other_markets.join(", ")
            )))
        };
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError> {
        for order in orders {
            let res = self.rt.block_on(self.rest.cancel_order(
                self.category,
                &order.order_id,
                &order.ticker,
                order.exchange_index,
                self.subaccount,
            ));
            if let Err(err) = res {
                if err.status != 404 {
                    return Err(ExecutionError::new(err.summary()));
                }
            }
        }
        Ok(())
    }
}

struct SessionState {
    config: KalshiLiveConfig,
    ws_url: String,
    rest: KalshiRestClient,
    tracker: KalshiOrderTracker,
    min_fill_ts_secs: i64,
}

async fn run_loop(
    mut state: SessionState,
    socket: &mut Socket,
    mut commands: mpsc::Receiver<WorkerCommand>,
    output: &mut WorkerOutput,
) {
    let mut untimed = UntimedRequests::default();
    // Bound time to cleanup after reconnect to one REST request timeout.
    let limits = RecoveryLimits {
        settle: super::rest::HTTP_TIMEOUT,
        ..RecoveryLimits::default()
    };

    loop {
        let end = run_connected_session(&mut state, socket, &mut commands, output, &mut untimed)
            .await;
        match end {
            SessionEnd::Shutdown => {
                cancel_all_open_orders(&mut state, output).await;
                untimed.drain(output);
                return;
            }
            SessionEnd::Fatal { error, .. } => {
                cancel_all_open_orders(&mut state, output).await;
                output.stop(error);
                untimed.drain(output);
                drain_commands_after_fatal(&mut commands, output).await;
                return;
            }
            SessionEnd::Disconnected(reason) => {
                eprintln!("Kalshi User WS disconnected ({reason}); starting recovery");
                let recovered = recover_session(
                    &mut state,
                    socket,
                    &mut commands,
                    output,
                    &limits,
                )
                .await;
                match recovered {
                    Ok(true) => continue,
                    Ok(false) => {
                        cancel_all_open_orders(&mut state, output).await;
                        untimed.drain(output);
                        return;
                    }
                    Err(fatal) => {
                        cancel_all_open_orders(&mut state, output).await;
                        output.stop(fatal);
                        untimed.drain(output);
                        drain_commands_after_fatal(&mut commands, output).await;
                        return;
                    }
                }
            }
        }
    }
}

async fn run_connected_session(
    state: &mut SessionState,
    socket: &mut Socket,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &mut WorkerOutput,
    untimed: &mut UntimedRequests,
) -> SessionEnd {
    let mut ping_timer = interval(WS_PING_INTERVAL);
    ping_timer.tick().await;
    let mut last_rx = Instant::now();

    loop {
        tokio::select! {
            cmd = commands.recv() => {
                let Some(cmd) = cmd else {
                    return SessionEnd::Shutdown;
                };
                if let Some(end) = handle_command(state, cmd, output, untimed).await {
                    return end;
                }
            }
            frame = socket.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        last_rx = Instant::now();
                        if let Some(fatal) = handle_ws_text(state, &text, output, true).await {
                            return SessionEnd::Fatal { error: fatal, connected: true };
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_rx = Instant::now();
                        if let Err(e) = futures_util::SinkExt::send(socket, Message::Pong(payload)).await {
                            return SessionEnd::Disconnected(format!("WS pong failed: {e}"));
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_rx = Instant::now();
                    }
                    Some(Ok(Message::Close(frame))) => {
                        return SessionEnd::Disconnected(format!("WS closed: {frame:?}"));
                    }
                    Some(Ok(_)) => {
                        last_rx = Instant::now();
                    }
                    Some(Err(e)) => {
                        return SessionEnd::Disconnected(format!("WS read error: {e}"));
                    }
                    None => {
                        return SessionEnd::Disconnected("WS stream ended".to_owned());
                    }
                }
            }
            _ = ping_timer.tick() => {
                state.tracker.prune(now_timestamp_ns(), state.min_fill_ts_secs);
                if last_rx.elapsed() > WS_SILENCE_TIMEOUT {
                    return SessionEnd::Disconnected("WS silence timeout".to_owned());
                }
                if let Err(e) = futures_util::SinkExt::send(socket, Message::Ping(Vec::new().into())).await {
                    return SessionEnd::Disconnected(format!("WS ping failed: {e}"));
                }
            }
        }
    }
}

async fn handle_command(
    state: &mut SessionState,
    cmd: WorkerCommand,
    output: &mut WorkerOutput,
    untimed: &mut UntimedRequests,
) -> Option<SessionEnd> {
    untimed.take(&cmd);
    match cmd {
        WorkerCommand::Submit(req) => {
            let internal_id = req.internal_order_id.clone();
            let is_ioc = req.time_in_force == TimeInForce::Ioc;
            let prepared = match state.tracker.prepare_submit(&req) {
                Ok(p) => p,
                Err(reason) => {
                    untimed.not_sent(output, &internal_id);
                    output.emit(OrderEvent::Rejected {
                        internal_order_id: internal_id,
                        reason,
                        timestamp: now_timestamp_ns(),
                        transaction_hash: None,
                    });
                    return None;
                }
            };
            let params = KalshiCreateOrderParams {
                ticker: &state.config.ticker,
                client_order_id: &prepared.client_order_id,
                side: prepared.side,
                count: prepared.count_str,
                price: prepared.price_str,
                time_in_force: prepared.time_in_force,
                self_trade_prevention: state.config.self_trade_prevention,
                post_only: prepared.post_only,
                cancel_order_on_pause: state.config.cancel_order_on_pause,
                reduce_only: prepared.reduce_only,
                subaccount: state.config.subaccount,
                exchange_index: state.tracker.rules().exchange_index,
                market_version: state.tracker.rules().market_version,
            };
            let (timing, res) = state
                .rest
                .create_order_timed(state.config.category, &params, now_timestamp_ns)
                .await;
            let event_ts = match timing {
                Some((send_start_ts, reply_ts)) => {
                    untimed.sent(output, [&internal_id], send_start_ts, None);
                    reply_ts.unwrap_or_else(now_timestamp_ns)
                }
                None => {
                    untimed.not_sent(output, &internal_id);
                    now_timestamp_ns()
                }
            };
            match res {
                Ok(resp) => {
                    let events =
                        state
                            .tracker
                            .on_submit_accepted(&internal_id, &resp, is_ioc, event_ts);
                    match events {
                        Ok(events) => output.emit_all(events),
                        Err(error) => {
                            return Some(SessionEnd::Fatal {
                                error,
                                connected: true,
                            });
                        }
                    }
                }
                Err(err) if err.is_ambiguous() => {
                    return Some(SessionEnd::Disconnected(format!(
                        "ambiguous submit reply for {internal_id}: {}",
                        err.summary()
                    )));
                }
                Err(err) => {
                    let reason = classify_kalshi_error(&err);
                    let ev = state
                        .tracker
                        .on_submit_rejected(&internal_id, reason, event_ts);
                    output.emit(ev);
                }
            }
            None
        }
        WorkerCommand::Cancel(req) => {
            handle_single_cancel(state, req, output, untimed).await
        }
        WorkerCommand::Replace(req) => {
            let replacement = req.replacement();
            let child_id = replacement.child.clone();
            let prepared = match state.tracker.prepare_amend(&req) {
                Ok(p) => p,
                Err(reason) => {
                    untimed.not_sent(output, &child_id);
                    let events =
                        state
                            .tracker
                            .on_amend_rejected(&replacement, reason, now_timestamp_ns());
                    output.emit_all(events);
                    return None;
                }
            };
            let params = KalshiAmendOrderParams {
                order_id: &prepared.venue_order_id,
                ticker: &state.config.ticker,
                side: prepared.side,
                price: prepared.price_str.clone(),
                count: prepared.total_count_str.clone(),
                client_order_id: &prepared.old_client_order_id,
                updated_client_order_id: &prepared.new_client_order_id,
                subaccount: state.config.subaccount,
                exchange_index: state.tracker.rules().exchange_index,
            };
            let (timing, res) = state
                .rest
                .amend_order_timed(state.config.category, &params, now_timestamp_ns)
                .await;
            let event_ts = match timing {
                Some((send_start_ts, reply_ts)) => {
                    untimed.sent(output, [&child_id], send_start_ts, None);
                    reply_ts.unwrap_or_else(now_timestamp_ns)
                }
                None => {
                    untimed.not_sent(output, &child_id);
                    now_timestamp_ns()
                }
            };
            match res {
                Ok(resp) => {
                    let events = state.tracker.on_amend_accepted(&prepared, &resp, event_ts);
                    match events {
                        Ok(events) => output.emit_all(events),
                        Err(error) => {
                            return Some(SessionEnd::Fatal {
                                error,
                                connected: true,
                            });
                        }
                    }
                }
                Err(err) if err.is_ambiguous() => {
                    return Some(SessionEnd::Disconnected(format!(
                        "ambiguous amend reply for {child_id}: {}",
                        err.summary()
                    )));
                }
                Err(err) => {
                    let reason = classify_kalshi_error(&err);
                    let events =
                        state
                            .tracker
                            .on_amend_rejected(&replacement, reason, event_ts);
                    output.emit_all(events);
                }
            }
            None
        }
        WorkerCommand::CancelAll(requests) => {
            // `cancel_all: false` on Kalshi (account-wide endpoint), so handle
            // each cancel request individually.
            let mut iter = requests.into_iter();
            while let Some(req) = iter.next() {
                if let Some(end) = handle_single_cancel(state, req, output, untimed).await {
                    let now = now_timestamp_ns();
                    for remaining in iter {
                        untimed.not_sent(output, &remaining.internal_order_id);
                        output.emit(OrderEvent::CancelRejected {
                            internal_order_id: remaining.internal_order_id,
                            reason: RejectReason::NotSent(
                                "session disconnected before cancel was sent".to_owned(),
                            ),
                            timestamp: now,
                            transaction_hash: None,
                        });
                    }
                    return Some(end);
                }
            }
            None
        }
    }
}

async fn handle_single_cancel(
    state: &mut SessionState,
    req: monte_execution::CancelOrderRequest,
    output: &mut WorkerOutput,
    untimed: &mut UntimedRequests,
) -> Option<SessionEnd> {
    let internal_id = req.internal_order_id.clone();
    let prepared = match state.tracker.prepare_cancel(&req) {
        Ok(p) => p,
        Err(reason) => {
            untimed.not_sent(output, &internal_id);
            output.emit(OrderEvent::CancelRejected {
                internal_order_id: internal_id,
                reason,
                timestamp: now_timestamp_ns(),
                transaction_hash: None,
            });
            return None;
        }
    };
    let (timing, res) = state
        .rest
        .cancel_order_timed(
            state.config.category,
            &prepared.venue_order_id,
            &state.config.ticker,
            state.tracker.rules().exchange_index,
            state.config.subaccount,
            now_timestamp_ns,
        )
        .await;
    let event_ts = match timing {
        Some((send_start_ts, reply_ts)) => {
            untimed.sent(output, [&internal_id], send_start_ts, None);
            reply_ts.unwrap_or_else(now_timestamp_ns)
        }
        None => {
            untimed.not_sent(output, &internal_id);
            now_timestamp_ns()
        }
    };
    match res {
        Ok(resp) => {
            let events = state
                .tracker
                .on_cancel_accepted(&internal_id, &resp, event_ts);
            match events {
                Ok(events) => output.emit_all(events),
                Err(error) => {
                    return Some(SessionEnd::Fatal {
                        error,
                        connected: true,
                    });
                }
            }
        }
        Err(err) if err.is_ambiguous() => {
            return Some(SessionEnd::Disconnected(format!(
                "ambiguous cancel reply for {internal_id}: {}",
                err.summary()
            )));
        }
        Err(err) => {
            let reason = classify_kalshi_error(&err);
            let ev = state
                .tracker
                .on_cancel_rejected(&internal_id, reason, event_ts);
            output.emit(ev);
        }
    }
    None
}

async fn handle_ws_text(
    state: &mut SessionState,
    text: &str,
    output: &mut WorkerOutput,
    advance_watermark: bool,
) -> Option<ExecutionError> {
    let now = now_timestamp_ns();
    let frame: WsPrivateFrame<'_> = match serde_json::from_str(text) {
        Ok(f) => f,
        Err(_) => return None,
    };
    if frame.msg_type == "error" {
        return Some(ExecutionError::new(format!(
            "Kalshi User WS error frame: {text}"
        )));
    }
    let raw_msg = frame.msg?;
    match frame.msg_type {
        "fill" => {
            let mut msg: WsFillMsg<'_> = match serde_json::from_str(raw_msg.get()) {
                Ok(m) => m,
                Err(e) => {
                    return Some(ExecutionError::new(format!(
                        "failed to parse Kalshi fill WS message: {e}"
                    )));
                }
            };
            if msg.subaccount.unwrap_or_default() != state.config.subaccount.unwrap_or_default() {
                return None;
            }
            // The new socket can deliver the same unbound fill before REST does.
            let recovered_client;
            if !advance_watermark
                && msg
                    .ticker
                    .or(msg.market_ticker)
                    .is_none_or(|t| t.eq_ignore_ascii_case(&state.config.ticker))
                && state
                    .tracker
                    .needs_order_lookup(msg.trade_id, msg.order_id, msg.client_order_id)
            {
                recovered_client = match state
                    .rest
                    .fill_client_id(
                        state.config.category,
                        msg.order_id,
                        &state.config.ticker,
                        state.config.subaccount,
                    )
                    .await
                {
                    Ok(id) => id,
                    Err(e) => return Some(ExecutionError::new(e)),
                };
                msg.client_order_id = Some(&recovered_client);
            }
            match state.tracker.on_ws_fill(&msg, now) {
                Ok(events) => {
                    // Never advance past a disconnect gap while draining the new socket.
                    if advance_watermark && !events.is_empty() {
                        let received = now / 1_000_000_000;
                        let ts = msg.ts_ms.map(|ms| ms / 1000).or(msg.ts).unwrap_or(received);
                        let fill_secs = ts.min(received) as i64;
                        state.min_fill_ts_secs =
                            state.min_fill_ts_secs.max(fill_secs - FILL_LOOKBACK_SECS);
                    }
                    output.emit_all(events);
                }
                Err(fatal) => return Some(ExecutionError::new(fatal)),
            }
        }
        "user_order" => {
            if let Ok(msg) = serde_json::from_str::<WsUserOrderMsg<'_>>(raw_msg.get()) {
                if msg.subaccount.unwrap_or_default() != state.config.subaccount.unwrap_or_default()
                {
                    return None;
                }
                let events = state.tracker.on_ws_user_order(&msg, now);
                match events {
                    Ok(events) => output.emit_all(events),
                    Err(error) => return Some(error),
                }
            }
        }
        _ => {}
    }
    None
}

async fn recover_session(
    state: &mut SessionState,
    socket: &mut Socket,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &mut WorkerOutput,
    limits: &RecoveryLimits,
) -> Result<bool, ExecutionError> {
    let ws_url = state.ws_url.clone();
    let ticker = state.config.ticker.clone();
    let rest = &state.rest;
    let deadline = Instant::now() + limits.reconnect;
    let new_socket = retry_until_or_shutdown(
        deadline,
        "Kalshi User WS reconnect",
        commands,
        output,
        VENUE_NAME,
        || async {
            let signer = rest.signer().ok_or_else(|| "missing signer".to_owned())?;
            connect_and_subscribe_user_ws(&ws_url, signer, &ticker).await
        },
    )
    .await;

    let Some(reconnected_res) = new_socket else {
        return Ok(false);
    };
    let reconnected = reconnected_res
        .map_err(|msg| ExecutionError::new(format!("Kalshi reconnect timed out: {msg}")))?;
    *socket = reconnected;

    let mut recovery =
        crate::recovery::native::Recovery::new(VENUE_NAME, Instant::now() + limits.settle, false)?;
    recovery.watch(output, state.tracker.exposure()?);
    tokio::time::timeout_at(
        recovery.deadline(),
        reconcile_session(state, socket, commands, output, recovery),
    )
    .await
    .map_err(|_| ExecutionError::new("Kalshi reconciliation timed out, stopping for cleanup"))?
}

async fn drain_recovery_frames(
    state: &mut SessionState,
    socket: &mut Socket,
    output: &mut WorkerOutput,
) -> Result<(), ExecutionError> {
    // Only Pending means the stream is idle. EOF is a second disconnect.
    while let Some(frame) = socket.next().now_or_never() {
        match frame {
            Some(Ok(Message::Text(text))) => {
                if let Some(fatal) = handle_ws_text(state, &text, output, false).await {
                    return Err(fatal);
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                futures_util::SinkExt::send(socket, Message::Pong(payload))
                    .await
                    .map_err(|e| {
                        ExecutionError::new(format!("Kalshi recovery pong failed: {e}"))
                    })?;
            }
            Some(Ok(Message::Close(_))) | None => {
                return Err(ExecutionError::new("Kalshi User WS closed during recovery"));
            }
            Some(Err(e)) => {
                return Err(ExecutionError::new(format!(
                    "Kalshi User WS failed during recovery: {e}"
                )));
            }
            Some(Ok(_)) => {}
        }
    }
    Ok(())
}

async fn reconcile_session(
    state: &mut SessionState,
    socket: &mut Socket,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &mut WorkerOutput,
    mut recovery: crate::recovery::native::Recovery,
) -> Result<bool, ExecutionError> {
    let mut last_venue_pos = 0.0_f64;
    let mut last_expected_pos = 0.0_f64;
    let uncertain = state.tracker.uncertain_write();
    let mut confirmed_resting = None;
    'attempts: for attempt in 0..RECONCILE_MAX_ATTEMPTS {
        // The outage that dropped the session can fail a read too.
        let retry_read = |read: &str, error: String| {
            let error = format!("Kalshi reconnect {read} failed: {error}");
            if attempt + 1 == RECONCILE_MAX_ATTEMPTS {
                return Err(ExecutionError::new(error));
            }
            eprintln!("{error}; retrying");
            Ok(())
        };
        let delay = if attempt == 0 {
            REST_SETTLE_DELAY
        } else {
            RECONCILE_RETRY_DELAY
        };
        if wait_poll_commands(delay, commands, output, VENUE_NAME)
            .await
            .is_err()
        {
            return Ok(false);
        }
        // Drain any immediately-ready WS frames before polling REST so fills
        // already pushed on the new socket are folded into tracker state.
        drain_recovery_frames(state, socket, output).await?;

        let now = now_timestamp_ns();
        // 1. Reconcile fills since the session lookback watermark.
        let fills = state
            .rest
            .list_fills(
                state.config.category,
                &state.config.ticker,
                Some(state.min_fill_ts_secs),
                state.config.subaccount,
            )
            .await;
        let fills = match fills {
            Ok(fills) => fills,
            Err(e) => {
                retry_read("list_fills", e.summary())?;
                continue;
            }
        };
        for mut f in fills {
            if f.ticker.eq_ignore_ascii_case(&state.config.ticker)
                && state.tracker.needs_order_lookup(
                    &f.trade_id,
                    &f.order_id,
                    f.client_order_id.as_deref(),
                )
            {
                let client_id = state
                    .rest
                    .fill_client_id(
                        state.config.category,
                        &f.order_id,
                        &state.config.ticker,
                        state.config.subaccount,
                    )
                    .await;
                match client_id {
                    Ok(id) => f.client_order_id = Some(id),
                    Err(e) => {
                        retry_read("order lookup", e)?;
                        continue 'attempts;
                    }
                }
            }
            let events = state
                .tracker
                .on_rest_fill(&f, now)
                .map_err(ExecutionError::new)?;
            output.emit_all(events);
        }

        // 2. Verify account position matches tracked position.
        let venue_pos = state
            .rest
            .get_position(
                state.config.category,
                &state.config.ticker,
                state.config.subaccount,
            )
            .await;
        let venue_pos = match venue_pos {
            Ok(position) => position,
            Err(e) => {
                retry_read("get_position", e.summary())?;
                continue;
            }
        };
        let expected_pos = signed_lots_to_contracts(state.tracker.position_lots());
        last_venue_pos = venue_pos;
        last_expected_pos = expected_pos;
        if (venue_pos - expected_pos).abs() <= POSITION_TOLERANCE {
            let resting = state
                .rest
                .list_open_orders(
                    state.config.category,
                    Some(&state.config.ticker),
                    state.config.subaccount,
                )
                .await;
            let resting = match resting {
                Ok(resting) => resting,
                Err(e) => {
                    retry_read("list_open_orders", e.summary())?;
                    continue;
                }
            };
            // Keep newly discovered cancellation IDs across retries and timeouts.
            if let Some(write) = &uncertain {
                let events = state.tracker.bind_resting_write(write, &resting, now_timestamp_ns())?;
                output.emit_all(events);
            }
            // Frames queued during REST can close the socket or change position.
            drain_recovery_frames(state, socket, output).await?;
            last_expected_pos = signed_lots_to_contracts(state.tracker.position_lots());
            if (venue_pos - last_expected_pos).abs() > POSITION_TOLERANCE {
                continue;
            }
            let mut book = state.tracker.recovery_book(&resting)?;
            if uncertain
                .as_ref()
                .is_some_and(|write| !state.tracker.write_confirmed(write, &resting))
            {
                book.pending();
            }
            if recovery.balance(
                book,
                "contracts",
                Ok(venue_pos),
                last_expected_pos,
                POSITION_TOLERANCE,
                false,
            )? {
                confirmed_resting = Some(resting);
                break;
            }
            // Poll fills again too: the missing order may execute between reads.
            if attempt + 1 == RECONCILE_MAX_ATTEMPTS {
                return Err(ExecutionError::new(format!(
                    "Kalshi order on {} still unresolved, stopping for cleanup",
                    state.config.ticker
                )));
            }
        }
    }
    let Some(resting) = confirmed_resting else {
        return Err(ExecutionError::new(format!(
            "Kalshi position mismatch on {} after reconnect: venue={last_venue_pos}, tracked={last_expected_pos}",
            state.config.ticker
        )));
    };
    state.min_fill_ts_secs =
        ((now_unix_ms() / 1_000) as i64).saturating_sub(FILL_LOOKBACK_SECS);

    // 3. Reconcile open orders now that fills and position have converged.
    let now = now_timestamp_ns();
    let settled = state.tracker.reconcile_open_orders(&resting, now)?;
    output.emit_all(settled);

    if drain_commands_during_recovery(commands, output, VENUE_NAME) {
        return Ok(false);
    }

    recovery.drained()?;
    Ok(true)
}

/// Open an authenticated Kalshi WebSocket connection (signing `GET <ws_path>`
/// in the HTTP upgrade handshake), subscribe to `fill` and `user_orders` for
/// `ticker`, and await the venue's `subscribed` acknowledgement.
async fn connect_and_subscribe_user_ws(
    ws_url: &str,
    signer: &KalshiSigner,
    ticker: &str,
) -> Result<Socket, String> {
    let parsed = reqwest::Url::parse(ws_url)
        .map_err(|e| format!("invalid Kalshi User WS URL {ws_url:?}: {e}"))?;
    let auth = signer.sign_request("GET", parsed.path(), now_unix_ms())?;

    let mut req = ws_url
        .into_client_request()
        .map_err(|e| format!("failed to build Kalshi WS request: {e}"))?;
    let headers = req.headers_mut();
    headers.insert(
        HEADER_ACCESS_KEY,
        HeaderValue::from_str(&auth.access_key).map_err(|e| e.to_string())?,
    );
    headers.insert(
        HEADER_ACCESS_TIMESTAMP,
        HeaderValue::from_str(&auth.timestamp_ms).map_err(|e| e.to_string())?,
    );
    headers.insert(
        HEADER_ACCESS_SIGNATURE,
        HeaderValue::from_str(&auth.signature).map_err(|e| e.to_string())?,
    );

    let (mut socket, _) = tokio_tungstenite::connect_async(req)
        .await
        .map_err(|e| format!("Kalshi User WS connect to {ws_url} failed: {e}"))?;

    let sub = format!(
        r#"{{"id":1,"cmd":"subscribe","params":{{"channels":["fill","user_orders"],"market_tickers":["{ticker}"]}}}}"#
    );
    send_text(&mut socket, sub).await?;

    tokio::time::timeout(WS_SUBSCRIBE_ACK_TIMEOUT, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(frame) = serde_json::from_str::<WsPrivateFrame<'_>>(&text) {
                        if frame.msg_type == "subscribed" {
                            return Ok(());
                        }
                        if frame.msg_type == "error" {
                            return Err(format!(
                                "Kalshi User WS subscribe rejected: {text}"
                            ));
                        }
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    futures_util::SinkExt::send(&mut socket, Message::Pong(payload))
                        .await
                        .map_err(|e| format!("Kalshi User WS pong failed: {e}"))?;
                }
                Some(Ok(Message::Close(frame))) => {
                    return Err(format!(
                        "Kalshi User WS closed before subscribe ack: {frame:?}"
                    ));
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    return Err(format!(
                        "Kalshi User WS error awaiting subscribe ack: {e}"
                    ));
                }
                None => {
                    return Err("Kalshi User WS ended before subscribe ack".to_owned());
                }
            }
        }
    })
    .await
    .map_err(|_| "Kalshi User WS subscribe ack timed out".to_owned())??;

    Ok(socket)
}
