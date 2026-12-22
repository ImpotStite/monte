//! Extended Exchange live order-entry adapter (`extended-oe` worker thread).
//!
//! Order submission, cancel-replace (`cancelId`), cancel by external ID, and
//! market-scoped `massCancel` go over Extended's private REST API with
//! `X-Api-Key` + SNIP-12 Stark signatures. Real-time order confirmations,
//! fills, fees, and cancellations arrive over Extended's private WebSocket
//! (`GET /stream.extended.exchange/v1/account`).

use super::orders::{OrderTracker, WsOrder, WsTrade};
use super::signing::{OrderSettlementInput, StarkSigner, parse_felt_hex, sign_order};
use super::units::MarketUnits;
use super::{MarketKind, USER_AGENT, instrument_id_for_market};
use crate::live_session::{
    Interrupt, SessionEnd, disconnected, drain_commands_during_recovery, fatal,
    reject_command_during_recovery, retry_until_or_shutdown, spawn_session_with,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, Stamp, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, Side, TimeInForce};
use monte_execution::{
    ExecutionError, OrderEvent, RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::{Instant, interval, sleep, timeout};
use tokio_tungstenite::tungstenite::{
    Message,
    client::IntoClientRequest,
    http::{HeaderName, HeaderValue},
};

const STARTUP_LIMIT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const RECONNECT_LIMIT: Duration = Duration::from_secs(60);
const DMS_COUNTDOWN_SECS: u64 = 30;
const DMS_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const DEFAULT_ORDER_TTL_MS: u64 = 60 * 60 * 1_000; // 1 hour (mainnet max 90d, testnet 28d)

pub use super::rest::ExtendedNetwork;

#[derive(Clone)]
pub struct ExtendedLiveConfig {
    pub instrument: InstrumentId,
    pub market_name: String,
    pub network: ExtendedNetwork,
    pub rest_url_override: Option<String>,
    pub ws_url_override: Option<String>,
    pub api_key: String,
    pub stark_private_key: String,
    pub tick_size: f64,
    pub leverage: Option<u32>,
}

impl ExtendedLiveConfig {
    pub fn rest_url(&self) -> &str {
        self.rest_url_override
            .as_deref()
            .unwrap_or_else(|| self.network.rest_url())
    }

    pub fn ws_url(&self) -> &str {
        self.ws_url_override
            .as_deref()
            .unwrap_or_else(|| self.network.ws_url())
    }
}

#[derive(Clone, Debug)]
pub struct ExtendedStartupInfo {
    pub units: MarketUnits,
    pub kind: MarketKind,
    pub base: String,
    pub l2_vault: u32,
    pub l2_key: String,
    pub starting_position: f64,
}

use super::rest::{ApiEnvelope, PlaceOrderData, RestClient, parse_rest_reject, select_max_fee_rate};

struct StartupRest<'a> {
    rt: &'a tokio::runtime::Runtime,
    rest: &'a RestClient,
    market_name: &'a str,
}

impl RestingAtStartup for StartupRest<'_> {
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let all = self
            .rt
            .block_on(self.rest.fetch_open_orders(None))
            .map_err(ExecutionError::new)?;
        let mut own = Vec::new();
        let mut foreign = Vec::new();
        for o in all {
            if o.market == self.market_name {
                own.push(o.external_id);
            } else {
                foreign.push(o.market);
            }
        }
        let other_market = if foreign.is_empty() {
            None
        } else {
            foreign.sort();
            foreign.dedup();
            Some(ExecutionError::new(format!(
                "Extended account has resting orders in other markets: {}",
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
            .block_on(self.rest.mass_cancel_market(self.market_name))
            .map_err(ExecutionError::new)
    }
}

async fn connect_account_ws(
    ws_base: &str,
    api_key: &str,
) -> Result<crate::live_session::Socket, String> {
    let url = format!(
        "{}/stream.extended.exchange/v1/account",
        ws_base.trim_end_matches('/')
    );
    let mut req = url
        .as_str()
        .into_client_request()
        .map_err(|err| format!("build Extended account WS request: {err}"))?;
    req.headers_mut().insert(
        HeaderName::from_static("x-api-key"),
        HeaderValue::from_str(api_key)
            .map_err(|err| format!("invalid Extended API key header: {err}"))?,
    );
    req.headers_mut().insert(
        HeaderName::from_static("user-agent"),
        HeaderValue::from_static(USER_AGENT),
    );
    let (ws, _) = timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(req))
        .await
        .map_err(|_| format!("Extended account WS connect timed out: {url}"))?
        .map_err(|err| format!("Extended account WS connect failed: {err}"))?;
    Ok(ws)
}

/// Start the Extended live order-entry worker thread and complete startup checks.
pub fn connect_extended_live_venue(
    config: ExtendedLiveConfig,
) -> Result<(WorkerVenue, ExtendedStartupInfo), ExecutionError> {
    let (tx, rx) = mpsc::channel::<WorkerCommand>(COMMAND_CAPACITY);
    spawn_session_with(
        "Extended",
        "extended-oe",
        tx,
        STARTUP_LIMIT,
        move |rt, output| {
            let signer = StarkSigner::from_hex(&config.stark_private_key)?;
            let rest = RestClient::new(config.rest_url(), &config.api_key)?;

            // 1. Verify market exists, is non-RFQ, ACTIVE, and matches configured tick & instrument.
            let market_info = rt.block_on(rest.fetch_market(&config.market_name))?;
            let (kind, base, resolved_instrument) = instrument_id_for_market(&market_info)?;
            if resolved_instrument != config.instrument.as_str() {
                return Err(format!(
                    "Extended market {} resolves to {resolved_instrument}, not configured {}",
                    config.market_name, config.instrument
                ));
            }
            if market_info.status != "ACTIVE" {
                return Err(format!(
                    "Extended market {} status is {}, expected ACTIVE",
                    config.market_name, market_info.status
                ));
            }
            let units = MarketUnits::from_strings(
                &market_info.trading_config.min_price_change,
                &market_info.trading_config.min_order_size_change,
                &market_info.trading_config.min_order_size,
                market_info.trading_config.max_limit_order_value.as_deref(),
            )?;
            let tick_tol = units.price_tick * 1e-6;
            let tick_ratio = config.tick_size / units.price_tick;
            if config.tick_size + tick_tol < units.price_tick
                || (tick_ratio - tick_ratio.round()).abs() > 1e-6
            {
                return Err(format!(
                    "configured tick_size {} is not a positive multiple of Extended {} minPriceChange {}",
                    config.tick_size, config.market_name, units.price_tick
                ));
            }

            // 2. Verify account info and derived Stark public key match l2Key.
            let account_info = rt.block_on(rest.fetch_account_info())?;
            if !account_info.status.is_empty() && account_info.status != "ACTIVE" {
                return Err(format!(
                    "Extended account status is {}, expected ACTIVE",
                    account_info.status
                ));
            }
            let expected_pub = parse_felt_hex(&account_info.l2_key)?;
            if signer.public_key() != expected_pub {
                return Err(format!(
                    "Stark private key derives {}, which does not match account l2Key {}",
                    signer.public_key_hex(),
                    account_info.l2_key
                ));
            }
            let l2_vault = account_info.vault_u32()?;

            // 3. Fetch account fee rates and compute non-negative max fee cap for order signing.
            let (maker_fee_rate, taker_fee_rate) =
                rt.block_on(rest.fetch_fees(&config.market_name))?;
            let max_fee_rate = select_max_fee_rate(&maker_fee_rate, &taker_fee_rate)?;

            // 4. Configure leverage for perps if requested.
            if kind == MarketKind::Perp
                && let Some(lev) = config.leverage
            {
                rt.block_on(rest.patch_json(
                    "/api/v1/user/leverage",
                    &json!({ "market": config.market_name, "leverage": lev.to_string() }),
                ))?;
            }

            // 5. Cancel any resting orders in our market; refuse startup if another market has orders.
            let mut startup_rest = StartupRest {
                rt,
                rest: &rest,
                market_name: &config.market_name,
            };
            cancel_resting_at_startup(&mut startup_rest, "Extended")
                .map_err(|err| err.to_string())?;

            // 6. Seed seen_trade_ids from prior account trades so reconnect recovery
            //    never mistakes historical trades for unknown live fills.
            let mut tracker = OrderTracker::new(market_info.name);
            let prior_trades = rt.block_on(rest.fetch_trades(&config.market_name))?;
            tracker.seed_seen_trades(&prior_trades);

            // 7. Read starting position (perps).
            let starting_position = if kind == MarketKind::Perp {
                rt.block_on(rest.fetch_perp_position(&config.market_name))?
            } else {
                0.0
            };

            // 8. Connect private account WebSocket before accepting any orders.
            let ws = rt.block_on(connect_account_ws(config.ws_url(), &config.api_key))?;

            // 9. Best-effort arm dead man's switch.
            let _ = rt.block_on(rest.set_deadmanswitch(DMS_COUNTDOWN_SECS));

            let info = ExtendedStartupInfo {
                units: units.clone(),
                kind,
                base,
                l2_vault,
                l2_key: account_info.l2_key,
                starting_position,
            };

            let state = SessionState {
                config,
                rest,
                signer,
                units,
                kind,
                l2_vault,
                synthetic_id: market_info.l2_config.synthetic_id,
                synthetic_resolution: market_info.l2_config.synthetic_resolution,
                collateral_id: market_info.l2_config.collateral_id,
                collateral_resolution: market_info.l2_config.collateral_resolution,
                max_fee_rate,
                starting_position,
                tracker,
                next_nonce: initial_nonce(),
                untimed: UntimedRequests::default(),
            };

            Ok((info, run_worker(state, ws, rx, output)))
        },
    )
}

fn initial_nonce() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| d.as_millis() as u64);
    // Extended requires 1 <= nonce <= 2^31.
    ((ms % 1_000_000_000) + 1).min((1u64 << 31) - 1)
}

struct SessionState {
    config: ExtendedLiveConfig,
    rest: RestClient,
    signer: StarkSigner,
    units: MarketUnits,
    kind: MarketKind,
    l2_vault: u32,
    synthetic_id: String,
    synthetic_resolution: u64,
    collateral_id: String,
    collateral_resolution: u64,
    max_fee_rate: String,
    starting_position: f64,
    tracker: OrderTracker,
    next_nonce: u64,
    untimed: UntimedRequests,
}

impl SessionState {
    fn take_nonce(&mut self) -> u64 {
        let n = self.next_nonce;
        self.next_nonce = if n >= (1u64 << 31) - 1 { 1 } else { n + 1 };
        n
    }

    /// Returns `Some(SessionEnd)` if an ambiguous transport error requires reconnect reconciliation.
    async fn handle_command(
        &mut self,
        cmd: WorkerCommand,
        output: &WorkerOutput,
    ) -> Option<SessionEnd> {
        self.untimed.take(&cmd);
        match cmd {
            WorkerCommand::Submit(req) => self.handle_submit(req, None, output).await,
            WorkerCommand::Replace(req) => self.handle_replace(req, output).await,
            WorkerCommand::Cancel(req) => {
                let id = req.internal_order_id.clone();
                let Some(ext_id) = self.tracker.external_id_for(&id).map(str::to_owned) else {
                    self.untimed.not_sent(output, &id);
                    output.emit(OrderEvent::CancelRejected {
                        timestamp: now_timestamp_ns(),
                        internal_order_id: id,
                        reason: RejectReason::OrderNotLive("unknown Extended order".to_owned()),
                        transaction_hash: None,
                    });
                    return None;
                };
                self.tracker.mark_cancel_requested(&id);
                let path = format!("/api/v1/user/order?externalId={ext_id}");
                let send_start = now_timestamp_ns();
                let res = self.rest.delete_raw(&path).await;
                let send_done = res.is_ok().then(now_timestamp_ns);
                self.untimed.sent(output, [&id], send_start, send_done);
                match res {
                    Ok((status, text)) => {
                        if let Some(reason) = parse_rest_reject(status, &text, false, true) {
                            self.tracker.revert_cancel_requested(&id);
                            output.emit(OrderEvent::CancelRejected {
                                timestamp: now_timestamp_ns(),
                                internal_order_id: id,
                                reason,
                                transaction_hash: None,
                            });
                        }
                    }
                    Err(err) => {
                        return Some(disconnected(format!(
                            "ambiguous Extended cancel transport error for {}: {err}",
                            id.as_str()
                        )));
                    }
                }
                None
            }
            WorkerCommand::CancelAll(reqs) => {
                let ids: Vec<_> = reqs.iter().map(|r| r.internal_order_id.clone()).collect();
                // A mass cancel can also close a parent whose replace just
                // failed. Only the requested orders expect CancelAccepted.
                for id in &ids {
                    self.tracker.mark_cancel_requested(id);
                }
                let send_start = now_timestamp_ns();
                let res = self
                    .rest
                    .post_raw(
                        "/api/v1/user/order/massCancel",
                        &json!({ "markets": [&self.config.market_name] }),
                    )
                    .await;
                let send_done = res.is_ok().then(now_timestamp_ns);
                self.untimed.sent(output, &ids, send_start, send_done);
                match res {
                    Ok((status, text)) => {
                        if let Some(reason) = parse_rest_reject(status, &text, false, true) {
                            for id in &ids {
                                self.tracker.revert_cancel_requested(id);
                            }
                            let ts = now_timestamp_ns();
                            output.emit_all(ids.into_iter().map(|id| OrderEvent::CancelRejected {
                                timestamp: ts,
                                internal_order_id: id,
                                reason: reason.clone(),
                                transaction_hash: None,
                            }));
                        }
                    }
                    Err(err) => {
                        return Some(disconnected(format!(
                            "ambiguous Extended massCancel transport error: {err}"
                        )));
                    }
                }
                None
            }
        }
    }

    async fn handle_replace(
        &mut self,
        req: ReplaceOrderRequest,
        output: &WorkerOutput,
    ) -> Option<SessionEnd> {
        let parent_id = req.cancel.internal_order_id.clone();
        let (child_ext, parent_ext) = self.tracker.register_replace(&req);
        let Some(parent_ext) = parent_ext else {
            let child_id = req.submit.internal_order_id.clone();
            self.tracker.mark_terminal(&child_id);
            self.untimed.not_sent(output, &child_id);
            let ts = now_timestamp_ns();
            output.emit(OrderEvent::Rejected {
                timestamp: ts,
                internal_order_id: child_id,
                reason: RejectReason::ReplacedOrderGone,
                transaction_hash: None,
            });
            return None;
        };
        self.handle_submit(
            req.submit,
            Some((parent_id, parent_ext, child_ext)),
            output,
        )
        .await
    }

    fn emit_submit_reject(
        &mut self,
        id: monte_core::InternalOrderId,
        reason: RejectReason,
        replace_parent: Option<&monte_core::InternalOrderId>,
        output: &WorkerOutput,
    ) {
        let ts = now_timestamp_ns();
        self.tracker.mark_terminal(&id);
        if let Some(parent_id) = replace_parent
            && !matches!(reason, RejectReason::ReplacedOrderGone)
        {
            self.tracker.revert_cancel_requested(parent_id);
            output.emit(OrderEvent::CancelRejected {
                timestamp: ts,
                internal_order_id: parent_id.clone(),
                reason: RejectReason::BatchRolledBack,
                transaction_hash: None,
            });
        }
        output.emit(OrderEvent::Rejected {
            timestamp: ts,
            internal_order_id: id,
            reason,
            transaction_hash: None,
        });
    }

    async fn handle_submit(
        &mut self,
        req: SubmitOrderRequest,
        replace_info: Option<(monte_core::InternalOrderId, String, String)>,
        output: &WorkerOutput,
    ) -> Option<SessionEnd> {
        let is_replace = replace_info.is_some();
        let (parent_id, cancel_ext_id, ext_id) = match replace_info {
            Some((pid, pext, cext)) => (Some(pid), Some(pext), cext),
            None => (None, None, self.tracker.register_submit(&req)),
        };
        let id = req.internal_order_id.clone();

        let price_str = match self.units.format_price(req.price) {
            Ok(p) => p,
            Err(reason) => {
                self.untimed.not_sent(output, &id);
                self.emit_submit_reject(id, reason, parent_id.as_ref(), output);
                return None;
            }
        };
        let qty_str = match self.units.format_qty(req.quantity, req.price) {
            Ok(q) => q,
            Err(reason) => {
                self.untimed.not_sent(output, &id);
                self.emit_submit_reject(id, reason, parent_id.as_ref(), output);
                return None;
            }
        };

        let (tif_str, post_only) = match req.time_in_force {
            TimeInForce::Gtc => ("GTT", req.post_only),
            TimeInForce::Ioc => ("IOC", false),
        };
        let fee_rate = self.max_fee_rate.clone();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let expiry_ms = now_ms.saturating_add(DEFAULT_ORDER_TTL_MS);
        let nonce = self.take_nonce();

        let signed = match sign_order(
            &self.signer,
            &OrderSettlementInput {
                side: req.side,
                qty: &qty_str,
                price: &price_str,
                fee_rate: &fee_rate,
                synthetic_asset_id_hex: &self.synthetic_id,
                synthetic_resolution: self.synthetic_resolution,
                collateral_asset_id_hex: &self.collateral_id,
                collateral_resolution: self.collateral_resolution,
                position_id: self.l2_vault,
                nonce,
                expiry_epoch_millis: expiry_ms,
                domain: self.config.network.starknet_domain(),
            },
        ) {
            Ok(s) => s,
            Err(err) => {
                self.untimed.not_sent(output, &id);
                self.emit_submit_reject(
                    id,
                    RejectReason::InvalidOrder(format!("Extended signing failed: {err}")),
                    parent_id.as_ref(),
                    output,
                );
                return None;
            }
        };

        let mut payload = json!({
            "id": ext_id,
            "market": self.config.market_name,
            "type": "LIMIT",
            "side": match req.side { Side::Buy => "BUY", Side::Sell => "SELL" },
            "qty": qty_str,
            "price": price_str,
            "timeInForce": tif_str,
            "expiryEpochMillis": expiry_ms,
            "fee": fee_rate,
            "nonce": nonce.to_string(),
            "reduceOnly": false,
            "postOnly": post_only,
            "selfTradeProtectionLevel": "ACCOUNT",
            "settlement": {
                "signature": {
                    "r": signed.sig_r,
                    "s": signed.sig_s,
                },
                "starkKey": signed.stark_key,
                "collateralPosition": signed.collateral_position,
            }
        });
        if let Some(cid) = cancel_ext_id {
            payload["cancelId"] = Value::String(cid);
        }

        let send_start = now_timestamp_ns();
        let res = self.rest.post_raw("/api/v1/user/order", &payload).await;
        let send_done = res.is_ok().then(now_timestamp_ns);
        self.untimed.sent(output, [&id], send_start, send_done);

        match res {
            Ok((status, text)) => {
                if let Some(reason) = parse_rest_reject(status, &text, is_replace, false) {
                    self.emit_submit_reject(id, reason, parent_id.as_ref(), output);
                    return None;
                }
                if let Ok(env) = serde_json::from_str::<ApiEnvelope<PlaceOrderData>>(&text)
                    && let Some(data) = env.data
                {
                    self.tracker.record_venue_id(&id, data.id);
                }
                None
            }
            Err(err) => {
                // Ambiguous transport error: order may have reached Extended. Leave it
                // non-terminal and reconcile via REST instead of falsely marking NotSent.
                Some(disconnected(format!(
                    "Extended order submit transport error (outcome unknown): {err}"
                )))
            }
        }
    }

    fn handle_ws_text(&mut self, text: &str, output: &WorkerOutput) -> Result<(), ExecutionError> {
        let env: RawAccountWsEnvelope = serde_json::from_str(text).map_err(|err| {
            ExecutionError::new(format!("malformed Extended account WS JSON: {err}: {text}"))
        })?;
        let now = now_timestamp_ns();
        match env.msg_type.as_str() {
            "ORDER" => {
                let data: AccountWsData = serde_json::from_value(env.data).map_err(|err| {
                    ExecutionError::new(format!(
                        "malformed Extended account WS ORDER payload: {err}"
                    ))
                })?;
                if let Some(orders) = data.orders {
                    for o in &orders {
                        let events = self.tracker.on_order_update(o, now)?;
                        if !events.is_empty() {
                            output.emit_all(events);
                        }
                    }
                }
            }
            "TRADE" => {
                let data: AccountWsData = serde_json::from_value(env.data).map_err(|err| {
                    ExecutionError::new(format!(
                        "malformed Extended account WS TRADE payload: {err}"
                    ))
                })?;
                if let Some(trades) = data.trades {
                    for t in &trades {
                        let events = self.tracker.on_trade_update(t, now)?;
                        if !events.is_empty() {
                            output.emit_all(events);
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn settle_after_reconnect(
        &mut self,
        rx: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
        deadline: Instant,
    ) -> Result<(), Interrupt> {
        let rest = &self.rest;
        let market = self.config.market_name.as_str();
        let (open, history, mut trades) = retry_until_or_shutdown(
            deadline,
            "Extended order and trade reads",
            rx,
            output,
            "Extended",
            async || {
                let open = rest.fetch_open_orders(Some(market)).await?;
                let history = rest.fetch_order_history(market).await?;
                Ok((open, history, rest.fetch_trades(market).await?))
            },
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(Interrupt::Lost)?;
        let now = now_timestamp_ns();
        // 1. Index open orders and order history FIRST, before replaying trades
        //    (in case a REST trade omits externalOrderId).
        self.tracker.index_venue_ids(&open);
        self.tracker.index_venue_ids(&history);

        // 2. Replay any missed trades for our market (oldest first).
        trades.sort_by_key(|t| t.id);
        for t in &trades {
            let events = self
                .tracker
                .on_trade_update(t, now)
                .map_err(Interrupt::Failed)?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }

        // 3. Apply open orders and order history to settle every tracked live order.
        let open_ext_ids: HashSet<String> = open.iter().map(|o| o.external_id.clone()).collect();
        for o in &open {
            let events = self
                .tracker
                .on_order_update(o, now)
                .map_err(Interrupt::Failed)?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }
        for o in &history {
            let events = self
                .tracker
                .on_order_update(o, now)
                .map_err(Interrupt::Failed)?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }

        // Settle every tracked live order against the live open-orders snapshot.
        for id in self.tracker.live_order_ids() {
            let still_open = self
                .tracker
                .external_id_for(&id)
                .is_some_and(|ext| open_ext_ids.contains(ext));
            let was_cancel_requested = self.tracker.is_cancel_requested(&id);
            if still_open {
                if was_cancel_requested {
                    // The cancel/replace did not take effect before reconnect; return the order
                    // to Resting so OrderManager does not stay stuck in PendingCancel.
                    self.tracker.revert_cancel_requested(&id);
                    output.emit(Stamp::Local(now).event(OrderEvent::CancelRejected {
                        timestamp: now,
                        internal_order_id: id,
                        reason: RejectReason::VenueError(
                            "order still open after reconnect".to_owned(),
                        ),
                        transaction_hash: None,
                    }));
                }
            } else {
                let was_accepted = self.tracker.is_accepted(&id);
                self.tracker.mark_terminal(&id);
                let event = if was_cancel_requested {
                    OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id: id,
                        transaction_hash: None,
                    }
                } else if !was_accepted {
                    OrderEvent::Rejected {
                        timestamp: now,
                        internal_order_id: id,
                        reason: RejectReason::NotSent(
                            "order absent after reconnect".to_owned(),
                        ),
                        transaction_hash: None,
                    }
                } else {
                    OrderEvent::Expired {
                        timestamp: now,
                        internal_order_id: id,
                        transaction_hash: None,
                    }
                };
                output.emit(Stamp::Local(now).event(event));
            }
        }

        // 4. Reconcile perpetual position against starting_position + filled_net_qty.
        if self.kind == MarketKind::Perp {
            let live_pos = retry_until_or_shutdown(
                deadline,
                "Extended position read",
                rx,
                output,
                "Extended",
                async || rest.fetch_perp_position(market).await,
            )
            .await
            .ok_or(Interrupt::Shutdown)?
            .map_err(Interrupt::Lost)?;
            let expected = self.starting_position + self.tracker.filled_net_qty;
            if (live_pos - expected).abs() > self.units.size_step * 0.5 {
                return Err(Interrupt::Failed(ExecutionError::new(format!(
                    "Extended position mismatch on {market}: venue reports {live_pos}, fills explain {expected}"
                ))));
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct RawAccountWsEnvelope {
    #[serde(rename = "type", default)]
    msg_type: String,
    #[serde(default)]
    data: Value,
}

#[derive(Default, Deserialize)]
struct AccountWsData {
    #[serde(default)]
    orders: Option<Vec<WsOrder>>,
    #[serde(default)]
    trades: Option<Vec<WsTrade>>,
}

async fn run_worker(
    mut state: SessionState,
    mut ws: crate::live_session::Socket,
    mut rx: mpsc::Receiver<WorkerCommand>,
    mut output: WorkerOutput,
) {
    loop {
        let end = run_session(&mut state, &mut ws, &mut rx, &output).await;
        match end {
            SessionEnd::Shutdown => {
                shutdown_cleanup(&state).await;
                return;
            }
            SessionEnd::Fatal { error, .. } => {
                let _ = state.rest.mass_cancel_market(&state.config.market_name).await;
                output.stop(error);
                drain_after_fatal(&mut rx, &output).await;
                return;
            }
            SessionEnd::Disconnected(reason) => {
                let deadline = Instant::now() + RECONNECT_LIMIT;
                let mut backoff = Duration::from_millis(250);
                enum ReconnectResult {
                    Connected(crate::live_session::Socket),
                    Shutdown,
                    Failed(ExecutionError),
                }
                let reconnected = loop {
                    if Instant::now() >= deadline {
                        break ReconnectResult::Failed(ExecutionError::new(format!(
                            "Extended account WS reconnect timed out after {reason}"
                        )));
                    }
                    // Reject any commands arriving while disconnected; exit promptly on shutdown.
                    if drain_commands_during_recovery(&mut rx, &output, "Extended") {
                        break ReconnectResult::Shutdown;
                    }
                    match connect_account_ws(state.config.ws_url(), &state.config.api_key).await {
                        Ok(new_ws) => break ReconnectResult::Connected(new_ws),
                        Err(_) => {
                            let sleep_fut = sleep(backoff);
                            tokio::pin!(sleep_fut);
                            loop {
                                tokio::select! {
                                    biased;
                                    cmd = rx.recv() => match cmd {
                                        Some(cmd) => {
                                            reject_command_during_recovery(cmd, &output, "Extended");
                                        }
                                        None => {
                                            break;
                                        }
                                    },
                                    _ = &mut sleep_fut => break,
                                }
                            }
                            if rx.is_closed() {
                                break ReconnectResult::Shutdown;
                            }
                            backoff = (backoff * 2).min(Duration::from_secs(5));
                        }
                    }
                };
                match reconnected {
                    ReconnectResult::Shutdown => {
                        shutdown_cleanup(&state).await;
                        return;
                    }
                    ReconnectResult::Connected(new_ws) => {
                        ws = new_ws;
                        let err = match state
                            .settle_after_reconnect(&mut rx, &output, deadline)
                            .await
                        {
                            Ok(()) => None,
                            Err(Interrupt::Shutdown) => {
                                shutdown_cleanup(&state).await;
                                return;
                            }
                            Err(Interrupt::Lost(err)) => Some(ExecutionError::new(err)),
                            Err(Interrupt::Failed(err)) => Some(err),
                        };
                        if let Some(err) = err {
                            let _ = state.rest.mass_cancel_market(&state.config.market_name).await;
                            output.stop(err);
                            drain_after_fatal(&mut rx, &output).await;
                            return;
                        }
                        let _ = state.rest.set_deadmanswitch(DMS_COUNTDOWN_SECS).await;
                        // Refuse anything queued during reconnect, settlement, or
                        // dead-man switch re-arm so stale orders never reach `run_session()`.
                        if drain_commands_during_recovery(&mut rx, &output, "Extended") {
                            shutdown_cleanup(&state).await;
                            return;
                        }
                    }
                    ReconnectResult::Failed(err) => {
                        let _ = state.rest.mass_cancel_market(&state.config.market_name).await;
                        output.stop(err);
                        drain_after_fatal(&mut rx, &output).await;
                        return;
                    }
                }
            }
        }
    }
}

async fn shutdown_cleanup(state: &SessionState) {
    if state.tracker.has_live_orders() {
        let _ = state.rest.mass_cancel_market(&state.config.market_name).await;
    }
    let _ = state.rest.set_deadmanswitch(0).await;
}

async fn run_session(
    state: &mut SessionState,
    ws: &mut crate::live_session::Socket,
    rx: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
) -> SessionEnd {
    let mut dms_tick = interval(DMS_REFRESH_INTERVAL);
    dms_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    dms_tick.tick().await; // skip immediate tick 0

    let mut ping_tick = interval(Duration::from_secs(15));
    ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ping_tick.tick().await;

    let mut last_rx = Instant::now();
    const WS_SILENCE_LIMIT: Duration = Duration::from_secs(30);

    loop {
        tokio::select! {
            biased;
            cmd = rx.recv() => {
                match cmd {
                    Some(cmd) => {
                        if let Some(end) = state.handle_command(cmd, output).await {
                            return end;
                        }
                    }
                    None => return SessionEnd::Shutdown,
                }
            }
            frame = ws.next() => {
                last_rx = Instant::now();
                match frame {
                    None => return disconnected("Extended account WS stream ended".to_owned()),
                    Some(Err(err)) => return disconnected(format!("Extended account WS error: {err}")),
                    Some(Ok(Message::Close(f))) => return disconnected(format!("Extended account WS closed: {f:?}")),
                    Some(Ok(Message::Ping(p))) => {
                        if let Err(err) = ws.send(Message::Pong(p)).await {
                            return disconnected(format!("Extended account WS pong failed: {err}"));
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        if let Err(err) = state.handle_ws_text(text.as_str(), output) {
                            return fatal(err);
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        if let Ok(text) = std::str::from_utf8(&bytes)
                            && let Err(err) = state.handle_ws_text(text, output)
                        {
                            return fatal(err);
                        }
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                }
            }
            _ = ping_tick.tick() => {
                if last_rx.elapsed() > WS_SILENCE_LIMIT {
                    return disconnected(format!(
                        "Extended account WS silent for {:?}",
                        last_rx.elapsed()
                    ));
                }
                if let Err(err) = ws.send(Message::Ping(Vec::new().into())).await {
                    return disconnected(format!("Extended account WS ping failed: {err}"));
                }
            }
            _ = dms_tick.tick() => {
                let _ = state.rest.set_deadmanswitch(DMS_COUNTDOWN_SECS).await;
            }
        }
    }
}

async fn drain_after_fatal(rx: &mut mpsc::Receiver<WorkerCommand>, output: &WorkerOutput) {
    while let Some(cmd) = rx.recv().await {
        let ts = now_timestamp_ns();
        output.answered_locally(&cmd);
        output.emit_all(
            cmd.rejected(ts, RejectReason::NotSent("Extended venue fatal".to_owned())),
        );
    }
}

