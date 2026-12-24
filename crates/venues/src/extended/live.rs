//! Extended Exchange live order-entry adapter (`extended-oe` worker thread).
//!
//! Order submission, cancel-replace (`cancelId`), cancel by external ID, and
//! market-scoped `massCancel` go over Extended's private REST API with
//! `X-Api-Key` + SNIP-12 Stark signatures. Real-time order confirmations,
//! fills, fees, and cancellations arrive over Extended's private WebSocket
//! (`GET /stream.extended.exchange/v1/account`).

use super::account::{AccountUpdate, RecoveryUpdates, Snapshot};
use super::orders::{OrderTracker, recovery::Recovery};
use crate::recovery::{Reply, Step};
use super::signing::{OrderSettlementInput, StarkSigner, parse_felt_hex, sign_order};
use super::units::MarketUnits;
use super::{MarketKind, USER_AGENT, instrument_id_for_market};
use crate::live_session::{
    Interrupt, SessionEnd, disconnected, drain_commands_during_recovery, fatal,
    retry_until_or_shutdown, spawn_session_with, wait_poll_commands,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, Side, TimeInForce};
use monte_execution::{
    ExecutionError, OrderEvent, RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::{Instant, interval, timeout};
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
    connect_with_reconnect_limit(config, RECONNECT_LIMIT)
}

pub(super) fn connect_with_reconnect_limit(
    config: ExtendedLiveConfig,
    reconnect_limit: Duration,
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
            let mut tracker = OrderTracker::new(market_info.name, units.size_step);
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

            // 9. Require a working dead-man switch before accepting orders.
            rt.block_on(rest.set_deadmanswitch(DMS_COUNTDOWN_SECS))?;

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
                pending_submit: None,
                next_nonce: initial_nonce(),
                untimed: UntimedRequests::default(),
            };

            Ok((info, run_worker(state, ws, rx, output, reconnect_limit)))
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
    pending_submit: Option<String>,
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
        let (child_ext, parent_ext) = match self.tracker.register_replace(&req) {
            Ok(ids) => ids,
            Err(reason) => {
                self.untimed.not_sent(output, &req.submit.internal_order_id);
                return self.emit_submit_reject(
                    req.submit.internal_order_id,
                    reason,
                    Some(&parent_id),
                    output,
                );
            }
        };
        let Some(parent_ext) = parent_ext else {
            let child_id = req.submit.internal_order_id.clone();
            if let Err(err) = self.tracker.mark_rejected(&child_id) {
                return Some(fatal(err));
            }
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
    ) -> Option<SessionEnd> {
        let ts = now_timestamp_ns();
        if let Err(err) = self.tracker.mark_rejected(&id) {
            return Some(fatal(err));
        }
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
        None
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
            None => match self.tracker.register_submit(&req) {
                Ok(id) => (None, None, id),
                Err(reason) => {
                    self.untimed.not_sent(output, &req.internal_order_id);
                    return self.emit_submit_reject(req.internal_order_id, reason, None, output);
                }
            },
        };
        let id = req.internal_order_id.clone();

        let price_str = match self.units.format_price(req.price) {
            Ok(p) => p,
            Err(reason) => {
                self.untimed.not_sent(output, &id);
                return self.emit_submit_reject(id, reason, parent_id.as_ref(), output);
            }
        };
        let qty_str = match self.units.format_qty(req.quantity, req.price) {
            Ok(q) => q,
            Err(reason) => {
                self.untimed.not_sent(output, &id);
                return self.emit_submit_reject(id, reason, parent_id.as_ref(), output);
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
                return self.emit_submit_reject(
                    id,
                    RejectReason::InvalidOrder(format!("Extended signing failed: {err}")),
                    parent_id.as_ref(),
                    output,
                );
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

        let reason = match res {
            Ok((status, text))
                if status >= 500
                    || (status != 429 && serde_json::from_str::<ApiEnvelope<Value>>(&text).is_err()) =>
            {
                format!("Extended submit HTTP {status}: outcome unknown")
            }
            Ok((status, text)) => {
                if let Some(reason) = parse_rest_reject(status, &text, is_replace, false) {
                    return self.emit_submit_reject(id, reason, parent_id.as_ref(), output);
                }
                if let Ok(env) = serde_json::from_str::<ApiEnvelope<PlaceOrderData>>(&text)
                    && let Some(data) = env.data
                {
                    self.tracker.record_venue_id(&id, data.id);
                    return None;
                }
                "Extended submit missing order ID".to_owned()
            }
            Err(err) => format!("Extended order submit transport error (outcome unknown): {err}"),
        };
        self.pending_submit = Some(ext_id);
        Some(disconnected(reason))
    }

    fn handle_ws_text(&mut self, text: &str, output: &WorkerOutput) -> Result<(), ExecutionError> {
        AccountUpdate::parse(text)?.apply(&mut self.tracker, output)
    }

    async fn recover(
        &mut self,
        original: crate::live_session::Socket,
        rx: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
        reason: &str,
        deadline: Instant,
    ) -> Result<crate::live_session::Socket, Interrupt> {
        let mut updates = RecoveryUpdates::default();
        updates
            .drain_original(original)
            .map_err(Interrupt::Failed)?;
        let rest = self.rest.clone();
        // An uncertain placement can land after the original countdown.
        let mut refresh = self
            .pending_submit
            .as_ref()
            .map(|_| interval(DMS_REFRESH_INTERVAL));
        if let Some(timer) = &mut refresh {
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        }
        let mut recovery = Recovery::start(
            &self.tracker, self.starting_position + self.tracker.filled_net_qty, deadline,
        ).map_err(Interrupt::Failed)?;
        let mut socket = None;
        while let Some(step) = recovery.episode.step {
            if step == Step::Connect {
                socket = with_switch_refresh(&rest, &mut refresh, None, async {
                    retry_until_or_shutdown(
                        deadline,
                        "Extended account WS reconnect",
                        rx,
                        output,
                        "Extended",
                        || connect_account_ws(self.config.ws_url(), &self.config.api_key),
                    )
                    .await
                    .ok_or(Interrupt::Shutdown)?
                    .map_err(|err| Interrupt::Lost(format!("Extended reconnect after {reason}: {err}")))
                }).await?;
                recovery.reply(Reply::Connected, &mut self.tracker, output).map_err(Interrupt::Failed)?;
                continue;
            }

            let ws = socket.as_mut().ok_or_else(|| Interrupt::Lost("missing recovery socket".into()))?;
            match step {
                Step::Connect => unreachable!(),
                Step::Read => {
                    let read = self.read_snapshot(rx, output, deadline);
                    let Some(snapshot) = with_switch_refresh(
                        &rest, &mut refresh, Some((&mut updates, ws)), read,
                    ).await? else {
                        recovery.episode.lost().map_err(Interrupt::Failed)?;
                        continue;
                    };
                    recovery.reconcile(&mut self.tracker, snapshot, &mut updates, output)
                        .map_err(Interrupt::Failed)?;
                }
                Step::Position => {
                    // Spot has no position endpoint. Cross-check the session's
                    // signed fills against the integer ledger instead.
                    let position = if self.kind == MarketKind::Perp {
                        let read = self.read_position(rx, output, deadline);
                        let Some(position) = with_switch_refresh(
                            &rest, &mut refresh, Some((&mut updates, ws)), read,
                        ).await? else {
                            recovery.episode.lost().map_err(Interrupt::Failed)?;
                            continue;
                        };
                        position
                    } else {
                        self.starting_position + self.tracker.filled_net_qty
                    };
                    if !updates.is_empty() {
                        recovery.episode.invalidate().map_err(Interrupt::Failed)?;
                        continue;
                    }
                    recovery.position(position, &mut self.tracker, output).map_err(Interrupt::Failed)?;
                }
                Step::Arm => {
                    let arm = async {
                        rest.set_deadmanswitch(DMS_COUNTDOWN_SECS).await
                            .map_err(|err| Interrupt::Lost(format!("Extended re-arm failed: {err}")))
                    };
                    if updates.monitor(ws, arm).await?.is_none() {
                        recovery.episode.lost().map_err(Interrupt::Failed)?;
                        continue;
                    }
                    if !updates.is_empty() {
                        recovery.episode.invalidate().map_err(Interrupt::Failed)?;
                        continue;
                    }
                    recovery.reply(Reply::Armed, &mut self.tracker, output).map_err(Interrupt::Failed)?;
                }
                Step::Drain => {
                    if drain_commands_during_recovery(rx, output, "Extended") {
                        return Err(Interrupt::Shutdown);
                    }
                    recovery.reply(Reply::Drained, &mut self.tracker, output).map_err(Interrupt::Failed)?;
                }
            }
            if recovery.episode.step == Some(Step::Read) {
                let delay = wait_poll_commands(Duration::from_millis(250), rx, output, "Extended");
                if updates.monitor(ws, delay).await?.is_none() {
                    recovery.episode.lost().map_err(Interrupt::Failed)?;
                }
            }
        }
        self.pending_submit = None;
        socket.ok_or_else(|| Interrupt::Lost("missing recovery socket".into()))
    }

    async fn read_snapshot(
        &mut self,
        rx: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
        deadline: Instant,
    ) -> Result<Snapshot, Interrupt> {
        let rest = &self.rest;
        let market = self.config.market_name.as_str();
        retry_until_or_shutdown(
            deadline,
            "Extended order and trade reads",
            rx,
            output,
            "Extended",
            async || {
                // Validate each snapshot before another read can fail or retry.
                let open = rest.fetch_open_orders(Some(market)).await?;
                let open = match self.tracker.remember_open(open) {
                    Ok(open) => open,
                    Err(err) => return Ok(Err(err)),
                };
                let history = rest.fetch_order_history(market).await?;
                if let Err(err) = self.tracker.remember_reports(history) {
                    return Ok(Err(err));
                }
                Ok(Ok(Snapshot {
                    open,
                    trades: rest.fetch_trades(market).await?,
                }))
            },
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(Interrupt::Lost)?
        .map_err(Interrupt::Failed)
    }

    async fn read_position(
        &self,
        rx: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
        deadline: Instant,
    ) -> Result<f64, Interrupt> {
        retry_until_or_shutdown(
            deadline,
            "Extended position read",
            rx,
            output,
            "Extended",
            || self.rest.fetch_perp_position(&self.config.market_name),
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(Interrupt::Lost)
    }
}

async fn refresh_switch(rest: &RestClient) -> Result<(), Interrupt> {
    rest.set_deadmanswitch(DMS_COUNTDOWN_SECS).await.map_err(|err| {
        Interrupt::Lost(format!("Extended recovery switch refresh failed: {err}"))
    })
}

async fn with_switch_refresh<T>(
    rest: &RestClient,
    refresh: &mut Option<tokio::time::Interval>,
    stream: Option<(&mut RecoveryUpdates, &mut crate::live_session::Socket)>,
    operation: impl Future<Output = Result<T, Interrupt>>,
) -> Result<Option<T>, Interrupt> {
    // Monitor account events throughout the HTTP request. Fatal events can
    // interrupt it, but ordinary socket loss must not consume a refresh tick
    // without checking the result. Keep ownership outside the monitored read.
    let mut in_flight = None;
    let read = async {
        let Some(timer) = refresh else {
            return operation.await;
        };
        tokio::pin!(operation);
        loop {
            tokio::select! {
                biased;
                result = &mut operation => return result,
                _ = timer.tick() => {
                    in_flight.insert(Box::pin(refresh_switch(rest))).await?;
                    in_flight = None;
                }
            }
        }
    };
    let Some((updates, socket)) = stream else {
        return read.await.map(Some);
    };
    let result = updates.monitor(socket, read).await?;
    if let Some(request) = in_flight {
        request.await?;
    }
    Ok(result)
}

async fn before_recovery_deadline<T>(
    deadline: Instant,
    reason: &str,
    recovery: impl Future<Output = Result<T, Interrupt>>,
) -> Result<T, Interrupt> {
    // timeout_at polls the inner future first when both become ready together.
    match tokio::time::timeout_at(deadline, recovery).await {
        Ok(Err(err)) => Err(err),
        Ok(Ok(value)) if Instant::now() < deadline => Ok(value),
        _ => Err(Interrupt::Lost(format!("Extended recovery timed out after {reason}"))),
    }
}

#[tokio::test(start_paused = true)]
async fn ready_rearm_at_deadline_cannot_resume_trading() {
    let deadline = Instant::now() + Duration::from_secs(60);
    let result = before_recovery_deadline(deadline, "disconnect", async {
        tokio::time::sleep_until(deadline).await;
        Ok(())
    }).await;
    assert!(matches!(result, Err(Interrupt::Lost(_))));
}

async fn run_worker(
    mut state: SessionState,
    mut ws: crate::live_session::Socket,
    mut rx: mpsc::Receiver<WorkerCommand>,
    mut output: WorkerOutput,
    reconnect_limit: Duration,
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
                // The retry helpers bound retry starts. Also bound in-flight
                // reads, switch refreshes and the final re-arm.
                let deadline = Instant::now() + reconnect_limit;
                // Keep the nested socket and HTTP futures off the worker stack.
                let recovery = Box::pin(state.recover(ws, &mut rx, &output, &reason, deadline));
                let result = before_recovery_deadline(deadline, &reason, recovery).await;
                ws = match result {
                    Ok(socket) => socket,
                    Err(failure) => {
                        let error = match failure {
                            Interrupt::Lost(err) => ExecutionError::new(err),
                            Interrupt::Failed(err) => err,
                            Interrupt::Shutdown => {
                                shutdown_cleanup(&state).await;
                                return;
                            }
                        };
                        let _ = state.rest.mass_cancel_market(&state.config.market_name).await;
                        output.stop(error);
                        drain_after_fatal(&mut rx, &output).await;
                        return;
                    }
                };
            }
        }
    }
}

async fn shutdown_cleanup(state: &SessionState) {
    if state.tracker.has_live_orders()
        && let Err(err) = state.rest.mass_cancel_market(&state.config.market_name).await
    {
        eprintln!("Extended shutdown cancel failed, leaving switch armed: {err}");
        return;
    }
    if state.pending_submit.is_some() {
        return;
    }
    // The switch covers the account. Only disarm on a confirmed empty account.
    match state.rest.fetch_open_orders(None).await {
        Ok(open) if open.is_empty() => {
            if let Err(err) = state.rest.set_deadmanswitch(0).await {
                eprintln!("Extended switch disarm failed: {err}");
            }
        }
        _ => eprintln!("Extended open orders may remain, leaving switch armed"),
    }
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
            // Refresh before draining more commands so a busy queue cannot
            // let the venue-side countdown expire.
            _ = dms_tick.tick() => {
                if let Err(err) = state.rest.set_deadmanswitch(DMS_COUNTDOWN_SECS).await {
                    return fatal(ExecutionError::new(format!("Extended switch refresh failed: {err}")));
                }
            }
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

