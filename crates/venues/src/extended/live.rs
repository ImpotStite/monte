//! Extended Exchange live order-entry adapter (`extended-oe` worker thread).
//!
//! Order submission, cancel-replace (`cancelId`), cancel by external ID, and
//! market-scoped `massCancel` go over Extended's private REST API with
//! `X-Api-Key` + SNIP-12 Stark signatures. Real-time order confirmations,
//! fills, fees, and cancellations arrive over Extended's private WebSocket
//! (`GET /stream.extended.exchange/v1/account`).
//!
//! Requests go out concurrently, in the order `requests` allows, while the
//! session keeps reading account events. An event can therefore arrive before
//! the reply to the request that caused it.

use super::account::{AccountUpdate, RecoveryUpdates, Snapshot};
use super::budget::{DEFAULT_REQUESTS_PER_MINUTE, RequestBudget};
use super::orders::WsTrade;
use super::orders::{OrderTracker, recovery::Recovery};
use super::requests::{Queued, next_ready, places_order};
use super::signing::{OrderSettlementInput, StarkSigner, parse_felt_hex, sign_order};
use super::switch::{Switch, SwitchTimings};
use super::units::MarketUnits;
use super::{MarketKind, USER_AGENT, instrument_id_for_market};
use crate::events::Attempt;
use crate::live_session::{
    Interrupt, SessionEnd, disconnected, drain_commands_during_recovery, fatal,
    retry_until_or_shutdown, spawn_session_with, wait_poll_commands,
};
use crate::recovery::{Reply, Step};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId, Side, TimeInForce, Timestamp};
use monte_execution::{
    ExecutionError, OrderEvent, RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, interval, timeout};
use tokio_tungstenite::tungstenite::{
    Message,
    client::IntoClientRequest,
    http::{HeaderName, HeaderValue},
};

const STARTUP_LIMIT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const RECONNECT_LIMIT: Duration = Duration::from_secs(60);
pub(super) const DMS_COUNTDOWN_SECS: u64 = 30;
/// During recovery. While trading, `Switch` paces the refreshes.
const DMS_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
/// Extended holds an order without post-only for about 100 ms after answering
/// it, so a mass cancel sent sooner can miss it.
const ORDER_HOLD: Duration = Duration::from_millis(250);
/// How long a fatal error's cancel may take before the error is reported.
const FATAL_CANCEL_WAIT: Duration = Duration::from_secs(1);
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
    /// Extended's request limit for this process; `None` for the default.
    pub max_requests_per_minute: Option<u32>,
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

use super::rest::{
    ApiEnvelope, PlaceOrderData, RestClient, parse_rest_reject, select_max_fee_rate,
};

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
    connect_with_limits(config, RECONNECT_LIMIT, SwitchTimings::default())
}

pub(super) fn connect_with_limits(
    config: ExtendedLiveConfig,
    reconnect_limit: Duration,
    switch_timings: SwitchTimings,
) -> Result<(WorkerVenue, ExtendedStartupInfo), ExecutionError> {
    let (tx, rx) = mpsc::channel::<WorkerCommand>(COMMAND_CAPACITY);
    spawn_session_with(
        "Extended",
        "extended-oe",
        tx,
        STARTUP_LIMIT,
        move |rt, output| {
            let signer = StarkSigner::from_hex(&config.stark_private_key)?;
            let rest = RestClient::new(
                config.rest_url(),
                &config.api_key,
                RequestBudget::new(
                    config
                        .max_requests_per_minute
                        .unwrap_or(DEFAULT_REQUESTS_PER_MINUTE),
                ),
            )?;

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
            let armed_at = Instant::now();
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
                switch: Switch::new(switch_timings, armed_at),
                queue: VecDeque::new(),
                in_flight: Vec::new(),
                replies: JoinSet::new(),
                next_request: 0,
                last_order_at: None,
                outcome_unknown: false,
                held_trades: Vec::new(),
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

/// A request sent but not answered.
struct InFlight {
    request: u64,
    command: WorkerCommand,
    /// Of the orders it cancels, those that were active when it went out.
    cancelling: Vec<InternalOrderId>,
}

/// A fill whose order is unknown.
struct HeldTrade {
    trade: WsTrade,
    /// Only a request numbered below this went out before the fill arrived,
    /// so only such a request can own it.
    sent_before: u64,
}

struct RestReply {
    request: u64,
    started: Timestamp,
    result: Result<(u16, String), String>,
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
    switch: Switch,
    /// Taken from the strategy but not sent.
    queue: VecDeque<Queued>,
    in_flight: Vec<InFlight>,
    replies: JoinSet<RestReply>,
    next_request: u64,
    /// When an order or modify last went out or was answered.
    last_order_at: Option<Instant>,
    /// Whether any submit ended without saying if it placed its order. The
    /// tracker knows which orders are unsettled.
    outcome_unknown: bool,
    /// Kept while a submit that could own them is unanswered.
    held_trades: Vec<HeldTrade>,
    next_nonce: u64,
    /// Covers `in_flight` only: a queued request keeps its own receive time,
    /// so one order never has two entries.
    untimed: UntimedRequests,
}

impl SessionState {
    fn take_nonce(&mut self) -> u64 {
        let n = self.next_nonce;
        self.next_nonce = if n >= (1u64 << 31) - 1 { 1 } else { n + 1 };
        n
    }

    /// Send `queued`, or refuse it locally.
    fn start(&mut self, queued: Queued, output: &WorkerOutput) -> Result<(), SessionEnd> {
        let Queued { command, received } = queued;
        for id in command.internal_order_ids() {
            self.untimed.take_id(id.clone(), received);
        }
        match &command {
            WorkerCommand::Submit(req) => {
                let Some(payload) = self.prepare_submit(req, None, output)? else {
                    return Ok(());
                };
                let reply = self.rest.post_raw("/api/v1/user/order", &payload);
                self.send(command, reply);
            }
            WorkerCommand::Replace(req) => {
                let Some(payload) = self.prepare_replace(req, output)? else {
                    return Ok(());
                };
                let reply = self.rest.post_raw("/api/v1/user/order", &payload);
                self.send(command, reply);
            }
            WorkerCommand::Cancel(req) => {
                let id = &req.internal_order_id;
                let Some(ext_id) = self.tracker.external_id_for(id) else {
                    self.untimed.not_sent(output, id);
                    output.emit(OrderEvent::CancelRejected {
                        timestamp: now_timestamp_ns(),
                        internal_order_id: id.clone(),
                        reason: RejectReason::OrderNotLive("unknown Extended order".to_owned()),
                        transaction_hash: None,
                    });
                    return Ok(());
                };
                let path = format!("/api/v1/user/order?externalId={ext_id}");
                let reply = self.rest.delete_raw(&path);
                self.send(command, reply);
            }
            // A mass cancel can also close a parent whose replace just
            // failed. Only the requested orders expect CancelAccepted.
            WorkerCommand::CancelAll(_) => {
                let reply = self.rest.post_raw(
                    "/api/v1/user/order/massCancel",
                    &json!({ "markets": [&self.config.market_name] }),
                );
                self.send(command, reply);
            }
        }
        Ok(())
    }

    /// Run `reply` beside the session, which takes its result from `replies`.
    fn send(
        &mut self,
        command: WorkerCommand,
        reply: impl Future<Output = Result<(u16, String), String>> + Send + 'static,
    ) {
        let targets = match &command {
            WorkerCommand::Submit(_) => vec![],
            WorkerCommand::Replace(req) => vec![&req.cancel.internal_order_id],
            WorkerCommand::Cancel(_) | WorkerCommand::CancelAll(_) => command.internal_order_ids(),
        };
        let mut cancelling = Vec::new();
        for id in targets {
            if self.tracker.is_active(id) {
                cancelling.push(id.clone());
            }
            self.tracker.mark_cancel_requested(id);
        }
        if places_order(&command) {
            self.last_order_at = Some(Instant::now());
        }
        let request = self.next_request;
        self.next_request += 1;
        self.in_flight.push(InFlight {
            request,
            command,
            cancelling,
        });
        self.replies.spawn(async move {
            let started = now_timestamp_ns();
            let result = reply.await;
            RestReply {
                request,
                started,
                result,
            }
        });
    }

    /// Settle an answered request. An account event may have settled it
    /// already, in which case the reply adds nothing.
    fn finish(&mut self, reply: RestReply, output: &WorkerOutput) -> Result<(), SessionEnd> {
        let at = self
            .in_flight
            .iter()
            .position(|sent| sent.request == reply.request)
            .expect("a reply to a request in flight");
        let sent = self.in_flight.remove(at);
        if places_order(&sent.command) {
            self.last_order_at = Some(Instant::now());
        }
        self.untimed.sent(
            output,
            sent.command.internal_order_ids(),
            reply.started,
            // The HTTP client returns only with the response, so nothing
            // measures when the request was written.
            None,
        );
        match &sent.command {
            WorkerCommand::Submit(req) => {
                self.finish_order(&req.internal_order_id, None, &sent, reply.result, output)?;
            }
            WorkerCommand::Replace(req) => self.finish_order(
                &req.submit.internal_order_id,
                Some(&req.cancel.internal_order_id),
                &sent,
                reply.result,
                output,
            )?,
            WorkerCommand::Cancel(_) | WorkerCommand::CancelAll(_) => {
                self.finish_cancel(&sent, reply.result, output)?;
            }
        }
        // The reply may have named the order of a held fill, or been the last
        // that could.
        self.apply_held_trades(output).map_err(fatal)
    }

    fn finish_cancel(
        &mut self,
        sent: &InFlight,
        result: Result<(u16, String), String>,
        output: &WorkerOutput,
    ) -> Result<(), SessionEnd> {
        let ids = sent.command.internal_order_ids();
        let (status, text) = match result {
            Ok(reply) => reply,
            Err(_)
                if !sent.cancelling.is_empty()
                    && !sent.cancelling.iter().any(|id| self.tracker.is_active(id)) =>
            {
                return Ok(());
            }
            Err(err) => {
                return Err(disconnected(format!(
                    "ambiguous Extended cancel transport error: {err}"
                )));
            }
        };
        let Some(reason) = parse_rest_reject(status, &text, false, true) else {
            return Ok(());
        };
        let timestamp = now_timestamp_ns();
        let mut events = Vec::new();
        for id in ids {
            if self.ended_in_flight(sent, id) {
                continue;
            }
            self.tracker.revert_cancel_requested(id);
            events.push(OrderEvent::CancelRejected {
                timestamp,
                internal_order_id: id.clone(),
                reason: reason.clone(),
                transaction_hash: None,
            });
        }
        output.emit_all(events);
        Ok(())
    }

    /// Whether `id` ended while `sent`, which cancels it, was in flight. The
    /// event that ended it already answered the cancel.
    fn ended_in_flight(&self, sent: &InFlight, id: &InternalOrderId) -> bool {
        sent.cancelling.contains(id) && !self.tracker.is_active(id)
    }

    /// The body of a modify, or `None` if it was refused locally.
    fn prepare_replace(
        &mut self,
        req: &ReplaceOrderRequest,
        output: &WorkerOutput,
    ) -> Result<Option<Value>, SessionEnd> {
        let child = &req.submit.internal_order_id;
        let parent = &req.cancel.internal_order_id;
        match self.tracker.register_replace(req) {
            Ok((child_ext, Some(parent_ext))) => {
                self.prepare_submit(&req.submit, Some((parent, parent_ext, child_ext)), output)
            }
            Ok((_, None)) => {
                self.untimed.not_sent(output, child);
                self.emit_submit_reject(child, RejectReason::ReplacedOrderGone, None, output)?;
                Ok(None)
            }
            Err(reason) => {
                self.untimed.not_sent(output, child);
                self.emit_submit_reject(child, reason, Some(parent), output)?;
                Ok(None)
            }
        }
    }

    /// Reject the order `id`. `parent` is the order it was to replace, if
    /// that needs to hear that it still rests.
    fn emit_submit_reject(
        &mut self,
        id: &InternalOrderId,
        reason: RejectReason,
        parent: Option<&InternalOrderId>,
        output: &WorkerOutput,
    ) -> Result<(), SessionEnd> {
        let ts = now_timestamp_ns();
        self.tracker.mark_rejected(id).map_err(fatal)?;
        if let Some(parent_id) = parent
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
            internal_order_id: id.clone(),
            reason,
            transaction_hash: None,
        });
        Ok(())
    }

    /// The signed body of a new order, or `None` if it was refused locally.
    /// `replace` is the parent, its external ID, and the new order's.
    fn prepare_submit(
        &mut self,
        req: &SubmitOrderRequest,
        replace: Option<(&InternalOrderId, String, String)>,
        output: &WorkerOutput,
    ) -> Result<Option<Value>, SessionEnd> {
        let parent = replace.as_ref().map(|(parent, ..)| *parent);
        match self.submit_body(req, replace) {
            Ok(body) => Ok(Some(body)),
            Err(reason) => {
                self.untimed.not_sent(output, &req.internal_order_id);
                self.emit_submit_reject(&req.internal_order_id, reason, parent, output)?;
                Ok(None)
            }
        }
    }

    fn submit_body(
        &mut self,
        req: &SubmitOrderRequest,
        replace: Option<(&InternalOrderId, String, String)>,
    ) -> Result<Value, RejectReason> {
        let (cancel_ext_id, ext_id) = match replace {
            Some((_, parent_ext, child_ext)) => (Some(parent_ext), child_ext),
            None => (None, self.tracker.register_submit(req)?),
        };
        let price_str = self.units.format_price(req.price)?;
        let qty_str = self.units.format_qty(req.quantity, req.price)?;
        if !self.rest.budget.allows_order() {
            return Err(RejectReason::RateLimited(
                "Extended request budget for orders used up".to_owned(),
            ));
        }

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

        let signed = sign_order(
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
        )
        .map_err(|err| RejectReason::InvalidOrder(format!("Extended signing failed: {err}")))?;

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
        Ok(payload)
    }

    fn finish_order(
        &mut self,
        id: &InternalOrderId,
        parent: Option<&InternalOrderId>,
        sent: &InFlight,
        result: Result<(u16, String), String>,
        output: &WorkerOutput,
    ) -> Result<(), SessionEnd> {
        let unknown = match result {
            Ok((status, text))
                if status >= 500
                    || (status != 429
                        && serde_json::from_str::<ApiEnvelope<Value>>(&text).is_err()) =>
            {
                format!("Extended submit HTTP {status}: outcome unknown")
            }
            Ok((status, text)) => {
                if let Some(reason) = parse_rest_reject(status, &text, parent.is_some(), false) {
                    if !self.tracker.is_unanswered(id) {
                        eprintln!(
                            "Extended refused {id}, already reported by the account stream: {reason:?}"
                        );
                        return Ok(());
                    }
                    let parent = parent.filter(|parent| !self.ended_in_flight(sent, parent));
                    return self.emit_submit_reject(id, reason, parent, output);
                }
                if let Ok(env) = serde_json::from_str::<ApiEnvelope<PlaceOrderData>>(&text)
                    && let Some(data) = env.data
                {
                    return self.tracker.record_venue_id(id, data.id).map_err(fatal);
                }
                "Extended submit missing order ID".to_owned()
            }
            Err(err) => format!("Extended order submit transport error (outcome unknown): {err}"),
        };
        // An account event may already have settled what the reply does not.
        if !self.tracker.is_unanswered(id) {
            return Ok(());
        }
        self.outcome_unknown = true;
        Err(disconnected(unknown))
    }

    fn handle_ws_text(&mut self, text: &str, output: &WorkerOutput) -> Result<(), ExecutionError> {
        let trades = AccountUpdate::parse(text)?.apply_orders(&mut self.tracker, output)?;
        let sent_before = self.next_request;
        self.held_trades.extend(
            trades
                .into_iter()
                .map(|trade| HeldTrade { trade, sent_before }),
        );
        self.apply_held_trades(output)
    }

    /// Apply the trades received, except a fill that may belong to a submit
    /// still unanswered. Any other fill of an unknown order is fatal.
    fn apply_held_trades(&mut self, output: &WorkerOutput) -> Result<(), ExecutionError> {
        let mut trades = std::mem::take(&mut self.held_trades);
        // A fill that names its order also identifies any that do not.
        trades.sort_by_key(|held| self.tracker.cannot_place(&held.trade));
        for HeldTrade { trade, sent_before } in trades {
            let may_be_ours = self.outcome_unknown
                || self
                    .in_flight
                    .iter()
                    .any(|sent| sent.request < sent_before && places_order(&sent.command));
            if may_be_ours && self.tracker.cannot_place(&trade) {
                self.held_trades.push(HeldTrade { trade, sent_before });
                continue;
            }
            let events = self.tracker.on_trade_update(&trade, now_timestamp_ns())?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }
        Ok(())
    }

    /// Refuse every unsent request now, but time it only when `untimed` is
    /// drained: timings are matched to an order's requests oldest first, and
    /// an earlier request for the same order may still be in flight.
    fn refuse_queue(&mut self, reason: &RejectReason, output: &WorkerOutput) {
        for Queued { command, received } in std::mem::take(&mut self.queue) {
            for id in command.internal_order_ids() {
                self.untimed.take_id(id.clone(), received);
            }
            output.emit_all(command.rejected(now_timestamp_ns(), reason.clone()));
        }
    }

    fn orders_in_flight(&self) -> bool {
        self.in_flight
            .iter()
            .any(|sent| places_order(&sent.command))
    }

    async fn mass_cancel(&self) -> Result<(), String> {
        self.rest.mass_cancel_market(&self.config.market_name).await
    }

    /// Wait until Extended has booked every order it has answered.
    async fn wait_out_order_hold(&self) {
        if let Some(sent_at) = self.last_order_at {
            tokio::time::sleep_until(sent_at + ORDER_HOLD).await;
        }
    }

    async fn recover(
        &mut self,
        original: crate::live_session::Socket,
        rx: &mut mpsc::Receiver<WorkerCommand>,
        output: &WorkerOutput,
        reason: &str,
        deadline: Instant,
    ) -> Result<crate::live_session::Socket, Interrupt> {
        let mut updates = RecoveryUpdates {
            trades: std::mem::take(&mut self.held_trades)
                .into_iter()
                .map(|held| held.trade)
                .collect(),
            ..Default::default()
        };
        updates
            .drain_original(original)
            .map_err(Interrupt::Failed)?;
        let rest = self.rest.clone();
        // An uncertain placement can land after the original countdown.
        let mut refresh = self.outcome_unknown.then(|| interval(DMS_REFRESH_INTERVAL));
        if let Some(timer) = &mut refresh {
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        }
        let mut recovery = Recovery::start(
            &self.tracker,
            self.starting_position + self.tracker.filled_net_qty,
            deadline,
        )
        .map_err(Interrupt::Failed)?;
        let mut socket = None;
        while let Some(step) = recovery.episode.step {
            if step == Step::Connect {
                socket = with_switch_refresh(&rest, &mut refresh, None, async {
                    retry_until_or_shutdown(
                        deadline,
                        Attempt::Reconnect("Extended"),
                        rx,
                        output,
                        "Extended",
                        || connect_account_ws(self.config.ws_url(), &self.config.api_key),
                    )
                    .await
                    .ok_or(Interrupt::Shutdown)?
                    .map_err(|err| {
                        Interrupt::Lost(format!("Extended reconnect after {reason}: {err}"))
                    })
                })
                .await?;
                recovery
                    .reply(Reply::Connected, &mut self.tracker, output)
                    .map_err(Interrupt::Failed)?;
                continue;
            }

            let ws = socket
                .as_mut()
                .ok_or_else(|| Interrupt::Lost("missing recovery socket".into()))?;
            match step {
                Step::Connect => unreachable!(),
                Step::Read => {
                    let read = self.read_snapshot(rx, output, deadline);
                    let Some(snapshot) =
                        with_switch_refresh(&rest, &mut refresh, Some((&mut updates, ws)), read)
                            .await?
                    else {
                        recovery.episode.lost().map_err(Interrupt::Failed)?;
                        continue;
                    };
                    recovery
                        .reconcile(&mut self.tracker, snapshot, &mut updates, output)
                        .map_err(Interrupt::Failed)?;
                }
                Step::Position => {
                    // Spot has no position endpoint. Cross-check the session's
                    // signed fills against the integer ledger instead.
                    let position = if self.kind == MarketKind::Perp {
                        let read = self.read_position(rx, output, deadline);
                        let Some(position) = with_switch_refresh(
                            &rest,
                            &mut refresh,
                            Some((&mut updates, ws)),
                            read,
                        )
                        .await?
                        else {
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
                    recovery
                        .position(position, &mut self.tracker, output)
                        .map_err(Interrupt::Failed)?;
                }
                Step::Arm => {
                    let armed_at = Instant::now();
                    let arm = async {
                        rest.set_deadmanswitch(DMS_COUNTDOWN_SECS)
                            .await
                            .map_err(|err| {
                                Interrupt::Lost(format!("Extended re-arm failed: {err}"))
                            })
                    };
                    if updates.monitor(ws, arm).await?.is_none() {
                        recovery.episode.lost().map_err(Interrupt::Failed)?;
                        continue;
                    }
                    if !updates.is_empty() {
                        recovery.episode.invalidate().map_err(Interrupt::Failed)?;
                        continue;
                    }
                    self.switch.armed(armed_at);
                    recovery
                        .reply(Reply::Armed, &mut self.tracker, output)
                        .map_err(Interrupt::Failed)?;
                }
                Step::Drain => {
                    if drain_commands_during_recovery(rx, output, "Extended") {
                        return Err(Interrupt::Shutdown);
                    }
                    recovery
                        .reply(Reply::Drained, &mut self.tracker, output)
                        .map_err(Interrupt::Failed)?;
                }
            }
            if recovery.episode.step == Some(Step::Read) {
                let delay = wait_poll_commands(Duration::from_millis(250), rx, output, "Extended");
                if updates.monitor(ws, delay).await?.is_none() {
                    recovery.episode.lost().map_err(Interrupt::Failed)?;
                }
            }
        }
        self.outcome_unknown = false;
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
            Attempt::Recover("Extended", "reads"),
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
            Attempt::Recover("Extended", "position"),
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
    rest.set_deadmanswitch(DMS_COUNTDOWN_SECS)
        .await
        .map_err(|err| Interrupt::Lost(format!("Extended recovery switch refresh failed: {err}")))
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
        _ => Err(Interrupt::Lost(format!(
            "Extended recovery timed out after {reason}"
        ))),
    }
}

#[tokio::test(start_paused = true)]
async fn ready_rearm_at_deadline_cannot_resume_trading() {
    let deadline = Instant::now() + Duration::from_secs(60);
    let result = before_recovery_deadline(deadline, "disconnect", async {
        tokio::time::sleep_until(deadline).await;
        Ok(())
    })
    .await;
    assert!(matches!(result, Err(Interrupt::Lost(_))));
}

async fn run_worker(
    mut state: SessionState,
    mut ws: crate::live_session::Socket,
    mut rx: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    reconnect_limit: Duration,
) {
    loop {
        let end = run_session(&mut state, &mut ws, &mut rx, &output).await;
        match end {
            SessionEnd::Shutdown => {
                shutdown_cleanup(&mut state).await;
                return;
            }
            SessionEnd::Fatal { error, .. } => {
                stop_after_fatal(state, rx, output, error).await;
                return;
            }
            SessionEnd::Disconnected(reason) => {
                crate::events::connection_dropped(super::VENUE, &reason);
                // The retry helpers bound retry starts. Also bound in-flight
                // reads, switch refreshes and the final re-arm.
                let deadline = Instant::now() + reconnect_limit;
                // Keep the nested socket and HTTP futures off the worker stack.
                let recovery = Box::pin(state.recover(ws, &mut rx, &output, &reason, deadline));
                let result = before_recovery_deadline(deadline, &reason, recovery).await;
                ws = match result {
                    Ok(socket) => {
                        crate::events::connection_restored(super::VENUE);
                        socket
                    }
                    Err(failure) => {
                        let error = match failure {
                            Interrupt::Lost(err) => ExecutionError::new(err),
                            Interrupt::Failed(err) => err,
                            Interrupt::Shutdown => {
                                shutdown_cleanup(&mut state).await;
                                return;
                            }
                        };
                        stop_after_fatal(state, rx, output, error).await;
                        return;
                    }
                };
            }
        }
    }
}

/// Cancel at once, then again if an order could have landed after the first
/// cancel. A first cancel that hangs delays neither `error` nor the second by
/// more than `FATAL_CANCEL_WAIT`. The switch stays armed as a backstop.
async fn stop_after_fatal(
    mut state: SessionState,
    mut rx: mpsc::Receiver<WorkerCommand>,
    mut output: WorkerOutput,
    error: ExecutionError,
) {
    let may_land = state.orders_in_flight()
        || state
            .last_order_at
            .is_some_and(|at| at.elapsed() < ORDER_HOLD);
    let (rest, market) = (state.rest.clone(), state.config.market_name.clone());
    let mut first_cancel = tokio::spawn(async move {
        if let Err(err) = rest.mass_cancel_market(&market).await {
            if may_land {
                crate::events::order_cancel_failed(Some(super::VENUE), None, &err)
            } else {
                crate::events::order_left_resting(super::VENUE, &err)
            };
        }
    });
    let finished = timeout(FATAL_CANCEL_WAIT, &mut first_cancel).await.is_ok();
    output.stop(error);
    state.refuse_queue(&not_sent_after_fatal(), &output);
    while let Some(reply) = state.replies.join_next().await {
        if let Ok(reply) = reply {
            // The session has ended, whatever the reply says.
            let _ = state.finish(reply, &output);
        }
    }
    state.untimed.drain(&output);
    if may_land {
        state.wait_out_order_hold().await;
        if let Err(err) = state.mass_cancel().await {
            crate::events::order_left_resting(super::VENUE, &err);
        }
    }
    if !finished {
        let _ = first_cancel.await;
    }
    drain_after_fatal(&mut rx, &output).await;
}

async fn shutdown_cleanup(state: &mut SessionState) {
    state.wait_out_order_hold().await;
    if state.tracker.has_live_orders()
        && let Err(err) = state.mass_cancel().await
    {
        crate::events::order_left_resting(super::VENUE, &err);
        return;
    }
    if state.outcome_unknown {
        crate::events::dead_man_switch_left_armed(super::VENUE, "a placement is unconfirmed");
        return;
    }
    state.switch.finish_attempt().await;
    // The switch covers the account. Only disarm on a confirmed empty account.
    match state.rest.fetch_open_orders(None).await {
        Ok(open) if open.is_empty() => {
            if let Err(err) = state.rest.set_deadmanswitch(0).await {
                crate::events::dead_man_switch_left_armed(super::VENUE, &err);
            }
        }
        _ => crate::events::dead_man_switch_left_armed(
            super::VENUE,
            "open orders may remain on the account",
        ),
    }
}

/// Trade until something ends the session. Then send nothing more, but stay
/// until every request in flight is answered, so recovery and shutdown start
/// from known outcomes. A fatal error returns at once.
async fn run_session(
    state: &mut SessionState,
    ws: &mut crate::live_session::Socket,
    rx: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
) -> SessionEnd {
    let mut ping_tick = interval(Duration::from_secs(15));
    ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ping_tick.tick().await;

    let mut last_rx = Instant::now();
    const WS_SILENCE_LIMIT: Duration = Duration::from_secs(30);

    // Why the connection must be recovered, once it must.
    let mut lost: Option<String> = None;
    let mut ws_open = true;
    // False once the strategy has dropped the venue.
    let mut commands_open = true;

    loop {
        let mut result = Ok(());
        let mut started = false;
        if let Some(reason) = &lost {
            let refusal =
                RejectReason::Reconnecting("Extended is recovering its connection".to_owned());
            state.refuse_queue(&refusal, output);
            if state.in_flight.is_empty() {
                state.untimed.drain(output);
                return if commands_open {
                    disconnected(reason.clone())
                } else {
                    SessionEnd::Shutdown
                };
            }
        } else {
            let in_flight = state.in_flight.iter().map(|sent| &sent.command);
            if let Some(next) =
                next_ready(&mut state.queue, in_flight, |id| state.tracker.price(id))
            {
                started = true;
                result = state.start(next, output);
            } else if !commands_open && state.queue.is_empty() && state.in_flight.is_empty() {
                return SessionEnd::Shutdown;
            }
        }

        if result.is_ok() {
            tokio::select! {
                biased;
                err = state.switch.keep_armed(&state.rest) => return fatal(err),
                Some(reply) = state.replies.join_next() => {
                    result = match reply {
                        Ok(reply) => state.finish(reply, output),
                        Err(err) => Err(fatal(ExecutionError::new(format!(
                            "Extended request task failed: {err}"
                        )))),
                    };
                }
                // Before commands, so a busy strategy cannot delay fills.
                frame = ws.next(), if ws_open => {
                    last_rx = Instant::now();
                    result = handle_frame(state, ws, frame, output).await;
                    ws_open = !matches!(result, Err(SessionEnd::Disconnected(_)));
                }
                cmd = rx.recv(), if commands_open && state.queue.len() < COMMAND_CAPACITY => {
                    match cmd {
                        Some(command) => {
                            let received = now_timestamp_ns();
                            state.queue.push_back(Queued { command, received });
                            // Take the rest too, so a cancel behind them can overtake.
                            while state.queue.len() < COMMAND_CAPACITY
                                && let Ok(command) = rx.try_recv()
                            {
                                state.queue.push_back(Queued { command, received });
                            }
                        }
                        None => commands_open = false,
                    }
                }
                _ = ping_tick.tick(), if ws_open => {
                    if last_rx.elapsed() > WS_SILENCE_LIMIT {
                        result = Err(disconnected(format!(
                            "Extended account WS silent for {:?}",
                            last_rx.elapsed()
                        )));
                    } else if let Err(err) = ws.send(Message::Ping(Vec::new().into())).await {
                        result = Err(disconnected(format!("Extended account WS ping failed: {err}")));
                    }
                    ws_open = result.is_ok();
                }
                // Put the request just started on the wire, and look for
                // events and cancels, before signing the next.
                () = tokio::task::yield_now(), if started => {}
            }
        }
        match result {
            Ok(()) => {}
            Err(SessionEnd::Disconnected(reason)) => {
                lost.get_or_insert(reason);
            }
            Err(end) => return end,
        }
    }
}

async fn handle_frame(
    state: &mut SessionState,
    ws: &mut crate::live_session::Socket,
    frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    output: &WorkerOutput,
) -> Result<(), SessionEnd> {
    match frame {
        None => Err(disconnected("Extended account WS stream ended".to_owned())),
        Some(Err(err)) => Err(disconnected(format!("Extended account WS error: {err}"))),
        Some(Ok(Message::Close(f))) => {
            Err(disconnected(format!("Extended account WS closed: {f:?}")))
        }
        Some(Ok(Message::Ping(p))) => ws
            .send(Message::Pong(p))
            .await
            .map_err(|err| disconnected(format!("Extended account WS pong failed: {err}"))),
        Some(Ok(Message::Text(text))) => state.handle_ws_text(text.as_str(), output).map_err(fatal),
        Some(Ok(Message::Binary(bytes))) => match std::str::from_utf8(&bytes) {
            Ok(text) => state.handle_ws_text(text, output).map_err(fatal),
            Err(_) => Ok(()),
        },
        Some(Ok(Message::Pong(_) | Message::Frame(_))) => Ok(()),
    }
}

fn not_sent_after_fatal() -> RejectReason {
    RejectReason::NotSent("Extended venue fatal".to_owned())
}

async fn drain_after_fatal(rx: &mut mpsc::Receiver<WorkerCommand>, output: &WorkerOutput) {
    while let Some(cmd) = rx.recv().await {
        output.answered_locally(&cmd);
        output.emit_all(cmd.rejected(now_timestamp_ns(), not_sent_after_fatal()));
    }
}
