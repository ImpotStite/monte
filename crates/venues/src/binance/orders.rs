//! Pure order state machine for Binance Spot and USD-M perpetuals (no I/O).
//!
//! Each order gets a client order ID `monte_<run_hex>_<seq>` (<= 27 ASCII chars,
//! well within Binance's 36-char limit) before it is sent, so cancels and
//! modifies can name it before the placement ack arrives and updates from an
//! earlier run are never confused with ours.
//!
//! Spot and USD-M perpetuals share the same state machine and differ only in:
//! - Post-only encoding: Spot uses `type = LIMIT_MAKER` (no `timeInForce`);
//!   USD-M uses `type = LIMIT`, `timeInForce = GTX`.
//! - Native modify: Spot sends `order.cancelReplace` (`STOP_ON_FAILURE`, new
//!   client order ID for the child); USD-M sends `order.modify` (in-place,
//!   same `orderId` and `clientOrderId` transferred from parent to child).
//! - Cancel-all: Spot sends `openOrders.cancelAll` on the WebSocket API; USD-M
//!   sends `DELETE /fapi/v1/allOpenOrders` over REST.
//! - User data events: Spot pushes `executionReport` (on cancel, the original
//!   client order ID is in `C`); USD-M pushes `ORDER_TRADE_UPDATE` (nested
//!   under `o`, with `CALCULATED` / `autoclose-*` / `adl_autoclose` indicating
//!   liquidation or ADL).

mod events;
mod replies;
mod settle;

pub(crate) use crate::binance_compat::{FillInput, RestOrderStatus, RestTrade};

use super::Category;
use super::signing::BinanceSigner;
use super::units::OrderUnits;
use crate::binance_compat::held::HeldModify;
use crate::recovery::live::LiveOrder;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CancelState {
    None,
    /// An early cancel got `-2011` or cancel-all raced placement.
    /// Send a targeted cancel once placement is acknowledged.
    Deferred,
    Sent,
    /// USD-M REST success does not identify which placements it canceled.
    DeferredAfterRestCancelAll,
    RetryAfterRestCancelAll,
}

type Order = crate::binance_compat::order::Order<CancelState>;

/// An outbound Binance WebSocket API request ready to write to the socket.
#[derive(Clone, Debug)]
pub(crate) struct OutboundWsRequest {
    pub(crate) payload: String,
    pub(crate) internal_order_ids: Vec<InternalOrderId>,
}

/// What a `CancelAll` command turns into: a WS API request on Spot, or a REST
/// `DELETE /fapi/v1/allOpenOrders` on USD-M perps.
pub(crate) enum CancelAllAction {
    NothingOpen,
    Ws(OutboundWsRequest),
    Rest {
        internal_order_ids: Vec<InternalOrderId>,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum InflightRequest {
    Place {
        internal_order_id: InternalOrderId,
    },
    Cancel {
        internal_order_id: InternalOrderId,
    },
    Modify {
        parent_id: InternalOrderId,
        child_id: InternalOrderId,
    },
    CancelAll {
        internal_order_ids: Vec<InternalOrderId>,
    },
}

pub(crate) struct BinanceOrders {
    pub(crate) instrument: InstrumentId,
    pub(crate) category: Category,
    pub(crate) symbol: String,
    pub(crate) base: String,
    pub(crate) quote: String,
    pub(crate) units: OrderUnits,
    pub(crate) signer: BinanceSigner,
    run_id: u64,
    next_cloid_seq: u64,
    next_ws_req_id: u64,
    pub(crate) orders: HashMap<InternalOrderId, Order>,
    // Avoid scanning order history on every user stream update.
    has_deferred_cancels: bool,
    pub(crate) by_cloid: HashMap<String, InternalOrderId>,
    pub(crate) by_oid: HashMap<u64, InternalOrderId>,
    pub(crate) inflight: HashMap<String, InflightRequest>,
    pub(crate) seen_trades: HashSet<u64>,
    /// Highest trade ID seen in this session, for `fromId` pagination on recovery.
    pub(crate) last_trade_id: Option<u64>,
    /// Applied modifies whose missed trades recovery has yet to split.
    held_modifies: Vec<HeldModify>,
    /// Expected position in steps (for Perp) or net base delta in steps (for Spot).
    pub(crate) expected_position_steps: i128,
    /// Starting base balance for Spot (in base units, `f64`).
    pub(crate) spot_starting_base_balance: f64,
    /// Net change in Spot base balance from fills (`+qty` on buy, `-qty` on
    /// sell, minus any base-denominated commissions).
    pub(crate) spot_base_balance_delta: f64,
    pub(crate) warned_foreign_fee_asset: bool,
    pub(crate) needs_recovery: Option<String>,
}

impl BinanceOrders {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        instrument: InstrumentId,
        category: Category,
        symbol: String,
        base: String,
        quote: String,
        units: OrderUnits,
        signer: BinanceSigner,
        run_id_seed: u64,
    ) -> Self {
        Self {
            instrument,
            category,
            symbol,
            base,
            quote,
            units,
            signer,
            run_id: run_id_seed,
            next_cloid_seq: 1,
            next_ws_req_id: 1,
            orders: HashMap::new(),
            has_deferred_cancels: false,
            by_cloid: HashMap::new(),
            by_oid: HashMap::new(),
            inflight: HashMap::new(),
            seen_trades: HashSet::new(),
            last_trade_id: None,
            held_modifies: Vec::new(),
            expected_position_steps: 0,
            spot_starting_base_balance: 0.0,
            spot_base_balance_delta: 0.0,
            warned_foreign_fee_asset: false,
            needs_recovery: None,
        }
    }

    pub(crate) fn take_needs_recovery(&mut self) -> Option<String> {
        self.needs_recovery.take()
    }

    pub(crate) fn set_starting_perp_position(&mut self, steps: i128) {
        self.expected_position_steps = steps;
    }

    pub(crate) fn set_starting_spot_base_balance(&mut self, balance: f64) {
        self.spot_starting_base_balance = balance;
        self.spot_base_balance_delta = 0.0;
    }

    pub(crate) fn expected_perp_position_steps(&self) -> i128 {
        self.expected_position_steps
    }

    pub(crate) fn expected_spot_base_balance(&self) -> f64 {
        self.spot_starting_base_balance + self.spot_base_balance_delta
    }

    pub(crate) fn cum_filled_for(&self, cloid: &str) -> u64 {
        self.by_cloid
            .get(cloid)
            .and_then(|id| self.orders.get(id))
            .map_or(0, |order| order.live.executed())
    }

    pub(crate) fn last_trade_id(&self) -> Option<u64> {
        // A held modify needs every missed trade, including any older than
        // the newest one seen.
        if !self.held_modifies.is_empty() {
            return None;
        }
        Order::replay_watermark(&self.orders, self.last_trade_id)
    }

    pub(super) fn exposure(&self) -> Result<crate::recovery::Exposure, ExecutionError> {
        let mut exposure = crate::recovery::Exposure::default();
        for order in self.orders.values().filter(|o| !o.live.complete()) {
            exposure.track(
                order.live.id(),
                crate::recovery::Tracked {
                    side: order.live.side(),
                    step: self.units.step_size(),
                    quantity: order.live.quantity(),
                    executed: order.live.executed(),
                    reported: order.live.reported(),
                    terminal: order.live.ending(),
                    accepted: order.live.accepted(),
                    cancel_pending: order.cancel != CancelState::None,
                },
            )?;
        }
        Ok(exposure)
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        self.orders.values().any(|order| !order.live.complete())
    }

    /// USD-M shares the ended parent's ID. On Spot, STOP_ON_FAILURE rules
    /// out a replacement only if the parent filled in full. A cancellation
    /// may instead be the first half of a successful cancel-replace.
    pub(crate) fn settle_orphaned_modify_children(&mut self, now_ns: Timestamp) -> Vec<VenueEvent> {
        let orphaned: Vec<(InternalOrderId, InternalOrderId)> = self
            .orders
            .values()
            .filter_map(|parent| {
                let child_id = parent.pending_replace.as_ref()?;
                let child = self.orders.get(child_id)?;
                (!child.live.accepted()
                    && !child.live.complete()
                    && match self.category {
                        Category::Perp => parent.live.complete(),
                        Category::Spot => {
                            parent.live.executed() == parent.live.quantity()
                                || parent.live.reported() == parent.live.quantity()
                        }
                    })
                .then(|| (parent.live.id().clone(), child_id.clone()))
            })
            .collect();
        let mut events = Vec::new();
        for (parent_id, child_id) in orphaned {
            if let Some(parent) = self.orders.get_mut(&parent_id) {
                parent.pending_replace = None;
            }
            if let Some(child) = self.orders.get_mut(&child_id) {
                child.placing = false;
                if let Err(error) = child.live.reject(
                    RejectReason::ReplacedOrderGone,
                    Stamp::Local(now_ns),
                    &mut events,
                ) {
                    self.needs_recovery = Some(error.to_string());
                }
            }
        }
        events
    }

    pub(crate) fn open_order_client_ids(&self) -> Vec<(InternalOrderId, String, Option<u64>)> {
        // On USD-M, an in-flight `order.modify` shares the parent's
        // `clientOrderId`. Query only the parent during recovery so we never
        // overwrite `by_oid` with the unaccepted child; settling the parent
        // resolves the child cleanly.
        let shadowed_children: HashSet<&InternalOrderId> = self
            .orders
            .values()
            .filter(|order| !order.live.complete())
            .filter_map(|parent| {
                let child_id = parent.pending_replace.as_ref()?;
                let child = self.orders.get(child_id)?;
                (!child.live.accepted() && child.client_order_id == parent.client_order_id)
                    .then_some(child_id)
            })
            .collect();
        let mut open: Vec<_> = self
            .orders
            .values()
            .filter(|order| !order.live.complete() && !shadowed_children.contains(order.live.id()))
            .collect();
        if self.category == Category::Spot {
            // A missing child aborts this sweep. Read its parent first so a
            // full execution can rule out the child on the next sweep.
            open.sort_unstable_by_key(|order| order.pending_replace.is_none());
        }
        open.into_iter()
            .map(|order| {
                (
                    order.live.id().clone(),
                    order.client_order_id.clone(),
                    order.order_id,
                )
            })
            .collect()
    }

    fn next_cloid(&mut self) -> String {
        let seq = self.next_cloid_seq;
        self.next_cloid_seq += 1;
        format!("monte_{:016x}_{seq}", self.run_id)
    }

    fn next_req_id(&mut self) -> String {
        let id = self.next_ws_req_id;
        self.next_ws_req_id += 1;
        id.to_string()
    }

    fn build_ws_request(
        &mut self,
        method: &str,
        mut params: BTreeMap<String, Value>,
        timestamp_ms: u64,
        inflight: InflightRequest,
        internal_order_ids: Vec<InternalOrderId>,
    ) -> OutboundWsRequest {
        self.signer.sign_ws_params(&mut params, timestamp_ms);
        let req_id = self.next_req_id();
        let body = json!({
            "id": req_id,
            "method": method,
            "params": params,
        });
        self.inflight.insert(req_id, inflight);
        OutboundWsRequest {
            payload: body.to_string(),
            internal_order_ids,
        }
    }

    /// Validate and build a signed `order.place` WS API request, or return a
    /// local rejection event without sending anything.
    pub(crate) fn prepare_submit(
        &mut self,
        request: &SubmitOrderRequest,
        now_ns: Timestamp,
        timestamp_ms: u64,
    ) -> Result<OutboundWsRequest, Vec<VenueEvent>> {
        let reject = |reason| {
            vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_ns,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            })]
        };
        if request.instrument != self.instrument {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "wrong instrument {} for {}",
                request.instrument, self.instrument
            ))));
        }
        if self.orders.contains_key(&request.internal_order_id) {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "duplicate internal order id {}",
                request.internal_order_id
            ))));
        }
        if request.order_type != OrderType::Limit && request.time_in_force != TimeInForce::Ioc {
            return Err(reject(RejectReason::InvalidOrder(format!(
                "unsupported order type {:?}",
                request.order_type
            ))));
        }
        let ioc = match request.time_in_force {
            TimeInForce::Gtc => false,
            TimeInForce::Ioc => true,
        };
        if request.post_only && ioc {
            return Err(reject(RejectReason::InvalidOrder(
                "post_only order cannot be IOC".to_owned(),
            )));
        }
        let price = request.price;
        let price_str = self.units.format_price(price).map_err(reject)?;
        let price_ticks = self.units.price_from_str(&price_str).ok();
        let (qty_steps, qty_str) = self
            .units
            .format_quantity(request.quantity)
            .map_err(reject)?;
        self.units
            .check_notional(price, request.quantity)
            .map_err(reject)?;

        let cloid = self.next_cloid();
        let mut params = BTreeMap::new();
        params.insert("symbol".into(), Value::String(self.symbol.clone()));
        params.insert(
            "side".into(),
            Value::String(binance_side(request.side).into()),
        );
        params.insert("quantity".into(), Value::String(qty_str));
        params.insert("price".into(), Value::String(price_str));
        params.insert("newClientOrderId".into(), Value::String(cloid.clone()));
        params.insert("newOrderRespType".into(), Value::String("ACK".into()));
        match self.category {
            Category::Spot => {
                if request.post_only {
                    params.insert("type".into(), Value::String("LIMIT_MAKER".into()));
                } else {
                    params.insert("type".into(), Value::String("LIMIT".into()));
                    params.insert(
                        "timeInForce".into(),
                        Value::String(if ioc { "IOC" } else { "GTC" }.into()),
                    );
                }
            }
            Category::Perp => {
                params.insert("type".into(), Value::String("LIMIT".into()));
                let tif = if request.post_only {
                    "GTX"
                } else if ioc {
                    "IOC"
                } else {
                    "GTC"
                };
                params.insert("timeInForce".into(), Value::String(tif.into()));
            }
        }

        let order = Order {
            live: LiveOrder::submitted(
                request.internal_order_id.clone(),
                request.side,
                qty_steps,
                request.time_in_force == TimeInForce::Ioc,
            ),
            client_order_id: cloid.clone(),
            post_only: request.post_only,
            price_ticks,
            cancel_all_followup: false,
            order_id: None,
            placing: true,
            cancel: CancelState::None,
            cancel_early: false,
            pending_replace: None,
        };
        self.by_cloid
            .insert(cloid, request.internal_order_id.clone());
        self.orders.insert(request.internal_order_id.clone(), order);

        Ok(self.build_ws_request(
            "order.place",
            params,
            timestamp_ms,
            InflightRequest::Place {
                internal_order_id: request.internal_order_id.clone(),
            },
            vec![request.internal_order_id.clone()],
        ))
    }

    /// Build a signed `order.cancel` WS API request, or reject locally if the
    /// order is unknown or already terminal.
    pub(crate) fn prepare_cancel(
        &mut self,
        request: &CancelOrderRequest,
        now_ns: Timestamp,
        timestamp_ms: u64,
    ) -> Result<OutboundWsRequest, Vec<VenueEvent>> {
        let Some(order) = self.orders.get_mut(&request.internal_order_id) else {
            return Err(vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now_ns,
                internal_order_id: request.internal_order_id.clone(),
                reason: RejectReason::OrderNotLive("unknown order".to_owned()),
                transaction_hash: None,
            })]);
        };
        if order.live.complete() {
            return Err(vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now_ns,
                internal_order_id: request.internal_order_id.clone(),
                reason: RejectReason::OrderNotLive("order already ended".to_owned()),
                transaction_hash: None,
            })]);
        }
        let cloid = order.client_order_id.clone();
        order.cancel = CancelState::Sent;
        order.cancel_early = order.placing && !order.live.accepted();

        let mut params = BTreeMap::new();
        params.insert("symbol".into(), Value::String(self.symbol.clone()));
        params.insert("origClientOrderId".into(), Value::String(cloid));
        Ok(self.build_ws_request(
            "order.cancel",
            params,
            timestamp_ms,
            InflightRequest::Cancel {
                internal_order_id: request.internal_order_id.clone(),
            },
            vec![request.internal_order_id.clone()],
        ))
    }

    /// Build a signed native modify (`order.cancelReplace` on Spot,
    /// `order.modify` on USD-M Perp), or return local rejection events.
    pub(crate) fn prepare_replace(
        &mut self,
        request: &ReplaceOrderRequest,
        now_ns: Timestamp,
        timestamp_ms: u64,
    ) -> Result<OutboundWsRequest, Vec<VenueEvent>> {
        let reject_pair = |reason: RejectReason| {
            request
                .replacement()
                .rejected(now_ns, reason, None)
                .into_iter()
                .map(VenueEvent::local)
                .collect::<Vec<_>>()
        };
        if request.submit.instrument != self.instrument {
            return Err(reject_pair(RejectReason::InvalidOrder(format!(
                "wrong instrument {} for {}",
                request.submit.instrument, self.instrument
            ))));
        }
        let parent_id = request.cancel.internal_order_id.clone();
        let child_id = request.submit.internal_order_id.clone();
        let Some(parent) = self.orders.get(&parent_id) else {
            return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_ns,
                internal_order_id: child_id,
                reason: RejectReason::ReplacedOrderGone,
                transaction_hash: None,
            })]);
        };
        if parent.live.complete() {
            return Err(vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now_ns,
                internal_order_id: child_id,
                reason: RejectReason::ReplacedOrderGone,
                transaction_hash: None,
            })]);
        }
        if self.orders.contains_key(&child_id) {
            return Err(reject_pair(RejectReason::InvalidOrder(format!(
                "duplicate internal order id {child_id}"
            ))));
        }
        let price = request.submit.price;
        let price_str = self.units.format_price(price).map_err(reject_pair)?;
        let price_ticks = self.units.price_from_str(&price_str).ok();
        let (qty_steps, qty_str) = self
            .units
            .format_quantity(request.submit.quantity)
            .map_err(reject_pair)?;
        self.units
            .check_notional(price, request.submit.quantity)
            .map_err(reject_pair)?;

        let parent_cloid = parent.client_order_id.clone();
        let parent_oid = parent.order_id;
        let prior_cum_filled = self.cum_filled_for(&parent_cloid);

        if let Some(parent_mut) = self.orders.get_mut(&parent_id) {
            parent_mut.cancel = CancelState::Sent;
            parent_mut.pending_replace = Some(child_id.clone());
        }

        match self.category {
            Category::Spot => {
                let child_cloid = self.next_cloid();
                let mut params = BTreeMap::new();
                params.insert("symbol".into(), Value::String(self.symbol.clone()));
                params.insert(
                    "side".into(),
                    Value::String(binance_side(request.submit.side).into()),
                );
                params.insert("quantity".into(), Value::String(qty_str));
                params.insert("price".into(), Value::String(price_str));
                params.insert(
                    "cancelReplaceMode".into(),
                    Value::String("STOP_ON_FAILURE".into()),
                );
                params.insert(
                    "cancelOrigClientOrderId".into(),
                    Value::String(parent_cloid),
                );
                params.insert(
                    "newClientOrderId".into(),
                    Value::String(child_cloid.clone()),
                );
                params.insert("newOrderRespType".into(), Value::String("ACK".into()));
                if request.submit.post_only {
                    params.insert("type".into(), Value::String("LIMIT_MAKER".into()));
                } else {
                    params.insert("type".into(), Value::String("LIMIT".into()));
                    let tif = match request.submit.time_in_force {
                        TimeInForce::Gtc => "GTC",
                        TimeInForce::Ioc => "IOC",
                    };
                    params.insert("timeInForce".into(), Value::String(tif.into()));
                }

                let child = Order {
                    live: LiveOrder::submitted(
                        child_id.clone(),
                        request.submit.side,
                        qty_steps,
                        request.submit.time_in_force == TimeInForce::Ioc,
                    ),
                    client_order_id: child_cloid.clone(),
                    post_only: request.submit.post_only,
                    price_ticks,
                    cancel_all_followup: false,
                    order_id: None,
                    placing: true,
                    cancel: CancelState::None,
                    cancel_early: false,
                    pending_replace: None,
                };
                self.by_cloid.insert(child_cloid, child_id.clone());
                self.orders.insert(child_id.clone(), child);

                Ok(self.build_ws_request(
                    "order.cancelReplace",
                    params,
                    timestamp_ms,
                    InflightRequest::Modify {
                        parent_id,
                        child_id: child_id.clone(),
                    },
                    vec![child_id],
                ))
            }
            Category::Perp => {
                // USD-M `order.modify` amends the order in place, keeping the
                // parent's `clientOrderId` and `orderId`. Binance expects
                // `quantity` to be the order's total `origQty` (including
                // quantity already filled), whereas `request.submit.quantity`
                // is the desired remaining size.
                let total_orig_steps = prior_cum_filled.saturating_add(qty_steps);
                let total_qty_str = self.units.qty_to_string(total_orig_steps);
                let mut params = BTreeMap::new();
                params.insert("symbol".into(), Value::String(self.symbol.clone()));
                params.insert(
                    "side".into(),
                    Value::String(binance_side(request.submit.side).into()),
                );
                params.insert("quantity".into(), Value::String(total_qty_str));
                params.insert("price".into(), Value::String(price_str));
                params.insert(
                    "origClientOrderId".into(),
                    Value::String(parent_cloid.clone()),
                );

                let child = Order {
                    live: LiveOrder::submitted(
                        child_id.clone(),
                        request.submit.side,
                        total_orig_steps,
                        request.submit.time_in_force == TimeInForce::Ioc,
                    ),
                    client_order_id: parent_cloid,
                    post_only: request.submit.post_only,
                    price_ticks,
                    cancel_all_followup: false,
                    order_id: parent_oid,
                    placing: true,
                    cancel: CancelState::None,
                    cancel_early: false,
                    pending_replace: None,
                };
                self.orders.insert(child_id.clone(), child);

                Ok(self.build_ws_request(
                    "order.modify",
                    params,
                    timestamp_ms,
                    InflightRequest::Modify {
                        parent_id,
                        child_id: child_id.clone(),
                    },
                    vec![child_id],
                ))
            }
        }
    }

    /// Mark every open order in `requests` as cancel-requested and return the
    /// venue-appropriate cancel-all action.
    pub(crate) fn prepare_cancel_all(
        &mut self,
        requests: &[CancelOrderRequest],
        timestamp_ms: u64,
    ) -> CancelAllAction {
        let mut ids = Vec::new();
        for request in requests {
            if let Some(order) = self.orders.get_mut(&request.internal_order_id)
                && !order.live.complete()
            {
                order.cancel = CancelState::Sent;
                order.cancel_early = order.placing && !order.live.accepted();
                ids.push(request.internal_order_id.clone());
            }
        }
        if ids.is_empty() && !self.has_open_orders() {
            return CancelAllAction::NothingOpen;
        }
        // An instrument-wide cancel can also close orders outside the request,
        // e.g. a parent restored by a failed modify. Keep their own cancel state.
        match self.category {
            Category::Spot => {
                let mut params = BTreeMap::new();
                params.insert("symbol".into(), Value::String(self.symbol.clone()));
                CancelAllAction::Ws(self.build_ws_request(
                    "openOrders.cancelAll",
                    params,
                    timestamp_ms,
                    InflightRequest::CancelAll {
                        internal_order_ids: ids.clone(),
                    },
                    ids,
                ))
            }
            Category::Perp => CancelAllAction::Rest {
                internal_order_ids: ids,
            },
        }
    }

    /// Build any deferred early cancels whose placement was just acknowledged.
    pub(crate) fn drain_deferred_cancels(&mut self, timestamp_ms: u64) -> Vec<OutboundWsRequest> {
        if !self.has_deferred_cancels {
            return Vec::new();
        }
        self.has_deferred_cancels = false;
        let mut ready = Vec::new();
        for order in self.orders.values_mut() {
            if order.live.complete() || order.live.ending() {
                continue;
            }
            let sent = match order.cancel {
                CancelState::Deferred => CancelState::Sent,
                CancelState::DeferredAfterRestCancelAll => CancelState::RetryAfterRestCancelAll,
                _ => continue,
            };
            if !order.live.accepted() {
                self.has_deferred_cancels = true;
                continue;
            }
            order.cancel = sent;
            order.cancel_early = false;
            ready.push((order.live.id().clone(), order.client_order_id.clone()));
        }
        ready
            .into_iter()
            .map(|(internal_order_id, cloid)| {
                let mut params = BTreeMap::new();
                params.insert("symbol".into(), Value::String(self.symbol.clone()));
                params.insert("origClientOrderId".into(), Value::String(cloid));
                self.build_ws_request(
                    "order.cancel",
                    params,
                    timestamp_ms,
                    InflightRequest::Cancel {
                        internal_order_id: internal_order_id.clone(),
                    },
                    vec![internal_order_id],
                )
            })
            .collect()
    }

    /// Apply one fill from either a User Data Stream event or REST recovery,
    /// deduplicating by trade ID, updating position and Spot base balance
    /// tracking, and flushing any deferred terminal event once fills catch up.
    pub(crate) fn apply_fill(&mut self, input: FillInput<'_>) -> EventResult {
        if input.trade_id > 0 && self.seen_trades.contains(&input.trade_id) {
            return Ok(Vec::new());
        }
        let steps = self
            .units
            .qty_from_str(input.qty_str)
            .map_err(ExecutionError::new)?;
        let qty = self.units.qty_to_f64(steps);
        let fee = self.fee_in_quote(
            input.commission,
            input.commission_asset,
            input.price,
            qty,
            input.is_maker,
        );
        let order = self
            .orders
            .get_mut(input.internal_order_id)
            .ok_or_else(|| ExecutionError::new("fill for unknown order"))?;
        let id = if input.trade_id > 0 {
            format!("binance-{}", input.trade_id)
        } else {
            format!("binance-{}-{}", input.order_id, input.stamp.timestamp())
        };
        let events = order.execute(&input, id, steps, qty, fee)?;
        if input.trade_id > 0 {
            self.seen_trades.insert(input.trade_id);
            self.last_trade_id = Some(
                self.last_trade_id
                    .map_or(input.trade_id, |prev| prev.max(input.trade_id)),
            );
        }
        let sign = if order.live.side() == Side::Buy {
            1i128
        } else {
            -1
        };
        self.expected_position_steps += sign * i128::from(steps);
        if self.category == Category::Spot {
            self.spot_base_balance_delta += sign as f64 * qty;
            if input
                .commission_asset
                .is_some_and(|asset| asset.eq_ignore_ascii_case(&self.base))
            {
                self.spot_base_balance_delta -= input.commission;
            }
        }
        Ok(events)
    }

    /// Convert a fill's commission into quote currency.
    ///
    /// If the commission is paid in a third asset (such as BNB when BNB fee
    /// burn is enabled on the account), falls back to the venue's default fee
    /// schedule rather than silently booking zero fees.
    pub(crate) fn fee_in_quote(
        &mut self,
        commission: f64,
        asset: Option<&str>,
        price: f64,
        qty: f64,
        is_maker: bool,
    ) -> f64 {
        if !commission.is_finite() || commission == 0.0 {
            return 0.0;
        }
        match asset {
            None | Some("") => 0.0,
            Some(a) if a.eq_ignore_ascii_case(&self.quote) => commission,
            Some(a) if a.eq_ignore_ascii_case(&self.base) => commission * price,
            Some(other) => {
                let fallback = crate::fees::default_fee_bps(self.instrument.as_str())
                    .map(|fees| {
                        let liquidity = if is_maker {
                            FillLiquidity::Passive
                        } else {
                            FillLiquidity::Aggressive
                        };
                        fees.fee_quote(liquidity, price * qty)
                    })
                    .unwrap_or(0.0);
                if !self.warned_foreign_fee_asset {
                    self.warned_foreign_fee_asset = true;
                    crate::events::fee_estimated(
                        super::VENUE,
                        format_args!(
                            "{}: commission in {other} (neither {} nor {}); used the default fee schedule ({fallback:.6} {}). Disable the BNB fee discount on the strategy account",
                            self.symbol, self.base, self.quote, self.quote
                        ),
                    );
                }
                fallback
            }
        }
    }

    /// Clear in-flight WS requests when a connection drops (they will be
    /// settled via REST during recovery).
    pub(crate) fn clear_inflight(&mut self) {
        self.inflight.clear();
        self.needs_recovery = None;
    }
}

pub(crate) fn binance_side(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

/// Whether a refused cancel says the venue no longer has the order. `-2011`
/// covers every refused cancel, so only its "Unknown order" message counts:
/// after any other, such as "Market is closed.", the order may still rest.
pub(crate) fn cancel_found_no_order(code: i64, msg: &str) -> bool {
    code == -2013 || (code == -2011 && msg.to_ascii_lowercase().contains("unknown order"))
}

/// Map a Binance API error code and message to a specific [`RejectReason`].
pub(crate) fn classify_reject(code: i64, msg: &str, is_cancel: bool) -> RejectReason {
    let detail = format!("binance {code}: {msg}");
    match code {
        -1003 | -1015 | 429 | 418 => RejectReason::RateLimited(detail),
        -5022 => RejectReason::PostOnlyWouldCross(detail),
        -2010 if msg.contains("would immediately match and take") || msg.contains("Post Only") => {
            RejectReason::PostOnlyWouldCross(detail)
        }
        -1013 => {
            if msg.contains("PRICE_FILTER") || msg.contains("PERCENT_PRICE") {
                RejectReason::InvalidPrice(detail)
            } else if msg.contains("LOT_SIZE") {
                RejectReason::InvalidSize(detail)
            } else if msg.contains("NOTIONAL") {
                RejectReason::BelowMinimumValue(detail)
            } else {
                RejectReason::InvalidOrder(detail)
            }
        }
        -4001 | -4002 | -4013 | -4014 => RejectReason::InvalidPrice(detail),
        -4003 | -4004 | -4005 | -4023 | -1111 => RejectReason::InvalidSize(detail),
        -4164 => RejectReason::BelowMinimumValue(detail),
        -2011 | -2013 => {
            if is_cancel {
                RejectReason::OrderNotLive(detail)
            } else {
                RejectReason::VenueError(detail)
            }
        }
        _ => RejectReason::VenueError(detail),
    }
}

/// Fatal if `err` is unrecoverable; helper to keep reply/event signatures clean.
pub(crate) type EventResult = Result<Vec<VenueEvent>, ExecutionError>;
