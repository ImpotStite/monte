//! Pure order state machine for Based (Atlas) order entry (no I/O).
//!
//! Each order gets a client order ID `monte_<run_hex>_<seq>` (<= 27 ASCII
//! chars, within Binance/Based's 36-char limit) before it is sent, so cancels
//! and modifies can name it before the placement reply arrives and updates
//! from an earlier run are never confused with ours.
//!
//! Orders are submitted, cancelled, and modified over REST (`/fapi/v1/order`,
//! `/fapi/v1/allOpenOrders`), while real-time order updates and fills arrive
//! over the listenKey WebSocket User Data Stream (`ORDER_TRADE_UPDATE`).
//!
//! Key Based semantics (`docs.based.trade/differences`):
//! - `PUT /fapi/v1/order` runs Atlas's atomic one-step replace under the same
//!   `orderId` and `clientOrderId` (emitting `AMENDMENT` on the stream).
//! - A refused modify (e.g. `-5022` post-only would cross) leaves the parent
//!   order resting untouched (`rejected_modify_keeps_parent: true`).
//! - Self-trade prevention is always `EXPIRE_MAKER` (wallet-wide on Atlas).
//! - Position mode is one-way (`BOTH`) only.
//! - Fills report exact fees (`n`/`N` on the stream, `commission`/`commissionAsset`
//!   in `userTrades`) in the quote asset (`USDT`).

mod events;
mod replies;
mod settle;

pub(crate) use crate::binance_compat::{FillInput, RestOrderStatus, RestTrade};
pub(crate) use events::{UserStreamFrame, parse_user_frame};
pub(crate) use replies::RestCallResult;

use super::Category;
use super::units::OrderUnits;
use crate::binance_compat::held::HeldModify;
use crate::recovery::live::LiveOrder;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, OrderEvent, RejectReason, ReplaceOrderRequest,
    SubmitOrderRequest,
};
use std::collections::{HashMap, HashSet};

pub(crate) type EventResult = Result<Vec<VenueEvent>, ExecutionError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CancelState {
    None,
    /// Early cancel rejected as `-2011` while placement was still in flight;
    /// re-sent once placement is acknowledged.
    Deferred,
    Sent,
}

type Order = crate::binance_compat::order::Order<CancelState>;

/// Prepared REST parameters for placing a new order.
#[derive(Clone, Debug)]
pub(crate) struct PreparedSubmit {
    pub(crate) internal_order_id: InternalOrderId,
    pub(crate) params: Vec<(&'static str, String)>,
}

/// Prepared REST parameters for cancelling one order.
#[derive(Clone, Debug)]
pub(crate) struct PreparedCancel {
    pub(crate) internal_order_id: InternalOrderId,
    pub(crate) params: Vec<(&'static str, String)>,
}

/// Prepared REST parameters for modifying an order (`PUT /fapi/v1/order`).
#[derive(Clone, Debug)]
pub(crate) struct PreparedModify {
    pub(crate) parent_id: InternalOrderId,
    pub(crate) child_id: InternalOrderId,
    pub(crate) params: Vec<(&'static str, String)>,
}

pub(crate) struct BasedOrders {
    pub(crate) instrument: InstrumentId,
    pub(crate) category: Category,
    pub(crate) symbol: String,
    pub(crate) base: String,
    pub(crate) quote: String,
    pub(crate) units: OrderUnits,
    run_id: u64,
    next_cloid_seq: u64,
    pub(crate) orders: HashMap<InternalOrderId, Order>,
    pub(crate) by_cloid: HashMap<String, InternalOrderId>,
    pub(crate) by_oid: HashMap<u64, InternalOrderId>,
    pub(crate) seen_trades: HashSet<u64>,
    /// Highest trade ID seen in this session, for `fromId` pagination on recovery.
    pub(crate) last_trade_id: Option<u64>,
    /// Applied modifies whose missed trades recovery has yet to split.
    held_modifies: Vec<HeldModify>,
    /// Set on `userStreamGap` so recovery queries from `session_start_ms`
    /// (`fromId = None`) instead of skipping trades dropped before a newer
    /// trade arrived during the gap.
    trade_watermark_dirty: bool,
    /// Expected position in steps (for Perp).
    pub(crate) expected_position_steps: i128,
    /// Starting base balance for Spot (in base units).
    pub(crate) spot_starting_base_balance: f64,
    /// Net change in Spot base balance from fills.
    pub(crate) spot_base_balance_delta: f64,
    pub(crate) warned_foreign_fee_asset: bool,
    pub(crate) needs_recovery: Option<String>,
}

impl BasedOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        category: Category,
        symbol: String,
        base: String,
        quote: String,
        units: OrderUnits,
        run_id_seed: u64,
    ) -> Self {
        Self {
            instrument,
            category,
            symbol,
            base,
            quote,
            units,
            run_id: run_id_seed,
            next_cloid_seq: 1,
            orders: HashMap::new(),
            by_cloid: HashMap::new(),
            by_oid: HashMap::new(),
            seen_trades: HashSet::new(),
            last_trade_id: None,
            held_modifies: Vec::new(),
            trade_watermark_dirty: false,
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

    pub(crate) fn mark_stream_gap(&mut self) {
        self.trade_watermark_dirty = true;
    }

    pub(crate) fn clear_stream_gap(&mut self) {
        self.trade_watermark_dirty = false;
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
        if self.trade_watermark_dirty {
            return None;
        }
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

    /// Reject any unaccepted in-flight modify child whose parent already went
    /// terminal (e.g. on WS before disconnect), clearing `parent.pending_replace`.
    pub(crate) fn settle_orphaned_modify_children(&mut self, now_ns: Timestamp) -> Vec<VenueEvent> {
        let orphaned: Vec<(InternalOrderId, InternalOrderId)> = self
            .orders
            .values()
            .filter(|parent| parent.live.complete())
            .filter_map(|parent| {
                let child_id = parent.pending_replace.as_ref()?;
                let child = self.orders.get(child_id)?;
                (!child.live.accepted()
                    && !child.live.complete()
                    && child.client_order_id == parent.client_order_id)
                    .then(|| (parent.live.id().clone(), child_id.clone()))
            })
            .collect();
        let mut events = Vec::new();
        for (parent_id, child_id) in orphaned {
            if let Some(parent) = self.orders.get_mut(&parent_id) {
                parent.pending_replace = None;
            }
            if let Some(child) = self.orders.get_mut(&child_id)
                && !child.live.complete()
            {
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
        // An in-flight `PUT /fapi/v1/order` shares the parent's `clientOrderId`.
        // Query only the parent during recovery so we never overwrite `by_oid`
        // with the unaccepted child; settling the parent resolves the child.
        let shadowed_children: HashSet<&InternalOrderId> = self
            .orders
            .values()
            .filter_map(|parent| {
                let child_id = parent.pending_replace.as_ref()?;
                let child = self.orders.get(child_id)?;
                (!child.live.accepted() && child.client_order_id == parent.client_order_id)
                    .then_some(child_id)
            })
            .collect();
        self.orders
            .values()
            .filter(|order| !order.live.complete() && !shadowed_children.contains(order.live.id()))
            .map(|order| {
                (
                    order.live.id().clone(),
                    order.client_order_id.clone(),
                    order.order_id,
                )
            })
            .collect()
    }

    fn next_client_order_id(&mut self) -> String {
        let seq = self.next_cloid_seq;
        self.next_cloid_seq += 1;
        format!("monte_{:012x}_{seq}", self.run_id & 0xffff_ffff_ffff)
    }

    /// Validate and prepare a REST `POST /fapi/v1/order` (or `/api/v3/order`).
    pub(crate) fn submit(
        &mut self,
        request: &SubmitOrderRequest,
        now_ns: Timestamp,
    ) -> Result<PreparedSubmit, Vec<VenueEvent>> {
        if request.instrument != self.instrument {
            return Err(vec![local_reject(
                now_ns,
                &request.internal_order_id,
                RejectReason::InvalidOrder(format!(
                    "instrument {} does not match Based venue {}",
                    request.instrument, self.instrument
                )),
            )]);
        }
        if self.orders.contains_key(&request.internal_order_id) {
            return Err(vec![local_reject(
                now_ns,
                &request.internal_order_id,
                RejectReason::InvalidOrder(format!(
                    "duplicate internal_order_id {}",
                    request.internal_order_id
                )),
            )]);
        }
        if request.order_type != OrderType::Limit && request.time_in_force != TimeInForce::Ioc {
            return Err(vec![local_reject(
                now_ns,
                &request.internal_order_id,
                RejectReason::InvalidOrder(format!(
                    "Based adapter only sends limit orders, got {:?}",
                    request.order_type
                )),
            )]);
        }
        let price = request.price;
        let price_str = match self.units.format_price(price) {
            Ok(p) => p,
            Err(reason) => {
                return Err(vec![local_reject(
                    now_ns,
                    &request.internal_order_id,
                    reason,
                )]);
            }
        };
        let (steps, qty_str) = match self.units.format_quantity(request.quantity) {
            Ok(q) => q,
            Err(reason) => {
                return Err(vec![local_reject(
                    now_ns,
                    &request.internal_order_id,
                    reason,
                )]);
            }
        };
        if let Err(reason) = self.units.check_notional(price, request.quantity) {
            return Err(vec![local_reject(
                now_ns,
                &request.internal_order_id,
                reason,
            )]);
        }
        if request.post_only && request.time_in_force != TimeInForce::Gtc {
            return Err(vec![local_reject(
                now_ns,
                &request.internal_order_id,
                RejectReason::InvalidOrder("post_only requires GTC time_in_force".to_owned()),
            )]);
        }

        let price_ticks = self.units.price_from_str(&price_str).ok();
        let cloid = self.next_client_order_id();
        let side_str = match request.side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        };
        let mut params = vec![
            ("symbol", self.symbol.clone()),
            ("side", side_str.to_owned()),
            ("newClientOrderId", cloid.clone()),
            ("quantity", qty_str),
            ("price", price_str),
            ("newOrderRespType", "RESULT".to_owned()),
        ];
        match self.category {
            Category::Perp => {
                let tif = if request.post_only {
                    "GTX"
                } else {
                    match request.time_in_force {
                        TimeInForce::Gtc => "GTC",
                        TimeInForce::Ioc => "IOC",
                    }
                };
                params.push(("type", "LIMIT".to_owned()));
                params.push(("timeInForce", tif.to_owned()));
                params.push(("selfTradePreventionMode", "EXPIRE_MAKER".to_owned()));
            }
            Category::Spot => {
                if request.post_only {
                    params.push(("type", "LIMIT_MAKER".to_owned()));
                } else {
                    let tif = match request.time_in_force {
                        TimeInForce::Gtc => "GTC",
                        TimeInForce::Ioc => "IOC",
                    };
                    params.push(("type", "LIMIT".to_owned()));
                    params.push(("timeInForce", tif.to_owned()));
                }
            }
        }

        let internal_order_id = request.internal_order_id.clone();
        self.by_cloid
            .insert(cloid.clone(), internal_order_id.clone());
        self.orders.insert(
            internal_order_id.clone(),
            Order {
                live: LiveOrder::submitted(
                    internal_order_id.clone(),
                    request.side,
                    steps,
                    request.time_in_force == TimeInForce::Ioc,
                ),
                client_order_id: cloid,
                post_only: request.post_only,
                price_ticks,
                order_id: None,
                placing: true,
                cancel: CancelState::None,
                cancel_early: false,
                cancel_all_followup: false,
                pending_replace: None,
            },
        );
        Ok(PreparedSubmit {
            internal_order_id,
            params,
        })
    }

    /// Validate and prepare a REST `DELETE /fapi/v1/order` (or `/api/v3/order`).
    pub(crate) fn cancel(
        &mut self,
        request: &CancelOrderRequest,
        now_ns: Timestamp,
    ) -> Result<PreparedCancel, Vec<VenueEvent>> {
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
                reason: RejectReason::OrderNotLive("order already terminal".to_owned()),
                transaction_hash: None,
            })]);
        }
        order.cancel = CancelState::Sent;
        order.cancel_early = order.placing && !order.live.accepted();
        let cloid = order.client_order_id.clone();
        Ok(PreparedCancel {
            internal_order_id: request.internal_order_id.clone(),
            params: vec![
                ("symbol", self.symbol.clone()),
                ("origClientOrderId", cloid),
            ],
        })
    }

    /// Build a deferred cancel once an early cancel raced ahead of placement.
    pub(crate) fn take_deferred_cancel(
        &mut self,
        internal_order_id: &InternalOrderId,
    ) -> Option<PreparedCancel> {
        let order = self.orders.get_mut(internal_order_id)?;
        if order.live.complete()
            || order.live.ending()
            || order.placing
            || order.cancel != CancelState::Deferred
        {
            return None;
        }
        order.cancel = CancelState::Sent;
        order.cancel_early = false;
        Some(PreparedCancel {
            internal_order_id: internal_order_id.clone(),
            params: vec![
                ("symbol", self.symbol.clone()),
                ("origClientOrderId", order.client_order_id.clone()),
            ],
        })
    }

    /// Build deferred cancels for any live, placed orders whose early cancel
    /// returned `-2011` before placement completed.
    pub(crate) fn drain_deferred_cancels(&mut self) -> Vec<PreparedCancel> {
        let ready: Vec<InternalOrderId> = self
            .orders
            .values()
            .filter(|o| !o.live.complete() && !o.placing && o.cancel == CancelState::Deferred)
            .map(|o| o.live.id().clone())
            .collect();
        ready
            .into_iter()
            .filter_map(|id| self.take_deferred_cancel(&id))
            .collect()
    }

    /// Validate and prepare a REST `PUT /fapi/v1/order` modify (Atlas atomic
    /// one-step replace under the same `orderId` and `clientOrderId`).
    pub(crate) fn replace(
        &mut self,
        request: &ReplaceOrderRequest,
        now_ns: Timestamp,
    ) -> Result<PreparedModify, Vec<VenueEvent>> {
        let parent_id = &request.cancel.internal_order_id;
        let child_id = &request.submit.internal_order_id;
        if request.submit.instrument != self.instrument {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder(format!(
                    "instrument {} does not match Based venue {}",
                    request.submit.instrument, self.instrument
                )),
            ));
        }
        if self.orders.contains_key(child_id) {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder(format!("duplicate internal_order_id {child_id}")),
            ));
        }
        if self.category == Category::Spot {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder(
                    "Based spot modify is not yet supported; cancel and resubmit".to_owned(),
                ),
            ));
        }
        let Some(parent) = self.orders.get(parent_id) else {
            return Err(vec![local_reject(
                now_ns,
                child_id,
                RejectReason::ReplacedOrderGone,
            )]);
        };
        if parent.live.complete() {
            return Err(vec![local_reject(
                now_ns,
                child_id,
                RejectReason::ReplacedOrderGone,
            )]);
        }
        if parent.pending_replace.is_some() {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder("modify already in flight for order".to_owned()),
            ));
        }
        if request.submit.side != parent.live.side() {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder("Based modify cannot change side".to_owned()),
            ));
        }
        if request.submit.order_type != OrderType::Limit {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder("Based modify requires limit order".to_owned()),
            ));
        }
        if request.submit.time_in_force != TimeInForce::Gtc {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder(
                    "Based modify cannot change time_in_force from GTC/GTX".to_owned(),
                ),
            ));
        }
        if request.submit.post_only != parent.post_only {
            return Err(replace_local_reject(
                now_ns,
                parent_id,
                child_id,
                RejectReason::InvalidOrder("Based modify cannot change post_only".to_owned()),
            ));
        }
        let price = request.submit.price;
        let price_str = match self.units.format_price(price) {
            Ok(p) => p,
            Err(reason) => return Err(replace_local_reject(now_ns, parent_id, child_id, reason)),
        };
        let (new_remaining_steps, _) = match self.units.format_quantity(request.submit.quantity) {
            Ok(q) => q,
            Err(reason) => return Err(replace_local_reject(now_ns, parent_id, child_id, reason)),
        };
        if let Err(reason) = self.units.check_notional(price, request.submit.quantity) {
            return Err(replace_local_reject(now_ns, parent_id, child_id, reason));
        }

        let price_ticks = self.units.price_from_str(&price_str).ok();
        let parent_cloid = parent.client_order_id.clone();
        let parent_side = parent.live.side();
        let parent_post_only = parent.post_only;
        let parent_oid = parent.order_id;
        // `PUT /fapi/v1/order` takes total quantity INCLUDING already-executed fills.
        let already_filled = self.cum_filled_for(&parent_cloid);
        let total_steps = already_filled.saturating_add(new_remaining_steps);
        let total_qty_str = self.units.qty_to_string(total_steps);

        let parent = self.orders.get_mut(parent_id).expect("checked above");
        parent.pending_replace = Some(child_id.clone());

        self.orders.insert(
            child_id.clone(),
            Order {
                live: LiveOrder::submitted(child_id.clone(), parent_side, total_steps, false),
                client_order_id: parent_cloid.clone(),
                post_only: parent_post_only,
                price_ticks,
                order_id: parent_oid,
                placing: true,
                cancel: CancelState::None,
                cancel_early: false,
                cancel_all_followup: false,
                pending_replace: None,
            },
        );

        let side_str = match parent_side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        };
        Ok(PreparedModify {
            parent_id: parent_id.clone(),
            child_id: child_id.clone(),
            params: vec![
                ("symbol", self.symbol.clone()),
                ("origClientOrderId", parent_cloid),
                ("side", side_str.to_owned()),
                ("quantity", total_qty_str),
                ("price", price_str),
            ],
        })
    }

    /// Mark requested open orders as cancel-requested for `DELETE /fapi/v1/allOpenOrders`.
    /// Returns `(covered_ids, already_closed_ids)` for the IDs in `requests` only:
    /// - Non-requested open orders stay `CancelState::None` so if Based cancels them
    ///   as collateral they emit `OrderEvent::Expired` (valid from `Resting` /
    ///   `PendingSubmit`) rather than `CancelAccepted` (`InvalidTransition`).
    /// - Requested orders whose `POST` placement is still in flight are flagged
    ///   `cancel_early = true` (staying `CancelState::Sent` while `allOpenOrders`
    ///   is in flight so no competing targeted cancel can race with it); once
    ///   `on_cancel_all_reply` succeeds, still-open early orders transition to
    ///   `CancelState::Deferred` for a targeted `DELETE /fapi/v1/order` follow-up.
    pub(crate) fn prepare_cancel_all(
        &mut self,
        requests: &[CancelOrderRequest],
    ) -> (Vec<InternalOrderId>, Vec<InternalOrderId>) {
        let mut covered = Vec::new();
        let mut uncovered = Vec::new();
        for req in requests {
            if let Some(order) = self.orders.get_mut(&req.internal_order_id)
                && !order.live.complete()
            {
                if order.cancel == CancelState::None {
                    order.cancel = CancelState::Sent;
                    order.cancel_early = order.placing && !order.live.accepted();
                }
                covered.push(req.internal_order_id.clone());
            } else {
                uncovered.push(req.internal_order_id.clone());
            }
        }
        (covered, uncovered)
    }

    pub(crate) fn in_flight_modify_child(
        &self,
        parent_id: &InternalOrderId,
    ) -> Option<InternalOrderId> {
        let parent = self.orders.get(parent_id)?;
        let child_id = parent.pending_replace.as_ref()?;
        let child = self.orders.get(child_id)?;
        (!child.live.accepted()
            && !child.live.complete()
            && child.client_order_id == parent.client_order_id)
            .then(|| child_id.clone())
    }

    /// Transition an order from `parent_id` to `child_id` once Based confirms
    /// the `PUT /fapi/v1/order` modify (either via REST reply or `AMENDMENT` WS event).
    pub(crate) fn transfer_modified_order(
        &mut self,
        parent_id: &InternalOrderId,
        child_id: &InternalOrderId,
        oid: Option<u64>,
        orig_qty: Option<u64>,
        stamp: Stamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let [Some(parent), Some(child)] = self.orders.get_disjoint_mut([parent_id, child_id])
        else {
            return events;
        };
        // A delayed acknowledgement must never restore a previous owner.
        if parent.pending_replace.as_ref() != Some(child_id) || child.live.complete() {
            return events;
        }
        if let Err(error) = parent.transfer(child, oid, orig_qty, stamp, &mut events) {
            self.needs_recovery = Some(error.to_string());
            return events;
        }
        self.by_cloid
            .insert(child.client_order_id.clone(), child_id.clone());
        if let Some(id) = child.order_id {
            self.by_oid.insert(id, child_id.clone());
        }
        events
    }

    pub(crate) fn apply_fill(&mut self, input: FillInput<'_>) -> EventResult {
        if input.trade_id > 0 && self.seen_trades.contains(&input.trade_id) {
            return Ok(Vec::new());
        }
        let steps = self
            .units
            .qty_from_str(input.qty_str)
            .map_err(ExecutionError::new)?;
        let qty = self.units.qty_to_f64(steps);
        let fee = self.commission_in_quote(input.commission, input.commission_asset, input.price);
        let order = self
            .orders
            .get_mut(input.internal_order_id)
            .ok_or_else(|| ExecutionError::new("fill for unknown order"))?;
        let id = if input.trade_id > 0 {
            input.trade_id.to_string()
        } else {
            format!(
                "{}:{}",
                input.internal_order_id,
                order.live.executed().saturating_add(steps)
            )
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

    fn commission_in_quote(
        &mut self,
        commission: f64,
        asset: Option<&str>,
        fill_price: f64,
    ) -> f64 {
        if !commission.is_finite() || commission == 0.0 {
            return 0.0;
        }
        match asset {
            None => commission,
            Some(a) if a.eq_ignore_ascii_case(&self.quote) => commission,
            Some(a) if a.eq_ignore_ascii_case(&self.base) => commission * fill_price,
            Some(other) => {
                if !self.warned_foreign_fee_asset {
                    self.warned_foreign_fee_asset = true;
                    crate::events::fee_estimated(
                        super::VENUE,
                        format_args!(
                            "commission in unexpected asset {other:?} (expected {} or {}); counting no fee",
                            self.quote, self.base
                        ),
                    );
                }
                0.0
            }
        }
    }
}

pub(crate) fn local_reject(
    now_ns: Timestamp,
    internal_order_id: &InternalOrderId,
    reason: RejectReason,
) -> VenueEvent {
    VenueEvent::local(OrderEvent::Rejected {
        timestamp: now_ns,
        internal_order_id: internal_order_id.clone(),
        reason,
        transaction_hash: None,
    })
}

fn replace_local_reject(
    now_ns: Timestamp,
    parent_id: &InternalOrderId,
    child_id: &InternalOrderId,
    reason: RejectReason,
) -> Vec<VenueEvent> {
    vec![
        VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now_ns,
            internal_order_id: parent_id.clone(),
            reason: RejectReason::BatchRolledBack,
            transaction_hash: None,
        }),
        local_reject(now_ns, child_id, reason),
    ]
}

/// Whether a refused cancel says the venue no longer has the order. `-2011`
/// covers every refused cancel, so only its "Unknown order" message counts:
/// after any other, such as "Market is closed.", the order may still rest.
pub(crate) fn cancel_found_no_order(code: i64, msg: &str) -> bool {
    code == -2013 || (code == -2011 && msg.to_ascii_lowercase().contains("unknown order"))
}

/// Map Based API error codes (`docs.based.trade/errors`) to specific `RejectReason`s.
pub(crate) fn classify_reject(code: i64, msg: &str, is_cancel: bool) -> RejectReason {
    let detail = format!("Based error {code}: {msg}");
    match code {
        -5022 => RejectReason::PostOnlyWouldCross(detail),
        -1003 | -1015 | -1008 => RejectReason::RateLimited(detail),
        -2011 | -2013 => {
            if is_cancel {
                RejectReason::OrderNotLive(detail)
            } else {
                RejectReason::ReplacedOrderGone
            }
        }
        -4001 | -4002 | -4014 | -4024 => RejectReason::InvalidPrice(detail),
        -4005..=-4003 => RejectReason::InvalidSize(detail),
        -4164 => RejectReason::BelowMinimumValue(detail),
        -1013 => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("notional") {
                RejectReason::BelowMinimumValue(detail)
            } else if lower.contains("price") {
                RejectReason::InvalidPrice(detail)
            } else if lower.contains("lot_size") || lower.contains("quantity") {
                RejectReason::InvalidSize(detail)
            } else {
                RejectReason::InvalidOrder(detail)
            }
        }
        -1100 | -1101 | -1102 | -1115 | -1116 | -1117 | -1121 | -1130 | -2022 | -4028 | -4059
        | -4061 | -5027 => RejectReason::InvalidOrder(detail),
        -2025 => RejectReason::NoFreeSlot(detail),
        -2010 | -2019 | -2027 | -4047 | -4048 | -4088 => RejectReason::VenueError(detail),
        _ => RejectReason::VenueError(detail),
    }
}

/// Whether an error response leaves the order/cancel outcome ambiguous on Atlas,
/// requiring reconnect reconciliation (`-1006`, `-1007`, or any 5xx other than `-1008`).
pub(crate) fn is_ambiguous_reply(status: Option<u16>, code: i64) -> bool {
    if matches!(code, -1006 | -1007) {
        return true;
    }
    // Based API returns HTTP 503 with -1008 when nothing was sent (budget busy).
    if code == -1008 {
        return false;
    }
    status.is_some_and(|s| s >= 500)
}

/// Whether an error code indicates an unrecoverable authentication/permission error.
pub(crate) fn is_fatal_auth_error(code: i64) -> bool {
    matches!(code, -2014 | -2015 | -1022)
}
