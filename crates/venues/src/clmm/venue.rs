//! Shared on-chain order-entry engine for Uniswap v3 and v4 via
//! `MonteClmmExecutor`.
//!
//! - IOC orders execute as single-pool swaps (`v3Swap` / `v4Swap`) capped by
//!   `sqrtPriceLimitX96`.
//! - GTC limit orders execute as single-sided concentrated-liquidity positions
//!   (`v3PlaceLimit` / `v4PlaceLimit`) snapped to `tick_spacing` with width
//!   `range_tick_spacings * tick_spacing`.
//! - Expected market-move refusals (`PostOnlyWouldCross`, `OrderNotLive`) are
//!   reported by `MonteClmmExecutor` via `LimitRejected` events on confirmed
//!   receipts so the adapter classifies them cleanly without revert escalation.
//! - When any pool `Swap` moves the pool's tick strictly past a resting range
//!   order's far edge, this venue immediately sends a burn (`v3CancelLimit` /
//!   `v4CancelLimit`) to lock in the fill before price can reverse.

use super::abi::{
    ClmmTarget, encode_cancel_all, encode_cancel_limit, encode_place_limit, encode_replace_limit,
    encode_swap,
};
use super::math::{
    human_to_raw, liquidity_for_base_quantity, price_to_sqrt_price_x96_word, snap_limit_range,
};
use crate::evm::gas_spent::GasSpent;
use crate::evm::live::PolledVenue;
use crate::evm::transport::{ChainTransport, SendWaker};
use crate::worker::VenueEvent;
use monte_core::{InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle,
};
use std::collections::{BTreeMap, HashMap};

pub(super) const QTY_EPSILON: f64 = 1e-12;

/// Gas limits of the executor's calls.
///
/// Monad charges the gas limit, not gas used, so spare gas costs money on every
/// call. Simulated MonteClmmExecutor calls (December 2026) needed at most 523k
/// to place and 602k to replace on Monad, on ticks where nobody has liquidity
/// yet, and 281k to cancel. The same place needs about 445k on Ethereum,
/// Arbitrum, and Base. A replace keeps the least room, about 8%, because it is
/// by far the most frequent call of a strategy that modifies its quotes. An
/// IOC needs about 28k more for each initialized tick it crosses, so its
/// default covers about 15.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClmmGas {
    pub place: u64,
    pub replace: u64,
    pub cancel: u64,
    pub ioc: u64,
    pub cancel_all_base: u64,
    pub cancel_all_per_order: u64,
}

impl Default for ClmmGas {
    fn default() -> Self {
        Self {
            place: 650_000,
            replace: 650_000,
            cancel: 400_000,
            ioc: 600_000,
            cancel_all_base: 200_000,
            // Twelve orders needed 1.57M in all. HyperEVM's small blocks hold
            // 3M, so a larger limit would refuse a cancel-all of fewer orders.
            cancel_all_per_order: 200_000,
        }
    }
}

impl ClmmGas {
    /// The limit of a cancel-all that burns `orders` orders.
    pub(super) fn cancel_all(&self, orders: usize) -> u64 {
        self.cancel_all_base.saturating_add(
            self.cancel_all_per_order
                .saturating_mul(orders.max(1) as u64),
        )
    }
}

/// Static pool and executor parameters validated against the chain at startup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClmmPoolParams {
    pub instrument: InstrumentId,
    pub chain_id: u64,
    pub target: ClmmTarget,
    pub executor: [u8; 20],
    /// `currency0`'s decimals (pool key order).
    pub base_decimals: u32,
    /// `currency1`'s decimals (pool key order).
    pub quote_decimals: u32,
    /// The pool's LP fee.
    pub fee_pips: u32,
    /// The protocol's own cut on v4, as `slot0` packs it: one 12-bit fee per
    /// direction, charged on top of the LP fee. Zero on v3.
    pub protocol_fee: u32,
    pub tick_spacing: i32,
    pub range_tick_spacings: u32,
    /// When true, `currency1` is the named base and `currency0` is the named quote.
    pub inverted: bool,
}

impl ClmmPoolParams {
    pub fn validate(&self) -> Result<(), ExecutionError> {
        if self.chain_id == 0 {
            return Err(ExecutionError::new("CLMM chain_id must be positive"));
        }
        if self.tick_spacing <= 0 {
            return Err(ExecutionError::new("CLMM tick_spacing must be positive"));
        }
        if self.range_tick_spacings == 0 {
            return Err(ExecutionError::new(
                "CLMM range_tick_spacings must be at least 1",
            ));
        }
        if self.fee_pips >= crate::univ4::PIPS_DENOMINATOR {
            return Err(ExecutionError::new("CLMM fee_pips out of range"));
        }
        Ok(())
    }

    /// Decimals of the named base (`currency0` when straight, `currency1` when inverted).
    pub(super) fn named_base_decimals(&self) -> u32 {
        if self.inverted {
            self.quote_decimals
        } else {
            self.base_decimals
        }
    }

    /// Whether a trade on `side` sells `currency0` for `currency1`.
    pub(super) fn zero_for_one(&self, side: Side) -> bool {
        (side == Side::Sell) ^ self.inverted
    }

    /// What a taker on `side` pays, in millionths: the pool's fee and, on v4,
    /// the protocol's cut.
    pub(super) fn taker_fee_pips(&self, side: Side) -> u32 {
        if self.zero_for_one(side) {
            crate::univ4::zero_for_one_fee(self.protocol_fee, self.fee_pips)
        } else {
            crate::univ4::one_for_zero_fee(self.protocol_fee, self.fee_pips)
        }
    }

    /// Whether a limit order on `side` rests below `currentTick` (100% `currency1`),
    /// matching `MonteClmmExecutor._isPostOnly`'s `isBuy` parameter.
    pub(super) fn rests_below_tick(&self, side: Side) -> bool {
        (side == Side::Buy) ^ self.inverted
    }
}

#[derive(Clone, Debug)]
pub(super) struct OrderState {
    pub(super) cloid: u64,
    pub(super) side: Side,
    pub(super) ioc: bool,
    pub(super) price: f64,
    pub(super) quantity: f64,
    pub(super) tick_lower: i32,
    pub(super) tick_upper: i32,
    pub(super) deposited0: u128,
    pub(super) deposited1: u128,
    pub(super) live: bool,
    pub(super) placed: bool,
    pub(super) auto_burning: bool,
}

#[derive(Clone, Debug)]
pub(super) enum PendingAction {
    Swap(InternalOrderId),
    PlaceLimit(InternalOrderId),
    CancelLimit {
        id: InternalOrderId,
        auto_burn: bool,
    },
    ReplaceLimit {
        parent: InternalOrderId,
        child: InternalOrderId,
    },
    CancelAll {
        ids: Vec<InternalOrderId>,
        before_cloid: u64,
    },
}

pub type FatalSweep<T> =
    Box<dyn FnOnce(&mut ClmmExecutionVenue<T>) -> Result<usize, ExecutionError> + Send>;

pub struct ClmmExecutionVenue<T> {
    pub(super) transport: T,
    pub(super) params: ClmmPoolParams,
    pub(super) gas: ClmmGas,
    pub(super) orders: BTreeMap<InternalOrderId, OrderState>,
    pub(super) cloid_to_id: HashMap<u64, InternalOrderId>,
    pub(super) pending: HashMap<String, PendingAction>,
    next_cloid: u64,
    next_fill_seq: u64,
    pub(super) health: Option<ExecutionError>,
    timings: Vec<TimedActionLifecycle>,
    fatal_sweep: Option<FatalSweep<T>>,
}

impl<T: ChainTransport> ClmmExecutionVenue<T> {
    pub fn new(transport: T, params: ClmmPoolParams) -> Result<Self, ExecutionError> {
        params.validate()?;
        Ok(Self {
            transport,
            params,
            gas: ClmmGas::default(),
            orders: BTreeMap::new(),
            cloid_to_id: HashMap::new(),
            pending: HashMap::new(),
            next_cloid: 1,
            next_fill_seq: 1,
            health: None,
            timings: Vec::new(),
            fatal_sweep: None,
        })
    }

    pub fn with_gas(mut self, gas: ClmmGas) -> Self {
        self.gas = gas;
        self
    }

    pub fn with_fatal_sweep(mut self, sweep: FatalSweep<T>) -> Self {
        self.fatal_sweep = Some(sweep);
        self
    }

    pub fn transport(&self) -> &T {
        &self.transport
    }

    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    pub fn params(&self) -> &ClmmPoolParams {
        &self.params
    }

    pub fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
        self.record_timings();
        std::mem::take(&mut self.timings)
    }

    pub fn has_left_book(&self, id: &InternalOrderId) -> bool {
        self.orders
            .get(id)
            .is_some_and(|order| order.placed && !order.live)
    }

    pub fn sweep_after_fatal(&mut self) -> Result<Option<usize>, ExecutionError> {
        let Some(sweep) = self.fatal_sweep.take() else {
            return Ok(None);
        };
        sweep(self).map(Some)
    }

    fn alloc_cloid(&mut self) -> u64 {
        let id = self.next_cloid;
        self.next_cloid = self.next_cloid.saturating_add(1);
        id
    }

    pub(super) fn next_fill_id(&mut self, tx_hash: &str) -> String {
        let seq = self.next_fill_seq;
        self.next_fill_seq += 1;
        format!("{tx_hash}:{seq}")
    }

    fn check_healthy(&mut self) -> Result<(), ExecutionError> {
        if let Some(err) = self.health.clone() {
            return Err(err);
        }
        if let Some(fault) = self.transport.fault() {
            self.health = Some(fault.clone());
            return Err(fault);
        }
        Ok(())
    }

    pub(super) fn has_pending_action(&self, id: &InternalOrderId) -> bool {
        let order_cloid = self.orders.get(id).map(|order| order.cloid);
        self.pending.values().any(|action| match action {
            PendingAction::Swap(x)
            | PendingAction::PlaceLimit(x)
            | PendingAction::CancelLimit { id: x, .. } => x == id,
            PendingAction::ReplaceLimit { parent, child } => parent == id || child == id,
            PendingAction::CancelAll { before_cloid, .. } => {
                order_cloid.is_none_or(|cloid| cloid < *before_cloid)
            }
        })
    }

    fn submit_swap(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        if request.post_only {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "IOC swaps cannot be post_only".to_owned(),
            )));
        }
        let raw_qty = human_to_raw(request.quantity, self.params.named_base_decimals())
            .map_err(|e| ExecutionError::rejecting(RejectReason::InvalidSize(e)))?;
        // Sells specify gross input. A fee change after this check is
        // protected by the executor's zero-output revert.
        if request.side == Side::Sell
            && super::math::net_swap_input(raw_qty, self.params.taker_fee_pips(request.side))
                .is_none_or(|net| net == 0)
        {
            return Err(ExecutionError::rejecting(RejectReason::InvalidSize(
                "swap fee consumes the entire input".to_owned(),
            )));
        }
        let raw_qty_i128 = i128::try_from(raw_qty).map_err(|_| {
            ExecutionError::rejecting(RejectReason::InvalidSize(
                "quantity overflows i128".to_owned(),
            ))
        })?;

        let sqrt_limit = price_to_sqrt_price_x96_word(
            request.price,
            self.params.base_decimals,
            self.params.quote_decimals,
            self.params.inverted,
        )
        .map_err(|e| ExecutionError::rejecting(RejectReason::InvalidPrice(e)))?;

        // Straight: Sell pays token0 -> token1 (zero_for_one = true).
        // Inverted: Buy pays token0 (quote) -> token1 (base) (zero_for_one = true).
        let zero_for_one = self.params.zero_for_one(request.side);
        // v3: positive = exactInput, negative = exactOutput.
        // v4: negative = exactInput, positive = exactOutput.
        // In both orientations, Sell = exactInput of named base and Buy = exactOutput of named base.
        let amount_specified = match (&self.params.target, request.side) {
            (ClmmTarget::V3 { .. }, Side::Sell) | (ClmmTarget::V4 { .. }, Side::Buy) => {
                raw_qty_i128
            }
            (ClmmTarget::V3 { .. }, Side::Buy) | (ClmmTarget::V4 { .. }, Side::Sell) => {
                -raw_qty_i128
            }
        };

        let cloid = self.alloc_cloid();
        let calldata = encode_swap(
            &self.params.target,
            zero_for_one,
            amount_specified,
            sqrt_limit,
            cloid,
        );
        let tx_hash = self
            .transport
            .send(calldata, self.gas.ioc)
            .map_err(|e| e.rejecting_as(RejectReason::NotSent))?;
        self.orders.insert(
            request.internal_order_id.clone(),
            OrderState {
                cloid,
                side: request.side,
                ioc: true,
                price: request.price,
                quantity: request.quantity,
                tick_lower: 0,
                tick_upper: 0,
                deposited0: 0,
                deposited1: 0,
                live: false,
                placed: false,
                auto_burning: false,
            },
        );
        self.cloid_to_id
            .insert(cloid, request.internal_order_id.clone());
        self.pending
            .insert(tx_hash, PendingAction::Swap(request.internal_order_id));
        Ok(())
    }

    fn submit_limit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        if !request.post_only {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "CLMM limit orders must be post_only".to_owned(),
            )));
        }
        let (tick_lower, tick_upper) = snap_limit_range(
            request.side,
            request.price,
            self.params.tick_spacing,
            self.params.range_tick_spacings,
            self.params.base_decimals,
            self.params.quote_decimals,
            self.params.inverted,
        )
        .map_err(|e| ExecutionError::rejecting(RejectReason::InvalidPrice(e)))?;

        let liquidity = liquidity_for_base_quantity(
            request.quantity,
            tick_lower,
            tick_upper,
            self.params.named_base_decimals(),
            self.params.inverted,
        )
        .map_err(|e| ExecutionError::rejecting(RejectReason::InvalidSize(e)))?;

        let cloid = self.alloc_cloid();
        let is_buy = self.params.rests_below_tick(request.side);
        let calldata = encode_place_limit(
            &self.params.target,
            tick_lower,
            tick_upper,
            liquidity,
            is_buy,
            cloid,
        );
        let tx_hash = self
            .transport
            .send(calldata, self.gas.place)
            .map_err(|e| e.rejecting_as(RejectReason::NotSent))?;
        self.orders.insert(
            request.internal_order_id.clone(),
            OrderState {
                cloid,
                side: request.side,
                ioc: false,
                price: request.price,
                quantity: request.quantity,
                tick_lower,
                tick_upper,
                deposited0: 0,
                deposited1: 0,
                live: false,
                placed: false,
                auto_burning: false,
            },
        );
        self.cloid_to_id
            .insert(cloid, request.internal_order_id.clone());
        self.pending.insert(
            tx_hash,
            PendingAction::PlaceLimit(request.internal_order_id),
        );
        Ok(())
    }

    fn record_timings(&mut self) {
        for (tx_hash, timing) in self.transport.send_timings() {
            if let Some(action) = self.pending.get(&tx_hash) {
                match action {
                    PendingAction::Swap(id)
                    | PendingAction::PlaceLimit(id)
                    | PendingAction::CancelLimit {
                        id,
                        auto_burn: false,
                    } => {
                        self.timings.push(TimedActionLifecycle {
                            internal_order_id: id.clone(),
                            timing,
                        });
                    }
                    PendingAction::ReplaceLimit { child, .. } => {
                        self.timings.push(TimedActionLifecycle {
                            internal_order_id: child.clone(),
                            timing,
                        });
                    }
                    PendingAction::CancelAll { ids, .. } => {
                        for id in ids {
                            self.timings.push(TimedActionLifecycle {
                                internal_order_id: id.clone(),
                                timing,
                            });
                        }
                    }
                    PendingAction::CancelLimit {
                        auto_burn: true, ..
                    } => {}
                }
            }
        }
    }

    pub fn try_poll(&mut self) -> Result<Vec<OrderEvent>, ExecutionError> {
        self.check_healthy()?;
        self.record_timings();
        let receipts = self.transport.poll()?;
        self.record_timings();
        let mut events = Vec::new();
        for receipt in receipts {
            // The transport hands over each receipt once, so settle the rest of
            // the batch after a failure. Dropping it would lose real fills.
            if let Err(err) = self.apply_receipt(receipt, &mut events) {
                self.health.get_or_insert(err);
            }
        }
        match &self.health {
            // With events to deliver, `check_health` reports the failure.
            Some(err) if events.is_empty() => Err(err.clone()),
            _ => Ok(events),
        }
    }
}

impl<T: ChainTransport> ExecutionVenue for ClmmExecutionVenue<T> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.check_healthy()?;
        if request.instrument != self.params.instrument {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                format!(
                    "unexpected instrument {} for {}",
                    request.instrument, self.params.instrument
                ),
            )));
        }
        if self.orders.contains_key(&request.internal_order_id) {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                format!("duplicate internal_order_id {}", request.internal_order_id),
            )));
        }
        let ioc = match request.order_type {
            OrderType::Ioc => true,
            OrderType::Limit => request.time_in_force == TimeInForce::Ioc,
        };
        if ioc {
            self.submit_swap(request)
        } else {
            self.submit_limit(request)
        }
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.check_healthy()?;
        if request.instrument != self.params.instrument {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                format!(
                    "unexpected instrument {} for {}",
                    request.instrument, self.params.instrument
                ),
            )));
        }
        let Some(order) = self.orders.get(&request.internal_order_id) else {
            return Err(ExecutionError::rejecting(RejectReason::OrderNotLive(
                "unknown order".to_owned(),
            )));
        };
        if order.ioc {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "IOC swaps cannot be cancelled".to_owned(),
            )));
        }
        if order.side != request.side {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "cancel side mismatch".to_owned(),
            )));
        }
        if let Some(vid) = &request.venue_order_id {
            if vid.as_str() != order.cloid.to_string() {
                return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                    "cancel venue_order_id mismatch".to_owned(),
                )));
            }
        }
        let pending_submit = self.pending.values().any(|a| {
            matches!(a, PendingAction::PlaceLimit(x) if x == &request.internal_order_id)
                || matches!(a, PendingAction::ReplaceLimit { child, .. } if child == &request.internal_order_id)
        });
        let has_other_pending = self.pending.values().any(|a| match a {
            PendingAction::PlaceLimit(x) if !order.live && x == &request.internal_order_id => false,
            PendingAction::ReplaceLimit { child, .. }
                if !order.live && child == &request.internal_order_id =>
            {
                false
            }
            PendingAction::Swap(x)
            | PendingAction::PlaceLimit(x)
            | PendingAction::CancelLimit { id: x, .. } => x == &request.internal_order_id,
            PendingAction::ReplaceLimit { parent, child } => {
                parent == &request.internal_order_id || child == &request.internal_order_id
            }
            PendingAction::CancelAll { before_cloid, .. } => order.cloid < *before_cloid,
        });
        if (!order.live && !pending_submit) || order.auto_burning {
            return Err(ExecutionError::rejecting(RejectReason::OrderNotLive(
                "order is not resting".to_owned(),
            )));
        }
        if has_other_pending {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "order already has a pending action".to_owned(),
            )));
        }
        let cloid = order.cloid;
        let calldata = encode_cancel_limit(&self.params.target, cloid);
        let tx_hash = self
            .transport
            .send(calldata, self.gas.cancel)
            .map_err(|e| e.rejecting_as(RejectReason::NotSent))?;
        self.pending.insert(
            tx_hash,
            PendingAction::CancelLimit {
                id: request.internal_order_id,
                auto_burn: false,
            },
        );
        Ok(())
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.check_healthy()?;
        if request.cancel.instrument != self.params.instrument
            || request.submit.instrument != self.params.instrument
        {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "replace instrument mismatch".to_owned(),
            )));
        }
        if request.submit.order_type != OrderType::Limit
            || request.submit.time_in_force != TimeInForce::Gtc
            || !request.submit.post_only
        {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "CLMM limit replace must be GTC post_only Limit".to_owned(),
            )));
        }
        if self.orders.contains_key(&request.submit.internal_order_id) {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                format!(
                    "duplicate internal_order_id {}",
                    request.submit.internal_order_id
                ),
            )));
        }
        let Some(parent) = self.orders.get(&request.cancel.internal_order_id) else {
            return Err(ExecutionError::rejecting(RejectReason::OrderNotLive(
                "replace parent not found".to_owned(),
            )));
        };
        if parent.side != request.cancel.side {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "replace parent side mismatch".to_owned(),
            )));
        }
        if let Some(vid) = &request.cancel.venue_order_id {
            if vid.as_str() != parent.cloid.to_string() {
                return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                    "replace parent venue_order_id mismatch".to_owned(),
                )));
            }
        }
        if !parent.live || parent.auto_burning {
            return Err(ExecutionError::rejecting(RejectReason::ReplacedOrderGone));
        }
        if self.has_pending_action(&request.cancel.internal_order_id) {
            return Err(ExecutionError::rejecting(RejectReason::InvalidOrder(
                "replace parent already has a pending action".to_owned(),
            )));
        }
        let old_cloid = parent.cloid;
        let (tick_lower, tick_upper) = snap_limit_range(
            request.submit.side,
            request.submit.price,
            self.params.tick_spacing,
            self.params.range_tick_spacings,
            self.params.base_decimals,
            self.params.quote_decimals,
            self.params.inverted,
        )
        .map_err(|e| ExecutionError::rejecting(RejectReason::InvalidPrice(e)))?;
        let liquidity = liquidity_for_base_quantity(
            request.submit.quantity,
            tick_lower,
            tick_upper,
            self.params.named_base_decimals(),
            self.params.inverted,
        )
        .map_err(|e| ExecutionError::rejecting(RejectReason::InvalidSize(e)))?;

        let new_cloid = self.alloc_cloid();
        let is_buy = self.params.rests_below_tick(request.submit.side);
        let calldata = encode_replace_limit(
            &self.params.target,
            old_cloid,
            new_cloid,
            tick_lower,
            tick_upper,
            liquidity,
            is_buy,
        );
        let tx_hash = self
            .transport
            .send(calldata, self.gas.replace)
            .map_err(|e| e.rejecting_as(RejectReason::NotSent))?;
        self.orders.insert(
            request.submit.internal_order_id.clone(),
            OrderState {
                cloid: new_cloid,
                side: request.submit.side,
                ioc: false,
                price: request.submit.price,
                quantity: request.submit.quantity,
                tick_lower,
                tick_upper,
                deposited0: 0,
                deposited1: 0,
                live: false,
                placed: false,
                auto_burning: false,
            },
        );
        self.cloid_to_id
            .insert(new_cloid, request.submit.internal_order_id.clone());
        self.pending.insert(
            tx_hash,
            PendingAction::ReplaceLimit {
                parent: request.cancel.internal_order_id,
                child: request.submit.internal_order_id,
            },
        );
        Ok(())
    }

    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        if let Err(err) = self.check_healthy() {
            return Err(BatchSendError {
                sent_internal_order_ids: Vec::new(),
                error: err,
            });
        }
        let ids: Vec<InternalOrderId> = cancels.into_iter().map(|c| c.internal_order_id).collect();
        // The executor burns every order it rests, which can be more than `ids`.
        let resting = self.orders.values().filter(|order| order.live).count()
            + self
                .pending
                .values()
                .filter(|action| matches!(action, PendingAction::PlaceLimit(_)))
                .count();
        let gas = self.gas.cancel_all(ids.len().max(resting));
        let calldata = encode_cancel_all(&self.params.target);
        match self.transport.send(calldata, gas) {
            Ok(tx_hash) => {
                let before_cloid = self.next_cloid;
                self.pending
                    .insert(tx_hash, PendingAction::CancelAll { ids, before_cloid });
                Ok(())
            }
            Err(err) => Err(BatchSendError {
                sent_internal_order_ids: Vec::new(),
                error: err.rejecting_as(RejectReason::NotSent),
            }),
        }
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        match self.try_poll() {
            Ok(events) => events,
            Err(err) => {
                self.health = Some(err);
                Vec::new()
            }
        }
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.check_healthy()
    }
}

impl<T: ChainTransport> PolledVenue for ClmmExecutionVenue<T> {
    fn try_poll(&mut self) -> Result<Vec<VenueEvent>, ExecutionError> {
        Ok(ClmmExecutionVenue::try_poll(self)?
            .into_iter()
            .map(VenueEvent::venue)
            .collect())
    }

    fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
        ClmmExecutionVenue::take_action_timings(self)
    }

    fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
        self.transport_mut().take_answer_times()
    }

    fn has_left_book(&self, id: &InternalOrderId) -> bool {
        ClmmExecutionVenue::has_left_book(self, id)
    }

    fn behind(&self) -> bool {
        self.transport().behind()
    }

    fn poll_waiting(&self) -> bool {
        self.transport().poll_waiting()
    }

    fn on_send_done(&mut self, waker: SendWaker) {
        self.transport_mut().on_send_done(waker);
    }

    fn read_off_thread(&mut self) -> Result<(), ExecutionError> {
        self.transport_mut().read_off_thread()
    }

    fn gas_spent(&self) -> GasSpent {
        self.transport().gas_spent()
    }

    fn sweep_after_fatal(&mut self) -> Result<Option<usize>, ExecutionError> {
        ClmmExecutionVenue::sweep_after_fatal(self)
    }

    fn supports_native_cancel_all(&self) -> bool {
        true
    }
}
