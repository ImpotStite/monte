mod reconcile;
use super::{
    ChainReceipt, ChainTransport, CrystalCall, CrystalEvent, CrystalGas, CrystalMarketParams,
    Result, error, invalid_order, not_live,
};
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use monte_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, Replacement, SubmitOrderRequest, TimedActionLifecycle,
};
use reconcile::apply;
use std::collections::{BTreeMap, HashMap};

#[derive(Clone)]
pub(super) struct Order {
    cloid: u16,
    side: Side,
    raw_price: u128,
    raw_size: u128,
    remaining: f64,
    live: bool,
    /// The order has rested on the book at some point.
    placed: bool,
    ioc: bool,
}
/// What a pending transaction does to the order it is keyed by. A replace is
/// keyed by the new order, which takes over the parent's cloid only once the
/// replace confirms.
#[derive(Clone)]
pub(super) enum Action {
    Submit,
    Cancel,
    Replace { parent: InternalOrderId },
}
#[derive(Clone, Default)]
pub(super) struct State {
    orders: BTreeMap<InternalOrderId, Order>,
    pending: HashMap<String, (InternalOrderId, Action)>,
    next_cloid: u16,
}

/// Submission returns once the transaction is sent; its receipt and maker
/// fills arrive through poll.
/// Use a dedicated account with no pre-existing orders. Internal order IDs are
/// never reused during a session. Crystal cloIds are reused only after confirmation
/// of a terminal state and resolution of all pending actions for that order.
///
/// A replace keeps the cloid: the parent and its replacement share it, but only
/// one of them is live at a time. The parent is live until the replace's
/// receipt is applied, so a fill confirmed before it belongs to the parent and
/// one after it to the replacement.
pub struct CrystalExecutionVenue<T> {
    transport: T,
    params: CrystalMarketParams,
    router: String,
    owner: String,
    deposited_balances: bool,
    gas: CrystalGas,
    state: State,
    health: Option<ExecutionError>,
    /// Send times not yet taken, keyed by the order each action is for.
    timings: Vec<TimedActionLifecycle>,
    /// Cancels whatever the account rests in the market, once, after a fatal
    /// error (see [`Self::sweep_after_fatal`]).
    fatal_sweep: Option<FatalSweep<T>>,
}

/// How a venue cancels the account's resting orders after a fatal error:
/// the startup cancels, through the account's own transactions.
pub(super) type FatalSweep<T> =
    Box<dyn FnOnce(&mut CrystalExecutionVenue<T>) -> Result<usize> + Send>;

impl<T: ChainTransport> CrystalExecutionVenue<T> {
    pub fn new(
        transport: T,
        params: CrystalMarketParams,
        router: String,
        owner: String,
        deposited_balances: bool,
    ) -> Result<Self> {
        params.validate()?;
        super::abi::address(&router)?;
        super::abi::address(&owner)?;
        Ok(Self {
            transport,
            params,
            router,
            owner,
            deposited_balances,
            gas: CrystalGas::default(),
            state: State {
                next_cloid: 1,
                ..State::default()
            },
            health: None,
            timings: Vec::new(),
            fatal_sweep: None,
        })
    }

    pub fn with_gas(mut self, gas: CrystalGas) -> Self {
        self.gas = gas;
        self
    }

    /// Cancel the account's resting orders with `sweep` after a fatal error.
    pub(super) fn with_fatal_sweep(mut self, sweep: FatalSweep<T>) -> Self {
        self.fatal_sweep = Some(sweep);
        self
    }

    /// After a fatal error, cancel whatever the account rests in the market
    /// and confirm none is left, as startup does. The venue's own state cannot
    /// be trusted by then, so this reads the account rather than cancelling
    /// the orders it knows of. Runs once; `None` when the venue has no sweep
    /// or has already run it.
    pub fn sweep_after_fatal(&mut self) -> Result<Option<usize>> {
        let Some(sweep) = self.fatal_sweep.take() else {
            return Ok(None);
        };
        sweep(self).map(Some)
    }
    pub fn transport(&self) -> &T {
        &self.transport
    }
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }
    pub fn market(&self) -> &CrystalMarketParams {
        &self.params
    }

    /// The order was resting and has since left the book (filled, canceled,
    /// or expired) with nothing pending for it: a confirmed terminal state the
    /// strategy may not have seen yet.
    pub fn has_left_book(&self, id: &InternalOrderId) -> bool {
        self.state.orders.get(id).is_some_and(|order| {
            !order.live
                && !order.ioc
                && !self.state.pending.values().any(|(pending, action)| {
                    pending == id || matches!(action, Action::Replace { parent } if parent == id)
                })
        })
    }

    /// The tracked order a cancel or replace names. With
    /// `allow_pending_submit`, also an order whose only pending action is its
    /// own submit or replace: the cloid is ours from the send, and this
    /// account's later nonce lands the cancel after it.
    fn existing(
        &self,
        id: &InternalOrderId,
        venue_id: &Option<VenueOrderId>,
        instrument: &monte_core::InstrumentId,
        side: Side,
        allow_pending_submit: bool,
    ) -> Result<&Order> {
        if instrument != &self.params.instrument {
            return Err(invalid_order("Crystal instrument mismatch"));
        }
        let order = self
            .state
            .orders
            .get(id)
            .ok_or_else(|| invalid_order("unknown internal order ID"))?;
        // The pending actions for this order: its own, keyed by its ID, or
        // a replace of it, keyed by the new order.
        let actions: Vec<(bool, &Action)> = self
            .state
            .pending
            .values()
            .filter(|(pending, action)| {
                pending == id || matches!(action, Action::Replace { parent } if parent == id)
            })
            .map(|(pending, action)| (pending == id, action))
            .collect();
        let pending_submit = allow_pending_submit
            && !order.live
            && matches!(
                actions.as_slice(),
                [(true, Action::Submit | Action::Replace { .. })]
            );
        if !(order.live || pending_submit) || order.ioc || order.side != side {
            return Err(not_live("Crystal order is not live on this side"));
        }
        if venue_id
            .as_ref()
            .is_some_and(|v| v.as_str() != order.cloid.to_string())
        {
            return Err(invalid_order("Crystal venue order ID mismatch"));
        }
        if !pending_submit && !actions.is_empty() {
            return Err(invalid_order("Crystal order already has a pending action"));
        }
        Ok(order)
    }
    /// Poll without treating a transport failure as fatal.
    ///
    /// The transport leaves its block cursor in place when a poll fails, so
    /// the next poll rereads the same blocks; the caller decides how many
    /// failures in a row to tolerate. A receipt that cannot be reconciled still
    /// stops the venue, since its state can no longer be trusted.
    pub fn try_poll(&mut self) -> Result<Vec<OrderEvent>> {
        if self.health.is_some() {
            return Ok(Vec::new());
        }
        let receipts = self.transport.poll()?;
        // Before the receipts are applied: applying one forgets which order
        // its transaction was for.
        self.collect_timings();
        let mut events = Vec::new();
        for receipt in receipts {
            let mut staged = self.state.clone();
            match apply(
                &mut staged,
                &self.params,
                &self.router,
                &self.owner,
                receipt,
            ) {
                Ok(new) => {
                    self.state = staged;
                    events.extend(new);
                }
                Err(e) => {
                    self.health = Some(e);
                    break;
                }
            }
        }
        Ok(events)
    }

    /// When each sent action's call started and returned, for the strategy's
    /// action records. A replace is timed under its new order.
    pub fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
        self.collect_timings();
        std::mem::take(&mut self.timings)
    }

    fn collect_timings(&mut self) {
        for (hash, timing) in self.transport.send_timings() {
            if let Some((id, _)) = self.state.pending.get(&hash) {
                self.timings
                    .push(TimedActionLifecycle::new(id.clone(), timing));
            }
        }
    }

    fn send(&mut self, id: InternalOrderId, action: Action, call: CrystalCall) -> Result<()> {
        let data = call
            .encode(&self.params.market_address, self.deposited_balances)
            .map_err(|error| error.or_rejecting_as(RejectReason::InvalidOrder))?;
        // A send that fails (fetching the nonce, signing) leaves nothing on
        // chain; one that stops sending faults the transport, which
        // check_health reports.
        let hash = self
            .transport
            .send(data, call.gas_limit(&self.gas))
            .map_err(|error| error.rejecting_as(RejectReason::NotSent))?;
        if self.state.pending.insert(hash, (id, action)).is_some() {
            self.health = Some(error("duplicate Crystal transaction hash"));
            // The transaction has already been submitted. Do not report a safe
            // rejection to the order manager; check_health stops the runner.
        }
        Ok(())
    }
}

impl<T: ChainTransport> ExecutionVenue for CrystalExecutionVenue<T> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<()> {
        self.check_health()?;
        if request.instrument != self.params.instrument {
            return Err(invalid_order("Crystal instrument mismatch"));
        }
        if self.state.orders.contains_key(&request.internal_order_id) {
            return Err(invalid_order("internal order ID cannot be reused"));
        }
        let ioc = request.order_type == OrderType::Ioc || request.time_in_force == TimeInForce::Ioc;
        if ioc && request.post_only {
            return Err(invalid_order("IOC cannot be post-only"));
        }
        if !ioc && !request.post_only {
            return Err(invalid_order(
                "Crystal GTC requires post_only=true; use IOC for taking liquidity",
            ));
        }
        let price = self
            .params
            .raw_price(request.price)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidPrice))?;
        let base = self
            .params
            .raw_base(request.quantity)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidSize))?;
        let cloid = if ioc {
            0
        } else {
            (0..1023)
                .map(|offset| 1 + (self.state.next_cloid - 1 + offset) % 1023)
                .find(|candidate| {
                    !self.state.orders.iter().any(|(id, order)| {
                        order.cloid == *candidate
                            && (order.live
                                || self
                                    .state
                                    .pending
                                    .values()
                                    .any(|(pending, _)| pending == id))
                    })
                })
                .ok_or_else(|| {
                    ExecutionError::rejecting(RejectReason::NoFreeSlot(
                        "all 1023 Crystal cloids are in use".to_owned(),
                    ))
                })?
        };
        let size = if ioc {
            base
        } else {
            self.params
                .resting_size(request.side, price, base)
                .map_err(|error| error.or_rejecting_as(RejectReason::InvalidSize))?
        };
        let call = if ioc {
            CrystalCall::Ioc {
                side: request.side,
                price,
                base_size: base,
            }
        } else {
            CrystalCall::Limit {
                side: request.side,
                price,
                size,
                cloid,
            }
        };
        self.send(request.internal_order_id.clone(), Action::Submit, call)?;
        if !ioc {
            self.state.next_cloid = 1 + cloid % 1023;
        }
        self.state.orders.insert(
            request.internal_order_id,
            Order {
                cloid,
                side: request.side,
                raw_price: price,
                raw_size: size,
                remaining: request.quantity,
                live: false,
                placed: false,
                ioc,
            },
        );
        Ok(())
    }
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<()> {
        self.check_health()?;
        let cloid = self
            .existing(
                &request.internal_order_id,
                &request.venue_order_id,
                &request.instrument,
                request.side,
                true,
            )?
            .cloid;
        self.send(
            request.internal_order_id,
            Action::Cancel,
            CrystalCall::Cancel { cloid },
        )
    }
    /// One `replaceOrder` call: Crystal cancels the parent and rests the new
    /// order under the same cloid, or reverts both.
    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<()> {
        self.check_health()?;
        let ReplaceOrderRequest { cancel, submit } = request;
        if submit.instrument != self.params.instrument {
            return Err(invalid_order("Crystal instrument mismatch"));
        }
        if self.state.orders.contains_key(&submit.internal_order_id) {
            return Err(invalid_order("internal order ID cannot be reused"));
        }
        if submit.side != cancel.side
            || submit.order_type != OrderType::Limit
            || submit.time_in_force != TimeInForce::Gtc
            || !submit.post_only
        {
            return Err(invalid_order(
                "Crystal replaces a resting order with a post-only GTC limit on the same side",
            ));
        }
        let cloid = self
            .existing(
                &cancel.internal_order_id,
                &cancel.venue_order_id,
                &cancel.instrument,
                cancel.side,
                false,
            )?
            .cloid;
        let price = self
            .params
            .raw_price(submit.price)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidPrice))?;
        let base = self
            .params
            .raw_base(submit.quantity)
            .map_err(|error| error.rejecting_as(RejectReason::InvalidSize))?;
        let size = self
            .params
            .resting_size(submit.side, price, base)
            .map_err(|error| error.or_rejecting_as(RejectReason::InvalidSize))?;
        self.send(
            submit.internal_order_id.clone(),
            Action::Replace {
                parent: cancel.internal_order_id,
            },
            CrystalCall::Replace { cloid, price, size },
        )?;
        self.state.orders.insert(
            submit.internal_order_id,
            Order {
                cloid,
                side: submit.side,
                raw_price: price,
                raw_size: size,
                remaining: submit.quantity,
                live: false,
                placed: false,
                ioc: false,
            },
        );
        Ok(())
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        match self.try_poll() {
            Ok(events) => events,
            Err(error) => {
                self.health = Some(error);
                Vec::new()
            }
        }
    }
    fn check_health(&mut self) -> Result<()> {
        if self.health.is_none() {
            self.health = self.transport.fault();
        }
        self.health.clone().map_or(Ok(()), Err)
    }
}
