use crate::fill_ids::FillIds;
use crate::transitions::{
    add_better_price_shares, apply_accepted, apply_cancel_accepted, apply_cancel_rejected,
    apply_expired, apply_fill, apply_fill_reversed, apply_left_book, apply_rejected,
    validate_positive_finite,
};
use crate::{
    CancelOrderIdentifier, CancelOrderRequest, LiveOrder, OrderEvent, OrderManagerError,
    OrderRequest, OrderStatus, ReplaceOrderRequest, SubmitOrderRequest,
};
use monte_actors::{ActorOrderStatus, InFlightIoc, OrderIntent, RestingOrder};
use monte_core::OrderIdBuffer;
use monte_core::venue_capabilities::{modify_total_rule, venue_capabilities_for_instrument};
use monte_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, StrategyId, TimeInForce, Timestamp,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// How long an order that ended without filling completely (`Canceled`,
/// `Rejected`, or `Expired`) stays in the order manager. A fill can still
/// arrive for a canceled order after the cancel (see
/// `apply_fill_after_cancel`), so it is kept well past that; then it is
/// pruned, or a long run would keep every order it ever placed.
pub const PRUNED_ORDER_RETENTION_NS: Timestamp = 120 * 1_000_000_000;

/// Bound outstanding modifies on each Actor side, including requests
/// still waiting for replies after a newer modify was acknowledged.
pub const MAX_PIPELINED_MODIFY_DEPTH: usize = 8;

mod store;
use store::OrderStore;

// Usually one bid and ask plus their replacements. Preserve nonce order on spill.
type RestingIds = smallvec::SmallVec<[(u64, InternalOrderId); 4]>;

pub struct OrderManager {
    strategy_id: StrategyId,
    next_nonce: u64,
    id_buffers: [OrderIdBuffer; 2],
    undo_scratch: Vec<OrderUndo>,
    modify_total_fixed_at_intent: bool,
    default_cancel_identifier: CancelOrderIdentifier,
    cancel_identifiers_by_instrument: BTreeMap<InstrumentId, CancelOrderIdentifier>,
    orders: OrderStore,
    resting_order_ids_by_actor_instrument: BTreeMap<RestingOrderIndexKey, RestingIds>,
    open_ioc_ids_by_actor_instrument: BTreeMap<RestingOrderIndexKey, BTreeSet<InternalOrderId>>,
    /// Orders in the order they ended without filling completely, with
    /// when, for pruning.
    ended_unfilled: VecDeque<(Timestamp, InternalOrderId)>,
    /// Orders in the order they filled completely, with when, for pruning.
    /// Empty unless `prunes_filled_orders`.
    ended_filled: VecDeque<(Timestamp, InternalOrderId)>,
    prunes_filled_orders: bool,
    /// Orders removed by [`Self::revert_unsent_requests`] after their nonce
    /// was already issued. Excluded from [`Self::was_pruned`] so an unexpected
    /// venue event (such as a fill for a request the transport failed to mark
    /// as sent) fails with `UnknownOrder` instead of being silently dropped.
    reverted_order_ids: BTreeSet<InternalOrderId>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct RestingOrderIndexKey {
    actor_id: ActorId,
    instrument: InstrumentId,
}

struct OrderDraft {
    actor_id: ActorId,
    instrument: InstrumentId,
    side: Side,
    order_type: OrderType,
    time_in_force: TimeInForce,
    price: f64,
    quantity: f64,
    post_only: bool,
}

impl OrderManager {
    pub fn new(strategy_id: impl Into<StrategyId>) -> Self {
        Self {
            strategy_id: strategy_id.into(),
            next_nonce: 1,
            id_buffers: Default::default(),
            undo_scratch: Vec::new(),
            modify_total_fixed_at_intent: false,
            default_cancel_identifier: CancelOrderIdentifier::default(),
            cancel_identifiers_by_instrument: BTreeMap::new(),
            orders: OrderStore::default(),
            resting_order_ids_by_actor_instrument: BTreeMap::new(),
            open_ioc_ids_by_actor_instrument: BTreeMap::new(),
            ended_unfilled: VecDeque::new(),
            ended_filled: VecDeque::new(),
            prunes_filled_orders: false,
            reverted_order_ids: BTreeSet::new(),
        }
    }

    /// In simulation the intent fixes a modify's total quantity immediately
    /// ([`modify_total_rule`]). Live, the worker computes it later using its
    /// own fill state.
    pub fn with_modify_total_fixed_at_intent(mut self, enabled: bool) -> Self {
        self.modify_total_fixed_at_intent = enabled;
        self
    }

    /// Also prune an order that filled completely, on the same schedule as one
    /// that did not. Only for simulation, where a long batch would otherwise
    /// keep every filled order of every case. A live venue can report a fill
    /// twice, or cancel one, long after the order filled; the kept order is
    /// what recognizes it.
    pub fn with_filled_order_pruning(mut self, enabled: bool) -> Self {
        self.prunes_filled_orders = enabled;
        self
    }

    pub fn with_cancel_identifier(mut self, cancel_identifier: CancelOrderIdentifier) -> Self {
        self.default_cancel_identifier = cancel_identifier;
        self
    }

    pub fn with_cancel_identifier_for_instrument(
        mut self,
        instrument: impl Into<InstrumentId>,
        cancel_identifier: CancelOrderIdentifier,
    ) -> Self {
        self.cancel_identifiers_by_instrument
            .insert(instrument.into(), cancel_identifier);
        self
    }

    pub fn strategy_id(&self) -> &StrategyId {
        &self.strategy_id
    }

    pub fn cancel_identifier(&self) -> CancelOrderIdentifier {
        self.default_cancel_identifier
    }

    pub fn cancel_identifier_for(&self, instrument: &InstrumentId) -> CancelOrderIdentifier {
        self.cancel_identifiers_by_instrument
            .get(instrument)
            .copied()
            .unwrap_or(self.default_cancel_identifier)
    }

    /// Borrow retained orders without sorting. Iteration order is unspecified.
    pub fn unordered_values(&self) -> impl Iterator<Item = &LiveOrder> {
        self.orders.values()
    }

    /// Borrow all retained orders in the same ID order as `orders().values()`.
    pub fn ordered_values(&self) -> impl ExactSizeIterator<Item = &LiveOrder> {
        self.orders.ordered_values()
    }

    /// Compatibility snapshot. The first read after mutation clones all retained
    /// orders and the next mutation drops the copy. Prefer `ordered_values`
    /// for scans and `live_order` for lookups.
    pub fn orders(&self) -> &BTreeMap<InternalOrderId, LiveOrder> {
        self.orders.sorted()
    }

    pub fn live_order(&self, internal_order_id: &InternalOrderId) -> Option<&LiveOrder> {
        self.orders.get(internal_order_id)
    }

    /// Resting orders in creation order, oldest first, including pending requests.
    pub fn resting_orders_for(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
    ) -> Vec<RestingOrder> {
        let mut orders = Vec::new();
        self.resting_orders_into(actor_id, instrument, &mut orders);
        orders
    }

    /// Replace the contents of a reusable buffer in the same creation order
    /// as [`Self::resting_orders_for`].
    pub fn resting_orders_into(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        orders: &mut Vec<RestingOrder>,
    ) {
        orders.clear();
        orders.extend(
            self.resting_order_ids(actor_id, instrument)
                .filter_map(|internal_order_id| self.orders.get(internal_order_id))
                .map(|order| self.resting_order_for_actor(order)),
        );
    }

    fn resting_order_for_actor(&self, order: &LiveOrder) -> RestingOrder {
        let mut resting = resting_order_from_live_order(order);
        // A full fill consumes the shared cloid. A cancel or reject of
        // one version alone says nothing about later pending modifies.
        if Self::is_doomed_modify(&self.orders, order) {
            resting.status = ActorOrderStatus::PendingCancel;
        }
        resting
    }

    /// This strategy's orders on `instrument` that the venue's book shows:
    /// accepted good-til-cancelled orders not yet filled, cancelled, or
    /// expired, including one whose cancel or modify the venue has not
    /// answered. A submit the venue has not acknowledged is not on it yet.
    pub fn orders_on_venue_book<'a>(
        &'a self,
        instrument: &'a InstrumentId,
    ) -> impl Iterator<Item = &'a LiveOrder> + 'a {
        self.resting_order_ids_by_actor_instrument
            .iter()
            .filter(move |(key, _)| &key.instrument == instrument)
            .flat_map(|(_, ids)| ids.iter().map(|(_, id)| id))
            .filter_map(|internal_order_id| self.orders.get(internal_order_id))
            .filter(|order| {
                order.time_in_force == TimeInForce::Gtc
                    && matches!(
                        order.status,
                        OrderStatus::Resting | OrderStatus::PendingCancel
                    )
            })
    }

    /// Whether any order can still fill: a resting order, including one
    /// whose submit or cancel the venue has not answered, or an open IOC.
    pub fn has_open_orders(&self) -> bool {
        !self.resting_order_ids_by_actor_instrument.is_empty()
            || !self.open_ioc_ids_by_actor_instrument.is_empty()
    }

    /// The actor's open IOC orders on `instrument`, per side: their unfilled
    /// quantity and their most aggressive limit.
    pub fn in_flight_ioc_for(&self, actor_id: &ActorId, instrument: &InstrumentId) -> InFlightIoc {
        if self.open_ioc_ids_by_actor_instrument.is_empty() {
            return InFlightIoc::default();
        }
        let key = RestingOrderIndexKey {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
        };
        let mut in_flight = InFlightIoc::default();
        for order in self
            .open_ioc_ids_by_actor_instrument
            .get(&key)
            .into_iter()
            .flatten()
            .filter_map(|internal_order_id| self.orders.get(internal_order_id))
        {
            match order.side {
                Side::Buy => {
                    in_flight.buy += order.remaining_quantity;
                    in_flight.buy_limit = Some(
                        in_flight
                            .buy_limit
                            .map_or(order.price, |p| p.max(order.price)),
                    );
                }
                Side::Sell => {
                    in_flight.sell += order.remaining_quantity;
                    in_flight.sell_limit = Some(
                        in_flight
                            .sell_limit
                            .map_or(order.price, |p| p.min(order.price)),
                    );
                }
            }
        }
        in_flight
    }

    pub fn apply_intents(
        &mut self,
        intents: impl IntoIterator<Item = OrderIntent>,
        timestamp: Timestamp,
    ) -> Result<Vec<OrderRequest>, OrderManagerError> {
        self.apply_intents_inline(intents, timestamp)
            .map(crate::OrderRequests::into_vec)
    }

    pub fn apply_intents_inline(
        &mut self,
        intents: impl IntoIterator<Item = OrderIntent>,
        timestamp: Timestamp,
    ) -> Result<crate::OrderRequests, OrderManagerError> {
        self.prune_ended(timestamp);
        let saved_next_nonce = self.next_nonce;
        let mut requests = crate::OrderRequests::new();
        let mut undo_log = std::mem::take(&mut self.undo_scratch);
        let result = (|| {
            for intent in intents {
                match intent {
                    OrderIntent::SubmitLimit {
                        actor_id,
                        instrument,
                        side,
                        price,
                        quantity,
                        post_only,
                    } => {
                        requests.push(self.submit_order(
                            OrderDraft {
                                actor_id,
                                instrument,
                                side,
                                order_type: OrderType::Limit,
                                time_in_force: TimeInForce::Gtc,
                                price,
                                quantity,
                                post_only,
                            },
                            timestamp,
                            &mut undo_log,
                        )?);
                    }
                    OrderIntent::SubmitIoc {
                        actor_id,
                        instrument,
                        side,
                        limit_price,
                        quantity,
                    } => {
                        requests.push(self.submit_order(
                            OrderDraft {
                                actor_id,
                                instrument,
                                side,
                                order_type: OrderType::Ioc,
                                time_in_force: TimeInForce::Ioc,
                                price: limit_price,
                                quantity,
                                post_only: false,
                            },
                            timestamp,
                            &mut undo_log,
                        )?);
                    }
                    OrderIntent::ModifyLimit {
                        actor_id,
                        instrument,
                        side,
                        price,
                        quantity,
                    } => {
                        if let Some(request) = self.replace_one(
                            &actor_id,
                            &instrument,
                            side,
                            price,
                            quantity,
                            timestamp,
                            &mut undo_log,
                        )? {
                            requests.push(request);
                        }
                    }
                    OrderIntent::Cancel {
                        actor_id,
                        instrument,
                        side,
                    } => {
                        if let Some(request) =
                            self.cancel_one(actor_id, instrument, side, timestamp, &mut undo_log)
                        {
                            requests.push(request);
                        }
                    }
                    OrderIntent::CancelOrder {
                        actor_id,
                        instrument,
                        internal_order_id,
                    } => {
                        if let Some(request) = self.cancel_order(
                            &actor_id,
                            &instrument,
                            &internal_order_id,
                            timestamp,
                            &mut undo_log,
                        ) {
                            requests.push(request);
                        }
                    }
                    OrderIntent::CancelAllForSide {
                        actor_id,
                        instrument,
                        side,
                    } => {
                        requests.extend(self.cancel_all_for_actor(
                            &actor_id,
                            &instrument,
                            Some(side),
                            timestamp,
                            &mut undo_log,
                        )?);
                    }
                    OrderIntent::CancelAllForActor {
                        actor_id,
                        instrument,
                    } => {
                        requests.extend(self.cancel_all_for_actor(
                            &actor_id,
                            &instrument,
                            None,
                            timestamp,
                            &mut undo_log,
                        )?);
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.rollback_undo_log(&mut undo_log);
            self.undo_scratch = undo_log;
            self.next_nonce = saved_next_nonce;
            return Err(error);
        }
        undo_log.clear();
        self.undo_scratch = undo_log;
        Ok(requests)
    }

    /// Roll back local order state for requests that were never sent to the
    /// venue. Iterates in reverse so a submit and a later cancel or pipelined
    /// replace in the same batch unwind cleanly.
    pub fn revert_unsent_requests(&mut self, requests: &[OrderRequest]) {
        for request in requests.iter().rev() {
            self.revert_unsent_request(request);
        }
    }

    fn revert_unsent_request(&mut self, request: &OrderRequest) {
        match request {
            OrderRequest::Submit(submit) => {
                if let Some(removed) = self.remove_pending_submit(&submit.internal_order_id) {
                    self.reverted_order_ids
                        .insert(submit.internal_order_id.clone());
                    if let Some(parent_id) = removed.parent_internal_order_id
                        && let Some(parent) = self.orders.get_mut(&parent_id)
                        && parent.replaced_by.as_ref() == Some(&submit.internal_order_id)
                    {
                        parent.replaced_by = None;
                    }
                }
            }
            OrderRequest::Cancel(cancel) => {
                if let Some(order) = self.orders.get_mut(&cancel.internal_order_id)
                    && order.replaced_by.is_none()
                {
                    revert_pending_cancel_status(order);
                }
            }
            OrderRequest::Replace(replace) => {
                if self
                    .remove_pending_submit(&replace.submit.internal_order_id)
                    .is_some()
                {
                    self.reverted_order_ids
                        .insert(replace.submit.internal_order_id.clone());
                    if let Some(parent) = self.orders.get_mut(&replace.cancel.internal_order_id)
                        && parent.replaced_by.as_ref() == Some(&replace.submit.internal_order_id)
                    {
                        parent.replaced_by = None;
                        revert_pending_cancel_status(parent);
                    }
                }
            }
        }
    }

    fn remove_pending_submit(&mut self, internal_order_id: &InternalOrderId) -> Option<LiveOrder> {
        if self
            .orders
            .get(internal_order_id)
            .is_some_and(|order| order.status == OrderStatus::PendingSubmit)
        {
            self.remove_order_and_indices(internal_order_id)
        } else {
            None
        }
    }

    fn rollback_undo_log(&mut self, undo_log: &mut Vec<OrderUndo>) {
        for undo in undo_log.drain(..).rev() {
            match undo {
                OrderUndo::RemoveOrder(internal_order_id) => {
                    self.remove_order_and_indices(&internal_order_id);
                }
                OrderUndo::RestoreOrder {
                    internal_order_id,
                    status,
                    updated_timestamp,
                    replaced_by,
                } => {
                    if let Some(order) = self.orders.get_mut(&internal_order_id) {
                        order.status = status;
                        order.updated_timestamp = updated_timestamp;
                        order.replaced_by = replaced_by;
                    }
                }
            }
        }
    }

    fn remove_order_and_indices(
        &mut self,
        internal_order_id: &InternalOrderId,
    ) -> Option<LiveOrder> {
        let order = self.orders.remove(internal_order_id)?;
        let key = RestingOrderIndexKey::from_order(&order);
        if order.is_resting() {
            self.remove_resting_order_id(&key, order.nonce);
        }
        if order.is_open_ioc() {
            self.remove_open_ioc_order_id(&key, internal_order_id);
        }
        Some(order)
    }

    pub fn apply_order_event(
        &mut self,
        event: OrderEvent,
    ) -> Result<Option<OrderEvent>, OrderManagerError> {
        if let OrderEvent::GroupFill {
            timestamp,
            internal_order_id,
            fill,
        } = event
        {
            return self.apply_group_fill(timestamp, internal_order_id, *fill);
        }
        let internal_order_id = event.internal_order_id().clone();
        if !self.orders.contains_key(&internal_order_id) && self.was_pruned(&internal_order_id) {
            if let OrderEvent::Filled {
                fill_id,
                side,
                price,
                quantity,
                ..
            } = event
            {
                return Err(OrderManagerError::PrunedOrderFill {
                    internal_order_id,
                    fill_id,
                    side,
                    price,
                    quantity,
                });
            }
            // Its fill still counts in the position, so it cannot be skipped.
            if matches!(event, OrderEvent::FillReversed { .. }) {
                return Err(OrderManagerError::UnknownOrder(internal_order_id));
            }
            return Ok(None);
        }
        let index_update = {
            let order = self
                .orders
                .get_mut(&internal_order_id)
                .ok_or_else(|| OrderManagerError::UnknownOrder(internal_order_id.clone()))?;
            let was_ended_unfilled = is_pruned_status(order.status);
            let key = RestingOrderIndexKey::from_order(order);
            let was_resting = order.is_resting();
            let was_open_ioc = order.is_open_ioc();

            let changed = match &event {
                OrderEvent::GroupFill { .. } => unreachable!(),
                OrderEvent::Accepted {
                    timestamp,
                    venue_order_id,
                    ..
                } => apply_accepted(order, *timestamp, venue_order_id.clone())?,
                OrderEvent::Rejected {
                    timestamp, reason, ..
                } => apply_rejected(order, *timestamp, reason)?,
                OrderEvent::CancelAccepted { timestamp, .. } => {
                    apply_cancel_accepted(order, *timestamp)?
                }
                OrderEvent::CancelRejected {
                    timestamp, reason, ..
                } => apply_cancel_rejected(order, *timestamp, reason)?,
                OrderEvent::Filled {
                    timestamp,
                    fill_id,
                    liquidity,
                    side,
                    price,
                    quantity,
                    fee_quote,
                    left_book,
                    ..
                } => {
                    let simulated = self.modify_total_fixed_at_intent;
                    let before = (order.quantity, order.remaining_quantity);
                    if !simulated && !order.fill_ids.contains(fill_id) {
                        add_better_price_shares(order, *price, *quantity);
                    }
                    let filled = apply_fill(
                        order, *timestamp, fill_id, *liquidity, *side, *price, *quantity,
                        *fee_quote,
                    )
                    .inspect_err(|_| {
                        // A refused fill brings no shares.
                        (order.quantity, order.remaining_quantity) = before;
                    })?;
                    if filled && *left_book {
                        apply_left_book(order, *timestamp);
                    }
                    filled
                }
                OrderEvent::FillReversed {
                    timestamp,
                    fill_id,
                    side,
                    quantity,
                    fee_quote,
                    ..
                } => apply_fill_reversed(order, *timestamp, fill_id, *side, *quantity, *fee_quote)?,
                OrderEvent::Expired { timestamp, .. } => apply_expired(order, *timestamp)?,
            };
            if !was_ended_unfilled && is_pruned_status(order.status) {
                self.ended_unfilled
                    .push_back((event.timestamp(), internal_order_id.clone()));
            }

            RestingIndexUpdate {
                key,
                nonce: order.nonce,
                internal_order_id: internal_order_id.clone(),
                was_resting,
                is_resting: order.is_resting(),
                was_open_ioc,
                is_open_ioc: order.is_open_ioc(),
                changed,
            }
        };

        let changed = index_update.changed;
        self.apply_resting_index_update(index_update);
        if changed && let OrderEvent::Filled { quantity, .. } = &event {
            self.adjust_modify_total(&internal_order_id, *quantity);
            self.orders.archive_fill(&internal_order_id);
            if self.prunes_filled_orders
                && self.orders[&internal_order_id].status == OrderStatus::Filled
            {
                self.ended_filled
                    .push_back((event.timestamp(), internal_order_id));
            }
        }
        Ok(changed.then_some(event))
    }

    /// Keep the actual trade on a closed record per venue order. Never
    /// expose that record as a quote or assign the trade to a candidate.
    fn apply_group_fill(
        &mut self,
        timestamp: Timestamp,
        id: InternalOrderId,
        fill: crate::GroupFill,
    ) -> Result<Option<OrderEvent>, OrderManagerError> {
        let invalid = || OrderManagerError::InvalidOrder {
            field: "group_fill",
            message: "expected unanswered orders in one modify chain".into(),
        };
        if fill.candidates.len() < 2
            || id != fill.accounting_id()
            // A venue ID containing separators could otherwise impersonate
            // a future order with the same numeric suffix.
            || id.nonce_hint().is_some()
            || fill.candidates.windows(2).any(|pair| pair[0] >= pair[1])
            || fill.fill_id.is_empty()
            || fill.venue_order_id.as_str().is_empty()
        {
            return Err(invalid());
        }
        let mut record = if let Some(record) = self.orders.get(&id) {
            if record.group_members.as_deref() != Some(fill.candidates.as_slice())
                || record.venue_order_id.as_ref() != Some(&fill.venue_order_id)
            {
                return Err(invalid());
            }
            record.clone()
        } else {
            let first = self.orders.get(&fill.candidates[0]).ok_or_else(invalid)?;
            let root = first
                .modify_root
                .as_ref()
                .unwrap_or(&first.internal_order_id);
            // The adapter matched price and size in venue units. The original
            // floats can differ even when both orders encode identically.
            let mut all_canceling = true;
            for key in &fill.candidates {
                let member = self.orders.get(key).ok_or_else(invalid)?;
                if member.modify_root.as_ref().unwrap_or(key) != root
                    || member.actor_id != first.actor_id
                    || member.instrument != first.instrument
                    || member.side != first.side
                    || member.venue_order_id.is_some()
                    || member.filled_quantity != 0.0
                    || !matches!(
                        member.status,
                        OrderStatus::PendingSubmit | OrderStatus::PendingSubmitAndCancel
                    )
                {
                    return Err(invalid());
                }
                all_canceling &= member.status == OrderStatus::PendingSubmitAndCancel;
            }
            LiveOrder {
                internal_order_id: id.clone(),
                venue_order_id: Some(fill.venue_order_id),
                group_members: Some(fill.candidates.into_boxed_slice()),
                status: OrderStatus::Canceled,
                filled_while_canceling: all_canceling,
                remaining_quantity: 0.0,
                replaced_by: None,
                parent_internal_order_id: None,
                modify_root: Some(root.clone()),
                created_timestamp: timestamp,
                ..first.clone()
            }
        };
        if !apply_fill(
            &mut record,
            timestamp,
            &fill.fill_id,
            fill.liquidity,
            fill.side,
            fill.price,
            fill.quantity,
            fill.fee_quote,
        )? {
            return Ok(None);
        }
        if self.orders.insert_group(id.clone(), record).is_none() {
            self.ended_unfilled.push_back((timestamp, id.clone()));
        }
        Ok(Some(OrderEvent::Filled {
            timestamp,
            internal_order_id: id,
            fill_id: fill.fill_id,
            liquidity: fill.liquidity,
            side: fill.side,
            price: fill.price,
            quantity: fill.quantity,
            fee_quote: fill.fee_quote,
            transaction_hash: fill.transaction_hash,
            left_book: false,
        }))
    }

    /// Some venues' modifies name a total quantity. A late fill on a replaced
    /// order consumes capacity on successors whose total is fixed. The fill itself
    /// belongs only to the original order, including its fee and execution price.
    /// Live, only Kalshi orders are adjusted.
    fn adjust_modify_total(&mut self, id: &InternalOrderId, quantity: f64) {
        let original = &self.orders[id];
        if original.replaced_by.is_none() {
            return;
        }
        let adjusts = if self.modify_total_fixed_at_intent {
            modify_total_rule(&original.instrument).is_some()
        } else {
            original.status == OrderStatus::Canceled
                && original.instrument.as_str().starts_with("KALSHI.")
        };
        if !adjusts {
            return;
        }
        let mut next = original.replaced_by.clone();
        while let Some(child_id) = next {
            let Some(child) = self.orders.get_mut(&child_id) else {
                break;
            };
            // Only simulation fixes the total before the worker sees the fill.
            if !self.modify_total_fixed_at_intent && child.venue_order_id.is_none() {
                break;
            }
            if child.is_open() {
                child.remaining_quantity = (child.remaining_quantity - quantity).max(0.0);
            }
            next = child.replaced_by.clone();
        }
    }

    pub fn next_unfilled_prune_ns(&self) -> Option<Timestamp> {
        self.ended_unfilled
            .front()
            .map(|(at, _)| at.saturating_add(PRUNED_ORDER_RETENTION_NS))
    }

    /// Drop orders that ended without filling completely at least
    /// [`PRUNED_ORDER_RETENTION_NS`] before `now`, and with
    /// [`Self::with_filled_order_pruning`] those that filled. Such an order
    /// rests nowhere, so no index refers to it.
    pub fn prune_ended(&mut self, now: Timestamp) {
        // These do not count toward `next_unfilled_prune_ns`: waking an idle
        // batch case only to free them would cost more than keeping them.
        while let Some((filled_at, _)) = self.ended_filled.front()
            && filled_at.saturating_add(PRUNED_ORDER_RETENTION_NS) <= now
        {
            let (_, internal_order_id) = self.ended_filled.pop_front().expect("front exists");
            self.orders.remove(&internal_order_id);
        }
        while let Some((ended_at, _)) = self.ended_unfilled.front() {
            if ended_at.saturating_add(PRUNED_ORDER_RETENTION_NS) > now {
                break;
            }
            let (_, internal_order_id) = self.ended_unfilled.pop_front().expect("front exists");
            if self
                .orders
                .get(&internal_order_id)
                .is_some_and(|order| is_pruned_status(order.status))
            {
                self.orders.remove(&internal_order_id);
            }
        }
    }

    /// Whether `internal_order_id` names an order this manager created that
    /// is no longer kept: its id has this strategy's prefix and a nonce
    /// already issued, and it was not reverted as unsent. Late non-fill events
    /// for a pruned order are ignored; late fills fail so real position
    /// changes are never dropped.
    fn was_pruned(&self, internal_order_id: &InternalOrderId) -> bool {
        if self.reverted_order_ids.contains(internal_order_id) {
            return false;
        }
        let Some(rest) = internal_order_id
            .as_str()
            .strip_prefix(self.strategy_id.as_str())
            .and_then(|rest| rest.strip_prefix('|'))
        else {
            return false;
        };
        rest.rsplit('|')
            .next()
            .and_then(|nonce| nonce.parse::<u64>().ok())
            .is_some_and(|nonce| nonce < self.next_nonce)
    }

    fn submit_order(
        &mut self,
        draft: OrderDraft,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Result<OrderRequest, OrderManagerError> {
        validate_positive_finite("price", draft.price)?;
        validate_positive_finite("quantity", draft.quantity)?;

        Ok(OrderRequest::Submit(
            self.insert_pending_submit(draft, None, timestamp, undo_log),
        ))
    }

    /// Record a new order as pending submit and build its submit request.
    fn insert_pending_submit(
        &mut self,
        draft: OrderDraft,
        parent_internal_order_id: Option<InternalOrderId>,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> SubmitOrderRequest {
        let nonce = self.next_nonce;
        self.next_nonce += 1;
        let buffer = match draft.side {
            Side::Buy => &mut self.id_buffers[0],
            Side::Sell => &mut self.id_buffers[1],
        };
        let internal_order_id =
            buffer.next_id(&self.strategy_id, &draft.actor_id, draft.side, nonce);
        let modify_root = parent_internal_order_id
            .as_ref()
            .filter(|_| venue_capabilities_for_instrument(&draft.instrument).pipelines_modifies())
            .map(|parent| {
                self.orders[parent]
                    .modify_root
                    .as_ref()
                    .unwrap_or(parent)
                    .clone()
            });
        let order = LiveOrder {
            nonce,
            modify_root,
            internal_order_id: internal_order_id.clone(),
            venue_order_id: None,
            strategy_id: self.strategy_id.clone(),
            actor_id: draft.actor_id.clone(),
            instrument: draft.instrument.clone(),
            side: draft.side,
            order_type: draft.order_type,
            time_in_force: draft.time_in_force,
            post_only: draft.post_only,
            price: draft.price,
            quantity: draft.quantity,
            remaining_quantity: draft.quantity,
            filled_quantity: 0.0,
            fee_quote: 0.0,
            status: OrderStatus::PendingSubmit,
            created_timestamp: timestamp,
            updated_timestamp: timestamp,
            parent_internal_order_id,
            replaced_by: None,
            group_members: None,
            fill_ids: FillIds::default(),
            reversed_fill_ids: FillIds::default(),
            filled_while_canceling: false,
        };
        self.index_resting_order(&order);
        if order.is_open_ioc() {
            self.open_ioc_ids_by_actor_instrument
                .entry(RestingOrderIndexKey::from_order(&order))
                .or_default()
                .insert(order.internal_order_id.clone());
        }
        self.orders.insert_pending(order);
        undo_log.push(OrderUndo::RemoveOrder(internal_order_id.clone()));

        SubmitOrderRequest {
            timestamp,
            internal_order_id,
            actor_id: draft.actor_id,
            instrument: draft.instrument,
            side: draft.side,
            order_type: draft.order_type,
            time_in_force: draft.time_in_force,
            price: draft.price,
            quantity: draft.quantity,
            post_only: draft.post_only,
            reference_price: None,
        }
    }

    fn cancel_one(
        &mut self,
        actor_id: ActorId,
        instrument: InstrumentId,
        side: Side,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Option<OrderRequest> {
        let identifier = self.cancel_identifier_for(&instrument);
        let key = RestingOrderIndexKey {
            actor_id,
            instrument,
        };
        let ids = self.resting_order_ids_by_actor_instrument.get(&key)?;
        ids.iter().find_map(|(_, id)| {
            Self::try_cancel(
                &mut self.orders,
                id,
                identifier,
                |order| order.side == side,
                timestamp,
                undo_log,
            )
        })
    }

    fn cancel_order(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        internal_order_id: &InternalOrderId,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Option<OrderRequest> {
        let identifier = self.cancel_identifier_for(instrument);
        Self::try_cancel(
            &mut self.orders,
            internal_order_id,
            identifier,
            |order| &order.actor_id == actor_id && &order.instrument == instrument,
            timestamp,
            undo_log,
        )
    }

    fn try_cancel(
        orders: &mut OrderStore,
        id: &InternalOrderId,
        identifier: CancelOrderIdentifier,
        matches: impl FnOnce(&LiveOrder) -> bool,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Option<OrderRequest> {
        let mut order = orders.get_mut(id)?;
        if !matches(order) || !order.is_cancelable_with(identifier) {
            return None;
        }
        // Only a pending modify needs to read its ancestors. Keep the
        // mutable lookup for an ordinary placement or resting quote.
        if order.status == OrderStatus::PendingSubmit && order.parent_internal_order_id.is_some() {
            if Self::is_doomed_modify(orders, &orders[id]) {
                return None;
            }
            order = orders.get_mut(id)?;
        }
        Some(Self::mark_cancel(order, timestamp, undo_log))
    }

    #[allow(clippy::too_many_arguments)]
    fn replace_one(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        side: Side,
        price: f64,
        quantity: f64,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Result<Option<OrderRequest>, OrderManagerError> {
        validate_positive_finite("price", price)?;
        validate_positive_finite("quantity", quantity)?;

        let Some(internal_order_id) = self
            .resting_order_ids(actor_id, instrument)
            .find(|internal_order_id| {
                self.orders
                    .get(internal_order_id)
                    .is_some_and(|order| order.side == side && self.is_replaceable(order))
            })
            .cloned()
        else {
            return Ok(None);
        };

        self.replace_by_id(&internal_order_id, price, quantity, timestamp, undo_log)
            .map(Some)
    }

    fn cancel_all_for_actor(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        side: Option<Side>,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Result<Vec<OrderRequest>, OrderManagerError> {
        let internal_order_ids = self
            .resting_order_ids(actor_id, instrument)
            .filter(|internal_order_id| {
                self.orders.get(internal_order_id).is_some_and(|order| {
                    side.is_none_or(|side| side == order.side) && self.is_cancelable(order)
                })
            })
            .cloned()
            .collect::<Vec<_>>();

        internal_order_ids
            .iter()
            .map(|internal_order_id| self.cancel_by_id(internal_order_id, timestamp, undo_log))
            .collect()
    }

    fn cancel_by_id(
        &mut self,
        internal_order_id: &InternalOrderId,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Result<OrderRequest, OrderManagerError> {
        let order = self
            .orders
            .get_mut(internal_order_id)
            .ok_or_else(|| OrderManagerError::UnknownOrder(internal_order_id.clone()))?;

        let cancel_identifier = self
            .cancel_identifiers_by_instrument
            .get(&order.instrument)
            .copied()
            .unwrap_or(self.default_cancel_identifier);
        if !order.is_cancelable_with(cancel_identifier) {
            return Err(OrderManagerError::InvalidTransition {
                internal_order_id: internal_order_id.clone(),
                status: order.status,
                event: "cancel",
            });
        }

        Ok(Self::mark_cancel(order, timestamp, undo_log))
    }

    fn mark_cancel(
        order: &mut LiveOrder,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> OrderRequest {
        undo_log.push(OrderUndo::RestoreOrder {
            internal_order_id: order.internal_order_id.clone(),
            status: order.status,
            updated_timestamp: order.updated_timestamp,
            replaced_by: order.replaced_by.clone(),
        });
        order.status = if order.status == OrderStatus::PendingSubmit {
            OrderStatus::PendingSubmitAndCancel
        } else {
            OrderStatus::PendingCancel
        };
        order.updated_timestamp = timestamp;

        OrderRequest::Cancel(cancel_request(order, timestamp))
    }

    /// A modify: the resting parent goes to `PendingCancel` and a new order,
    /// which names the parent, goes to `PendingSubmit`.
    fn replace_by_id(
        &mut self,
        internal_order_id: &InternalOrderId,
        price: f64,
        quantity: f64,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Result<OrderRequest, OrderManagerError> {
        let replaceable = self
            .orders
            .get(internal_order_id)
            .map(|order| self.is_replaceable(order))
            .ok_or_else(|| OrderManagerError::UnknownOrder(internal_order_id.clone()))?;
        let parent = self.orders.get_mut(internal_order_id).unwrap();

        if !replaceable {
            return Err(OrderManagerError::InvalidTransition {
                internal_order_id: internal_order_id.clone(),
                status: parent.status,
                event: "replace",
            });
        }

        undo_log.push(OrderUndo::RestoreOrder {
            internal_order_id: parent.internal_order_id.clone(),
            status: parent.status,
            updated_timestamp: parent.updated_timestamp,
            replaced_by: parent.replaced_by.clone(),
        });
        // A pipelined modify replaces an order whose own modify is unanswered:
        // it is cancelled before its ack, as a cancel of a pending submit is.
        parent.status = if parent.status == OrderStatus::PendingSubmit {
            OrderStatus::PendingSubmitAndCancel
        } else {
            OrderStatus::PendingCancel
        };
        parent.updated_timestamp = timestamp;
        let cancel = cancel_request(parent, timestamp);
        let draft = OrderDraft {
            actor_id: parent.actor_id.clone(),
            instrument: parent.instrument.clone(),
            side: parent.side,
            order_type: parent.order_type,
            time_in_force: parent.time_in_force,
            price,
            quantity,
            post_only: parent.post_only,
        };
        let submit = self.insert_pending_submit(
            draft,
            Some(internal_order_id.clone()),
            timestamp,
            undo_log,
        );
        self.orders.get_mut(internal_order_id).unwrap().replaced_by =
            Some(submit.internal_order_id.clone());
        Ok(OrderRequest::Replace(ReplaceOrderRequest {
            cancel,
            submit,
        }))
    }

    fn is_replaceable(&self, order: &LiveOrder) -> bool {
        if !self.is_cancelable(order) {
            return false;
        }
        if !venue_capabilities_for_instrument(&order.instrument).pipelines_modifies() {
            return order.is_modifiable();
        }
        // An ack for the most recent request does not retire earlier ones.
        // Count all unanswered modifies, even across gaps in the replies.
        let pending = self
            .resting_order_ids(&order.actor_id, &order.instrument)
            .filter_map(|id| self.orders.get(id))
            .filter(|other| {
                other.side == order.side
                    && other.parent_internal_order_id.is_some()
                    && matches!(
                        other.status,
                        OrderStatus::PendingSubmit | OrderStatus::PendingSubmitAndCancel
                    )
            })
            .count();
        if pending >= MAX_PIPELINED_MODIFY_DEPTH {
            return false;
        }
        if order.is_modifiable() {
            return true;
        }
        if order.status != OrderStatus::PendingSubmit || order.order_type != OrderType::Limit {
            return false;
        }
        // A fresh placement needs an ack. Pause further repricing if the
        // last confirmed order ended while the modifies were outstanding.
        matches!(
            Self::pipeline_parent_status(&self.orders, order),
            Some(OrderStatus::Resting | OrderStatus::PendingCancel)
        )
    }

    fn pipeline_parent_status(orders: &OrderStore, order: &LiveOrder) -> Option<OrderStatus> {
        let mut parent = order.parent_internal_order_id.as_ref();
        while let Some(ancestor) = parent.and_then(|id| orders.get(id)) {
            if ancestor.status != OrderStatus::PendingSubmitAndCancel {
                return Some(ancestor.status);
            }
            parent = ancestor.parent_internal_order_id.as_ref();
        }
        None
    }

    fn is_doomed_modify(orders: &OrderStore, order: &LiveOrder) -> bool {
        order.status == OrderStatus::PendingSubmit
            && match Self::pipeline_parent_status(orders, order) {
                Some(OrderStatus::Filled) => true,
                Some(OrderStatus::PendingFill) => order.modify_root.is_none(),
                _ => false,
            }
    }

    fn is_cancelable(&self, order: &LiveOrder) -> bool {
        !Self::is_doomed_modify(&self.orders, order)
            && order.is_cancelable_with(self.cancel_identifier_for(&order.instrument))
    }

    fn resting_order_ids(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
    ) -> impl Iterator<Item = &InternalOrderId> {
        let key = RestingOrderIndexKey {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
        };
        self.resting_order_ids_by_actor_instrument
            .get(&key)
            .into_iter()
            .flat_map(|ids| ids.iter().map(|(_, id)| id))
    }

    fn index_resting_order(&mut self, order: &LiveOrder) {
        if !order.is_resting() {
            return;
        }
        self.add_resting_order_id(
            RestingOrderIndexKey::from_order(order),
            order.nonce,
            order.internal_order_id.clone(),
        );
    }

    fn add_resting_order_id(
        &mut self,
        key: RestingOrderIndexKey,
        nonce: u64,
        internal_order_id: InternalOrderId,
    ) {
        let ids = self
            .resting_order_ids_by_actor_instrument
            .entry(key)
            .or_default();
        if ids.last().is_none_or(|(n, _)| *n < nonce) {
            ids.push((nonce, internal_order_id));
        } else {
            match ids.binary_search_by_key(&nonce, |x| x.0) {
                Ok(i) => ids[i].1 = internal_order_id,
                Err(i) => ids.insert(i, (nonce, internal_order_id)),
            }
        }
    }

    fn remove_resting_order_id(&mut self, key: &RestingOrderIndexKey, nonce: u64) {
        if let Some(internal_order_ids) = self.resting_order_ids_by_actor_instrument.get_mut(key) {
            if let Ok(i) = internal_order_ids.binary_search_by_key(&nonce, |x| x.0) {
                internal_order_ids.remove(i);
            }
            if internal_order_ids.is_empty() {
                self.resting_order_ids_by_actor_instrument.remove(key);
            }
        }
    }

    fn remove_open_ioc_order_id(
        &mut self,
        key: &RestingOrderIndexKey,
        internal_order_id: &InternalOrderId,
    ) {
        if let Some(ids) = self.open_ioc_ids_by_actor_instrument.get_mut(key) {
            ids.remove(internal_order_id);
            if ids.is_empty() {
                self.open_ioc_ids_by_actor_instrument.remove(key);
            }
        }
    }

    fn apply_resting_index_update(&mut self, update: RestingIndexUpdate) {
        if update.was_open_ioc && !update.is_open_ioc {
            self.remove_open_ioc_order_id(&update.key, &update.internal_order_id);
        }
        match (update.was_resting, update.is_resting) {
            (false, true) => {
                self.add_resting_order_id(update.key, update.nonce, update.internal_order_id)
            }
            (true, false) => self.remove_resting_order_id(&update.key, update.nonce),
            _ => {}
        }
    }
}

enum OrderUndo {
    RemoveOrder(InternalOrderId),
    RestoreOrder {
        internal_order_id: InternalOrderId,
        status: OrderStatus,
        updated_timestamp: Timestamp,
        replaced_by: Option<InternalOrderId>,
    },
}

fn revert_pending_cancel_status(order: &mut LiveOrder) {
    match order.status {
        OrderStatus::PendingSubmitAndCancel => {
            order.status = OrderStatus::PendingSubmit;
        }
        OrderStatus::PendingCancel => {
            order.status = OrderStatus::Resting;
        }
        _ => {}
    }
}

impl RestingOrderIndexKey {
    fn from_order(order: &LiveOrder) -> Self {
        Self {
            actor_id: order.actor_id.clone(),
            instrument: order.instrument.clone(),
        }
    }
}

struct RestingIndexUpdate {
    nonce: u64,
    key: RestingOrderIndexKey,
    internal_order_id: InternalOrderId,
    was_resting: bool,
    is_resting: bool,
    was_open_ioc: bool,
    is_open_ioc: bool,
    changed: bool,
}

fn cancel_request(order: &LiveOrder, timestamp: Timestamp) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp,
        internal_order_id: order.internal_order_id.clone(),
        venue_order_id: order.venue_order_id.clone(),
        actor_id: order.actor_id.clone(),
        instrument: order.instrument.clone(),
        side: order.side,
    }
}

/// The terminal statuses an order is pruned from: it ended without filling
/// completely. A `Filled` order is kept, except in simulation
/// ([`OrderManager::with_filled_order_pruning`]).
fn is_pruned_status(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Canceled | OrderStatus::Rejected | OrderStatus::Expired
    )
}

fn resting_order_from_live_order(order: &LiveOrder) -> RestingOrder {
    RestingOrder {
        internal_order_id: order.internal_order_id.clone(),
        side: order.side,
        price: order.price,
        remaining_quantity: order.remaining_quantity,
        filled_quantity: order.filled_quantity,
        status: actor_order_status(order.status),
        parent_internal_order_id: order.parent_internal_order_id.clone(),
        modify_group: if order.status == OrderStatus::PendingFill
            && venue_capabilities_for_instrument(&order.instrument).pipelines_modifies()
        {
            Some(monte_actors::ModifyGroup::AwaitingFill)
        } else {
            order
                .modify_root
                .clone()
                .map(monte_actors::ModifyGroup::Shared)
        },
    }
}

/// An order's status as actors see it. Actors do not distinguish a cancel
/// sent before the submit's ack from any other pending cancel, nor an order
/// waiting for the fill its cancel was refused for: both are leaving the book
/// and cannot be cancelled again.
pub fn actor_order_status(status: OrderStatus) -> ActorOrderStatus {
    match status {
        OrderStatus::PendingSubmit => ActorOrderStatus::PendingSubmit,
        OrderStatus::Resting => ActorOrderStatus::Resting,
        OrderStatus::Filled => ActorOrderStatus::Filled,
        OrderStatus::PendingCancel
        | OrderStatus::PendingSubmitAndCancel
        | OrderStatus::PendingFill => ActorOrderStatus::PendingCancel,
        OrderStatus::Canceled => ActorOrderStatus::Canceled,
        OrderStatus::Rejected => ActorOrderStatus::Rejected,
        OrderStatus::Expired => ActorOrderStatus::Expired,
    }
}
