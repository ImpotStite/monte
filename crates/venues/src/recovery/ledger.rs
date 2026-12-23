//! Episode-local order facts. A record outlives its exposure so all later
//! evidence goes through the same transitions, including duplicate reports.

use super::*;

#[derive(Clone, Debug)]
pub(crate) struct Order {
    pub(crate) id: Id,
    pub(crate) side: Side,
    pub(crate) quantity: u64,
    pub(crate) filled: u64,
    pub(crate) state: OrderState,
    pub(crate) cancel_pending: bool,
    pub(crate) key: usize,
    pub(crate) ioc: bool,
}

#[derive(Clone, Debug)]
pub(crate) enum OrderState {
    #[cfg_attr(not(test), allow(dead_code))]
    Queued,
    Uncertain,
    Accepted(VenueOrderId),
    // The final cumulative size can arrive before the corresponding trades.
    Closed {
        venue: VenueOrderId,
        // A closure can be published live before its final quantity is known.
        total: Option<u64>,
        published: bool,
    },
    Rejected,
}

impl Order {
    pub(super) fn venue(&self) -> Option<&VenueOrderId> {
        match &self.state {
            OrderState::Accepted(venue) | OrderState::Closed { venue, .. } => Some(venue),
            _ => None,
        }
    }

    pub(super) fn active(&self) -> bool {
        matches!(self.state, OrderState::Uncertain | OrderState::Accepted(_))
    }

    fn accounted(&self) -> bool {
        match self.state {
            OrderState::Queued | OrderState::Rejected => true,
            OrderState::Closed { total, .. } => Some(self.filled) == total,
            _ => false,
        }
    }

    fn accept(&mut self, venue: &VenueOrderId, out: &mut Vec<Action>) -> Result<(), &'static str> {
        if matches!(self.state, OrderState::Uncertain) {
            self.state = OrderState::Accepted(venue.clone());
            out.push(Action::Accepted(self.id.clone(), venue.clone()));
        } else if self.venue() != Some(venue) {
            return Err("acceptance conflicts with prior order evidence");
        }
        Ok(())
    }

    fn close(
        &mut self,
        venue: &VenueOrderId,
        total: Option<u64>,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        if let Some(total) = total
            && (total < self.filled || total > self.quantity)
        {
            return Err("inconsistent terminal quantity");
        }
        if let OrderState::Closed { total: known, .. } = &mut self.state {
            // A weaker repeat cannot erase the final quantity.
            if known.is_some() && total.is_some() && *known != total {
                return Err("inconsistent terminal quantity");
            }
            *known = known.or(total);
        } else {
            self.state = OrderState::Closed {
                venue: venue.clone(),
                total,
                published: false,
            };
        }
        self.finish(out);
        Ok(())
    }

    // Live trading may already have published the closure before disconnect.
    // In recovery, defer it until the last execution has been published.
    fn finish(&mut self, out: &mut Vec<Action>) {
        let OrderState::Closed {
            total: Some(total),
            published,
            ..
        } = &mut self.state
        else {
            return;
        };
        if *published {
            return;
        }
        let total = *total;
        if total == self.quantity {
            if std::mem::take(&mut self.cancel_pending) && self.filled < total {
                out.push(Action::Cancel(self.id.clone(), CancelOutcome::PendingFill));
            }
        } else if self.filled == total {
            *published = true;
            out.push(if std::mem::take(&mut self.cancel_pending) {
                Action::Cancel(self.id.clone(), CancelOutcome::Accepted)
            } else {
                Action::Expired(self.id.clone())
            });
        }
    }
}

// Keep both directions for the entire replay window, including closed orders.
#[derive(Clone, Default)]
struct Bindings {
    owners: BTreeMap<VenueOrderId, Id>,
    venues: BTreeMap<Id, VenueOrderId>,
}

impl Bindings {
    fn check(&self, id: &Id, venue: &VenueOrderId) -> Result<(), &'static str> {
        if self.owners.get(venue).is_some_and(|owner| owner != id) {
            return Err("ambiguous venue order ID");
        }
        if self.venues.get(id).is_some_and(|old| old != venue) {
            return Err("conflicting venue order ID");
        }
        Ok(())
    }

    fn bind(&mut self, id: &Id, venue: &VenueOrderId) -> Result<(), &'static str> {
        self.check(id, venue)?;
        if self.venues.contains_key(id) {
            return Ok(());
        }
        self.owners.insert(venue.clone(), id.clone());
        self.venues.insert(id.clone(), venue.clone());
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(super) struct Ledger {
    pub(super) orders: BTreeMap<Id, Order>,
    pub(super) seen: BTreeMap<String, Fill>,
    pub(super) position: i128,
    // Prior fills also reserve IDs for orders closed before the episode.
    bindings: Bindings,
}

impl Ledger {
    pub(super) fn start(
        position: i128,
        orders: &[Order],
        prior: Vec<Fill>,
    ) -> Result<Self, &'static str> {
        let mut ledger = Self {
            position,
            ..Self::default()
        };
        for fill in prior {
            ledger.bindings.bind(&fill.order, &fill.venue)?;
            if let Some(old) = ledger.seen.insert(fill.trade.clone(), fill.clone())
                && old != fill
            {
                return Err("conflicting prior fill");
            }
        }
        for order in orders {
            if matches!(order.state, OrderState::Closed { total: Some(total), .. }
                if total < order.filled || total > order.quantity)
                || order.quantity <= order.filled
                || ledger
                    .orders
                    .insert(order.id.clone(), order.clone())
                    .is_some()
            {
                return Err("invalid recovery order");
            }
            if let Some(venue) = order.venue() {
                ledger.bindings.bind(&order.id, venue)?;
            }
        }
        Ok(ledger)
    }

    pub(super) fn acknowledge(
        &mut self,
        id: &Id,
        venue: &VenueOrderId,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        let Some(order) = self.orders.get_mut(id) else {
            // Validate historical reports without adopting unknown orders.
            return self.bindings.check(id, venue);
        };
        self.bindings.bind(id, venue)?;
        order.accept(venue, out)
    }

    pub(super) fn fill(
        &mut self,
        fill: &Fill,
        out: &mut Vec<Action>,
    ) -> Result<bool, &'static str> {
        if let Some(old) = self.seen.get(&fill.trade) {
            return if old == fill {
                Ok(false)
            } else {
                Err("conflicting trade ID")
            };
        }
        let order = self
            .orders
            .get_mut(&fill.order)
            .ok_or("unattributed fill")?;
        let limit = match order.state {
            OrderState::Closed {
                total: Some(total), ..
            } => total,
            _ => order.quantity,
        };
        if fill.quantity == 0 || fill.quantity > limit - order.filled {
            return Err("invalid fill quantity");
        }
        let delta = i128::from(fill.quantity);
        let position = self
            .position
            .checked_add(match order.side {
                Side::Buy => delta,
                Side::Sell => -delta,
            })
            .ok_or("position overflow")?;
        self.bindings.bind(&fill.order, &fill.venue)?;
        order.accept(&fill.venue, out)?;
        order.filled += fill.quantity;
        self.position = position;
        self.seen.insert(fill.trade.clone(), fill.clone());
        out.push(Action::Filled(fill.clone()));
        if order.filled == order.quantity {
            order.close(&fill.venue, Some(order.quantity), out)?;
        } else {
            order.finish(out);
        }
        Ok(true)
    }

    // Stage the batch so contradictory evidence cannot publish a partial
    // sequence of events. Stream and snapshot trades use the same rules.
    pub(super) fn reconcile(
        &mut self,
        snapshot: &Snapshot,
        keep: bool,
        out: &mut Vec<Action>,
    ) -> Result<bool, &'static str> {
        let mut next = self.clone();
        let mut events = vec![];
        for fill in &snapshot.fills {
            next.fill(fill, &mut events)?;
        }
        let mut open = BTreeSet::new();
        for (id, status) in &snapshot.orders {
            match status {
                Status::Rejected => {
                    if next.bindings.venues.contains_key(id) {
                        return Err("rejection after acceptance");
                    }
                    if let Some(order) = next.orders.get_mut(id)
                        && order.active()
                    {
                        order.state = OrderState::Rejected;
                        events.push(Action::Rejected(id.clone()));
                    }
                }
                Status::Accepted(venue) => next.acknowledge(id, venue, &mut events)?,
                Status::Open(venue) => {
                    next.acknowledge(id, venue, &mut events)?;
                    if next.bindings.owners.get(venue) != Some(id) {
                        return Err("unmanaged open order");
                    }
                    open.insert(id);
                }
                Status::Closed(venue, total) => {
                    next.acknowledge(id, venue, &mut events)?;
                    if let Some(order) = next.orders.get_mut(id) {
                        order.close(venue, *total, &mut events)?;
                    }
                }
            }
        }
        // A closure or fill can overtake an open-orders read in either
        // observation order. Require a fresh book before resuming.
        let settled =
            open.iter()
                .all(|id| next.orders.get(*id).is_some_and(Order::active))
                && snapshot.history_complete
                && next.orders.values().all(|order| {
                    order.accounted() || (keep && !order.ioc && open.contains(&order.id))
                });
        *self = next;
        out.extend(events);
        Ok(settled)
    }
}
