//! Episode-local order facts. A record outlives its exposure so all later
//! evidence goes through the same transitions, including duplicate reports.

use super::*;
mod keep;
pub(crate) mod live;

#[derive(Clone, Debug)]
pub(crate) struct Order {
    pub(crate) id: Id,
    pub(crate) side: Side,
    pub(crate) quantity: u64,
    pub(crate) fills: FillProgress,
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
        published: bool,
    },
    Rejected,
}

impl Order {
    pub(crate) fn venue(&self) -> Option<&VenueOrderId> {
        match &self.state {
            OrderState::Accepted(venue) | OrderState::Closed { venue, .. } => Some(venue),
            _ => None,
        }
    }

    pub(crate) fn active(&self) -> bool {
        matches!(self.state, OrderState::Uncertain | OrderState::Accepted(_))
    }

    pub(crate) fn uncertain(&self) -> bool {
        matches!(self.state, OrderState::Uncertain)
    }

    pub(crate) fn accounted(&self) -> bool {
        match self.state {
            OrderState::Queued | OrderState::Rejected => true,
            OrderState::Closed { .. } => Some(self.fills.executed()) == self.fills.total(),
            _ => false,
        }
    }

    pub(crate) fn accept(
        &mut self,
        venue: &VenueOrderId,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        if matches!(self.state, OrderState::Uncertain) {
            self.state = OrderState::Accepted(venue.clone());
            out.push(Action::Accepted(self.id.clone(), venue.clone()));
        } else if self.venue() != Some(venue) {
            return Err("acceptance conflicts with prior order evidence");
        }
        Ok(())
    }

    pub(crate) fn close(
        &mut self,
        venue: &VenueOrderId,
        total: Option<u64>,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        // A retained terminal report may become attributable through
        // an identity link without a separate acknowledgment.
        self.accept(venue, out)?;
        if let Some(total) = total {
            self.fills.observe(self.quantity, total, true)?;
        }
        if !matches!(self.state, OrderState::Closed { .. }) {
            self.state = OrderState::Closed {
                venue: venue.clone(),
                published: false,
            };
        }
        self.finish(out);
        Ok(())
    }

    // Live trading may already have published the closure before disconnect.
    // In recovery, defer it until the last execution has been published.
    fn finish(&mut self, out: &mut Vec<Action>) {
        out.extend(self.closure());
    }

    fn closure(&mut self) -> Option<Action> {
        let OrderState::Closed { published, .. } = &mut self.state else {
            return None;
        };
        let total = self.fills.total()?;
        if *published {
            return None;
        }
        if total == self.quantity {
            return (std::mem::take(&mut self.cancel_pending) && self.fills.executed() < total)
                .then(|| Action::Cancel(self.id.clone(), CancelOutcome::PendingFill));
        }
        if self.fills.executed() != total {
            return None;
        }
        self.publish_closure()
    }

    fn publish_closure(&mut self) -> Option<Action> {
        let OrderState::Closed { published, .. } = &mut self.state else {
            return None;
        };
        if std::mem::replace(published, true) {
            return None;
        }
        Some(if std::mem::take(&mut self.cancel_pending) {
            Action::Cancel(self.id.clone(), CancelOutcome::Accepted)
        } else {
            Action::Expired(self.id.clone())
        })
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
    pub(super) exposure: Option<Box<Exposure>>,
    pub(super) orders: BTreeMap<Id, Order>,
    pub(super) seen: BTreeMap<String, Fill>,
    pending: BTreeMap<VenueOrderId, Vec<VenueFact>>,
    trade_order: BTreeMap<String, u64>,
    pub(super) position: i128,
    // Prior fills also reserve IDs for orders closed before the episode.
    bindings: Bindings,
}

impl Ledger {
    // Native trackers own closures. Validate the complete set of survivors
    // on each read while retaining identity and fill evidence across retries.
    pub(super) fn resting(
        &mut self,
        orders: Vec<Order>,
        reported: BTreeMap<Id, u64>,
        executed: BTreeMap<Id, u64>,
    ) -> Result<bool, &'static str> {
        let mut next = Self::start(0, &orders, vec![])?;
        for (id, previous) in &self.orders {
            if previous.fills.missing()
                && !next.orders.contains_key(id)
                && executed.get(id).copied().unwrap_or_default() < previous.fills.reported()
            {
                next.orders.insert(id.clone(), previous.clone());
            }
        }
        for order in next.orders.values_mut() {
            let venue = order.venue().ok_or("unidentified resting order")?;
            self.bindings.bind(&order.id, venue)?;
            let old = self
                .orders
                .get(&order.id)
                .map(|o| o.fills)
                .unwrap_or_default();
            if old.executed() > order.fills.executed() {
                return Err("resting order lost executions");
            }
            let total = reported
                .get(&order.id)
                .copied()
                .unwrap_or_default()
                .max(old.reported());
            order.fills.observe(order.quantity, total, false)?;
        }
        self.orders = next.orders;
        Ok(self
            .orders
            .values()
            .all(|order| !order.ioc && !order.fills.missing()))
    }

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
        for mut order in orders.iter().cloned() {
            if matches!(order.state, OrderState::Rejected) {
                order.fills.reject()?;
            }
            if order.quantity <= order.fills.executed() || order.fills.reported() > order.quantity {
                return Err("invalid recovery order");
            }
            if let Some(venue) = order.venue() {
                ledger.bindings.bind(&order.id, venue)?;
            }
            if ledger.orders.insert(order.id.clone(), order).is_some() {
                return Err("invalid recovery order");
            }
        }
        Ok(ledger)
    }

    fn acknowledge(
        &mut self,
        id: &Id,
        venue: &VenueOrderId,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        let Some(order) = self.orders.get_mut(id) else {
            // Validate historical reports without adopting unknown orders.
            return self.bindings.check(id, venue);
        };
        order.accept(venue, out)
    }

    fn fill(&mut self, fill: &Fill, out: &mut Vec<Action>) -> Result<bool, &'static str> {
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
        let delta = i128::from(fill.quantity);
        let position = self
            .position
            .checked_add(match order.side {
                Side::Buy => delta,
                Side::Sell => -delta,
            })
            .ok_or("position overflow")?;
        order.execute(fill, out)?;
        self.position = position;
        self.seen.insert(fill.trade.clone(), fill.clone());
        Ok(true)
    }

    // Learn identity without publishing acceptance or applying status. A
    // binding anywhere in the batch can resolve an earlier execution.
    fn learn_bindings(&mut self, snapshot: &Snapshot) -> Result<(), &'static str> {
        for (id, venue) in &snapshot.bindings {
            if !self.orders.contains_key(id) {
                return Err("binding for unknown order");
            }
            self.bindings.bind(id, venue)?;
        }
        for fill in &snapshot.fills {
            self.bindings.bind(&fill.order, &fill.venue)?;
        }
        for (id, status) in &snapshot.orders {
            if let Status::Accepted(venue) | Status::Open(venue) | Status::Closed(venue, _) = status
                && self.orders.contains_key(id)
            {
                self.bindings.bind(id, venue)?;
            }
        }
        Ok(())
    }

    fn resolve_trades(&mut self, snapshot: &Snapshot) -> Result<Vec<Fill>, &'static str> {
        for (trade, sequence) in &snapshot.trade_order {
            self.trade_order.entry(trade.clone()).or_insert(*sequence);
        }
        let mut fills = snapshot.fills.clone();
        let mut reserved: BTreeMap<_, _> = snapshot
            .fills
            .iter()
            .map(|fill| (&fill.trade, (&fill.venue, fill.quantity)))
            .collect();
        for (venue, facts) in &self.pending {
            let owner = self.bindings.owners.get(venue);
            for fact in facts {
                if let VenueFact::Trade {
                    trade,
                    quantity,
                    side,
                } = fact
                {
                    if *quantity == 0 {
                        return Err("invalid fill quantity");
                    }
                    if self
                        .seen
                        .get(trade)
                        .is_some_and(|old| &old.venue != venue || old.quantity != *quantity)
                        || reserved
                            .insert(trade, (venue, *quantity))
                            .is_some_and(|old| old != (venue, *quantity))
                    {
                        return Err("conflicting trade ID");
                    }
                    if let Some(id) = owner {
                        if let Some(side) = side
                            && self.orders.get(id).is_some_and(|order| order.side != *side)
                        {
                            return Err("trade side conflicts with order");
                        }
                        fills.push(Fill {
                            order: id.clone(),
                            venue: venue.clone(),
                            trade: trade.clone(),
                            quantity: *quantity,
                        });
                    }
                }
            }
        }
        // Only compare executions that can be published together. Preserve
        // input order for feeds without a venue sequence.
        if !self.trade_order.is_empty() {
            fills.sort_by(|a, b| {
                let key = |f: &Fill| self.trade_order.get(&f.trade).copied().unwrap_or(0);
                key(a).cmp(&key(b)).then_with(|| a.trade.cmp(&b.trade))
            });
            for fill in &fills {
                self.trade_order.remove(&fill.trade);
            }
        }
        Ok(fills)
    }

    fn resolve_reports(&mut self, events: &mut Vec<Action>) -> Result<bool, &'static str> {
        let mut complete = true;
        for (venue, facts) in std::mem::take(&mut self.pending) {
            let owner = self.bindings.owners.get(&venue);
            let Some(order) = owner.and_then(|id| self.orders.get_mut(id)) else {
                for fact in &facts {
                    match fact {
                        VenueFact::Report { history: true, .. } if owner.is_none() => continue,
                        VenueFact::Report {
                            cumulative,
                            history,
                            ..
                        } => {
                            (*cumulative)?;
                            complete &= *history;
                        }
                        VenueFact::Trade { .. } => complete = false,
                    }
                }
                self.pending.insert(venue, facts);
                continue;
            };
            for fact in facts {
                if let VenueFact::Report {
                    cumulative, end, ..
                } = fact
                {
                    let cumulative = cumulative?;
                    if let Some(qty) = cumulative {
                        order.fills.observe(order.quantity, qty, false)?;
                    }
                    match end {
                        Some(OrderEnd::Filled) => {
                            order.close(&venue, Some(order.quantity), events)?
                        }
                        Some(OrderEnd::Canceled) => order.close(&venue, cumulative, events)?,
                        None => {}
                    }
                }
            }
        }
        Ok(complete)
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
        for (venue, fact) in &snapshot.unattributed {
            let facts = next.pending.entry(venue.clone()).or_default();
            if !facts.contains(fact) {
                facts.push(fact.clone());
            }
        }
        next.learn_bindings(snapshot)?;
        for fill in next.resolve_trades(snapshot)? {
            next.fill(&fill, &mut events)?;
        }
        let mut open = BTreeSet::new();
        for (id, status) in &snapshot.orders {
            match status {
                Status::Reported(cumulative) => {
                    let order = next.orders.get_mut(id).ok_or("unattributed fill report")?;
                    order.fills.observe(order.quantity, *cumulative, false)?;
                }
                Status::Rejected => {
                    // An ID link alone says nothing about placement. Only
                    // acceptance or a prior execution rules out rejection.
                    if next.orders.get(id).and_then(Order::venue).is_some()
                        || next.seen.values().any(|fill| &fill.order == id)
                    {
                        return Err("rejection after acceptance");
                    }
                    if let Some(order) = next.orders.get_mut(id)
                        && order.active()
                    {
                        order.fills.reject()?;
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
                    if let Some(order) = next.orders.get_mut(id) {
                        order.close(venue, *total, &mut events)?;
                    } else {
                        next.bindings.check(id, venue)?;
                    }
                }
            }
        }
        // A closure or fill can overtake an open-orders read in either
        // observation order. Require a fresh book before resuming.
        let complete = next.resolve_reports(&mut events)?;
        let settled = open
            .iter()
            .all(|id| next.orders.get(*id).is_some_and(Order::active))
            && complete
            && snapshot.history_complete
            && next.orders.values().all(|order| {
                !order.fills.missing()
                    && (order.accounted() || (keep && !order.ioc && open.contains(&order.id)))
            });
        *self = next;
        out.extend(events);
        Ok(settled)
    }
}
