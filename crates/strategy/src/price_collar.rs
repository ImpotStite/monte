use crate::{StrategyEngine, StrategyRuntime};
use monte_actors::{ActorOrderStatus, OrderIntent};
use monte_core::{BookEvent, BookLevel, InstrumentId, Side, SignalId, Timestamp};
use monte_execution::{OrderManager, OrderManagerError, OrderRequest};
use monte_signals::{OwnRestingOrders, SignalSnapshot};
use std::collections::BTreeMap;

fn own_orders_for(manager: &OrderManager, instrument: &InstrumentId) -> OwnRestingOrders {
    OwnRestingOrders::from_orders(
        manager
            .orders_on_venue_book(instrument)
            .map(|order| (order.side, order.price, order.remaining_quantity)),
    )
}

impl StrategyRuntime {
    pub fn with_max_order_price_deviation_bps(
        mut self,
        instrument: impl Into<InstrumentId>,
        max_deviation_bps: f64,
    ) -> Self {
        self.max_order_price_deviation_bps
            .insert(instrument.into(), max_deviation_bps);
        self
    }

    pub fn with_feeds_show_own_orders(mut self, feeds_show_own_orders: bool) -> Self {
        self.feeds_show_own_orders = feeds_show_own_orders;
        self
    }

    pub fn max_order_price_deviation_bps(&self) -> &BTreeMap<InstrumentId, f64> {
        &self.max_order_price_deviation_bps
    }

    /// Refresh the per-instrument venue-book own-order cache from
    /// [`OrderManager::orders_on_venue_book`], matching `MicropriceSignal` by
    /// excluding `PendingSubmitAndCancel` and `PendingFill` orders.
    pub(crate) fn sync_own_venue_book_orders(&mut self, order_manager: &OrderManager) {
        if !self.feeds_show_own_orders {
            self.own_venue_book_orders = None;
            return;
        }
        let mut by_instrument = BTreeMap::new();
        for slot in self.actors() {
            by_instrument
                .entry(slot.instrument.clone())
                .or_insert_with(|| own_orders_for(order_manager, &slot.instrument));
        }
        self.own_venue_book_orders = Some(by_instrument);
    }

    pub(crate) fn sync_own_venue_book_for(
        &mut self,
        manager: &OrderManager,
        instrument: &InstrumentId,
        refresh_book: bool,
    ) {
        let Some(orders) = self
            .own_venue_book_orders
            .as_mut()
            .and_then(|cache| cache.get_mut(instrument))
        else {
            self.sync_own_venue_book_orders(manager);
            return;
        };
        if refresh_book {
            // The book includes every actor trading this instrument.
            *orders = own_orders_for(manager, instrument);
        }
    }

    /// Reference price for `instrument` from its own book, excluding this
    /// strategy's resting orders when `feeds_show_own_orders` is set.
    ///
    /// Returns the book's Microprice when both sides have positive external
    /// depth and are not crossed, or the single available best price when only
    /// one side has external depth. Returns `None` when the book is empty,
    /// crossed, or contains only our own resting orders.
    pub fn reference_price_for_book(
        &self,
        instrument: &InstrumentId,
        book: &BookEvent,
    ) -> Option<f64> {
        if !self.feeds_show_own_orders {
            return book_reference_price(book, None);
        }
        if let Some(synced) = &self.own_venue_book_orders {
            return book_reference_price(book, synced.get(instrument));
        }
        let own_orders = OwnRestingOrders::from_orders(
            self.actors()
                .iter()
                .filter(|slot| &slot.instrument == instrument)
                .flat_map(|slot| &slot.resting_orders)
                .filter(|order| {
                    matches!(
                        order.status,
                        ActorOrderStatus::Resting | ActorOrderStatus::PendingCancel
                    )
                })
                .map(|order| (order.side, order.price, order.remaining_quantity)),
        );
        book_reference_price(book, Some(&own_orders))
    }
}

pub(crate) fn valid_reference(snapshot: Option<&SignalSnapshot>) -> Option<f64> {
    let price = snapshot.filter(|s| s.is_valid)?.value.as_f64()?;
    (price.is_finite() && price > 0.0).then_some(price)
}

impl StrategyEngine {
    pub(crate) fn apply_intents_with_books(
        &mut self,
        order_intents: &[OrderIntent],
        timestamp: Timestamp,
        books: &BTreeMap<InstrumentId, BookEvent>,
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
    ) -> Result<monte_execution::OrderRequests, OrderManagerError> {
        let mut intents = std::mem::take(&mut self.intent_scratch);
        intents.extend_from_slice(order_intents);
        let mut order_requests = self.apply_order_intents(intents, timestamp)?;
        annotate_reference_prices(&self.strategy, &mut order_requests, books, fair_values);
        Ok(order_requests)
    }
}

pub(crate) fn gate_price_collar(
    runtime: &StrategyRuntime,
    intent: OrderIntent,
    book: Option<&BookEvent>,
    reference: Option<f64>,
) -> Option<OrderIntent> {
    let (instrument, order_price) = match &intent {
        OrderIntent::SubmitLimit {
            instrument, price, ..
        }
        | OrderIntent::ModifyLimit {
            instrument, price, ..
        } => (instrument, *price),
        OrderIntent::SubmitIoc {
            instrument,
            limit_price,
            ..
        } => (instrument, *limit_price),
        OrderIntent::Cancel { .. }
        | OrderIntent::CancelAllForSide { .. }
        | OrderIntent::CancelOrder { .. }
        | OrderIntent::CancelAllForActor { .. } => return Some(intent),
    };

    let Some(&max_deviation_bps) = runtime.max_order_price_deviation_bps().get(instrument) else {
        return Some(intent);
    };

    let allowed = order_price.is_finite()
        && order_price > 0.0
        && max_deviation_bps.is_finite()
        && max_deviation_bps > 0.0
        && reference
            .or_else(|| book.and_then(|book| runtime.reference_price_for_book(instrument, book)))
            .is_some_and(|reference| {
                let deviation_bps = ((order_price - reference).abs() / reference) * 10_000.0;
                deviation_bps.is_finite() && deviation_bps <= max_deviation_bps
            });

    if allowed {
        Some(intent)
    } else {
        runtime.cancel_blocked_replacement(intent)
    }
}

/// Attach each submit/replace request's order reference price so
/// `ExecutionLimits` can value quote notional at `max(order_price, reference)`.
pub(crate) fn annotate_reference_prices(
    strategy: &StrategyRuntime,
    requests: &mut [OrderRequest],
    books: &BTreeMap<InstrumentId, BookEvent>,
    fair_values: &BTreeMap<SignalId, SignalSnapshot>,
) {
    for request in requests {
        let submit = match request {
            OrderRequest::Submit(submit) => submit,
            OrderRequest::Replace(replace) => &mut replace.submit,
            OrderRequest::Cancel(_) => continue,
        };
        submit.reference_price = match strategy
            .actor_slot(&submit.actor_id, &submit.instrument)
            .and_then(|slot| slot.order_reference_price.as_ref())
        {
            Some(id) => valid_reference(fair_values.get(id)),
            None => books
                .get(&submit.instrument)
                .and_then(|book| strategy.reference_price_for_book(&submit.instrument, book)),
        };
    }
}

fn best_level_without_own(
    levels: &[BookLevel],
    side: Side,
    own: Option<&OwnRestingOrders>,
) -> Option<BookLevel> {
    let Some(own) = own.filter(|own| !own.levels(side).is_empty()) else {
        return levels.iter().copied().find(|level| {
            level.price.is_finite()
                && level.price > 0.0
                && level.quantity.is_finite()
                && level.quantity > 0.0
        });
    };
    levels.iter().find_map(|level| {
        if !level.price.is_finite()
            || level.price <= 0.0
            || !level.quantity.is_finite()
            || level.quantity <= 0.0
        {
            return None;
        }
        let quantity = level.quantity - own.quantity_at(side, level.price);
        (quantity > level.quantity * 1e-9).then_some(BookLevel {
            price: level.price,
            quantity,
        })
    })
}

fn book_reference_price(book: &BookEvent, own: Option<&OwnRestingOrders>) -> Option<f64> {
    let bid = best_level_without_own(&book.bids, Side::Buy, own);
    let ask = best_level_without_own(&book.asks, Side::Sell, own);
    match (bid, ask) {
        (Some(bid), Some(ask)) => {
            if bid.price > ask.price {
                return None;
            }
            let micro = (bid.price * ask.quantity + ask.price * bid.quantity)
                / (bid.quantity + ask.quantity);
            (micro.is_finite() && micro > 0.0).then_some(micro)
        }
        (Some(bid), None) => Some(bid.price),
        (None, Some(ask)) => Some(ask.price),
        (None, None) => None,
    }
}
