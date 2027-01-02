//! The instruments whose orders one simulated book matches.
//!
//! Usually that is the book's own instrument. Several instruments can also
//! execute against one book (see [`monte_core::execution_book`]). They then
//! share its queues and liquidity, while each keeps its own results.

use super::{BookCrossFills, OrderBookExchangeSimulator};
use crate::{
    config::OrderBookExchangeSimulatorConfig, order_set::OrderSet, util::ensure_instrument,
};
use monte_core::{InstrumentId, InternalOrderId};
use monte_execution::{ExecutionError, OrderEvent};
use std::collections::BTreeMap;

/// The orders sent on each instrument, since order events do not say.
#[derive(Debug)]
pub(super) struct TradedInstruments(BTreeMap<InstrumentId, OrderSet>);

impl OrderBookExchangeSimulator {
    /// A simulator of `book` that takes orders in `instruments`.
    pub(crate) fn for_book(
        book: InstrumentId,
        instruments: Vec<InstrumentId>,
        config: OrderBookExchangeSimulatorConfig,
    ) -> Self {
        let own_book_only = instruments == [book.clone()];
        let mut simulator = Self::new(book, config);
        if !own_book_only {
            let orders = instruments
                .into_iter()
                .map(|instrument| (instrument, OrderSet::default()));
            simulator.traded = Some(TradedInstruments(orders.collect()));
        }
        simulator
    }

    /// The instruments this simulator takes orders in.
    pub(crate) fn traded_instruments(&self) -> Vec<&InstrumentId> {
        match &self.traded {
            Some(traded) => traded.0.keys().collect(),
            None => vec![&self.instrument],
        }
    }

    /// Check that `instrument` trades here and that `order` was not sent on
    /// another instrument, and remember it as `instrument`'s.
    pub(super) fn claim_order(
        &mut self,
        instrument: &InstrumentId,
        order: &InternalOrderId,
    ) -> Result<(), ExecutionError> {
        let Some(TradedInstruments(orders)) = &mut self.traded else {
            return ensure_instrument(&self.instrument, instrument);
        };
        if let Some((other, _)) = orders
            .iter()
            .find(|(other, orders)| *other != instrument && orders.contains(order))
        {
            return Err(ExecutionError::new(format!(
                "order {order} was sent on {other}, not {instrument}"
            )));
        }
        let Some(orders) = orders.get_mut(instrument) else {
            return Err(ExecutionError::new(format!(
                "instrument {instrument} does not execute against simulator book {}",
                self.instrument
            )));
        };
        orders.insert(order);
        Ok(())
    }

    /// The instrument `order` was sent on.
    pub(super) fn instrument_of(&self, order: &InternalOrderId) -> &InstrumentId {
        self.traded
            .as_ref()
            .and_then(|TradedInstruments(orders)| {
                orders
                    .iter()
                    .find(|(_, orders)| orders.contains(order))
                    .map(|(instrument, _)| instrument)
            })
            .unwrap_or(&self.instrument)
    }

    /// [`Self::book_cross_fills`] for the orders sent on `instrument`.
    pub(crate) fn book_cross_fills_on(&self, instrument: &InstrumentId) -> Option<BookCrossFills> {
        self.counts_book_cross_fills().then(|| {
            let mut fills = self
                .book_cross_fills
                .get(instrument)
                .copied()
                .unwrap_or_default();
            for queued in self.undelivered_events().filter(|queued| queued.book_cross) {
                if let OrderEvent::Filled {
                    internal_order_id,
                    quantity,
                    ..
                } = &queued.event
                    && self.instrument_of(internal_order_id) == instrument
                {
                    fills.count -= 1;
                    fills.quantity -= quantity;
                }
            }
            fills
        })
    }
}
