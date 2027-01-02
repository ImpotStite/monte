use super::OrderBookExchangeSimulator;
use monte_core::{InstrumentId, InternalOrderId, Timestamp};
use monte_execution::OrderEvent;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

/// A request reaching the venue or a fill there, for venues that charge by
/// how much of each there is.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VenueActivity {
    /// The venue's time, not when we sent the request or heard of the fill.
    pub at: Timestamp,
    /// Its place among what the strategy sent and received, over all of its
    /// instruments, for those at one time.
    pub sequence: u64,
    pub kind: VenueActivityKind,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VenueActivityKind {
    /// A new order or a modify.
    Order,
    Cancel,
    /// A fill the strategy has received, worth `quote`.
    Fill {
        quote: f64,
    },
}

#[derive(Clone, Debug)]
pub(super) struct ActivityLog {
    /// By the instrument the order was sent on.
    activity: BTreeMap<InstrumentId, Vec<VenueActivity>>,
    /// Shared by the simulators of one strategy.
    next_sequence: Arc<AtomicU64>,
}

impl ActivityLog {
    fn push(&mut self, instrument: InstrumentId, at: Timestamp, kind: VenueActivityKind) {
        let sequence = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        let activity = self.activity.entry(instrument).or_default();
        activity.push(VenueActivity { at, sequence, kind });
    }
}

impl OrderBookExchangeSimulator {
    /// Keep every [`VenueActivity`] from here on, numbered from
    /// `next_sequence`.
    pub(crate) fn log_activity(&mut self, next_sequence: Arc<AtomicU64>) {
        self.activity = Some(ActivityLog {
            activity: BTreeMap::new(),
            next_sequence,
        });
    }

    /// `instrument`'s, in the order the strategy sent the requests and received
    /// the fills.
    pub(crate) fn activity(&self, instrument: &InstrumentId) -> &[VenueActivity] {
        self.activity
            .as_ref()
            .and_then(|log| log.activity.get(instrument))
            .map_or(&[], Vec::as_slice)
    }

    pub(super) fn record_request(
        &mut self,
        order: &InternalOrderId,
        at: Timestamp,
        kind: VenueActivityKind,
    ) {
        if self.activity.is_none() {
            return;
        }
        let instrument = self.instrument_of(order).clone();
        if let Some(log) = &mut self.activity {
            log.push(instrument, at, kind);
        }
    }

    /// `events` must still have the venue's times.
    pub(super) fn record_fills(&mut self, events: &[OrderEvent]) {
        if self.activity.is_none() {
            return;
        }
        for event in events {
            if let OrderEvent::Filled {
                timestamp,
                internal_order_id,
                price,
                quantity,
                ..
            } = event
            {
                let quote = price * quantity;
                let instrument = self.instrument_of(internal_order_id).clone();
                if let Some(log) = &mut self.activity {
                    log.push(instrument, *timestamp, VenueActivityKind::Fill { quote });
                }
            }
        }
    }
}
