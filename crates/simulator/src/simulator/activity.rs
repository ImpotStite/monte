use super::OrderBookExchangeSimulator;
use monte_core::Timestamp;
use monte_execution::OrderEvent;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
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
    activity: Vec<VenueActivity>,
    /// Shared by the simulators of one strategy.
    next_sequence: Arc<AtomicU64>,
}

impl ActivityLog {
    fn push(&mut self, at: Timestamp, kind: VenueActivityKind) {
        let sequence = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        self.activity.push(VenueActivity { at, sequence, kind });
    }
}

impl OrderBookExchangeSimulator {
    /// Keep every [`VenueActivity`] from here on, numbered from
    /// `next_sequence`.
    pub(crate) fn log_activity(&mut self, next_sequence: Arc<AtomicU64>) {
        self.activity = Some(ActivityLog {
            activity: Vec::new(),
            next_sequence,
        });
    }

    /// In the order the strategy sent the requests and received the fills.
    pub(crate) fn activity(&self) -> &[VenueActivity] {
        self.activity.as_ref().map_or(&[], |log| &log.activity)
    }

    pub(super) fn record_request(&mut self, at: Timestamp, kind: VenueActivityKind) {
        if let Some(log) = &mut self.activity {
            log.push(at, kind);
        }
    }

    /// `events` must still have the venue's times.
    pub(super) fn record_fills(&mut self, events: &[OrderEvent]) {
        let Some(log) = &mut self.activity else {
            return;
        };
        for event in events {
            if let OrderEvent::Filled {
                timestamp,
                price,
                quantity,
                ..
            } = event
            {
                let quote = price * quantity;
                log.push(*timestamp, VenueActivityKind::Fill { quote });
            }
        }
    }
}
