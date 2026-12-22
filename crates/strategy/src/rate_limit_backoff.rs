//! Backing off a venue that refuses requests over its rate limit
//! ([`RejectReason::RateLimited`]).
//!
//! A venue's rate limit is an account-wide budget, so a refusal mutes the
//! whole venue, both sides and every Actor, rather than the order's side.
//! Submits and cancels back off separately, so cancels, which only remove
//! exposure, can still go out while submits wait:
//!
//! - **A refused submit** mutes the venue's submits for 1, 2, 4, 8, then 16 s.
//!   While they are muted an Actor that would reprice an order cancels it
//!   instead, and the engine turns a modify into a cancel, so no order rests
//!   at a price the strategy has moved away from.
//! - **A refused cancel** delays the venue's cancels for 250 ms, 500 ms, 1, 2,
//!   then 4 s, and mutes its submits until every refused cancel's order has
//!   ended: an order that cannot be cancelled must not gain a sibling. A
//!   cancel the engine drops while delayed is sent once the delay ends.
//!
//! One more refusal after the last step puts the strategy in `Stopped` mode.
//! A refusal that arrives while its kind is already backing off answers a
//! request sent before the backoff began (a burst is refused in one go), so it
//! does not count. A venue that refuses nothing for twice the last wait starts
//! over at the first step.
//!
//! A cancel refused because the venue is recovering its connection
//! ([`RejectReason::Reconnecting`]) waits 250 ms the same way, but is not a
//! step: the reconnect has its own time limit.
use monte_actors::OrderIntent;
use monte_core::{InstrumentId, InternalOrderId, Timestamp};
use monte_execution::{LiveOrder, OrderEvent, OrderManager, RejectReason};
use std::collections::{BTreeMap, BTreeSet};

const MS: Timestamp = 1_000_000;
const SECOND: Timestamp = 1_000 * MS;

/// How long each successive refused submit mutes the venue's submits.
pub(crate) const SUBMIT_MUTES_NS: [Timestamp; 5] =
    [SECOND, 2 * SECOND, 4 * SECOND, 8 * SECOND, 16 * SECOND];

/// How long each successive refused cancel delays the venue's cancels.
/// Shorter than the submit mutes: an order that cannot be cancelled in a fast
/// market is the exposure the backoff exists to limit.
pub(crate) const CANCEL_DELAYS_NS: [Timestamp; 5] =
    [250 * MS, 500 * MS, SECOND, 2 * SECOND, 4 * SECOND];

/// The venue an instrument trades on: its prefix, as in `HELLOTRADE`.
pub(crate) fn venue_of(instrument: &InstrumentId) -> &str {
    instrument
        .as_str()
        .split_once('.')
        .map_or(instrument.as_str(), |(venue, _)| venue)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestKind {
    Submit,
    Cancel,
}

impl RequestKind {
    fn schedule(self) -> &'static [Timestamp; 5] {
        match self {
            Self::Submit => &SUBMIT_MUTES_NS,
            Self::Cancel => &CANCEL_DELAYS_NS,
        }
    }

    fn describe(self) -> &'static str {
        match self {
            Self::Submit => "submits",
            Self::Cancel => "cancels",
        }
    }
}

/// One kind of request's backoff on one venue.
#[derive(Clone, Debug, Default)]
struct Backoff {
    /// Refusals counted since the venue last went quiet.
    steps: usize,
    /// When the current wait ends, until a cycle at or after it releases it.
    until: Option<Timestamp>,
    last_refusal_ns: Timestamp,
    last_wait_ns: Timestamp,
}

enum Refusal {
    /// Answers a request sent before the current wait began.
    AlreadyWaiting,
    Wait,
    Stop,
}

impl Backoff {
    fn waiting(&self, now: Timestamp) -> bool {
        self.until.is_some_and(|until| now < until)
    }

    fn refuse(&mut self, kind: RequestKind, now: Timestamp) -> Refusal {
        if self.waiting(now) {
            return Refusal::AlreadyWaiting;
        }
        if self.steps > 0
            && now.saturating_sub(self.last_refusal_ns) >= self.last_wait_ns.saturating_mul(2)
        {
            self.steps = 0;
        }
        let schedule = kind.schedule();
        // Past the last step the strategy stops; its cancels keep the last
        // delay between attempts rather than hammering the venue.
        let (wait_ns, outcome) = match schedule.get(self.steps) {
            Some(&wait_ns) => (wait_ns, Refusal::Wait),
            None => (schedule[schedule.len() - 1], Refusal::Stop),
        };
        self.steps = (self.steps + 1).min(schedule.len());
        self.until = Some(now.saturating_add(wait_ns));
        self.last_refusal_ns = now;
        self.last_wait_ns = wait_ns;
        outcome
    }

    /// Wait without counting a refusal.
    fn hold(&mut self, now: Timestamp, wait_ns: Timestamp) {
        if !self.waiting(now) {
            self.until = Some(now.saturating_add(wait_ns));
        }
    }
}

#[derive(Clone, Debug, Default)]
struct VenueBackoff {
    submits: Backoff,
    cancels: Backoff,
    /// Orders whose cancel the venue refused, which hold its submits muted
    /// until they end.
    refused_cancels: BTreeSet<InternalOrderId>,
    /// Orders whose cancel the engine dropped while cancels were delayed, to
    /// send once they are not.
    owed_cancels: BTreeSet<InternalOrderId>,
    /// Whether the venue's submits were muted at the last release check, so
    /// the cycle that unmutes them evaluates every Actor.
    submits_were_muted: bool,
}

impl VenueBackoff {
    fn submits_muted(&self, now: Timestamp) -> bool {
        self.submits.waiting(now) || !self.refused_cancels.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RateLimitBackoff {
    venues: BTreeMap<String, VenueBackoff>,
    /// When an order event released something, so a cycle that evaluates
    /// every Actor runs right away: an order event's cycle evaluates only the
    /// order's Actor.
    release_due_ns: Option<Timestamp>,
}

impl RateLimitBackoff {
    pub(crate) fn is_idle(&self) -> bool {
        self.venues.is_empty() && self.release_due_ns.is_none()
    }

    /// Count a rate-limit refusal among the applied order events. Returns why
    /// the strategy stops, if this refusal comes after the last step and the
    /// strategy is not `already_stopped`. That is read from the strategy's
    /// mode rather than kept here, so a strategy an operator sets back to
    /// `Normal` stops again.
    pub fn record_event(
        &mut self,
        event: &OrderEvent,
        order: &LiveOrder,
        now: Timestamp,
        already_stopped: bool,
    ) -> Option<String> {
        let (kind, reason) = match event {
            OrderEvent::Rejected {
                reason: reason @ RejectReason::RateLimited(_),
                ..
            } => (RequestKind::Submit, reason),
            OrderEvent::CancelRejected {
                reason: reason @ (RejectReason::RateLimited(_) | RejectReason::Reconnecting(_)),
                ..
            } => (RequestKind::Cancel, reason),
            _ => return None,
        };
        let venue_name = venue_of(&order.instrument);
        let venue = self.venues.entry(venue_name.to_owned()).or_default();
        if kind == RequestKind::Cancel {
            // Owed as well as refused: nothing else need ask for this cancel
            // again (an Actor whose price came back keeps the order), and the
            // venue's submits stay muted until the order ends.
            venue
                .refused_cancels
                .insert(order.internal_order_id.clone());
            venue.owed_cancels.insert(order.internal_order_id.clone());
        }
        if matches!(reason, RejectReason::Reconnecting(_)) {
            venue.cancels.hold(now, CANCEL_DELAYS_NS[0]);
            return None;
        }
        let backoff = match kind {
            RequestKind::Submit => &mut venue.submits,
            RequestKind::Cancel => &mut venue.cancels,
        };
        match backoff.refuse(kind, now) {
            Refusal::AlreadyWaiting | Refusal::Wait => None,
            Refusal::Stop if already_stopped => None,
            Refusal::Stop => {
                // An order event's cycle evaluates only that order's Actor;
                // every Actor has to see `Stopped` mode and cancel now.
                self.release_due_ns = Some(now);
                let waits = kind
                    .schedule()
                    .iter()
                    .map(|wait_ns| format_wait(*wait_ns))
                    .collect::<Vec<_>>()
                    .join(", ");
                Some(format!(
                    "rate limit backoff: {venue_name} still refused {} after waiting {waits}; \
                     last: {reason}",
                    kind.describe()
                ))
            }
        }
    }

    /// [`Self::release`] in an order event's cycle: what it releases waits
    /// for a cycle at `now` that evaluates every Actor.
    pub fn release_after_order_event(&mut self, now: Timestamp, manager: &OrderManager) {
        if self.release_due(now, manager) && self.release_due_ns.is_none() {
            self.release_due_ns = Some(now);
        }
    }

    /// Release what has come due by `now`: waits that have ended, and refused
    /// cancels whose orders have ended. Returns whether a venue's submits were
    /// unmuted or its cancels released since the last cycle, so this one
    /// evaluates every Actor.
    pub fn release(&mut self, now: Timestamp, manager: &OrderManager) -> bool {
        let pending = self.release_due_ns.take().is_some();
        self.release_due(now, manager) || pending
    }

    fn release_due(&mut self, now: Timestamp, manager: &OrderManager) -> bool {
        let mut released = false;
        for venue in self.venues.values_mut() {
            for backoff in [&mut venue.submits, &mut venue.cancels] {
                if backoff.until.is_some_and(|until| until <= now) {
                    backoff.until = None;
                    released = true;
                }
            }
            venue.refused_cancels.retain(|id| is_open(manager, id));
            venue.owed_cancels.retain(|id| is_open(manager, id));
            let muted = venue.submits_muted(now);
            released |= venue.submits_were_muted && !muted;
            venue.submits_were_muted = muted;
        }
        released
    }

    /// When the next wait ends, so a cycle runs then with nothing else to run
    /// one.
    pub fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.venues
            .values()
            .flat_map(|venue| [venue.submits.until, venue.cancels.until])
            .chain([self.release_due_ns])
            .flatten()
            .min()
    }

    /// The venues whose submits are muted at `now`, for the Actors' context.
    pub fn submit_muted_venues(&self, now: Timestamp) -> BTreeSet<String> {
        self.venues
            .iter()
            .filter(|(_, venue)| venue.submits_muted(now))
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Hold back what the backoff mutes: a submit on a muted venue is dropped
    /// and a modify becomes a cancel of its side; a cancel on a venue whose
    /// cancels are delayed is dropped and owed. Cancels owed on venues no
    /// longer delayed go first.
    pub fn filter_intents(
        &mut self,
        intents: Vec<OrderIntent>,
        now: Timestamp,
        manager: &OrderManager,
    ) -> Vec<OrderIntent> {
        if self.venues.is_empty() {
            return intents;
        }
        let mut result = self.owed_cancel_intents(now, manager);
        for intent in intents {
            let intent = match intent {
                OrderIntent::ModifyLimit {
                    actor_id,
                    instrument,
                    side,
                    ..
                } if self.submits_muted(&instrument, now) => OrderIntent::Cancel {
                    actor_id,
                    instrument,
                    side,
                },
                intent => intent,
            };
            match &intent {
                OrderIntent::SubmitLimit { instrument, .. }
                | OrderIntent::SubmitIoc { instrument, .. }
                | OrderIntent::ModifyLimit { instrument, .. } => {
                    if !self.submits_muted(instrument, now) {
                        result.push(intent);
                    }
                }
                OrderIntent::Cancel { instrument, .. }
                | OrderIntent::CancelAllForSide { instrument, .. }
                | OrderIntent::CancelOrder { instrument, .. }
                | OrderIntent::CancelAllForActor { instrument, .. } => {
                    if self.cancels_delayed(instrument, now) {
                        let targets = cancel_targets(&intent, manager);
                        if let Some(venue) = self.venues.get_mut(venue_of(instrument)) {
                            venue.owed_cancels.extend(targets);
                        }
                    } else {
                        result.push(intent);
                    }
                }
            }
        }
        result
    }

    /// Whether cancels are owed on a venue whose delay has ended, which a
    /// cycle that runs no Actor still has to send.
    pub fn has_owed_cancels_due(&self, now: Timestamp, manager: &OrderManager) -> bool {
        self.venues.values().any(|venue| {
            !venue.cancels.waiting(now)
                && venue.owed_cancels.iter().any(|id| {
                    manager.live_order(id).is_some_and(|order| {
                        order.is_cancelable_with(manager.cancel_identifier_for(&order.instrument))
                    })
                })
        })
    }

    fn owed_cancel_intents(&mut self, now: Timestamp, manager: &OrderManager) -> Vec<OrderIntent> {
        let mut intents = Vec::new();
        for venue in self.venues.values_mut() {
            if venue.cancels.waiting(now) {
                continue;
            }
            // An order still open but not cancelable yet (its submit or an
            // earlier cancel unanswered) stays owed until it can be cancelled
            // or ends.
            venue.owed_cancels.retain(|id| {
                let Some(order) = manager.live_order(id).filter(|order| order.is_open()) else {
                    return false;
                };
                if !order.is_cancelable_with(manager.cancel_identifier_for(&order.instrument)) {
                    return true;
                }
                intents.push(OrderIntent::CancelOrder {
                    actor_id: order.actor_id.clone(),
                    instrument: order.instrument.clone(),
                    internal_order_id: id.clone(),
                });
                false
            });
        }
        intents
    }

    fn submits_muted(&self, instrument: &InstrumentId, now: Timestamp) -> bool {
        self.venues
            .get(venue_of(instrument))
            .is_some_and(|venue| venue.submits_muted(now))
    }

    fn cancels_delayed(&self, instrument: &InstrumentId, now: Timestamp) -> bool {
        self.venues
            .get(venue_of(instrument))
            .is_some_and(|venue| venue.cancels.waiting(now))
    }
}

fn is_open(manager: &OrderManager, id: &InternalOrderId) -> bool {
    manager.live_order(id).is_some_and(LiveOrder::is_open)
}

/// The open orders a cancel intent names.
fn cancel_targets(intent: &OrderIntent, manager: &OrderManager) -> Vec<InternalOrderId> {
    let matches = |order: &LiveOrder| match intent {
        OrderIntent::Cancel {
            actor_id,
            instrument,
            side,
        }
        | OrderIntent::CancelAllForSide {
            actor_id,
            instrument,
            side,
        } => order.actor_id == *actor_id && order.instrument == *instrument && order.side == *side,
        OrderIntent::CancelOrder {
            internal_order_id, ..
        } => order.internal_order_id == *internal_order_id,
        OrderIntent::CancelAllForActor {
            actor_id,
            instrument,
        } => order.actor_id == *actor_id && order.instrument == *instrument,
        _ => false,
    };
    manager
        .orders()
        .values()
        .filter(|order| order.is_resting() && matches(order))
        .map(|order| order.internal_order_id.clone())
        .collect()
}

fn format_wait(wait_ns: Timestamp) -> String {
    if wait_ns.is_multiple_of(SECOND) {
        format!("{}s", wait_ns / SECOND)
    } else {
        format!("{}ms", wait_ns / MS)
    }
}

#[cfg(test)]
#[path = "rate_limit_backoff_tests.rs"]
mod tests;
