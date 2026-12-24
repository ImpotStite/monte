//! Venue IDs observed during recovery. A sweep targets potential exposure
//! immediately, even when only later history can identify a modify attempt.

use super::{GroupPlan, HyperliquidOrders, fatal, settle::TerminalSize};
use monte_execution::ExecutionError;
use std::collections::{BTreeMap, VecDeque};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Evidence {
    // REST may omit the client ID. Give the local tracker first claim.
    Observed,
    // Bound to a live request. Its status and fills go through that request.
    Tracked,
    // Covered by the current terminal group plan until it is committed.
    Staged,
    // No matching request. Require a terminal update by venue ID.
    Untracked,
    Closed(TerminalSize),
    // Terminal status alone cannot decide who owns the executions.
    Canceled,
}

// A sweep can widen the required window while a read is in flight.
// Only a read started after that observation can clear the obligation.
#[derive(Default, PartialEq)]
enum History {
    #[default]
    Current,
    Required,
    Reading,
}

#[derive(Default)]
pub(super) struct RecoveryBook {
    ids: BTreeMap<u64, Evidence>,
    // Ownership can change as history arrives. An observed final size cannot.
    cancellations: BTreeMap<u64, TerminalSize>,
    // Bounded session memory for delayed opens after an accounted fill.
    recent: VecDeque<u64>,
    // Preserve the earliest bound across socket loss and failed reads.
    start_ms: Option<u64>,
    history: History,
}

impl RecoveryBook {
    pub(super) fn begin(&mut self, start_ms: u64) {
        self.start_ms.get_or_insert(start_ms);
    }

    pub(super) fn finish(&mut self) {
        self.ids.clear();
        self.cancellations.clear();
        self.start_ms = None;
        self.history = History::Current;
    }

    // A delayed open cannot undo terminal evidence. Only an observation
    // without a binding can be promoted to a known ownership state.
    fn observe(&mut self, oid: u64, state: Evidence) -> bool {
        if self.recent.contains(&oid) {
            return false;
        }
        match self.ids.get(&oid) {
            None => {}
            Some(Evidence::Observed) if state != Evidence::Observed => {}
            _ => return false,
        }
        self.ids.insert(oid, state);
        if state != Evidence::Tracked {
            self.history = History::Required;
        }
        true
    }

    pub(super) fn observe_untracked(&mut self, oid: u64) -> bool {
        self.observe(oid, Evidence::Untracked)
    }

    pub(super) fn tracked(&mut self, oid: u64) {
        if let Some(state @ Evidence::Observed) = self.ids.get_mut(&oid) {
            *state = Evidence::Tracked;
        }
    }

    pub(super) fn observed(&self, oid: u64) -> bool {
        matches!(self.ids.get(&oid), Some(Evidence::Observed))
    }

    pub(super) fn untracked(&self, oid: u64) -> bool {
        self.ids.get(&oid) == Some(&Evidence::Untracked)
    }

    pub(super) fn awaiting_terminal(&self, oid: u64) -> bool {
        matches!(
            self.ids.get(&oid),
            Some(Evidence::Observed | Evidence::Untracked)
        )
    }

    pub(super) fn accepts_terminal(&self, oid: u64) -> bool {
        self.awaiting_terminal(oid)
            || matches!(
                self.ids.get(&oid),
                Some(Evidence::Staged | Evidence::Canceled)
            )
    }

    pub(super) fn cancel_untracked(
        &mut self,
        oid: u64,
        total: Option<u64>,
        left: Option<u64>,
    ) -> Result<(), ExecutionError> {
        // An order may close during the outage and appear only in history.
        // Keep its size for comparison without creating a sweep obligation.
        let observed = self.accepts_terminal(oid);
        if !observed && (self.start_ms.is_none() || self.ids.contains_key(&oid)) {
            return Ok(());
        }
        if let (Some(quantity), Some(left)) = (total, left)
            && left <= quantity
        {
            let size = TerminalSize {
                quantity,
                executed: quantity - left,
            };
            if *self.cancellations.entry(oid).or_insert(size) != size {
                return Err(fatal(format!(
                    "conflicting Hyperliquid terminal sizes for oid {oid}"
                )));
            }
            if observed {
                self.ids.insert(oid, Evidence::Canceled);
            }
        } else if observed && !self.cancellations.contains_key(&oid) {
            self.ids.insert(oid, Evidence::Untracked);
        }
        Ok(())
    }

    pub(super) fn close(&mut self, oid: u64, size: TerminalSize) {
        if self.start_ms.is_some() {
            self.ids.insert(oid, Evidence::Closed(size));
        }
        if size.executed > 0 {
            if self.recent.len() == super::RECENTLY_FILLED_OID_LIMIT {
                self.recent.pop_front();
            }
            self.recent.push_back(oid);
        }
    }

    pub(super) fn check_fills(&self, plan: Option<&GroupPlan>) -> Result<(), ExecutionError> {
        // Consult the current projection without consuming the observation.
        // A retry can discard the plan before any trades are committed.
        for (&oid, observed) in &self.cancellations {
            let accounted = match self.ids.get(&oid) {
                Some(Evidence::Closed(size)) => Some(*size),
                _ => plan.and_then(|p| p.terminal(oid)),
            };
            if let Some(size) = accounted {
                if size != *observed {
                    return Err(fatal(format!(
                        "conflicting Hyperliquid terminal sizes for oid {oid}"
                    )));
                }
            } else if observed.executed > 0 && self.ids.contains_key(&oid) {
                return Err(fatal(format!(
                    "Hyperliquid filled an order this strategy did not place: oid {oid}"
                )));
            }
        }
        Ok(())
    }
}

impl HyperliquidOrders {
    pub(crate) fn observe_resting(&mut self, oid: u64, time: u64) {
        let book = &mut self.recovery_book;
        let Some(start) = book.start_ms else { return };
        if self.oids.contains_key(&oid) {
            book.observe(oid, Evidence::Tracked);
        } else {
            book.observe(oid, Evidence::Observed);
            // REST may supply an earlier timestamp for an ID first seen
            // on the socket. Re-read that interval even after a prior poll.
            if time < start && book.awaiting_terminal(oid) {
                book.start_ms = Some(time);
                book.history = History::Required;
            }
        }
    }

    pub(crate) fn sweep_oids(&self) -> impl Iterator<Item = u64> + '_ {
        self.recovery_book.ids.iter().filter_map(|(&oid, state)| {
            matches!(
                state,
                Evidence::Observed | Evidence::Tracked | Evidence::Untracked
            )
            .then_some(oid)
        })
    }

    pub(crate) fn unexpected_oids(&self) -> impl Iterator<Item = u64> + '_ {
        self.recovery_book
            .ids
            .iter()
            .filter_map(|(&oid, state)| (*state == Evidence::Untracked).then_some(oid))
    }

    pub(crate) fn history_required(&self) -> bool {
        self.recovery_book.history != History::Current
    }

    pub(crate) fn begin_history_read(&mut self) -> Option<u64> {
        let start = self.recovery_book.start_ms?;
        if !self.has_open_orders() && !self.history_required() {
            return None;
        }
        let oldest = if self.history_required() || self.unexpected_oids().next().is_some() {
            start
        } else {
            self.oldest_open_ms().unwrap_or(start)
        };
        // A new pass replaces the previous plan, including after a
        // socket loss. Restore sweep coverage until history confirms it.
        for state in self.recovery_book.ids.values_mut() {
            if *state == Evidence::Staged {
                *state = Evidence::Observed;
            }
        }
        // Only a successful history read can clear this obligation.
        self.recovery_book.history = History::Reading;
        Some(oldest)
    }

    pub(crate) fn finish_history_read(&mut self) {
        if self.recovery_book.history == History::Reading {
            self.recovery_book.history = History::Current;
        }
    }

    /// Resolve ownership only once the native tracker covers every request.
    pub(crate) fn reconcile_resting(&mut self, plan: Option<&GroupPlan>) -> bool {
        for (&oid, state) in &mut self.recovery_book.ids {
            if matches!(state, Evidence::Observed | Evidence::Staged) {
                *state = if plan.and_then(|p| p.terminal(oid)).is_some() {
                    Evidence::Staged
                } else {
                    self.recovery_book.history = History::Required;
                    Evidence::Untracked
                };
            }
        }
        self.unexpected_oids().next().is_some()
    }

    pub(crate) fn finish_recovery(&mut self) {
        self.pending_invalidations.clear();
        self.confirmed_invalidations.clear();
        self.recovery_book.finish();
    }
}
