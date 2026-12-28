//! Which events reach which signals, when strategies share one graph.
//!
//! Most signals change only with their inputs, so strategies can share them
//! whatever else the graph is fed. A signal that [sees every
//! event](crate::Signal::sees_every_event) cannot be shared that way: a
//! `TimeLag` samples its input whenever `now_ns` advances, so an event only
//! one strategy takes would change what the others read. Each strategy, or
//! group taking the same events, gets its own copy of such a signal, in an
//! event scope that is active only for the events that group takes.

use super::{SignalGraph, SignalId};

pub(super) struct EventScopes {
    /// Each signal's scope, by index. `None` for a shared signal.
    of_signal: Vec<Option<usize>>,
    active: Vec<bool>,
    /// The time each scope last saw. A scope the graph's latest event did not
    /// reach is behind the graph's own `now_ns`.
    now_ns: Vec<u64>,
    /// The scopes the current event moves to a new time.
    advanced: Vec<bool>,
}

impl EventScopes {
    /// Move every active scope to `now_ns`; whether that is new to any.
    pub(super) fn advance(&mut self, now_ns: u64) -> bool {
        for (scope, seen_ns) in self.now_ns.iter_mut().enumerate() {
            self.advanced[scope] = self.active[scope] && *seen_ns != now_ns;
            if self.advanced[scope] {
                *seen_ns = now_ns;
            }
        }
        self.advanced.contains(&true)
    }
}

impl SignalGraph {
    /// Divide the graph into `count` event scopes, all active. `scope_of`
    /// gives a signal's scope, or `None` for one that every event reaches.
    pub fn set_event_scopes(
        &mut self,
        count: usize,
        scope_of: impl Fn(&SignalId) -> Option<usize>,
    ) {
        self.event_scopes = Some(EventScopes {
            of_signal: self.order.iter().map(scope_of).collect(),
            active: vec![true; count],
            now_ns: vec![self.context.now_ns(); count],
            advanced: vec![false; count],
        });
    }

    /// Choose the scopes the next callbacks reach. Does nothing in a graph
    /// without scopes.
    pub fn activate_event_scopes(&mut self, is_active: impl Fn(usize) -> bool) {
        if let Some(scopes) = &mut self.event_scopes {
            for (scope, active) in scopes.active.iter_mut().enumerate() {
                *active = is_active(scope);
            }
        }
    }

    #[inline]
    pub(super) fn event_reaches(&self, index: usize) -> bool {
        self.event_scopes
            .as_ref()
            .is_none_or(|scopes| scopes.of_signal[index].is_none_or(|scope| scopes.active[scope]))
    }

    #[inline]
    pub(super) fn now_advances(&self, index: usize) -> bool {
        self.event_scopes
            .as_ref()
            .is_none_or(|scopes| scopes.of_signal[index].is_none_or(|scope| scopes.advanced[scope]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SignalRegistry;
    use monte_config::SignalConfig;
    use serde_json::json;

    fn graph() -> SignalGraph {
        let configs: Vec<SignalConfig> = serde_json::from_value(json!([
            {"id": "Now:a", "type": "Now"},
            {"id": "Now:b", "type": "Now"},
        ]))
        .unwrap();
        let mut graph =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        graph.set_event_scopes(2, |id| Some(usize::from(id.as_str() == "Now:b")));
        graph
    }

    fn value(graph: &SignalGraph, id: &str) -> Option<f64> {
        graph
            .signal_value(&id.into())
            .and_then(|value| value.as_f64())
    }

    #[test]
    fn an_event_moves_only_its_own_scopes() {
        let mut graph = graph();
        graph.activate_event_scopes(|scope| scope == 0);
        assert_eq!(graph.set_now_ns(5).len(), 1);
        assert_eq!(value(&graph, "Now:a"), Some(5.0));
        assert!(!graph.is_valid(&"Now:b".into()));
    }

    #[test]
    fn a_scope_still_advances_to_a_time_another_scope_already_reached() {
        let mut graph = graph();
        graph.activate_event_scopes(|scope| scope == 0);
        graph.set_now_ns(5);
        graph.activate_event_scopes(|_| true);
        let updates = graph.set_now_ns(5);
        assert_eq!(updates.len(), 1, "scope 0 is already there");
        assert_eq!(value(&graph, "Now:b"), Some(5.0));
    }
}
