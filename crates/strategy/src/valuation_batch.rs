use crate::{ActorSlot, MarketDataEngine, price_collar::valid_reference};
use monte_actors::usable_edge_bps;
use monte_core::SignalId;
use monte_signals::{SignalNotification, SignalSnapshot, SignalUpdate};
use std::borrow::Cow;
use std::sync::Arc;

/// One starting value per distinct Actor valuation, shared by all cases
/// using the same graph. Capture immediately before a batch of callbacks,
/// including after any packet cleanup that may have reset impulses.
#[derive(Clone, Default)]
pub struct ValuationBatch {
    // Graph index -> position in values, or usize::MAX for non-valuations.
    // Deferred batches retain their own values but share this fixed mapping.
    slots: Arc<[usize]>,
    values: Vec<Valuation>,
    // Positions in values, once per distinct order reference in this graph.
    order_references: Vec<usize>,
    // Once per distinct edge Signal. Unlike `values`, captured after the
    // end-of-packet decision, which has already acted on earlier changes.
    edges: Vec<Valuation>,
}

#[derive(Clone)]
struct Valuation {
    index: usize,
    before: SignalSnapshot,
}

impl ValuationBatch {
    pub fn new<'a>(data: &MarketDataEngine, ids: impl Iterator<Item = &'a SignalId>) -> Self {
        let mut slots = vec![usize::MAX; data.signal_graph.topological_order().len()];
        let mut values = Vec::new();
        for index in ids.filter_map(|id| data.signal_index(id)) {
            if slots[index] == usize::MAX {
                slots[index] = values.len();
                values.push(Valuation {
                    index,
                    before: data
                        .signal_snapshot_by_index(index)
                        .expect("valuation index")
                        .clone(),
                });
            }
        }
        Self {
            slots: slots.into(),
            values,
            order_references: Vec::new(),
            edges: Vec::new(),
        }
    }

    pub fn for_actors<'a>(
        data: &MarketDataEngine,
        actors: impl Iterator<Item = &'a ActorSlot> + Clone,
    ) -> Self {
        let mut batch = Self::new(data, actors.clone().flat_map(ActorSlot::valuations));
        batch.edges = Self::new(
            data,
            actors
                .clone()
                .filter_map(|actor| actor.edge_signal.as_ref()),
        )
        .values;
        for id in actors.filter_map(|actor| actor.order_reference_price.as_ref()) {
            if let Some(index) = data.signal_index(id) {
                batch.order_references.push(batch.slots[index]);
            }
        }
        batch.order_references.sort_unstable();
        batch.order_references.dedup();
        batch
    }

    /// Compare the last normal decision's snapshot (captured before the
    /// packet tail) with the final state after all cleanup callbacks.
    /// Report whether usability changed so only instruments with collars
    /// need to reevaluate moves between two usable prices.
    pub fn changed_order_references<'a>(
        &'a self,
        data: &'a MarketDataEngine,
    ) -> impl Iterator<Item = (&'a SignalId, bool)> {
        self.order_references.iter().filter_map(move |&slot| {
            let value = &self.values[slot];
            let before = valid_reference(Some(&value.before));
            let after = valid_reference(data.signal_snapshot_by_index(value.index));
            (before != after).then(|| {
                (
                    &data.signal_graph.topological_order()[value.index],
                    before.is_some() != after.is_some(),
                )
            })
        })
    }

    pub fn capture(&mut self, data: &MarketDataEngine) {
        Self::capture_values(&mut self.values, data);
    }

    /// Call after the end-of-packet decision and before any cleanup,
    /// including `on_time_clock_cleanup`.
    pub fn capture_edges(&mut self, data: &MarketDataEngine) {
        Self::capture_values(&mut self.edges, data);
    }

    /// Edge Signals whose usable value cleanup changed. The next packet starts
    /// from the new value, so it would not notice the change itself.
    pub fn changed_edges<'a>(
        &'a self,
        data: &'a MarketDataEngine,
    ) -> impl Iterator<Item = &'a SignalId> {
        self.edges
            .iter()
            .filter(|edge| {
                let after = data.signal_snapshot_by_index(edge.index);
                usable_edge_bps(&edge.before) != after.and_then(usable_edge_bps)
            })
            .map(|edge| &data.signal_graph.topological_order()[edge.index])
    }

    fn capture_values(values: &mut [Valuation], data: &MarketDataEngine) {
        for value in values {
            let snapshot = data
                .signal_snapshot_by_index(value.index)
                .expect("valuation index");
            value.before.clone_from(snapshot);
        }
    }

    /// Keep the original notifications for PnL marks and cycle reporting.
    /// Even a single impulse can be dirty without changing the valuation.
    pub fn actor_notifications<'a>(
        &self,
        data: &MarketDataEngine,
        notifications: impl Into<Cow<'a, [SignalNotification]>>,
    ) -> Cow<'a, [SignalNotification]> {
        let mut result = notifications.into();
        if self.values.is_empty() {
            return result;
        }
        for i in 0..result.len() {
            let n = &result[i];
            let Some(index) = data.signal_index(&n.id) else {
                continue;
            };
            let Some(value) = self.values.get(self.slots[index]) else {
                continue;
            };
            let after = data
                .signal_snapshot_by_index(index)
                .expect("valuation index");
            let update = SignalUpdate {
                // Invalid snapshots retain a number from the last valid update.
                value_dirty: n.update.value_dirty
                    && (value.before.is_valid || after.is_valid)
                    && value.before.value != after.value,
                validity_changed: n.update.validity_changed
                    && value.before.is_valid != after.is_valid,
            };
            if update != n.update {
                result.to_mut()[i].update = update;
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_config::SignalConfig;
    use monte_signals::SignalRegistry;

    #[test]
    fn unchanged_valuations_leave_interleaved_mark_notifications_intact() {
        let ids = ["Constant:mark", "Constant:ask", "Constant:bid"].map(SignalId::from);
        let configs = ids.each_ref().map(|id| SignalConfig {
            id: Some(id.clone()),
            signal_type: Some("Constant".into()),
            params: [("value".into(), 100.0.into())].into_iter().collect(),
        });
        let data =
            MarketDataEngine::from_signal_configs(&configs, [], &SignalRegistry::with_builtins())
                .unwrap();
        let mut batch = ValuationBatch::new(&data, [&ids[1], &ids[2], &ids[1]].into_iter());
        let event = |index: usize, value_dirty| SignalNotification {
            id: ids[index].clone(),
            update: SignalUpdate {
                value_dirty,
                validity_changed: false,
            },
        };
        let raw = [
            event(1, true),
            event(0, true),
            event(2, true),
            event(1, true),
        ];
        batch.capture(&data);
        let filtered = batch.actor_notifications(&data, raw.as_slice());
        assert_eq!(
            filtered.as_ref(),
            [
                event(1, false),
                raw[1].clone(),
                event(2, false),
                event(1, false)
            ]
        );
        assert!(raw.iter().all(|n| n.update.value_dirty));
    }
}
