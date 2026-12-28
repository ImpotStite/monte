//! Batch pure formulas only when every consumer accepts final packet values.
//! Keep a reversible log of numeric inputs: on invalidation the last valid
//! number may come from *inside* this packet, affecting both Actor callbacks.

use super::{MutableSignalState, SignalContext, SignalGraph, SignalId, SignalNotification};

/// A dependency-only formula whose entire state is its number and validity.
/// Both dependency callbacks must recompute from the context's numeric cache
/// alone. No clocks, direct subscriptions, history, cleanup or side effects.
pub trait PacketFormula: MutableSignalState {
    /// Reductions benefit from batching. Cheap transforms only join a
    /// batch when needed to carry a reduction to an Actor.
    fn starts_batch(&self) -> bool {
        false
    }

    fn evaluate(&self, context: &SignalContext) -> Option<f64>;
}

#[derive(Default)]
pub(super) struct PacketPlan {
    // Bit positions follow topological order. Larger plans stay eager.
    bit: Vec<u64>,
    nodes: Vec<usize>,
    children: Vec<u64>,
    inputs: Vec<bool>,
    changes: Vec<(usize, f64)>,
    steps: Vec<(usize, u64)>,
    dirty: u64,
    pending: u64,
}

impl SignalGraph {
    /// Only for a private strategy graph with no raw notification observers.
    /// Supply all Actor valuations and all signals requiring eager delivery.
    /// Unlisted leaves and their inputs remain eager.
    pub fn configure_packet_valuations<'a>(
        &mut self,
        valuations: impl Iterator<Item = &'a SignalId>,
        eager: impl Iterator<Item = &'a SignalId>,
    ) {
        assert!(!self.batching);
        self.packet_plan = None;
        let targets = self.notification_filter(valuations);
        let excluded = self.notification_filter(eager);
        let mut selected = vec![false; self.order.len()];
        for i in (0..self.order.len()).rev() {
            let children = &self.dependents_by_index[i];
            selected[i] = !excluded.selected[i]
                && (targets.selected[i] || children.iter().next().is_some())
                && children.iter().all(|child| selected[child])
                && self.signals[i].packet_formula().is_some();
        }
        let mut reached = vec![false; selected.len()];
        for i in 0..selected.len() {
            if !selected[i] {
                continue;
            }
            selected[i] = reached[i] || self.signals[i].packet_formula().unwrap().starts_batch();
            if selected[i] {
                for child in self.dependents_by_index[i].iter() {
                    reached[child] = true;
                }
            }
        }
        let nodes: Vec<_> = (0..selected.len()).filter(|&i| selected[i]).collect();
        if nodes.is_empty() || nodes.len() > u64::BITS as usize {
            return;
        }
        let mut bit = vec![0; selected.len()];
        for (slot, &index) in nodes.iter().enumerate() {
            bit[index] = 1u64 << slot;
        }
        let mut inputs = vec![false; selected.len()];
        let mut children = Vec::new();
        for (i, edges) in self.dependents_by_index.iter().enumerate() {
            let mask = edges.iter().fold(0, |mask, j| mask | bit[j]);
            if selected[i] {
                children.push(mask);
            } else {
                inputs[i] = mask != 0;
            }
        }
        self.packet_plan = Some(Box::new(PacketPlan {
            nodes,
            bit,
            inputs,
            children,
            ..Default::default()
        }));
    }

    pub fn begin_packet_valuations(&mut self) {
        self.batching = self.packet_plan.is_some();
    }

    pub fn finish_packet_valuations(&mut self, out: &mut Vec<SignalNotification>) {
        if !self.batching {
            return;
        }
        self.batching = false;
        let mut plan = self.packet_plan.take().unwrap();
        if plan.steps.len() == 1 {
            plan.apply(self, plan.pending, out);
        } else if plan.steps.len() > 1 {
            if let Some(mask) = plan.preview(self) {
                plan.commit(self, mask, out);
            } else {
                plan.replay(self, out);
            }
        }
        plan.changes.clear();
        plan.steps.clear();
        plan.pending = 0;
        self.packet_plan = Some(plan);
    }
}

fn pop(mask: &mut u64) -> usize {
    let slot = mask.trailing_zeros() as usize;
    *mask &= *mask - 1;
    slot
}

impl PacketPlan {
    pub(super) fn remember(&mut self, index: usize, context: &SignalContext) {
        if self.inputs[index] {
            self.changes.push((index, context.numeric[index]));
        }
    }

    pub(super) fn defer(&mut self, index: usize) -> bool {
        self.dirty |= self.bit[index];
        self.bit[index] != 0
    }

    pub(super) fn end_step(&mut self) {
        if self.dirty != 0 {
            self.steps.push((self.changes.len(), self.dirty));
            self.pending |= self.dirty;
            self.dirty = 0;
        }
    }

    // Only the numeric cache is speculative. Do not publish any result until
    // we know the entire affected suffix can skip intermediate values.
    fn preview(&self, graph: &mut SignalGraph) -> Option<u64> {
        let mut pending = self.pending;
        let mut evaluated = 0;
        while pending != 0 {
            let slot = pop(&mut pending);
            let i = self.nodes[slot];
            #[cfg(feature = "profiling")]
            let start = crate::profile_start(graph.profile.enabled());
            let value = graph.signals[i]
                .packet_formula()
                .unwrap()
                .evaluate(&graph.context);
            #[cfg(feature = "profiling")]
            if let Some(start) = start {
                graph
                    .profile
                    .record_signal_update(&graph.order[i], start.elapsed());
            }
            let Some(value) = value.filter(|v| *v != 0.0) else {
                // Equal signed zeros need not have identical bits. Preserve the
                // eager cache's behavior across a move away from zero and back.
                while evaluated != 0 {
                    let j = self.nodes[pop(&mut evaluated)];
                    graph.context.restore_numeric(j);
                }
                return None;
            };
            graph.context.numeric[i] = value;
            evaluated |= self.bit[i];
            pending |= self.children[slot];
        }
        Some(evaluated)
    }

    fn commit(&self, graph: &mut SignalGraph, mut mask: u64, out: &mut Vec<SignalNotification>) {
        while mask != 0 {
            let i = self.nodes[pop(&mut mask)];
            let value = graph.context.numeric[i];
            let update = graph.signals[i]
                .packet_formula()
                .unwrap()
                .set_number_and_validity(Some(value));
            if update.has_changes() {
                graph.refresh_context_snapshot(i);
                graph.record_update(out, i, update);
            }
        }
    }

    fn apply(&self, graph: &mut SignalGraph, mut pending: u64, out: &mut Vec<SignalNotification>) {
        while pending != 0 {
            let slot = pop(&mut pending);
            let i = self.nodes[slot];
            #[cfg(feature = "profiling")]
            let start = crate::profile_start(graph.profile.enabled());
            let update = graph.signals[i].on_signal_update(&graph.context);
            #[cfg(feature = "profiling")]
            if let Some(start) = start {
                graph
                    .profile
                    .record_signal_update(&graph.order[i], start.elapsed());
            }
            if update.has_changes() {
                graph.refresh_context_snapshot(i);
                graph.record_update(out, i, update);
                pending |= self.children[slot];
            }
        }
    }

    // Restore the inputs before this packet, then replay only the pure suffix
    // at each original dependency propagation. No feed or stateful callback
    // runs twice. Swapping in reverse also handles repeated writes to a slot.
    fn replay(&mut self, graph: &mut SignalGraph, out: &mut Vec<SignalNotification>) {
        for (i, old) in self.changes.iter_mut().rev() {
            std::mem::swap(&mut graph.context.numeric[*i], old);
        }
        let mut start = 0;
        for &(end, mask) in &self.steps {
            for &(i, value) in &self.changes[start..end] {
                graph.context.numeric[i] = value;
            }
            self.apply(graph, mask, out);
            start = end;
        }
        debug_assert_eq!(start, self.changes.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{apply_book, apply_book_from_levels, signal_config};
    use crate::{SignalRegistry, SignalValue};
    use serde_json::json;

    fn graph(extra: Option<monte_config::SignalConfig>) -> SignalGraph {
        let mut configs = vec![
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", json!("EX.A"))],
            ),
            signal_config(
                "Midpoint:b",
                "Midpoint",
                vec![("instrument", json!("EX.B"))],
            ),
            signal_config(
                "LinearCombination:sum",
                "LinearCombination",
                vec![
                    ("signals", json!(["Midpoint:a", "Midpoint:b"])),
                    ("weights", json!([1, 1])),
                ],
            ),
            signal_config(
                "Expression:fair",
                "Expression",
                vec![
                    ("signals", json!(["LinearCombination:sum", "Midpoint:b"])),
                    ("expression", json!("s1 / (s0 - 30)")),
                ],
            ),
        ];
        configs.extend(extra);
        let mut graph =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        apply_book(&mut graph, "EX.A", 10., 12.);
        apply_book(&mut graph, "EX.B", 20., 22.);
        graph
    }

    fn enable(graph: &mut SignalGraph) {
        graph.configure_packet_valuations(
            [&SignalId::from("Expression:fair")].into_iter(),
            std::iter::empty(),
        );
    }

    #[test]
    fn batches_a_chain_and_skips_a_round_trip() {
        let mut g = graph(None);
        enable(&mut g);
        g.begin_packet_valuations();
        let mut out = apply_book(&mut g, "EX.A", 12., 14.);
        out.extend(apply_book(&mut g, "EX.B", 21., 23.));
        assert_eq!(out.len(), 2);
        g.finish_packet_valuations(&mut out);
        assert_eq!(out.len(), 4);
        assert_eq!(out[2].id, SignalId::from("LinearCombination:sum"));
        assert_eq!(out[3].id, SignalId::from("Expression:fair"));
        assert_eq!(g.signal_value(&out[3].id), Some(SignalValue::Number(4.4)));

        g.begin_packet_valuations();
        let mut out = apply_book(&mut g, "EX.A", 8., 10.);
        out.extend(apply_book(&mut g, "EX.A", 12., 14.));
        g.finish_packet_valuations(&mut out);
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn preserves_last_valid_price_and_callbacks_even_on_arithmetic_invalidation() {
        let mut eager = graph(None);
        let mut batched = graph(None);
        enable(&mut batched);
        for mids in [
            [Some(14.), Some(9.)], // division by zero only at the leaf
            [Some(17.), None],     // the sum also turns invalid
            [Some(15.), None],     // changes the number while staying invalid
            [None, Some(15.)],
            [Some(9.), Some(15.)],
        ] {
            batched.begin_packet_valuations();
            let mut expected = Vec::new();
            let mut actual = Vec::new();
            for mid in mids {
                let send = |g: &mut SignalGraph| match mid {
                    Some(x) => apply_book(g, "EX.A", x - 1., x + 1.),
                    None => apply_book_from_levels(g, "EX.A", vec![], vec![]),
                };
                expected.extend(send(&mut eager));
                actual.extend(send(&mut batched));
            }
            batched.finish_packet_valuations(&mut actual);
            for id in eager.topological_order() {
                assert_eq!(eager.signal_snapshot(id), batched.signal_snapshot(id));
            }
            assert_eq!(
                eager.context.propagation_id(),
                batched.context.propagation_id()
            );
            let fair = SignalId::from("Expression:fair");
            if !eager.is_valid(&fair) {
                expected.retain(|n| n.id == fair);
                actual.retain(|n| n.id == fair);
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn alternate_sources_and_invalid_inputs_match_eager_across_packets() {
        let mut eager = graph(None);
        let mut batched = graph(None);
        enable(&mut batched);
        // All three-update combinations, carrying the final state into the
        // next packet. Changing B schedules both the sum and its consumer.
        for mut code in 0..8usize.pow(3) {
            batched.begin_packet_valuations();
            let mut out = Vec::new();
            for _ in 0..3 {
                let source = if code & 1 == 0 { "EX.A" } else { "EX.B" };
                let mid = [None, Some(9.), Some(15.), Some(21.)][(code >> 1) & 3];
                code >>= 3;
                let send = |g: &mut SignalGraph| match mid {
                    Some(x) => apply_book(g, source, x - 1., x + 1.),
                    None => apply_book_from_levels(g, source, vec![], vec![]),
                };
                send(&mut eager);
                out.extend(send(&mut batched));
            }
            batched.finish_packet_valuations(&mut out);
            for (index, id) in eager.topological_order().iter().enumerate() {
                assert_eq!(eager.signal_snapshot(id), batched.signal_snapshot(id));
                assert_eq!(
                    eager.context.numeric[index].to_bits(),
                    batched.context.numeric[index].to_bits()
                );
            }
        }
    }

    #[test]
    fn stateful_consumers_unobserved_leaves_and_marks_block_batching() {
        let sum = SignalId::from("LinearCombination:sum");
        let fair = SignalId::from("Expression:fair");
        for extra in [
            signal_config(
                "Accumulator:other",
                "Accumulator",
                vec![
                    ("input_signal", json!("LinearCombination:sum")),
                    ("snap_signal", json!("Midpoint:b")),
                ],
            ),
            signal_config(
                "Expression:other",
                "Expression",
                vec![
                    ("signals", json!(["LinearCombination:sum"])),
                    ("expression", json!("s0 + 1")),
                ],
            ),
        ] {
            let mut g = graph(Some(extra));
            enable(&mut g);
            assert!(g.packet_plan.is_none());
        }
        let mut g = graph(None);
        for mark in [&sum, &fair] {
            g.configure_packet_valuations([&fair].into_iter(), [mark].into_iter());
            assert!(g.packet_plan.is_none());
        }
    }

    #[test]
    fn a_notification_filter_selects_from_a_batch_too() {
        let fair = SignalId::from("Expression:fair");
        let mut g = graph(None);
        enable(&mut g);
        let mut filter = Some(g.notification_filter([&fair].into_iter()));
        g.swap_notification_filter(&mut filter);
        g.begin_packet_valuations();
        let mut out = apply_book(&mut g, "EX.A", 12., 14.);
        out.extend(apply_book(&mut g, "EX.B", 21., 23.));
        assert!(out.is_empty());
        g.finish_packet_valuations(&mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].id, fair);
        assert_eq!(g.signal_value(&fair), Some(SignalValue::Number(4.4)));
    }
}
