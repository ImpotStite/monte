//! Exact order statistics over the last N clocked observations.
mod tree;

use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use self::tree::Tree;
use super::{PropagationGate, clock_active};
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_usize_param, required_id, required_signal_id_param, required_string_param,
    required_usize_param,
};
use monte_config::SignalConfig;
use monte_core::SignalId;

#[derive(Clone, Copy)]
enum Output {
    Rank,
    Q25,
    Median,
    Q75,
    Iqr,
    Scaled,
}

// In release SignalGraph replays, shifting the vector cost more than tree
// traversal by 8,192 samples, even with mostly distinct inputs and all six
// outputs. Choose once per shared history, independent of output order.
const TREE_THRESHOLD: usize = 8_192;

enum Index {
    Sorted(Vec<f64>),
    Tree(Tree),
}

impl Index {
    fn select(&self, position: usize) -> f64 {
        match self {
            Self::Sorted(values) => values[position],
            Self::Tree(tree) => tree.select(position),
        }
    }

    fn bounds(&self, x: f64) -> (usize, usize) {
        match self {
            Self::Sorted(values) => (
                values.partition_point(|&v| v < x),
                values.partition_point(|&v| v <= x) - 1,
            ),
            Self::Tree(tree) => tree.bounds(x),
        }
    }
}

struct Window {
    size: usize,
    samples: VecDeque<f64>,
    index: Index,
    quartiles: [Option<f64>; 3],
}

impl Window {
    fn new(size: usize) -> Self {
        let index = if size >= TREE_THRESHOLD {
            Index::Tree(Tree::new())
        } else {
            Index::Sorted(Vec::new())
        };
        Self {
            size,
            samples: VecDeque::new(),
            index,
            quartiles: [None; 3],
        }
    }

    fn sample(&mut self, input: Option<f64>) {
        self.quartiles = [None; 3];
        let Some(x) = input else {
            self.samples.clear();
            match &mut self.index {
                Index::Sorted(values) => values.clear(),
                Index::Tree(tree) => tree.clear(),
            }
            return;
        };
        // Evict before insertion so a full window never needs an extra slot.
        let oldest = if self.samples.len() == self.size {
            self.samples.pop_front()
        } else {
            None
        };
        self.samples.push_back(x);
        match &mut self.index {
            Index::Sorted(values) => {
                if let Some(old) = oldest {
                    values.remove(values.partition_point(|&v| v < old));
                }
                values.insert(values.partition_point(|&v| v < x), x);
            }
            Index::Tree(tree) => {
                if let Some(old) = oldest {
                    tree.remove(old);
                }
                tree.insert(x);
            }
        }
    }

    // Sibling outputs can request the same quartile several times per sample.
    fn quartile(&mut self, quarter: usize) -> f64 {
        *self.quartiles[quarter - 1].get_or_insert_with(|| {
            let position = (self.samples.len() - 1) as f64 * (quarter as f64 * 0.25);
            let a = self.index.select(position.floor() as usize);
            if position.fract() == 0.0 {
                return a;
            }
            let b = self.index.select(position.ceil() as usize);
            let t = position.fract();
            if a.is_sign_negative() == b.is_sign_negative() {
                a + t * (b - a)
            } else {
                (1.0 - t) * a + t * b
            }
        })
    }

    fn iqr(&mut self) -> f64 {
        self.quartile(3) - self.quartile(1)
    }

    fn value(&mut self, output: Output, min_periods: usize) -> Option<f64> {
        if self.samples.len() < min_periods {
            return None;
        }
        let x = *self.samples.back()?;
        let value = match output {
            Output::Rank => {
                let (first, last) = self.index.bounds(x);
                (first + last) as f64 / (2.0 * (self.samples.len() - 1) as f64)
            }
            Output::Q25 => self.quartile(1),
            Output::Median => self.quartile(2),
            Output::Q75 => self.quartile(3),
            Output::Iqr => self.iqr(),
            Output::Scaled => {
                let width = self.iqr();
                if !width.is_finite() || width <= 0.0 {
                    return None;
                }
                (x - self.quartile(2)) / width
            }
        };
        value.is_finite().then_some(value)
    }
}

struct History {
    input: Dependency,
    clock: Dependency,
    propagation: PropagationGate,
    window: Window,
}

struct RollingRank {
    id: SignalId,
    dependencies: [SignalId; 2],
    history: Rc<RefCell<History>>,
    output: Output,
    // Publication can start at different times for siblings sharing one history.
    min_periods: usize,
    value: SignalValue,
    valid: bool,
}

impl Signal for RollingRank {
    fn id(&self) -> &SignalId {
        &self.id
    }
    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }
    fn gating_clock(&self) -> Option<&SignalId> {
        Some(&self.dependencies[1])
    }
    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        let mut history = self.history.borrow_mut();
        history.input.resolve(ctx);
        history.clock.resolve(ctx);
    }
    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let next = {
            let mut history = self.history.borrow_mut();
            if !clock_active(ctx, &history.clock) {
                return SignalUpdate::none();
            }
            if history.propagation.enter(ctx) {
                let input = ctx.valid_finite_number(&history.input);
                history.window.sample(input);
            }
            history.window.value(self.output, self.min_periods)
        };
        self.set_number_and_validity(next)
    }
    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.on_signal_update(ctx)
    }
    fn value(&self) -> SignalValue {
        self.value.clone()
    }
    fn is_valid(&self) -> bool {
        self.valid
    }
}

impl MutableSignalState for RollingRank {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }
    fn valid_mut(&mut self) -> &mut bool {
        &mut self.valid
    }
}

#[derive(Default)]
pub(crate) struct RollingRankFactory {
    histories: BTreeMap<([SignalId; 2], usize), Rc<RefCell<History>>>,
}

impl crate::SignalFactory for RollingRankFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        let size = required_usize_param(config, "window")?;
        if size < 2 {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "window".into(),
                message: "must be at least 2".into(),
            });
        }
        let min_periods = optional_usize_param(config, "min_periods", size)?;
        if !(2..=size).contains(&min_periods) {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "min_periods".into(),
                message: "must be between 2 and window inclusive".into(),
            });
        }
        let output = match required_string_param(config, "output")?.as_str() {
            "rank" => Output::Rank,
            "q25" => Output::Q25,
            "median" => Output::Median,
            "q75" => Output::Q75,
            "iqr" => Output::Iqr,
            "scaled" => Output::Scaled,
            _ => {
                return Err(BuildError::InvalidField {
                    signal: config.id.clone(),
                    field: "output".into(),
                    message: "expected rank, q25, median, q75, iqr, or scaled".into(),
                });
            }
        };
        let input = required_signal_id_param(config, "input")?;
        let clock = required_signal_id_param(config, "clock")?;
        let dependencies = [input.clone(), clock.clone()];
        let history = self
            .histories
            .entry((dependencies.clone(), size))
            .or_insert_with(|| {
                Rc::new(RefCell::new(History {
                    input: Dependency::new(input),
                    clock: Dependency::new(clock),
                    propagation: PropagationGate::default(),
                    window: Window::new(size),
                }))
            });
        Ok(Box::new(RollingRank {
            id: required_id(config)?,
            dependencies,
            history: Rc::clone(history),
            output,
            min_periods,
            value: SignalValue::default(),
            valid: false,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalFactory, SignalGraph, SignalRegistry,
        test_support::{apply_book, assert_signal_number_close, signal_config},
    };
    use proptest::strategy::Strategy;
    use serde_json::json;

    #[test]
    fn flat_window_ties_eviction_and_reset() {
        let mut window = Window::new(4);
        for _ in 0..4 {
            window.sample(Some(2.0));
        }
        assert_eq!(window.value(Output::Rank, 4), Some(0.5));
        assert_eq!(window.value(Output::Iqr, 4), Some(0.0));
        assert_eq!(window.value(Output::Scaled, 4), None);
        window.sample(Some(6.0));
        assert_eq!(window.value(Output::Q75, 4), Some(3.0));
        assert_eq!(window.value(Output::Scaled, 4), Some(4.0));
        window.sample(Some(2.0));
        assert_eq!(window.value(Output::Rank, 4), Some(1.0 / 3.0));
        window.sample(None);
        for x in 1..=3 {
            window.sample(Some(x as f64));
            assert_eq!(window.value(Output::Rank, 4), None);
        }
        window.sample(Some(4.0));
        assert_eq!(window.value(Output::Median, 4), Some(2.5));
    }

    #[test]
    fn partial_windows_use_current_count_and_restart_after_reset() {
        for size in [5, TREE_THRESHOLD] {
            let mut window = Window::new(size);
            for _ in 0..2 {
                window.sample(Some(10.0));
                assert_eq!(window.value(Output::Rank, 2), None);
                window.sample(Some(10.0));
                assert_eq!(window.value(Output::Rank, 2), Some(0.5));
                assert_eq!(window.value(Output::Scaled, 2), None);
                window.sample(Some(14.0));
                assert_eq!(window.value(Output::Rank, 3), Some(1.0));
                assert_eq!(window.value(Output::Scaled, 3), Some(2.0));
                assert_eq!(window.value(Output::Rank, size), None);
                window.sample(None);
            }
        }
    }

    fn config(output: &str, window: usize) -> SignalConfig {
        signal_config(
            &format!("RollingRank:{output}"),
            "RollingRank",
            vec![
                ("input", json!("Midpoint:a")),
                ("clock", json!("Constant:clock")),
                ("window", json!(window)),
                ("output", json!(output)),
            ],
        )
    }

    #[test]
    fn rejects_invalid_parameters_and_separates_windows() {
        let mut factory = RollingRankFactory::default();
        assert!(factory.build(&config("rank", 1)).is_err());
        assert!(factory.build(&config("unknown", 2)).is_err());
        for invalid in [json!(1), json!(6), json!(2.5), json!(true)] {
            let mut cfg = config("rank", 5);
            cfg.params.insert("min_periods".into(), invalid);
            assert!(factory.build(&cfg).is_err());
        }
        let mut early = config("rank", 5);
        early.params.insert("min_periods".into(), json!(2));
        factory.build(&early).unwrap();
        for size in [2, 5] {
            for output in ["rank", "median"] {
                factory.build(&config(output, size)).unwrap();
            }
        }
        assert_eq!(factory.histories.len(), 2);
    }

    fn graph(outputs: &[&str], clock: f64) -> SignalGraph {
        let mut configs = vec![
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", json!("EX.A"))],
            ),
            signal_config("Constant:clock", "Constant", vec![("value", json!(clock))]),
        ];
        configs.extend(outputs.iter().map(|name| config(name, 5)));
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }

    #[test]
    fn spike_and_eviction_match_with_shared_or_standalone_outputs() {
        let names = ["rank", "q25", "median", "q75", "iqr", "scaled"];
        let mut shared = graph(&names, 1.0);
        let mut alone = names.map(|name| graph(&[name], 1.0));
        let mut inactive = graph(&names, 0.0);
        for (i, x) in [10., 11., 12., 13., 1000., 11.].into_iter().enumerate() {
            apply_book(&mut shared, "EX.A", x - 1., x + 1.);
            apply_book(&mut inactive, "EX.A", x - 1., x + 1.);
            for (j, name) in names.iter().enumerate() {
                let id = SignalId::from(format!("RollingRank:{name}"));
                apply_book(&mut alone[j], "EX.A", x - 1., x + 1.);
                assert!(!inactive.is_valid(&id));
                assert_eq!(shared.is_valid(&id), i >= 4);
                assert_eq!(shared.is_valid(&id), alone[j].is_valid(&id));
                assert_eq!(shared.signal_value(&id), alone[j].signal_value(&id));
                if i == 4 {
                    assert_signal_number_close(
                        &shared,
                        &format!("RollingRank:{name}"),
                        [1., 11., 12., 13., 2., 494.][j],
                    );
                }
            }
        }
        assert_signal_number_close(&shared, "RollingRank:rank", 0.125);
        assert_signal_number_close(&shared, "RollingRank:scaled", -0.5);
    }

    #[test]
    fn validity_only_clock_tick_samples_once_and_cleanup_holds() {
        use monte_core::Side;
        use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};

        let mut configs = crate::test_support::validity_clock_inputs();
        let mut median = config("median", 2);
        median.params.insert("clock".into(), json!("Cond:clock"));
        configs.push(median);
        let mut graph =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        let mut feed = Feed::new("EX.A");
        graph.apply_feed_subscriptions(&mut feed);
        for (timestamp, price) in [(1, 11.0), (2, 15.0)] {
            apply_book(&mut graph, "EX.B", price - 1.0, price + 1.0);
            graph.on_after_packet();
            assert!(!graph.is_valid(&SignalId::from("RollingRank:median")));
            graph.on_trade_update(&FeedTradeUpdate::new(
                &feed,
                TradeUpdate::new(timestamp, Side::Buy, 100.0, 1.0),
            ));
            graph.on_after_packet();
        }
        assert_signal_number_close(&graph, "RollingRank:median", 13.0);
    }

    fn compare_backends(size: usize, inputs: impl IntoIterator<Item = Option<f64>>) {
        let mut sorted = Window::new(size);
        sorted.index = Index::Sorted(Vec::new());
        let mut tree = Window::new(size);
        tree.index = Index::Tree(Tree::new());
        for input in inputs {
            sorted.sample(input);
            tree.sample(input);
            for output in [
                Output::Scaled,
                Output::Iqr,
                Output::Rank,
                Output::Median,
                Output::Q25,
                Output::Q75,
            ] {
                assert_eq!(tree.value(output, 2), sorted.value(output, 2));
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(64))]
        #[test]
        fn indexes_agree_across_ties_evictions_and_recovery(
            size in 2usize..100,
            values in proptest::collection::vec(proptest::prop_oneof![
                4 => (-10i32..=10).prop_map(f64::from),
                2 => proptest::num::f64::NORMAL,
            ], 250..600),
        ) {
            let inputs = values.iter().copied().map(Some);
            compare_backends(size, inputs.clone().chain([None]).chain(inputs.rev()));
        }
    }

    #[test]
    fn large_window_switches_backend_and_handles_ordered_streams() {
        assert!(matches!(
            Window::new(TREE_THRESHOLD - 1).index,
            Index::Sorted(_)
        ));
        assert!(matches!(Window::new(TREE_THRESHOLD).index, Index::Tree(_)));
        let n = TREE_THRESHOLD;
        let increasing = (0..n + 100).map(|i| Some(i as f64));
        compare_backends(
            n,
            increasing
                .clone()
                .chain(increasing.rev())
                .chain(std::iter::repeat_n(Some(0.0), n)),
        );
    }
}
