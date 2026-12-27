use crate::test_support::{apply_book, apply_book_from_levels, signal_config};
use crate::{
    Dependency, Signal, SignalContext, SignalGraph, SignalNotification, SignalRegistry,
    SignalUpdate, SignalValue, required_id, required_signal_id_param,
};
use monte_config::SignalConfig;
use monte_core::{Side, SignalId};
use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
use proptest::prelude::*;
use serde_json::{Value, json};

const SECOND: u64 = 1_000_000_000;

fn config(id: &str, signal_type: &str, params: Value) -> SignalConfig {
    let Value::Object(params) = params else {
        panic!("params must be an object")
    };
    let params = params
        .iter()
        .map(|(key, value)| (key.as_str(), value.clone()));
    signal_config(id, signal_type, params.collect())
}

/// Every clocked signal on every kind of clock, over three kinds of input.
fn configs() -> Vec<SignalConfig> {
    let expression = |id: &str, expression: &str, signals: &[&str]| {
        config(
            id,
            "Expression",
            json!({"expression": expression, "signals": signals}),
        )
    };
    let mut configs = vec![
        config("a", "Midpoint", json!({"instrument": "EX.A"})),
        config("b", "Midpoint", json!({"instrument": "EX.B"})),
        config(
            "qty",
            "TradeAttrImpulse",
            json!({"instrument": "EX.A", "attr": "quantity"}),
        ),
        config("one", "Constant", json!({"value": 1.0})),
        config("length", "Constant", json!({"value": 3.0})),
        config("off", "Invalid", json!({})),
        // These two update in the end-of-packet step, `mean` always first.
        config(
            "mean",
            "Aggregate",
            json!({"input_signal": "a", "mode": "mean"}),
        ),
        config(
            "packets",
            "Aggregate",
            json!({"input_signal": "mean", "mode": "count"}),
        ),
        config("clock_time", "TimeClock", json!({"interval_seconds": 1.0})),
        config("clock_always", "Constant", json!({"value": 1.0})),
        config("clock_never", "Constant", json!({"value": 0.0})),
        // Turns on by becoming valid, always at the same value.
        config(
            "clock_validity",
            "Cond",
            json!({"condition": "qty", "signal_if_true": "one", "signal_if_false": "off"}),
        ),
        config(
            "clock_impulse",
            "TradeAttrImpulse",
            json!({"instrument": "EX.A", "attr": "quantity"}),
        ),
        expression("clock_packet", "mod(s0, 2) == 0", &["packets"]),
        // Moves with the input, and is invalid while either book is empty.
        expression("clock_price", "s0 > s1", &["a", "b"]),
        // Turned on by a clocked signal, so one propagation crosses two clocks.
        expression("clock_chained", "s0 > 11", &["ema_clock_time_a"]),
    ];
    let tree = json!([{
        "split_indices": [0, 0, 0],
        "split_conditions": [11.0, 1.0, 2.0],
        "left_children": [1, -1, -1],
        "right_children": [2, -1, -1],
        "default_left": [true, false, false],
    }]);
    for clock in [
        "clock_time",
        "clock_always",
        "clock_never",
        "clock_validity",
        "clock_impulse",
        "clock_packet",
        "clock_price",
        "clock_chained",
    ] {
        for input in ["a", "qty", "mean"] {
            let mut add = |name: &str, signal_type: &str, params: Value| {
                configs.push(config(
                    &format!("{name}_{clock}_{input}"),
                    signal_type,
                    params,
                ));
            };
            add(
                "ema",
                "EMA",
                json!({"input": input, "clock": clock, "length": "length"}),
            );
            // A length that changes, which reaches the signal like any input.
            add(
                "ema_b",
                "EMA",
                json!({"input": input, "clock": clock, "length": "b"}),
            );
            add(
                "wema",
                "WeightedEMA",
                json!({"input": input, "weight": "b", "clock": clock, "length": "length"}),
            );
            // Siblings that share one window or covariance and publish apart.
            for (name, output, min_periods) in [("med", "median", 2), ("iqr", "iqr", 4)] {
                let params = json!({
                    "input": input, "clock": clock, "window": 4,
                    "output": output, "min_periods": min_periods,
                });
                add(name, "RollingRank", params);
            }
            for (name, output, min_samples) in [("cov", "cov", 2), ("res", "residual", 3)] {
                let params = json!({
                    "x": input, "y": "b", "clock": clock, "output": output,
                    "half_life_s": 2.0, "min_samples": min_samples,
                });
                add(name, "EWCovariance", params);
            }
            add(
                "tree",
                "TreeEnsemble",
                json!({"signals": [input], "trees": tree.clone(), "clock": clock}),
            );
            // Clocked signals that must still run while the clock is idle.
            add(
                "band",
                "BollingerBand",
                json!({
                    "input": input, "clock": clock, "length": "length",
                    "num_std": "b", "output": "upper",
                }),
            );
            add(
                "sum",
                "Aggregate",
                json!({"input_signal": input, "mode": "sum", "sample_signal": clock}),
            );
        }
        // The clock itself as the input.
        configs.push(config(
            &format!("self_{clock}"),
            "EMA",
            json!({"input": clock, "clock": clock, "length": "length"}),
        ));
    }
    configs.push(config(
        "tree_unclocked",
        "TreeEnsemble",
        json!({"signals": ["qty"], "trees": tree}),
    ));
    configs
}

#[derive(Clone, Debug)]
enum Update {
    Book(&'static str, Option<f64>),
    Trade(f64),
}

/// One packet's updates, or a tick of the one-second clock.
#[derive(Clone, Debug)]
enum Event {
    Packet(Vec<Update>),
    Tick,
}

fn event() -> impl Strategy<Value = Event> {
    let mid = || prop_oneof![1 => Just(None), 6 => (8u8..14).prop_map(|mid| Some(f64::from(mid)))];
    let update = prop_oneof![
        3 => mid().prop_map(|mid| Update::Book("EX.A", mid)),
        2 => mid().prop_map(|mid| Update::Book("EX.B", mid)),
        2 => (1u8..4).prop_map(|quantity| Update::Trade(f64::from(quantity))),
    ];
    prop_oneof![
        4 => prop::collection::vec(update, 1..4).prop_map(Event::Packet),
        1 => Just(Event::Tick),
    ]
}

/// Apply one event as the engine does. Returns each step's notifications.
fn apply(graph: &mut SignalGraph, now_ns: u64, event: &Event) -> Vec<Vec<SignalNotification>> {
    match event {
        Event::Packet(updates) => {
            let mut steps = vec![graph.set_now_ns(now_ns)];
            for update in updates {
                steps.push(match *update {
                    Update::Book(instrument, Some(mid)) => {
                        apply_book(graph, instrument, mid - 1.0, mid + 1.0)
                    }
                    Update::Book(instrument, None) => {
                        apply_book_from_levels(graph, instrument, vec![], vec![])
                    }
                    Update::Trade(quantity) => {
                        let mut feed = Feed::new("EX.A");
                        graph.apply_feed_subscriptions(&mut feed);
                        let trade = TradeUpdate::new(now_ns, Side::Buy, 10.0, quantity);
                        graph.on_trade_update(&FeedTradeUpdate::new(&feed, trade))
                    }
                });
            }
            steps.push(graph.on_before_end_of_packet());
            steps.push(graph.on_after_packet());
            steps
        }
        Event::Tick => vec![
            graph.on_time_clock(now_ns, &[SECOND]),
            graph.on_before_end_of_packet(),
            graph.on_after_packet(),
            graph.on_time_clock_cleanup(),
        ],
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Skipping signals whose clock is idle changes nothing a caller can see:
    /// the same notifications in the same order, and the same values.
    #[test]
    fn matches_waking_every_dependent(events in prop::collection::vec(event(), 1..40)) {
        let configs = configs();
        let registry = SignalRegistry::with_builtins();
        let mut graph = SignalGraph::from_configs(&configs, &registry).unwrap();
        let mut reference = SignalGraph::from_configs(&configs, &registry).unwrap();
        reference.dependents_by_index.iter_mut().for_each(super::Dependents::ungate);

        for (i, event) in events.iter().enumerate() {
            let now_ns = (i as u64 + 1) * SECOND / 2;
            prop_assert_eq!(
                apply(&mut graph, now_ns, event),
                apply(&mut reference, now_ns, event),
                "event {}", i
            );
            for (index, id) in reference.order.iter().enumerate() {
                prop_assert_eq!(
                    graph.signal_snapshot_by_index(index),
                    reference.signal_snapshot_by_index(index),
                    "{} after event {}", id, i
                );
            }
        }
    }
}

/// Counts how often the graph wakes it.
struct Probe {
    id: SignalId,
    clock: Dependency,
    dependencies: Vec<SignalId>,
    calls: u32,
}

impl Signal for Probe {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn gating_clock(&self) -> Option<&SignalId> {
        Some(self.clock.id())
    }

    fn on_signal_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.calls += 1;
        SignalUpdate {
            value_dirty: true,
            validity_changed: false,
        }
    }

    fn value(&self) -> SignalValue {
        SignalValue::Number(self.calls.into())
    }

    fn is_valid(&self) -> bool {
        true
    }
}

fn probe_registry() -> SignalRegistry {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("Probe", |config| {
        let input = required_signal_id_param(config, "input")?;
        let clock = required_signal_id_param(config, "clock")?;
        let mut dependencies = vec![input.clone(), input];
        if config.params.get("list_clock") != Some(&json!(false)) {
            dependencies.push(clock.clone());
        }
        Ok(Box::new(Probe {
            id: required_id(config)?,
            clock: Dependency::new(clock),
            dependencies,
            calls: 0,
        }))
    });
    registry
}

#[test]
fn wakes_a_gated_signal_only_while_its_clock_is_active() {
    let configs = [
        config("a", "Midpoint", json!({"instrument": "EX.A"})),
        config("clock", "TimeClock", json!({"interval_seconds": 1.0})),
        config("probe", "Probe", json!({"input": "a", "clock": "clock"})),
    ];
    let mut graph = SignalGraph::from_configs(&configs, &probe_registry()).unwrap();
    let calls = |graph: &SignalGraph| graph.signal_value(&SignalId::from("probe"));

    apply_book(&mut graph, "EX.A", 9.0, 11.0);
    apply_book(&mut graph, "EX.A", 10.0, 12.0);
    assert_eq!(calls(&graph), Some(SignalValue::Number(0.0)));

    graph.on_time_clock(SECOND, &[SECOND]);
    assert_eq!(calls(&graph), Some(SignalValue::Number(1.0)));
    // An input that moves before the tick is cleaned up still wakes it.
    apply_book(&mut graph, "EX.A", 11.0, 13.0);
    assert_eq!(calls(&graph), Some(SignalValue::Number(2.0)));

    // Turning the clock off does not.
    graph.on_time_clock_cleanup();
    apply_book(&mut graph, "EX.A", 12.0, 14.0);
    assert_eq!(calls(&graph), Some(SignalValue::Number(2.0)));
}

#[test]
#[should_panic(expected = "gating clock clock is not one of its dependencies")]
fn rejects_a_gating_clock_that_is_not_a_dependency() {
    let configs = [
        config("a", "Midpoint", json!({"instrument": "EX.A"})),
        config("clock", "TimeClock", json!({"interval_seconds": 1.0})),
        config(
            "probe",
            "Probe",
            json!({"input": "a", "clock": "clock", "list_clock": false}),
        ),
    ];
    let _ = SignalGraph::from_configs(&configs, &probe_registry());
}
