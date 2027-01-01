use super::test_support::{apply_book, apply_book_from_levels, assert_notification, signal_config};
use super::*;
use monte_core::Side;
use monte_feed::{BookUpdate, Feed, FeedBookLevel, FeedBookUpdate};
use std::collections::BTreeSet;

#[test]
fn builds_runtime_in_topological_order() {
    let runtime = sample_runtime();

    assert_eq!(
        runtime.topological_order(),
        &[
            SignalId::from("Midpoint:a"),
            SignalId::from("Midpoint:b"),
            SignalId::from("LinearCombination:fair"),
        ]
    );
}

#[test]
fn reports_subscribed_and_transitive_required_instruments() {
    let runtime = sample_runtime();
    assert_eq!(
        runtime.subscribed_instruments(),
        vec![InstrumentId::from("EX.A"), InstrumentId::from("EX.B")]
    );
    assert_eq!(
        runtime.required_instruments_for(&SignalId::from("Midpoint:a")),
        BTreeSet::from([InstrumentId::from("EX.A")])
    );
    assert_eq!(
        runtime.required_instruments_for(&SignalId::from("LinearCombination:fair")),
        BTreeSet::from([InstrumentId::from("EX.A"), InstrumentId::from("EX.B")])
    );
    assert!(
        runtime
            .required_instruments_for(&SignalId::from("Missing:x"))
            .is_empty()
    );
}

#[test]
fn builds_feed_local_book_subscriptions() {
    let mut runtime = sample_runtime();

    assert_eq!(
        runtime
            .feed_subscriptions(&InstrumentId::from("EX.A"))
            .book_update_subscribers(),
        &[SignalId::from("Midpoint:a")]
    );
    assert_eq!(
        runtime
            .feed_subscriptions(&InstrumentId::from("EX.B"))
            .book_update_subscribers(),
        &[SignalId::from("Midpoint:b")]
    );

    let unsubscribed_feed = Feed::from_levels(
        "EX.A",
        vec![FeedBookLevel::aggregate(10.0, 1.0)],
        vec![FeedBookLevel::aggregate(12.0, 1.0)],
    );
    let updates = runtime.on_book_update(&FeedBookUpdate::new(
        &unsubscribed_feed,
        BookUpdate::new(1, Side::Buy, 0.0, 0.0, 0.0),
    ));

    assert!(updates.is_empty());
    assert!(!runtime.is_valid(&SignalId::from("Midpoint:a")));
}

#[test]
fn propagates_value_and_validity_updates_to_dependent_signals() {
    let mut runtime = sample_runtime();

    let first = apply_book(&mut runtime, "EX.A", 10.0, 12.0);
    assert_notification(&first, "Midpoint:a", true, true);
    assert!(!runtime.is_valid(&SignalId::from("LinearCombination:fair")));

    let second = apply_book(&mut runtime, "EX.B", 100.0, 104.0);
    assert_notification(&second, "Midpoint:b", true, true);
    assert_notification(&second, "LinearCombination:fair", true, true);
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:fair")),
        Some(SignalValue::Number(56.5))
    );
    assert!(runtime.is_valid(&SignalId::from("LinearCombination:fair")));
}

#[test]
fn propagates_validity_changes_without_value_changes() {
    let mut runtime = sample_runtime();
    apply_book(&mut runtime, "EX.A", 10.0, 12.0);
    apply_book(&mut runtime, "EX.B", 100.0, 104.0);

    let updates = apply_book_from_levels(&mut runtime, "EX.A", vec![(10.0, 1.0)], vec![]);

    assert_notification(&updates, "Midpoint:a", false, true);
    assert_notification(&updates, "LinearCombination:fair", false, true);
    assert!(!runtime.is_valid(&SignalId::from("LinearCombination:fair")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:fair")),
        Some(SignalValue::Number(56.5))
    );
}

#[test]
fn propagates_value_changes_when_validity_is_unchanged() {
    let mut runtime = sample_runtime();
    apply_book(&mut runtime, "EX.A", 10.0, 12.0);
    apply_book(&mut runtime, "EX.B", 100.0, 104.0);

    let updates = apply_book(&mut runtime, "EX.A", 12.0, 14.0);

    assert_notification(&updates, "Midpoint:a", true, false);
    assert_notification(&updates, "LinearCombination:fair", true, false);
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:fair")),
        Some(SignalValue::Number(57.5))
    );
}

#[test]
fn value_dirty_bits_set_during_signal_update_trigger_downstream_signals() {
    let configs = [
        signal_config(
            "Midpoint:a",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "LinearCombination:intermediate",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("Midpoint:a".to_owned())]),
                ),
            ],
        ),
        signal_config(
            "LinearCombination:downstream",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String(
                        "LinearCombination:intermediate".to_owned(),
                    )]),
                ),
            ],
        ),
    ];
    let mut runtime =
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

    let updates = apply_book(&mut runtime, "EX.A", 10.0, 12.0);

    assert_notification(&updates, "Midpoint:a", true, true);
    assert_notification(&updates, "LinearCombination:intermediate", true, true);
    assert_notification(&updates, "LinearCombination:downstream", true, true);
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:downstream")),
        Some(SignalValue::Number(11.0))
    );
}

#[test]
fn signal_value_callbacks_run_before_signal_validity_callbacks() {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("PhaseProbe", build_phase_probe_signal);
    let configs = [
        signal_config(
            "Midpoint:a",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "PhaseProbe:probe",
            "PhaseProbe",
            vec![(
                "signals",
                Value::Array(vec![Value::String("Midpoint:a".to_owned())]),
            )],
        ),
        signal_config(
            "LinearCombination:downstream",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("PhaseProbe:probe".to_owned())]),
                ),
            ],
        ),
    ];
    let mut runtime = SignalGraph::from_configs(&configs, &registry).unwrap();

    let updates = apply_book(&mut runtime, "EX.A", 10.0, 12.0);

    assert_eq!(
        notification_summary(&updates),
        vec![
            ("Midpoint:a".to_owned(), true, true),
            ("PhaseProbe:probe".to_owned(), true, true),
            ("PhaseProbe:probe".to_owned(), true, false),
            ("LinearCombination:downstream".to_owned(), true, true),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:downstream")),
        Some(SignalValue::Number(11.0))
    );
}

#[test]
fn after_packet_subscribers_run_in_topological_order() {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("AfterPacketProbe", build_after_packet_probe_signal);
    let configs = [
        signal_config(
            "AfterPacketProbe:root",
            "AfterPacketProbe",
            vec![("signals", Value::Array(Vec::new()))],
        ),
        signal_config(
            "AfterPacketProbe:child",
            "AfterPacketProbe",
            vec![(
                "signals",
                Value::Array(vec![Value::String("AfterPacketProbe:root".to_owned())]),
            )],
        ),
    ];
    let mut runtime = SignalGraph::from_configs(&configs, &registry).unwrap();

    let updates = runtime.on_after_packet();

    assert_eq!(
        notification_summary(&updates),
        vec![
            ("AfterPacketProbe:root".to_owned(), true, true),
            ("AfterPacketProbe:child".to_owned(), true, true),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("AfterPacketProbe:root")),
        Some(SignalValue::Number(1.0))
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("AfterPacketProbe:child")),
        Some(SignalValue::Number(2.0))
    );
}

#[test]
fn before_end_of_packet_propagates_non_eop_dependents_before_downstream_eop_subscribers() {
    let configs = [
        signal_config(
            "Constant:step",
            "Constant",
            vec![("value", Value::from(7.0))],
        ),
        signal_config(
            "Constant:snap",
            "Constant",
            vec![("value", Value::from(1.0))],
        ),
        signal_config(
            "Accumulator:acc",
            "Accumulator",
            vec![
                ("input_signal", Value::String("Constant:step".to_owned())),
                ("snap_signal", Value::String("Constant:snap".to_owned())),
            ],
        ),
        signal_config(
            "Expression:doubled",
            "Expression",
            vec![
                ("expression", Value::String("s0 * 2".to_owned())),
                (
                    "signals",
                    Value::Array(vec![Value::String("Accumulator:acc".to_owned())]),
                ),
            ],
        ),
        signal_config(
            "Aggregate:last",
            "Aggregate",
            vec![
                (
                    "input_signal",
                    Value::String("Expression:doubled".to_owned()),
                ),
                ("mode", Value::String("last".to_owned())),
            ],
        ),
    ];
    let mut runtime =
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

    let first = runtime.on_before_end_of_packet();
    assert_eq!(
        notification_summary(&first),
        vec![
            ("Accumulator:acc".to_owned(), true, false),
            ("Expression:doubled".to_owned(), true, false),
            ("Aggregate:last".to_owned(), true, true),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("Aggregate:last")),
        Some(SignalValue::Number(14.0))
    );

    let second = runtime.on_before_end_of_packet();
    assert_eq!(
        notification_summary(&second),
        vec![
            ("Accumulator:acc".to_owned(), true, false),
            ("Expression:doubled".to_owned(), true, false),
            ("Aggregate:last".to_owned(), true, false),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("Aggregate:last")),
        Some(SignalValue::Number(28.0))
    );
}

#[test]
fn before_end_of_packet_diamond_updates_shared_non_eop_dependent_once() {
    let configs = [
        signal_config("Constant:a", "Constant", vec![("value", Value::from(10.0))]),
        signal_config("Constant:b", "Constant", vec![("value", Value::from(5.0))]),
        signal_config(
            "Constant:snap",
            "Constant",
            vec![("value", Value::from(1.0))],
        ),
        signal_config(
            "Accumulator:a",
            "Accumulator",
            vec![
                ("input_signal", Value::String("Constant:a".to_owned())),
                ("snap_signal", Value::String("Constant:snap".to_owned())),
            ],
        ),
        signal_config(
            "Accumulator:b",
            "Accumulator",
            vec![
                ("input_signal", Value::String("Constant:b".to_owned())),
                ("snap_signal", Value::String("Constant:snap".to_owned())),
            ],
        ),
        signal_config(
            "Expression:sum",
            "Expression",
            vec![
                ("expression", Value::String("s0 + s1".to_owned())),
                (
                    "signals",
                    Value::Array(vec![
                        Value::String("Accumulator:a".to_owned()),
                        Value::String("Accumulator:b".to_owned()),
                    ]),
                ),
            ],
        ),
        signal_config(
            "Aggregate:sum",
            "Aggregate",
            vec![
                ("input_signal", Value::String("Expression:sum".to_owned())),
                ("mode", Value::String("sum".to_owned())),
            ],
        ),
    ];
    let mut runtime =
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

    let first = runtime.on_before_end_of_packet();
    assert_eq!(
        notification_summary(&first),
        vec![
            ("Accumulator:a".to_owned(), true, false),
            ("Accumulator:b".to_owned(), true, false),
            ("Expression:sum".to_owned(), true, false),
            ("Aggregate:sum".to_owned(), true, false),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:sum")),
        Some(SignalValue::Number(15.0))
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("Aggregate:sum")),
        Some(SignalValue::Number(15.0))
    );

    let second = runtime.on_before_end_of_packet();
    assert_eq!(
        notification_summary(&second),
        vec![
            ("Accumulator:a".to_owned(), true, false),
            ("Accumulator:b".to_owned(), true, false),
            ("Expression:sum".to_owned(), true, false),
            ("Aggregate:sum".to_owned(), true, false),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:sum")),
        Some(SignalValue::Number(30.0))
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("Aggregate:sum")),
        Some(SignalValue::Number(45.0))
    );
}

#[test]
fn rejects_unknown_signal_type() {
    let error = SignalGraph::from_configs(
        &[signal_config("Custom:x", "Custom", vec![])],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(error, BuildError::UnknownSignalType("Custom".to_owned()));
}

#[test]
fn rejects_unknown_signal_dependency() {
    let error = SignalGraph::from_configs(
        &[signal_config(
            "LinearCombination:fair",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("Midpoint:missing".to_owned())]),
                ),
            ],
        )],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        BuildError::UnknownDependency {
            signal: SignalId::from("LinearCombination:fair"),
            dependency: SignalId::from("Midpoint:missing")
        }
    );
}

#[test]
fn rejects_signal_dependency_cycle() {
    let configs = [
        signal_config(
            "LinearCombination:a",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("LinearCombination:b".to_owned())]),
                ),
            ],
        ),
        signal_config(
            "LinearCombination:b",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("LinearCombination:a".to_owned())]),
                ),
            ],
        ),
    ];

    let error = SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap_err();

    assert!(matches!(error, BuildError::DependencyCycle(_)));
}

fn sample_runtime() -> SignalGraph {
    let configs = [
        signal_config(
            "Midpoint:a",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "Midpoint:b",
            "Midpoint",
            vec![("instrument", Value::String("EX.B".to_owned()))],
        ),
        signal_config(
            "LinearCombination:fair",
            "LinearCombination",
            vec![
                (
                    "weights",
                    Value::Array(vec![Value::from(0.5), Value::from(0.5)]),
                ),
                (
                    "signals",
                    Value::Array(vec![
                        Value::String("Midpoint:a".to_owned()),
                        Value::String("Midpoint:b".to_owned()),
                    ]),
                ),
            ],
        ),
    ];

    SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
}

#[derive(Clone, Debug)]
struct PhaseProbeSignal {
    id: SignalId,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for PhaseProbeSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn on_signal_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.set_value(1.0)
    }

    fn on_signal_valid_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.set_value(self.value.as_f64().unwrap_or(0.0) + 10.0)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

#[derive(Clone, Debug)]
struct AfterPacketProbeSignal {
    id: SignalId,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for AfterPacketProbeSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    fn on_after_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let dependency_value = self
            .dependencies
            .first()
            .and_then(|dependency| ctx.number(dependency))
            .unwrap_or(0.0);
        self.set_value(dependency_value + 1.0)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl AfterPacketProbeSignal {
    fn set_value(&mut self, value: f64) -> SignalUpdate {
        let old_value = self.value.clone();
        let old_validity = self.is_valid;
        self.value = SignalValue::Number(value);
        self.is_valid = true;
        SignalUpdate {
            value_dirty: old_value != self.value,
            validity_changed: old_validity != self.is_valid,
        }
    }
}

impl PhaseProbeSignal {
    fn set_value(&mut self, value: f64) -> SignalUpdate {
        let old_value = self.value.clone();
        let old_validity = self.is_valid;
        self.value = SignalValue::Number(value);
        self.is_valid = true;
        SignalUpdate {
            value_dirty: old_value != self.value,
            validity_changed: old_validity != self.is_valid,
        }
    }
}

fn build_phase_probe_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(PhaseProbeSignal {
        id: required_id(config)?,
        dependencies: required_signal_id_array_param(config, "signals")?,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn build_after_packet_probe_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(AfterPacketProbeSignal {
        id: required_id(config)?,
        dependencies: required_signal_id_array_param(config, "signals")?,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn notification_summary(notifications: &[SignalNotification]) -> Vec<(String, bool, bool)> {
    notifications
        .iter()
        .map(|notification| {
            (
                notification.id.to_string(),
                notification.update.value_dirty,
                notification.update.validity_changed,
            )
        })
        .collect()
}

#[test]
fn every_built_in_signal_type_passes_config_validation() {
    // Configs are validated against `ValidationRegistry::default()` before the
    // graph is built, so a type registered only here fails to load as
    // `unknown signal type`, and one listed only there fails to build.
    let registry = SignalRegistry::with_builtins();
    let built: BTreeSet<&str> = registry.constructors.keys().map(String::as_str).collect();
    let validation = monte_config::ValidationRegistry::default();
    let validated: BTreeSet<&str> = validation.signal_types().collect();

    assert_eq!(
        built, validated,
        "SignalRegistry::with_builtins() and ValidationRegistry::default() \
         (crates/config/src/validation.rs) must list the same signal types"
    );
}

#[test]
fn validation_registry_includes_custom_signal_types() {
    struct CustomSignal {
        id: SignalId,
    }
    impl Signal for CustomSignal {
        fn id(&self) -> &SignalId {
            &self.id
        }
        fn dependencies(&self) -> &[SignalId] {
            &[]
        }
        fn value(&self) -> SignalValue {
            SignalValue::Number(42.0)
        }
        fn is_valid(&self) -> bool {
            true
        }
    }

    let mut registry = SignalRegistry::with_builtins();
    registry.register("PrivateAlpha", |config| {
        Ok(Box::new(CustomSignal {
            id: required_id(config)?,
        }))
    });

    let validation = registry.validation_registry();
    assert!(validation.contains_signal_type("PrivateAlpha"));
    assert!(validation.contains_signal_type("Midpoint"));
    assert!(validation.contains_sampler_type("BookSampler"));

    let json = r#"{
        "samplers": [],
        "signals": [{"id": "PrivateAlpha:0123456789abcdef", "type": "PrivateAlpha"}],
        "output_signals": ["PrivateAlpha:0123456789abcdef"]
    }"#;
    assert!(monte_config::SignalSamplingConfig::from_json(json).is_err());
    let parsed =
        monte_config::SignalSamplingConfig::from_json_with_registry(json, &validation).unwrap();
    let graph = SignalGraph::from_configs(&parsed.signals, &registry).unwrap();
    assert_eq!(
        graph.signal_value(&SignalId::from("PrivateAlpha:0123456789abcdef")),
        Some(SignalValue::Number(42.0))
    );
}

#[test]
fn silent_feed_updates_can_request_one_cleanup_per_packet() {
    struct Probe {
        id: SignalId,
        instrument: InstrumentId,
        pending: bool,
        calls: usize,
    }

    impl Signal for Probe {
        fn id(&self) -> &SignalId {
            &self.id
        }
        fn dependencies(&self) -> &[SignalId] {
            &[]
        }
        fn book_update_subscriptions(&self) -> &[InstrumentId] {
            std::slice::from_ref(&self.instrument)
        }
        fn after_packet_subscribed(&self) -> bool {
            true
        }
        fn after_packet_only_when_updated(&self) -> bool {
            true
        }
        fn needs_after_packet_cleanup(&self) -> bool {
            self.pending
        }
        fn on_book_update(&mut self, _: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
            self.pending = event.is_synthetic;
            SignalUpdate::none()
        }
        fn on_after_packet(&mut self, _: &SignalContext) -> SignalUpdate {
            self.pending = false;
            self.calls += 1;
            SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            }
        }
        fn value(&self) -> SignalValue {
            SignalValue::Number(self.calls as f64)
        }
        fn is_valid(&self) -> bool {
            true
        }
    }

    let mut registry = SignalRegistry::with_builtins();
    registry.register("Probe", |config| {
        Ok(Box::new(Probe {
            id: required_id(config)?,
            instrument: InstrumentId::from("EX.A"),
            pending: false,
            calls: 0,
        }))
    });
    let configs = [signal_config("Probe:a", "Probe", vec![])];
    let mut graph = SignalGraph::from_configs(&configs, &registry).unwrap();
    let mut feed = Feed::new("EX.A");
    graph.apply_feed_subscriptions(&mut feed);
    // A second graph must resolve the same subscriptions by ID.
    let mut other = SignalGraph::from_configs(&configs, &registry).unwrap();
    for graph in [&mut graph, &mut other] {
        let ordinary = FeedBookUpdate::new(&feed, BookUpdate::new(1, Side::Buy, 99.0, 0.0, 1.0));
        assert!(graph.on_book_update(&ordinary).is_empty());
        assert!(graph.on_after_packet().is_empty());
        for ts in [2, 3] {
            assert!(
                graph
                    .on_book_update(&FeedBookUpdate::synthetic(&feed, ts))
                    .is_empty()
            );
        }
        assert_eq!(graph.on_after_packet().len(), 1);
        assert!(graph.on_after_packet().is_empty());
        assert_eq!(
            graph.signal_value(&SignalId::from("Probe:a")),
            Some(SignalValue::Number(1.0))
        );
    }
}

#[test]
fn after_packet_only_when_updated_runs_when_dirtied_by_dependency_propagation() {
    struct DepResetImpulse {
        id: SignalId,
        deps: Vec<SignalId>,
        value: f64,
        after_packet_calls: usize,
    }

    impl Signal for DepResetImpulse {
        fn id(&self) -> &SignalId {
            &self.id
        }
        fn dependencies(&self) -> &[SignalId] {
            &self.deps
        }
        fn after_packet_subscribed(&self) -> bool {
            true
        }
        fn after_packet_only_when_updated(&self) -> bool {
            true
        }
        fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
            if let Some(SignalValue::Number(v)) = ctx.snapshot(&self.deps[0]).map(|s| &s.value) {
                self.value = *v;
                return SignalUpdate {
                    value_dirty: true,
                    validity_changed: false,
                };
            }
            SignalUpdate::none()
        }
        fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
            self.after_packet_calls += 1;
            self.value = 0.0;
            SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            }
        }
        fn value(&self) -> SignalValue {
            SignalValue::Number(self.value)
        }
        fn is_valid(&self) -> bool {
            true
        }
    }

    let mut registry = SignalRegistry::with_builtins();
    registry.register("DepResetImpulse", |config| {
        Ok(Box::new(DepResetImpulse {
            id: required_id(config)?,
            deps: required_signal_id_array_param(config, "signals")?,
            value: 0.0,
            after_packet_calls: 0,
        }))
    });

    let mut mid_params = serde_json::Map::new();
    mid_params.insert("instrument".to_owned(), serde_json::json!("EX.A"));
    let mut dep_params = serde_json::Map::new();
    dep_params.insert("signals".to_owned(), serde_json::json!(["mid"]));
    let configs = vec![
        SignalConfig {
            id: Some(SignalId::from("mid")),
            signal_type: Some("Midpoint".to_owned()),
            params: mid_params,
        },
        SignalConfig {
            id: Some(SignalId::from("dep_imp")),
            signal_type: Some("DepResetImpulse".to_owned()),
            params: dep_params,
        },
    ];
    let mut graph = SignalGraph::from_configs(&configs, &registry).unwrap();
    test_support::apply_book(&mut graph, "EX.A", 99.0, 101.0);
    assert_eq!(
        graph.signal_value(&SignalId::from("dep_imp")),
        Some(SignalValue::Number(100.0))
    );
    let after = graph.on_after_packet();
    assert!(
        after.iter().any(|n| n.id == SignalId::from("dep_imp")),
        "expected dep_imp to reset in on_after_packet after dependency update"
    );
    assert_eq!(
        graph.signal_value(&SignalId::from("dep_imp")),
        Some(SignalValue::Number(0.0))
    );
}

#[test]
fn feed_subscriptions_from_another_graph_fall_back_safely_by_signal_id() {
    let mut params_a = serde_json::Map::new();
    params_a.insert("instrument".to_owned(), serde_json::json!("EX.A"));
    let configs_a = vec![
        SignalConfig {
            id: Some(SignalId::from("c1")),
            signal_type: Some("Constant".to_owned()),
            params: serde_json::Map::from_iter([("value".to_owned(), serde_json::json!(1.0))]),
        },
        SignalConfig {
            id: Some(SignalId::from("c2")),
            signal_type: Some("Constant".to_owned()),
            params: serde_json::Map::from_iter([("value".to_owned(), serde_json::json!(2.0))]),
        },
        SignalConfig {
            id: Some(SignalId::from("mid")),
            signal_type: Some("Midpoint".to_owned()),
            params: params_a.clone(),
        },
    ];
    // Graph B has fewer signals so Graph A's index (2) would be out of bounds if reused blindly.
    let configs_b = vec![SignalConfig {
        id: Some(SignalId::from("mid")),
        signal_type: Some("Midpoint".to_owned()),
        params: params_a,
    }];
    let registry = SignalRegistry::with_builtins();
    let graph_a = SignalGraph::from_configs(&configs_a, &registry).unwrap();
    let mut graph_b = SignalGraph::from_configs(&configs_b, &registry).unwrap();

    let mut feed = Feed::from_levels(
        "EX.A",
        vec![FeedBookLevel::aggregate(99.0, 1.0)],
        vec![FeedBookLevel::aggregate(101.0, 1.0)],
    );
    graph_a.apply_feed_subscriptions(&mut feed);
    let notifications = graph_b.on_book_update(&FeedBookUpdate::new(
        &feed,
        BookUpdate::new(1, Side::Buy, 99.0, 0.0, 1.0),
    ));
    assert!(notifications.iter().any(|n| n.id == SignalId::from("mid")));
    assert_eq!(
        graph_b.signal_value(&SignalId::from("mid")),
        Some(SignalValue::Number(100.0))
    );
}

#[test]
fn notification_filter_keeps_dependency_updates_and_restores_full_output() {
    let mut graph = sample_runtime();
    let fair = SignalId::from("LinearCombination:fair");
    let mut filter = Some(graph.notification_filter(std::iter::once(&fair)));
    graph.swap_notification_filter(&mut filter);
    let first = apply_book(&mut graph, "EX.A", 10.0, 12.0);
    assert!(first.iter().all(|note| note.id == fair));
    let second = apply_book(&mut graph, "EX.B", 100.0, 104.0);
    assert!(second.iter().all(|note| note.id == fair));
    assert_notification(&second, "LinearCombination:fair", true, true);
    assert_eq!(graph.signal_value(&fair), Some(SignalValue::Number(56.5)));

    let invalid = apply_book_from_levels(&mut graph, "EX.A", vec![(10.0, 1.0)], vec![]);
    assert_notification(&invalid, "LinearCombination:fair", false, true);
    assert!(invalid.iter().all(|note| note.id == fair));

    graph.swap_notification_filter(&mut filter);
    let restored = apply_book(&mut graph, "EX.A", 12.0, 14.0);
    assert_notification(&restored, "Midpoint:a", true, true);
    assert_notification(&restored, "LinearCombination:fair", true, true);
}

#[cfg(feature = "profiling")]
#[test]
fn profiling_counts_distinct_called_packets_across_multiple_callbacks_in_one_packet() {
    struct DepResetProbe {
        id: SignalId,
        deps: Vec<SignalId>,
        value: f64,
    }

    impl Signal for DepResetProbe {
        fn id(&self) -> &SignalId {
            &self.id
        }
        fn dependencies(&self) -> &[SignalId] {
            &self.deps
        }
        fn after_packet_subscribed(&self) -> bool {
            true
        }
        fn after_packet_only_when_updated(&self) -> bool {
            true
        }
        fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
            if let Some(SignalValue::Number(v)) = ctx.snapshot(&self.deps[0]).map(|s| &s.value) {
                self.value = *v;
                return SignalUpdate {
                    value_dirty: true,
                    validity_changed: false,
                };
            }
            SignalUpdate::none()
        }
        fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
            self.value = 0.0;
            SignalUpdate {
                value_dirty: true,
                validity_changed: false,
            }
        }
        fn value(&self) -> SignalValue {
            SignalValue::Number(self.value)
        }
        fn is_valid(&self) -> bool {
            true
        }
    }

    let mut registry = SignalRegistry::with_builtins();
    registry.register("DepResetProbe", |config| {
        Ok(Box::new(DepResetProbe {
            id: required_id(config)?,
            deps: required_signal_id_array_param(config, "signals")?,
            value: 0.0,
        }))
    });

    let configs = vec![
        signal_config(
            "mid",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "dep_probe",
            "DepResetProbe",
            vec![("signals", serde_json::json!(["mid"]))],
        ),
    ];
    let mut graph = SignalGraph::from_configs(&configs, &registry).unwrap();
    graph.set_profiling_enabled(true);

    // Packet 1: two book updates + on_after_packet should count as 1 distinct packet.
    apply_book(&mut graph, "EX.A", 99.0, 101.0);
    apply_book(&mut graph, "EX.A", 100.0, 102.0);
    let _ = graph.on_after_packet();

    let mid_id = SignalId::from("mid");
    let dep_id = SignalId::from("dep_probe");
    let mid_prof = &graph.profile().signals[&mid_id];
    let dep_prof = &graph.profile().signals[&dep_id];
    assert_eq!(mid_prof.feed_callbacks.count, 2);
    assert_eq!(mid_prof.called_packets, 1);
    assert_eq!(dep_prof.signal_updates.count, 2);
    assert_eq!(dep_prof.after_packet_callbacks.count, 1);
    assert_eq!(dep_prof.called_packets, 1);

    // Empty packet (early-return on_after_packet) advances packet boundary without calling signals.
    let _ = graph.on_after_packet();
    assert_eq!(graph.profile().signals[&mid_id].called_packets, 1);
    assert_eq!(graph.profile().signals[&dep_id].called_packets, 1);

    // Packet 3: new book update + on_after_packet increments called_packets to 2.
    apply_book(&mut graph, "EX.A", 101.0, 103.0);
    let _ = graph.on_after_packet();
    assert_eq!(graph.profile().signals[&mid_id].feed_callbacks.count, 3);
    assert_eq!(graph.profile().signals[&mid_id].called_packets, 2);
    assert_eq!(graph.profile().signals[&dep_id].called_packets, 2);
}

#[cfg(feature = "profiling")]
struct TimeClockProbe {
    id: SignalId,
    interval_ns: u64,
    ticks: f64,
}

#[cfg(feature = "profiling")]
impl Signal for TimeClockProbe {
    fn id(&self) -> &SignalId {
        &self.id
    }
    fn dependencies(&self) -> &[SignalId] {
        &[]
    }
    fn time_clock_interval_ns(&self) -> Option<u64> {
        Some(self.interval_ns)
    }
    fn on_time_clock(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.ticks += 1.0;
        SignalUpdate {
            value_dirty: true,
            validity_changed: false,
        }
    }
    fn value(&self) -> SignalValue {
        SignalValue::Number(self.ticks)
    }
    fn is_valid(&self) -> bool {
        true
    }
}

#[cfg(feature = "profiling")]
fn time_clock_probe_registry() -> SignalRegistry {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("TimeClockProbe", |config| {
        Ok(Box::new(TimeClockProbe {
            id: required_id(config)?,
            interval_ns: 1_000_000_000,
            ticks: 0.0,
        }))
    });
    registry
}

#[cfg(feature = "profiling")]
#[test]
fn profiling_records_time_clock_callbacks_without_inflating_called_packets() {
    let configs = vec![signal_config("clock_probe", "TimeClockProbe", vec![])];
    let mut graph = SignalGraph::from_configs(&configs, &time_clock_probe_registry()).unwrap();
    graph.set_profiling_enabled(true);

    // Non-matching interval must not record a callback.
    let _ = graph.on_time_clock(1_000_000_000, &[500_000_000]);
    assert_eq!(graph.profile().time_clock_callbacks.count, 0);
    assert!(
        !graph
            .profile()
            .signals
            .contains_key(&SignalId::from("clock_probe"))
    );

    // Matching interval records time_clock_callbacks without incrementing called_packets.
    let _ = graph.on_time_clock(2_000_000_000, &[1_000_000_000]);
    let _ = graph.on_time_clock(3_000_000_000, &[1_000_000_000]);
    let prof = &graph.profile().signals[&SignalId::from("clock_probe")];
    assert_eq!(graph.profile().time_clock_callbacks.count, 2);
    assert_eq!(prof.time_clock_callbacks.count, 2);
    assert_eq!(prof.called_packets, 0);
}

#[cfg(feature = "profiling")]
#[test]
fn profiling_counts_candles_but_not_clock_ticks_for_a_clock_dependent() {
    const INTERVAL_NS: u64 = 1_000_000_000;
    let configs = vec![
        signal_config("clock_probe", "TimeClockProbe", vec![]),
        signal_config(
            "mid",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "sum",
            "LinearCombination",
            vec![
                ("signals", serde_json::json!(["clock_probe", "mid"])),
                ("weights", serde_json::json!([1, 1])),
            ],
        ),
    ];
    let new_graph = || {
        let mut graph = SignalGraph::from_configs(&configs, &time_clock_probe_registry()).unwrap();
        graph.set_profiling_enabled(true);
        graph
    };
    let sum = SignalId::from("sum");

    // Clock ticks update the dependent without counting as packets.
    let mut graph = new_graph();
    for tick in 1..=3 {
        let _ = graph.on_time_clock(tick * INTERVAL_NS, &[INTERVAL_NS]);
        let _ = graph.on_time_clock_cleanup();
        let _ = graph.on_after_packet();
    }
    assert_eq!(graph.profile().signals[&sum].signal_updates.count, 3);
    assert_eq!(graph.profile().signals[&sum].called_packets, 0);

    // A packet after a tick counts again.
    apply_book(&mut graph, "EX.A", 99.0, 101.0);
    let _ = graph.on_after_packet();
    assert_eq!(graph.profile().signals[&sum].called_packets, 1);

    // A candle and its clock pulse are one packet.
    let mut graph = new_graph();
    let instrument = monte_core::InstrumentId::from("EX.A");
    for bar in 0..3 {
        let candle = monte_core::Candle {
            start_ns: bar * INTERVAL_NS,
            open: 100.0,
            high: 100.0,
            low: 100.0,
            close: 100.0,
            volume: 1.0,
        };
        let _ = graph.on_candle(&instrument, &candle);
        let _ = graph.on_time_clock((bar + 1) * INTERVAL_NS, &[INTERVAL_NS]);
        let _ = graph.on_after_candle();
    }
    assert_eq!(graph.profile().signals[&sum].signal_updates.count, 3);
    assert_eq!(graph.profile().signals[&sum].called_packets, 3);
}

#[test]
fn signals_declare_the_type_they_publish_and_pass_through_inputs_types() {
    let string = |value: &str| Value::String(value.to_owned());
    let attr = |id: &str, signal_type: &str, attr: &str| {
        signal_config(
            id,
            signal_type,
            vec![("instrument", string("EX.A")), ("attr", string(attr))],
        )
    };
    let copy = |id: &str, input: &str| {
        signal_config(id, "PreviousPacket", vec![("input_signal", string(input))])
    };
    let graph = SignalGraph::from_configs(
        &[
            signal_config(
                "Constant:one",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
            signal_config("Now:n", "Now", vec![]),
            attr("BlockchainAttr:block", "BlockchainAttr", "BlockNumber"),
            attr("BlockchainAttr:hash", "BlockchainAttr", "TransactionHash"),
            attr(
                "AggressorTradeImpulse:count",
                "AggressorTradeImpulse",
                "count",
            ),
            attr(
                "AggressorTradeImpulse:key",
                "AggressorTradeImpulse",
                "aggressor_key",
            ),
            copy("PreviousPacket:number", "Constant:one"),
            copy("PreviousPacket:a", "Hold:hash"),
            signal_config(
                "Hold:hash",
                "Hold",
                vec![
                    ("input_signal", string("BlockchainAttr:hash")),
                    ("update_signal", string("Constant:one")),
                ],
            ),
            copy("PreviousPacket:now", "Now:n"),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    for (id, expected) in [
        ("Constant:one", ValueType::Number),
        ("Now:n", ValueType::Integer),
        ("BlockchainAttr:block", ValueType::Integer),
        ("BlockchainAttr:hash", ValueType::Text),
        ("AggressorTradeImpulse:count", ValueType::Number),
        ("AggressorTradeImpulse:key", ValueType::Text),
        ("PreviousPacket:number", ValueType::Number),
        ("PreviousPacket:a", ValueType::Text),
        ("Hold:hash", ValueType::Text),
        ("PreviousPacket:now", ValueType::Integer),
    ] {
        let index = graph.signal_index(&SignalId::from(id)).unwrap();
        assert_eq!(
            graph.signal_value_type_by_index(index),
            Some(expected),
            "{id}"
        );
    }
}
