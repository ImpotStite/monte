use super::*;
use crate::{
    SignalGraph, SignalRegistry,
    test_support::{assert_notification, signal_config},
};
use monte_core::Side;
use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
use serde_json::Value;

#[test]
fn expression_evaluates_arithmetic_functions_and_comparisons() {
    let runtime = SignalGraph::from_configs(
            &[
                signal_config("Constant:a", "Constant", vec![("value", Value::from(2.0))]),
                signal_config("Constant:b", "Constant", vec![("value", Value::from(3.0))]),
                signal_config("Constant:c", "Constant", vec![("value", Value::from(-4.0))]),
                signal_config(
                    "Expression:math",
                    "Expression",
                    vec![
                        (
                            "expression",
                            Value::String(
                                "min(s0 + s1 * 2, max(s2, -1), exp(0), abs(s2 + 1))".to_owned(),
                            ),
                        ),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("Constant:a".to_owned()),
                                Value::String("Constant:b".to_owned()),
                                Value::String("Constant:c".to_owned()),
                            ]),
                        ),
                    ],
                ),
                signal_config(
                    "Expression:compare",
                    "Expression",
                    vec![
                        (
                            "expression",
                            Value::String(
                                "!(s0 == 0) + (s1 >= 3) + (s0 != s1) + (s0 != 2) + -s2".to_owned(),
                            ),
                        ),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("Constant:a".to_owned()),
                                Value::String("Constant:b".to_owned()),
                                Value::String("Constant:c".to_owned()),
                            ]),
                        ),
                    ],
                ),
                signal_config(
                    "Expression:functions",
                    "Expression",
                    vec![
                        (
                            "expression",
                            Value::String(
                                "clamp(s2, -2, 2) + ln(exp(0)) + sqrt(s0 + s1 + 11) + pow(s0, s1 - 1) + sign(s2) + sign(0) + sign(s1) + if(s0 > s1, 100, 7)"
                                    .to_owned(),
                            ),
                        ),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("Constant:a".to_owned()),
                                Value::String("Constant:b".to_owned()),
                                Value::String("Constant:c".to_owned()),
                            ]),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

    assert!(runtime.is_valid(&SignalId::from("Expression:math")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:math")),
        Some(SignalValue::Number(-1.0))
    );
    assert!(runtime.is_valid(&SignalId::from("Expression:compare")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:compare")),
        Some(SignalValue::Number(7.0))
    );
    assert!(runtime.is_valid(&SignalId::from("Expression:functions")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:functions")),
        Some(SignalValue::Number(13.0))
    );
}

#[test]
fn if_evaluates_only_selected_branch() {
    let runtime = SignalGraph::from_configs(
        &[
            signal_config(
                "Constant:true",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
            signal_config(
                "Constant:false",
                "Constant",
                vec![("value", Value::from(0.0))],
            ),
            signal_config(
                "Constant:selected",
                "Constant",
                vec![("value", Value::from(42.0))],
            ),
            signal_config(
                "Midpoint:missing",
                "Midpoint",
                vec![("instrument", Value::String("EX.MISSING".to_owned()))],
            ),
            signal_config(
                "Expression:true_branch",
                "Expression",
                vec![
                    ("expression", Value::String("if(s0, s1, s2)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Constant:true".to_owned()),
                            Value::String("Constant:selected".to_owned()),
                            Value::String("Midpoint:missing".to_owned()),
                        ]),
                    ),
                ],
            ),
            signal_config(
                "Expression:false_branch",
                "Expression",
                vec![
                    ("expression", Value::String("if(s0, s2, s1)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Constant:false".to_owned()),
                            Value::String("Constant:selected".to_owned()),
                            Value::String("Midpoint:missing".to_owned()),
                        ]),
                    ),
                ],
            ),
            signal_config(
                "Expression:invalid_condition",
                "Expression",
                vec![
                    ("expression", Value::String("if(s0, s1, s1)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Midpoint:missing".to_owned()),
                            Value::String("Constant:selected".to_owned()),
                        ]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    assert!(!runtime.is_valid(&SignalId::from("Midpoint:missing")));
    for id in ["Expression:true_branch", "Expression:false_branch"] {
        assert!(runtime.is_valid(&SignalId::from(id)));
        assert_eq!(
            runtime.signal_value(&SignalId::from(id)),
            Some(SignalValue::Number(42.0))
        );
    }
    assert!(!runtime.is_valid(&SignalId::from("Expression:invalid_condition")));
}

#[test]
fn expression_updates_with_trade_attr_impulse_and_resets_after_packet() {
    let mut runtime = SignalGraph::from_configs(
        &[
            signal_config(
                "TradeAttrImpulse:signed_quantity",
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("signed_quantity".to_owned())),
                ],
            ),
            signal_config(
                "Expression:is_trade",
                "Expression",
                vec![
                    ("expression", Value::String("!(s0 == 0)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String(
                            "TradeAttrImpulse:signed_quantity".to_owned(),
                        )]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    assert!(runtime.is_valid(&SignalId::from("Expression:is_trade")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:is_trade")),
        Some(SignalValue::Number(0.0))
    );

    let mut feed = Feed::new("EX.A");
    runtime.apply_feed_subscriptions(&mut feed);
    let updates = runtime.on_trade_update(&FeedTradeUpdate::new(
        &feed,
        TradeUpdate::new(1, Side::Buy, 10.25, 7.5),
    ));

    assert_notification(&updates, "Expression:is_trade", true, false);
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:is_trade")),
        Some(SignalValue::Number(1.0))
    );

    let updates = runtime.on_after_packet();

    assert_notification(&updates, "Expression:is_trade", true, false);
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:is_trade")),
        Some(SignalValue::Number(0.0))
    );
}

#[test]
fn transforms_recover_on_validity_only_updates() {
    let mut configs = crate::test_support::validity_clock_inputs();
    configs.push(signal_config(
        "Expression:bounded",
        "Expression",
        vec![
            ("expression", Value::from("tanh(log1p(s0))")),
            ("signals", Value::Array(vec![Value::from("Cond:clock")])),
        ],
    ));
    let mut runtime =
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
    let mut feed = Feed::new("EX.A");
    runtime.apply_feed_subscriptions(&mut feed);
    let id = SignalId::from("Expression:bounded");
    assert!(!runtime.is_valid(&id));

    // The clock repeats 1 on the second trade, so only its validity changes.
    for ts in [1, 2] {
        let updates = runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(ts, Side::Buy, 100.0, 1.0),
        ));
        assert_notification(&updates, "Expression:bounded", ts == 1, true);
        // tanh(ln(2)) = (4 - 1) / (4 + 1).
        crate::test_support::assert_signal_number_close(&runtime, "Expression:bounded", 0.6);
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&id));
    }
}

#[test]
fn rejects_expression_signal_with_unknown_variable_reference() {
    let error = SignalGraph::from_configs(
        &[
            signal_config("Constant:a", "Constant", vec![("value", Value::from(2.0))]),
            signal_config(
                "Expression:bad",
                "Expression",
                vec![
                    ("expression", Value::String("s1 + 1".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:a".to_owned())]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        BuildError::InvalidField {
            signal: Some(SignalId::from("Expression:bad")),
            field: "expression".to_owned(),
            message: "references s1, but only 1 input signals were provided".to_owned(),
        }
    );
}

#[test]
fn rejects_expression_signal_with_invalid_syntax() {
    let error = SignalGraph::from_configs(
        &[signal_config(
            "Expression:bad",
            "Expression",
            vec![
                ("expression", Value::String("min()".to_owned())),
                ("signals", Value::Array(Vec::new())),
            ],
        )],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        BuildError::InvalidField {
            signal: Some(SignalId::from("Expression:bad")),
            field: "expression".to_owned(),
            message: "min requires at least one argument".to_owned(),
        }
    );
}

#[test]
fn non_finite_results_invalidate_expression_and_if_condition() {
    let runtime = SignalGraph::from_configs(
        &[
            signal_config(
                "Constant:zero",
                "Constant",
                vec![("value", Value::from(0.0))],
            ),
            signal_config(
                "Constant:one",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
            signal_config(
                "Expression:nan",
                "Expression",
                vec![
                    ("expression", Value::String("s0 / s0".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:inf",
                "Expression",
                vec![
                    ("expression", Value::String("s1 / s0".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Constant:zero".to_owned()),
                            Value::String("Constant:one".to_owned()),
                        ]),
                    ),
                ],
            ),
            signal_config(
                "Expression:if_nan",
                "Expression",
                vec![
                    ("expression", Value::String("if(s0 / s0, 1, 2)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    assert!(!runtime.is_valid(&SignalId::from("Expression:nan")));
    assert!(!runtime.is_valid(&SignalId::from("Expression:inf")));
    assert!(!runtime.is_valid(&SignalId::from("Expression:if_nan")));
}

#[test]
fn nan_and_inf_invalidate_comparisons_not_sign_and_clamp() {
    let runtime = SignalGraph::from_configs(
        &[
            signal_config(
                "Constant:zero",
                "Constant",
                vec![("value", Value::from(0.0))],
            ),
            signal_config(
                "Expression:cmp_nan",
                "Expression",
                vec![
                    ("expression", Value::String("(s0 / s0) != 0".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:not_nan",
                "Expression",
                vec![
                    ("expression", Value::String("!(s0 / s0)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:sign_nan",
                "Expression",
                vec![
                    ("expression", Value::String("sign(s0 / s0)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:clamp_nan",
                "Expression",
                vec![
                    (
                        "expression",
                        Value::String("clamp(s0 / s0, 0, 1)".to_owned()),
                    ),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:min_inf",
                "Expression",
                vec![
                    ("expression", Value::String("min(1 / s0, 100)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
            // Lazy `if` must still succeed when the untaken branch would divide by zero.
            signal_config(
                "Expression:if_lazy",
                "Expression",
                vec![
                    (
                        "expression",
                        Value::String("if(s0, s0 / s0, 42)".to_owned()),
                    ),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:zero".to_owned())]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    assert!(!runtime.is_valid(&SignalId::from("Expression:cmp_nan")));
    assert!(!runtime.is_valid(&SignalId::from("Expression:not_nan")));
    assert!(!runtime.is_valid(&SignalId::from("Expression:sign_nan")));
    assert!(!runtime.is_valid(&SignalId::from("Expression:clamp_nan")));
    assert!(!runtime.is_valid(&SignalId::from("Expression:min_inf")));
    assert!(runtime.is_valid(&SignalId::from("Expression:if_lazy")));
    crate::test_support::assert_signal_number_close(&runtime, "Expression:if_lazy", 42.0);
}

#[test]
fn math_functions_handle_extremes_and_invalid_intermediates() {
    let ctx = SignalContext::new(Default::default(), vec![]);
    let eval = |formula| parse_expression(formula).unwrap().eval(&ctx, &[]);

    assert_eq!(eval("expm1(1e-20)"), Some(1e-20));
    assert_eq!(eval("asinh(-1e-20)"), Some(-1e-20));
    assert_eq!(eval("hypot(3, -4)"), Some(5.0));
    assert_eq!(eval("hypot(1e200, 0)"), Some(1e200));
    assert_eq!(eval("round(-2.5)"), Some(-3.0));
    assert_eq!(eval("round(2.5)"), Some(3.0));
    assert_eq!(eval("ceil(-2.5)"), Some(-2.0));
    assert_eq!(eval("log2(8)"), Some(3.0));
    assert_eq!(eval("sigmoid(-1000)"), Some(0.0));
    assert_eq!(eval("sigmoid(1000)"), Some(1.0));
    assert_eq!(eval("softplus(1000)"), Some(1000.0));
    assert_eq!(eval("softplus(-1000)"), Some(0.0));
    assert!(eval("softplus(-50)").unwrap() > 0.0);
    assert!(eval("erfc(10)").unwrap() > 0.0);
    for formula in [
        "log2(0)",
        "log2(-1)",
        "expm1(1000)",
        "hypot(1, 1/0)",
        "sigmoid(1/0)",
        "softplus(ln(-1))",
    ] {
        assert_eq!(eval(formula), None, "{formula}");
    }
    assert_eq!(eval("if(0, log2(0), sigmoid(0))"), Some(0.5));
}

#[test]
fn rejects_functions_with_wrong_argument_count() {
    let cases = [
        ("abs(1, 2)", "abs requires exactly one argument"),
        ("clamp(1, 2)", "clamp requires exactly three arguments"),
        ("ln()", "ln requires exactly one argument"),
        ("log1p()", "log1p requires exactly one argument"),
        ("tanh(1, 2)", "tanh requires exactly one argument"),
        ("hypot(1)", "hypot requires exactly two arguments"),
        ("hypot(1, 2, 3)", "hypot requires exactly two arguments"),
        ("sigmoid()", "sigmoid requires exactly one argument"),
        ("softplus(1, 2)", "softplus requires exactly one argument"),
        ("sqrt(1, 2)", "sqrt requires exactly one argument"),
        ("pow(2)", "pow requires exactly two arguments"),
        ("sign()", "sign requires exactly one argument"),
        ("if(1, 2)", "if requires exactly three arguments"),
        ("floor(1, 2)", "floor requires exactly one argument"),
        ("mod(1)", "mod requires exactly two arguments"),
    ];

    for (expression, message) in cases {
        assert_eq!(parse_expression(expression).unwrap_err(), message);
    }
}

#[test]
fn expression_evaluates_floor_and_mod_and_invalidates_mod_by_zero() {
    let runtime = SignalGraph::from_configs(
        &[
            signal_config(
                "Constant:pos",
                "Constant",
                vec![("value", Value::from(3.7))],
            ),
            signal_config(
                "Constant:neg",
                "Constant",
                vec![("value", Value::from(-1.2))],
            ),
            signal_config(
                "Constant:zero",
                "Constant",
                vec![("value", Value::from(0.0))],
            ),
            signal_config(
                "Expression:floor_pos",
                "Expression",
                vec![
                    ("expression", Value::String("floor(s0)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:pos".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:floor_neg",
                "Expression",
                vec![
                    ("expression", Value::String("floor(s0)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:neg".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:mod_pos",
                "Expression",
                vec![
                    ("expression", Value::String("mod(s0, 2)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:pos".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:mod_neg",
                "Expression",
                vec![
                    ("expression", Value::String("mod(s0, 7)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:neg".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Expression:mod_zero",
                "Expression",
                vec![
                    ("expression", Value::String("mod(s0, s1)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Constant:pos".to_owned()),
                            Value::String("Constant:zero".to_owned()),
                        ]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    crate::test_support::assert_signal_number_close(&runtime, "Expression:floor_pos", 3.0);
    crate::test_support::assert_signal_number_close(&runtime, "Expression:floor_neg", -2.0);
    crate::test_support::assert_signal_number_close(&runtime, "Expression:mod_pos", 1.7);
    crate::test_support::assert_signal_number_close(&runtime, "Expression:mod_neg", 5.8);
    assert!(!runtime.is_valid(&SignalId::from("Expression:mod_zero")));
}
