//! `WeightedEMA` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is sampled.
//! - `weight`: signal id whose non-negative numeric value weights `input`.
//! - `clock`: signal id controlling when sampling occurs.
//! - `length`: signal id whose numeric value controls smoothing length.
//!
//! Behavior:
//! - Depends on `input`, `weight`, `clock`, and `length`.
//! - Updates only when `clock` is valid and nonzero.
//! - Uses `length = max(length, 2.0)` and `alpha = 2.0 / (length + 1.0)`.
//! - Maintains decayed numerator `EMA(input * weight)` and denominator
//!   `EMA(weight)`, then emits `numerator / denominator`.
//! - A zero-weight sample leaves the output where it is.

use monte_config::SignalConfig;
use monte_core::SignalId;

use super::{PropagationGate, clock_active, ema_alpha};
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct WeightedEmaSignal {
    id: SignalId,
    input: Dependency,
    weight: Dependency,
    clock: Dependency,
    length: Dependency,
    dependencies: Vec<SignalId>,
    propagation: PropagationGate,
    numerator: f64,
    denominator: f64,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for WeightedEmaSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
        self.weight.resolve(ctx);
        self.clock.resolve(ctx);
        self.length.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_once_per_propagation(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_once_per_propagation(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl WeightedEmaSignal {
    fn update_once_per_propagation(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.propagation.enter(ctx) {
            return SignalUpdate::none();
        }
        self.update_if_clocked(ctx)
    }

    fn update_if_clocked(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !clock_active(ctx, &self.clock) {
            return SignalUpdate::none();
        }

        let Some(input) = ctx.valid_finite_number(&self.input) else {
            return self.set_number_and_validity(None);
        };
        let Some(weight) = ctx
            .valid_finite_number(&self.weight)
            .filter(|value| *value >= 0.0)
        else {
            return self.set_number_and_validity(None);
        };
        let Some(length) = ctx.valid_finite_number(&self.length) else {
            return self.set_number_and_validity(None);
        };

        let (numerator, denominator) = if self.is_valid {
            let alpha = ema_alpha(length);
            let decay = 1.0 - alpha;
            if weight == 0.0 {
                // Both sums shrink alike, so the average holds. Dividing them
                // again would not hold it once they underflow.
                self.numerator *= decay;
                self.denominator *= decay;
                return SignalUpdate::none();
            }
            (
                alpha * input * weight + decay * self.numerator,
                alpha * weight + decay * self.denominator,
            )
        } else {
            (input * weight, weight)
        };

        let next = numerator / denominator;
        if !numerator.is_finite()
            || !denominator.is_finite()
            || denominator <= 0.0
            || !next.is_finite()
        {
            return self.set_number_and_validity(None);
        }

        self.numerator = numerator;
        self.denominator = denominator;
        self.set_number_and_validity(Some(next))
    }
}

impl MutableSignalState for WeightedEmaSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_weighted_ema_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let input = required_signal_id_param(config, "input")?;
    let weight = required_signal_id_param(config, "weight")?;
    let clock = required_signal_id_param(config, "clock")?;
    let length = required_signal_id_param(config, "length")?;
    let dependencies = vec![input.clone(), weight.clone(), clock.clone(), length.clone()];

    Ok(Box::new(WeightedEmaSignal {
        id: required_id(config)?,
        input: Dependency::new(input),
        weight: Dependency::new(weight),
        clock: Dependency::new(clock),
        length: Dependency::new(length),
        dependencies,
        propagation: PropagationGate::default(),
        numerator: 0.0,
        denominator: 0.0,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_signal_number_close, signal_config},
    };
    use monte_core::Side;
    use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn weighted_ema_matches_ema_notional_over_ema_quantity_for_uneven_trades() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:price",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("price".to_owned())),
                    ],
                ),
                signal_config(
                    "TradeAttrImpulse:quantity",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Expression:clock",
                    "Expression",
                    vec![
                        ("expression", Value::String("s0 != 0".to_owned())),
                        (
                            "signals",
                            Value::Array(vec![Value::String(
                                "TradeAttrImpulse:quantity".to_owned(),
                            )]),
                        ),
                    ],
                ),
                signal_config(
                    "Expression:notional",
                    "Expression",
                    vec![
                        ("expression", Value::String("s0 * s1".to_owned())),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("TradeAttrImpulse:price".to_owned()),
                                Value::String("TradeAttrImpulse:quantity".to_owned()),
                            ]),
                        ),
                    ],
                ),
                signal_config(
                    "Constant:length",
                    "Constant",
                    vec![("value", Value::from(3.0))],
                ),
                signal_config(
                    "EMA:notional",
                    "EMA",
                    vec![
                        ("input", Value::String("Expression:notional".to_owned())),
                        ("clock", Value::String("Expression:clock".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
                signal_config(
                    "EMA:quantity",
                    "EMA",
                    vec![
                        (
                            "input",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                        ("clock", Value::String("Expression:clock".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
                signal_config(
                    "Expression:ratio",
                    "Expression",
                    vec![
                        ("expression", Value::String("s0 / s1".to_owned())),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("EMA:notional".to_owned()),
                                Value::String("EMA:quantity".to_owned()),
                            ]),
                        ),
                    ],
                ),
                signal_config(
                    "WeightedEMA:trade_price",
                    "WeightedEMA",
                    vec![
                        ("input", Value::String("TradeAttrImpulse:price".to_owned())),
                        (
                            "weight",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                        ("clock", Value::String("Expression:clock".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_trade(&mut runtime, 1, 10.0, 1.0);
        assert_weighted_matches_composition(&runtime, 10.0);

        runtime.on_after_packet();
        apply_trade(&mut runtime, 2, 20.0, 3.0);
        assert_weighted_matches_composition(&runtime, 17.5);

        runtime.on_after_packet();
        apply_trade(&mut runtime, 3, 30.0, 1.0);
        assert_weighted_matches_composition(&runtime, 65.0 / 3.0);
    }

    #[test]
    fn validity_only_clock_tick_updates_weighted_ema() {
        use crate::test_support::apply_book;

        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:a",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.B".to_owned()))],
                ),
                signal_config(
                    "TradeAttrImpulse:qty",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:one",
                    "Constant",
                    vec![("value", Value::from(1.0))],
                ),
                signal_config("Invalid:off", "Invalid", vec![]),
                signal_config(
                    "Cond:clock",
                    "Cond",
                    vec![
                        (
                            "condition",
                            Value::String("TradeAttrImpulse:qty".to_owned()),
                        ),
                        ("signal_if_true", Value::String("Constant:one".to_owned())),
                        ("signal_if_false", Value::String("Invalid:off".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:length",
                    "Constant",
                    vec![("value", Value::from(3.0))],
                ),
                signal_config(
                    "WeightedEMA:a",
                    "WeightedEMA",
                    vec![
                        ("input", Value::String("Midpoint:a".to_owned())),
                        ("weight", Value::String("Constant:one".to_owned())),
                        ("clock", Value::String("Cond:clock".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book(&mut runtime, "EX.B", 9.0, 11.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 1, 100.0, 1.0);
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "WeightedEMA:a", 10.0);

        apply_book(&mut runtime, "EX.B", 19.0, 21.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 2, 100.0, 1.0);
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "WeightedEMA:a", 15.0);
    }

    #[test]
    fn overflow_invalidates_weighted_ema_without_emitting_infinity() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:price",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("price".to_owned())),
                    ],
                ),
                signal_config(
                    "TradeAttrImpulse:quantity",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:clock",
                    "Constant",
                    vec![("value", Value::from(1.0))],
                ),
                signal_config(
                    "Constant:length",
                    "Constant",
                    vec![("value", Value::from(3.0))],
                ),
                signal_config(
                    "WeightedEMA:a",
                    "WeightedEMA",
                    vec![
                        ("input", Value::String("TradeAttrImpulse:price".to_owned())),
                        (
                            "weight",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                        ("clock", Value::String("Constant:clock".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_trade(&mut runtime, 1, 1e200, 1e200);
        assert!(!runtime.is_valid(&monte_core::SignalId::from("WeightedEMA:a")));
    }

    #[test]
    fn zero_weight_samples_hold_the_average_until_the_next_weighted_one() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:price",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("price".to_owned())),
                    ],
                ),
                signal_config(
                    "TradeAttrImpulse:quantity",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:length",
                    "Constant",
                    vec![("value", Value::from(5.0))],
                ),
                signal_config(
                    "WeightedEMA:a",
                    "WeightedEMA",
                    vec![
                        ("input", Value::String("TradeAttrImpulse:price".to_owned())),
                        (
                            "weight",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                        ("clock", Value::String("TradeAttrImpulse:price".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_trade(&mut runtime, 1, 100.0, 1.0);
        for timestamp in 2..3_000 {
            runtime.on_after_packet();
            apply_trade(&mut runtime, timestamp, 200.0, 0.0);
        }
        assert_signal_number_close(&runtime, "WeightedEMA:a", 100.0);

        runtime.on_after_packet();
        apply_trade(&mut runtime, 3_000, 200.0, 1.0);
        assert_signal_number_close(&runtime, "WeightedEMA:a", 200.0);
    }

    #[test]
    fn after_packet_impulse_reset_does_not_double_sample_with_persistent_clock() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:price",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("price".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:one",
                    "Constant",
                    vec![("value", Value::from(1.0))],
                ),
                signal_config(
                    "Constant:length",
                    "Constant",
                    vec![("value", Value::from(3.0))],
                ),
                signal_config(
                    "WeightedEMA:a",
                    "WeightedEMA",
                    vec![
                        ("input", Value::String("TradeAttrImpulse:price".to_owned())),
                        ("weight", Value::String("Constant:one".to_owned())),
                        ("clock", Value::String("Constant:one".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_trade(&mut runtime, 1, 100.0, 1.0);
        assert_signal_number_close(&runtime, "WeightedEMA:a", 50.0);

        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "WeightedEMA:a", 50.0);
    }

    fn apply_trade(runtime: &mut SignalGraph, timestamp_ns: u64, price: f64, size: f64) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(timestamp_ns, Side::Buy, price, size),
        ));
    }

    fn assert_weighted_matches_composition(runtime: &SignalGraph, expected: f64) {
        assert_signal_number_close(runtime, "WeightedEMA:trade_price", expected);
        assert_signal_number_close(runtime, "Expression:ratio", expected);
    }
}
