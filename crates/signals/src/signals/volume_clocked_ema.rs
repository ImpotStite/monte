//! `VolumeClockedEMA` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is sampled.
//! - `weight`: signal id whose non-negative numeric value is the volume
//!   increment for this update.
//! - `half_life`: signal id whose positive numeric value controls the volume
//!   half-life in the same units as `weight`.
//! - `bias_corrected`: optional bool, default `false`.
//!
//! Behavior:
//! - Depends on `input`, `weight`, and `half_life`.
//! - Updates only when `weight` is valid, finite, and positive, at most once
//!   per dependency propagation pass (even when a dependency changes both
//!   value and validity together).
//! - Invalidates when `weight` is valid, finite, and negative, or when
//!   `weight` is positive and `input`, `half_life`, or the updated EMA is
//!   invalid or non-finite (`NaN`, `±inf`) or `half_life <= 0`.
//! - Uses `alpha = 1.0 - 2.0^(-weight / half_life)`.
//! - By default, the first valid positive-weight input initializes the EMA to
//!   the input, and later updates emit `alpha * input + (1.0 - alpha) *
//!   previous`.
//! - With `bias_corrected`, the EMA instead starts from zero and is divided by
//!   the same EMA of a constant 1, so every input keeps its own `alpha` weight
//!   rather than the first standing in for all earlier volume. The first update
//!   still emits the input, and once far more than `half_life` volume has
//!   traded the two forms agree.
//! - Invalidation resets the state; the next update starts over.
//! - A large update has the same effect as many smaller same-price updates
//!   whose weights sum to the same volume.

use monte_config::SignalConfig;
use monte_core::SignalId;

use super::PropagationGate;
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_bool_param, required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct VolumeClockedEmaSignal {
    id: SignalId,
    input: Dependency,
    weight: Dependency,
    half_life: Dependency,
    bias_corrected: bool,
    /// Zero-started EMAs of `input` and of a constant 1, used only when
    /// `bias_corrected`.
    input_sum: f64,
    weight_sum: f64,
    dependencies: Vec<SignalId>,
    propagation: PropagationGate,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for VolumeClockedEmaSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
        self.weight.resolve(ctx);
        self.half_life.resolve(ctx);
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

impl VolumeClockedEmaSignal {
    fn update_once_per_propagation(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.propagation.enter(ctx) {
            return SignalUpdate::none();
        }
        self.update_if_volume_clocked(ctx)
    }

    fn update_if_volume_clocked(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let Some(weight) = ctx.valid_finite_number(&self.weight) else {
            return SignalUpdate::none();
        };
        if weight < 0.0 {
            return self.set_number_and_validity(None);
        }
        if weight == 0.0 {
            return SignalUpdate::none();
        }

        let Some(input) = ctx.valid_finite_number(&self.input) else {
            return self.set_number_and_validity(None);
        };
        let Some(half_life) = ctx
            .valid_finite_number(&self.half_life)
            .filter(|value| *value > 0.0)
        else {
            return self.set_number_and_validity(None);
        };

        let alpha = volume_alpha(weight, half_life);
        let next = if self.bias_corrected {
            if !self.is_valid {
                self.input_sum = 0.0;
                self.weight_sum = 0.0;
            }
            self.input_sum = alpha * input + (1.0 - alpha) * self.input_sum;
            self.weight_sum = alpha + (1.0 - alpha) * self.weight_sum;
            self.input_sum / self.weight_sum
        } else if self.is_valid {
            let Some(previous) = self.value.as_f64() else {
                return self.set_number_and_validity(None);
            };
            alpha * input + (1.0 - alpha) * previous
        } else {
            input
        };

        if !next.is_finite() {
            return self.set_number_and_validity(None);
        }
        self.set_number_and_validity(Some(next))
    }
}

impl MutableSignalState for VolumeClockedEmaSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_volume_clocked_ema_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let input = required_signal_id_param(config, "input")?;
    let weight = required_signal_id_param(config, "weight")?;
    let half_life = required_signal_id_param(config, "half_life")?;
    let bias_corrected = optional_bool_param(config, "bias_corrected", false)?;
    let dependencies = vec![input.clone(), weight.clone(), half_life.clone()];

    Ok(Box::new(VolumeClockedEmaSignal {
        id: required_id(config)?,
        input: Dependency::new(input),
        weight: Dependency::new(weight),
        half_life: Dependency::new(half_life),
        bias_corrected,
        input_sum: 0.0,
        weight_sum: 0.0,
        dependencies,
        propagation: PropagationGate::default(),
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn volume_alpha(weight: f64, half_life: f64) -> f64 {
    -libm::expm1(-std::f64::consts::LN_2 * weight / half_life)
}

#[cfg(test)]
mod tests {
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_signal_number_close, signal_config},
    };
    use monte_core::{Side, SignalId};
    use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn large_update_matches_many_small_updates_with_same_total_volume() {
        let mut single = volume_clocked_runtime(10.0);
        let mut split = volume_clocked_runtime(10.0);

        apply_trade(&mut single, 1, 10.0, 1.0);
        single.on_after_packet();
        apply_trade(&mut split, 1, 10.0, 1.0);
        split.on_after_packet();

        apply_trade(&mut single, 2, 20.0, 100.0);
        for timestamp_ns in 2..102 {
            apply_trade(&mut split, timestamp_ns, 20.0, 1.0);
            split.on_after_packet();
        }

        let expected = 20.0 - 10.0 * libm::pow(2.0, -10.0);
        assert_signal_number_close(&single, "VolumeClockedEMA:trade_price", expected);
        assert_signal_number_close(&split, "VolumeClockedEMA:trade_price", expected);
    }

    #[test]
    fn accepts_decimal_volume_units() {
        let mut runtime = volume_clocked_runtime(2.0);

        apply_trade(&mut runtime, 1, 10.0, 1.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 2, 20.0, 0.5);

        let alpha = 1.0 - libm::pow(2.0, -0.25);
        assert_signal_number_close(
            &runtime,
            "VolumeClockedEMA:trade_price",
            alpha * 20.0 + (1.0 - alpha) * 10.0,
        );
    }

    #[test]
    fn bias_corrected_weights_the_first_input_by_its_own_volume() {
        let mut seeded = volume_clocked_runtime(10.0);
        let mut corrected = bias_corrected_runtime(10.0);

        for runtime in [&mut seeded, &mut corrected] {
            apply_trade(runtime, 1, 1.0, 1.0);
            runtime.on_after_packet();
        }
        // Both emit the first input.
        assert_signal_number_close(&seeded, "VolumeClockedEMA:trade_price", 1.0);
        assert_signal_number_close(&corrected, "VolumeClockedEMA:trade_price", 1.0);

        for runtime in [&mut seeded, &mut corrected] {
            apply_trade(runtime, 2, -1.0, 10.0);
            runtime.on_after_packet();
        }
        let first = 1.0 - libm::pow(2.0, -0.1);
        let second = 1.0 - libm::pow(2.0, -1.0);
        // The seeded form gives the first input all the weight the second did
        // not take; the corrected form gives it only its own alpha.
        assert_signal_number_close(
            &seeded,
            "VolumeClockedEMA:trade_price",
            -second + (1.0 - second),
        );
        assert_signal_number_close(
            &corrected,
            "VolumeClockedEMA:trade_price",
            (-second + (1.0 - second) * first) / (second + (1.0 - second) * first),
        );
    }

    #[test]
    fn bias_corrected_large_update_matches_many_small_updates() {
        let mut single = bias_corrected_runtime(10.0);
        let mut split = bias_corrected_runtime(10.0);

        apply_trade(&mut single, 1, 10.0, 1.0);
        single.on_after_packet();
        apply_trade(&mut split, 1, 10.0, 1.0);
        split.on_after_packet();

        apply_trade(&mut single, 2, 20.0, 30.0);
        for timestamp_ns in 2..32 {
            apply_trade(&mut split, timestamp_ns, 20.0, 1.0);
            split.on_after_packet();
        }

        let first = 1.0 - libm::pow(2.0, -0.1);
        let decay = libm::pow(2.0, -3.0);
        let expected =
            (20.0 * (1.0 - decay) + 10.0 * first * decay) / ((1.0 - decay) + first * decay);
        assert_signal_number_close(&single, "VolumeClockedEMA:trade_price", expected);
        assert_signal_number_close(&split, "VolumeClockedEMA:trade_price", expected);
    }

    #[test]
    fn negative_weight_invalidates_signal() {
        let runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Constant:input",
                    "Constant",
                    vec![("value", Value::from(10.0))],
                ),
                signal_config(
                    "Constant:weight",
                    "Constant",
                    vec![("value", Value::from(-1.0))],
                ),
                signal_config(
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(10.0))],
                ),
                signal_config(
                    "VolumeClockedEMA:a",
                    "VolumeClockedEMA",
                    vec![
                        ("input", Value::String("Constant:input".to_owned())),
                        ("weight", Value::String("Constant:weight".to_owned())),
                        ("half_life", Value::String("Constant:half_life".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(!runtime.is_valid(&SignalId::from("VolumeClockedEMA:a")));
    }

    #[test]
    fn value_and_validity_change_together_applies_trade_weight_once() {
        // `Cond` becomes valid on the same trade packet where `weight` fires,
        // so both `on_signal_update` and `on_signal_valid_update` run; the
        // trade's volume must be applied only once.
        let mut runtime = SignalGraph::from_configs(
            &[
                crate::test_support::trade_attr_input("price"),
                crate::test_support::trade_attr_input("quantity"),
                signal_config("Invalid:off", "Invalid", vec![]),
                signal_config(
                    "Cond:trade_price",
                    "Cond",
                    vec![
                        (
                            "condition",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                        (
                            "signal_if_true",
                            Value::String("TradeAttrImpulse:price".to_owned()),
                        ),
                        ("signal_if_false", Value::String("Invalid:off".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(10.0))],
                ),
                signal_config(
                    "VolumeClockedEMA:trade_price",
                    "VolumeClockedEMA",
                    vec![
                        ("input", Value::String("Cond:trade_price".to_owned())),
                        (
                            "weight",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                        ("half_life", Value::String("Constant:half_life".to_owned())),
                        ("bias_corrected", Value::Bool(true)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        // First trade: 100.0 with weight 10.0 (one half-life -> weight_sum = 0.5).
        apply_trade(&mut runtime, 1, 100.0, 10.0);
        runtime.on_after_packet();
        // Second trade: 200.0 with weight 10.0.
        // Applied once: (0.5 * 50 + 0.5 * 200) / 0.75 = 166.6667.
        // Double-applied: 180.0.
        apply_trade(&mut runtime, 2, 200.0, 10.0);
        runtime.on_after_packet();

        assert_signal_number_close(&runtime, "VolumeClockedEMA:trade_price", 125.0 / 0.75);
    }

    fn volume_clocked_runtime(half_life: f64) -> SignalGraph {
        volume_clocked_runtime_with(half_life, false)
    }

    fn bias_corrected_runtime(half_life: f64) -> SignalGraph {
        volume_clocked_runtime_with(half_life, true)
    }

    fn volume_clocked_runtime_with(half_life: f64, bias_corrected: bool) -> SignalGraph {
        let mut ema_params = vec![
            ("input", Value::String("TradeAttrImpulse:price".to_owned())),
            (
                "weight",
                Value::String("TradeAttrImpulse:quantity".to_owned()),
            ),
            ("half_life", Value::String("Constant:half_life".to_owned())),
        ];
        if bias_corrected {
            ema_params.push(("bias_corrected", Value::Bool(true)));
        }
        SignalGraph::from_configs(
            &[
                crate::test_support::trade_attr_input("price"),
                crate::test_support::trade_attr_input("quantity"),
                signal_config(
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(half_life))],
                ),
                signal_config(
                    "VolumeClockedEMA:trade_price",
                    "VolumeClockedEMA",
                    ema_params,
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn apply_trade(runtime: &mut SignalGraph, timestamp_ns: u64, price: f64, size: f64) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(timestamp_ns, Side::Buy, price, size),
        ));
    }

    #[test]
    fn repeated_same_size_cond_weight_is_still_applied() {
        // Repro from PR #549 review: a `Cond` weight goes invalid after each
        // packet and becomes valid again with the same size, reporting only
        // `validity_changed` (`on_signal_valid_update`). Every trade must
        // still be applied.
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:in_price",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.B".to_owned())),
                        ("attr", Value::String("price".to_owned())),
                    ],
                ),
                signal_config(
                    "Hold:in_price",
                    "Hold",
                    vec![
                        (
                            "input_signal",
                            Value::String("TradeAttrImpulse:in_price".to_owned()),
                        ),
                        (
                            "update_signal",
                            Value::String("TradeAttrImpulse:in_price".to_owned()),
                        ),
                    ],
                ),
                signal_config(
                    "TradeAttrImpulse:signed_qty",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                crate::test_support::trade_attr_input("quantity"),
                signal_config(
                    "Expression:is_buy",
                    "Expression",
                    vec![
                        ("expression", Value::String("s0 > 0".to_owned())),
                        (
                            "signals",
                            Value::Array(vec![Value::String(
                                "TradeAttrImpulse:signed_qty".to_owned(),
                            )]),
                        ),
                    ],
                ),
                signal_config("Invalid:off", "Invalid", vec![]),
                signal_config(
                    "Cond:buy_weight",
                    "Cond",
                    vec![
                        (
                            "condition",
                            Value::String("Expression:is_buy".to_owned()),
                        ),
                        (
                            "signal_if_true",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                        ("signal_if_false", Value::String("Invalid:off".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(5.0))],
                ),
                signal_config(
                    "VolumeClockedEMA:ema",
                    "VolumeClockedEMA",
                    vec![
                        ("input", Value::String("Hold:in_price".to_owned())),
                        ("weight", Value::String("Cond:buy_weight".to_owned())),
                        ("half_life", Value::String("Constant:half_life".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let apply_on = |rt: &mut SignalGraph, inst: &str, ts: u64, price: f64, size: f64| {
            let mut feed = Feed::new(inst);
            rt.apply_feed_subscriptions(&mut feed);
            rt.on_trade_update(&FeedTradeUpdate::new(
                &feed,
                TradeUpdate::new(ts, Side::Buy, price, size),
            ));
        };

        // Input 100, buy 5 -> EMA initializes to 100.
        apply_on(&mut runtime, "EX.B", 1, 100.0, 1.0);
        runtime.on_after_packet();
        apply_on(&mut runtime, "EX.A", 2, 100.0, 5.0);
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "VolumeClockedEMA:ema", 100.0);

        // Input moves to 200, second buy 5 (same size -> Cond only changes
        // validity!) -> half_life = 5 -> alpha = 0.5 -> EMA = 150.0.
        apply_on(&mut runtime, "EX.B", 3, 200.0, 1.0);
        runtime.on_after_packet();
        apply_on(&mut runtime, "EX.A", 4, 200.0, 5.0);
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "VolumeClockedEMA:ema", 150.0);
    }

    #[test]
    fn negative_weight_becoming_valid_invalidates_ema() {
        let mut runtime = SignalGraph::from_configs(
            &[
                crate::test_support::trade_attr_input("price"),
                signal_config(
                    "TradeAttrImpulse:signed_qty",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(5.0))],
                ),
                signal_config(
                    "VolumeClockedEMA:ema",
                    "VolumeClockedEMA",
                    vec![
                        ("input", Value::String("TradeAttrImpulse:price".to_owned())),
                        (
                            "weight",
                            Value::String("TradeAttrImpulse:signed_qty".to_owned()),
                        ),
                        ("half_life", Value::String("Constant:half_life".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        // Buy trade: signed_qty = +5 -> initializes EMA to 100.
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, Side::Buy, 100.0, 5.0),
        ));
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "VolumeClockedEMA:ema", 100.0);

        // Sell trade: signed_qty = -5 -> negative weight invalidates EMA.
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(2, Side::Sell, 100.0, 5.0),
        ));
        assert!(!runtime.is_valid(&SignalId::from("VolumeClockedEMA:ema")));
    }

    #[test]
    fn after_packet_impulse_reset_does_not_double_sample_with_persistent_weight() {
        let mut runtime = SignalGraph::from_configs(
            &[
                crate::test_support::trade_attr_input("price"),
                signal_config(
                    "Constant:weight",
                    "Constant",
                    vec![("value", Value::from(5.0))],
                ),
                signal_config(
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(5.0))],
                ),
                signal_config(
                    "VolumeClockedEMA:ema",
                    "VolumeClockedEMA",
                    vec![
                        ("input", Value::String("TradeAttrImpulse:price".to_owned())),
                        ("weight", Value::String("Constant:weight".to_owned())),
                        ("half_life", Value::String("Constant:half_life".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_trade(&mut runtime, 1, 100.0, 1.0);
        // Initialized to 0.0 on graph init, then sampled 100.0 with alpha = 0.5 -> 50.0.
        assert_signal_number_close(&runtime, "VolumeClockedEMA:ema", 50.0);

        // Impulse resets to 0.0 after packet; VolumeClockedEMA must NOT sample 0.0.
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "VolumeClockedEMA:ema", 50.0);
    }
}
