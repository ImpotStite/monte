//! `BollingerBand` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is sampled.
//! - `clock`: signal id controlling when sampling occurs.
//! - `length`: signal id whose numeric value controls smoothing length.
//! - `num_std`: signal id whose non-negative numeric value sets the band
//!   half-width in standard deviations.
//! - `min_std`: optional signal id whose non-negative numeric value sets a
//!   lower floor on the standard deviation (`effective_std = max(sqrt(variance), min_std)`).
//!   Prevents `percent_b` from hitting its zero-variance ceiling on a 1-tick
//!   move after a flat period.
//! - `output`: one of `middle`, `upper`, `lower`, or `percent_b`.
//!
//! Behavior:
//! - Samples `input` exactly when `EMA` with the same `input`, `clock`, and
//!   `length` would, using the same `alpha = 2.0 / (max(length, 2.0) + 1.0)`,
//!   so `middle` equals that `EMA`.
//! - Tracks the exponentially weighted variance with the incremental update
//!   `diff = input - previous_mean`,
//!   `variance = (1 - alpha) * (variance + alpha * diff^2)`, which avoids the
//!   cancellation of `EMA(input^2) - EMA(input)^2`. The mean uses `EMA`'s own
//!   arithmetic, so `middle` matches it bit for bit. The first sample sets the
//!   mean to the input and the variance to zero.
//! - `upper` and `lower` are `middle ± num_std * max(sqrt(variance), min_std)`.
//!   `percent_b` is `(input - lower) / (upper - lower)` for the last sampled
//!   input, invalid while the band has zero or non-finite width.
//! - A clocked update while `input` or `length` is invalid or non-finite
//!   invalidates the output and drops the state, so the next valid sample
//!   starts over, as `EMA` does.
//! - `num_std` and `min_std` are read whenever the output is recomputed;
//!   `middle` ignores both. An invalid, non-finite, or negative `num_std` or
//!   `min_std` invalidates the other outputs without touching the state.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use monte_config::SignalConfig;
use monte_core::SignalId;
use serde_json::Value;

use super::{PropagationGate, clock_active, ema::EmaState, ema_alpha};
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_signal_id_param, required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BollingerBandOutput {
    Middle,
    Upper,
    Lower,
    PercentB,
}

#[derive(Clone, Copy, Debug)]
struct BandState {
    ema: EmaState,
    variance: f64,
    // Keep the actual input minus mean even when the EMA resets its anchor.
    residual: f64,
}

impl BandState {
    fn new(input: f64) -> Self {
        Self {
            ema: EmaState::new(input),
            variance: 0.0,
            residual: 0.0,
        }
    }

    fn step(self, input: f64, alpha: f64) -> Self {
        let (ema, diff) = self.ema.step(input, alpha);
        Self {
            ema,
            variance: (1.0 - alpha) * (self.variance + alpha * diff * diff),
            residual: (1.0 - alpha) * diff,
        }
    }

    fn percent_b(self, half_width: f64) -> Option<f64> {
        let mean = self.ema.mean();
        let width = 2.0 * half_width;
        if !width.is_finite() || half_width <= 0.0 || mean + half_width <= mean - half_width {
            return None;
        }
        Some(0.5 + self.residual / width)
    }
}

#[derive(Clone, Debug)]
struct Band {
    input: Dependency,
    clock: Dependency,
    length: Dependency,
    num_std: Dependency,
    min_std: Option<Dependency>,
    needs_width: bool,
    propagation: PropagationGate,
    state: Option<BandState>,
    std_dev: f64,
    half_width: Option<f64>,
}

struct BollingerBandSignal {
    id: SignalId,
    output: BollingerBandOutput,
    dependencies: Vec<SignalId>,
    band: Rc<RefCell<Band>>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for BollingerBandSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        let mut band = self.band.borrow_mut();
        band.input.resolve(ctx);
        band.clock.resolve(ctx);
        band.length.resolve(ctx);
        band.num_std.resolve(ctx);
        if let Some(min_std) = &mut band.min_std {
            min_std.resolve(ctx);
        }
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_once_per_propagation(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_once_per_propagation(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        // Never take a new sample during after-packet impulse cleanup; only
        // refresh the published output in case `num_std` or `min_std` changed.
        self.band.borrow_mut().refresh_width(ctx);
        self.publish()
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl BollingerBandSignal {
    fn update_once_per_propagation(&mut self, ctx: &SignalContext) -> SignalUpdate {
        {
            let mut band = self.band.borrow_mut();
            if band.propagation.enter(ctx) {
                if clock_active(ctx, &band.clock) {
                    band.sample(ctx);
                }
                band.refresh_width(ctx);
            }
        }
        self.publish()
    }

    fn publish(&mut self) -> SignalUpdate {
        let next = self.band.borrow().output_value(self.output);
        self.set_number_and_validity(next)
    }
}

impl Band {
    fn sample(&mut self, ctx: &SignalContext) {
        let (Some(input), Some(length)) = (
            ctx.valid_finite_number(&self.input),
            ctx.valid_finite_number(&self.length),
        ) else {
            self.state = None;
            return;
        };

        let next_state = match self.state {
            Some(previous) => previous.step(input, ema_alpha(length)),
            None => BandState::new(input),
        };
        if !next_state.ema.mean().is_finite() || !next_state.variance.is_finite() {
            self.state = None;
            return;
        }
        // Width can be refreshed between samples, including impulse cleanup.
        if self.needs_width {
            self.std_dev = next_state.variance.max(0.0).sqrt();
        }
        self.state = Some(next_state);
    }

    fn refresh_width(&mut self, ctx: &SignalContext) {
        if !self.needs_width {
            return;
        }
        self.half_width = self.state.and_then(|_| {
            let num_std = ctx
                .valid_finite_number(&self.num_std)
                .filter(|value| *value >= 0.0)?;
            let min_std = match &self.min_std {
                Some(dep) => ctx.valid_finite_number(dep).filter(|value| *value >= 0.0)?,
                None => 0.0,
            };
            Some(num_std * self.std_dev.max(min_std))
        });
    }

    fn output_value(&self, output: BollingerBandOutput) -> Option<f64> {
        let state = self.state?;
        let value = match output {
            BollingerBandOutput::Middle => state.ema.mean(),
            BollingerBandOutput::Upper => state.ema.mean() + self.half_width?,
            BollingerBandOutput::Lower => state.ema.mean() - self.half_width?,
            BollingerBandOutput::PercentB => state.percent_b(self.half_width?)?,
        };
        Some(value).filter(|value| value.is_finite())
    }
}

impl MutableSignalState for BollingerBandSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

type BandKey = ([SignalId; 4], Option<SignalId>);

#[derive(Default)]
pub(crate) struct BollingerBandFactory {
    // num_std or min_std can itself trigger a sample while the clock is active.
    bands: BTreeMap<BandKey, Rc<RefCell<Band>>>,
}

impl crate::SignalFactory for BollingerBandFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        let output = match required_string_param(config, "output")?.as_str() {
            "middle" => BollingerBandOutput::Middle,
            "upper" => BollingerBandOutput::Upper,
            "lower" => BollingerBandOutput::Lower,
            "percent_b" => BollingerBandOutput::PercentB,
            other => {
                return Err(BuildError::InvalidField {
                    signal: config.id.clone(),
                    field: "output".to_owned(),
                    message: format!("must be middle, upper, lower, or percent_b, got {other}"),
                });
            }
        };
        let input = required_signal_id_param(config, "input")?;
        let clock = required_signal_id_param(config, "clock")?;
        let length = required_signal_id_param(config, "length")?;
        let num_std = required_signal_id_param(config, "num_std")?;
        let min_std = optional_signal_id_param(config, "min_std")?;
        let key = (
            [
                input.clone(),
                clock.clone(),
                length.clone(),
                num_std.clone(),
            ],
            min_std.clone(),
        );
        let mut dependencies = vec![
            input.clone(),
            clock.clone(),
            length.clone(),
            num_std.clone(),
        ];
        if let Some(min_std_id) = &min_std {
            dependencies.push(min_std_id.clone());
        }
        let band = self.bands.entry(key).or_insert_with(|| {
            Rc::new(RefCell::new(Band {
                input: Dependency::new(input),
                clock: Dependency::new(clock),
                length: Dependency::new(length),
                num_std: Dependency::new(num_std),
                min_std: min_std.map(Dependency::new),
                needs_width: false,
                propagation: PropagationGate::default(),
                state: None,
                std_dev: 0.0,
                half_width: None,
            }))
        });
        band.borrow_mut().needs_width |= output != BollingerBandOutput::Middle;
        Ok(Box::new(BollingerBandSignal {
            id: required_id(config)?,
            output,
            dependencies,
            band: Rc::clone(band),
            value: SignalValue::default(),
            is_valid: false,
        }))
    }
}

fn optional_signal_id_param(
    config: &SignalConfig,
    field: &str,
) -> Result<Option<SignalId>, BuildError> {
    match config.params.get(field) {
        Some(Value::String(value)) => Ok(Some(SignalId::from(value.as_str()))),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a signal id string or null".to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::{BandState, ema_alpha};
    use crate::{
        BuildError, SignalGraph, SignalRegistry,
        test_support::{apply_book, assert_signal_number_close, signal_config},
    };
    use monte_core::Side;
    use monte_core::SignalId;
    use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    const OUTPUTS: [&str; 4] = ["middle", "upper", "lower", "percent_b"];

    fn band_id(output: &str) -> String {
        format!("BollingerBand:{output}")
    }

    fn band_config(output: &str, input: &str, clock: &str) -> monte_config::SignalConfig {
        signal_config(
            &band_id(output),
            "BollingerBand",
            vec![
                ("input", Value::String(input.to_owned())),
                ("clock", Value::String(clock.to_owned())),
                ("length", Value::String("Constant:length".to_owned())),
                ("num_std", Value::String("Constant:num_std".to_owned())),
                ("output", Value::String(output.to_owned())),
            ],
        )
    }

    #[test]
    fn factory_shares_only_matching_dependencies() {
        use crate::SignalFactory;
        use std::rc::Rc;

        let mut factory = super::BollingerBandFactory::default();
        let outputs = OUTPUTS.map(|output| {
            factory
                .build(&band_config(output, "input", "clock"))
                .unwrap()
        });
        assert_eq!(factory.bands.len(), 1);
        let band = factory.bands.values().next().unwrap();
        assert_eq!(Rc::strong_count(band), outputs.len() + 1);

        for field in ["input", "clock", "length", "num_std"] {
            let mut config = band_config("middle", "input", "clock");
            config
                .params
                .insert(field.into(), Value::String("other".into()));
            factory.build(&config).unwrap();
        }
        assert_eq!(factory.bands.len(), 5);
    }

    /// Bands over the midpoint of `EX.A`, clocked by `Constant:clock`, next to
    /// an `EMA` with the same input, clock, and length.
    fn midpoint_runtime(clock: f64, length: f64, num_std: f64) -> SignalGraph {
        let mut configs = vec![
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", Value::String("EX.A".to_owned()))],
            ),
            signal_config(
                "Constant:clock",
                "Constant",
                vec![("value", Value::from(clock))],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(length))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(num_std))],
            ),
            signal_config(
                "EMA:a",
                "EMA",
                vec![
                    ("input", Value::String("Midpoint:a".to_owned())),
                    ("clock", Value::String("Constant:clock".to_owned())),
                    ("length", Value::String("Constant:length".to_owned())),
                ],
            ),
        ];
        configs.extend(
            OUTPUTS
                .iter()
                .map(|output| band_config(output, "Midpoint:a", "Constant:clock")),
        );
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }

    fn assert_bands(runtime: &SignalGraph, middle: f64, half_width: f64, percent_b: Option<f64>) {
        assert_signal_number_close(runtime, &band_id("middle"), middle);
        assert_signal_number_close(runtime, &band_id("upper"), middle + half_width);
        assert_signal_number_close(runtime, &band_id("lower"), middle - half_width);
        match percent_b {
            Some(expected) => assert_signal_number_close(runtime, &band_id("percent_b"), expected),
            None => assert!(!runtime.is_valid(&SignalId::from(band_id("percent_b")))),
        }
    }

    #[test]
    fn bands_follow_exponentially_weighted_mean_and_variance() {
        // length 3 -> alpha 0.5.
        let mut runtime = midpoint_runtime(1.0, 3.0, 2.0);

        // First sample: mean 11, variance 0, so percent_b is undefined.
        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_bands(&runtime, 11.0, 0.0, None);

        // diff 4 -> mean 13, variance 0.5 * (0 + 0.5 * 16) = 4, std 2.
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);
        assert_bands(&runtime, 13.0, 4.0, Some((15.0 - 9.0) / 8.0));

        // diff -6 -> mean 10, variance 0.5 * (4 + 0.5 * 36) = 11.
        apply_book(&mut runtime, "EX.A", 6.0, 8.0);
        let half_width = 2.0 * 11.0_f64.sqrt();
        assert_bands(
            &runtime,
            10.0,
            half_width,
            Some((7.0 - (10.0 - half_width)) / (2.0 * half_width)),
        );
    }

    #[test]
    fn middle_matches_ema() {
        let mut runtime = midpoint_runtime(1.0, 5.0, 2.0);
        for (bid, ask) in [(10.0, 12.0), (11.0, 13.0), (9.0, 10.0), (15.0, 16.0)] {
            apply_book(&mut runtime, "EX.A", bid, ask);
            assert_eq!(
                runtime.signal_value(&SignalId::from(band_id("middle"))),
                runtime.signal_value(&SignalId::from("EMA:a"))
            );
        }
    }

    #[test]
    fn does_not_sample_while_clock_is_zero() {
        let mut runtime = midpoint_runtime(0.0, 3.0, 2.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);

        for output in OUTPUTS {
            assert!(!runtime.is_valid(&SignalId::from(band_id(output))));
        }
    }

    #[test]
    fn zero_num_std_collapses_the_band() {
        let mut runtime = midpoint_runtime(1.0, 3.0, 0.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);

        assert_bands(&runtime, 13.0, 0.0, None);
    }

    #[test]
    fn negative_num_std_invalidates_all_but_middle() {
        let mut runtime = midpoint_runtime(1.0, 3.0, -1.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);

        assert_signal_number_close(&runtime, &band_id("middle"), 13.0);
        for output in ["upper", "lower", "percent_b"] {
            assert!(!runtime.is_valid(&SignalId::from(band_id(output))));
        }
    }

    #[test]
    fn samples_once_per_trade_and_holds_through_impulse_cleanup() {
        let configs = vec![
            crate::test_support::trade_attr_input("price"),
            crate::test_support::trade_attr_input("quantity"),
            signal_config(
                "Expression:clock",
                "Expression",
                vec![
                    ("expression", Value::String("s0 != 0".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("TradeAttrImpulse:quantity".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(3.0))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(2.0))],
            ),
            band_config("middle", "TradeAttrImpulse:price", "Expression:clock"),
            band_config("upper", "TradeAttrImpulse:price", "Expression:clock"),
            band_config("lower", "TradeAttrImpulse:price", "Expression:clock"),
            band_config("percent_b", "TradeAttrImpulse:price", "Expression:clock"),
        ];
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

        apply_trade(&mut runtime, 1, 10.0);
        runtime.on_after_packet();
        assert_bands(&runtime, 10.0, 0.0, None);

        // Same arithmetic as the midpoint test: mean 12, variance 4, std 2.
        apply_trade(&mut runtime, 2, 14.0);
        assert_bands(&runtime, 12.0, 4.0, Some((14.0 - 8.0) / 8.0));

        // Cleanup zeroes the price impulse and the clock; the band holds.
        runtime.on_after_packet();
        assert_bands(&runtime, 12.0, 4.0, Some((14.0 - 8.0) / 8.0));
    }

    #[test]
    fn validity_only_clock_tick_samples_bollinger_band() {
        let mut configs = crate::test_support::validity_clock_inputs();
        configs.push(signal_config(
            "Constant:num_std",
            "Constant",
            vec![("value", Value::from(2.0))],
        ));
        configs.extend(
            OUTPUTS
                .iter()
                .map(|output| band_config(output, "Midpoint:a", "Cond:clock")),
        );
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

        apply_book(&mut runtime, "EX.B", 10.0, 12.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 1, 100.0);
        runtime.on_after_packet();
        assert_bands(&runtime, 11.0, 0.0, None);

        // Next trade flips Cond:clock invalid -> valid with the same value (1.0).
        apply_book(&mut runtime, "EX.B", 14.0, 16.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 2, 100.0);
        runtime.on_after_packet();
        assert_bands(&runtime, 13.0, 4.0, Some((15.0 - 9.0) / 8.0));
    }

    #[test]
    fn variance_overflow_invalidates_and_resets_state() {
        let mut runtime = midpoint_runtime(1.0, 3.0, 2.0);

        // First sample at 1e200 is finite.
        apply_book(&mut runtime, "EX.A", 1e200, 1e200);
        assert!(runtime.is_valid(&SignalId::from(band_id("middle"))));

        // Second sample at 2e200 has diff = 1e200 -> diff * diff overflows to inf.
        // All outputs including middle must invalidate and clear state.
        apply_book(&mut runtime, "EX.A", 2e200, 2e200);
        for output in OUTPUTS {
            assert!(
                !runtime.is_valid(&SignalId::from(band_id(output))),
                "{output} should be invalid after variance overflow"
            );
        }

        // Next finite sample restarts cleanly with zero variance.
        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_bands(&runtime, 11.0, 0.0, None);
    }

    #[test]
    fn after_packet_impulse_reset_does_not_double_sample_with_persistent_clock() {
        let mut configs = vec![
            crate::test_support::trade_attr_input("price"),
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
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(2.0))],
            ),
        ];
        configs.extend(
            OUTPUTS
                .iter()
                .map(|output| band_config(output, "TradeAttrImpulse:price", "Constant:clock")),
        );
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

        apply_trade(&mut runtime, 1, 100.0);
        let middle_before = runtime.signal_value(&SignalId::from(band_id("middle")));
        let upper_before = runtime.signal_value(&SignalId::from(band_id("upper")));

        runtime.on_after_packet();
        assert_eq!(
            runtime.signal_value(&SignalId::from(band_id("middle"))),
            middle_before
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from(band_id("upper"))),
            upper_before
        );
    }

    #[test]
    fn rejects_unknown_output() {
        let configs = vec![
            signal_config("Constant:x", "Constant", vec![("value", Value::from(1.0))]),
            signal_config(
                "BollingerBand:bad",
                "BollingerBand",
                vec![
                    ("input", Value::String("Constant:x".to_owned())),
                    ("clock", Value::String("Constant:x".to_owned())),
                    ("length", Value::String("Constant:x".to_owned())),
                    ("num_std", Value::String("Constant:x".to_owned())),
                    ("output", Value::String("width".to_owned())),
                ],
            ),
        ];
        let error = SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins())
            .expect_err("unknown output should fail to build");
        assert!(
            matches!(&error, BuildError::InvalidField { field, .. } if field == "output"),
            "unexpected error: {error:?}"
        );
    }

    #[test]
    fn long_flat_run_matches_closed_form_and_recovers_on_move() {
        let alpha = ema_alpha(20_000.0);
        let mut state = BandState::new(194.75);
        for _ in 0..720_000 {
            state = state.step(195.75, alpha);
        }
        // With unit step size, residual = q^n and variance = q^n * (1 - q^n).
        // Compute q^n independently, avoiding rounding 1 - alpha before powering.
        let residual = libm::exp(720_000.0 * libm::log1p(-alpha));
        let variance = residual * (1.0 - residual);
        assert!((state.residual / residual - 1.0).abs() < 1e-10);
        assert!((state.variance / variance - 1.0).abs() < 1e-10);
        assert_eq!(state.ema.mean(), 195.75);
        assert_eq!(state.percent_b(state.variance.sqrt()), None);
        let moved = state.step(196.75, alpha);
        assert!(moved.percent_b(moved.variance.sqrt()).unwrap() > 1.0);
    }

    #[test]
    fn changing_inputs_and_lengths_match_high_precision_reference() {
        // Python Decimal, precision 80, starting from the exact f64 inputs.
        // At each step use d = x - m, m += a*d, v = (1-a)*(v + a*d*d).
        for (initial, inputs, lengths, mean, variance, percent_b) in [
            (
                1e-9,
                [1e-8, 2e-9, -1e-8],
                [3.0, 20.0, 5.0],
                1.1111111111111113e-10,
                6.403527336860671e-17,
                -0.13177036944887005,
            ),
            (
                1e12,
                [1e12 + 0.125, 1e12 - 0.25, 1e12 + 0.5],
                [5.0, 20.0, 20_000.0],
                1000000000000.0139,
                0.010494361036310157,
                2.872379279668993,
            ),
            (
                0.0,
                [1e12, 0.0, -2e9],
                [20_000.0, 5.0, 3.0],
                -966668333.2500042,
                3.4397219083487494e19,
                0.4119056456880806,
            ),
        ] {
            let mut state = BandState::new(initial);
            for (input, length) in inputs.into_iter().zip(lengths) {
                state = state.step(input, ema_alpha(length));
            }
            assert!((state.ema.mean() / mean - 1.0).abs() < 1e-13);
            assert!((state.variance / variance - 1.0).abs() < 1e-13);
            assert!((state.percent_b(state.variance.sqrt()).unwrap() - percent_b).abs() < 1e-13);
        }
    }

    #[test]
    fn percent_b_requires_distinct_bounds_even_with_positive_variance() {
        let state = BandState::new(10.0).step(12.0, 0.5);
        assert_eq!(state.variance, 1.0);
        assert_eq!(state.percent_b(1e-16), None);
    }

    #[test]
    fn constant_price_keeps_percent_b_invalid_despite_ema_rounding() {
        for num_std in [1.0, 2.0] {
            let mut configs = vec![
                signal_config(
                    "Midpoint:a",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "TimeClock:clk",
                    "TimeClock",
                    vec![("interval_seconds", Value::from(1.0))],
                ),
                signal_config(
                    "Constant:length",
                    "Constant",
                    vec![("value", Value::from(5.0))],
                ),
                signal_config(
                    "Constant:num_std",
                    "Constant",
                    vec![("value", Value::from(num_std))],
                ),
            ];
            configs.extend(
                OUTPUTS
                    .iter()
                    .map(|output| band_config(output, "Midpoint:a", "TimeClock:clk")),
            );
            let mut runtime =
                SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
            apply_book(&mut runtime, "EX.A", 195.5, 196.0);
            let interval = 1_000_000_000_u64;
            for k in 1..=5_u64 {
                runtime.on_time_clock(k * interval, &[interval]);
                runtime.on_before_end_of_packet();
                runtime.on_time_clock_cleanup();
                runtime.on_after_packet();
            }
            let upper = runtime
                .signal_snapshot(&SignalId::from(band_id("upper")))
                .unwrap()
                .value
                .as_f64()
                .unwrap();
            let lower = runtime
                .signal_snapshot(&SignalId::from(band_id("lower")))
                .unwrap()
                .value
                .as_f64()
                .unwrap();
            let percent_b = runtime
                .signal_snapshot(&SignalId::from(band_id("percent_b")))
                .unwrap();
            assert_eq!(
                upper, lower,
                "num_std={num_std}: flat series has zero width"
            );
            assert!(
                !percent_b.is_valid,
                "num_std={num_std}: percent_b must stay invalid on constant price, got {:?}",
                percent_b.value
            );
        }

        // After a move, percent_b becomes invalid when both bounds round to the mean.
        let mut configs = vec![
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", Value::String("EX.A".to_owned()))],
            ),
            signal_config(
                "TimeClock:clk",
                "TimeClock",
                vec![("interval_seconds", Value::from(1.0))],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(5.0))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
        ];
        configs.extend(
            OUTPUTS
                .iter()
                .map(|output| band_config(output, "Midpoint:a", "TimeClock:clk")),
        );
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        let interval = 1_000_000_000_u64;
        apply_book(&mut runtime, "EX.A", 195.5, 196.0);
        runtime.on_time_clock(interval, &[interval]);
        runtime.on_before_end_of_packet();
        runtime.on_time_clock_cleanup();
        runtime.on_after_packet();
        apply_book(&mut runtime, "EX.A", 196.5, 197.0);
        runtime.on_time_clock(2 * interval, &[interval]);
        runtime.on_before_end_of_packet();
        runtime.on_time_clock_cleanup();
        runtime.on_after_packet();
        apply_book(&mut runtime, "EX.A", 195.5, 196.0);
        for k in 3..=400_u64 {
            runtime.on_time_clock(k * interval, &[interval]);
            runtime.on_before_end_of_packet();
            runtime.on_time_clock_cleanup();
            runtime.on_after_packet();
        }
        assert!(
            !runtime.is_valid(&SignalId::from(band_id("percent_b"))),
            "percent_b must be invalid once the bounds coincide"
        );

        // Overflowing 2.0 * half_width to +inf must invalidate percent_b rather than emitting 0.0.
        let mut overflow_runtime = midpoint_runtime(1.0, 3.0, 1e308);
        apply_book(&mut overflow_runtime, "EX.A", -1.0, 1.0);
        apply_book(&mut overflow_runtime, "EX.A", 1.0, 3.0);
        assert!(
            !overflow_runtime.is_valid(&SignalId::from(band_id("percent_b"))),
            "percent_b must be invalid when 2.0 * half_width overflows to infinity"
        );
    }

    fn floored_id(output: &str) -> String {
        format!("Floored:{output}")
    }

    fn floored_config(output: &str, input: &str, clock: &str) -> monte_config::SignalConfig {
        let mut config = band_config(output, input, clock);
        config.id = Some(SignalId::from(floored_id(output)));
        config
            .params
            .insert("min_std".into(), Value::String("min_std".to_owned()));
        config
    }

    /// Unfloored and floored bands with length 60 and `num_std` 2 over the
    /// midpoint of `EX.A`. `min_std` is the signal used as the floor.
    fn floored_runtime(
        clock: monte_config::SignalConfig,
        min_std: Vec<monte_config::SignalConfig>,
    ) -> SignalGraph {
        let clock_id = clock.id.as_ref().unwrap().to_string();
        let mut configs = vec![
            clock,
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", Value::String("EX.A".to_owned()))],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(60.0))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(2.0))],
            ),
        ];
        configs.extend(min_std);
        for output in OUTPUTS {
            configs.push(band_config(output, "Midpoint:a", &clock_id));
            configs.push(floored_config(output, "Midpoint:a", &clock_id));
        }
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }

    fn assert_floored_matches_unfloored(runtime: &SignalGraph, outputs: &[&str]) {
        for output in outputs {
            let floored = SignalId::from(floored_id(output));
            assert!(runtime.is_valid(&floored), "{output} should be valid");
            // Exact equality: an inactive floor must not change any bits.
            assert_eq!(
                runtime.signal_value(&floored),
                runtime.signal_value(&SignalId::from(band_id(output))),
                "{output}"
            );
        }
    }

    #[test]
    fn min_std_floors_quiet_bands_and_leaves_volatile_bands_unchanged() {
        let alpha = ema_alpha(60.0);
        let ceiling = 0.5 + ((1.0 - alpha) / alpha).sqrt() / 4.0;
        assert!((ceiling - 1.858).abs() < 1e-3);

        for tick in [1.0, 2.0] {
            let mut runtime = floored_runtime(
                signal_config(
                    "Constant:clock",
                    "Constant",
                    vec![("value", Value::from(1.0))],
                ),
                vec![signal_config(
                    "min_std",
                    "Constant",
                    vec![("value", Value::from(5.0))],
                )],
            );

            // Flat: zero variance, so only the floored percent_b is defined.
            for _ in 0..2 {
                apply_book(&mut runtime, "EX.A", 99.5, 100.5);
            }
            assert_bands(&runtime, 100.0, 0.0, None);
            assert_signal_number_close(&runtime, &floored_id("upper"), 110.0);
            assert_signal_number_close(&runtime, &floored_id("lower"), 90.0);
            assert_signal_number_close(&runtime, &floored_id("percent_b"), 0.5);
            assert_floored_matches_unfloored(&runtime, &["middle"]);

            // Any small move pins the unfloored percent_b to its ceiling; the
            // floored one is proportional to the move.
            apply_book(&mut runtime, "EX.A", 99.5 + tick, 100.5 + tick);
            assert_signal_number_close(&runtime, &band_id("percent_b"), ceiling);
            assert_signal_number_close(
                &runtime,
                &floored_id("percent_b"),
                0.5 + (1.0 - alpha) * tick / 20.0,
            );
            assert_floored_matches_unfloored(&runtime, &["middle"]);

            // sqrt(variance) is now about 8.7, above the floor of 5.
            apply_book(&mut runtime, "EX.A", 149.5, 150.5);
            assert_floored_matches_unfloored(&runtime, &OUTPUTS);
        }
    }

    #[test]
    fn invalid_min_std_invalidates_width_and_keeps_state() {
        // min_std = 1 / Midpoint:b, so EX.B's book can make it missing,
        // negative, or non-finite. The clock is quiet while EX.B changes.
        let mut runtime = floored_runtime(
            signal_config(
                "TimeClock:clk",
                "TimeClock",
                vec![("interval_seconds", Value::from(1.0))],
            ),
            vec![
                signal_config(
                    "Midpoint:b",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.B".to_owned()))],
                ),
                signal_config(
                    "min_std",
                    "Expression",
                    vec![
                        ("expression", Value::String("1 / s0".to_owned())),
                        (
                            "signals",
                            Value::Array(vec![Value::String("Midpoint:b".to_owned())]),
                        ),
                    ],
                ),
            ],
        );
        let assert_only_middle_valid = |runtime: &SignalGraph| {
            assert_floored_matches_unfloored(runtime, &["middle"]);
            for output in ["upper", "lower", "percent_b"] {
                assert!(
                    !runtime.is_valid(&SignalId::from(floored_id(output))),
                    "{output} should be invalid"
                );
            }
        };

        let interval = 1_000_000_000_u64;
        for (k, mid) in [(1, 100.0), (2, 104.0)] {
            apply_book(&mut runtime, "EX.A", mid - 0.5, mid + 0.5);
            runtime.on_time_clock(k * interval, &[interval]);
            runtime.on_before_end_of_packet();
            runtime.on_time_clock_cleanup();
            runtime.on_after_packet();
        }
        // No EX.B book yet, then min_std = -1, then 1 / 0.
        assert_only_middle_valid(&runtime);
        for (bid, ask) in [(-2.0, 0.0), (-1.0, 1.0)] {
            // Recover in between, so each bad value is what invalidates.
            apply_book(&mut runtime, "EX.B", 999.0, 1001.0);
            // The mean and variance survived: a tiny floor matches no floor.
            assert_floored_matches_unfloored(&runtime, &OUTPUTS);
            apply_book(&mut runtime, "EX.B", bid, ask);
            assert_only_middle_valid(&runtime);
        }
    }

    #[test]
    fn factory_keys_bands_on_min_std() {
        use crate::SignalFactory;
        use std::rc::Rc;

        let mut factory = super::BollingerBandFactory::default();
        let with_min_std = |output, min_std| {
            let mut config = band_config(output, "input", "clock");
            config.params.insert("min_std".into(), min_std);
            config
        };

        // Omitted and null both mean no floor.
        let omitted = factory
            .build(&band_config("percent_b", "input", "clock"))
            .unwrap();
        let null = factory
            .build(&with_min_std("percent_b", Value::Null))
            .unwrap();
        assert_eq!(omitted.dependencies().len(), 4);
        assert_eq!(null.dependencies(), omitted.dependencies());
        assert_eq!(factory.bands.len(), 1);

        // Outputs with the same floor share one new band.
        let floored = OUTPUTS.map(|output| {
            factory
                .build(&with_min_std(output, Value::from("floor")))
                .unwrap()
        });
        assert_eq!(factory.bands.len(), 2);
        assert!(
            factory
                .bands
                .values()
                .any(|band| Rc::strong_count(band) == floored.len() + 1)
        );
        assert_eq!(
            floored[0].dependencies().last(),
            Some(&SignalId::from("floor"))
        );

        factory
            .build(&with_min_std("percent_b", Value::from("other")))
            .unwrap();
        assert_eq!(factory.bands.len(), 3);

        for bad in [Value::from(1.0), Value::from(true)] {
            let error = factory
                .build(&with_min_std("percent_b", bad))
                .err()
                .expect("min_std must be a signal id or null");
            assert!(
                matches!(&error, BuildError::InvalidField { field, .. } if field == "min_std"),
                "unexpected error: {error:?}"
            );
        }
    }

    fn apply_trade(runtime: &mut SignalGraph, timestamp_ns: u64, price: f64) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(timestamp_ns, Side::Buy, price, 1.0),
        ));
    }
}
