//! `EWCovariance` signal.
//!
//! Online continuous-time exponentially-weighted covariance, correlation,
//! regression slope (`beta`), orthogonalized residual, and R^2 between two
//! numeric signals (`x` and `y`), sampled on a required `clock` trigger.
//!
//! Uses Finch's (2009) incremental recurrence with `alpha = 1 / w_sum` for
//! warm-up bias correction and guaranteed non-negative variances, plus `libm`
//! transcendentals for cross-platform determinism.

use super::{PropagationGate, clock_active};
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalFactory, SignalUpdate,
    SignalValue, optional_bool_param, optional_f64_param, optional_usize_param, required_id,
    required_signal_id_param,
};
use monte_config::SignalConfig;
use monte_core::{SignalId, Timestamp};
use rustc_hash::FxHashMap;
use std::cell::RefCell;
use std::rc::Rc;

const DEFAULT_HALF_LIFE_S: f64 = 300.0;
const DEFAULT_MIN_SAMPLES: usize = 10;
const DEFAULT_MIN_VAR: f64 = 1e-12;
const DEFAULT_DEMEAN: bool = true;
const DEFAULT_MIN_W_SUM: f64 = 0.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CovOutput {
    Beta,
    Corr,
    Cov,
    Residual,
    R2,
}

impl CovOutput {
    fn parse(config: &SignalConfig) -> Result<Self, BuildError> {
        let Some(raw) = config.params.get("output") else {
            return Ok(Self::Beta);
        };
        let Some(s) = raw.as_str() else {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "output".to_owned(),
                message: "must be a string".to_owned(),
            });
        };
        match s {
            "beta" => Ok(Self::Beta),
            "corr" => Ok(Self::Corr),
            "cov" => Ok(Self::Cov),
            "residual" => Ok(Self::Residual),
            "r2" => Ok(Self::R2),
            other => Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "output".to_owned(),
                message: format!("must be beta, corr, cov, residual, or r2, got {other}"),
            }),
        }
    }
}

#[derive(Hash, Eq, PartialEq)]
struct CovKey {
    x: SignalId,
    y: SignalId,
    clock: SignalId,
    half_life_bits: u64,
    demean: bool,
}

#[derive(Default)]
pub(crate) struct EwCovarianceFactory {
    groups: FxHashMap<CovKey, Rc<RefCell<CovState>>>,
}

impl SignalFactory for EwCovarianceFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        let id = required_id(config)?;
        let x_id = required_signal_id_param(config, "x")?;
        let y_id = required_signal_id_param(config, "y")?;
        let clock_id = required_signal_id_param(config, "clock")?;
        let output = CovOutput::parse(config)?;

        let half_life_s = optional_f64_param(config, "half_life_s")?.unwrap_or(DEFAULT_HALF_LIFE_S);
        if !half_life_s.is_finite() || half_life_s <= 0.0 {
            return Err(BuildError::InvalidField {
                signal: Some(id),
                field: "half_life_s".to_owned(),
                message: "must be finite and > 0".to_owned(),
            });
        }
        let min_samples = optional_usize_param(config, "min_samples", DEFAULT_MIN_SAMPLES)?;
        if min_samples < 2 {
            return Err(BuildError::InvalidField {
                signal: Some(id),
                field: "min_samples".to_owned(),
                message: "must be >= 2".to_owned(),
            });
        }
        let min_var = optional_f64_param(config, "min_var")?.unwrap_or(DEFAULT_MIN_VAR);
        if !min_var.is_finite() || min_var < 0.0 {
            return Err(BuildError::InvalidField {
                signal: Some(id),
                field: "min_var".to_owned(),
                message: "must be finite and >= 0".to_owned(),
            });
        }
        let demean = optional_bool_param(config, "demean", DEFAULT_DEMEAN)?;
        let min_w_sum = optional_f64_param(config, "min_w_sum")?.unwrap_or(DEFAULT_MIN_W_SUM);
        if !min_w_sum.is_finite() || min_w_sum < 0.0 {
            return Err(BuildError::InvalidField {
                signal: Some(id),
                field: "min_w_sum".to_owned(),
                message: "must be finite and >= 0".to_owned(),
            });
        }

        let mut dependencies = vec![x_id.clone()];
        if !dependencies.contains(&y_id) {
            dependencies.push(y_id.clone());
        }
        if !dependencies.contains(&clock_id) {
            dependencies.push(clock_id.clone());
        }

        let key = CovKey {
            x: x_id.clone(),
            y: y_id.clone(),
            clock: clock_id.clone(),
            half_life_bits: half_life_s.to_bits(),
            demean,
        };
        let state = self
            .groups
            .entry(key)
            .or_insert_with(|| Rc::new(RefCell::new(CovState::new(half_life_s, demean))))
            .clone();

        Ok(Box::new(EwCovarianceSignal {
            id,
            x: Dependency::new(x_id),
            y: Dependency::new(y_id),
            clock: Dependency::new(clock_id),
            dependencies,
            state,
            output,
            min_samples,
            min_var,
            min_w_sum,
            value: SignalValue::Number(0.0),
            is_valid: false,
        }))
    }
}

// Keep the rounding error of each mean update. At large price levels even a
// persistent deviation can otherwise be too small to move the rounded mean.
#[derive(Default)]
struct CenteredMean {
    value: f64,
    correction: f64,
}

impl CenteredMean {
    fn deviation(&self, sample: f64) -> f64 {
        (sample - self.value) - self.correction
    }

    fn update(&mut self, sample: f64, alpha: f64, prior: f64) -> f64 {
        let delta = self.deviation(sample);
        // Start from the higher-weight value to avoid cancellation after a gap.
        let (base, increment) = if prior < alpha {
            (sample, -prior * delta)
        } else {
            (self.value, self.correction + alpha * delta)
        };
        // TwoSum retains the low part even when the increment exceeds the base.
        self.value = base + increment;
        let rounded_increment = self.value - base;
        self.correction =
            (base - (self.value - rounded_increment)) + (increment - rounded_increment);
        delta
    }
}

struct CovState {
    decay_rate: f64,
    demean: bool,
    gate: PropagationGate,
    samples: usize,
    last_ts: Timestamp,
    w_sum: f64,
    mean_x: CenteredMean,
    mean_y: CenteredMean,
    var_x: f64,
    var_y: f64,
    cov_xy: f64,
    last_x: f64,
    last_y: f64,
    last_inputs_valid: bool,
}

impl CovState {
    fn new(half_life_s: f64, demean: bool) -> Self {
        Self {
            decay_rate: -std::f64::consts::LN_2 / (half_life_s * 1e9),
            demean,
            gate: PropagationGate::default(),
            samples: 0,
            last_ts: 0,
            w_sum: 0.0,
            mean_x: CenteredMean::default(),
            mean_y: CenteredMean::default(),
            var_x: 0.0,
            var_y: 0.0,
            cov_xy: 0.0,
            last_x: 0.0,
            last_y: 0.0,
            last_inputs_valid: false,
        }
    }

    fn reset(&mut self) {
        self.samples = 0;
        self.last_ts = 0;
        self.w_sum = 0.0;
        self.mean_x = CenteredMean::default();
        self.mean_y = CenteredMean::default();
        self.var_x = 0.0;
        self.var_y = 0.0;
        self.cov_xy = 0.0;
        self.last_x = 0.0;
        self.last_y = 0.0;
        self.last_inputs_valid = false;
    }

    fn advance(&mut self, now: Timestamp, x: Option<f64>, y: Option<f64>) {
        if self.samples > 0 && now <= self.last_ts {
            return;
        }
        let (Some(xv), Some(yv)) = (x, y) else {
            self.last_inputs_valid = false;
            return;
        };
        self.last_inputs_valid = true;
        self.last_x = xv;
        self.last_y = yv;

        if self.samples == 0 {
            self.last_ts = now;
            self.w_sum = 1.0;
            if self.demean {
                self.mean_x.value = xv;
                self.mean_y.value = yv;
                self.var_x = 0.0;
                self.var_y = 0.0;
                self.cov_xy = 0.0;
            } else {
                self.mean_x = CenteredMean::default();
                self.mean_y = CenteredMean::default();
                self.var_x = xv * xv;
                self.var_y = yv * yv;
                self.cov_xy = xv * yv;
                if !self.var_x.is_finite() || !self.var_y.is_finite() || !self.cov_xy.is_finite() {
                    self.reset();
                    return;
                }
            }
            self.samples = 1;
            return;
        }

        let dt_ns = now - self.last_ts;
        self.last_ts = now;
        let d = libm::exp(self.decay_rate * dt_ns as f64);
        let decayed_weight = d * self.w_sum;
        self.w_sum = decayed_weight + 1.0;
        let alpha = 1.0 / self.w_sum;
        // Normalize a small prior directly so it survives even when alpha rounds to 1.
        let prior = if decayed_weight < 1.0 {
            decayed_weight * alpha
        } else {
            1.0 - alpha
        };

        if self.demean {
            let dx = self.mean_x.update(xv, alpha, prior);
            let dy = self.mean_y.update(yv, alpha, prior);
            self.var_x = (prior * (self.var_x + alpha * dx * dx)).max(0.0);
            self.var_y = (prior * (self.var_y + alpha * dy * dy)).max(0.0);
            self.cov_xy = prior * (self.cov_xy + alpha * dx * dy);
        } else {
            self.var_x = (prior * self.var_x + alpha * xv * xv).max(0.0);
            self.var_y = (prior * self.var_y + alpha * yv * yv).max(0.0);
            self.cov_xy = prior * self.cov_xy + alpha * xv * yv;
        }
        if !self.w_sum.is_finite()
            || !self.mean_x.value.is_finite()
            || !self.mean_x.correction.is_finite()
            || !self.mean_y.value.is_finite()
            || !self.mean_y.correction.is_finite()
            || !self.var_x.is_finite()
            || !self.var_y.is_finite()
            || !self.cov_xy.is_finite()
        {
            self.reset();
            return;
        }
        self.samples = self.samples.saturating_add(1);
    }

    fn compute(
        &self,
        output: CovOutput,
        min_samples: usize,
        min_var: f64,
        min_w_sum: f64,
    ) -> Option<f64> {
        if self.samples < min_samples || self.w_sum < min_w_sum {
            return None;
        }
        let beta = || {
            let denom = self.var_x + min_var;
            if denom > 0.0 {
                self.cov_xy / denom
            } else {
                0.0
            }
        };
        let value = match output {
            CovOutput::Cov => self.cov_xy,
            CovOutput::Beta => beta(),
            CovOutput::Corr | CovOutput::R2 => {
                if self.var_x <= min_var || self.var_y <= min_var {
                    return Some(0.0);
                }
                // Divide separately to avoid overflowing the variance product.
                let corr = (self.cov_xy / libm::sqrt(self.var_x) / libm::sqrt(self.var_y))
                    .clamp(-1.0, 1.0);
                if output == CovOutput::R2 {
                    corr * corr
                } else {
                    corr
                }
            }
            CovOutput::Residual => {
                if !self.last_inputs_valid {
                    return None;
                }
                self.mean_y.deviation(self.last_y) - beta() * self.mean_x.deviation(self.last_x)
            }
        };
        value.is_finite().then_some(value)
    }
}

struct EwCovarianceSignal {
    id: SignalId,
    x: Dependency,
    y: Dependency,
    clock: Dependency,
    dependencies: Vec<SignalId>,
    state: Rc<RefCell<CovState>>,
    output: CovOutput,
    min_samples: usize,
    min_var: f64,
    min_w_sum: f64,
    value: SignalValue,
    is_valid: bool,
}

impl EwCovarianceSignal {
    fn update_from_context(&mut self, ctx: &SignalContext) -> SignalUpdate {
        // An inactive clock skips input reads and shared state, including on clock cleanup.
        if !clock_active(ctx, &self.clock) {
            return SignalUpdate::none();
        }
        let next = {
            let mut st = self.state.borrow_mut();
            if st.gate.enter(ctx) {
                let xv = ctx.valid_finite_number(&self.x);
                let yv = ctx.valid_finite_number(&self.y);
                st.advance(ctx.now_ns(), xv, yv);
            }
            st.compute(self.output, self.min_samples, self.min_var, self.min_w_sum)
        };
        self.set_number_and_validity(next)
    }
}

impl MutableSignalState for EwCovarianceSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

impl Signal for EwCovarianceSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn gating_clock(&self) -> Option<&SignalId> {
        Some(self.clock.id())
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.x.resolve(ctx);
        self.y.resolve(ctx);
        self.clock.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_from_context(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_from_context(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

#[cfg(test)]
mod tests {
    use crate::SignalRegistry;
    use crate::test_support::{
        apply_book, apply_book_from_levels, assert_notification, signal_config,
    };
    use crate::{BuildError, SignalGraph, SignalValue};
    use monte_core::SignalId;
    use serde_json::json;

    const SEC: u64 = 1_000_000_000;

    fn num(graph: &SignalGraph, id: &str) -> f64 {
        match graph.signal_value(&SignalId::from(id)) {
            Some(SignalValue::Number(v)) => v,
            other => panic!("expected number for {id}, got {other:?}"),
        }
    }

    #[test]
    fn rejects_invalid_params() {
        for (expected, value) in [
            ("output", json!("bogus")),
            ("half_life_s", json!(0.0)),
            ("half_life_s", json!(-1.0)),
            ("min_samples", json!(1)),
            ("min_var", json!(-1e-9)),
            ("demean", json!("false")),
            ("min_w_sum", json!(-0.5)),
        ] {
            let config = serde_json::from_value(json!({
                "id": "c", "type": "EWCovariance", "x": "x", "y": "y", "clock": "k",
                (expected): value
            }))
            .unwrap();
            let error =
                SignalGraph::from_configs(&[config], &SignalRegistry::with_builtins()).err();
            assert!(
                matches!(&error, Some(BuildError::InvalidField { field, .. }) if field == expected),
                "expected InvalidField for {expected}, got {error:?}"
            );
        }
    }

    #[test]
    fn samples_once_when_clock_recovers_without_a_value_change() {
        let instrument = "BINANCE.BTCUSDTP";
        let configs = [
            json!({"id": "clk", "type": "Midpoint", "instrument": instrument}),
            json!({"id": "x", "type": "Constant", "value": 1.0}),
            json!({"id": "y", "type": "Constant", "value": 2.0}),
            json!({"id": "two", "type": "EWCovariance", "x": "x", "y": "y", "clock": "clk", "min_samples": 2}),
            json!({"id": "three", "type": "EWCovariance", "x": "x", "y": "y", "clock": "clk", "min_samples": 3}),
        ].map(|config| serde_json::from_value(config).unwrap());
        let mut graph =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        graph.set_now_ns(SEC);
        let notes = apply_book(&mut graph, instrument, 99.0, 101.0);
        assert_notification(&notes, "clk", true, true);
        assert!(!graph.is_valid(&SignalId::from("two")));

        // Removing and restoring the bid toggles validity at the same midpoint.
        graph.set_now_ns(2 * SEC);
        let notes = apply_book_from_levels(&mut graph, instrument, vec![], vec![(101.0, 1.0)]);
        assert_notification(&notes, "clk", false, true);
        assert!(!graph.is_valid(&SignalId::from("two")));
        graph.set_now_ns(3 * SEC);
        let notes = apply_book(&mut graph, instrument, 99.0, 101.0);
        assert_notification(&notes, "clk", false, true);
        assert!(graph.is_valid(&SignalId::from("two")));
        assert!(!graph.is_valid(&SignalId::from("three")));
    }

    #[test]
    fn centered_outputs_ignore_large_offsets_after_a_flat_period() {
        use super::{
            CovOutput, CovState, DEFAULT_HALF_LIFE_S, DEFAULT_MIN_SAMPLES, DEFAULT_MIN_VAR,
        };

        let run = |offset: f64| {
            let mut state = CovState::new(DEFAULT_HALF_LIFE_S, true);
            state.advance(SEC, Some(offset - 1.0), Some(offset - 1.0));
            state.advance(2 * SEC, Some(offset), Some(offset + 2.0));
            for tick in 3..=12_001 {
                state.advance(tick * SEC, Some(offset), Some(offset));
            }
            state
        };
        let base = run(0.0);
        let shifted = run(1e8);
        for output in [
            CovOutput::Corr,
            CovOutput::Beta,
            CovOutput::Cov,
            CovOutput::R2,
            CovOutput::Residual,
        ] {
            let value = |state: &CovState| {
                state
                    .compute(output, DEFAULT_MIN_SAMPLES, DEFAULT_MIN_VAR, 0.0)
                    .unwrap()
            };
            let expected = value(&base);
            let actual = value(&shifted);
            assert!(
                (actual - expected).abs() < 1e-12,
                "{output:?}: {actual} vs {expected}"
            );
        }
    }

    #[test]
    fn preserves_small_prior_weight_after_a_long_gap() {
        use super::{CovOutput, CovState, DEFAULT_MIN_VAR};

        let weight = 2.0_f64.powi(-54);
        for demean in [true, false] {
            let mut state = CovState::new(1.0, demean);
            state.advance(SEC, Some(1000.0), Some(2000.0));
            state.advance(55 * SEC, Some(0.0), Some(0.0));

            // At 54 half-lives the old weight is smaller than half an ulp at 1.
            let second_moment = 1e6 * weight / (1.0 + weight);
            let variance = if demean {
                second_moment / (1.0 + weight)
            } else {
                second_moment
            };
            let expected_beta = 2.0 * variance / (variance + DEFAULT_MIN_VAR);
            let output = |kind| state.compute(kind, 2, DEFAULT_MIN_VAR, 0.0).unwrap();
            assert!((output(CovOutput::Cov) / (2.0 * variance) - 1.0).abs() < 1e-12);
            assert!((output(CovOutput::Beta) - expected_beta).abs() < 1e-12);
            assert!((output(CovOutput::Corr) - 1.0).abs() < 1e-12);
        }
    }

    #[test]
    fn centered_residual_preserves_the_decayed_mean_after_a_long_gap() {
        use super::{CovOutput, CovState, DEFAULT_MIN_VAR};

        let mut state = CovState::new(1.0, true);
        state.advance(SEC, Some(0.0), Some(1e9));
        state.advance(55 * SEC, Some(0.0), Some(0.0));

        // With x fixed at zero the residual is just the negative weighted mean of y.
        let weight = 2.0_f64.powi(-54);
        let expected = -1e9 * weight / (1.0 + weight);
        let residual = state
            .compute(CovOutput::Residual, 2, DEFAULT_MIN_VAR, 0.0)
            .unwrap();
        assert!((residual / expected - 1.0).abs() < 1e-12);
    }

    #[test]
    fn centered_means_survive_a_large_scale_change_without_spurious_correlation() {
        use super::{CovOutput, CovState, DEFAULT_MIN_VAR};

        let mut state = CovState::new(1.0, true);
        state.advance(SEC, Some(1e12), Some(1e12));
        state.advance(201 * SEC, Some(1e-5), Some(2e-5));
        let residual = state
            .compute(CovOutput::Residual, 2, DEFAULT_MIN_VAR, 0.0)
            .unwrap();
        assert!(residual.abs() < 1e-20);

        // Repeating the small observation should leave both variances below the floor.
        state.advance(202 * SEC, Some(1e-5), Some(2e-5));
        assert!(state.var_x < DEFAULT_MIN_VAR && state.var_y < DEFAULT_MIN_VAR);
        assert_eq!(
            state.compute(CovOutput::Corr, 3, DEFAULT_MIN_VAR, 0.0),
            Some(0.0)
        );
    }

    #[test]
    fn clock_samples_siblings_and_recovers_from_missing_inputs() {
        let x = "BINANCE.BTCUSDTP";
        let y = "HYPERLIQUID.MONUSDCP";
        let mut configs = vec![
            signal_config("clk", "TimeClock", vec![("interval_seconds", json!(1))]),
            signal_config("mx", "Midpoint", vec![("instrument", json!(x))]),
            signal_config("my", "Midpoint", vec![("instrument", json!(y))]),
        ];
        for output in ["beta", "corr", "r2", "residual", "cov"] {
            configs.push(signal_config(
                output,
                "EWCovariance",
                vec![
                    ("x", json!("mx")),
                    ("y", json!("my")),
                    ("clock", json!("clk")),
                    ("output", json!(output)),
                    ("min_samples", json!(3)),
                    ("min_var", json!(0)),
                ],
            ));
        }
        let mut graph =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        let tick = |graph: &mut SignalGraph, ts| {
            graph.on_time_clock(ts, &[SEC]);
            graph.on_time_clock_cleanup();
        };
        for step in 1..=5 {
            let ts = step * SEC;
            graph.set_now_ns(ts);
            let price = 100.0 + step.saturating_sub(3) as f64;
            let response = 2.0 * price + 10.0;
            for notes in [
                apply_book(&mut graph, x, price, price),
                apply_book(&mut graph, y, response, response),
            ] {
                assert!(notes.iter().all(|n| n.id.as_str() != "beta"));
            }
            tick(&mut graph, ts);
            assert_eq!(graph.is_valid(&SignalId::from("beta")), step >= 3);
            if step == 3 {
                for output in ["beta", "corr", "cov", "r2", "residual"] {
                    assert!(graph.is_valid(&SignalId::from(output)));
                    assert_eq!(num(&graph, output), 0.0);
                }
            } else if step > 3 {
                assert!((num(&graph, "beta") - 2.0).abs() < 1e-9);
                assert!((num(&graph, "corr") - 1.0).abs() < 1e-9);
                assert!((num(&graph, "r2") - 1.0).abs() < 1e-9);
                assert!(num(&graph, "residual").abs() < 1e-9);
            }
        }
        graph.set_now_ns(6 * SEC);
        apply_book_from_levels(&mut graph, x, vec![], vec![(102.0, 1.0)]);
        assert!(graph.is_valid(&SignalId::from("residual")));
        tick(&mut graph, 6 * SEC);
        assert!(graph.is_valid(&SignalId::from("beta")));
        assert!((num(&graph, "beta") - 2.0).abs() < 1e-9);
        assert!(!graph.is_valid(&SignalId::from("residual")));

        graph.set_now_ns(7 * SEC);
        apply_book(&mut graph, x, 102.0, 102.0);
        tick(&mut graph, 7 * SEC);
        assert!(graph.is_valid(&SignalId::from("residual")));
    }

    #[test]
    fn analytical_finch_recurrence_shrinkage_and_overflow() {
        use super::{CovOutput, CovState};

        let mut st = CovState::new(1.0, true);
        // Worked example: half_life=1.0s, dt=1.0s (d=0.5), (0,0), (2,4), (4,6)
        st.advance(SEC, Some(0.0), Some(0.0));
        assert!(st.compute(CovOutput::Beta, 3, 0.0, 0.0).is_none());
        st.advance(2 * SEC, Some(2.0), Some(4.0));
        assert!(st.compute(CovOutput::Beta, 3, 0.0, 0.0).is_none());
        st.advance(3 * SEC, Some(4.0), Some(6.0));

        assert!((st.compute(CovOutput::Cov, 3, 0.0, 0.0).unwrap() - (144.0 / 49.0)).abs() < 1e-12);
        assert!((st.compute(CovOutput::Beta, 3, 0.0, 0.0).unwrap() - (18.0 / 13.0)).abs() < 1e-12);
        let expected_corr = 144.0 / (104.0_f64.sqrt() * 208.0_f64.sqrt());
        assert!((st.compute(CovOutput::Corr, 3, 0.0, 0.0).unwrap() - expected_corr).abs() < 1e-12);
        assert!(
            (st.compute(CovOutput::R2, 3, 0.0, 0.0).unwrap() - expected_corr * expected_corr).abs()
                < 1e-12
        );
        assert!(
            (st.compute(CovOutput::Residual, 3, 0.0, 0.0).unwrap() - (-2.0 / 13.0)).abs() < 1e-12
        );

        // min_var ridge shrinkage on beta: (144/49) / (104/49 + 1.0) = 144 / 153
        assert!(
            (st.compute(CovOutput::Beta, 3, 1.0, 0.0).unwrap() - (144.0 / 153.0)).abs() < 1e-12
        );

        // Duplicate / non-monotonic timestamp must be a complete no-op (including last_x/y/valid).
        st.advance(3 * SEC, None, None);
        assert!(
            (st.compute(CovOutput::Residual, 3, 0.0, 0.0).unwrap() - (-2.0 / 13.0)).abs() < 1e-12
        );
        st.advance(2 * SEC, Some(999.0), Some(-999.0));
        assert!(
            (st.compute(CovOutput::Residual, 3, 0.0, 0.0).unwrap() - (-2.0 / 13.0)).abs() < 1e-12
        );

        // Extreme scale (1e100) must not overflow Corr/R2 to NaN.
        let mut big = CovState::new(10.0, true);
        big.advance(SEC, Some(1e100), Some(2e100));
        big.advance(2 * SEC, Some(2e100), Some(4e100));
        big.advance(3 * SEC, Some(3e100), Some(6e100));
        let c_big = big.compute(CovOutput::Corr, 3, 0.0, 0.0).unwrap();
        let r2_big = big.compute(CovOutput::R2, 3, 0.0, 0.0).unwrap();
        assert!((c_big - 1.0).abs() < 1e-12);
        assert!((r2_big - 1.0).abs() < 1e-12);

        // Overflowing dx*dx (> f64::MAX) resets CovState cleanly and recovers on subsequent finite ticks.
        big.advance(4 * SEC, Some(1e200), Some(1e200));
        assert!(big.compute(CovOutput::Beta, 2, 0.0, 0.0).is_none());
        big.advance(5 * SEC, Some(1.0), Some(2.0));
        big.advance(6 * SEC, Some(2.0), Some(4.0));
        assert!((big.compute(CovOutput::Beta, 2, 0.0, 0.0).unwrap() - 2.0).abs() < 1e-12);
    }

    #[test]
    fn zero_mean_mode_and_min_w_sum_gap_rewarmup() {
        use super::{CovOutput, CovState};

        // Uncentered (demean=false) with half_life=1.0s, dt=1.0s (d=0.5):
        // t=1: (1, 3) -> w_sum=1.0, var_x=1, var_y=9, cov=3
        // t=2: (2, 4) -> w_sum=1.5, alpha=2/3:
        //   var_x = (1/3)*1 + (2/3)*4 = 3.0
        //   var_y = (1/3)*9 + (2/3)*16 = 41/3
        //   cov   = (1/3)*3 + (2/3)*8 = 19/3
        //   beta  = (19/3) / 3 = 19/9
        //   resid = y - beta*x = 4 - (19/9)*2 = -2/9 (no intercept subtraction)
        let mut zm = CovState::new(1.0, false);
        zm.advance(SEC, Some(1.0), Some(3.0));
        zm.advance(2 * SEC, Some(2.0), Some(4.0));
        assert!((zm.compute(CovOutput::Cov, 2, 0.0, 0.0).unwrap() - (19.0 / 3.0)).abs() < 1e-12);
        assert!((zm.compute(CovOutput::Beta, 2, 0.0, 0.0).unwrap() - (19.0 / 9.0)).abs() < 1e-12);
        assert!(
            (zm.compute(CovOutput::Residual, 2, 0.0, 0.0).unwrap() - (-2.0 / 9.0)).abs() < 1e-12
        );

        // min_w_sum gate: w_sum == 1.5 -> valid for min_w_sum=1.5, invalid for min_w_sum=1.6.
        assert!(zm.compute(CovOutput::Beta, 2, 0.0, 1.5).is_some());
        assert!(zm.compute(CovOutput::Beta, 2, 0.0, 1.6).is_none());

        // Long gap (20 half-lives) decays w_sum back to ~1.0 -> invalidates min_w_sum=1.4 even though samples >= 2.
        zm.advance(22 * SEC, Some(2.0), Some(4.0));
        assert!(zm.compute(CovOutput::Beta, 2, 0.0, 0.0).is_some());
        assert!(zm.compute(CovOutput::Beta, 2, 0.0, 1.4).is_none());
        // Next tick 1s later rebuilds w_sum to ~1.5 -> valid again.
        zm.advance(23 * SEC, Some(2.0), Some(4.0));
        assert!(zm.compute(CovOutput::Beta, 2, 0.0, 1.4).is_some());

        // Sample-1 overflow in demean=false resets cleanly without poisoning state.
        let mut ov = CovState::new(10.0, false);
        ov.advance(SEC, Some(1e200), Some(1e200));
        assert_eq!(ov.samples, 0);
        ov.advance(2 * SEC, Some(1.0), Some(2.0));
        ov.advance(3 * SEC, Some(2.0), Some(4.0));
        assert!((ov.compute(CovOutput::Beta, 2, 0.0, 0.0).unwrap() - 2.0).abs() < 1e-12);

        // Factory must keep demean=true and demean=false in separate CovState groups.
        let inst_x = "BINANCE.BTCUSDTP";
        let inst_y = "HYPERLIQUID.MONUSDCP";
        let configs: Vec<monte_config::SignalConfig> = vec![
            serde_json::from_value(
                json!({"id": "clk", "type": "TimeClock", "interval_seconds": 1.0}),
            )
            .unwrap(),
            serde_json::from_value(json!({"id": "mx", "type": "Midpoint", "instrument": inst_x}))
                .unwrap(),
            serde_json::from_value(json!({"id": "my", "type": "Midpoint", "instrument": inst_y}))
                .unwrap(),
            serde_json::from_value(json!({
                "id": "b_dm", "type": "EWCovariance", "x": "mx", "y": "my", "clock": "clk",
                "output": "beta", "half_life_s": 100.0, "min_samples": 2, "min_var": 0.0, "demean": true
            }))
            .unwrap(),
            serde_json::from_value(json!({
                "id": "b_zm", "type": "EWCovariance", "x": "mx", "y": "my", "clock": "clk",
                "output": "beta", "half_life_s": 100.0, "min_samples": 2, "min_var": 0.0, "demean": false
            }))
            .unwrap(),
        ];
        let mut graph =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        // Constant non-zero inputs (100, 200): demean=true has var_x=0 -> beta=0; demean=false has beta=2.0.
        graph.set_now_ns(SEC);
        apply_book(&mut graph, inst_x, 100.0, 100.0);
        apply_book(&mut graph, inst_y, 200.0, 200.0);
        for step in 1..=2u64 {
            let ts = step * SEC;
            graph.set_now_ns(ts);
            graph.on_time_clock(ts, &[SEC]);
            graph.on_time_clock_cleanup();
        }
        assert_eq!(num(&graph, "b_dm"), 0.0);
        assert!((num(&graph, "b_zm") - 2.0).abs() < 1e-12);
    }
}
