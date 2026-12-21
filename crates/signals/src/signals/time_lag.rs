//! `TimeLag` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is lagged.
//! - `lag_seconds`: positive lag duration in seconds.
//!
//! Behavior:
//! - Depends on `input` and subscribes to `now_ns` changes.
//! - Tracks the step-function history of `input` by event timestamp (`now_ns`),
//!   coalescing multiple updates at the same timestamp to the latest value.
//! - Emits the value of `input` at `now_ns - lag_ns` (the latest recorded
//!   sample with `ts <= now_ns - lag_ns`), independent of callback frequency.
//! - Invalid until at least `lag_seconds` have elapsed since the first sample,
//!   or when the lagged sample itself was invalid/non-finite.

use std::collections::VecDeque;

use monte_config::SignalConfig;
use monte_core::SignalId;

use super::PropagationGate;
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_f64_param, required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct TimeLagSignal {
    id: SignalId,
    input: Dependency,
    lag_ns: u64,
    dependencies: Vec<SignalId>,
    propagation: PropagationGate,
    history: VecDeque<(u64, Option<f64>)>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for TimeLagSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
    }

    fn now_subscribed(&self) -> bool {
        true
    }

    fn on_now_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        // Graph initialization propagates initially valid inputs before
        // the first event. Anchor those values to the first event time.
        if self.history.is_empty() {
            self.history
                .push_back((ctx.now_ns(), ctx.valid_finite_number(&self.input)));
        }
        self.emit_lagged(ctx.now_ns())
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.propagation.enter(ctx) {
            return SignalUpdate::none();
        }
        self.record(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.on_signal_update(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        // Cleanup can publish a new value under the same propagation id.
        self.record(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl TimeLagSignal {
    fn record(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if self.history.is_empty() {
            return SignalUpdate::none();
        }
        let now = ctx.now_ns();
        let sample = ctx.valid_finite_number(&self.input);
        match self.history.back_mut() {
            Some((last_ts, last_val)) if *last_ts == now => {
                *last_val = sample;
            }
            Some((last_ts, _)) if now < *last_ts => {
                // Defensive: ignore out-of-order timestamps if ever fed manually.
                return SignalUpdate::none();
            }
            _ => {
                self.history.push_back((now, sample));
            }
        }
        // A strictly positive lag means only a clock advance can change the output.
        SignalUpdate::none()
    }

    fn emit_lagged(&mut self, now: u64) -> SignalUpdate {
        let Some(target_ts) = now.checked_sub(self.lag_ns) else {
            return self.set_number_and_validity(None);
        };
        while self.history.len() >= 2 && self.history[1].0 <= target_ts {
            self.history.pop_front();
        }
        let lagged = match self.history.front() {
            Some(&(ts, val)) if ts <= target_ts => val,
            _ => None,
        };
        self.set_number_and_validity(lagged)
    }
}

impl MutableSignalState for TimeLagSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_time_lag_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    let input = required_signal_id_param(config, "input")?;
    let lag_seconds = required_f64_param(config, "lag_seconds")?;
    if !lag_seconds.is_finite() || lag_seconds <= 0.0 {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "lag_seconds".to_owned(),
            message: "must be positive and finite".to_owned(),
        });
    }
    let lag_ns = (lag_seconds * 1_000_000_000.0).round();
    // Converting u64::MAX to f64 rounds up to 2^64, the exclusive upper bound.
    if !(1.0..u64::MAX as f64).contains(&lag_ns) {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "lag_seconds".to_owned(),
            message: "must map to a positive u64 nanosecond duration".to_owned(),
        });
    }
    let dependencies = vec![input.clone()];

    Ok(Box::new(TimeLagSignal {
        id: required_id(config)?,
        input: Dependency::new(input),
        lag_ns: lag_ns as u64,
        dependencies,
        propagation: PropagationGate::default(),
        history: VecDeque::new(),
        value: SignalValue::default(),
        is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{apply_book, assert_signal_number_close, signal_config},
    };
    use serde_json::Value;

    fn lag_runtime(lag_seconds: f64) -> SignalGraph {
        SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:a",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "TimeLag:a",
                    "TimeLag",
                    vec![
                        ("input", Value::String("Midpoint:a".to_owned())),
                        ("lag_seconds", Value::from(lag_seconds)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    #[test]
    fn time_lag_stays_invalid_until_lag_elapses_and_follows_event_time() {
        let mut runtime = lag_runtime(1.0);
        let lag_id = SignalId::from("TimeLag:a");

        runtime.set_now_ns(10_000_000_000);
        apply_book(&mut runtime, "EX.A", 99.0, 101.0); // mid = 100
        assert!(!runtime.is_valid(&lag_id));

        runtime.set_now_ns(10_500_000_000);
        apply_book(&mut runtime, "EX.A", 101.0, 103.0); // mid = 102
        assert!(!runtime.is_valid(&lag_id));

        // Exactly 1.0s after first sample -> should emit 100.0 even without a book update.
        runtime.set_now_ns(11_000_000_000);
        assert!(runtime.is_valid(&lag_id));
        assert_signal_number_close(&runtime, "TimeLag:a", 100.0);

        // At 11.4s, still 100.0; at 11.5s, advances to 102.0.
        runtime.set_now_ns(11_400_000_000);
        assert_signal_number_close(&runtime, "TimeLag:a", 100.0);

        runtime.set_now_ns(11_500_000_000);
        assert_signal_number_close(&runtime, "TimeLag:a", 102.0);
    }

    #[test]
    fn time_lag_coalesces_same_timestamp_updates() {
        let mut runtime = lag_runtime(0.5);

        runtime.set_now_ns(2_000_000_000);
        apply_book(&mut runtime, "EX.A", 99.0, 101.0); // mid = 100
        apply_book(&mut runtime, "EX.A", 103.0, 105.0); // mid = 104 at same ts

        runtime.set_now_ns(2_500_000_000);
        assert_signal_number_close(&runtime, "TimeLag:a", 104.0);
    }

    #[test]
    fn time_lag_propagates_invalidity_after_lag() {
        let mut runtime = lag_runtime(1.0);
        let lag_id = SignalId::from("TimeLag:a");

        runtime.set_now_ns(5_000_000_000);
        apply_book(&mut runtime, "EX.A", 99.0, 101.0); // valid 100

        runtime.set_now_ns(5_500_000_000);
        apply_book(&mut runtime, "EX.A", 105.0, 101.0); // crossed -> invalid

        runtime.set_now_ns(6_000_000_000);
        assert_signal_number_close(&runtime, "TimeLag:a", 100.0);

        runtime.set_now_ns(6_500_000_000);
        assert!(!runtime.is_valid(&lag_id));
    }

    #[test]
    fn time_lag_rejects_non_positive_lag() {
        let res = SignalGraph::from_configs(
            &[
                signal_config("Constant:x", "Constant", vec![("value", Value::from(1.0))]),
                signal_config(
                    "TimeLag:bad",
                    "TimeLag",
                    vec![
                        ("input", Value::String("Constant:x".to_owned())),
                        ("lag_seconds", Value::from(0.0)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        );
        assert!(res.is_err());
    }

    #[test]
    fn time_lag_rejects_first_unrepresentable_nanosecond_duration() {
        let seconds = (u64::MAX as f64) / 1e9;
        let config = |lag_seconds: f64| {
            signal_config(
                "lag",
                "TimeLag",
                vec![("input", "mid".into()), ("lag_seconds", lag_seconds.into())],
            )
        };
        assert!(build_time_lag_signal(&config(seconds.next_down())).is_ok());
        assert!(build_time_lag_signal(&config(seconds)).is_err());
    }

    #[test]
    fn initial_value_warms_up_from_first_event() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config("one", "Constant", vec![("value", 1.0.into())]),
                signal_config(
                    "lag",
                    "TimeLag",
                    vec![("input", "one".into()), ("lag_seconds", 1.0.into())],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        runtime.set_now_ns(10_000_000_000);
        assert!(!runtime.is_valid(&SignalId::from("lag")));
        runtime.set_now_ns(10_999_999_999);
        assert!(!runtime.is_valid(&SignalId::from("lag")));
        runtime.set_now_ns(11_000_000_000);
        assert!(runtime.is_valid(&SignalId::from("lag")));
        assert_signal_number_close(&runtime, "lag", 1.0);
    }
}
