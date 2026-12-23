//! `EMA` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is sampled.
//! - `clock`: signal id controlling when sampling occurs.
//! - `length`: signal id whose numeric value controls smoothing length.
//!
//! Behavior:
//! - Depends on `input`, `clock`, and `length`.
//! - Updates only when `clock` is valid and nonzero.
//! - Uses `length = max(length, 2.0)` and `alpha = 2.0 / (length + 1.0)`.
//! - The first valid clocked input initializes the EMA to the input value.
//! - On later clocked inputs, emits `alpha * input + (1.0 - alpha) * previous`.
//! - Keeps the previous EMA value on packets where `clock` is zero or invalid.
//! - Becomes invalid if a clocked update occurs while `input` or `length` is
//!   invalid or non-finite.

use monte_config::SignalConfig;
use monte_core::SignalId;

use super::{PropagationGate, clock_active, ema_alpha};
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_signal_id_param,
};

/// The EMA is anchor - residual. Anchoring at the last input lets a tiny
/// residual keep decaying even when the published mean rounds to the input.
#[derive(Clone, Copy, Debug)]
pub(super) struct EmaState {
    anchor: f64,
    residual: f64,
}

impl EmaState {
    pub(super) fn new(input: f64) -> Self {
        Self {
            anchor: input,
            residual: 0.0,
        }
    }

    pub(super) fn mean(self) -> f64 {
        self.anchor - self.residual
    }

    /// Also return the deviation from the previous mean for the variance update.
    pub(super) fn step(self, input: f64, alpha: f64) -> (Self, f64) {
        let diff = (input - self.anchor) + self.residual;
        let residual = (1.0 - alpha) * diff;
        // After a large jump, subtracting two nearly equal large values
        // could erase a small mean. Re-anchor at the weighted mean instead.
        // This also handles opposite-sign inputs whose difference overflows.
        let next = if residual.abs() > input.abs() * 0.5 {
            Self::new(alpha * input + (1.0 - alpha) * self.mean())
        } else {
            Self {
                anchor: input,
                residual,
            }
        };
        (next, diff)
    }
}

#[derive(Clone, Debug)]
struct EmaSignal {
    id: SignalId,
    input: Dependency,
    clock: Dependency,
    length: Dependency,
    dependencies: Vec<SignalId>,
    propagation: PropagationGate,
    state: Option<EmaState>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for EmaSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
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

impl EmaSignal {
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

        self.state = match (
            ctx.valid_finite_number(&self.input),
            ctx.valid_finite_number(&self.length),
        ) {
            (Some(input), Some(length)) => Some(match self.state {
                Some(previous) => previous.step(input, ema_alpha(length)).0,
                None => EmaState::new(input),
            }),
            _ => None,
        }
        .filter(|state| state.mean().is_finite());
        self.set_number_and_validity(self.state.map(EmaState::mean))
    }
}

impl MutableSignalState for EmaSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_ema_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    let input = required_signal_id_param(config, "input")?;
    let clock = required_signal_id_param(config, "clock")?;
    let length = required_signal_id_param(config, "length")?;
    let dependencies = vec![input.clone(), clock.clone(), length.clone()];

    Ok(Box::new(EmaSignal {
        id: required_id(config)?,
        input: Dependency::new(input),
        clock: Dependency::new(clock),
        length: Dependency::new(length),
        dependencies,
        propagation: PropagationGate::default(),
        state: None,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{apply_book, signal_config},
    };
    use serde_json::Value;

    #[test]
    fn large_jumps_preserve_small_means_and_handle_overflowing_differences() {
        let (small, _) = EmaState::new(0.0).step(1e20, 1e-20);
        assert_eq!(small.mean(), 1.0);
        let (next, _) = small.step(1.0, 0.5);
        assert_eq!(next.mean(), 1.0);
        let (opposite, _) = EmaState::new(-f64::MAX).step(f64::MAX, 0.5);
        assert_eq!(opposite.mean(), 0.0);
    }

    #[test]
    fn ema_updates_when_clock_is_nonzero() {
        let mut runtime = ema_runtime(1.0, 3.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_eq!(
            runtime.signal_value(&SignalId::from("EMA:a")),
            Some(SignalValue::Number(11.0))
        );
        assert!(runtime.is_valid(&SignalId::from("EMA:a")));

        apply_book(&mut runtime, "EX.A", 14.0, 16.0);
        assert_eq!(
            runtime.signal_value(&SignalId::from("EMA:a")),
            Some(SignalValue::Number(13.0))
        );
    }

    #[test]
    fn ema_clamps_length_to_two() {
        let mut runtime = ema_runtime(1.0, 1.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);

        let Some(SignalValue::Number(value)) = runtime.signal_value(&SignalId::from("EMA:a"))
        else {
            panic!("EMA should have a numeric value");
        };
        assert!((value - 13.666_666_666_666_666).abs() < 1e-12);
    }

    #[test]
    fn ema_does_not_update_when_clock_is_zero() {
        let mut runtime = ema_runtime(0.0, 3.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);

        assert!(!runtime.is_valid(&SignalId::from("EMA:a")));
    }

    #[test]
    fn validity_only_clock_tick_updates_ema() {
        use crate::test_support::assert_signal_number_close;
        use monte_core::Side;
        use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};

        let mut configs = crate::test_support::validity_clock_inputs();
        configs.push(signal_config(
            "EMA:a",
            "EMA",
            vec![
                ("input", Value::String("Midpoint:a".to_owned())),
                ("clock", Value::String("Cond:clock".to_owned())),
                ("length", Value::String("Constant:length".to_owned())),
            ],
        ));
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

        let apply_trade = |rt: &mut SignalGraph, ts: u64| {
            let mut feed = Feed::new("EX.A");
            rt.apply_feed_subscriptions(&mut feed);
            rt.on_trade_update(&FeedTradeUpdate::new(
                &feed,
                TradeUpdate::new(ts, Side::Buy, 100.0, 1.0),
            ));
        };

        apply_book(&mut runtime, "EX.B", 9.0, 11.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 1);
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "EMA:a", 10.0);

        // Move input to 20.0; next trade flips Cond:clock invalid -> valid with
        // the same value (1.0), so only on_signal_valid_update fires.
        apply_book(&mut runtime, "EX.B", 19.0, 21.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 2);
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "EMA:a", 15.0);
    }

    #[test]
    fn overflow_invalidates_ema_instead_of_emitting_infinity() {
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
                    "Expression:scaled",
                    "Expression",
                    vec![
                        ("expression", Value::String("s0 * 1e307".to_owned())),
                        (
                            "signals",
                            Value::Array(vec![Value::String("TradeAttrImpulse:price".to_owned())]),
                        ),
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
                    "EMA:a",
                    "EMA",
                    vec![
                        ("input", Value::String("Expression:scaled".to_owned())),
                        ("clock", Value::String("Constant:clock".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        // Check that finite inputs stay valid and non-finite (e.g. from overflow
        // in Expression or EMA) invalidate cleanly.
        let mut feed = monte_feed::Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&monte_feed::FeedTradeUpdate::new(
            &feed,
            monte_feed::TradeUpdate::new(1, monte_core::Side::Buy, 10.0, 1.0),
        ));
        assert!(runtime.is_valid(&SignalId::from("EMA:a")));
        runtime.on_after_packet();

        // Trigger overflow in Expression:scaled (100 * 1e307 = inf -> invalid).
        runtime.on_trade_update(&monte_feed::FeedTradeUpdate::new(
            &feed,
            monte_feed::TradeUpdate::new(2, monte_core::Side::Buy, 100.0, 1.0),
        ));
        assert!(!runtime.is_valid(&SignalId::from("EMA:a")));
    }

    #[test]
    fn after_packet_impulse_reset_does_not_double_sample_with_persistent_clock() {
        use crate::test_support::assert_signal_number_close;
        use monte_core::Side;
        use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};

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
                    "EMA:a",
                    "EMA",
                    vec![
                        ("input", Value::String("TradeAttrImpulse:price".to_owned())),
                        ("clock", Value::String("Constant:clock".to_owned())),
                        ("length", Value::String("Constant:length".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, Side::Buy, 100.0, 1.0),
        ));
        // Before cleanup: EMA initialized to 0.0 on graph init, then sampled 100.0 -> 50.0.
        assert_signal_number_close(&runtime, "EMA:a", 50.0);

        // Impulse resets to 0.0 after packet; EMA must NOT sample the reset 0.0.
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "EMA:a", 50.0);
    }

    fn ema_runtime(clock: f64, length: f64) -> SignalGraph {
        let configs = [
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
                "EMA:a",
                "EMA",
                vec![
                    ("input", Value::String("Midpoint:a".to_owned())),
                    ("clock", Value::String("Constant:clock".to_owned())),
                    ("length", Value::String("Constant:length".to_owned())),
                ],
            ),
        ];
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }
}
