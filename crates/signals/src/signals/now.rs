//! `Now` signal.
//!
//! Parameters: none.
//!
//! Behavior:
//! - Emits the graph's `now_ns` as an integer number of nanoseconds: the
//!   timestamp of the market data packet, time-clock event, or signal sampling
//!   clock tick being applied, not the wall clock.
//! - Updates when `now_ns` advances, before the event that advanced it is
//!   applied, so every callback for one packet reads the same value.
//! - Starts invalid, until the first event sets `now_ns`.

use monte_config::SignalConfig;
use monte_core::SignalId;

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, ValueType,
    required_id,
};

#[derive(Clone, Debug)]
struct NowSignal {
    id: SignalId,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for NowSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn now_subscribed(&self) -> bool {
        true
    }

    fn on_now_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.set_value_and_validity(Some(SignalValue::Integer(i128::from(ctx.now_ns()))))
    }

    fn value_type(&self, _ctx: &SignalContext) -> ValueType {
        ValueType::Integer
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for NowSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_now_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(NowSignal {
        id: required_id(config)?,
        value: SignalValue::Integer(0),
        is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use crate::{
        SignalGraph, SignalRegistry, SignalValue,
        test_support::{apply_book, assert_notification, signal_config},
    };
    use monte_core::SignalId;
    use serde_json::Value;

    fn now_runtime() -> SignalGraph {
        SignalGraph::from_configs(
            &[
                signal_config("Now", "Now", vec![]),
                signal_config(
                    "Expression:now_ms",
                    "Expression",
                    vec![
                        ("expression", Value::String("s0 / 1000000".to_owned())),
                        ("signals", Value::from(vec!["Now"])),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn now_value(runtime: &SignalGraph) -> Option<SignalValue> {
        runtime.signal_value(&SignalId::from("Now"))
    }

    #[test]
    fn now_starts_invalid_and_follows_set_now_ns() {
        let mut runtime = now_runtime();
        assert!(!runtime.is_valid(&SignalId::from("Now")));
        assert!(!runtime.is_valid(&SignalId::from("Expression:now_ms")));

        let updates = runtime.set_now_ns(1_792_421_221_000_000_123);
        assert_notification(&updates, "Now", true, true);
        assert_notification(&updates, "Expression:now_ms", true, true);
        assert_eq!(
            now_value(&runtime),
            Some(SignalValue::Integer(1_792_421_221_000_000_123))
        );
        assert_eq!(runtime.now_ns(), 1_792_421_221_000_000_123);
    }

    #[test]
    fn now_holds_through_the_packet_tail() {
        let mut runtime = now_runtime();
        runtime.set_now_ns(5_000);

        assert!(runtime.set_now_ns(5_000).is_empty());
        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();

        assert_eq!(runtime.now_ns(), 5_000);
        assert_eq!(now_value(&runtime), Some(SignalValue::Integer(5_000)));
    }

    #[test]
    fn now_advances_on_time_clock_and_holds_through_cleanup() {
        let mut runtime = now_runtime();
        runtime.set_now_ns(5_000);

        let updates = runtime.on_time_clock(100_000_000, &[]);
        assert_notification(&updates, "Now", true, false);
        assert_eq!(now_value(&runtime), Some(SignalValue::Integer(100_000_000)));

        assert!(runtime.on_time_clock_cleanup().is_empty());
        assert_eq!(runtime.now_ns(), 100_000_000);
        assert_eq!(now_value(&runtime), Some(SignalValue::Integer(100_000_000)));
    }
}
