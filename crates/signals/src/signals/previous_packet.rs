//! `PreviousPacket` signal.
//!
//! Parameters:
//! - `input_signal`: signal id whose packet-final value should be exposed one
//!   packet later.
//!
//! Behavior:
//! - Depends on `input_signal`.
//! - Starts invalid because no packet has completed yet.
//! - Captures the input value during every pre-reset end-of-packet phase
//!   without changing its exposed value.
//! - Also captures dependency changes during pre-reset end-of-packet
//!   propagation so downstream computed values are sampled after recompute.
//! - During after-packet cleanup, publishes the last captured pre-cleanup value.
//! - Ignores after-packet dependency changes so impulse resets do not replace
//!   the captured packet-final value.

use monte_config::SignalConfig;
use monte_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    ValueType, required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct PreviousPacketSignal {
    id: SignalId,
    input_signal: Dependency,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
    pending_value: SignalValue,
    pending_is_valid: bool,
}

impl Signal for PreviousPacketSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        true
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input_signal.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.capture_pending(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.capture_pending(ctx)
    }

    fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.capture_pending(ctx)
    }

    fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        let next = self.pending_is_valid.then(|| self.pending_value.clone());
        self.set_value_and_validity(next)
    }

    fn value_type(&self, ctx: &SignalContext) -> ValueType {
        ctx.dependency_value_type(&self.input_signal)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl PreviousPacketSignal {
    fn capture_pending(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let snapshot = ctx.dependency_snapshot(&self.input_signal);
        self.pending_value = snapshot.value.clone();
        self.pending_is_valid = snapshot.is_valid;
        SignalUpdate::none()
    }
}

impl MutableSignalState for PreviousPacketSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_previous_packet_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let input_signal = required_signal_id_param(config, "input_signal")?;

    Ok(Box::new(PreviousPacketSignal {
        id: required_id(config)?,
        dependencies: vec![input_signal.clone()],
        input_signal: Dependency::new(input_signal),
        value: SignalValue::default(),
        is_valid: false,
        pending_value: SignalValue::default(),
        pending_is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, assert_signal_number_close, signal_config},
    };
    use monte_core::Side;
    use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn exposes_packet_final_value_after_packet_cleanup() {
        let mut runtime = trade_packet_runtime();

        assert!(!runtime.is_valid(&SignalId::from("PreviousPacket:quantity")));

        apply_trade(&mut runtime, 1, 2.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 2.0);
        assert!(!runtime.is_valid(&SignalId::from("PreviousPacket:quantity")));

        assert!(runtime.on_before_end_of_packet().is_empty());
        assert!(!runtime.is_valid(&SignalId::from("PreviousPacket:quantity")));

        let updates = runtime.on_after_packet();
        assert_notification(&updates, "PreviousPacket:quantity", true, true);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 0.0);
        assert_signal_number_close(&runtime, "PreviousPacket:quantity", 2.0);

        apply_trade(&mut runtime, 2, 5.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 5.0);
        assert_signal_number_close(&runtime, "PreviousPacket:quantity", 2.0);

        runtime.on_before_end_of_packet();
        assert_signal_number_close(&runtime, "PreviousPacket:quantity", 2.0);

        let updates = runtime.on_after_packet();
        assert_notification(&updates, "PreviousPacket:quantity", true, false);
        assert_signal_number_close(&runtime, "PreviousPacket:quantity", 5.0);
    }

    #[test]
    fn captures_values_produced_during_before_end_of_packet_propagation() {
        let mut runtime = accumulator_runtime();

        apply_trade(&mut runtime, 1, 2.0);
        let updates = runtime.on_before_end_of_packet();
        assert_notification(&updates, "Accumulator:quantity", true, false);
        assert_signal_number_close(&runtime, "Accumulator:quantity", 2.0);
        assert!(!runtime.is_valid(&SignalId::from("PreviousPacket:accumulated_quantity")));

        let updates = runtime.on_after_packet();
        assert_notification(&updates, "PreviousPacket:accumulated_quantity", true, true);
        assert_signal_number_close(&runtime, "PreviousPacket:accumulated_quantity", 2.0);

        apply_trade(&mut runtime, 2, 3.0);
        runtime.on_before_end_of_packet();
        assert_signal_number_close(&runtime, "Accumulator:quantity", 5.0);
        assert_signal_number_close(&runtime, "PreviousPacket:accumulated_quantity", 2.0);

        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "PreviousPacket:accumulated_quantity", 5.0);
    }

    #[test]
    fn quiet_packets_publish_zero_for_reset_impulses() {
        let mut runtime = trade_packet_runtime();

        apply_trade(&mut runtime, 1, 2.0);
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "PreviousPacket:quantity", 2.0);

        let updates = runtime.on_before_end_of_packet();
        assert!(updates.is_empty());
        assert_signal_number_close(&runtime, "PreviousPacket:quantity", 2.0);

        let updates = runtime.on_after_packet();
        assert_notification(&updates, "PreviousPacket:quantity", true, false);
        assert_signal_number_close(&runtime, "PreviousPacket:quantity", 0.0);
    }

    fn trade_packet_runtime() -> SignalGraph {
        SignalGraph::from_configs(
            &[
                packet_quantity_config(),
                signal_config(
                    "PreviousPacket:quantity",
                    "PreviousPacket",
                    vec![(
                        "input_signal",
                        Value::String("TradePacketAccumulatorImpulse:quantity".to_owned()),
                    )],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn accumulator_runtime() -> SignalGraph {
        SignalGraph::from_configs(
            &[
                packet_quantity_config(),
                signal_config(
                    "Accumulator:quantity",
                    "Accumulator",
                    vec![
                        (
                            "input_signal",
                            Value::String("TradePacketAccumulatorImpulse:quantity".to_owned()),
                        ),
                        (
                            "snap_signal",
                            Value::String("TradePacketAccumulatorImpulse:quantity".to_owned()),
                        ),
                    ],
                ),
                signal_config(
                    "PreviousPacket:accumulated_quantity",
                    "PreviousPacket",
                    vec![(
                        "input_signal",
                        Value::String("Accumulator:quantity".to_owned()),
                    )],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn packet_quantity_config() -> SignalConfig {
        signal_config(
            "TradePacketAccumulatorImpulse:quantity",
            "TradePacketAccumulatorImpulse",
            vec![
                ("instrument", Value::String("EX.A".to_owned())),
                ("attr", Value::String("quantity".to_owned())),
            ],
        )
    }

    fn apply_trade(runtime: &mut SignalGraph, sequence: u64, quantity: f64) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(sequence, Side::Buy, 10.0, quantity),
        ));
    }
}
