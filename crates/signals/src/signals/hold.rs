//! `Hold` signal.
//!
//! Parameters:
//! - `input_signal`: signal id whose current value should be snapshotted.
//! - `update_signal`: numeric signal id that controls when to snapshot.
//!
//! Behavior:
//! - Depends on `input_signal` and `update_signal`.
//! - Starts invalid because no input value has been held yet.
//! - When `update_signal` is valid, finite, and nonzero, copies the current
//!   value of `input_signal` and marks itself valid.
//! - Keeps its previous value and validity when `update_signal` is zero or
//!   invalid.
//! - Becomes invalid if a triggered update occurs while `input_signal` is
//!   invalid.

use monte_config::SignalConfig;
use monte_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    ValueType, required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct HoldSignal {
    id: SignalId,
    input_signal: Dependency,
    update_signal: Dependency,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for HoldSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input_signal.resolve(ctx);
        self.update_signal.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_triggered(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_triggered(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_triggered(ctx)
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

impl HoldSignal {
    fn update_if_triggered(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.update_active(ctx) {
            return SignalUpdate::none();
        }

        let input = ctx.dependency_snapshot(&self.input_signal);
        if !input.is_valid {
            return self.set_value_and_validity(None);
        }
        self.set_value_and_validity(Some(input.value.clone()))
    }

    fn update_active(&self, ctx: &SignalContext) -> bool {
        ctx.valid_number(&self.update_signal)
            .is_some_and(|value| value.is_finite() && value != 0.0)
    }
}

impl MutableSignalState for HoldSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_hold_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    let input_signal = required_signal_id_param(config, "input_signal")?;
    let update_signal = required_signal_id_param(config, "update_signal")?;
    let dependencies = vec![input_signal.clone(), update_signal.clone()];

    Ok(Box::new(HoldSignal {
        id: required_id(config)?,
        input_signal: Dependency::new(input_signal),
        update_signal: Dependency::new(update_signal),
        dependencies,
        value: SignalValue::default(),
        is_valid: false,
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
    fn holds_input_when_update_signal_is_nonzero() {
        let mut runtime = trade_price_runtime();

        assert!(!runtime.is_valid(&SignalId::from("Hold:last_trade_price")));

        let updates = apply_trade(&mut runtime, 1, Side::Buy, 10.25, 7.5);

        assert_notification(&updates, "TradeAttrImpulse:price", true, false);
        assert_notification(&updates, "TradeAttrImpulse:quantity", true, false);
        assert_notification(&updates, "Hold:last_trade_price", true, true);
        assert_signal_number_close(&runtime, "Hold:last_trade_price", 10.25);

        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "Hold:last_trade_price", 10.25);
        assert!(runtime.is_valid(&SignalId::from("Hold:last_trade_price")));

        apply_trade(&mut runtime, 2, Side::Sell, 10.2, 3.0);
        assert_signal_number_close(&runtime, "Hold:last_trade_price", 10.2);
    }

    #[test]
    fn keeps_previous_value_when_update_signal_resets_to_zero() {
        let mut runtime = trade_price_runtime();

        apply_trade(&mut runtime, 1, Side::Buy, 10.25, 7.5);
        let updates = runtime.on_after_packet();

        assert!(
            updates
                .iter()
                .all(|notification| notification.id != SignalId::from("Hold:last_trade_price"))
        );
        assert_signal_number_close(&runtime, "Hold:last_trade_price", 10.25);
    }

    #[test]
    fn becomes_invalid_when_triggered_input_is_invalid() {
        let runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:input",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "Constant:update",
                    "Constant",
                    vec![("value", Value::from(1.0))],
                ),
                signal_config(
                    "Hold:x",
                    "Hold",
                    vec![
                        ("input_signal", Value::String("Midpoint:input".to_owned())),
                        ("update_signal", Value::String("Constant:update".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(!runtime.is_valid(&SignalId::from("Hold:x")));
    }

    fn trade_price_runtime() -> SignalGraph {
        SignalGraph::from_configs(
            &[
                crate::test_support::trade_attr_input("price"),
                crate::test_support::trade_attr_input("quantity"),
                signal_config(
                    "Hold:last_trade_price",
                    "Hold",
                    vec![
                        (
                            "input_signal",
                            Value::String("TradeAttrImpulse:price".to_owned()),
                        ),
                        (
                            "update_signal",
                            Value::String("TradeAttrImpulse:quantity".to_owned()),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn apply_trade(
        runtime: &mut SignalGraph,
        timestamp: u64,
        side: Side,
        price: f64,
        size: f64,
    ) -> Vec<crate::SignalNotification> {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(timestamp, side, price, size),
        ))
    }
}
