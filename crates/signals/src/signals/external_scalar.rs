//! `ExternalScalar` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `key`: scalar key name carried on that feed's `ScalarUpdate` events.
//!
//! Behavior:
//! - Subscribes to scalar updates for `instrument`.
//! - Starts invalid until a finite value arrives for `key`.
//! - Emits `SignalValue::Number(value)` when the latest value for `key` is
//!   finite.
//! - Becomes invalid when `value: None` (or a non-finite float) arrives for
//!   `key`. Feed-level staleness and sequence gaps are enforced uniformly at
//!   `MarketDataEngine::feed_is_valid`, matching book and trade signals.

use monte_config::SignalConfig;
use monte_core::{InstrumentId, SignalId};
use monte_feed::FeedScalarUpdate;

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
    required_string_param,
};

#[derive(Clone, Debug)]
struct ExternalScalarSignal {
    id: SignalId,
    scalar_update_subscriptions: Vec<InstrumentId>,
    key: String,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl Signal for ExternalScalarSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn scalar_update_subscriptions(&self) -> &[InstrumentId] {
        &self.scalar_update_subscriptions
    }

    fn on_scalar_update(&mut self, _ctx: &SignalContext, event: &FeedScalarUpdate) -> SignalUpdate {
        if event.update.key != self.key {
            return SignalUpdate::none();
        }
        self.set_number_and_validity(event.update.finite_value())
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for ExternalScalarSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_external_scalar_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let instrument = required_string_param(config, "instrument")?;
    if instrument.trim().is_empty() {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "instrument".to_owned(),
            message: "must be non-empty".to_owned(),
        });
    }
    let key = required_string_param(config, "key")?;
    if key.trim().is_empty() {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "key".to_owned(),
            message: "must be non-empty".to_owned(),
        });
    }

    Ok(Box::new(ExternalScalarSignal {
        id: required_id(config)?,
        scalar_update_subscriptions: vec![instrument.into()],
        key,
        value: SignalValue::default(),
        is_valid: false,
        dependencies: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, assert_signal_number_close, signal_config},
    };
    use monte_feed::{Feed, FeedScalarUpdate, ScalarUpdate};
    use serde_json::{Value, json};

    fn apply_scalar(
        runtime: &mut SignalGraph,
        feed: &mut Feed,
        ts: u64,
        key: &str,
        value: Option<f64>,
    ) -> Vec<crate::SignalNotification> {
        let update = ScalarUpdate {
            timestamp: ts,
            instrument: feed.instrument().clone(),
            key: key.to_owned(),
            value,
        };
        feed.apply_scalar_update(&update);
        runtime.on_scalar_update(&FeedScalarUpdate::new(feed, update))
    }

    #[test]
    fn external_scalar_tracks_validity_invalidation_and_nan() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "ExternalScalar:alpha",
                "ExternalScalar",
                vec![
                    ("instrument", Value::String("EXT.MODEL".to_owned())),
                    ("key", Value::String("alpha".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let id = SignalId::from("ExternalScalar:alpha");
        assert!(!runtime.is_valid(&id));

        let mut feed = Feed::new("EXT.MODEL");
        runtime.apply_feed_subscriptions(&mut feed);

        // Unrelated key keeps our signal invalid.
        let notes = apply_scalar(&mut runtime, &mut feed, 1, "beta", Some(99.0));
        assert!(notes.is_empty());
        assert!(!runtime.is_valid(&id));

        // First finite value transitions invalid -> valid.
        let notes = apply_scalar(&mut runtime, &mut feed, 2, "alpha", Some(1.5));
        assert_notification(&notes, "ExternalScalar:alpha", true, true);
        assert!(runtime.is_valid(&id));
        assert_signal_number_close(&runtime, "ExternalScalar:alpha", 1.5);

        // Unrelated key leaves valid signal unchanged and emits no notification.
        let notes = apply_scalar(&mut runtime, &mut feed, 3, "beta", None);
        assert!(notes.is_empty());
        assert!(runtime.is_valid(&id));
        assert_signal_number_close(&runtime, "ExternalScalar:alpha", 1.5);

        // Repeating the same value emits no dirty notification.
        let notes = apply_scalar(&mut runtime, &mut feed, 4, "alpha", Some(1.5));
        assert!(notes.is_empty());

        // Explicit None invalidates while retaining previous value slot.
        let notes = apply_scalar(&mut runtime, &mut feed, 5, "alpha", None);
        assert_notification(&notes, "ExternalScalar:alpha", false, true);
        assert!(!runtime.is_valid(&id));

        // Non-finite (NaN / Inf) stays invalid.
        let notes = apply_scalar(&mut runtime, &mut feed, 6, "alpha", Some(f64::NAN));
        assert!(notes.is_empty());
        assert!(!runtime.is_valid(&id));
        let notes = apply_scalar(&mut runtime, &mut feed, 7, "alpha", Some(f64::INFINITY));
        assert!(notes.is_empty());
        assert!(!runtime.is_valid(&id));

        // Recovery with a new value marks both value and validity changed.
        let notes = apply_scalar(&mut runtime, &mut feed, 8, "alpha", Some(2.25));
        assert_notification(&notes, "ExternalScalar:alpha", true, true);
        assert!(runtime.is_valid(&id));
        assert_signal_number_close(&runtime, "ExternalScalar:alpha", 2.25);
    }

    #[test]
    fn external_scalar_propagates_through_expression_ema_and_linear_combination() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "ExternalScalar:s",
                    "ExternalScalar",
                    vec![
                        ("instrument", Value::String("EXT.MODEL".to_owned())),
                        ("key", Value::String("fair".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:clock",
                    "Constant",
                    vec![("value", json!(1.0))],
                ),
                signal_config(
                    "Constant:len",
                    "Constant",
                    vec![("value", json!(3.0))],
                ),
                signal_config(
                    "Expression:doubled",
                    "Expression",
                    vec![
                        ("expression", Value::String("s0 * 2.0".to_owned())),
                        ("signals", json!(["ExternalScalar:s"])),
                    ],
                ),
                signal_config(
                    "EMA:smoothed",
                    "EMA",
                    vec![
                        ("input", Value::String("ExternalScalar:s".to_owned())),
                        ("clock", Value::String("Constant:clock".to_owned())),
                        ("length", Value::String("Constant:len".to_owned())),
                    ],
                ),
                signal_config(
                    "LinearCombination:blend",
                    "LinearCombination",
                    vec![
                        (
                            "signals",
                            json!(["Expression:doubled", "EMA:smoothed"]),
                        ),
                        ("weights", json!([0.5, 0.5])),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let mut feed = Feed::new("EXT.MODEL");
        runtime.apply_feed_subscriptions(&mut feed);

        // First update seeds ExternalScalar, Expression, EMA (alpha=0.5, first sample = 10.0), LinearCombination.
        let notes = apply_scalar(&mut runtime, &mut feed, 1, "fair", Some(10.0));
        assert_notification(&notes, "ExternalScalar:s", true, true);
        assert_notification(&notes, "Expression:doubled", true, true);
        assert_notification(&notes, "EMA:smoothed", true, true);
        assert_notification(&notes, "LinearCombination:blend", true, true);
        assert_signal_number_close(&runtime, "Expression:doubled", 20.0);
        assert_signal_number_close(&runtime, "EMA:smoothed", 10.0);
        assert_signal_number_close(&runtime, "LinearCombination:blend", 15.0);

        // Second update: doubled=24.0, EMA=0.5*12 + 0.5*10 = 11.0, blend=17.5.
        let notes = apply_scalar(&mut runtime, &mut feed, 2, "fair", Some(12.0));
        assert_notification(&notes, "ExternalScalar:s", true, false);
        assert_signal_number_close(&runtime, "Expression:doubled", 24.0);
        assert_signal_number_close(&runtime, "EMA:smoothed", 11.0);
        assert_signal_number_close(&runtime, "LinearCombination:blend", 17.5);

        // Invalidation propagates to Expression and LinearCombination.
        let notes = apply_scalar(&mut runtime, &mut feed, 3, "fair", None);
        assert_notification(&notes, "ExternalScalar:s", false, true);
        assert_notification(&notes, "Expression:doubled", false, true);
        assert_notification(&notes, "LinearCombination:blend", false, true);
        assert!(!runtime.is_valid(&SignalId::from("Expression:doubled")));
        assert!(!runtime.is_valid(&SignalId::from("LinearCombination:blend")));

        // Recovery makes everything valid again.
        let notes = apply_scalar(&mut runtime, &mut feed, 4, "fair", Some(14.0));
        assert_notification(&notes, "ExternalScalar:s", true, true);
        assert!(runtime.is_valid(&SignalId::from("Expression:doubled")));
        assert!(runtime.is_valid(&SignalId::from("LinearCombination:blend")));
        assert_signal_number_close(&runtime, "Expression:doubled", 28.0);
    }

    #[test]
    fn external_scalar_rejects_blank_instrument_or_key() {
        let blank_key = SignalGraph::from_configs(
            &[signal_config(
                "ExternalScalar:bad",
                "ExternalScalar",
                vec![
                    ("instrument", Value::String("EXT.MODEL".to_owned())),
                    ("key", Value::String("   ".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        );
        assert!(matches!(
            blank_key,
            Err(BuildError::InvalidField { field, .. }) if field == "key"
        ));

        let blank_instrument = SignalGraph::from_configs(
            &[signal_config(
                "ExternalScalar:bad2",
                "ExternalScalar",
                vec![
                    ("instrument", Value::String("".to_owned())),
                    ("key", Value::String("alpha".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        );
        assert!(matches!(
            blank_instrument,
            Err(BuildError::InvalidField { field, .. }) if field == "instrument"
        ));
    }
}
