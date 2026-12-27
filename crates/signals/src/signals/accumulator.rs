//! `Accumulator` signal.
//!
//! Parameters:
//! - `input_signal`: numeric signal to add into the rolling accumulator.
//! - `snap_signal`: numeric signal that controls whether to add `input_signal`.
//! - `reset_signal`: optional numeric signal that controls whether to reset the
//!   accumulator to zero.
//!
//! Behavior:
//! - Starts valid at `0.0`.
//! - During the pre-reset end-of-packet phase, if `reset_signal` is present and
//!   nonzero, resets the rolling value to `0.0`.
//! - Otherwise, if `snap_signal` is nonzero, adds `input_signal` to the rolling
//!   value.
//! - By default, invalid dependencies count as zero. An invalid reset does
//!   not reset, an invalid snap skips addition, and an invalid input adds zero.
//! - With `invalid_as_zero=false`, an invalid required dependency invalidates
//!   the sum. Before the first addition it recovers when dependencies seed.
//!   After that it requires a reset. Overflow requires a reset in either mode.

use monte_config::SignalConfig;
use monte_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_bool_param, optional_signal_id_param, required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct AccumulatorSignal {
    id: SignalId,
    input_signal: Dependency,
    snap_signal: Dependency,
    reset_signal: Option<Dependency>,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
    invalid_as_zero: bool,
    has_accumulated: bool,
    corrupted: bool,
}

impl Signal for AccumulatorSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        true
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input_signal.resolve(ctx);
        self.snap_signal.resolve(ctx);
        if let Some(reset_signal) = &mut self.reset_signal {
            reset_signal.resolve(ctx);
        }
    }

    fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let reset = match &self.reset_signal {
            Some(signal) => match self.number(ctx, signal) {
                Some(value) => value != 0.0,
                None => return self.invalidate(),
            },
            None => false,
        };
        if reset {
            self.has_accumulated = false;
            self.corrupted = false;
            return self.set_number_and_validity(Some(0.0));
        }
        if self.corrupted {
            return SignalUpdate::none();
        }

        let Some(snap) = self.number(ctx, &self.snap_signal) else {
            return self.invalidate();
        };
        let mut next = self.value.as_f64().unwrap_or(0.0);
        if snap != 0.0 {
            let Some(input) = self.number(ctx, &self.input_signal) else {
                return self.invalidate();
            };
            next += input;
            if !next.is_finite() {
                self.corrupted = true;
                return self.set_number_and_validity(None);
            }
            self.has_accumulated = true;
        }
        self.set_number_and_validity(Some(next))
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl AccumulatorSignal {
    fn number(&self, ctx: &SignalContext, dependency: &Dependency) -> Option<f64> {
        ctx.valid_finite_number(dependency)
            .or(self.invalid_as_zero.then_some(0.0))
    }

    fn invalidate(&mut self) -> SignalUpdate {
        if self.has_accumulated {
            self.corrupted = true;
        }
        self.set_number_and_validity(None)
    }
}

impl MutableSignalState for AccumulatorSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_accumulator_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let input_signal = required_signal_id_param(config, "input_signal")?;
    let snap_signal = required_signal_id_param(config, "snap_signal")?;
    let reset_signal = optional_signal_id_param(config, "reset_signal")?;
    let mut dependencies = vec![input_signal.clone(), snap_signal.clone()];
    if let Some(reset_signal) = &reset_signal {
        dependencies.push(reset_signal.clone());
    }

    Ok(Box::new(AccumulatorSignal {
        id: required_id(config)?,
        input_signal: Dependency::new(input_signal),
        snap_signal: Dependency::new(snap_signal),
        reset_signal: reset_signal.map(Dependency::new),
        dependencies,
        value: SignalValue::default(),
        is_valid: true,
        invalid_as_zero: optional_bool_param(config, "invalid_as_zero", true)?,
        has_accumulated: false,
        corrupted: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, assert_signal_number_close, signal_config},
    };
    use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn accumulates_input_when_snap_is_nonzero_before_end_of_packet_reset() {
        let mut runtime = sample_runtime(7.0, 1.0, None);

        assert_signal_number_close(&runtime, "Accumulator:x", 0.0);

        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_signal_number_close(&runtime, "Accumulator:x", 7.0);

        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_signal_number_close(&runtime, "Accumulator:x", 14.0);
    }

    #[test]
    fn does_not_accumulate_when_snap_is_zero() {
        let mut runtime = sample_runtime(7.0, 0.0, None);

        let updates = runtime.on_before_end_of_packet();

        assert!(updates.is_empty());
        assert_signal_number_close(&runtime, "Accumulator:x", 0.0);
    }

    #[test]
    fn reset_signal_resets_to_zero() {
        let mut runtime = SignalGraph::from_configs(
            &[
                constant("Constant:input", 7.0),
                constant("Constant:snap", 1.0),
                signal_config(
                    "TradeAttrImpulse:reset",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Accumulator:x",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                        (
                            "reset_signal",
                            Value::String("TradeAttrImpulse:reset".to_owned()),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        runtime.on_before_end_of_packet();
        assert_signal_number_close(&runtime, "Accumulator:x", 7.0);

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, monte_core::Side::Buy, 1.0, 1.0),
        ));
        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_signal_number_close(&runtime, "Accumulator:x", 0.0);
    }

    #[test]
    fn reset_signal_can_be_null_or_missing() {
        SignalGraph::from_configs(
            &[
                constant("Constant:input", 1.0),
                constant("Constant:snap", 1.0),
                signal_config(
                    "Accumulator:null_reset",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                        ("reset_signal", Value::Null),
                    ],
                ),
                signal_config(
                    "Accumulator:missing_reset",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
    }

    #[test]
    fn updates_downstream_dependencies_from_before_end_of_packet() {
        let mut runtime = SignalGraph::from_configs(
            &[
                constant("Constant:input", 7.0),
                constant("Constant:snap", 1.0),
                signal_config(
                    "Accumulator:x",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                    ],
                ),
                signal_config(
                    "LinearCombination:dependent",
                    "LinearCombination",
                    vec![
                        ("weights", Value::Array(vec![Value::from(2.0)])),
                        (
                            "signals",
                            Value::Array(vec![Value::String("Accumulator:x".to_owned())]),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_notification(&updates, "LinearCombination:dependent", true, false);
        assert_signal_number_close(&runtime, "LinearCombination:dependent", 14.0);
    }

    #[test]
    fn rejects_unknown_snap_dependency() {
        let err = SignalGraph::from_configs(
            &[
                constant("Constant:input", 1.0),
                signal_config(
                    "Accumulator:x",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:missing".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert!(format!("{err}").contains("unknown"));
    }

    #[test]
    fn overflow_stays_invalid_until_reset_even_with_invalid_as_zero() {
        let impulse = |id, instrument: &str| {
            signal_config(
                id,
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::from(instrument)),
                    ("attr", Value::from("quantity")),
                ],
            )
        };
        let mut runtime = SignalGraph::from_configs(
            &[
                constant("Constant:input", 1e308),
                impulse("TradeAttrImpulse:snap", "EX.A"),
                impulse("TradeAttrImpulse:reset", "EX.R"),
                signal_config(
                    "Accumulator:x",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::from("Constant:input")),
                        ("snap_signal", Value::from("TradeAttrImpulse:snap")),
                        ("reset_signal", Value::from("TradeAttrImpulse:reset")),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let id = SignalId::from("Accumulator:x");
        let mut snap = Feed::new("EX.A");
        let mut reset = Feed::new("EX.R");
        runtime.apply_feed_subscriptions(&mut snap);
        runtime.apply_feed_subscriptions(&mut reset);
        let packet = |runtime: &mut SignalGraph, feed: &Feed, ts| {
            runtime.on_trade_update(&FeedTradeUpdate::new(
                feed,
                TradeUpdate::new(ts, monte_core::Side::Buy, 1.0, 1.0),
            ));
            runtime.on_before_end_of_packet();
            runtime.on_after_packet();
        };

        packet(&mut runtime, &snap, 1);
        assert_signal_number_close(&runtime, "Accumulator:x", 1e308);
        packet(&mut runtime, &snap, 2);
        assert!(!runtime.is_valid(&id));

        // A quiet packet must not restore the last finite value.
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&id));

        packet(&mut runtime, &reset, 4);
        assert!(runtime.is_valid(&id));
        assert_signal_number_close(&runtime, "Accumulator:x", 0.0);
        packet(&mut runtime, &snap, 5);
        assert_signal_number_close(&runtime, "Accumulator:x", 1e308);
    }

    #[test]
    fn nan_snap_or_reset_invalidates_strict_accumulator() {
        #[derive(Clone, Debug)]
        struct FixedSignal {
            id: SignalId,
            value: f64,
        }

        impl Signal for FixedSignal {
            fn id(&self) -> &SignalId {
                &self.id
            }

            fn dependencies(&self) -> &[SignalId] {
                &[]
            }

            fn value(&self) -> SignalValue {
                SignalValue::Number(self.value)
            }

            fn is_valid(&self) -> bool {
                true
            }
        }

        let mut registry = SignalRegistry::with_builtins();
        registry.register("TestNaN", |config| {
            Ok(Box::new(FixedSignal {
                id: required_id(config)?,
                value: f64::NAN,
            }))
        });

        let mut runtime = SignalGraph::from_configs(
            &[
                constant("Constant:input", 7.0),
                signal_config("TestNaN:snap", "TestNaN", vec![]),
                signal_config(
                    "Accumulator:nan_snap",
                    "Accumulator",
                    vec![
                        ("invalid_as_zero", Value::Bool(false)),
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("TestNaN:snap".to_owned())),
                    ],
                ),
                constant("Constant:snap", 1.0),
                signal_config("TestNaN:reset", "TestNaN", vec![]),
                signal_config(
                    "Accumulator:nan_reset",
                    "Accumulator",
                    vec![
                        ("invalid_as_zero", Value::Bool(false)),
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                        ("reset_signal", Value::String("TestNaN:reset".to_owned())),
                    ],
                ),
            ],
            &registry,
        )
        .unwrap();

        runtime.on_before_end_of_packet();
        assert!(!runtime.is_valid(&SignalId::from("Accumulator:nan_snap")));
        assert!(!runtime.is_valid(&SignalId::from("Accumulator:nan_reset")));
    }

    #[test]
    fn invalid_input_counts_as_zero_even_on_the_first_snap() {
        for mut params in [vec![], vec![("invalid_as_zero", Value::Bool(true))]] {
            params.extend([
                ("input_signal", Value::from("Invalid:x")),
                ("snap_signal", Value::from("Constant:snap")),
            ]);
            let mut runtime = SignalGraph::from_configs(
                &[
                    signal_config("Invalid:x", "Invalid", vec![]),
                    constant("Constant:snap", 1.0),
                    signal_config("Accumulator:x", "Accumulator", params),
                ],
                &SignalRegistry::with_builtins(),
            )
            .unwrap();
            runtime.on_before_end_of_packet();
            assert!(runtime.is_valid(&SignalId::from("Accumulator:x")));
            assert_signal_number_close(&runtime, "Accumulator:x", 0.0);
        }
    }

    #[test]
    fn invalidated_accumulator_stays_invalid_across_quiet_and_snap_packets_until_reset() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:m",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "TradeAttrImpulse:snap",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "TradeAttrImpulse:reset",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.R".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Accumulator:no_reset",
                    "Accumulator",
                    vec![
                        ("invalid_as_zero", Value::Bool(false)),
                        ("input_signal", Value::String("Midpoint:m".to_owned())),
                        (
                            "snap_signal",
                            Value::String("TradeAttrImpulse:snap".to_owned()),
                        ),
                    ],
                ),
                signal_config(
                    "Accumulator:with_reset",
                    "Accumulator",
                    vec![
                        ("invalid_as_zero", Value::Bool(false)),
                        ("input_signal", Value::String("Midpoint:m".to_owned())),
                        (
                            "snap_signal",
                            Value::String("TradeAttrImpulse:snap".to_owned()),
                        ),
                        (
                            "reset_signal",
                            Value::String("TradeAttrImpulse:reset".to_owned()),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let no_reset = SignalId::from("Accumulator:no_reset");
        let with_reset = SignalId::from("Accumulator:with_reset");

        // Packet 1: accumulate 10.0 on both accumulators.
        let mut feed = Feed::from_levels(
            "EX.A",
            vec![monte_feed::FeedBookLevel::aggregate(9.5, 1.0)],
            vec![monte_feed::FeedBookLevel::aggregate(10.5, 1.0)],
        );
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_book_update(&monte_feed::FeedBookUpdate::synthetic(&feed, 1));
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, monte_core::Side::Buy, 10.0, 1.0),
        ));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "Accumulator:no_reset", 10.0);
        assert_signal_number_close(&runtime, "Accumulator:with_reset", 10.0);

        // Packet 2: book clears (Midpoint invalid) while snap fires -> both invalidate.
        let mut empty = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut empty);
        runtime.on_book_update(&monte_feed::FeedBookUpdate::synthetic(&empty, 2));
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &empty,
            TradeUpdate::new(2, monte_core::Side::Buy, 10.0, 1.0),
        ));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&no_reset));
        assert!(!runtime.is_valid(&with_reset));

        // Packet 3: quiet packet (snap == 0, no reset) must not resurrect stale 10.0.
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&no_reset));
        assert!(!runtime.is_valid(&with_reset));

        // Packet 4: valid snap without reset must stay invalid rather than skipping packet 2.
        runtime.on_book_update(&monte_feed::FeedBookUpdate::synthetic(&feed, 4));
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(4, monte_core::Side::Buy, 10.0, 1.0),
        ));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&no_reset));
        assert!(!runtime.is_valid(&with_reset));

        // Packet 5: reset signal recovers with_reset to 0.0 while no_reset stays invalid.
        let mut reset_feed = Feed::new("EX.R");
        runtime.apply_feed_subscriptions(&mut reset_feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &reset_feed,
            TradeUpdate::new(5, monte_core::Side::Buy, 1.0, 1.0),
        ));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&no_reset));
        assert!(runtime.is_valid(&with_reset));
        assert_signal_number_close(&runtime, "Accumulator:with_reset", 0.0);

        // Packet 6: after reset, with_reset accumulates cleanly again.
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(6, monte_core::Side::Buy, 10.0, 1.0),
        ));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "Accumulator:with_reset", 10.0);
    }

    #[test]
    fn unseeded_startup_dependencies_recover_until_first_accumulation() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:ofi",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("band_bps", Value::from(0.0)),
                        ("unit", Value::String("base".to_owned())),
                    ],
                ),
                signal_config(
                    "Accumulator:ofi_sum",
                    "Accumulator",
                    vec![
                        ("invalid_as_zero", Value::Bool(false)),
                        (
                            "input_signal",
                            Value::String("PassiveOFIImpulse:ofi".to_owned()),
                        ),
                        (
                            "snap_signal",
                            Value::String("PassiveOFIImpulse:ofi".to_owned()),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let acc = SignalId::from("Accumulator:ofi_sum");

        // Packet 0: PassiveOFIImpulse is unseeded (invalid) before first book snapshot.
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&acc));

        // Packet 1: snapshot seeds PassiveOFIImpulse to valid 0.0 -> accumulator recovers cleanly.
        let mut feed = Feed::from_levels(
            "EX.A",
            vec![monte_feed::FeedBookLevel::aggregate(100.0, 10.0)],
            vec![monte_feed::FeedBookLevel::aggregate(101.0, 10.0)],
        );
        runtime.apply_feed_subscriptions(&mut feed);
        runtime
            .on_multi_level_book_update(&monte_feed::FeedMultiLevelBookUpdate::snapshot(&feed, 1));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(runtime.is_valid(&acc));
        assert_signal_number_close(&runtime, "Accumulator:ofi_sum", 0.0);

        // Packet 2: valid book delta accumulates +5.0.
        let upd_add = monte_feed::BookUpdate::new(2, monte_core::Side::Buy, 100.0, 10.0, 15.0);
        feed.apply_book_update(&upd_add);
        runtime.on_book_update(&monte_feed::FeedBookUpdate::new(&feed, upd_add));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert_signal_number_close(&runtime, "Accumulator:ofi_sum", 5.0);

        // Packet 3: book disconnects mid-run -> PassiveOFIImpulse invalid -> latches corrupted.
        let mut empty = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut empty);
        let upd_clear = monte_feed::BookUpdate::new(3, monte_core::Side::Buy, 100.0, 15.0, 0.0);
        runtime.on_book_update(&monte_feed::FeedBookUpdate::new(&empty, upd_clear));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&acc));

        // Packet 4: re-seeding without reset_signal must stay invalid (no stale 5.0 resurrection).
        runtime
            .on_multi_level_book_update(&monte_feed::FeedMultiLevelBookUpdate::snapshot(&feed, 4));
        runtime.on_before_end_of_packet();
        runtime.on_after_packet();
        assert!(!runtime.is_valid(&acc));
    }

    fn sample_runtime(input: f64, snap: f64, reset: Option<f64>) -> SignalGraph {
        let mut accumulator_params = vec![
            ("input_signal", Value::String("Constant:input".to_owned())),
            ("snap_signal", Value::String("Constant:snap".to_owned())),
        ];
        if reset.is_some() {
            accumulator_params.push(("reset_signal", Value::String("Constant:reset".to_owned())));
        }

        SignalGraph::from_configs(
            &[
                constant("Constant:input", input),
                constant("Constant:snap", snap),
                constant("Constant:reset", reset.unwrap_or(0.0)),
                signal_config("Accumulator:x", "Accumulator", accumulator_params),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn constant(id: &str, value: f64) -> SignalConfig {
        signal_config(id, "Constant", vec![("value", Value::from(value))])
    }
}
