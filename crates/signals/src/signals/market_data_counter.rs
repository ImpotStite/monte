//! `MarketDataCounter` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `mode`: `packets` or `updates`.
//!
//! Behavior:
//! - Subscribes to book and trade updates for `instrument`.
//! - Starts valid at integer `0`.
//! - `updates` increments on every subscribed source book update or trade
//!   callback.
//! - `packets` increments only on the first subscribed source book update or
//!   trade callback within a market data packet. The per-packet flag resets
//!   during after-packet cleanup.
//! - Synthetic book callbacks are ignored because they refresh local
//!   book-derived signals after trade cleaning; they are not source market data
//!   updates.

use monte_config::SignalConfig;
use monte_core::{InstrumentId, SignalId};
use monte_feed::{FeedBookUpdate, FeedMultiLevelBookUpdate, FeedTradeUpdate};

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, ValueType, required_id,
    required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MarketDataCounterMode {
    Packets,
    Updates,
}

#[derive(Clone, Debug)]
struct MarketDataCounterSignal {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    trade_update_subscriptions: Vec<InstrumentId>,
    mode: MarketDataCounterMode,
    count: i128,
    counted_current_packet: bool,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl Signal for MarketDataCounterSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn trade_update_subscriptions(&self) -> &[InstrumentId] {
        &self.trade_update_subscriptions
    }

    fn after_packet_subscribed(&self) -> bool {
        self.mode == MarketDataCounterMode::Packets
    }

    /// The reset after a packet does nothing the second time.
    fn sees_every_event(&self) -> bool {
        false
    }

    fn on_book_update(&mut self, _ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        if event.is_synthetic {
            return SignalUpdate::none();
        }
        self.increment_for_callback()
    }

    fn on_multi_level_book_update(
        &mut self,
        _ctx: &SignalContext,
        _event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.increment_for_callback()
    }

    fn on_trade_update(&mut self, _ctx: &SignalContext, _event: &FeedTradeUpdate) -> SignalUpdate {
        self.increment_for_callback()
    }

    fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.counted_current_packet = false;
        SignalUpdate::none()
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

impl MarketDataCounterSignal {
    fn increment_for_callback(&mut self) -> SignalUpdate {
        match self.mode {
            MarketDataCounterMode::Updates => self.increment(),
            MarketDataCounterMode::Packets => {
                if self.counted_current_packet {
                    SignalUpdate::none()
                } else {
                    self.counted_current_packet = true;
                    self.increment()
                }
            }
        }
    }

    fn increment(&mut self) -> SignalUpdate {
        self.count += 1;
        self.set_value_and_validity(Some(SignalValue::Integer(self.count)))
    }
}

impl MutableSignalState for MarketDataCounterSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_market_data_counter_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let mode = match required_string_param(config, "mode")?.as_str() {
        "packets" => MarketDataCounterMode::Packets,
        "updates" => MarketDataCounterMode::Updates,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "mode".to_owned(),
                message: format!("must be packets or updates, got {other}"),
            });
        }
    };
    let instrument: InstrumentId = required_string_param(config, "instrument")?.into();

    Ok(Box::new(MarketDataCounterSignal {
        id: required_id(config)?,
        book_update_subscriptions: vec![instrument.clone()],
        trade_update_subscriptions: vec![instrument],
        mode,
        count: 0,
        counted_current_packet: false,
        value: SignalValue::Integer(0),
        is_valid: true,
        dependencies: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{apply_book, assert_notification, signal_config},
    };
    use monte_core::Side;
    use monte_feed::{Feed, FeedBookUpdate, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn market_data_counter_counts_updates_and_packets() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "MarketDataCounter:packets",
                    "MarketDataCounter",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("mode", Value::String("packets".to_owned())),
                    ],
                ),
                signal_config(
                    "MarketDataCounter:updates",
                    "MarketDataCounter",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("mode", Value::String("updates".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        for id in ["MarketDataCounter:packets", "MarketDataCounter:updates"] {
            assert!(runtime.is_valid(&SignalId::from(id)));
            assert_eq!(
                runtime.signal_value(&SignalId::from(id)),
                Some(SignalValue::Integer(0))
            );
        }

        let updates = apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_notification(&updates, "MarketDataCounter:packets", true, false);
        assert_notification(&updates, "MarketDataCounter:updates", true, false);
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:packets")),
            Some(SignalValue::Integer(1))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:updates")),
            Some(SignalValue::Integer(1))
        );

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        let updates = runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, Side::Buy, 10.25, 7.5),
        ));
        assert!(
            updates
                .iter()
                .all(|notification| notification.id != SignalId::from("MarketDataCounter:packets"))
        );
        assert_notification(&updates, "MarketDataCounter:updates", true, false);
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:packets")),
            Some(SignalValue::Integer(1))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:updates")),
            Some(SignalValue::Integer(2))
        );

        assert!(runtime.on_after_packet().is_empty());
        let updates = apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_notification(&updates, "MarketDataCounter:packets", true, false);
        assert_notification(&updates, "MarketDataCounter:updates", true, false);
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:packets")),
            Some(SignalValue::Integer(2))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:updates")),
            Some(SignalValue::Integer(3))
        );
    }

    #[test]
    fn market_data_counter_ignores_synthetic_book_updates() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "MarketDataCounter:packets",
                    "MarketDataCounter",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("mode", Value::String("packets".to_owned())),
                    ],
                ),
                signal_config(
                    "MarketDataCounter:updates",
                    "MarketDataCounter",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("mode", Value::String("updates".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);

        let updates = runtime.on_book_update(&FeedBookUpdate::synthetic(&feed, 1));

        assert!(updates.is_empty());
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:packets")),
            Some(SignalValue::Integer(0))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:updates")),
            Some(SignalValue::Integer(0))
        );
    }

    #[test]
    fn market_data_counter_ignores_other_instruments() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "MarketDataCounter:updates",
                "MarketDataCounter",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("mode", Value::String("updates".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book(&mut runtime, "EX.B", 10.0, 12.0);

        assert_eq!(
            runtime.signal_value(&SignalId::from("MarketDataCounter:updates")),
            Some(SignalValue::Integer(0))
        );
    }

    #[test]
    fn market_data_counter_rejects_unknown_mode() {
        let error = SignalGraph::from_configs(
            &[signal_config(
                "MarketDataCounter:bad",
                "MarketDataCounter",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("mode", Value::String("events".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::InvalidField {
                signal: Some(SignalId::from("MarketDataCounter:bad")),
                field: "mode".to_owned(),
                message: "must be packets or updates, got events".to_owned(),
            }
        );
    }
}
