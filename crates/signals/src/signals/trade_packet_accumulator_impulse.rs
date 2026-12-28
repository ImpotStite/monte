//! `TradePacketAccumulatorImpulse` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `attr`: one of `count`, `quantity`, `signed_quantity`, `average_price`,
//!   `notional`, `buy_notional`, `sell_notional`, `min_price`, or
//!   `max_price`.
//!
//! Behavior:
//! - Subscribes to trade updates for `instrument`.
//! - Accumulates values within one market data packet.
//! - `count` emits the number of trades seen in the packet.
//! - `quantity` emits the sum of trade sizes.
//! - `signed_quantity` emits the sum of trade size multiplied by side sign.
//! - `average_price` emits the size-weighted average trade price in the packet.
//! - `notional` emits the sum of trade size multiplied by price;
//!   `buy_notional` and `sell_notional` sum it over buys and over sells.
//! - `min_price` and `max_price` emit the lowest and highest trade price in
//!   the packet. They are invalid until the packet's first trade, and again
//!   after it, since a packet without a trade has no price range.
//! - Every other attr starts valid at `0.0`.
//! - After the packet, resets its accumulator and value to `0.0`, or to
//!   invalid for `min_price` and `max_price`.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use monte_config::SignalConfig;
use monte_core::{InstrumentId, Side, SignalId};
use monte_feed::FeedTradeUpdate;

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
    required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TradePacketAccumulatorAttr {
    Count,
    Quantity,
    SignedQuantity,
    AveragePrice,
    Notional,
    BuyNotional,
    SellNotional,
    MinPrice,
    MaxPrice,
}

impl TradePacketAccumulatorAttr {
    /// Whether the attr has a value in a packet without a trade.
    fn valid_without_trades(self) -> bool {
        !matches!(self, Self::MinPrice | Self::MaxPrice)
    }
}

struct TradePacket {
    event_id: Option<u64>,
    trade_count: u64,
    signed_quantity: f64,
    total_quantity: f64,
    total_notional: f64,
    buy_notional: f64,
    sell_notional: f64,
    min_price: f64,
    max_price: f64,
}

impl Default for TradePacket {
    fn default() -> Self {
        Self {
            event_id: None,
            trade_count: 0,
            signed_quantity: 0.0,
            total_quantity: 0.0,
            total_notional: 0.0,
            buy_notional: 0.0,
            sell_notional: 0.0,
            min_price: f64::INFINITY,
            max_price: f64::NEG_INFINITY,
        }
    }
}

impl TradePacket {
    fn update(&mut self, id: u64, event: &FeedTradeUpdate) {
        if self.event_id == Some(id) {
            return;
        }
        self.event_id = Some(id);
        self.trade_count += 1;
        self.signed_quantity += side_sign(event.update.side) * event.update.size;
        self.total_quantity += event.update.size;
        let notional = event.update.price * event.update.size;
        self.total_notional += notional;
        match event.update.side {
            Side::Buy => self.buy_notional += notional,
            Side::Sell => self.sell_notional += notional,
        }
        self.min_price = self.min_price.min(event.update.price);
        self.max_price = self.max_price.max(event.update.price);
    }

    fn number(&self, attr: TradePacketAccumulatorAttr, price: f64) -> f64 {
        match attr {
            TradePacketAccumulatorAttr::Count => self.trade_count as f64,
            TradePacketAccumulatorAttr::Quantity => self.total_quantity,
            TradePacketAccumulatorAttr::SignedQuantity => self.signed_quantity,
            TradePacketAccumulatorAttr::AveragePrice => {
                if self.total_quantity == 0.0 {
                    price
                } else {
                    self.total_notional / self.total_quantity
                }
            }
            TradePacketAccumulatorAttr::Notional => self.total_notional,
            TradePacketAccumulatorAttr::BuyNotional => self.buy_notional,
            TradePacketAccumulatorAttr::SellNotional => self.sell_notional,
            TradePacketAccumulatorAttr::MinPrice => self.min_price,
            TradePacketAccumulatorAttr::MaxPrice => self.max_price,
        }
    }
}

struct TradePacketAccumulatorImpulseSignal {
    id: SignalId,
    trade_update_subscriptions: Vec<InstrumentId>,
    attr: TradePacketAccumulatorAttr,
    packet: Rc<RefCell<TradePacket>>,
    published: bool,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for TradePacketAccumulatorImpulseSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn trade_update_subscriptions(&self) -> &[InstrumentId] {
        &self.trade_update_subscriptions
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    /// The reset after a packet does nothing the second time.
    fn sees_every_event(&self) -> bool {
        false
    }

    fn on_trade_update(&mut self, ctx: &SignalContext, event: &FeedTradeUpdate) -> SignalUpdate {
        self.published = true;
        let next = {
            let mut packet = self.packet.borrow_mut();
            packet.update(ctx.feed_event_id, event);
            packet.number(self.attr, event.update.price)
        };
        self.set_number_and_validity(Some(next))
    }

    fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        if !self.published {
            return SignalUpdate::none();
        }
        self.published = false;
        {
            let mut packet = self.packet.borrow_mut();
            if packet.event_id.is_some() {
                *packet = TradePacket::default();
            }
        }
        self.set_number_and_validity(self.attr.valid_without_trades().then_some(0.0))
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for TradePacketAccumulatorImpulseSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

#[derive(Default)]
pub(crate) struct TradePacketFactory {
    packets: BTreeMap<InstrumentId, Rc<RefCell<TradePacket>>>,
}

impl crate::SignalFactory for TradePacketFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        let attr = match required_string_param(config, "attr")?.as_str() {
            "count" => TradePacketAccumulatorAttr::Count,
            "quantity" => TradePacketAccumulatorAttr::Quantity,
            "signed_quantity" => TradePacketAccumulatorAttr::SignedQuantity,
            "average_price" => TradePacketAccumulatorAttr::AveragePrice,
            "notional" => TradePacketAccumulatorAttr::Notional,
            "buy_notional" => TradePacketAccumulatorAttr::BuyNotional,
            "sell_notional" => TradePacketAccumulatorAttr::SellNotional,
            "min_price" => TradePacketAccumulatorAttr::MinPrice,
            "max_price" => TradePacketAccumulatorAttr::MaxPrice,
            other => {
                return Err(BuildError::InvalidField {
                    signal: config.id.clone(),
                    field: "attr".to_owned(),
                    message: format!(
                        "must be count, quantity, signed_quantity, average_price, notional, \
                     buy_notional, sell_notional, min_price, or max_price, got {other}"
                    ),
                });
            }
        };

        let instrument: InstrumentId = required_string_param(config, "instrument")?.into();
        Ok(Box::new(TradePacketAccumulatorImpulseSignal {
            id: required_id(config)?,
            packet: Rc::clone(self.packets.entry(instrument.clone()).or_default()),
            trade_update_subscriptions: vec![instrument],
            attr,
            published: false,
            value: SignalValue::default(),
            is_valid: attr.valid_without_trades(),
        }))
    }
}

fn side_sign(side: Side) -> f64 {
    match side {
        Side::Buy => 1.0,
        Side::Sell => -1.0,
    }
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
    fn factory_shares_packet_totals_only_within_an_instrument() {
        use crate::SignalFactory;

        let mut factory = TradePacketFactory::default();
        let outputs = [("EX.A", "quantity"), ("EX.A", "count"), ("EX.B", "count")].map(
            |(instrument, attr)| {
                factory
                    .build(&signal_config(
                        attr,
                        "TradePacketAccumulatorImpulse",
                        vec![
                            ("instrument", Value::from(instrument)),
                            ("attr", Value::from(attr)),
                        ],
                    ))
                    .unwrap()
            },
        );
        assert_eq!(factory.packets.len(), 2);
        let packet = &factory.packets[&InstrumentId::from("EX.A")];
        assert_eq!(Rc::strong_count(packet), 3);
        drop(outputs);
        assert_eq!(Rc::strong_count(packet), 1);
    }

    #[test]
    fn accumulates_trade_packet_values_until_after_packet_cleanup() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradePacketAccumulatorImpulse:count",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("count".to_owned())),
                    ],
                ),
                signal_config(
                    "TradePacketAccumulatorImpulse:quantity",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "TradePacketAccumulatorImpulse:signed_quantity",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "TradePacketAccumulatorImpulse:average_price",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("average_price".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:count");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:signed_quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:average_price");

        apply_trade(&mut runtime, 1, Side::Buy, 10.0, 2.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:count", 1.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 2.0);
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:signed_quantity",
            2.0,
        );
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:average_price",
            10.0,
        );

        apply_trade(&mut runtime, 1, Side::Sell, 20.0, 3.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:count", 2.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 5.0);
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:signed_quantity",
            -1.0,
        );
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:average_price",
            16.0,
        );

        let updates = runtime.on_after_packet();
        assert_notification(&updates, "TradePacketAccumulatorImpulse:count", true, false);
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:count");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:signed_quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:average_price");

        apply_trade(&mut runtime, 2, Side::Buy, 30.0, 4.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:count", 1.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 4.0);
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:signed_quantity",
            4.0,
        );
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:average_price",
            30.0,
        );
    }

    #[test]
    fn rejects_unknown_attr() {
        let err = SignalGraph::from_configs(
            &[signal_config(
                "TradePacketAccumulatorImpulse:bad",
                "TradePacketAccumulatorImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("price".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert!(format!("{err}").contains("must be count, quantity, signed_quantity"));
    }

    #[test]
    fn splits_notional_by_side_and_tracks_the_price_range() {
        let attrs = [
            "notional",
            "buy_notional",
            "sell_notional",
            "min_price",
            "max_price",
        ];
        let configs = attrs
            .iter()
            .map(|attr| {
                signal_config(
                    &format!("TradePacketAccumulatorImpulse:{attr}"),
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String((*attr).to_owned())),
                    ],
                )
            })
            .collect::<Vec<_>>();
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        let id = |attr: &str| format!("TradePacketAccumulatorImpulse:{attr}");

        assert_zero_and_valid(&runtime, &id("notional"));
        assert!(!runtime.is_valid(&SignalId::from(id("min_price").as_str())));
        assert!(!runtime.is_valid(&SignalId::from(id("max_price").as_str())));

        apply_trade(&mut runtime, 1, Side::Buy, 10.0, 2.0);
        apply_trade(&mut runtime, 1, Side::Sell, 20.0, 3.0);
        apply_trade(&mut runtime, 1, Side::Buy, 15.0, 1.0);
        assert_signal_number_close(&runtime, &id("notional"), 95.0);
        assert_signal_number_close(&runtime, &id("buy_notional"), 35.0);
        assert_signal_number_close(&runtime, &id("sell_notional"), 60.0);
        assert_signal_number_close(&runtime, &id("min_price"), 10.0);
        assert_signal_number_close(&runtime, &id("max_price"), 20.0);

        let updates = runtime.on_after_packet();
        assert_notification(&updates, &id("min_price"), false, true);
        assert_zero_and_valid(&runtime, &id("buy_notional"));
        assert!(!runtime.is_valid(&SignalId::from(id("min_price").as_str())));
        assert!(!runtime.is_valid(&SignalId::from(id("max_price").as_str())));

        // The next packet's range starts over.
        apply_trade(&mut runtime, 2, Side::Sell, 30.0, 1.0);
        assert_signal_number_close(&runtime, &id("min_price"), 30.0);
        assert_signal_number_close(&runtime, &id("max_price"), 30.0);
        assert_signal_number_close(&runtime, &id("buy_notional"), 0.0);
    }

    fn assert_zero_and_valid(runtime: &SignalGraph, id: &str) {
        assert!(runtime.is_valid(&SignalId::from(id)));
        assert_signal_number_close(runtime, id, 0.0);
    }

    fn apply_trade(
        runtime: &mut SignalGraph,
        timestamp_ns: u64,
        side: Side,
        price: f64,
        size: f64,
    ) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(timestamp_ns, side, price, size),
        ));
    }
}
