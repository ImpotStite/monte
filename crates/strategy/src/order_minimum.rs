//! Telling an operator when an Actor's configured order is worth less than its
//! venue's minimum.
//!
//! An Actor drops an order worth less than the venue's minimum value
//! ([`OrderSizeRules::meets_minimum`]) rather than send one the venue would
//! refuse. That is right per order, but a configured size can fall under the
//! minimum for good when the price drops, and then the Actor quotes nothing
//! with no error. These notices say so once when it happens and once when it
//! ends.

use crate::ActorSlot;
use monte_actors::OrderSizeRules;
use monte_core::{ActorId, InstrumentId, SignalId};
use monte_signals::{SignalSnapshot, SignalValue};
use std::collections::BTreeMap;

/// An Actor's configured order crossed its venue's minimum order value.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderMinimumNotice {
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    /// The Actor's configured order quantity.
    pub quantity: f64,
    /// The price the order was valued at.
    pub price: f64,
    /// The venue's minimum order value, in quote.
    pub min_notional: f64,
    /// Whether the order is now worth less than the minimum.
    pub below: bool,
}

impl OrderMinimumNotice {
    pub fn message(&self) -> String {
        let value = self.quantity * self.price;
        if self.below {
            format!(
                "{}: an order of {} {} at {} is worth {:.4}, under the venue's minimum of {}; \
                 the Actor sends no order until the price rises or its quantity is raised",
                self.actor_id, self.quantity, self.instrument, self.price, value, self.min_notional
            )
        } else {
            format!(
                "{}: an order of {} {} at {} is worth {:.4}, at least the venue's minimum of {} again",
                self.actor_id, self.quantity, self.instrument, self.price, value, self.min_notional
            )
        }
    }
}

/// How far under its fair value an order is valued: about where a bid rests,
/// since a bid is the side of a quote that is worth the least.
const BID_MARGIN: f64 = 0.01;
/// The headroom over the minimum an order needs to count as worth it again,
/// so a price sitting at the minimum does not report a crossing every cycle.
const RECOVERY_MARGIN: f64 = 0.01;

/// Whether an order of `quantity` valued at `price` is worth less than
/// `rules`' minimum, given whether it was last time: a below order counts as
/// recovered only with [`RECOVERY_MARGIN`] to spare. `None` when there is
/// nothing to value.
fn below_minimum(
    rules: &OrderSizeRules,
    quantity: f64,
    price: f64,
    was_below: bool,
) -> Option<bool> {
    if !(price.is_finite() && price > 0.0) {
        return None;
    }
    let value = quantity * price;
    Some(if was_below {
        value < rules.min_notional * (1.0 + RECOVERY_MARGIN)
    } else {
        value < rules.min_notional
    })
}

fn valid_number(fair_values: &BTreeMap<SignalId, SignalSnapshot>, id: &SignalId) -> Option<f64> {
    match fair_values.get(id) {
        Some(SignalSnapshot {
            value: SignalValue::Number(value),
            is_valid: true,
        }) => Some(*value),
        _ => None,
    }
}

/// A notice for each Actor whose configured order crossed the minimum.
/// Use the PnL mark on Aftermath. Elsewhere estimate a resting bid at
/// [`BID_MARGIN`] below the lower of fair value and bid-side fair value.
/// Without a valid price the Actor keeps its last state.
pub(crate) fn order_minimum_notices(
    actors: &mut [ActorSlot],
    fair_values: &BTreeMap<SignalId, SignalSnapshot>,
) -> Vec<OrderMinimumNotice> {
    let mut notices = Vec::new();
    for slot in actors {
        // The cheap tests first: most venues set no minimum.
        if !(slot.order_rules.min_notional > 0.0 && slot.order_quantity > 0.0) {
            continue;
        }
        let price = if let Some(mark) = slot.minimum_mark {
            mark
        } else {
            let Some(fair_value) = valid_number(fair_values, &slot.valuation) else {
                continue;
            };
            let bid_fair_value = slot
                .bid_valuation
                .as_ref()
                .and_then(|id| valid_number(fair_values, id))
                .unwrap_or(fair_value);
            fair_value.min(bid_fair_value) * (1.0 - BID_MARGIN)
        };
        let Some(below) = below_minimum(
            &slot.order_rules,
            slot.order_quantity,
            price,
            slot.below_minimum,
        ) else {
            continue;
        };
        if below != slot.below_minimum {
            slot.below_minimum = below;
            notices.push(OrderMinimumNotice {
                actor_id: slot.actor.id().clone(),
                instrument: slot.instrument.clone(),
                quantity: slot.order_quantity,
                price,
                min_notional: slot.order_rules.min_notional,
                below,
            });
        }
    }
    notices
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN_10: OrderSizeRules = OrderSizeRules {
        size_units: None,
        min_notional: 10.0,
        min_quantity: 0.0,
    };

    #[test]
    fn a_minimum_is_crossed_by_the_order_value_and_recovered_with_headroom() {
        // 1,000 units against a 10 minimum: 11 at 0.011, 9 at 0.009.
        assert_eq!(below_minimum(&MIN_10, 1_000.0, 0.011, false), Some(false));
        assert_eq!(below_minimum(&MIN_10, 1_000.0, 0.009, false), Some(true));
        // Back at exactly the minimum is not yet recovered; 1% over is.
        assert_eq!(below_minimum(&MIN_10, 1_000.0, 0.010, true), Some(true));
        assert_eq!(below_minimum(&MIN_10, 1_000.0, 0.0101, true), Some(false));
        assert_eq!(below_minimum(&MIN_10, 1_000.0, f64::NAN, false), None);
    }

    struct Idle(ActorId);

    impl monte_actors::Actor for Idle {
        fn id(&self) -> &ActorId {
            &self.0
        }
        fn on_signal_update(
            &self,
            _ctx: &monte_actors::ActorContext,
        ) -> Vec<monte_actors::OrderIntent> {
            Vec::new()
        }
        fn on_signal_valid_update(
            &self,
            _ctx: &monte_actors::ActorContext,
        ) -> Vec<monte_actors::OrderIntent> {
            Vec::new()
        }
    }

    #[test]
    fn an_actor_is_reported_once_when_its_order_falls_under_the_minimum_and_once_when_it_recovers()
    {
        let fair_value = SignalId::from("PriceForNotional:fv");
        let bid_fair_value = SignalId::from("PriceForNotional:bid");
        let slot = |id: &str| {
            ActorSlot::new(
                Box::new(Idle(ActorId::from(id))),
                fair_value.clone(),
                "VENUE.BASEQUOTE",
                0.000_001,
            )
            .with_order_rules(MIN_10)
            .with_order_quantity(1_000.0)
        };
        let at = |price: f64, is_valid: bool| {
            BTreeMap::from([(
                fair_value.clone(),
                SignalSnapshot {
                    value: SignalValue::Number(price),
                    is_valid,
                },
            )])
        };
        let mut actors = vec![slot("Quoter:q1")];

        assert!(order_minimum_notices(&mut actors, &at(0.0110, true)).is_empty());
        // Worth 10.1 at fair value, but a bid 1% under it is worth 9.999:
        // reported, since the Actor drops that bid.
        let notices = order_minimum_notices(&mut actors, &at(0.0101, true));
        assert_eq!(notices.len(), 1);
        assert!(notices[0].below);
        assert!(order_minimum_notices(&mut actors, &at(0.0100, true)).is_empty());
        // An invalid fair value says nothing either way.
        assert!(order_minimum_notices(&mut actors, &at(0.0200, false)).is_empty());
        // Hysteresis: 10.098 at the bid is over the minimum but not by 1%.
        assert!(order_minimum_notices(&mut actors, &at(0.0102, true)).is_empty());
        let notices = order_minimum_notices(&mut actors, &at(0.0103, true));
        assert_eq!(notices.len(), 1);
        assert!(!notices[0].below);

        // A lower bid-side fair value is where the bid rests.
        let mut sided =
            vec![slot("Quoter:q2").with_side_valuations(Some(bid_fair_value.clone()), None)];
        let mut values = at(0.0110, true);
        values.insert(
            bid_fair_value.clone(),
            SignalSnapshot {
                value: SignalValue::Number(0.0095),
                is_valid: true,
            },
        );
        assert!(order_minimum_notices(&mut sided, &values)[0].below);

        // An Actor with no configured quantity is never reported.
        let mut no_quantity = vec![
            ActorSlot::new(
                Box::new(Idle(ActorId::from("Quoter:q3"))),
                fair_value.clone(),
                "VENUE.BASEQUOTE",
                0.000_001,
            )
            .with_order_rules(MIN_10),
        ];
        assert!(order_minimum_notices(&mut no_quantity, &at(0.0001, true)).is_empty());
    }

    #[test]
    fn the_message_names_the_order_value_and_the_minimum() {
        let notice = OrderMinimumNotice {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("VENUE.BASEQUOTE"),
            quantity: 1_000.0,
            price: 0.009,
            min_notional: 10.0,
            below: true,
        };
        assert_eq!(
            notice.message(),
            "Quoter:q1: an order of 1000 VENUE.BASEQUOTE at 0.009 is worth 9.0000, under the venue's \
             minimum of 10; the Actor sends no order until the price rises or its quantity is raised"
        );
        let back = OrderMinimumNotice {
            below: false,
            price: 0.011,
            ..notice
        };
        assert_eq!(
            back.message(),
            "Quoter:q1: an order of 1000 VENUE.BASEQUOTE at 0.011 is worth 11.0000, at least the \
             venue's minimum of 10 again"
        );
    }
}
