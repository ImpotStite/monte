//! When a strategy in `ReducePosition` has nothing left to reduce, which
//! moves it to `Stopped`.

use crate::StrategyRuntime;
use monte_actors::{OrderSizeRules, StrategyMode};
use monte_core::InstrumentId;
use std::collections::BTreeMap;

impl StrategyRuntime {
    /// Move `ReducePosition` to `Stopped` once it is flat and no order can
    /// still fill, so a late fill never moves a strategy in `Stopped` mode
    /// off flat. A venue reversing an earlier fill still can, which returns the
    /// strategy to `ReducePosition`. `marks` are the PnL marks, which value a leftover position
    /// against the venue's minimum order value.
    pub(crate) fn stop_reduce_position_when_flat(
        &mut self,
        has_open_orders: bool,
        marks: Option<&BTreeMap<InstrumentId, f64>>,
    ) {
        if self.state.mode != StrategyMode::ReducePosition || has_open_orders {
            return;
        }
        let Some(marks) = marks else {
            return;
        };
        if let Some(leftovers) = self.untradable_leftovers(marks) {
            let reason = if leftovers.is_empty() {
                "flat in ReducePosition".to_owned()
            } else {
                format!("flat in ReducePosition: {}", leftovers.join("; "))
            };
            self.state.stop_when_flat(reason);
        }
    }

    /// `None` unless no instrument has a position a reducing order could
    /// trade: each is 0, or less than one step of the venue's size grid, or
    /// worth less than its minimum order at its PnL mark. A position on an
    /// instrument with no mark is never flat. Otherwise each nonzero
    /// leftover, described for the mode change, so a strategy that stops
    /// with a position says why.
    pub(crate) fn untradable_leftovers(
        &self,
        marks: &BTreeMap<InstrumentId, f64>,
    ) -> Option<Vec<String>> {
        let mut leftovers = Vec::new();
        for (instrument, &position) in self.positions_by_instrument() {
            if position == 0.0 {
                continue;
            }
            let rules = self.order_rules_for_instrument(instrument);
            let quantity = rules.on_grid(position.abs());
            if quantity <= 0.0 {
                let step = rules.size_units.map_or(0.0, |units| 1.0 / units);
                leftovers.push(format!(
                    "{instrument} position {position} is under one size step ({step})"
                ));
                continue;
            }
            let mark = *marks.get(instrument)?;
            if rules.meets_minimum(quantity, mark) {
                return None;
            }
            leftovers.push(format!(
                "{instrument} position {position} is worth {:.2} at {mark}, under the \
                 minimum order ({})",
                quantity * mark,
                minimum(&rules),
            ));
        }
        Some(leftovers)
    }

    /// The size rules of the Actor on `instrument` that can trade the least:
    /// they differ where only resting orders must meet the venue's minimum
    /// value.
    fn order_rules_for_instrument(&self, instrument: &InstrumentId) -> OrderSizeRules {
        self.actors()
            .iter()
            .filter(|slot| &slot.instrument == instrument)
            .map(|slot| slot.order_rules)
            .min_by(|a, b| a.min_notional.total_cmp(&b.min_notional))
            .unwrap_or_default()
    }
}

/// The venue's minimum order, as its nonzero limits.
fn minimum(rules: &OrderSizeRules) -> String {
    let mut limits = Vec::new();
    if rules.min_quantity > 0.0 {
        limits.push(format!("quantity {}", rules.min_quantity));
    }
    if rules.min_notional > 0.0 {
        limits.push(format!("value {}", rules.min_notional));
    }
    if limits.is_empty() {
        limits.push("one size step".to_owned());
    }
    limits.join(" and ")
}
