//! Renames Signals throughout a strategy.

use crate::{ActorConfig, EdgeConfig, PriceSignalConfig, StrategyConfig};
use monte_core::SignalId;
use serde_json::Value;
use std::collections::BTreeMap;

impl StrategyConfig {
    /// Give each Signal in `renames` its new ID, where it is defined and
    /// everywhere the strategy refers to it.
    ///
    /// `reads` says whether the first Signal takes the second as an input. A
    /// param can also hold plain text that matches an ID, such as the `key` of
    /// an `ExternalScalar`, which must stay as it is.
    pub fn rename_signals(
        &mut self,
        renames: &BTreeMap<SignalId, SignalId>,
        reads: impl Fn(&SignalId, &SignalId) -> bool,
    ) {
        let rename = |id: &mut SignalId| {
            if let Some(new) = renames.get(id) {
                *id = new.clone();
            }
        };
        for signal in &mut self.signals {
            let Some(id) = &mut signal.id else {
                continue;
            };
            let new_input = |input: &SignalId| renames.get(input).filter(|_| reads(id, input));
            for value in signal.params.values_mut() {
                rename_inputs(value, &new_input);
            }
            rename(id);
        }
        for actor in &mut self.actors {
            let (valuation, sides, edge) = match actor {
                ActorConfig::Quoter(c) => (
                    &mut c.valuation,
                    [&mut c.bid_valuation, &mut c.ask_valuation],
                    &mut c.baseline_edge_bps,
                ),
                ActorConfig::Aggressor(c) => (
                    &mut c.valuation,
                    [&mut c.bid_valuation, &mut c.ask_valuation],
                    &mut c.baseline_edge_bps,
                ),
            };
            rename(valuation);
            sides.into_iter().flatten().for_each(rename);
            if let EdgeConfig::Signal(id) = edge {
                rename(id);
            }
        }
        for prices in [&mut self.pnl_mark_signal, &mut self.order_reference_price] {
            match prices {
                Some(PriceSignalConfig::Single(id)) => rename(id),
                Some(PriceSignalConfig::ByInstrument(ids)) => ids.values_mut().for_each(rename),
                None => {}
            }
        }
    }
}

/// A Signal's params name its inputs by ID, at any depth.
fn rename_inputs<'a>(value: &mut Value, new_input: &impl Fn(&SignalId) -> Option<&'a SignalId>) {
    match value {
        Value::String(id) => {
            if let Some(new) = new_input(&SignalId::from(id.as_str())) {
                *id = new.to_string();
            }
        }
        Value::Array(values) => {
            for value in values {
                rename_inputs(value, new_input);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                rename_inputs(value, new_input);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn renames_every_reference_but_not_matching_text() {
        let config = |id: &str| -> StrategyConfig {
            serde_json::from_value(json!({
                "signals": [
                    {"id": "Midpoint:m", "type": "Midpoint", "instrument": "KURU2.MONUSDC"},
                    {"id": id, "type": "TimeLag", "input": "Midpoint:m"},
                    {"id": "Sum:s", "type": "LinearCombination", "nested": [{"input": id}]},
                    {"id": "Scalar:e", "type": "ExternalScalar", "key": "TimeLag:l"},
                ],
                "actors": [{
                    "id": "a",
                    "type": "Quoter",
                    "valuation": id,
                    "bid_valuation": id,
                    "ask_valuation": "Midpoint:m",
                    "instrument": "KURU2.MONUSDC",
                    "quantity": 1.0,
                    "baseline_edge_bps": id,
                    "prop_skew_entry": 0.0,
                    "prop_skew_exit": 0.0,
                    "prop_maintain": 0.1,
                }],
                "order_reference_price": id,
                "pnl_mark_signal": {"KURU2.MONUSDC": id},
                "pnl_monitor_params": {"drawdown_reduce": 1.0, "drawdown_shutdown": 2.0},
            }))
            .unwrap()
        };
        let mut renamed = config("TimeLag:l");
        renamed.rename_signals(
            &BTreeMap::from([("TimeLag:l".into(), "TimeLag:other".into())]),
            |signal, input| *signal == "Sum:s".into() && *input == "TimeLag:l".into(),
        );
        assert_eq!(renamed, config("TimeLag:other"));
    }
}
