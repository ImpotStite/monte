//! `CandleField` signal.
//!
//! Parameters:
//! - `instrument`: instrument in the historical candle series.
//! - `field`: `open`, `high`, `low`, `close`, or `volume`.
//!
//! Behavior:
//! - Starts invalid and publishes the selected field at each candle close.
//! - Zero volume is valid. Equal consecutive values leave the value unchanged.

use monte_config::SignalConfig;
use monte_core::{Candle, InstrumentId, SignalId};

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
    required_string_param,
};

#[derive(Clone, Debug)]
struct CandleFieldSignal {
    id: SignalId,
    instrument: InstrumentId,
    read: fn(&Candle) -> f64,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for CandleFieldSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn candle_instrument(&self) -> Option<&InstrumentId> {
        Some(&self.instrument)
    }

    fn on_candle(&mut self, _ctx: &SignalContext, candle: &Candle) -> SignalUpdate {
        self.set_number_and_validity(Some((self.read)(candle)))
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for CandleFieldSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_candle_field_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let read: fn(&Candle) -> f64 = match required_string_param(config, "field")?.as_str() {
        "open" => |c| c.open,
        "high" => |c| c.high,
        "low" => |c| c.low,
        "close" => |c| c.close,
        "volume" => |c| c.volume,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "field".to_owned(),
                message: format!("unknown candle field {other}"),
            });
        }
    };
    Ok(Box::new(CandleFieldSignal {
        id: required_id(config)?,
        instrument: required_string_param(config, "instrument")?.into(),
        read,
        value: SignalValue::Number(0.0),
        is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, signal_config},
    };

    #[test]
    fn zero_volume_becomes_valid_only_on_the_subscribed_close() {
        let config = signal_config(
            "CandleField:v",
            "CandleField",
            vec![("instrument", "EX.A".into()), ("field", "volume".into())],
        );
        let mut graph =
            SignalGraph::from_configs(&[config], &SignalRegistry::with_builtins()).unwrap();
        let mut candle = Candle {
            start_ns: 0,
            open: 1.,
            high: 1.,
            low: 1.,
            close: 1.,
            volume: 0.,
        };
        assert!(graph.on_candle(&"EX.B".into(), &candle).is_empty());
        assert!(!graph.is_valid(&"CandleField:v".into()));
        let instrument = InstrumentId::from("EX.A");
        assert_notification(
            &graph.on_candle(&instrument, &candle),
            "CandleField:v",
            false,
            true,
        );
        assert!(graph.on_candle(&instrument, &candle).is_empty());
        candle.volume = 2.;
        assert_notification(
            &graph.on_candle(&instrument, &candle),
            "CandleField:v",
            true,
            false,
        );
    }
}
