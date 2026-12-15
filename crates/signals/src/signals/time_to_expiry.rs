//! `TimeToExpiry` signal.
//!
//! Parameters:
//! - `expiry_s`: positive integer UNIX expiry timestamp in seconds.
//! - `unit`: optional string, `"years"` (default, 365-day year = `31_536_000` s)
//!   or `"seconds"`.
//!
//! Behavior:
//! - Subscribes to `now_ns` updates (`on_now_changed`), computing
//!   `expiry_ns - now_ns` in exact integer nanoseconds before converting to
//!   `f64` so no epoch-timestamp precision is lost.
//! - Starts invalid until the first event sets `now_ns`.
//! - Becomes invalid when `now_ns == 0` or `now_ns >= expiry_ns` (at or past
//!   maturity), preventing division by zero in downstream rate calculations.

use monte_config::SignalConfig;
use monte_core::SignalId;
use serde_json::Value;

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
};

pub(crate) const NS_PER_SECOND: u64 = 1_000_000_000;
/// 365-day year in seconds, matching Pendle `MarketMathCore.IMPLIED_RATE_TIME`.
pub(crate) const SECONDS_PER_YEAR: f64 = 31_536_000.0;
pub(crate) const NS_PER_YEAR: f64 = SECONDS_PER_YEAR * (NS_PER_SECOND as f64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpiryUnit {
    Years,
    Seconds,
}

#[derive(Clone, Debug)]
struct TimeToExpirySignal {
    id: SignalId,
    expiry_ns: u64,
    unit: ExpiryUnit,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for TimeToExpirySignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn now_subscribed(&self) -> bool {
        true
    }

    fn on_now_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let now_ns = ctx.now_ns();
        let next = if now_ns == 0 || now_ns >= self.expiry_ns {
            None
        } else {
            let remaining_ns = (self.expiry_ns - now_ns) as f64;
            let value = match self.unit {
                ExpiryUnit::Years => remaining_ns / NS_PER_YEAR,
                ExpiryUnit::Seconds => remaining_ns / (NS_PER_SECOND as f64),
            };
            Some(value).filter(|v| v.is_finite() && *v > 0.0)
        };
        self.set_number_and_validity(next)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for TimeToExpirySignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

/// Parse required positive integer `expiry_s` (UNIX seconds) and convert to `u64` nanoseconds.
pub(crate) fn required_expiry_ns_param(config: &SignalConfig) -> Result<u64, BuildError> {
    let expiry_s = match config.params.get("expiry_s") {
        Some(value) => {
            value
                .as_u64()
                .filter(|&v| v > 0)
                .ok_or_else(|| BuildError::InvalidField {
                    signal: config.id.clone(),
                    field: "expiry_s".to_owned(),
                    message: "must be a positive integer UNIX timestamp in seconds".to_owned(),
                })?
        }
        None => {
            return Err(BuildError::MissingField {
                signal: config.id.clone(),
                field: "expiry_s".to_owned(),
            });
        }
    };
    expiry_s
        .checked_mul(NS_PER_SECOND)
        .ok_or_else(|| BuildError::InvalidField {
            signal: config.id.clone(),
            field: "expiry_s".to_owned(),
            message: "expiry_s overflows u64 nanoseconds".to_owned(),
        })
}

fn optional_unit_param(config: &SignalConfig) -> Result<ExpiryUnit, BuildError> {
    match config.params.get("unit") {
        None | Some(Value::Null) => Ok(ExpiryUnit::Years),
        Some(Value::String(s)) => match s.as_str() {
            "years" => Ok(ExpiryUnit::Years),
            "seconds" => Ok(ExpiryUnit::Seconds),
            _ => Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "unit".to_owned(),
                message: "must be \"years\" or \"seconds\"".to_owned(),
            }),
        },
        Some(_) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "unit".to_owned(),
            message: "must be \"years\" or \"seconds\"".to_owned(),
        }),
    }
}

pub(crate) fn build_time_to_expiry_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(TimeToExpirySignal {
        id: required_id(config)?,
        expiry_ns: required_expiry_ns_param(config)?,
        unit: optional_unit_param(config)?,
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

    const EXPIRY_S: u64 = 1_801_094_400; // 2027-01-28T00:00:00Z

    #[test]
    fn emits_exact_years_and_seconds_and_invalidates_at_expiry() {
        let mut graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "TimeToExpiry:yrs",
                    "TimeToExpiry",
                    vec![("expiry_s", Value::from(EXPIRY_S))],
                ),
                signal_config(
                    "TimeToExpiry:secs",
                    "TimeToExpiry",
                    vec![
                        ("expiry_s", Value::from(EXPIRY_S)),
                        ("unit", Value::String("seconds".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(!graph.is_valid(&SignalId::from("TimeToExpiry:yrs")));
        assert!(!graph.is_valid(&SignalId::from("TimeToExpiry:secs")));

        // Exactly 90.5 days before expiry.
        let delta_s: u64 = 90 * 86_400 + 43_200;
        let t_ns = (EXPIRY_S - delta_s) * NS_PER_SECOND;
        let updates = graph.set_now_ns(t_ns);
        assert_notification(&updates, "TimeToExpiry:yrs", true, true);
        assert_notification(&updates, "TimeToExpiry:secs", true, true);
        assert_signal_number_close(
            &graph,
            "TimeToExpiry:yrs",
            (delta_s as f64) / SECONDS_PER_YEAR,
        );
        assert_signal_number_close(&graph, "TimeToExpiry:secs", delta_s as f64);

        // At exact expiry: transitions to invalid.
        let at_expiry = graph.set_now_ns(EXPIRY_S * NS_PER_SECOND);
        assert_notification(&at_expiry, "TimeToExpiry:yrs", false, true);
        assert_notification(&at_expiry, "TimeToExpiry:secs", false, true);
        assert!(!graph.is_valid(&SignalId::from("TimeToExpiry:yrs")));
        assert!(!graph.is_valid(&SignalId::from("TimeToExpiry:secs")));

        // Past expiry: stays invalid without spurious notifications.
        assert!(graph.set_now_ns((EXPIRY_S + 10) * NS_PER_SECOND).is_empty());
    }

    #[test]
    fn rejects_invalid_expiry_and_unit_params() {
        let registry = SignalRegistry::with_builtins();
        for params in [
            vec![],
            vec![("expiry_s", Value::from(0_u64))],
            vec![("expiry_s", Value::from(-10_i64))],
            vec![("expiry_s", Value::from(u64::MAX))],
            vec![
                ("expiry_s", Value::from(EXPIRY_S)),
                ("unit", Value::String("days".to_owned())),
            ],
        ] {
            let err = SignalGraph::from_configs(
                &[signal_config("TimeToExpiry:bad", "TimeToExpiry", params)],
                &registry,
            )
            .unwrap_err();
            assert!(!err.to_string().is_empty());
        }
    }
}
