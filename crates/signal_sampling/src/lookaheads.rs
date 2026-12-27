use monte_config::LookaheadConfig;
use monte_core::{InstrumentId, SignalId, Timestamp};
use monte_engine::MarketDataEngine;
use anyhow::{Result, anyhow, bail};
use serde_json::Value as JsonValue;

#[derive(Clone)]
pub(crate) struct LookaheadNode {
    pub(crate) id: String,
    signal: SignalId,
    condition: LookaheadCondition,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LookaheadKind {
    Time,
    TradeCount,
    BboPriceChange,
    BboQuantityChange,
    Volume,
    Signal,
}

#[derive(Clone)]
enum LookaheadCondition {
    Time {
        delay_ns: Timestamp,
    },
    EventClock(EventClockCondition),
    Volume {
        instrument: InstrumentId,
        volume: f64,
    },
    Signal {
        clock_signal: SignalId,
        threshold_signal: SignalId,
    },
}

pub(crate) struct LookaheadInstance {
    pub(crate) row_index: usize,
    pub(crate) lookahead_index: usize,
    condition: LookaheadInstanceCondition,
}

enum LookaheadInstanceCondition {
    Time {
        target_ns: Timestamp,
    },
    EventClock(EventClockInstance),
    Volume {
        instrument: InstrumentId,
        threshold: f64,
    },
    Signal {
        clock_signal: SignalId,
        target: f64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EventClockKind {
    TradeCount,
    BboPriceChange,
    BboQuantityChange,
}

#[derive(Clone)]
struct EventClockCondition {
    kind: EventClockKind,
    instrument: InstrumentId,
    length: u64,
}

struct EventClockInstance {
    kind: EventClockKind,
    instrument: InstrumentId,
    target: u64,
}

impl LookaheadNode {
    pub(crate) fn from_config(config: &LookaheadConfig) -> Result<Self> {
        let id = config
            .id
            .clone()
            .ok_or_else(|| anyhow!("lookahead missing id"))?;
        let lookahead_type = config
            .lookahead_type
            .as_deref()
            .ok_or_else(|| anyhow!("lookahead missing type"))?;
        let (signal, condition) = match lookahead_type {
            "TimeLookahead" => {
                let signal = string_param(config, "signal")?.into();
                let seconds = positive_f64_param(config, "seconds")?;
                let delay_ns = seconds_to_ns(seconds)?;
                (signal, LookaheadCondition::Time { delay_ns })
            }
            "TradeCountLookahead" => {
                let signal = string_param(config, "signal")?.into();
                let instrument = string_param(config, "instrument")?.into();
                let length = positive_usize_param(config, "length")?;
                (
                    signal,
                    LookaheadCondition::EventClock(EventClockCondition {
                        kind: EventClockKind::TradeCount,
                        instrument,
                        length: length as u64,
                    }),
                )
            }
            "BBOPriceChangeLookahead" => {
                let signal = string_param(config, "signal")?.into();
                let instrument = string_param(config, "instrument")?.into();
                let length = positive_usize_param(config, "length")?;
                (
                    signal,
                    LookaheadCondition::EventClock(EventClockCondition {
                        kind: EventClockKind::BboPriceChange,
                        instrument,
                        length: length as u64,
                    }),
                )
            }
            "BBOQuantityChangeLookahead" => {
                let signal = string_param(config, "signal")?.into();
                let instrument = string_param(config, "instrument")?.into();
                let length = positive_usize_param(config, "length")?;
                (
                    signal,
                    LookaheadCondition::EventClock(EventClockCondition {
                        kind: EventClockKind::BboQuantityChange,
                        instrument,
                        length: length as u64,
                    }),
                )
            }
            "VolumeLookahead" => {
                let signal = string_param(config, "signal")?.into();
                let instrument = string_param(config, "instrument")?.into();
                let volume = positive_f64_param(config, "volume")?;
                (signal, LookaheadCondition::Volume { instrument, volume })
            }
            "SignalLookahead" => {
                let signal = string_param(config, "observation_signal")?.into();
                let clock_signal = string_param(config, "clock_signal")?.into();
                let threshold_signal = string_param(config, "threshold_signal")?.into();
                (
                    signal,
                    LookaheadCondition::Signal {
                        clock_signal,
                        threshold_signal,
                    },
                )
            }
            other => bail!(
                "signal sampling currently supports TimeLookahead, TradeCountLookahead, BBOPriceChangeLookahead, BBOQuantityChangeLookahead, VolumeLookahead, and SignalLookahead, got {other}"
            ),
        };

        Ok(Self {
            id,
            signal,
            condition,
        })
    }

    pub(crate) fn instantiate(
        &self,
        row_index: usize,
        lookahead_index: usize,
        timestamp_ns: Timestamp,
        engine: &MarketDataEngine,
        end_ns: Timestamp,
    ) -> Option<LookaheadInstance> {
        let condition = match &self.condition {
            LookaheadCondition::Time { delay_ns } => {
                let target_ns = timestamp_ns.saturating_add(*delay_ns);
                if target_ns >= end_ns {
                    return None;
                }
                LookaheadInstanceCondition::Time { target_ns }
            }
            LookaheadCondition::EventClock(condition) => {
                LookaheadInstanceCondition::EventClock(EventClockInstance {
                    kind: condition.kind,
                    instrument: condition.instrument.clone(),
                    target: condition.length,
                })
            }
            LookaheadCondition::Volume { instrument, volume } => {
                LookaheadInstanceCondition::Volume {
                    instrument: instrument.clone(),
                    threshold: *volume,
                }
            }
            LookaheadCondition::Signal {
                clock_signal,
                threshold_signal,
            } => {
                let initial_clock = signal_number(engine, clock_signal)?;
                let threshold = signal_number(engine, threshold_signal)?;
                let target = initial_clock + threshold;
                if target.is_nan() {
                    return None;
                }
                LookaheadInstanceCondition::Signal {
                    clock_signal: clock_signal.clone(),
                    target,
                }
            }
        };

        Some(LookaheadInstance {
            row_index,
            lookahead_index,
            condition,
        })
    }

    /// The signal whose changes a `SignalLookahead` waits on.
    pub(crate) fn clock_signal(&self) -> Option<&SignalId> {
        match &self.condition {
            LookaheadCondition::Signal { clock_signal, .. } => Some(clock_signal),
            _ => None,
        }
    }

    /// The Signal whose later value this lookahead records.
    pub(crate) fn signal(&self) -> &SignalId {
        &self.signal
    }

    pub(crate) fn kind(&self) -> LookaheadKind {
        match &self.condition {
            LookaheadCondition::Time { .. } => LookaheadKind::Time,
            LookaheadCondition::EventClock(condition) => condition.kind.lookahead_kind(),
            LookaheadCondition::Volume { .. } => LookaheadKind::Volume,
            LookaheadCondition::Signal { .. } => LookaheadKind::Signal,
        }
    }
}

impl LookaheadInstance {
    pub(crate) fn kind(&self) -> LookaheadKind {
        match &self.condition {
            LookaheadInstanceCondition::Time { .. } => LookaheadKind::Time,
            LookaheadInstanceCondition::EventClock(instance) => instance.kind.lookahead_kind(),
            LookaheadInstanceCondition::Volume { .. } => LookaheadKind::Volume,
            LookaheadInstanceCondition::Signal { .. } => LookaheadKind::Signal,
        }
    }

    pub(crate) fn time_target(&self) -> Option<Timestamp> {
        match &self.condition {
            LookaheadInstanceCondition::Time { target_ns } => Some(*target_ns),
            _ => None,
        }
    }

    pub(crate) fn volume_instrument(&self) -> Option<&InstrumentId> {
        match &self.condition {
            LookaheadInstanceCondition::Volume {
                instrument,
                threshold: _,
            } => Some(instrument),
            _ => None,
        }
    }

    pub(crate) fn event_clock_instrument(&self) -> Option<&InstrumentId> {
        match &self.condition {
            LookaheadInstanceCondition::EventClock(instance) => Some(&instance.instrument),
            _ => None,
        }
    }

    pub(crate) fn event_clock_target(&self) -> Option<u64> {
        match &self.condition {
            LookaheadInstanceCondition::EventClock(instance) => Some(instance.target),
            _ => None,
        }
    }

    pub(crate) fn activate_event_clock(&mut self, current: u64) {
        if let LookaheadInstanceCondition::EventClock(instance) = &mut self.condition {
            instance.target = instance.target.saturating_add(current);
        }
    }

    pub(crate) fn volume_threshold(&self) -> Option<f64> {
        match &self.condition {
            LookaheadInstanceCondition::Volume { threshold, .. } => Some(*threshold),
            _ => None,
        }
    }

    pub(crate) fn signal_target(&self) -> Option<f64> {
        match &self.condition {
            LookaheadInstanceCondition::Signal { target, .. } => Some(*target),
            _ => None,
        }
    }

    pub(crate) fn signal_clock_signal(&self) -> Option<&SignalId> {
        match &self.condition {
            LookaheadInstanceCondition::Signal { clock_signal, .. } => Some(clock_signal),
            _ => None,
        }
    }
}

impl EventClockKind {
    fn lookahead_kind(self) -> LookaheadKind {
        match self {
            EventClockKind::TradeCount => LookaheadKind::TradeCount,
            EventClockKind::BboPriceChange => LookaheadKind::BboPriceChange,
            EventClockKind::BboQuantityChange => LookaheadKind::BboQuantityChange,
        }
    }
}

pub(crate) fn signal_number(engine: &MarketDataEngine, signal_id: &SignalId) -> Option<f64> {
    engine
        .signal_snapshot(signal_id)
        .filter(|snapshot| snapshot.is_valid)
        .and_then(|snapshot| snapshot.value.as_f64())
}

fn string_param(config: &LookaheadConfig, field: &str) -> Result<String> {
    match config.params.get(field) {
        Some(JsonValue::String(value)) => Ok(value.clone()),
        Some(_) => bail!("Lookahead.{field} must be a string"),
        None => bail!("Lookahead missing {field}"),
    }
}

fn positive_f64_param(config: &LookaheadConfig, field: &str) -> Result<f64> {
    let value = config
        .params
        .get(field)
        .and_then(JsonValue::as_f64)
        .ok_or_else(|| anyhow!("Lookahead.{field} must be a number"))?;
    if value <= 0.0 || !value.is_finite() {
        bail!("Lookahead.{field} must be positive and finite");
    }
    Ok(value)
}

fn positive_usize_param(config: &LookaheadConfig, field: &str) -> Result<usize> {
    let value = config
        .params
        .get(field)
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| anyhow!("Lookahead.{field} must be a positive integer"))?;
    if value == 0 {
        bail!("Lookahead.{field} must be positive");
    }
    usize::try_from(value).map_err(|_| anyhow!("Lookahead.{field} is too large"))
}

fn seconds_to_ns(seconds: f64) -> Result<Timestamp> {
    let ns = seconds * 1_000_000_000.0;
    if !ns.is_finite() || ns <= 0.0 || ns > Timestamp::MAX as f64 {
        bail!("TimeLookahead.seconds is out of range");
    }
    Ok(ns.ceil() as Timestamp)
}
