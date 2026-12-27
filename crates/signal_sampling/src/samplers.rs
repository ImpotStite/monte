use crate::process::SampleBbo;
use monte_config::SamplerConfig;
use monte_core::{InstrumentId, SignalId};
use monte_engine::{MarketDataEngine, MarketDataEngineCycle};
use anyhow::{Result, anyhow, bail};
use serde_json::Value as JsonValue;

pub(crate) struct SamplerNode {
    pub(crate) id: String,
    state: SamplerState,
}

enum SamplerState {
    Book(BookSamplerState),
    Trade(TradeSamplerState),
    Clock(ClockSamplerState),
    EopSignal(EopSignalSamplerState),
    Impulse(ImpulseSamplerState),
    /// Fires once, at `end_ts`, after every packet and clock tick before it.
    End,
}

impl SamplerNode {
    pub(crate) fn from_config(config: &SamplerConfig) -> Result<Self> {
        let id = config
            .id
            .clone()
            .ok_or_else(|| anyhow!("sampler missing id"))?;
        let sampler_type = config
            .sampler_type
            .as_deref()
            .ok_or_else(|| anyhow!("sampler missing type"))?;
        let state = match sampler_type {
            "BookSampler" => SamplerState::Book(BookSamplerState::from_config(config)?),
            "TradeSampler" => SamplerState::Trade(TradeSamplerState::from_config(config)?),
            "ClockSampler" => SamplerState::Clock(ClockSamplerState::from_config(config)?),
            "EOPSignalSampler" => {
                SamplerState::EopSignal(EopSignalSamplerState::from_config(config)?)
            }
            "ImpulseSampler" => SamplerState::Impulse(ImpulseSamplerState::from_config(config)?),
            "EndSampler" => SamplerState::End,
            other => {
                bail!(
                    "signal sampling currently supports BookSampler, TradeSampler, ClockSampler, EOPSignalSampler, ImpulseSampler, and EndSampler, got {other}"
                )
            }
        };
        Ok(Self { id, state })
    }

    /// `bbo` is the book's BBO as `cycle` left it.
    pub(crate) fn on_market_data_cycle(
        &mut self,
        cycle: &MarketDataEngineCycle,
        bbo: &SampleBbo,
    ) -> bool {
        match &mut self.state {
            SamplerState::Book(sampler) => sampler.on_market_data_cycle(cycle, bbo),
            SamplerState::Trade(sampler) => sampler.on_market_data_cycle(cycle),
            SamplerState::Clock(_) | SamplerState::EopSignal(_) | SamplerState::End => false,
            SamplerState::Impulse(sampler) => sampler.on_market_data_cycle(cycle),
        }
    }

    pub(crate) fn on_end_of_packet(&mut self, engine: &MarketDataEngine) -> bool {
        match &mut self.state {
            SamplerState::Book(sampler) => sampler.on_end_of_packet(),
            SamplerState::Clock(_) | SamplerState::Impulse(_) | SamplerState::End => false,
            SamplerState::Trade(sampler) => sampler.on_end_of_packet(),
            SamplerState::EopSignal(sampler) => sampler.on_end_of_packet(engine),
        }
    }

    /// The signal whose notifications fire this sampler.
    pub(crate) fn notification_signal(&self) -> Option<&SignalId> {
        match &self.state {
            SamplerState::Impulse(sampler) => Some(&sampler.input_signal),
            _ => None,
        }
    }

    pub(crate) fn is_end(&self) -> bool {
        matches!(self.state, SamplerState::End)
    }

    pub(crate) fn clock_interval_ns(&self) -> Option<u64> {
        match &self.state {
            SamplerState::Clock(sampler) => Some(sampler.interval_ns),
            _ => None,
        }
    }
}

#[derive(Clone)]
struct BookSamplerState {
    instrument: InstrumentId,
    mode: BookSamplerMode,
    intra_packet: bool,
    packet_matched: bool,
    last_bbo: Option<SampleBbo>,
}

impl BookSamplerState {
    fn from_config(config: &SamplerConfig) -> Result<Self> {
        let sampler_type = config
            .sampler_type
            .as_deref()
            .ok_or_else(|| anyhow!("sampler missing type"))?;
        if sampler_type != "BookSampler" {
            bail!("signal sampling currently supports BookSampler, got {sampler_type}");
        }
        let instrument = string_param(config, "instrument")?.into();
        let bbo_price_only = config
            .params
            .get("bbo_price_only")
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| anyhow!("BookSampler.bbo_price_only must be a boolean"))
            })
            .transpose()?
            .unwrap_or(false);
        let bbo_quantity_only = config
            .params
            .get("bbo_quantity_only")
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| anyhow!("BookSampler.bbo_quantity_only must be a boolean"))
            })
            .transpose()?
            .unwrap_or(false);
        let intra_packet = config
            .params
            .get("intra_packet")
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| anyhow!("BookSampler.intra_packet must be a boolean"))
            })
            .transpose()?
            .unwrap_or(false);
        let mode = if bbo_price_only {
            BookSamplerMode::BboPrice
        } else if bbo_quantity_only {
            BookSamplerMode::BboPriceOrQuantity
        } else {
            BookSamplerMode::AnyBookUpdate
        };

        Ok(Self {
            instrument,
            mode,
            intra_packet,
            packet_matched: false,
            last_bbo: None,
        })
    }

    fn on_market_data_cycle(&mut self, cycle: &MarketDataEngineCycle, bbo: &SampleBbo) -> bool {
        // A synthetic cycle, the book a trade has changed, by cleaning a level
        // or proving resting orders stale, is a book change like any other.
        if !matches!(
            cycle,
            MarketDataEngineCycle::Book { .. } | MarketDataEngineCycle::MultiLevelBook { .. }
        ) || cycle.instrument() != &self.instrument
        {
            return false;
        }
        let should_sample = match &self.mode {
            BookSamplerMode::AnyBookUpdate => true,
            BookSamplerMode::BboPrice | BookSamplerMode::BboPriceOrQuantity => {
                let should_sample = match (&self.mode, &self.last_bbo) {
                    (_, None) => true,
                    (BookSamplerMode::BboPrice, Some(last_bbo)) => !last_bbo.same_prices(bbo),
                    (BookSamplerMode::BboPriceOrQuantity, Some(last_bbo)) => last_bbo != bbo,
                    (BookSamplerMode::AnyBookUpdate, Some(_)) => true,
                };
                self.last_bbo = Some(bbo.clone());
                should_sample
            }
        };
        if !self.intra_packet {
            self.packet_matched |= should_sample;
            return false;
        }
        should_sample
    }

    fn on_end_of_packet(&mut self) -> bool {
        let matched = self.packet_matched;
        self.packet_matched = false;
        matched
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum BookSamplerMode {
    AnyBookUpdate,
    BboPrice,
    BboPriceOrQuantity,
}

#[derive(Clone)]
struct TradeSamplerState {
    instrument: InstrumentId,
    min_quantity: f64,
    intra_packet: bool,
    packet_quantity: f64,
}

impl TradeSamplerState {
    fn from_config(config: &SamplerConfig) -> Result<Self> {
        let instrument = string_param(config, "instrument")?.into();
        if config.params.contains_key("end_of_packet") {
            bail!("TradeSampler.end_of_packet is no longer supported; use intra_packet");
        }
        let min_quantity = config
            .params
            .get("min_quantity")
            .map(|value| {
                value
                    .as_f64()
                    .ok_or_else(|| anyhow!("TradeSampler.min_quantity must be a number"))
            })
            .transpose()?
            .unwrap_or(0.0);
        if min_quantity < 0.0 || !min_quantity.is_finite() {
            bail!("TradeSampler.min_quantity must be non-negative and finite");
        }
        let intra_packet = config
            .params
            .get("intra_packet")
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| anyhow!("TradeSampler.intra_packet must be a boolean"))
            })
            .transpose()?
            .unwrap_or(false);

        Ok(Self {
            instrument,
            min_quantity,
            intra_packet,
            packet_quantity: 0.0,
        })
    }

    fn on_market_data_cycle(&mut self, cycle: &MarketDataEngineCycle) -> bool {
        let MarketDataEngineCycle::Trade { update, .. } = cycle else {
            return false;
        };
        let matched =
            update.instrument == self.instrument && update.update.size >= self.min_quantity;
        if self.intra_packet {
            matched
        } else {
            if update.instrument == self.instrument {
                self.packet_quantity += update.update.size;
            }
            false
        }
    }

    fn on_end_of_packet(&mut self) -> bool {
        if self.intra_packet {
            return false;
        }
        let should_sample = self.packet_quantity >= self.min_quantity && self.packet_quantity > 0.0;
        self.packet_quantity = 0.0;
        should_sample
    }
}

#[derive(Clone)]
struct ClockSamplerState {
    interval_ns: u64,
}

impl ClockSamplerState {
    fn from_config(config: &SamplerConfig) -> Result<Self> {
        let interval_ms = config
            .params
            .get("interval_ms")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| anyhow!("ClockSampler.interval_ms must be a positive integer"))?;
        if interval_ms == 0 {
            bail!("ClockSampler.interval_ms must be positive");
        }
        let interval_ns = interval_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| anyhow!("ClockSampler.interval_ms is too large"))?;

        Ok(Self { interval_ns })
    }
}

#[derive(Clone)]
struct EopSignalSamplerState {
    input_signal: SignalId,
    threshold: SignalId,
    mode: EopSignalSamplerMode,
    last_value: Option<f64>,
}

impl EopSignalSamplerState {
    fn from_config(config: &SamplerConfig) -> Result<Self> {
        let input_signal = string_param(config, "input_signal")?.into();
        let threshold = string_param(config, "threshold")?.into();
        let mode = match string_param(config, "mode")?.as_str() {
            "absolute" => EopSignalSamplerMode::Absolute,
            "relative" => EopSignalSamplerMode::Relative,
            other => bail!("EOPSignalSampler.mode must be absolute or relative, got {other}"),
        };

        Ok(Self {
            input_signal,
            threshold,
            mode,
            last_value: None,
        })
    }

    fn on_end_of_packet(&mut self, engine: &MarketDataEngine) -> bool {
        let Some(input_value) = signal_number(engine, &self.input_signal) else {
            return false;
        };
        let Some(threshold) = signal_number(engine, &self.threshold) else {
            return false;
        };

        match self.mode {
            EopSignalSamplerMode::Absolute => input_value.abs() >= threshold,
            EopSignalSamplerMode::Relative => {
                let should_sample = self
                    .last_value
                    .map(|last_value| (input_value - last_value).abs() >= threshold)
                    .unwrap_or(true);
                if should_sample {
                    self.last_value = Some(input_value);
                }
                should_sample
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EopSignalSamplerMode {
    Absolute,
    Relative,
}

#[derive(Clone)]
struct ImpulseSamplerState {
    input_signal: SignalId,
}

impl ImpulseSamplerState {
    fn from_config(config: &SamplerConfig) -> Result<Self> {
        Ok(Self {
            input_signal: string_param(config, "input_signal")?.into(),
        })
    }

    fn on_market_data_cycle(&mut self, cycle: &MarketDataEngineCycle) -> bool {
        cycle
            .signal_notifications()
            .iter()
            .any(|notification| notification.id == self.input_signal)
    }
}

fn signal_number(engine: &MarketDataEngine, signal_id: &SignalId) -> Option<f64> {
    engine
        .signal_snapshot(signal_id)
        .filter(|snapshot| snapshot.is_valid)
        .and_then(|snapshot| snapshot.value.as_f64())
}

fn string_param(config: &SamplerConfig, field: &str) -> Result<String> {
    match config.params.get(field) {
        Some(JsonValue::String(value)) => Ok(value.clone()),
        Some(_) => bail!("Sampler.{field} must be a string"),
        None => bail!("Sampler missing {field}"),
    }
}
