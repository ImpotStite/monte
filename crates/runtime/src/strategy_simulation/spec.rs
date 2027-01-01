use super::gas::{Gas, GasSpec, resolve_gas};
use super::holder_rewards::HolderRewardSpecs;
use super::maker_rewards::{MakerRewards, MakerRewardsSpec};
use super::order_quota::{OrderQuotaSpecs, check_order_quota};
use super::pnl_periods::PnlPeriods;
use super::settlement::{DEFAULT_YIELD_FEE_RATE, Schedule, add_funding, add_yield};
use anyhow::{Context, Result, anyhow, bail};
use monte_config::{StrategyConfig, ValidationRegistry};
use monte_core::fees::{MAX_FEE_BPS, valid_fee_bps};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::SourceExchange;
use monte_execution::FeeBps;
use monte_market_data::replay::{
    HistoricalMarketDataReader, RecordedTicks, recorded_base_asset,
    recorded_kraken_futures_definition, recorded_pendle_lob_precision_decimal,
    recorded_pendle_lob_pt_decimals, recorded_size_rules, size_units_for_step,
};
use monte_simulator::{
    DEFAULT_CANCEL_AHEAD_EXPONENT, KrakenFuturesRules, LatencyLeg, LatencyModel, LatencySample,
    LatencyTrace, LevelQueueModel, LighterAccountType, MAX_PENDLE_TAKER_FEE_PER_YEAR_BPS,
    OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig, RequestLatency, SimulatorClock,
    supports_venue_time,
};
use monte_strategy::OrderSizeRules;
use monte_venues::fees::{
    LIGHTER_PLUS_FEE_BPS, LIGHTER_PREMIUM_FEE_BPS, LIGHTER_STANDARD_FEE_BPS, default_fee_bps,
    hyperliquid_builder_fees,
};
use monte_venues::{aftermath_perps, hellotrade, hyperliquid};
use serde::de;
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSimulationSpec {
    #[serde(default)]
    include_funding: bool,
    funding_root: Option<PathBuf>,
    /// Settle Pendle `YT` interest and `PT`/`YT` maturities.
    #[serde(default)]
    include_yield: bool,
    /// The share of `YT` interest Pendle keeps, as a fraction.
    #[serde(default)]
    yield_fee_rate: Option<f64>,
    /// What Pendle pays the makers of the `PENDLELOB` market of each instrument.
    #[serde(default)]
    maker_rewards: BTreeMap<InstrumentId, MakerRewardsSpec>,
    /// Rewards for holding a Pendle `PT` or `YT` on top of its yield.
    #[serde(default)]
    holder_rewards: HolderRewardSpecs,
    #[serde(default)]
    include_markouts: bool,
    /// Report how PnL changed in each period of this many seconds.
    #[serde(default)]
    pnl_period_s: Option<u64>,
    /// Replay every case with its drawdown limits off.
    #[serde(default)]
    ignore_drawdown_limits: bool,
    #[serde(default)]
    strategy_path: Option<PathBuf>,
    market_data_root: PathBuf,
    instruments: Vec<InstrumentId>,
    start_ns: Timestamp,
    end_ns: Timestamp,
    #[serde(default)]
    init_ns: Option<Timestamp>,
    default_tick_size: f64,
    #[serde(default)]
    tick_sizes: BTreeMap<InstrumentId, f64>,
    /// Each instrument's size step, as its live venue sets it: every order
    /// size a reducing actor sends is a whole number of it.
    #[serde(default)]
    size_steps: BTreeMap<InstrumentId, f64>,
    /// Each instrument's minimum order value, in quote, as its live venue
    /// sets it.
    #[serde(default)]
    min_order_notionals: BTreeMap<InstrumentId, f64>,
    /// Fees to simulate in place of an instrument's default
    /// (`monte_venues::fees::default_fee_bps`), each side on its own.
    #[serde(default)]
    fees_bps: BTreeMap<InstrumentId, FeeBpsSpec>,
    /// Gas to charge each KURU2 instrument's sends, as with `direct` order
    /// entry; an instrument not listed pays none (`crate::gas`).
    #[serde(default)]
    gas: BTreeMap<InstrumentId, GasSpec>,
    /// What each listed venue charges for orders beyond the quota trading earns.
    #[serde(default)]
    order_quota: OrderQuotaSpecs,
    #[serde(default)]
    simulator: Option<SimulatorSpec>,
    #[serde(default)]
    simulators: Vec<SimulatorSpec>,
    #[serde(default)]
    output: Option<OutputSpec>,
    #[serde(default)]
    strategy_cases: Vec<RawSimulationCaseSpec>,
    /// Where every case starts, per instrument, unless the case sets its
    /// own. Unlisted instruments start flat.
    #[serde(default)]
    starting_positions: BTreeMap<InstrumentId, f64>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSimulationCaseSpec {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    strategy_path: Option<PathBuf>,
    #[serde(default)]
    output: OutputSpec,
    /// Replaces the spec's `starting_positions` for this case.
    #[serde(default)]
    starting_positions: Option<BTreeMap<InstrumentId, f64>>,
    /// Replaces the spec's `simulators` for this case. Must cover the batch's
    /// simulated instruments, each once.
    #[serde(default)]
    simulators: Option<Vec<SimulatorSpec>>,
}

#[derive(Clone, Debug)]
pub(crate) struct SimulationSpec {
    pub(crate) include_funding: bool,
    pub(crate) include_yield: bool,
    pub(crate) holder_rewards: HolderRewardSpecs,
    pub(crate) settlements: Schedule,
    /// `None` unless the spec lists `maker_rewards`.
    pub(crate) maker_rewards: Option<MakerRewards>,
    pub(crate) include_markouts: bool,
    /// What each case starts from, if the spec sets `pnl_period_s`.
    pub(crate) pnl_periods: Option<PnlPeriods>,
    pub(crate) ignore_drawdown_limits: bool,
    pub(crate) strategy_cases: Vec<SimulationStrategyCaseSpec>,
    pub(crate) market_data_root: PathBuf,
    pub(crate) instruments: Vec<InstrumentId>,
    pub(crate) start_ns: Timestamp,
    pub(crate) end_ns: Timestamp,
    pub(crate) init_ns: Option<Timestamp>,
    pub(crate) default_tick_size: f64,
    pub(crate) kraken_futures: BTreeMap<InstrumentId, KrakenFuturesRules>,
    pub(crate) pendle_lob_pt_decimals: BTreeMap<InstrumentId, u8>,
    pub(crate) pendle_lob_precision_decimals: BTreeMap<InstrumentId, u8>,
    pub(crate) tick_sizes: BTreeMap<InstrumentId, f64>,
    pub(crate) size_steps: BTreeMap<InstrumentId, f64>,
    pub(crate) min_order_notionals: BTreeMap<InstrumentId, f64>,
    pub(crate) simulators: Vec<SimulatorSpec>,
    /// Each simulated instrument's size rules: `size_steps` and
    /// `min_order_notionals` where the spec gives them, else what the
    /// instrument's recording says, as live trading reads them from the venue
    /// at startup.
    pub(crate) order_rules: BTreeMap<InstrumentId, OrderSizeRules>,
    /// Each simulated instrument's fees: `fees_bps` where the spec gives
    /// them, else the instrument's default.
    pub(crate) fees: BTreeMap<InstrumentId, SimulatedFees>,
    /// The gas each listed instrument's sends pay.
    pub(crate) gas: BTreeMap<InstrumentId, Gas>,
    pub(crate) order_quota: OrderQuotaSpecs,
}

/// A spec's fee override for one instrument. A side it leaves out keeps the
/// instrument's default.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FeeBpsSpec {
    #[serde(default)]
    maker: Option<f64>,
    #[serde(default)]
    taker: Option<f64>,
    /// `PENDLELOB` only: the market's annual taker fee rate, which the
    /// contract scales by the time left (`feeRate` in Pendle's API).
    #[serde(default)]
    taker_per_year: Option<f64>,
}

/// One instrument's fees, resolved from the spec and its default.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct SimulatedFees {
    pub(crate) flat: FeeBps,
    pub(crate) taker_per_year: Option<f64>,
}

#[derive(Clone, Debug)]
pub(crate) struct SimulationStrategyCaseSpec {
    pub(crate) name: String,
    pub(crate) strategy: StrategyConfig,
    pub(crate) output: OutputSpec,
    pub(crate) starting_positions: BTreeMap<InstrumentId, f64>,
    pub(crate) simulators: Vec<SimulatorSpec>,
    pub(crate) fees: BTreeMap<InstrumentId, SimulatedFees>,
}

impl SimulationSpec {
    #[cfg(test)]
    pub(crate) fn from_path(path: &Path) -> Result<Self> {
        Self::from_path_with_registry(path, &ValidationRegistry::default())
    }

    pub(crate) fn from_path_with_registry(
        path: &Path,
        validation_registry: &ValidationRegistry,
    ) -> Result<Self> {
        let input = fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        let raw: RawSimulationSpec = serde_json::from_str(&input)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        let strategy_cases = raw.load_strategy_cases(path)?;
        let simulators = raw.load_simulators()?;
        let mut spec = Self {
            include_funding: raw.include_funding,
            include_yield: raw.include_yield,
            holder_rewards: raw.holder_rewards,
            order_quota: raw.order_quota,
            settlements: Schedule::new(),
            maker_rewards: None,
            include_markouts: raw.include_markouts,
            pnl_periods: (raw.pnl_period_s)
                .map(|period_s| PnlPeriods::new(period_s, raw.start_ns, raw.end_ns))
                .transpose()?,
            ignore_drawdown_limits: raw.ignore_drawdown_limits,
            strategy_cases,
            kraken_futures: BTreeMap::new(),
            pendle_lob_pt_decimals: BTreeMap::new(),
            pendle_lob_precision_decimals: BTreeMap::new(),
            market_data_root: raw.market_data_root,
            // Two names for one market (`KURU1.MONUSDC`, `KURU1.MONUSDC`) read
            // as one instrument; replay it once.
            instruments: dedup_in_order(raw.instruments),
            start_ns: raw.start_ns,
            end_ns: raw.end_ns,
            init_ns: raw.init_ns,
            default_tick_size: raw.default_tick_size,
            tick_sizes: raw.tick_sizes,
            size_steps: raw.size_steps,
            min_order_notionals: raw.min_order_notionals,
            simulators,
            order_rules: BTreeMap::new(),
            fees: BTreeMap::new(),
            gas: BTreeMap::new(),
        };
        let mut futures_sizes = BTreeMap::new();
        for simulator in &spec.simulators {
            let instrument = &simulator.instrument;
            if SourceExchange::from_instrument(instrument) == SourceExchange::PendleLob {
                if let Some(pt_decimals) =
                    recorded_pendle_lob_pt_decimals(&spec.market_data_root, instrument.as_str())?
                {
                    spec.pendle_lob_pt_decimals
                        .insert(instrument.clone(), pt_decimals);
                }
                continue;
            }
            if SourceExchange::from_instrument(instrument) != SourceExchange::KrakenFutures {
                continue;
            }
            let Some((definition, sizes)) = recorded_kraken_futures_definition(
                &spec.market_data_root,
                instrument.as_str(),
                spec.start_ns,
                spec.end_ns,
            )?
            else {
                continue;
            };
            futures_sizes.insert(instrument.clone(), sizes);
            let tick_size: f64 = definition
                .tick_size
                .context("missing Kraken Futures tick")?
                .parse()?;
            let configured = *spec
                .tick_sizes
                .entry(instrument.clone())
                .or_insert(tick_size);
            check_tick_multiple(instrument, configured, tick_size)?;
            spec.kraken_futures.insert(
                instrument.clone(),
                KrakenFuturesRules {
                    tick_size,
                    price_precision: definition.price_precision,
                    maker_protection_millis: definition.maker_protection_millis.unwrap_or(0),
                },
            );
        }
        spec.validate_with_registry(validation_registry)?;
        spec.resolve_recorded_ticks()?;
        if spec.ignore_drawdown_limits {
            for case in &mut spec.strategy_cases {
                let limits = &mut case.strategy.pnl_monitor_params;
                limits.drawdown_reduce = None;
                limits.drawdown_shutdown = None;
            }
        }
        let fees_bps = spec.with_recorded_builder_fees(raw.fees_bps)?;
        spec.fees = resolve_fees(&spec.simulators, &fees_bps)?;
        for case in &mut spec.strategy_cases {
            if case.simulators.is_empty() {
                case.simulators = spec.simulators.clone();
            }
            case.fees = resolve_fees(&case.simulators, &fees_bps)?;
        }
        spec.resolve_pendle_lob_precision()?;
        let order_rules = spec.resolve_order_rules(&futures_sizes)?;
        let simulated: BTreeSet<&InstrumentId> = spec
            .simulators
            .iter()
            .map(|simulator| &simulator.instrument)
            .collect();
        // A static hedge is marked and settles even without an order
        // simulator. Cases already have their effective overrides.
        let mut exposed = simulated.clone();
        for case in &spec.strategy_cases {
            exposed.extend(
                case.starting_positions
                    .iter()
                    .filter_map(|(id, &position)| (position != 0.0).then_some(id)),
            );
        }
        if let Some(id) = (spec.holder_rewards.keys()).find(|id| !exposed.contains(id)) {
            bail!("holder_rewards.{id} is neither simulated nor held at the start");
        }
        check_order_quota(&spec.order_quota, &simulated)?;
        let mut settlements = Schedule::new();
        if raw.include_funding {
            let root = raw
                .funding_root
                .or_else(|| std::env::var_os("MONTE_FUNDING_ROOT").map(PathBuf::from))
                .unwrap_or_else(|| spec.market_data_root.with_file_name("univ"));
            let funding = monte_market_data::funding::load(
                &root,
                exposed.iter().copied(),
                spec.start_ns,
                spec.end_ns,
            )?;
            add_funding(&mut settlements, funding);
        }
        if raw.include_yield {
            add_yield(
                &mut settlements,
                &spec.market_data_root,
                exposed.into_iter(),
                spec.start_ns,
                spec.end_ns,
                raw.yield_fee_rate.unwrap_or(DEFAULT_YIELD_FEE_RATE),
            )?;
        }
        let maker_rewards = (!raw.maker_rewards.is_empty())
            .then(|| {
                MakerRewards::load(
                    &spec.market_data_root,
                    &raw.maker_rewards,
                    &simulated,
                    spec.start_ns,
                    spec.end_ns,
                )
            })
            .transpose()?;
        let gas = resolve_gas(&simulated, &raw.gas, |instrument| {
            recorded_base_asset(&spec.market_data_root, instrument.as_str())
                .with_context(|| format!("failed to read {instrument}'s recorded base asset"))
        })?;
        Ok(Self {
            order_rules,
            gas,
            settlements,
            maker_rewards,
            ..spec
        })
    }

    /// Reads what the archives the run replays recorded about their markets.
    fn recording_reader(&self) -> Result<HistoricalMarketDataReader> {
        let feed_sources =
            super::run::combined_feed_sources(&self.strategy_cases, &self.instruments)?;
        Ok(
            HistoricalMarketDataReader::new(Some(self.market_data_root.clone()))?
                .with_feed_sources(feed_sources),
        )
    }

    /// `fees_bps` with the sides it leaves out for a Hyperliquid builder dex's
    /// perp, which charges what its deployer set, taken from the recording.
    fn with_recorded_builder_fees(
        &self,
        mut fees_bps: BTreeMap<InstrumentId, FeeBpsSpec>,
    ) -> Result<BTreeMap<InstrumentId, FeeBpsSpec>> {
        let reader = self.recording_reader()?;
        for simulator in &self.simulators {
            let instrument = &simulator.instrument;
            let given = fees_bps.get(instrument).copied().unwrap_or_default();
            let builder_dex_perp = (instrument.as_str())
                .strip_prefix("HYPERLIQUID.")
                .is_some_and(|symbol| symbol.contains('.') && monte_core::is_perp_symbol(symbol));
            if !builder_dex_perp || (given.maker.is_some() && given.taker.is_some()) {
                continue;
            }
            let recorded = reader
                .recorded_hyperliquid_builder_fees(instrument, self.start_ns, self.end_ns)
                .with_context(|| format!("failed to read {instrument}'s recorded fees"))?;
            let Some(recorded) = recorded else {
                eprintln!(
                    "MONTE_SIM_WARNING: {instrument}'s recording does not give one fee for the \
                     whole run, so it pays the standard builder-dex fee; in growth mode it \
                     would pay a tenth (set fees_bps.{instrument} to fix)"
                );
                continue;
            };
            let recorded =
                hyperliquid_builder_fees(recorded.deployer_fee_scale, recorded.growth_mode)
                    .with_context(|| {
                        format!(
                            "{instrument} recorded a deployer_fee_scale of {}, not from 0 to 10",
                            recorded.deployer_fee_scale
                        )
                    })?;
            fees_bps.insert(
                instrument.clone(),
                FeeBpsSpec {
                    maker: given.maker.or(Some(recorded.maker_bps())),
                    taker: given.taker.or(Some(recorded.taker_bps())),
                    ..given
                },
            );
        }
        Ok(fees_bps)
    }

    /// Read each `PENDLELOB` market's precision from every segment the
    /// simulator replays. Warmup counts: its images fill the first book.
    fn resolve_pendle_lob_precision(&mut self) -> Result<()> {
        let (start, end) = super::run::replay_window(self);
        for simulator in &self.simulators {
            let instrument = &simulator.instrument;
            if SourceExchange::from_instrument(instrument) != SourceExchange::PendleLob {
                continue;
            }
            if let Some(precision_decimal) = recorded_pendle_lob_precision_decimal(
                &self.market_data_root,
                instrument.as_str(),
                start,
                end,
            )? {
                self.pendle_lob_precision_decimals
                    .insert(instrument.clone(), precision_decimal);
            }
        }
        Ok(())
    }

    /// Resolve each simulated instrument's tick size from the segments
    /// overlapping `[start_ns, end_ns]`, extending the Kraken Futures rule to
    /// every other venue with a single fixed recorded tick.
    fn resolve_recorded_ticks(&mut self) -> Result<()> {
        let reader = self.recording_reader()?;
        let simulated: Vec<InstrumentId> = self
            .simulators
            .iter()
            .map(|simulator| simulator.instrument.clone())
            .collect();
        for instrument in simulated {
            if self.kraken_futures.contains_key(&instrument) {
                continue;
            }
            let RecordedTicks {
                sizes: recorded,
                partial,
            } = reader
                .recorded_ticks(&instrument, self.start_ns, self.end_ns)
                .with_context(|| format!("failed to read {instrument}'s recorded tick size"))?;
            if recorded.is_empty() {
                if !self.tick_sizes.contains_key(&instrument) {
                    eprintln!(
                        "MONTE_SIM_WARNING: {instrument} has no recorded tick size; \
                         using default_tick_size {} (set tick_sizes.{instrument} to fix)",
                        self.default_tick_size
                    );
                }
                continue;
            }
            if let Some(&configured) = self.tick_sizes.get(&instrument) {
                for &tick_size in &recorded {
                    check_tick_multiple(&instrument, configured, tick_size)?;
                }
            } else if recorded.len() == 1 {
                if partial {
                    eprintln!(
                        "MONTE_SIM_WARNING: {instrument} has a recorded tick size for only part \
                         of the replay; using {} throughout (set tick_sizes.{instrument} to fix)",
                        recorded[0]
                    );
                }
                self.tick_sizes.insert(instrument, recorded[0]);
            } else {
                let values = recorded
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                bail!(
                    "{instrument} recorded tick size changed during replay ({values}); \
                     set tick_sizes.{instrument} to a common multiple"
                );
            }
        }
        Ok(())
    }

    /// The rules of every simulated instrument and every one the spec gives
    /// rules for, each field from the spec if it gives it, else from the
    /// recording. Hyperliquid main-dex perp (10 USDC) and HIP-4 outcome (1 USDC)
    /// minimums, which recordings do not carry, are the ones live order entry
    /// applies. An instrument with none of these has none.
    fn resolve_order_rules(
        &self,
        futures_sizes: &BTreeMap<InstrumentId, monte_market_data::replay::RecordedSizeRules>,
    ) -> Result<BTreeMap<InstrumentId, OrderSizeRules>> {
        let instruments: BTreeSet<&InstrumentId> = self
            .simulators
            .iter()
            .map(|simulator| &simulator.instrument)
            .chain(self.size_steps.keys())
            .chain(self.min_order_notionals.keys())
            .collect();
        // A signal-only feed can seed strategy state from a prior listing
        // just as a simulated instrument can seed the exchange book.
        let mut window = None;
        let mut rules = BTreeMap::new();
        for instrument in instruments
            .iter()
            .copied()
            .chain(self.instruments.iter().filter(|id| {
                !instruments.contains(id)
                    && SourceExchange::from_instrument(id) == SourceExchange::Phoenix
            }))
        {
            let recorded = if SourceExchange::from_instrument(instrument) == SourceExchange::Phoenix
            {
                let (start, end) = *window.get_or_insert_with(|| super::run::replay_window(self));
                let sizes = monte_market_data::replay::recorded_phoenix_size_rules(
                    &self.market_data_root,
                    instrument.as_str(),
                    start,
                    end,
                )?;
                if !instruments.contains(instrument) {
                    continue;
                }
                sizes.unwrap_or_default()
            } else if SourceExchange::from_instrument(instrument) == SourceExchange::KrakenFutures {
                futures_sizes.get(instrument).copied().unwrap_or_default()
            } else {
                recorded_size_rules(&self.market_data_root, instrument.as_str())
                    .with_context(|| format!("failed to read {instrument}'s recorded size rules"))?
                    .unwrap_or_default()
            };
            let mut instrument_rules = build_order_rules(
                instrument,
                self.size_steps.get(instrument).copied(),
                self.min_order_notionals
                    .get(instrument)
                    .copied()
                    .or(recorded.min_notional),
            );
            instrument_rules.size_units = instrument_rules.size_units.or(recorded.size_units);
            instrument_rules.min_quantity = recorded.min_quantity.unwrap_or(0.0);
            if instrument_rules != OrderSizeRules::default() {
                rules.insert(instrument.clone(), instrument_rules);
            }
        }
        Ok(rules)
    }

    fn validate_with_registry(&self, validation_registry: &ValidationRegistry) -> Result<()> {
        if self.strategy_cases.is_empty() {
            bail!("simulation requires at least one strategy case");
        }
        let mut case_names = BTreeSet::new();
        let mut output_paths = BTreeSet::new();
        for case in &self.strategy_cases {
            if let Some(path) = case.output.paths().find(|path| !output_paths.insert(*path)) {
                bail!(
                    "{}: output {} is written by another output of the run",
                    case.name,
                    path.display()
                );
            }
            if case.name.is_empty() {
                bail!("simulation strategy case names cannot be empty");
            }
            if !case_names.insert(case.name.clone()) {
                bail!("duplicate simulation strategy case name {}", case.name);
            }
            case.strategy.validate_with_registry(validation_registry)?;
            if let Some((instrument, position)) = case
                .starting_positions
                .iter()
                .find(|(_, position)| !position.is_finite())
            {
                bail!(
                    "{}: starting_positions.{instrument} must be finite, not {position}",
                    case.name
                );
            }
        }
        if self.instruments.is_empty() {
            bail!("simulation requires at least one feed instrument");
        }
        validate_order_size_inputs(&self.size_steps, &self.min_order_notionals)?;
        if self.start_ns >= self.end_ns {
            bail!("start_ns must be less than end_ns");
        }
        if self.init_ns.is_some_and(|init_ns| init_ns > self.start_ns) {
            bail!("init_ns must be less than or equal to start_ns");
        }
        if self.default_tick_size <= 0.0 || !self.default_tick_size.is_finite() {
            bail!("default_tick_size must be positive and finite");
        }
        if self.simulators.is_empty() {
            bail!("simulation requires at least one simulator");
        }
        self.validate_simulators(&self.simulators, None)?;
        let shared: BTreeSet<&InstrumentId> = self
            .simulators
            .iter()
            .map(|simulator| &simulator.instrument)
            .collect();
        for case in &self.strategy_cases {
            if case.simulators.is_empty() {
                continue;
            }
            let mut seen = BTreeSet::new();
            for simulator in &case.simulators {
                if !seen.insert(&simulator.instrument) {
                    bail!(
                        "strategy case {}: duplicate simulator for {}",
                        case.name,
                        simulator.instrument
                    );
                }
            }
            for instrument in &shared {
                if !seen.contains(instrument) {
                    bail!(
                        "strategy case {}: simulators missing {}",
                        case.name,
                        instrument
                    );
                }
            }
            for instrument in &seen {
                if !shared.contains(instrument) {
                    bail!(
                        "strategy case {}: simulators include unexpected {}",
                        case.name,
                        instrument
                    );
                }
            }
            self.validate_simulators(&case.simulators, Some(&case.name))?;
        }
        Ok(())
    }

    fn validate_simulators(
        &self,
        simulators: &[SimulatorSpec],
        case_name: Option<&str>,
    ) -> Result<()> {
        let prefix = case_name.map_or_else(String::new, |name| format!("strategy case {name}: "));
        // The simulator queues behind venue order ids on an order-by-order
        // venue, and behind a level's quantity on a level venue that has a
        // fill model. A venue without one, including a dynamic-fee pool such as
        // SLIPSTREAM, is refused: an order there would join an empty queue.
        if let Some(simulator) = simulators
            .iter()
            .find(|simulator| !OrderBookExchangeSimulator::simulates(&simulator.instrument))
        {
            bail!(
                "{prefix}cannot simulate {}: this venue has no fill model",
                simulator.instrument
            );
        }
        if let Some(simulator) = simulators.iter().find(|simulator| {
            simulator.timing.clock() == SimulatorClock::Venue
                && !supports_venue_time(&simulator.instrument)
        }) {
            bail!(
                "{prefix}cannot simulate {} on venue time because replay supplies no venue timestamps",
                simulator.instrument
            );
        }
        for simulator in simulators {
            simulator
                .validate_latency_trace(self.start_ns, self.end_ns)
                .map_err(|error| anyhow!("{prefix}{error}"))?;
        }
        if let Some(simulator) = simulators.iter().find(|simulator| {
            simulator.order_entry_mode == OrderEntryMode::SplitMakerTaker
                && (SourceExchange::from_instrument(&simulator.instrument)
                    != SourceExchange::Lighter
                    || !matches!(
                        simulator.account_type,
                        None | Some(AccountTypeSpec::Premium)
                    ))
        }) {
            bail!(
                "{prefix}split_maker_taker requires Lighter Premium on {}",
                simulator.instrument
            );
        }
        if let Some(simulator) = simulators.iter().find(|simulator| {
            simulator.account_type.is_some()
                && SourceExchange::from_instrument(&simulator.instrument) != SourceExchange::Lighter
        }) {
            bail!(
                "{prefix}cannot set account_type on {}: account_type is only supported on Lighter",
                simulator.instrument
            );
        }
        if let Some(simulator) = simulators.iter().find(|simulator| {
            !simulator
                .timing
                .level_queue_model
                .supports(&simulator.instrument)
        }) {
            bail!(
                "{prefix}cannot use level_queue_model pendle_front on {}: it is only supported on PENDLELOB",
                simulator.instrument
            );
        }
        Ok(())
    }
}

fn check_tick_multiple(instrument: &InstrumentId, configured: f64, tick_size: f64) -> Result<()> {
    let ticks = configured / tick_size;
    if !ticks.is_finite() || ticks.round() < 1.0 || (ticks - ticks.round()).abs() > ticks * 1e-9 {
        bail!("{instrument} tick_size {configured} must be a positive multiple of {tick_size}");
    }
    Ok(())
}

/// Every simulated instrument's fees, each side from `overrides` if it gives
/// it, else from the instrument's default (or Lighter's `account_type` tier
/// default). An instrument with no default must give both: simulating it at
/// zero fees would overstate its PnL unnoticed.
fn resolve_fees(
    simulators: &[SimulatorSpec],
    overrides: &BTreeMap<InstrumentId, FeeBpsSpec>,
) -> Result<BTreeMap<InstrumentId, SimulatedFees>> {
    resolve_fees_by_instrument(
        simulators
            .iter()
            .map(|simulator| (&simulator.instrument, simulator.account_type)),
        overrides,
    )
}

/// Every simulated instrument's fees, each side from `overrides` if it gives
/// it, else from the instrument's default. An instrument with no default must
/// give both: simulating it at zero fees would overstate its PnL unnoticed.
pub(crate) fn resolve_fees_for_instruments<'a>(
    instruments: impl IntoIterator<Item = &'a InstrumentId>,
    overrides: &BTreeMap<InstrumentId, FeeBpsSpec>,
) -> Result<BTreeMap<InstrumentId, SimulatedFees>> {
    resolve_fees_by_instrument(
        instruments.into_iter().map(|instrument| (instrument, None)),
        overrides,
    )
}

fn resolve_fees_by_instrument<'a>(
    instruments: impl IntoIterator<Item = (&'a InstrumentId, Option<AccountTypeSpec>)>,
    overrides: &BTreeMap<InstrumentId, FeeBpsSpec>,
) -> Result<BTreeMap<InstrumentId, SimulatedFees>> {
    let simulated: BTreeMap<&InstrumentId, Option<AccountTypeSpec>> =
        instruments.into_iter().collect();
    if let Some(instrument) = overrides.keys().find(|key| !simulated.contains_key(key)) {
        bail!("fees_bps.{instrument} is not a simulated instrument");
    }
    simulated
        .into_iter()
        .map(|(instrument, account_type)| {
            let given = overrides.get(instrument).copied().unwrap_or_default();
            let is_pendle_lob =
                SourceExchange::from_instrument(instrument) == SourceExchange::PendleLob;
            if let Some(bps) = given.taker_per_year {
                if !is_pendle_lob {
                    bail!("fees_bps.{instrument}.taker_per_year is only for PENDLELOB");
                }
                if given.taker.is_some() {
                    bail!("fees_bps.{instrument} must set either taker or taker_per_year");
                }
                if !(0.0..=MAX_PENDLE_TAKER_FEE_PER_YEAR_BPS).contains(&bps) {
                    bail!(
                        "fees_bps.{instrument}.taker_per_year must be in bps, from 0 to \
                         {MAX_PENDLE_TAKER_FEE_PER_YEAR_BPS} (20 is 0.2% a year), not {bps}"
                    );
                }
            }
            let default = match account_type {
                Some(AccountTypeSpec::Premium) => Some(LIGHTER_PREMIUM_FEE_BPS),
                Some(AccountTypeSpec::Standard) => Some(LIGHTER_STANDARD_FEE_BPS),
                Some(AccountTypeSpec::Plus) => Some(LIGHTER_PLUS_FEE_BPS),
                // Makers pay nothing, and the simulator computes the taker fee.
                None if given.taker_per_year.is_some() => Some(FeeBps::ZERO),
                None => default_fee_bps(instrument.as_str()),
            };
            let side = |given: Option<f64>, default: Option<f64>, name: &str| {
                let bps = given.or(default).with_context(|| {
                    let hint = if is_pendle_lob && name == "taker" {
                        " or taker_per_year"
                    } else {
                        ""
                    };
                    format!(
                        "{instrument} has no default {name} fee; \
                         set fees_bps.{instrument}.{name}{hint}"
                    )
                })?;
                if !valid_fee_bps(bps) {
                    bail!(
                        "fees_bps.{instrument}.{name} must be in bps, finite and below \
                         {MAX_FEE_BPS} in magnitude (2.5 is 0.025%), not {bps}"
                    );
                }
                Ok(bps)
            };
            let maker = side(given.maker, default.map(FeeBps::maker_bps), "maker")?;
            let taker = side(given.taker, default.map(FeeBps::taker_bps), "taker")?;
            let flat = FeeBps::new(maker, taker).map_err(anyhow::Error::msg)?;
            let flat = if given.taker.is_none() && default.is_some_and(FeeBps::uses_pool_input_fee)
            {
                flat.with_pool_input_fee()
            } else {
                flat
            };
            let taker_per_year = given.taker_per_year;
            Ok((
                instrument.clone(),
                SimulatedFees {
                    flat,
                    taker_per_year,
                },
            ))
        })
        .collect()
}

impl RawSimulationSpec {
    fn load_simulators(&self) -> Result<Vec<SimulatorSpec>> {
        match (&self.simulator, self.simulators.is_empty()) {
            (Some(simulator), true) => Ok(vec![simulator.clone()]),
            (None, false) => Ok(self.simulators.clone()),
            (Some(_), false) => {
                bail!("simulation must specify either simulator or simulators, not both")
            }
            (None, true) => bail!("simulation requires simulator"),
        }
    }

    fn load_strategy_cases(&self, config_path: &Path) -> Result<Vec<SimulationStrategyCaseSpec>> {
        if self.strategy_cases.is_empty() {
            let output = self.output.clone().unwrap_or_default();
            let strategy = load_strategy_choice(config_path, &self.strategy_path, "simulation")?;
            return Ok(vec![SimulationStrategyCaseSpec {
                name: "default".to_owned(),
                strategy,
                output,
                starting_positions: self.starting_positions.clone(),
                simulators: Vec::new(),
                fees: BTreeMap::new(),
            }]);
        }

        if self.strategy_path.is_some() || self.output.is_some() {
            bail!(
                "simulation must specify either top-level strategy_path/output or strategy_cases, not both"
            );
        }

        self.strategy_cases
            .iter()
            .enumerate()
            .map(|(index, case)| {
                let name = case
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("strategy_{}", index + 1));
                let strategy = load_strategy_choice(
                    config_path,
                    &case.strategy_path,
                    "simulation strategy case",
                )?;
                let simulators = match &case.simulators {
                    Some(list) if list.is_empty() => {
                        bail!("strategy case {name}: simulators cannot be empty");
                    }
                    Some(list) => list.clone(),
                    None => Vec::new(),
                };
                Ok(SimulationStrategyCaseSpec {
                    name,
                    strategy,
                    output: case.output.clone(),
                    starting_positions: case
                        .starting_positions
                        .clone()
                        .unwrap_or_else(|| self.starting_positions.clone()),
                    simulators,
                    fees: BTreeMap::new(),
                })
            })
            .collect()
    }
}

fn load_strategy_choice(
    config_path: &Path,
    strategy_path: &Option<PathBuf>,
    context: &str,
) -> Result<StrategyConfig> {
    match strategy_path {
        Some(strategy_path) => load_strategy_config(config_path, strategy_path),
        None => bail!("{context} requires strategy_path"),
    }
}

fn load_strategy_config(config_path: &Path, strategy_path: &Path) -> Result<StrategyConfig> {
    let resolved_path = if strategy_path.is_absolute() {
        strategy_path.to_path_buf()
    } else {
        config_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(strategy_path)
    };
    let input = fs::read_to_string(&resolved_path)
        .with_context(|| format!("failed to read {}", resolved_path.display()))?;
    serde_json::from_str(&input)
        .with_context(|| format!("failed to parse {}", resolved_path.display()))
}

#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "RawSimulatorSpec")]
pub(crate) struct SimulatorSpec {
    pub(crate) instrument: InstrumentId,
    pub(crate) timing: OrderBookExchangeSimulatorConfig,
    pub(crate) account_type: Option<AccountTypeSpec>,
    pub(crate) order_entry_mode: OrderEntryMode,
    /// Recorded latency, in place of `timing`'s for the legs it samples.
    pub(crate) latency_trace: Option<Arc<LatencyTrace>>,
}

impl SimulatorSpec {
    /// A leg with no sample in the run would be timed by one sample from
    /// outside it throughout, as a trace of another session would be.
    fn validate_latency_trace(&self, start_ns: Timestamp, end_ns: Timestamp) -> Result<()> {
        let Some(trace) = &self.latency_trace else {
            return Ok(());
        };
        for leg in LatencyLeg::ALL {
            if let Some((first, last)) = trace.span(leg)
                && !trace.covers(leg, start_ns, end_ns)
            {
                bail!(
                    "latency_model.{} on {} has no sample from start_ns {start_ns} to end_ns \
                     {end_ns}; its samples run from {first} to {last}",
                    leg.name(),
                    self.instrument
                );
            }
        }
        Ok(())
    }
}

/// A leg's samples as `[departure ns, latency ns]`.
type LatencySamples = Vec<(Timestamp, Timestamp)>;

/// See `monte_simulator::LatencyModel`. Every latency is required, so that a
/// zero is always a choice.
#[derive(Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum LatencyModelSpec {
    ConstantReceive {
        alo_submit_ms: u64,
        non_alo_submit_ms: u64,
        cancel_ms: u64,
        #[serde(default)]
        fill_delta_vs_md_ms: i64,
    },
    ConstantVenue {
        alo_submit_ms: u64,
        non_alo_submit_ms: u64,
        cancel_ms: u64,
        response_ms: u64,
    },
    /// Recorded latency on venue time. A leg without samples needs a fallback.
    RecordedVenue {
        #[serde(default)]
        alo_submit: LatencySamples,
        #[serde(default)]
        non_alo_submit: LatencySamples,
        #[serde(default)]
        cancel: LatencySamples,
        #[serde(default)]
        response: LatencySamples,
        fallback_alo_submit_ms: Option<u64>,
        fallback_non_alo_submit_ms: Option<u64>,
        fallback_cancel_ms: Option<u64>,
        fallback_response_ms: Option<u64>,
    },
}

impl LatencyModelSpec {
    /// The constant latencies, and the recorded ones that replace them.
    fn into_parts(self) -> Result<(LatencyModel, Option<LatencyTrace>), String> {
        match self {
            Self::ConstantReceive {
                alo_submit_ms,
                non_alo_submit_ms,
                cancel_ms,
                fill_delta_vs_md_ms,
            } => Ok((
                LatencyModel::ConstantReceive {
                    request: RequestLatency {
                        alo_submit_ms,
                        non_alo_submit_ms,
                        cancel_ms,
                    },
                    fill_delta_vs_md_ms,
                },
                None,
            )),
            Self::ConstantVenue {
                alo_submit_ms,
                non_alo_submit_ms,
                cancel_ms,
                response_ms,
            } => Ok((
                LatencyModel::ConstantVenue {
                    request: RequestLatency {
                        alo_submit_ms,
                        non_alo_submit_ms,
                        cancel_ms,
                    },
                    response_ms,
                },
                None,
            )),
            Self::RecordedVenue {
                alo_submit,
                non_alo_submit,
                cancel,
                response,
                fallback_alo_submit_ms,
                fallback_non_alo_submit_ms,
                fallback_cancel_ms,
                fallback_response_ms,
            } => {
                let mut trace = LatencyTrace::default();
                let mut leg = |leg: LatencyLeg, samples: LatencySamples, fallback: Option<u64>| {
                    // A sampled leg never uses its constant.
                    let constant_ms = match fallback {
                        None if samples.is_empty() => {
                            let name = leg.name();
                            return Err(format!(
                                "latency_model has no {name} samples, so it needs \
                                 fallback_{name}_ms"
                            ));
                        }
                        fallback => fallback.unwrap_or(0),
                    };
                    let samples = samples
                        .into_iter()
                        .map(|(departed, latency_ns)| LatencySample {
                            departed,
                            latency_ns,
                        });
                    trace = std::mem::take(&mut trace)
                        .with_leg(leg, samples)
                        .map_err(|error| error.to_string())?;
                    Ok(constant_ms)
                };
                let request = RequestLatency {
                    alo_submit_ms: leg(LatencyLeg::AloSubmit, alo_submit, fallback_alo_submit_ms)?,
                    non_alo_submit_ms: leg(
                        LatencyLeg::NonAloSubmit,
                        non_alo_submit,
                        fallback_non_alo_submit_ms,
                    )?,
                    cancel_ms: leg(LatencyLeg::Cancel, cancel, fallback_cancel_ms)?,
                };
                let response_ms = leg(LatencyLeg::Response, response, fallback_response_ms)?;
                if LatencyLeg::ALL.iter().all(|leg| trace.span(*leg).is_none()) {
                    return Err("latency_model has no samples; use constant_venue".to_owned());
                }
                Ok((
                    LatencyModel::ConstantVenue {
                        request,
                        response_ms,
                    },
                    Some(trace),
                ))
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSimulatorSpec {
    instrument: InstrumentId,
    latency_model: LatencyModelSpec,
    /// See `OrderBookExchangeSimulatorConfig::level_queue_model`.
    #[serde(default)]
    level_queue_model: LevelQueueModelSpec,
    /// See `OrderBookExchangeSimulatorConfig::fill_on_book_cross`.
    #[serde(default)]
    fill_on_book_cross: Option<bool>,
    /// Lighter only: `"premium"` (default), `"standard"`, or `"plus"`.
    #[serde(default)]
    account_type: Option<AccountTypeSpec>,
    #[serde(default)]
    order_entry_mode: OrderEntryMode,
}

impl TryFrom<RawSimulatorSpec> for SimulatorSpec {
    type Error = String;

    fn try_from(raw: RawSimulatorSpec) -> Result<Self, String> {
        let (latency_model, latency_trace) = raw
            .latency_model
            .into_parts()
            .map_err(|error| format!("{}: {error}", raw.instrument))?;
        Ok(Self {
            instrument: raw.instrument,
            timing: OrderBookExchangeSimulatorConfig::with_latency_model(latency_model)
                .with_level_queue_model(raw.level_queue_model.0)
                .with_fill_on_book_cross(raw.fill_on_book_cross.unwrap_or(true)),
            account_type: raw.account_type,
            order_entry_mode: raw.order_entry_mode,
            latency_trace: latency_trace.map(Arc::new),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OrderEntryMode {
    #[default]
    SingleKey,
    SplitMakerTaker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AccountTypeSpec {
    Premium,
    Standard,
    Plus,
}

impl From<AccountTypeSpec> for LighterAccountType {
    fn from(account_type: AccountTypeSpec) -> Self {
        match account_type {
            AccountTypeSpec::Premium => Self::Premium,
            AccountTypeSpec::Standard => Self::Standard,
            AccountTypeSpec::Plus => Self::Plus,
        }
    }
}

/// A `monte_simulator::LevelQueueModel` as configs write it: an object with a
/// `type` and that model's own parameters.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct LevelQueueModelSpec(pub(crate) LevelQueueModel);

/// Reads `type`, then the rest as that model's parameters. Not serde's
/// `#[serde(tag = "type")]`, which refuses decimals here: see
/// `monte_config::ActorConfig`.
impl<'de> Deserialize<'de> for LevelQueueModelSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Power {
            #[serde(default = "default_cancel_ahead_exponent")]
            cancel_ahead_exponent: f64,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RiskAverse {}

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct PendleFront {}

        const TYPES: &[&str] = &["power", "risk_averse", "pendle_front"];
        let mut value = Value::deserialize(deserializer)?;
        let object = value.as_object_mut().ok_or_else(|| {
            de::Error::custom("level_queue_model must be an object such as {\"type\": \"power\"}")
        })?;
        let model_type = object
            .remove("type")
            .ok_or_else(|| de::Error::missing_field("type"))?;
        let model = match model_type.as_str() {
            Some("power") => Power::deserialize(value).map(|power| LevelQueueModel::Power {
                cancel_ahead_exponent: power.cancel_ahead_exponent,
            }),
            Some("risk_averse") => {
                RiskAverse::deserialize(value).map(|RiskAverse {}| LevelQueueModel::RiskAverse)
            }
            Some("pendle_front") => {
                PendleFront::deserialize(value).map(|PendleFront {}| LevelQueueModel::PendleFront)
            }
            Some(other) => return Err(de::Error::unknown_variant(other, TYPES)),
            None => return Err(de::Error::custom("level_queue_model.type must be a string")),
        };
        model.map(Self).map_err(de::Error::custom)
    }
}

fn default_cancel_ahead_exponent() -> f64 {
    DEFAULT_CANCEL_AHEAD_EXPONENT
}

/// The files a run writes: each one only when its path is given. The summary
/// does not need any of the CSVs, and a long run's rows cost time and disk.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutputSpec {
    /// Strategy submits, cancels, modifies, and IOC submits.
    #[serde(default)]
    pub(crate) actions_csv: Option<PathBuf>,
    /// Every simulated response but fills: accepts, rejects, cancel
    /// responses, and expirations.
    #[serde(default)]
    pub(crate) responses_csv: Option<PathBuf>,
    /// Fills, with the same columns as `responses_csv`.
    #[serde(default)]
    pub(crate) fills_csv: Option<PathBuf>,
    /// One row when the run is ready and one per Strategy mode change.
    #[serde(default)]
    pub(crate) states_csv: Option<PathBuf>,
    /// The case's summary, as the run prints it, written once the run
    /// succeeds.
    #[serde(default)]
    pub(crate) summary_json: Option<PathBuf>,
}

impl OutputSpec {
    fn paths(&self) -> impl Iterator<Item = &PathBuf> {
        [
            &self.actions_csv,
            &self.responses_csv,
            &self.fills_csv,
            &self.states_csv,
            &self.summary_json,
        ]
        .into_iter()
        .flatten()
    }
}

/// Validate per-instrument `size_steps` and `min_order_notionals` overrides.
pub(crate) fn validate_order_size_inputs(
    size_steps: &BTreeMap<InstrumentId, f64>,
    min_order_notionals: &BTreeMap<InstrumentId, f64>,
) -> Result<()> {
    for (instrument, step) in size_steps {
        if size_units_for_step(*step).is_none() {
            bail!("size_steps.{instrument} must be 1/N or a whole number, not {step}");
        }
    }
    if let Some((instrument, minimum)) = min_order_notionals
        .iter()
        .find(|(_, minimum)| !(minimum.is_finite() && **minimum >= 0.0))
    {
        bail!("min_order_notionals.{instrument} must be finite and not negative, not {minimum}");
    }
    Ok(())
}

/// The minimum order value of a venue whose recordings do not hold it.
fn unrecorded_min_notional(instrument: &InstrumentId) -> Option<f64> {
    match SourceExchange::from_instrument(instrument) {
        SourceExchange::AftermathPerps => Some(aftermath_perps::MIN_ORDER_NOTIONAL),
        SourceExchange::HelloTrade => Some(hellotrade::MIN_ORDER_NOTIONAL),
        _ => hyperliquid::min_order_notional(instrument.as_str()),
    }
}

/// Build an instrument's [`OrderSizeRules`] from explicit overrides and venue defaults.
pub(crate) fn build_order_rules(
    instrument: &InstrumentId,
    size_step: Option<f64>,
    min_notional: Option<f64>,
) -> OrderSizeRules {
    OrderSizeRules {
        size_units: size_step.and_then(size_units_for_step),
        min_notional: min_notional
            .or_else(|| unrecorded_min_notional(instrument))
            .unwrap_or(0.0),
        min_quantity: 0.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn a_book_cross_fills_orders_unless_the_spec_says_not_to() {
        for (field, expected) in [
            ("", true),
            (r#", "fill_on_book_cross": true"#, true),
            (r#", "fill_on_book_cross": false"#, false),
        ] {
            let spec: SimulatorSpec = serde_json::from_str(&format!(
                r#"{{"instrument": "BYBIT.BTCUSDTP", "latency_model": {{"type": "constant_receive",
                "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}{field}}}"#
            ))
            .unwrap();
            assert_eq!(spec.timing.fill_on_book_cross, expected);
        }
    }

    /// From text, as a config is read: a parsed `Value` hides numbers that
    /// `arbitrary_precision` keeps from reading as an f64.
    #[test]
    fn level_queue_model_takes_only_its_own_parameters() {
        let parse = |model: &str| {
            serde_json::from_str::<SimulatorSpec>(&format!(
                r#"{{"instrument": "BYBIT.BTCUSDTP", "latency_model": {{"type": "constant_receive",
                "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}{model}}}"#
            ))
            .map(|spec| spec.timing.level_queue_model)
        };
        let power = |cancel_ahead_exponent| LevelQueueModel::Power {
            cancel_ahead_exponent,
        };
        for (model, expected) in [
            ("", power(2.0)),
            (r#", "level_queue_model": {"type": "power"}"#, power(2.0)),
            (
                r#", "level_queue_model": {"type": "power", "cancel_ahead_exponent": 3}"#,
                power(3.0),
            ),
            (
                r#", "level_queue_model": {"type": "power", "cancel_ahead_exponent": 1.5}"#,
                power(1.5),
            ),
            (
                r#", "level_queue_model": {"type": "power", "cancel_ahead_exponent": 1e-05}"#,
                power(1e-5),
            ),
            (
                r#", "level_queue_model": {"type": "risk_averse"}"#,
                LevelQueueModel::RiskAverse,
            ),
            (
                r#", "level_queue_model": {"type": "pendle_front"}"#,
                LevelQueueModel::PendleFront,
            ),
        ] {
            assert_eq!(parse(model).unwrap(), expected, "{model}");
        }
        for (model, reason) in [
            (
                r#", "level_queue_model": {"type": "risk_averse", "cancel_ahead_exponent": 2.0}"#,
                "unknown field `cancel_ahead_exponent`",
            ),
            (
                r#", "level_queue_model": {"type": "pendle_front", "cancel_ahead_exponent": 2.0}"#,
                "unknown field `cancel_ahead_exponent`",
            ),
            (
                r#", "level_queue_model": {"type": "other"}"#,
                "unknown variant `other`",
            ),
            // The form before each model held its own parameters.
            (
                r#", "level_queue_model": "risk_averse""#,
                "level_queue_model must be an object",
            ),
            (
                r#", "level_cancel_ahead_exponent": 2.0"#,
                "unknown field `level_cancel_ahead_exponent`",
            ),
        ] {
            let error = parse(model).unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
        }
    }

    fn request_latency(
        alo_submit_ms: u64,
        non_alo_submit_ms: u64,
        cancel_ms: u64,
    ) -> RequestLatency {
        RequestLatency {
            alo_submit_ms,
            non_alo_submit_ms,
            cancel_ms,
        }
    }

    fn simulator_timed(latency_model: serde_json::Value) -> serde_json::Result<SimulatorSpec> {
        serde_json::from_value(serde_json::json!({
            "instrument": "LIGHTER.BTCUSDCP",
            "latency_model": latency_model
        }))
    }

    /// Lighter's speed bumps are the caller's to include.
    #[test]
    fn a_latency_model_is_taken_as_given_and_sets_the_clock() {
        let mut model = serde_json::json!({
            "type": "constant_receive",
            "alo_submit_ms": 12, "non_alo_submit_ms": 152, "cancel_ms": 10,
            "fill_delta_vs_md_ms": -5
        });
        let receive = simulator_timed(model.clone()).unwrap().timing;
        let request = request_latency(12, 152, 10);
        assert_eq!(
            receive.latency_model,
            LatencyModel::ConstantReceive {
                request,
                fill_delta_vs_md_ms: -5
            }
        );
        assert_eq!(receive.clock(), SimulatorClock::Receive);

        model.as_object_mut().unwrap().remove("fill_delta_vs_md_ms");
        model["type"] = "constant_venue".into();
        model["response_ms"] = 3.into();
        let venue = simulator_timed(model).unwrap().timing;
        assert_eq!(
            venue.latency_model,
            LatencyModel::ConstantVenue {
                request,
                response_ms: 3
            }
        );
        assert_eq!(venue.clock(), SimulatorClock::Venue);
    }

    #[test]
    fn a_latency_model_needs_every_latency_even_when_zero() {
        for (kind, fields) in [
            (
                "constant_receive",
                &["alo_submit_ms", "non_alo_submit_ms", "cancel_ms"][..],
            ),
            (
                "constant_venue",
                &[
                    "alo_submit_ms",
                    "non_alo_submit_ms",
                    "cancel_ms",
                    "response_ms",
                ],
            ),
        ] {
            let mut model = serde_json::json!({"type": kind});
            for field in fields {
                model[*field] = 0.into();
            }
            simulator_timed(model.clone()).unwrap();
            for field in fields {
                let mut invalid = model.clone();
                invalid.as_object_mut().unwrap().remove(*field);
                let error = simulator_timed(invalid.clone()).unwrap_err().to_string();
                assert!(error.contains(field), "{error}");
                for value in [serde_json::Value::Null, (-1).into(), 0.5.into()] {
                    invalid[*field] = value;
                    assert!(simulator_timed(invalid.clone()).is_err());
                }
            }
        }
    }

    #[test]
    fn a_latency_model_refuses_settings_it_does_not_have() {
        for (kind, field) in [
            ("constant_receive", "response_ms"),
            ("constant_receive", "modify_ms"),
            ("constant_venue", "modify_ms"),
            ("constant_venue", "fill_delta_vs_md_ms"),
        ] {
            let mut model = serde_json::json!({
                "type": kind, "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0
            });
            if kind == "constant_venue" {
                model["response_ms"] = 0.into();
            }
            model[field] = 5.into();
            let error = simulator_timed(model).unwrap_err().to_string();
            assert!(error.contains(field), "{error}");
        }
    }

    /// The error for a setting `latency_model` replaced names `latency_model`.
    #[test]
    fn replaced_latency_settings_are_refused() {
        for field in [
            "submit_latency_ms",
            "submit_latency_to_md_ms",
            "alo_submit_latency_ms",
            "cancel_latency_to_md_ms",
            "response_latency_ms",
            "fill_delta_vs_md_ms",
            "clock",
        ] {
            let error =
                simulation_spec_with("BYBIT.BTCUSDTP", &format!(r#""{field}": 5"#)).unwrap_err();
            let error = format!("{error:#}");
            assert!(
                error.contains(field) && error.contains("`latency_model`"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_size_step_is_one_over_a_whole_number_or_a_whole_number() {
        assert_eq!(size_units_for_step(0.00001), Some(100_000.0));
        assert_eq!(size_units_for_step(0.00000001), Some(100_000_000.0));
        assert_eq!(size_units_for_step(1.0), Some(1.0));
        assert_eq!(size_units_for_step(100.0), Some(0.01));
        for step in [0.3, 2.5, 0.0, -0.01, f64::NAN, f64::INFINITY] {
            assert_eq!(size_units_for_step(step), None, "{step}");
        }
    }

    /// A simulated instrument sizes orders by its recording's rules unless
    /// the spec gives its own, field by field.
    #[test]
    fn simulated_instruments_take_their_size_rules_from_the_recording() {
        let dir = test_dir("recorded-order-rules");
        std::fs::write(dir.join("strategy.json"), minimal_strategy_json()).unwrap();
        let market_data =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        let spec = |rules: &str| {
            let simulation_path = dir.join("simulation.json");
            std::fs::write(
                &simulation_path,
                format!(
                    r#"{{
                      "strategy_path": "strategy.json",
                      "market_data_root": {market_data:?},
                      "instruments": ["CRYSTAL.MONUSDC", "KURU2.MONUSDC"],
                      "start_ns": 1,
                      "end_ns": 2,
                      "default_tick_size": 0.000001,
                      {rules}
                      "simulators": [{{"instrument": "CRYSTAL.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}},
                                     {{"instrument": "KURU2.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}}],
                      "output": {{"actions_csv": "actions.csv", "responses_csv": "responses.csv"}}
                    }}"#
                ),
            )
            .unwrap();
            SimulationSpec::from_path(&simulation_path)
                .unwrap()
                .order_rules
        };

        let recorded = spec("");
        assert_eq!(
            recorded[&InstrumentId::from("KURU2.MONUSDC")],
            OrderSizeRules {
                size_units: Some(1e10),
                min_notional: 10.0,
                min_quantity: 0.0,
            }
        );

        let given = spec(
            r#""min_order_notionals": {"KURU2.MONUSDC": 25}, "size_steps": {"CRYSTAL.MONUSDC": 0.1},"#,
        );
        assert_eq!(
            given[&InstrumentId::from("KURU2.MONUSDC")],
            OrderSizeRules {
                size_units: Some(1e10),
                min_notional: 25.0,
                min_quantity: 0.0,
            }
        );
        assert_eq!(
            given[&InstrumentId::from("CRYSTAL.MONUSDC")].size_units,
            Some(10.0)
        );
    }

    /// Aftermath, HelloTrade and Hyperliquid recordings hold no minimum value.
    #[test]
    fn markets_without_a_recorded_minimum_take_the_live_one() {
        let dir = test_dir("unrecorded-minimums");
        std::fs::write(dir.join("strategy.json"), minimal_strategy_json()).unwrap();
        let spec = |instrument: &str, rules: &str| {
            let simulation_path = dir.join("simulation.json");
            std::fs::write(
                &simulation_path,
                format!(
                    r#"{{
                      "strategy_path": "strategy.json",
                      "market_data_root": "market_data",
                      "instruments": ["{instrument}"],
                      "start_ns": 1,
                      "end_ns": 2,
                      "default_tick_size": 0.001,
                      {rules}
                      "simulators": [{{"instrument": "{instrument}", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}}],
                      "output": {{"actions_csv": "actions.csv", "responses_csv": "responses.csv"}}
                    }}"#
                ),
            )
            .unwrap();
            SimulationSpec::from_path(&simulation_path)
                .unwrap()
                .order_rules[&InstrumentId::from(instrument)]
        };
        assert_eq!(spec("AFPERPS.SUIUSDCP", "").min_notional, 1.0);
        assert_eq!(spec("HELLOTRADE.BTCUSDCP", "").min_notional, 5.0);
        assert_eq!(spec("HYPERLIQUID.BTCUSDCP", "").min_notional, 10.0);
        assert_eq!(
            spec(
                "HYPERLIQUID.BTCUSDCP",
                r#""min_order_notionals": {"HYPERLIQUID.BTCUSDCP": 25},"#,
            )
            .min_notional,
            25.0
        );
        assert_eq!(spec("HYPERLIQUID.OUTCOME.71338_YES", "").min_notional, 1.0);
        assert_eq!(
            spec(
                "HYPERLIQUID.OUTCOME.71338_YES",
                r#""min_order_notionals": {"HYPERLIQUID.OUTCOME.71338_YES": 2.5},"#,
            )
            .min_notional,
            2.5
        );
    }

    #[test]
    fn a_size_step_or_minimum_the_venue_could_not_set_is_refused() {
        let dir = test_dir("refuses-order-rules");
        std::fs::write(dir.join("strategy.json"), minimal_strategy_json()).unwrap();
        for (rules, expected) in [
            (
                r#""size_steps": {"KURU1.MONUSDC": 0.3}"#,
                "size_steps.KURU1.MONUSDC",
            ),
            (
                r#""min_order_notionals": {"KURU1.MONUSDC": -1}"#,
                "min_order_notionals.KURU1.MONUSDC",
            ),
        ] {
            let simulation_path = dir.join("simulation.json");
            std::fs::write(
                &simulation_path,
                format!(
                    r#"{{
                      "strategy_path": "strategy.json",
                      "market_data_root": "/data/market_data",
                      "instruments": ["KURU1.MONUSDC"],
                      "start_ns": 1,
                      "end_ns": 2,
                      "default_tick_size": 0.000001,
                      {rules},
                      "simulator": {{"instrument": "KURU1.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}},
                      "output": {{"actions_csv": "actions.csv", "responses_csv": "responses.csv"}}
                    }}"#
                ),
            )
            .unwrap();
            let error = SimulationSpec::from_path(&simulation_path).unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
    }

    /// A run writes only the CSVs it names, and a misspelled output key is
    /// refused rather than silently writing nothing.
    #[test]
    fn an_output_names_only_the_csvs_it_wants() {
        let output = |json: &str| serde_json::from_str::<OutputSpec>(json);
        assert_eq!(output("{}").unwrap().paths().count(), 0);
        let fills_and_states =
            output(r#"{"fills_csv": "fills.csv", "states_csv": "states.csv"}"#).unwrap();
        assert_eq!(
            fills_and_states.paths().collect::<Vec<_>>(),
            [&PathBuf::from("fills.csv"), &PathBuf::from("states.csv")]
        );
        let summary = output(r#"{"summary_json": "summary.json"}"#).unwrap();
        assert_eq!(
            summary.paths().collect::<Vec<_>>(),
            [&PathBuf::from("summary.json")]
        );
        let error = output(r#"{"fill_csv": "fills.csv"}"#).unwrap_err();
        assert!(error.to_string().contains("fill_csv"), "{error}");
    }

    /// Two outputs at one path would write over each other.
    #[test]
    fn two_outputs_cannot_share_a_path() {
        let dir = test_dir("shared-output-path");
        std::fs::write(dir.join("strategy.json"), minimal_strategy_json()).unwrap();
        let simulation_path = dir.join("simulation.json");
        let spec = |cases: &str| {
            std::fs::write(
                &simulation_path,
                format!(
                    r#"{{
                      "market_data_root": "/data/market_data",
                      "instruments": ["KURU1.MONUSDC"],
                      "start_ns": 1,
                      "end_ns": 2,
                      "default_tick_size": 0.000001,
                      "simulator": {{"instrument": "KURU1.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}},
                      "strategy_cases": [{cases}]
                    }}"#
                ),
            )
            .unwrap();
            SimulationSpec::from_path(&simulation_path)
        };
        let case = |name: &str, output: &str| {
            format!(r#"{{"name": "{name}", "strategy_path": "strategy.json", "output": {output}}}"#)
        };

        let within_a_case = spec(&case(
            "a",
            r#"{"fills_csv": "out.csv", "states_csv": "out.csv"}"#,
        ))
        .unwrap_err();
        assert!(
            format!("{within_a_case:#}").contains("out.csv"),
            "{within_a_case:#}"
        );
        let across_cases = spec(&format!(
            "{}, {}",
            case("a", r#"{"fills_csv": "fills.csv"}"#),
            case("b", r#"{"fills_csv": "fills.csv"}"#)
        ))
        .unwrap_err();
        assert!(
            format!("{across_cases:#}").contains("b: output fills.csv"),
            "{across_cases:#}"
        );
        // Cases that write nothing share nothing.
        spec(&format!("{}, {}", case("a", "{}"), case("b", "{}"))).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn loads_strategy_path_relative_to_config() {
        let dir = test_dir("loads-strategy-path");
        let strategy_path = dir.join("strategy.json");
        let simulation_path = dir.join("simulation.json");
        std::fs::write(&strategy_path, minimal_strategy_json()).unwrap();
        std::fs::write(
            &simulation_path,
            r#"{
              "strategy_path": "strategy.json",
              "market_data_root": "/data/market_data",
              "instruments": ["KURU1.MONUSDC"],
              "start_ns": 1,
              "end_ns": 2,
              "default_tick_size": 0.000001,
              "simulator": {
                "instrument": "KURU1.MONUSDC",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}
              },
              "output": {
                "actions_csv": "actions.csv",
                "responses_csv": "responses.csv"
              }
            }"#,
        )
        .unwrap();

        let spec = SimulationSpec::from_path(&simulation_path).unwrap();

        assert_eq!(spec.strategy_cases.len(), 1);
        assert_eq!(spec.strategy_cases[0].name, "default");
        assert_eq!(spec.strategy_cases[0].strategy.feeds.len(), 1);
        assert_eq!(
            spec.strategy_cases[0].strategy.feeds[0].params["instrument"],
            serde_json::json!("KURU1.MONUSDC")
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn loads_named_strategy_cases() {
        let dir = test_dir("loads-strategy-cases");
        let strategy_path = dir.join("strategy.json");
        let simulation_path = dir.join("simulation.json");
        std::fs::write(&strategy_path, minimal_strategy_json()).unwrap();
        std::fs::write(
            &simulation_path,
            r#"{
              "market_data_root": "/data/market_data",
              "instruments": ["KURU1.MONUSDC"],
              "start_ns": 1,
              "end_ns": 2,
              "default_tick_size": 0.000001,
              "simulator": {
                "instrument": "KURU1.MONUSDC",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}
              },
              "strategy_cases": [
                {
                  "name": "edge_1bps",
                  "strategy_path": "strategy.json",
                  "output": {
                    "actions_csv": "edge_1bps/actions.csv",
                    "responses_csv": "edge_1bps/responses.csv"
                  }
                },
                {
                  "name": "edge_2bps",
                  "strategy_path": "strategy.json",
                  "output": {"fills_csv": "edge_2bps/fills.csv"}
                }
              ]
            }"#,
        )
        .unwrap();

        let spec = SimulationSpec::from_path(&simulation_path).unwrap();

        assert_eq!(spec.strategy_cases.len(), 2);
        assert_eq!(spec.strategy_cases[0].name, "edge_1bps");
        assert_eq!(spec.strategy_cases[1].name, "edge_2bps");
        let output = &spec.strategy_cases[1].output;
        assert_eq!(output.fills_csv, Some(PathBuf::from("edge_2bps/fills.csv")));
        assert_eq!(
            (
                &output.actions_csv,
                &output.responses_csv,
                &output.states_csv
            ),
            (&None, &None, &None)
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn loads_multiple_simulators() {
        let dir = test_dir("loads-multiple-simulators");
        let strategy_path = dir.join("strategy.json");
        let simulation_path = dir.join("simulation.json");
        std::fs::write(&strategy_path, minimal_strategy_json()).unwrap();
        std::fs::write(
            &simulation_path,
            r#"{
              "strategy_path": "strategy.json",
              "market_data_root": "/data/market_data",
              "instruments": ["KURU1.MONUSDC", "CRYSTAL.MONUSDC"],
              "start_ns": 1,
              "end_ns": 2,
              "default_tick_size": 0.000001,
              "simulators": [
                {
                  "instrument": "KURU1.MONUSDC",
                  "latency_model": {"type": "constant_receive", "alo_submit_ms": 1, "non_alo_submit_ms": 1, "cancel_ms": 0}
                },
                {
                  "instrument": "CRYSTAL.MONUSDC",
                  "latency_model": {"type": "constant_receive", "alo_submit_ms": 2, "non_alo_submit_ms": 2, "cancel_ms": 0}
                }
              ],
              "output": {
                "actions_csv": "actions.csv",
                "responses_csv": "responses.csv"
              }
            }"#,
        )
        .unwrap();

        let spec = SimulationSpec::from_path(&simulation_path).unwrap();

        assert_eq!(spec.simulators.len(), 2);
        assert_eq!(spec.simulators[0].instrument, "KURU1.MONUSDC".into());
        assert_eq!(
            spec.simulators[0].timing.latency_model,
            LatencyModel::ConstantReceive {
                request: request_latency(1, 1, 0),
                fill_delta_vs_md_ms: 0
            }
        );
        assert_eq!(spec.simulators[1].instrument, "CRYSTAL.MONUSDC".into());
        assert_eq!(
            spec.simulators[1].timing.latency_model,
            LatencyModel::ConstantReceive {
                request: request_latency(2, 2, 0),
                fill_delta_vs_md_ms: 0
            }
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejects_unknown_top_level_fields() {
        let dir = test_dir("rejects-unknown-top-level-fields");
        let strategy_path = dir.join("strategy.json");
        let simulation_path = dir.join("simulation.json");
        std::fs::write(&strategy_path, minimal_strategy_json()).unwrap();
        std::fs::write(
            &simulation_path,
            r#"{
              "strategy_path": "strategy.json",
              "market_data_root": "/data/market_data",
              "instruments": ["KURU1.MONUSDC"],
              "start_ns": 1,
              "end_ns": 2,
              "default_tick_size": 0.000001,
              "not_a_field": true,
              "simulator": {
                "instrument": "KURU1.MONUSDC",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}
              },
              "output": {
                "actions_csv": "actions.csv",
                "responses_csv": "responses.csv"
              }
            }"#,
        )
        .unwrap();

        let error = SimulationSpec::from_path(&simulation_path).unwrap_err();
        let message = format!("{error:#}");

        assert!(message.contains("unknown field `not_a_field`"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// NEWVENUE is a venue this build has no `SourceExchange` for.
    /// Databento sends only the top of the book. Malformed Pendle symbols
    /// have no fill model.
    #[test]
    fn rejects_a_simulator_on_a_venue_it_cannot_queue_on() {
        for instrument in [
            "NEWVENUE.MONUSD",
            "DB.EQUSM.SPY",
            "PYTH.METAL.XAUUSD",
            "PENDLE.143.INVALID",
            "PENDLELOB.143.INVALID",
        ] {
            let message = simulation_error(instrument);
            assert!(
                message.contains(&format!(
                    "cannot simulate {instrument}: this venue has no fill model"
                )),
                "{message}"
            );
        }
    }

    #[test]
    fn accepts_a_simulator_on_an_order_by_order_or_level_venue() {
        for instrument in [
            "AFPERPS.BTCUSDCP",
            "CRYSTAL.MONUSDC",
            "HELLOTRADE.BTCUSDCP",
            "ATLAS.BTCUSDTP",
            "BASED.BTCUSDTP",
            "CDC.BTCUSD",
            "CDC.BTCUSDP",
            "KUCOIN.BTCUSDT",
            "KUCOIN.BTCUSDTP",
            "BINANCE.BTCUSDT",
            "BINANCE.BTCUSDTP",
            "BITGET.BTCUSDT",
            "BITGET.BTCUSDTP",
            "BYBIT.BTCUSDT",
            "BYBIT.BTCUSDTP",
            "COINBASE.BTCUSD",
            "ARCUS.BTCUSDGP",
            "EDGEX.BTCUSDCP",
            "EXTENDED.BTCUSDCP",
            "EXTENDED.BTCUSDC",
            "GATE.BTCUSDT",
            "GATE.BTCUSDTP",
            "HYPERLIQUID.BTCUSDCP",
            "HYPERLIQUID.OUTCOME.53892_YES",
            "KRAKEN.BTCUSD",
            "KRAKEN.BTCUSDP",
            "LIGHTER.BTCUSDCP",
            "OKX.BTCUSDT",
            "OKX.BTCUSDTP",
            "QFEX.AAPLUSDP",
            "ONDO.BTCUSDP",
            "UNIV3.143.MONUSDC_3000",
            "UNIV4.143.MONUSDC_500",
            "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
        ] {
            assert!(simulation_spec(instrument).is_ok(), "{instrument}");
        }
    }

    #[test]
    fn accepts_venue_time_with_explicit_fees() {
        for instrument in [
            "PHOENIX.SOLUSDCP",
            "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
            "TRAVIX.BTCUSDCP",
            "UPBIT.BTCKRW",
        ] {
            let dir = test_dir("explicit-fees-simulator-venue");
            let strategy_path = dir.join("strategy.json");
            let simulation_path = dir.join("simulation.json");
            std::fs::write(&strategy_path, minimal_strategy_json()).unwrap();
            std::fs::write(
                &simulation_path,
                format!(
                    r#"{{
                  "strategy_path": "strategy.json",
                  "market_data_root": "/data/market_data",
                  "instruments": ["KURU1.MONUSDC", "{instrument}"],
                  "start_ns": 1,
                  "end_ns": 2,
                  "default_tick_size": 0.01,
                  "fees_bps": {{"{instrument}": {{"maker": 0, "taker": 0}}}},
                  "simulators": [
                    {{"instrument": "KURU1.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}},
                    {{"instrument": "{instrument}", "latency_model": {{"type": "constant_venue", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0, "response_ms": 0}}}}
                  ],
                  "output": {{
                    "actions_csv": "actions.csv",
                    "responses_csv": "responses.csv"
                  }}
                }}"#
                ),
            )
            .unwrap();
            let spec = SimulationSpec::from_path(&simulation_path);
            std::fs::remove_dir_all(dir).unwrap();
            assert!(spec.is_ok(), "{instrument} simulator spec failed: {spec:?}");
        }
    }

    #[test]
    fn accepts_pendle_lob_with_explicit_fees_and_refuses_missing_fees_or_venue_time() {
        for instrument in [
            "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
            "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
        ] {
            // Missing fees_bps is refused because PENDLELOB taker fees scale with T and implied rate.
            let missing_fee = simulation_error(instrument);
            assert!(
                missing_fee.contains(&format!("{instrument} has no default maker fee")),
                "{missing_fee}"
            );

            // Receive time with explicit fees_bps is accepted.
            let dir = test_dir("pendle-lob-explicit-fees");
            let strategy_path = dir.join("strategy.json");
            let simulation_path = dir.join("simulation.json");
            std::fs::write(&strategy_path, minimal_strategy_json()).unwrap();
            std::fs::write(
                &simulation_path,
                format!(
                    r#"{{
                  "strategy_path": "strategy.json",
                  "market_data_root": "/data/market_data",
                  "instruments": ["KURU1.MONUSDC", "{instrument}"],
                  "start_ns": 1,
                  "end_ns": 2,
                  "default_tick_size": 0.000001,
                  "fees_bps": {{"{instrument}": {{"maker": 0, "taker": 5}}}},
                  "simulators": [
                    {{"instrument": "KURU1.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}},
                    {{"instrument": "{instrument}", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}}
                  ],
                  "output": {{
                    "actions_csv": "actions.csv",
                    "responses_csv": "responses.csv"
                  }}
                }}"#
                ),
            )
            .unwrap();
            let spec = SimulationSpec::from_path(&simulation_path);
            assert!(spec.is_ok(), "{instrument} simulator spec failed: {spec:?}");

            // Venue time is refused even when explicit fees_bps are provided.
            std::fs::write(
                &simulation_path,
                format!(
                    r#"{{
                  "strategy_path": "strategy.json",
                  "market_data_root": "/data/market_data",
                  "instruments": ["KURU1.MONUSDC", "{instrument}"],
                  "start_ns": 1,
                  "end_ns": 2,
                  "default_tick_size": 0.000001,
                  "fees_bps": {{"{instrument}": {{"maker": 0, "taker": 5}}}},
                  "simulators": [
                    {{"instrument": "KURU1.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}},
                    {{"instrument": "{instrument}", "latency_model": {{"type": "constant_venue", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0, "response_ms": 3}}}}
                  ],
                  "output": {{
                    "actions_csv": "actions.csv",
                    "responses_csv": "responses.csv"
                  }}
                }}"#
                ),
            )
            .unwrap();
            let venue_err = SimulationSpec::from_path(&simulation_path)
                .unwrap_err()
                .to_string();
            std::fs::remove_dir_all(dir).unwrap();
            assert!(
                venue_err.contains(&format!("cannot simulate {instrument} on venue time")),
                "{venue_err}"
            );
        }
    }

    #[test]
    fn recorded_latency_needs_samples_in_the_run_or_a_fallback() {
        // The run is from 1 to 2 ns.
        let recorded = |legs: serde_json::Value| {
            let mut model = legs;
            model["type"] = "recorded_venue".into();
            simulation_spec_timed("BYBIT.BTCUSDTP", &model.to_string(), "")
        };
        let fallbacks = |mut model: serde_json::Value| {
            for leg in ["alo_submit", "non_alo_submit", "cancel", "response"] {
                model[format!("fallback_{leg}_ms")] = 7.into();
            }
            model
        };

        let spec = recorded(serde_json::json!({
            "alo_submit": [[1, 5]],
            "cancel": [[0, 5], [2, 7]],
            "fallback_non_alo_submit_ms": 45,
            "fallback_response_ms": 3
        }))
        .unwrap();
        let trace = spec.simulators[1].latency_trace.as_ref().unwrap();
        assert_eq!(trace.span(LatencyLeg::Cancel), Some((0, 2)));
        assert_eq!(trace.span(LatencyLeg::Response), None);
        assert_eq!(
            spec.simulators[1].timing.latency_model,
            LatencyModel::ConstantVenue {
                request: request_latency(0, 45, 0),
                response_ms: 3
            }
        );
        assert!(spec.simulators[0].latency_trace.is_none());

        for (model, expected) in [
            (
                serde_json::json!({"cancel": [[1, 5]]}),
                "no alo_submit samples, so it needs fallback_alo_submit_ms",
            ),
            (
                serde_json::json!({
                    "alo_submit": [[1, 5]], "non_alo_submit": [[1, 5]], "cancel": [[1, 5]]
                }),
                "no response samples, so it needs fallback_response_ms",
            ),
            (
                fallbacks(serde_json::json!({})),
                "has no samples; use constant_venue",
            ),
            (
                fallbacks(serde_json::json!({"cancel": [[2, 5], [1, 5]]})),
                "sorted by time",
            ),
            (
                fallbacks(serde_json::json!({"cancel": [[1, -5]]})),
                "failed to parse",
            ),
            (
                fallbacks(serde_json::json!({"modify": [[1, 5]]})),
                "failed to parse",
            ),
            (
                fallbacks(serde_json::json!({"alo_submit": [[1, 5]], "cancel": [[3, 5]]})),
                "latency_model.cancel on BYBIT.BTCUSDTP has no sample from start_ns 1 to end_ns 2",
            ),
        ] {
            let error = format!("{:#}", recorded(model).unwrap_err());
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn simulates_on_venue_time_only_where_supported() {
        let on_venue_time = |instrument| {
            simulation_spec_timed(
                instrument,
                r#"{"type": "constant_venue", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0, "response_ms": 3}"#,
                "",
            )
        };
        let spec = on_venue_time("HYPERLIQUID.BTCUSDCP").unwrap();
        assert_eq!(spec.simulators[0].timing.clock(), SimulatorClock::Receive);
        assert_eq!(
            spec.simulators[1].timing.latency_model,
            LatencyModel::ConstantVenue {
                request: request_latency(0, 0, 0),
                response_ms: 3,
            }
        );
        for instrument in [
            "ATLAS.BTCUSDTP",
            "BASED.BTCUSDTP",
            "CDC.BTCUSD",
            "CDC.BTCUSDP",
            "KUCOIN.BTCUSDT",
            "KUCOIN.BTCUSDTP",
            "BINANCE.BTCUSDTP",
            "BITGET.BTCUSDT",
            "BITGET.BTCUSDTP",
            "BYBIT.BTCUSDTP",
            "LIGHTER.BTCUSDCP",
            "OKX.BTCUSDTP",
            "BINANCE.BTCUSDT",
            "COINBASE.BTCUSD",
            "ARCUS.BTCUSDGP",
            "EDGEX.BTCUSDCP",
            "EXTENDED.BTCUSDCP",
            "EXTENDED.BTCUSDC",
            "GATE.BTCUSDT",
            "GATE.BTCUSDTP",
            "HYPERLIQUID.OUTCOME.53892_YES",
            "KRAKEN.BTCUSD",
            "QFEX.AAPLUSDP",
            "ONDO.BTCUSDP",
        ] {
            on_venue_time(instrument).unwrap();
        }
        for instrument in [
            "CRYSTAL.MONUSDC",
            "HELLOTRADE.BTCUSDCP",
            "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
        ] {
            let message = on_venue_time(instrument).unwrap_err().to_string();
            assert!(
                message.contains(&format!("cannot simulate {instrument} on venue time")),
                "{message}"
            );
        }
    }

    /// A simulation on KURU plus `instrument`, both simulated.
    fn simulation_spec(instrument: &str) -> Result<SimulationSpec> {
        simulation_spec_with(instrument, "")
    }

    /// As `simulation_spec`, with `fields` added to `instrument`'s simulator.
    fn simulation_spec_with(instrument: &str, fields: &str) -> Result<SimulationSpec> {
        simulation_spec_timed(
            instrument,
            r#"{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}"#,
            fields,
        )
    }

    /// As `simulation_spec_with`, with `instrument` on `latency_model`.
    fn simulation_spec_timed(
        instrument: &str,
        latency_model: &str,
        fields: &str,
    ) -> Result<SimulationSpec> {
        let fields = if fields.is_empty() {
            String::new()
        } else {
            format!(", {fields}")
        };
        let dir = test_dir("second-simulator-venue");
        let strategy_path = dir.join("strategy.json");
        let simulation_path = dir.join("simulation.json");
        std::fs::write(&strategy_path, minimal_strategy_json()).unwrap();
        std::fs::write(
            &simulation_path,
            format!(
                r#"{{
              "strategy_path": "strategy.json",
              "market_data_root": "/data/market_data",
              "instruments": ["KURU1.MONUSDC", "{instrument}"],
              "start_ns": 1,
              "end_ns": 2,
              "default_tick_size": 0.000001,
              "simulators": [
                {{"instrument": "KURU1.MONUSDC", "latency_model": {{"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}}},
                {{"instrument": "{instrument}", "latency_model": {latency_model}{fields}}}
              ],
              "output": {{
                "actions_csv": "actions.csv",
                "responses_csv": "responses.csv"
              }}
            }}"#
            ),
        )
        .unwrap();

        let spec = SimulationSpec::from_path(&simulation_path);
        std::fs::remove_dir_all(dir).unwrap();
        spec
    }

    fn simulators(instruments: &[&str]) -> Vec<SimulatorSpec> {
        instruments
            .iter()
            .map(|instrument| {
                serde_json::from_value(serde_json::json!({
                    "instrument": instrument,
                    "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}
                })).unwrap()
            })
            .collect()
    }

    fn fee_overrides(json: serde_json::Value) -> BTreeMap<InstrumentId, FeeBpsSpec> {
        serde_json::from_value(json).unwrap()
    }

    /// A simulated instrument pays its default fees, unless `fees_bps`
    /// overrides a side, which leaves the other at its default.
    #[test]
    fn simulated_fills_pay_default_fees_unless_overridden() {
        let default = default_fee_bps("HELLOTRADE.BTCUSDCP").unwrap();
        let simulated = simulators(&["HELLOTRADE.BTCUSDCP", "KURU2.MONUSDC"]);
        let fees = resolve_fees(&simulated, &BTreeMap::new()).unwrap();
        assert_eq!(
            fees[&InstrumentId::from("HELLOTRADE.BTCUSDCP")].flat,
            default
        );
        assert_eq!(
            fees[&InstrumentId::from("KURU2.MONUSDC")].flat,
            default_fee_bps("KURU2.MONUSDC").unwrap()
        );

        let overrides = fee_overrides(serde_json::json!({"HELLOTRADE.BTCUSDCP": {"taker": 1.25}}));
        let fees = resolve_fees(&simulated, &overrides).unwrap();
        assert_eq!(
            fees[&InstrumentId::from("HELLOTRADE.BTCUSDCP")].flat,
            FeeBps::new(default.maker_bps(), 1.25).unwrap()
        );
    }

    #[test]
    fn fee_overrides_must_be_bps_for_a_simulated_instrument() {
        let simulated = simulators(&["HELLOTRADE.BTCUSDCP"]);
        for (overrides, expected) in [
            (
                serde_json::json!({"KURU2.MONUSDC": {"maker": 0.0}}),
                "fees_bps.KURU2.MONUSDC is not a simulated instrument",
            ),
            (
                serde_json::json!({"HELLOTRADE.BTCUSDCP": {"taker": 100.0}}),
                "fees_bps.HELLOTRADE.BTCUSDCP.taker must be in bps",
            ),
        ] {
            let error = resolve_fees(&simulated, &fee_overrides(overrides)).unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
        let error = serde_json::from_value::<FeeBpsSpec>(serde_json::json!({"maker_bps": 1.0}))
            .unwrap_err();
        assert!(
            error.to_string().contains("unknown field `maker_bps`"),
            "{error}"
        );
    }

    #[test]
    fn a_pendle_lob_market_takes_an_annual_taker_fee() {
        let yt = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
        let resolve = |instrument: &str, fees: serde_json::Value| {
            let overrides = fee_overrides(serde_json::json!({ instrument: fees }));
            resolve_fees(&simulators(&[instrument]), &overrides)
                .map(|fees| fees[&InstrumentId::from(instrument)])
        };
        let fees = resolve(yt, serde_json::json!({"taker_per_year": 20.16})).unwrap();
        assert_eq!(fees.flat, FeeBps::ZERO);
        assert_eq!(fees.taker_per_year, Some(20.16));
        // USUALx paid 2.44% a year in 2025. A flat fee this high is refused.
        let fees = resolve(yt, serde_json::json!({"taker_per_year": 244})).unwrap();
        assert_eq!(fees.taker_per_year, Some(244.0));

        for (instrument, fees, expected) in [
            (
                yt,
                serde_json::json!({"taker_per_year": 20, "taker": 5}),
                "either taker or taker_per_year",
            ),
            (
                yt,
                serde_json::json!({"taker_per_year": -1}),
                "from 0 to 500",
            ),
            (
                yt,
                serde_json::json!({"taker_per_year": 501}),
                "from 0 to 500",
            ),
            (
                yt,
                serde_json::json!({"maker": 0}),
                "taker or taker_per_year",
            ),
            (
                "KURU2.MONUSDC",
                serde_json::json!({"taker_per_year": 20}),
                "only for PENDLELOB",
            ),
        ] {
            let error = resolve(instrument, fees).unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    /// Simulating an instrument with no default fees at zero would overstate
    /// its PnL unnoticed, so the spec must say what it pays.
    #[test]
    fn an_instrument_with_no_default_fees_needs_both_sides_given() {
        let simulated = simulators(&["NOWHERE.BTCUSD"]);
        let error = resolve_fees(&simulated, &BTreeMap::new()).unwrap_err();
        assert!(
            format!("{error:#}").contains(
                "NOWHERE.BTCUSD has no default maker fee; set fees_bps.NOWHERE.BTCUSD.maker"
            ),
            "{error:#}"
        );
        let overrides =
            fee_overrides(serde_json::json!({"NOWHERE.BTCUSD": {"maker": 1.0, "taker": 3.0}}));
        let fees = resolve_fees(&simulated, &overrides).unwrap();
        assert_eq!(
            fees[&InstrumentId::from("NOWHERE.BTCUSD")].flat,
            FeeBps::new(1.0, 3.0).unwrap()
        );
    }

    #[test]
    fn pendle_front_is_only_for_pendle_lob() {
        let dir = test_dir("pendle-front");
        std::fs::write(dir.join("strategy.json"), minimal_strategy_json()).unwrap();
        let path = dir.join("simulation.json");
        std::fs::write(
            &path,
            r#"{
              "strategy_path": "strategy.json",
              "market_data_root": "/data/market_data",
              "instruments": ["KURU1.MONUSDC"],
              "start_ns": 1,
              "end_ns": 2,
              "default_tick_size": 0.000001,
              "simulators": [{
                "instrument": "KURU1.MONUSDC",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0},
                "level_queue_model": {"type": "pendle_front"}
              }],
              "output": {}
            }"#,
        )
        .unwrap();
        let error = format!("{:#}", SimulationSpec::from_path(&path).unwrap_err());
        assert!(
            error.contains("cannot use level_queue_model pendle_front on KURU1.MONUSDC"),
            "{error}"
        );
    }

    #[test]
    fn lighter_account_type_sets_default_fees_and_allows_overrides() {
        for (account_type, expected) in [
            (None, LIGHTER_PREMIUM_FEE_BPS),
            (Some("premium"), LIGHTER_PREMIUM_FEE_BPS),
            (Some("standard"), LIGHTER_STANDARD_FEE_BPS),
            (Some("plus"), LIGHTER_PLUS_FEE_BPS),
        ] {
            let mut spec_json = serde_json::json!({
                "instrument": "LIGHTER.BTCUSDCP",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}
            });
            if let Some(account_type) = account_type {
                spec_json["account_type"] = serde_json::json!(account_type);
            }
            let simulated: Vec<SimulatorSpec> = vec![serde_json::from_value(spec_json).unwrap()];
            let fees = resolve_fees(&simulated, &BTreeMap::new()).unwrap();
            assert_eq!(fees[&InstrumentId::from("LIGHTER.BTCUSDCP")].flat, expected);
        }

        let standard: Vec<SimulatorSpec> = vec![
            serde_json::from_value(serde_json::json!({
                "instrument": "LIGHTER.BTCUSDCP",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0},
                "account_type": "standard"
            }))
            .unwrap(),
        ];
        let overrides = fee_overrides(serde_json::json!({"LIGHTER.BTCUSDCP": {"taker": 1.0}}));
        let fees = resolve_fees(&standard, &overrides).unwrap();
        assert_eq!(
            fees[&InstrumentId::from("LIGHTER.BTCUSDCP")].flat,
            FeeBps::new(0.0, 1.0).unwrap()
        );
    }

    #[test]
    fn split_keys_require_lighter_premium() {
        let fields = r#""order_entry_mode":"split_maker_taker""#;
        let spec = simulation_spec_with("LIGHTER.BTCUSDCP", fields).unwrap();
        assert_eq!(
            spec.simulators[1].order_entry_mode,
            super::OrderEntryMode::SplitMakerTaker
        );
        assert!(simulation_spec_with("HYPERLIQUID.BTCUSDCP", fields).is_err());
        assert!(
            simulation_spec_with(
                "LIGHTER.BTCUSDCP",
                &format!(r#"{fields},"account_type":"standard""#)
            )
            .is_err()
        );
    }

    #[test]
    fn account_type_is_only_allowed_on_lighter() {
        let error = simulation_spec_with("HYPERLIQUID.BTCUSDCP", r#""account_type": "standard""#)
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("account_type is only supported on Lighter"),
            "{error:#}"
        );

        let spec =
            simulation_spec_with("LIGHTER.BTCUSDCP", r#""account_type": "standard""#).unwrap();
        assert_eq!(
            spec.simulators[1].account_type,
            Some(AccountTypeSpec::Standard)
        );
        assert_eq!(
            spec.fees[&InstrumentId::from("LIGHTER.BTCUSDCP")].flat,
            LIGHTER_STANDARD_FEE_BPS
        );

        let plus = simulation_spec_with("LIGHTER.BTCUSDCP", r#""account_type": "plus""#).unwrap();
        assert_eq!(plus.simulators[1].account_type, Some(AccountTypeSpec::Plus));
        assert_eq!(
            plus.fees[&InstrumentId::from("LIGHTER.BTCUSDCP")].flat,
            LIGHTER_PLUS_FEE_BPS
        );

        let invalid =
            serde_json::from_value::<SimulatorSpec>(serde_json::json!({
                "instrument": "LIGHTER.BTCUSDCP",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0},
                "account_type": "vip"
            }))
            .unwrap_err();
        assert!(invalid.to_string().contains("unknown variant"), "{invalid}");

        let unknown_field =
            serde_json::from_value::<SimulatorSpec>(serde_json::json!({
                "instrument": "LIGHTER.BTCUSDCP",
                "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0},
                "lighter_account_type": "standard"
            }))
            .unwrap_err();
        assert!(
            unknown_field
                .to_string()
                .contains("unknown field `lighter_account_type`"),
            "{unknown_field}"
        );
    }

    fn simulation_error(instrument: &str) -> String {
        format!("{:#}", simulation_spec(instrument).unwrap_err())
    }

    #[test]
    fn replay_records_the_effective_mode_during_an_external_hold() {
        use crate::strategy_simulation::records::record_latest_metrics_and_state;
        use monte_strategy::{RuntimeBuildOptions, StrategyEngine, StrategyMode, StrategyRunner};

        let config = monte_config::StrategyConfig::from_json(
            r#"{
            "actors": [{"id":"Quoter:q","type":"Quoter","valuation":"Midpoint:fair",
                "instrument":"KURU1.MONUSDC","quantity":1,"iterations_widen":50,
                "iterations_max":100,"baseline_edge_bps":2,"prop_skew_entry":0.5,
                "prop_skew_exit":0.25,"prop_maintain":0.3}],
            "signals": [{"id":"Midpoint:fair","type":"Midpoint","instrument":"KURU1.MONUSDC"}],
            "feeds": [{"instrument":"KURU1.MONUSDC"}],
            "pnl_monitor_params": {"drawdown_reduce":1,"drawdown_shutdown":2}
        }"#,
        )
        .unwrap();
        let engine = StrategyEngine::from_config(
            &config,
            &RuntimeBuildOptions::new(0.01),
            &monte_signals::SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut runner = StrategyRunner::new(
            engine,
            monte_execution::RecordingExecutionVenue::new(),
            monte_post_trade::InMemoryPostTradeSink::new(),
        );
        let key = runner.engine.strategy.register_hold("feed");
        runner.hold(key, 1).unwrap();
        runner.engine.strategy.state.reset_to_normal();
        let mut records = Vec::new();
        record_latest_metrics_and_state(
            1,
            None,
            &runner.engine.strategy,
            &mut None,
            &mut None,
            &mut records,
        );
        assert_eq!(records[0].mode, StrategyMode::Stopped);
        runner.lift(key, 2).unwrap();
        record_latest_metrics_and_state(
            2,
            None,
            &runner.engine.strategy,
            &mut None,
            &mut None,
            &mut records,
        );
        assert_eq!(records[1].mode, runner.engine.strategy.state.mode);
    }

    #[test]
    fn ignore_drawdown_limits_turns_off_every_case_after_validation() {
        let dir = test_dir("ignore-drawdown-limits");
        let path = dir.join("simulation.json");
        let strategy: serde_json::Value = serde_json::from_str(minimal_strategy_json()).unwrap();
        let load = |ignore: Option<bool>, reduce: f64| {
            let mut strategy = strategy.clone();
            strategy["pnl_monitor_params"]["drawdown_reduce"] = reduce.into();
            strategy["pnl_monitor_params"]["pnl_mark_resume_delay_seconds"] = 5.into();
            std::fs::write(dir.join("strategy.json"), strategy.to_string()).unwrap();
            let mut spec = serde_json::json!({
                "strategy_cases": [
                    {"name": "a", "strategy_path": "strategy.json"},
                    {"name": "b", "strategy_path": "strategy.json"}
                ],
                "market_data_root": dir,
                "instruments": ["KURU1.MONUSDC"],
                "start_ns": 1,
                "end_ns": 2,
                "default_tick_size": 0.01,
                "simulator": {
                    "instrument": "KURU1.MONUSDC",
                    "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}
                }
            });
            if let Some(ignore) = ignore {
                spec["ignore_drawdown_limits"] = ignore.into();
            }
            std::fs::write(&path, spec.to_string()).unwrap();
            SimulationSpec::from_path(&path)
        };
        for (ignore, expected) in [
            (None, (Some(1.0), Some(2.0))),
            (Some(false), (Some(1.0), Some(2.0))),
            (Some(true), (None, None)),
        ] {
            let spec = load(ignore, 1.0).unwrap();
            assert_eq!(spec.strategy_cases.len(), 2);
            for case in &spec.strategy_cases {
                let limits = &case.strategy.pnl_monitor_params;
                assert_eq!((limits.drawdown_reduce, limits.drawdown_shutdown), expected);
                assert_eq!(limits.pnl_mark_resume_delay_seconds, Some(5.0));
            }
        }
        // Limits a live run would refuse are still refused.
        assert!(load(Some(true), 3.0).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn minimal_strategy_json() -> &'static str {
        r#"{
          "actors": [],
          "signals": [],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 1,
            "drawdown_shutdown": 2
          }
        }"#
    }

    fn test_dir(name: &str) -> PathBuf {
        let id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("monte-{name}-{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn per_case_simulators_validate_instruments_constraints_and_lighter_fees() {
        let dir = test_dir("per-case-simulators");
        let strategy_path = dir.join("strategy.json");
        std::fs::write(
            &strategy_path,
            r#"{
              "actors": [],
              "signals": [],
              "feeds": [
                {"instrument": "KURU1.MONUSDC"},
                {"instrument": "LIGHTER.BTCUSDCP"}
              ],
              "pnl_monitor_params": {"drawdown_reduce": 1, "drawdown_shutdown": 2}
            }"#,
        )
        .unwrap();

        let write_spec = |name: &str, case_simulators: serde_json::Value| -> PathBuf {
            let path = dir.join(format!("{name}.json"));
            let mut case_a = serde_json::json!({
                "name": "case_a",
                "strategy_path": "strategy.json",
                "output": {"summary_json": format!("{name}_a/summary.json")}
            });
            if !case_simulators.is_null() {
                case_a["simulators"] = case_simulators;
            }
            let spec = serde_json::json!({
                "market_data_root": "/data/market_data",
                "instruments": ["KURU1.MONUSDC", "LIGHTER.BTCUSDCP"],
                "start_ns": 1,
                "end_ns": 2,
                "default_tick_size": 0.000001,
                "simulators": [
                    {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}},
                    {"instrument": "LIGHTER.BTCUSDCP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}, "account_type": "premium"}
                ],
                "strategy_cases": [
                    case_a,
                    {
                        "name": "case_b",
                        "strategy_path": "strategy.json",
                        "output": {"summary_json": format!("{name}_b/summary.json")}
                    }
                ]
            });
            std::fs::write(&path, serde_json::to_string(&spec).unwrap()).unwrap();
            path
        };

        // Empty list refused, naming the case.
        let err = SimulationSpec::from_path(&write_spec("empty", serde_json::json!([])))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("case_a") && err.contains("cannot be empty"),
            "{err}"
        );

        // Missing instrument refused, naming the case.
        let err = SimulationSpec::from_path(&write_spec(
            "missing",
            serde_json::json!([
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}
            ]),
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("case_a") && err.contains("missing LIGHTER.BTCUSDCP"),
            "{err}"
        );

        // Extra instrument refused, naming the case.
        let err = SimulationSpec::from_path(&write_spec(
            "extra",
            serde_json::json!([
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}},
                {"instrument": "LIGHTER.BTCUSDCP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}},
                {"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}
            ]),
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("case_a") && err.contains("unexpected BYBIT.BTCUSDTP"),
            "{err}"
        );

        // Duplicate instrument refused, naming the case.
        let err = SimulationSpec::from_path(&write_spec(
            "dup",
            serde_json::json!([
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}},
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 10, "non_alo_submit_ms": 10, "cancel_ms": 10}}
            ]),
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("case_a") && err.contains("duplicate simulator for KURU1.MONUSDC"),
            "{err}"
        );

        // Unsupported setting (venue time on KURU1) refused, naming the case.
        let err = SimulationSpec::from_path(&write_spec(
            "bad_clock",
            serde_json::json!([
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_venue", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0, "response_ms": 0}},
                {"instrument": "LIGHTER.BTCUSDCP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}
            ]),
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("case_a") && err.contains("cannot simulate KURU1.MONUSDC on venue time"),
            "{err}"
        );

        // Unsupported account_type on non-Lighter refused, naming the case.
        let err = SimulationSpec::from_path(&write_spec(
            "bad_acct",
            serde_json::json!([
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}, "account_type": "standard"},
                {"instrument": "LIGHTER.BTCUSDCP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}
            ]),
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("case_a") && err.contains("account_type is only supported on Lighter"),
            "{err}"
        );

        // Unsupported pendle_front refused, naming the case.
        let err = SimulationSpec::from_path(&write_spec(
            "bad_queue",
            serde_json::json!([
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}, "level_queue_model": {"type": "pendle_front"}},
                {"instrument": "LIGHTER.BTCUSDCP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}}
            ]),
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("case_a")
                && err.contains("cannot use level_queue_model pendle_front on KURU1.MONUSDC"),
            "{err}"
        );

        // Lighter cases with different account types resolve different fees.
        let spec = SimulationSpec::from_path(&write_spec(
            "lighter_fees",
            serde_json::json!([
                {"instrument": "KURU1.MONUSDC", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}},
                {"instrument": "LIGHTER.BTCUSDCP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}, "account_type": "standard"}
            ]),
        ))
        .unwrap();
        let lighter = InstrumentId::from("LIGHTER.BTCUSDCP");
        assert_eq!(
            spec.strategy_cases[0].fees[&lighter].flat,
            LIGHTER_STANDARD_FEE_BPS
        );
        assert_eq!(
            spec.strategy_cases[1].fees[&lighter].flat,
            LIGHTER_PREMIUM_FEE_BPS
        );
        assert_ne!(
            spec.strategy_cases[0].fees[&lighter],
            spec.strategy_cases[1].fees[&lighter]
        );

        std::fs::remove_dir_all(dir).unwrap();
    }

    fn write_test_avro_with_raw_def(path: &Path, def_bytes: &[u8]) {
        fn push_varint(buf: &mut Vec<u8>, value: i64) {
            let mut n = ((value << 1) ^ (value >> 63)) as u64;
            while (n & !0x7f) != 0 {
                buf.push(((n & 0x7f) as u8) | 0x80);
                n >>= 7;
            }
            buf.push(n as u8);
        }
        fn push_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
            push_varint(buf, bytes.len() as i64);
            buf.extend_from_slice(bytes);
        }

        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut buf = Vec::new();
        buf.extend_from_slice(b"Obj\x01");
        push_varint(&mut buf, 2);
        push_bytes(&mut buf, b"avro.schema");
        push_bytes(&mut buf, br#"{"type":"record","name":"R","fields":[]}"#);
        push_bytes(&mut buf, b"market_definition");
        push_bytes(&mut buf, def_bytes);
        buf.push(0);
        buf.extend_from_slice(&[0u8; 16]);
        fs::write(path, buf).unwrap();
    }

    fn write_test_avro_with_def(path: &Path, definition: &serde_json::Value) {
        let def_bytes = serde_json::to_vec(definition).unwrap();
        write_test_avro_with_raw_def(path, &def_bytes);
    }

    fn write_tick_spec(
        dir: &Path,
        market_data_root: &Path,
        instrument: &str,
        extra_instruments: &[&str],
        start_ns: u64,
        end_ns: u64,
        tick_size: Option<f64>,
    ) -> PathBuf {
        let mut all_instruments = vec![instrument];
        all_instruments.extend_from_slice(extra_instruments);
        let feeds: Vec<_> = all_instruments
            .iter()
            .map(|id| serde_json::json!({ "instrument": id }))
            .collect();
        fs::write(
            dir.join("strategy.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "actors": [],
                "signals": [],
                "feeds": feeds,
                "pnl_monitor_params": {
                    "drawdown_reduce": 1,
                    "drawdown_shutdown": 2
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let mut tick_sizes = serde_json::Map::new();
        if let Some(t) = tick_size {
            tick_sizes.insert(instrument.to_owned(), serde_json::json!(t));
        }
        let cfg = serde_json::json!({
            "strategy_path": "strategy.json",
            "market_data_root": market_data_root,
            "instruments": all_instruments,
            "start_ns": start_ns,
            "end_ns": end_ns,
            "default_tick_size": 0.000001,
            "tick_sizes": tick_sizes,
            "simulator": {
                "instrument": instrument,
                "latency_model": {
                    "type": "constant_receive",
                    "alo_submit_ms": 0,
                    "non_alo_submit_ms": 0,
                    "cancel_ms": 0
                }
            }
        });
        let path = dir.join("simulation.json");
        fs::write(&path, serde_json::to_string_pretty(&cfg).unwrap()).unwrap();
        path
    }

    /// A builder dex's perp pays what its recording says over the whole run:
    /// a tenth in growth mode. Otherwise, and for a side the spec gives, the
    /// spec or the default holds.
    #[test]
    fn a_builder_dex_perp_pays_its_recorded_fees() {
        let dir = test_dir("recorded_builder_fees");
        let md = dir.join("md");
        let tsla = "HYPERLIQUID.XYZ.TSLAUSDCP";
        for (window, growth_mode, scale) in [
            ("1_100", Some(true), Some("1.0")),
            ("100_200", Some(true), Some("1.0")),
            ("200_300", Some(false), Some("1.0")),
            ("300_400", Some(false), Some("0.5")),
            ("400_500", None, None),
        ] {
            let mut definition = serde_json::json!({"instrument": tsla, "sz_decimals": 3});
            if let Some(growth_mode) = growth_mode {
                definition["growth_mode"] = growth_mode.into();
            }
            if let Some(scale) = scale {
                definition["deployer_fee_scale"] = scale.into();
            }
            let segment = format!("hyperliquid/events/xyz_TSLA/1970/01/01/{window}.avro");
            write_test_avro_with_def(&md.join(segment), &definition);
        }
        let fees = |start_ns, end_ns, fees_bps: serde_json::Value| {
            let path = write_tick_spec(&dir, &md, tsla, &[], start_ns, end_ns, None);
            let mut spec: serde_json::Value =
                serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
            spec["fees_bps"] = fees_bps;
            fs::write(&path, spec.to_string()).unwrap();
            let fees = SimulationSpec::from_path(&path).unwrap().fees[&tsla.into()].flat;
            (fees.maker_bps(), fees.taker_bps())
        };
        let none = serde_json::json!({});
        assert_eq!(fees(10, 190, none.clone()), (0.3, 0.9));
        assert_eq!(fees(210, 290, none.clone()), (3.0, 9.0));
        assert_eq!(fees(310, 390, none.clone()), (2.25, 6.75));
        // Growth mode changed during the run, or part of it doesn't say.
        assert_eq!(fees(110, 290, none.clone()), (3.0, 9.0));
        assert_eq!(fees(410, 490, none), (3.0, 9.0));
        let maker = serde_json::json!({tsla: {"maker": 0.1}});
        assert_eq!(fees(10, 190, maker), (0.1, 0.9));
    }

    /// A native recording next to an external one says nothing about its fees,
    /// even when it is broken.
    #[test]
    fn an_external_replay_ignores_native_builder_fees() {
        let dir = test_dir("external_builder_fees");
        let md = dir.join("md");
        let tsla = "HYPERLIQUID.XYZ.TSLAUSDCP";
        let path = write_tick_spec(&dir, &md, tsla, &[], 10, 190, None);
        let strategy_path = dir.join("strategy.json");
        let mut strategy: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&strategy_path).unwrap()).unwrap();
        strategy["feed_settings"] = serde_json::json!({tsla: {"archive_source": "external"}});
        fs::write(&strategy_path, strategy.to_string()).unwrap();
        for scale in ["bad", "1.0"] {
            write_test_avro_with_def(
                &md.join("hyperliquid/events/xyz_TSLA/1970/01/01/1_200.avro"),
                &serde_json::json!({"instrument": tsla, "sz_decimals": 3,
                    "growth_mode": true, "deployer_fee_scale": scale}),
            );
            let fees = SimulationSpec::from_path(&path).unwrap().fees[&tsla.into()].flat;
            assert_eq!((fees.maker_bps(), fees.taker_bps()), (3.0, 9.0), "{scale}");
        }
    }

    /// Replay prefers a Tardis archive to a native recording beside it, so the
    /// recording says nothing about the run's fees, even when it is broken.
    #[test]
    fn a_tardis_replay_ignores_native_builder_fees() {
        let dir = test_dir("tardis_builder_fees");
        let md = dir.join("md");
        let tsla = "HYPERLIQUID.XYZ.TSLAUSDCP";
        let path = write_tick_spec(&dir, &md, tsla, &[], 10, 190, None);
        write_test_avro_with_def(
            &md.join("tardis/hyperliquid/events/xyz:TSLA/1970/01/01/1_200.avro"),
            &serde_json::json!({"instrument": tsla}),
        );
        for scale in ["bad", "1.0"] {
            write_test_avro_with_def(
                &md.join("hyperliquid/events/xyz_TSLA/1970/01/01/1_200.avro"),
                &serde_json::json!({"instrument": tsla, "sz_decimals": 3,
                    "growth_mode": true, "deployer_fee_scale": scale}),
            );
            let fees = SimulationSpec::from_path(&path).unwrap().fees[&tsla.into()].flat;
            assert_eq!((fees.maker_bps(), fees.taker_bps()), (3.0, 9.0), "{scale}");
        }
    }

    #[test]
    fn recorded_tick_validates_multiples_across_definition_kinds_and_segment_changes() {
        let dir = test_dir("recorded_tick_validation");
        let md = dir.join("md");

        // 1. Decimal text (BYBIT): 0.1 in [1,100), 0.5 in [100,200).
        write_test_avro_with_def(
            &md.join("bybit/linear/events/BTCUSDT/1970/01/01/1_100.avro"),
            &serde_json::json!({"instrument": "BYBIT.BTCUSDTP", "tick_size": "0.1", "qty_step": "0.001"}),
        );
        write_test_avro_with_def(
            &md.join("bybit/linear/events/BTCUSDT/1970/01/01/100_200.avro"),
            &serde_json::json!({"instrument": "BYBIT.BTCUSDTP", "tick_size": "0.5", "qty_step": "0.001"}),
        );

        // Older segment alone uses 0.1 when tick_sizes is omitted.
        let p = write_tick_spec(&dir, &md, "BYBIT.BTCUSDTP", &[], 10, 90, None);
        let spec = SimulationSpec::from_path(&p).unwrap();
        assert_eq!(spec.tick_sizes[&InstrumentId::from("BYBIT.BTCUSDTP")], 0.1);

        // Coarser whole multiple (0.5 on 0.1) is accepted.
        let p = write_tick_spec(&dir, &md, "BYBIT.BTCUSDTP", &[], 10, 90, Some(0.5));
        let spec = SimulationSpec::from_path(&p).unwrap();
        assert_eq!(spec.tick_sizes[&InstrumentId::from("BYBIT.BTCUSDTP")], 0.5);

        // Finer tick (0.05 on 0.1) is refused.
        let p = write_tick_spec(&dir, &md, "BYBIT.BTCUSDTP", &[], 10, 90, Some(0.05));
        let err = SimulationSpec::from_path(&p).unwrap_err().to_string();
        assert!(err.contains("BYBIT.BTCUSDTP"), "{err}");
        assert!(err.contains("0.05") && err.contains("0.1"), "{err}");

        // Spanning both segments (0.1 and 0.5) with none configured stops.
        let p = write_tick_spec(&dir, &md, "BYBIT.BTCUSDTP", &[], 10, 150, None);
        let err = SimulationSpec::from_path(&p).unwrap_err().to_string();
        assert!(err.contains("tick_sizes"), "{err}");

        // Spanning both segments with a common multiple (0.5) succeeds.
        let p = write_tick_spec(&dir, &md, "BYBIT.BTCUSDTP", &[], 10, 150, Some(0.5));
        assert!(SimulationSpec::from_path(&p).is_ok());

        // 2. Decimals count (LIGHTER): price_decimals=1 => 0.1; finer tick 0.05 refused.
        write_test_avro_with_def(
            &md.join("lighter/perp/events/BTC/1970/01/01/1_100.avro"),
            &serde_json::json!({"instrument": "LIGHTER.BTCUSDCP", "price_decimals": 1, "size_decimals": 4}),
        );
        let p = write_tick_spec(&dir, &md, "LIGHTER.BTCUSDCP", &[], 10, 90, Some(0.05));
        assert!(SimulationSpec::from_path(&p).is_err());

        // 3. Raw integers (KURU2): tick_size=100, price_precision=100_000_000 => 1e-6; finer 5e-7 refused.
        write_test_avro_with_def(
            &md.join("kuru2/incremental/0xabc/1970/01/01/1_100.avro"),
            &serde_json::json!({
                "instrument": "KURU2.MONUSDC",
                "tick_size": 100,
                "price_precision": 100_000_000,
                "size_precision": "10000000000",
                "quote_decimals": 6
            }),
        );
        let p = write_tick_spec(&dir, &md, "KURU2.MONUSDC", &[], 10, 90, Some(5e-7));
        assert!(SimulationSpec::from_path(&p).is_err());

        // 4. Gate, Crypto.com and KuCoin: one stream per category, or one for both.
        for (instrument, dir_name) in [
            ("GATE.BTCUSDT", "gate/spot/events/BTC_USDT"),
            ("GATE.BTCUSDTP", "gate/perp/events/BTC_USDT"),
            ("CDC.BTCUSD", "cdc/events/BTC_USD"),
            ("CDC.BTCUSDP", "cdc/events/BTCUSD-PERP"),
            ("KUCOIN.BTCUSDT", "kucoin/spot/events/BTC-USDT"),
            ("KUCOIN.BTCUSDTP", "kucoin/perp/events/XBTUSDTM"),
        ] {
            write_test_avro_with_def(
                &md.join(dir_name).join("1970/01/01/1_100.avro"),
                &serde_json::json!({"instrument": instrument, "tick_size": "0.1"}),
            );
            let p = write_tick_spec(&dir, &md, instrument, &[], 10, 90, None);
            let spec = SimulationSpec::from_path(&p).unwrap();
            assert_eq!(
                spec.tick_sizes.get(&InstrumentId::from(instrument)),
                Some(&0.1),
                "{instrument}"
            );
        }

        // 5. Signal-only instrument with no tick does not stop or alter simulated tick.
        let p = write_tick_spec(
            &dir,
            &md,
            "BYBIT.BTCUSDTP",
            &["HYPERLIQUID.BTCUSDCP"],
            10,
            90,
            None,
        );
        let spec = SimulationSpec::from_path(&p).unwrap();
        assert_eq!(spec.tick_sizes[&InstrumentId::from("BYBIT.BTCUSDTP")], 0.1);
        assert!(
            !spec
                .tick_sizes
                .contains_key(&InstrumentId::from("HYPERLIQUID.BTCUSDCP"))
        );

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn external_archive_source_skips_broken_or_changed_native_ticks() {
        let dir = test_dir("external_skip_native_ticks");
        let md = dir.join("md");

        let write_external_spec = |sub: &str, md_dir: &Path, tick_size: Option<f64>| -> PathBuf {
            let case_dir = dir.join(sub);
            fs::create_dir_all(&case_dir).unwrap();
            let strategy_path = case_dir.join("strategy.json");
            fs::write(
                &strategy_path,
                serde_json::to_string(&serde_json::json!({
                    "actors": [],
                    "signals": [],
                    "feeds": [{"instrument": "BYBIT.BTCUSDTP"}],
                    "feed_settings": {
                        "BYBIT.BTCUSDTP": {"archive_source": "external"}
                    },
                    "pnl_monitor_params": {"drawdown_reduce": 1, "drawdown_shutdown": 2}
                }))
                .unwrap(),
            )
            .unwrap();
            let mut tick_sizes = serde_json::Map::new();
            if let Some(t) = tick_size {
                tick_sizes.insert("BYBIT.BTCUSDTP".to_owned(), serde_json::json!(t));
            }
            let cfg = serde_json::json!({
                "strategy_path": "strategy.json",
                "market_data_root": md_dir,
                "instruments": ["BYBIT.BTCUSDTP"],
                "start_ns": 10,
                "end_ns": 190,
                "default_tick_size": 0.25,
                "tick_sizes": tick_sizes,
                "simulator": {
                    "instrument": "BYBIT.BTCUSDTP",
                    "latency_model": {
                        "type": "constant_receive",
                        "alo_submit_ms": 0,
                        "non_alo_submit_ms": 0,
                        "cancel_ms": 0
                    }
                }
            });
            let path = case_dir.join("simulation.json");
            fs::write(&path, serde_json::to_string_pretty(&cfg).unwrap()).unwrap();
            path
        };

        // 1. Native recording has a broken market_definition -> external replay still loads.
        let md_broken = md.join("broken");
        write_test_avro_with_raw_def(
            &md_broken.join("bybit/linear/events/BTCUSDT/1970/01/01/1_200.avro"),
            b"not-valid-json",
        );

        let spec_default =
            SimulationSpec::from_path(&write_external_spec("broken_default", &md_broken, None))
                .unwrap();
        assert!(
            !spec_default
                .tick_sizes
                .contains_key(&InstrumentId::from("BYBIT.BTCUSDTP"))
        );
        assert_eq!(spec_default.default_tick_size, 0.25);

        let spec_explicit = SimulationSpec::from_path(&write_external_spec(
            "broken_explicit",
            &md_broken,
            Some(0.5),
        ))
        .unwrap();
        assert_eq!(
            spec_explicit.tick_sizes[&InstrumentId::from("BYBIT.BTCUSDTP")],
            0.5
        );

        // 2. Native recordings change tick from 0.1 to 0.5 -> external replay still loads.
        let md_changed = md.join("changed");
        write_test_avro_with_def(
            &md_changed.join("bybit/linear/events/BTCUSDT/1970/01/01/1_100.avro"),
            &serde_json::json!({"instrument": "BYBIT.BTCUSDTP", "tick_size": "0.1", "qty_step": "0.001"}),
        );
        write_test_avro_with_def(
            &md_changed.join("bybit/linear/events/BTCUSDT/1970/01/01/100_200.avro"),
            &serde_json::json!({"instrument": "BYBIT.BTCUSDTP", "tick_size": "0.5", "qty_step": "0.001"}),
        );
        let spec_changed =
            SimulationSpec::from_path(&write_external_spec("changed_default", &md_changed, None))
                .unwrap();
        assert!(
            !spec_changed
                .tick_sizes
                .contains_key(&InstrumentId::from("BYBIT.BTCUSDTP"))
        );

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pendle_lob_spec_reads_decimals_from_market_definition() {
        let dir = test_dir("pendle_lob_pt_decimals");
        let md = dir.join("md");
        let inst_6 = "PENDLELOB.1.PT_USD3_28JAN2027_111111";
        let inst_18 = "PENDLELOB.1.PT_STRCX_28JAN2027_222222";
        write_test_avro_with_def(
            &md.join("pendlelob/events/1_0x111111_pt/1970/01/01/1_100.avro"),
            &serde_json::json!({"instrument": inst_6, "pt_decimals": 6, "precision_decimal": 2}),
        );
        write_test_avro_with_def(
            &md.join("pendlelob/events/1_0x222222_pt/1970/01/01/1_100.avro"),
            &serde_json::json!({"instrument": inst_18, "pt_decimals": 18}),
        );

        for (inst, expected) in [(inst_6, 6u8), (inst_18, 18u8)] {
            let case_dir = dir.join(format!("case_{expected}"));
            fs::create_dir_all(&case_dir).unwrap();
            fs::write(
                case_dir.join("strategy.json"),
                serde_json::to_string_pretty(&serde_json::json!({
                    "actors": [],
                    "signals": [],
                    "feeds": [{"instrument": inst}],
                    "pnl_monitor_params": {"drawdown_reduce": 1, "drawdown_shutdown": 2}
                }))
                .unwrap(),
            )
            .unwrap();
            let sim_path = case_dir.join("simulation.json");
            fs::write(
                &sim_path,
                serde_json::to_string_pretty(&serde_json::json!({
                    "strategy_path": "strategy.json",
                    "market_data_root": md,
                    "instruments": [inst],
                    "start_ns": 10,
                    "end_ns": 90,
                    "default_tick_size": 0.000001,
                    "fees_bps": {inst: {"maker": 0.0, "taker": 5.0}},
                    "simulator": {
                        "instrument": inst,
                        "latency_model": {
                            "type": "constant_receive",
                            "alo_submit_ms": 0,
                            "non_alo_submit_ms": 0,
                            "cancel_ms": 0
                        }
                    }
                }))
                .unwrap(),
            )
            .unwrap();
            let spec = SimulationSpec::from_path(&sim_path).unwrap();
            assert_eq!(
                spec.pendle_lob_pt_decimals.get(&InstrumentId::from(inst)),
                Some(&expected),
                "{inst}"
            );
            // The second market's definition names no precision.
            assert_eq!(
                spec.pendle_lob_precision_decimals
                    .get(&InstrumentId::from(inst)),
                (inst == inst_6).then_some(&2),
                "{inst}"
            );
        }

        fs::remove_dir_all(dir).unwrap();
    }

    /// The recorder can restart at another precision. Warmup images and packets
    /// read ahead for the order latency reach the simulator too.
    #[test]
    fn pendle_lob_precision_covers_warmup_and_lookahead() {
        let dir = test_dir("pendle_lob_precision_window");
        let md = dir.join("md");
        let inst = "PENDLELOB.1.PT_USD3_28JAN2027_111111";
        const S: u64 = 1_000_000_000;
        for (start, end, precision) in [(1, 100, 2), (100, 200, 3), (200, 300, 1)] {
            write_test_avro_with_def(
                &md.join(format!(
                    "pendlelob/events/1_0x111111_pt/1970/01/01/{}_{}.avro",
                    start * S,
                    end * S
                )),
                &serde_json::json!({"instrument": inst, "precision_decimal": precision}),
            );
        }
        fs::write(
            dir.join("strategy.json"),
            serde_json::json!({
                "actors": [],
                "signals": [],
                "feeds": [{"instrument": inst}],
                "pnl_monitor_params": {"drawdown_reduce": 1, "drawdown_shutdown": 2}
            })
            .to_string(),
        )
        .unwrap();
        let precision = |init: Option<u64>, start: u64, end: u64, latency_ms: u64| {
            let path = dir.join("simulation.json");
            fs::write(
                &path,
                serde_json::json!({
                    "strategy_path": "strategy.json",
                    "market_data_root": md,
                    "instruments": [inst],
                    "init_ns": init.map(|init| init * S),
                    "start_ns": start * S,
                    "end_ns": end * S,
                    "default_tick_size": 0.000001,
                    "fees_bps": {inst: {"maker": 0.0, "taker": 5.0}},
                    "simulator": {
                        "instrument": inst,
                        "latency_model": {
                            "type": "constant_receive",
                            "alo_submit_ms": latency_ms,
                            "non_alo_submit_ms": latency_ms,
                            "cancel_ms": latency_ms,
                            "fill_delta_vs_md_ms": -(latency_ms as i64)
                        }
                    }
                })
                .to_string(),
            )
            .unwrap();
            SimulationSpec::from_path(&path)
                .map(|spec| spec.pendle_lob_precision_decimals[&InstrumentId::from(inst)])
                .map_err(|error| format!("{error:#}"))
        };
        assert_eq!(precision(None, 120, 190, 0), Ok(3));
        assert_eq!(precision(Some(105), 105, 190, 0), Ok(3));
        let changed = "changed precision_decimal";
        // The default warmup, then a longer one, reach the first segment.
        let error = precision(None, 105, 190, 0).unwrap_err();
        assert!(error.contains(changed), "{error}");
        let error = precision(Some(50), 120, 190, 0).unwrap_err();
        assert!(error.contains(changed), "{error}");
        // Read-ahead reaches the last one.
        let error = precision(None, 120, 199, 2_000).unwrap_err();
        assert!(error.contains(changed), "{error}");

        fs::remove_dir_all(dir).unwrap();
    }
}

fn dedup_in_order(instruments: Vec<InstrumentId>) -> Vec<InstrumentId> {
    let mut seen = std::collections::BTreeSet::new();
    instruments
        .into_iter()
        .filter(|instrument| seen.insert(instrument.clone()))
        .collect()
}
