//! Live paper-trading simulation (`monte_bot --live-sim`): runs the full
//! [`LiveRuntime`] loop against live NATS market data while executing orders
//! in [`MultiInstrumentOrderBookExchangeSimulator`] with queue modeling,
//! latencies, and venue fees.

use super::live::{LiveRunner, LiveRuntime, LiveVenue};
use super::*;
use crate::build_live_sim_strategy_engine;
use crate::strategy_simulation::{
    FeeBpsSpec, LevelQueueModelSpec, build_order_rules, resolve_fees_for_instruments,
    validate_order_size_inputs,
};
use monte_core::StrategyId;
use monte_simulator::{
    DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT, MultiInstrumentOrderBookExchangeSimulator,
    OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig, SubmitLatency,
};
use monte_strategy::OrderSizeRules;
use serde::Deserialize;

const MIN_SIM_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// JSON file passed via `--sim-config <PATH>` to customize latencies,
/// fees, starting positions, and order size rules for `--live-sim`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveSimConfig {
    #[serde(alias = "default_submit_latency_to_md_ms")]
    default_submit_latency_ms: Option<u64>,
    default_alo_submit_latency_ms: Option<u64>,
    default_non_alo_submit_latency_ms: Option<u64>,
    #[serde(alias = "default_cancel_latency_to_md_ms")]
    default_cancel_latency_ms: Option<u64>,
    #[serde(default)]
    default_fill_delta_vs_md_ms: Option<i64>,
    #[serde(default)]
    max_feed_age_seconds: Option<f64>,
    #[serde(default)]
    simulators: Vec<LiveSimInstrumentSpec>,
    #[serde(default)]
    fees_bps: BTreeMap<InstrumentId, FeeBpsSpec>,
    #[serde(default)]
    starting_positions: BTreeMap<InstrumentId, f64>,
    #[serde(default)]
    size_steps: BTreeMap<InstrumentId, f64>,
    #[serde(default)]
    min_order_notionals: BTreeMap<InstrumentId, f64>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveSimInstrumentSpec {
    instrument: InstrumentId,
    #[serde(alias = "submit_latency_to_md_ms")]
    submit_latency_ms: Option<u64>,
    alo_submit_latency_ms: Option<u64>,
    non_alo_submit_latency_ms: Option<u64>,
    #[serde(alias = "cancel_latency_to_md_ms")]
    cancel_latency_ms: Option<u64>,
    #[serde(default)]
    fill_delta_vs_md_ms: Option<i64>,
    #[serde(default)]
    level_queue_model: LevelQueueModelSpec,
    #[serde(default)]
    level_cancel_ahead_exponent: Option<f64>,
    kraken_futures: Option<LiveFuturesRules>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveFuturesRules {
    tick_size: f64,
    maker_protection_millis: u64,
}

/// A [`LiveVenue`] backed by [`MultiInstrumentOrderBookExchangeSimulator`].
///
/// Market data updates for simulated instruments are stamped onto the live
/// runtime's non-decreasing receive clock so recorder/bot clock skew cannot
/// leak into simulated latencies, fills, or markouts. Outgoing requests start
/// their simulated latency no earlier than actual dispatch time.
pub(super) struct LiveSimVenue {
    simulator: MultiInstrumentOrderBookExchangeSimulator,
    venue_label: String,
    last_clock_ns: u64,
    max_feed_age_seconds: Option<f64>,
}

impl LiveSimVenue {
    fn new(
        simulator: MultiInstrumentOrderBookExchangeSimulator,
        venue_label: String,
        max_feed_age_seconds: Option<f64>,
    ) -> Self {
        Self {
            simulator,
            venue_label,
            last_clock_ns: 0,
            max_feed_age_seconds,
        }
    }

    fn advance_clock(&mut self, timestamp_ns: u64) -> u64 {
        self.last_clock_ns = self.last_clock_ns.max(timestamp_ns);
        self.last_clock_ns
    }

    fn dispatch_now(&mut self) -> u64 {
        self.advance_clock(now_timestamp_ns())
    }
}

fn clamp_submit(mut request: SubmitOrderRequest, min_ts: u64) -> SubmitOrderRequest {
    request.timestamp = request.timestamp.max(min_ts);
    request
}

fn clamp_cancel(mut request: CancelOrderRequest, min_ts: u64) -> CancelOrderRequest {
    request.timestamp = request.timestamp.max(min_ts);
    request
}

fn clamp_replace(mut request: ReplaceOrderRequest, min_ts: u64) -> ReplaceOrderRequest {
    request.submit.timestamp = request.submit.timestamp.max(min_ts);
    request
}

impl ExecutionVenue for LiveSimVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        let now = self.dispatch_now();
        self.simulator.submit(clamp_submit(request, now))
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        let now = self.dispatch_now();
        self.simulator.cancel(clamp_cancel(request, now))
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        let now = self.dispatch_now();
        self.simulator.replace(clamp_replace(request, now))
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        let now = self.dispatch_now();
        self.simulator.advance_to(now);
        self.simulator.poll()
    }

    fn events_seen_at_their_timestamp(&self) -> bool {
        true
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let now = self.dispatch_now();
        let clamped: Vec<OrderRequest> = requests
            .iter()
            .cloned()
            .map(|request| match request {
                OrderRequest::Submit(submit) => OrderRequest::Submit(clamp_submit(submit, now)),
                OrderRequest::Cancel(cancel) => OrderRequest::Cancel(clamp_cancel(cancel, now)),
                OrderRequest::Replace(replace) => {
                    OrderRequest::Replace(clamp_replace(replace, now))
                }
            })
            .collect();
        self.simulator.send_batch(&clamped)
    }
}

impl LiveVenue for LiveSimVenue {
    fn venue_label(&self) -> String {
        self.venue_label.clone()
    }

    fn gas_spent_mon(&self) -> f64 {
        0.0
    }

    fn next_event_ns(&self) -> Option<u64> {
        self.simulator.next_event_timestamp()
    }

    fn prioritizes_overdue_timers(&self) -> bool {
        true
    }

    fn backlog_max_feed_age_seconds(&self) -> Option<f64> {
        self.max_feed_age_seconds
    }

    fn starts_wallet_monitors(&self) -> bool {
        false
    }

    fn on_market_data_packet(
        runner: &mut LiveRunner<Self>,
        packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        let clock = runner.venue.advance_clock(
            runner
                .engine
                .market_data
                .cycle_timestamp(packet.timestamp()),
        );
        runner
            .venue
            .simulator
            .on_market_data_packet_at(packet, clock);
        let events = runner.venue.simulator.poll();
        if events.is_empty() {
            return Ok(Vec::new());
        }
        runner
            .on_order_events(events)
            .map_err(|error| CliError::Live(format!("{error:?}")))
    }
}

/// Isolate a `--live-sim` run's identity from a live bot using the same
/// `runtime.json`: always suffix `_sim` onto `strategy_id`, which separates
/// default NATS status/control/log subjects, control command validation, and
/// default `/data/post_trade/<strategy>` output paths.
pub(super) fn isolate_live_sim_config(config: &RuntimeConfig) -> Result<RuntimeConfig, CliError> {
    let strategy_id = strategy_id_for_config(config)?;
    let mut cloned = config.clone();
    cloned.strategy_id = Some(StrategyId::from(format!("{strategy_id}_sim")));
    Ok(cloned)
}

/// Assemble a [`LiveRuntime<LiveSimVenue>`] for `--live-sim` without reading
/// signing keys, locking wallets, or touching exchange APIs.
pub(super) fn live_sim_runtime(
    config: &RuntimeConfig,
    sink: RuntimePostTradeSink,
    sim_config_path: Option<&Path>,
    signal_registry: &SignalRegistry,
) -> Result<LiveRuntime<LiveSimVenue>, CliError> {
    let sim_config = match sim_config_path {
        Some(path) => load_sim_config(path)?,
        None => LiveSimConfig::default(),
    };
    let instruments: Vec<InstrumentId> = config
        .venues
        .iter()
        .map(|venue| {
            venue
                .instrument()
                .cloned()
                .ok_or_else(|| CliError::Live("every venue needs its instrument".into()))
        })
        .collect::<Result<_, _>>()?;
    let instrument_set: BTreeSet<InstrumentId> = instruments.iter().cloned().collect();

    validate_sim_config(&sim_config, &instrument_set)?;

    let fees = resolve_fees_for_instruments(&instruments, &sim_config.fees_bps)
        .map_err(|error| CliError::Usage(error.to_string()))?;

    let defaults = (
        sim_config.default_submit_latency_ms,
        sim_config.default_alo_submit_latency_ms,
        sim_config.default_non_alo_submit_latency_ms,
    );
    let default_submit = match defaults {
        (None, None, None) => None,
        (shared, alo, non_alo) => Some(SubmitLatency::from_fields(shared, alo, non_alo)
            .map_err(|_| CliError::Usage("--sim-config: set either default_submit_latency_ms alone or both default_alo_submit_latency_ms and default_non_alo_submit_latency_ms".into()))?),
    };
    let default_cancel_ms = sim_config.default_cancel_latency_ms;
    let default_fill_delta_ms = sim_config.default_fill_delta_vs_md_ms.unwrap_or(0);

    let per_instrument: BTreeMap<InstrumentId, &LiveSimInstrumentSpec> = sim_config
        .simulators
        .iter()
        .map(|spec| (spec.instrument.clone(), spec))
        .collect();

    let mut simulator_configs = Vec::with_capacity(instruments.len());
    let mut max_order_latency_ms = 0;
    for instrument in &instruments {
        if !OrderBookExchangeSimulator::simulates(instrument) {
            return Err(CliError::Live(format!(
                "cannot live-simulate {instrument}: this venue has no fill model"
            )));
        }
        let spec = per_instrument.get(instrument).copied();
        // A local submit specification replaces the entire default specification.
        let local = spec.map(|s| {
            (
                s.submit_latency_ms,
                s.alo_submit_latency_ms,
                s.non_alo_submit_latency_ms,
            )
        });
        let submit = match (local, default_submit) {
            (None | Some((None, None, None)), Some(default)) => default,
            _ => {
                let (shared, alo, non_alo) = local.unwrap_or_default();
                SubmitLatency::from_fields(shared, alo, non_alo).map_err(|error| {
                    CliError::Usage(format!("{instrument}: {error} in --sim-config"))
                })?
            }
        };
        let cancel = spec.and_then(|s| s.cancel_latency_ms).or(default_cancel_ms);
        let cancel_ms = cancel.ok_or_else(|| CliError::Usage(format!(
            "{instrument}: missing cancel_latency_ms in --sim-config or default_cancel_latency_ms"
        )))?;
        let fill_delta_ms = spec
            .and_then(|s| s.fill_delta_vs_md_ms)
            .unwrap_or(default_fill_delta_ms);
        let queue_model: monte_simulator::LevelQueueModel = spec
            .map(|s| s.level_queue_model)
            .unwrap_or_default()
            .into();
        let cancel_ahead_exponent = spec
            .and_then(|s| s.level_cancel_ahead_exponent)
            .unwrap_or(DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT);

        let mut sim_cfg = OrderBookExchangeSimulatorConfig::with_latencies(submit, cancel_ms)
            .with_fill_delta_vs_md_ms(fill_delta_ms)
            .with_fees(fees[instrument])
            .with_level_queue_model(queue_model)
            .with_level_cancel_ahead_exponent(cancel_ahead_exponent);
        let rules = spec.and_then(|s| s.kraken_futures.as_ref());
        if monte_engine::SourceExchange::from_instrument(instrument)
            == monte_engine::SourceExchange::KrakenFutures
        {
            let rules = rules.ok_or_else(|| CliError::Usage(format!("{instrument}: set kraken_futures.tick_size and maker_protection_millis in --sim-config")))?;
            if !rules.tick_size.is_finite() || rules.tick_size <= 0. {
                return Err(CliError::Usage(format!(
                    "{instrument}: invalid Kraken Futures tick"
                )));
            }
            sim_cfg.kraken_futures = Some(monte_simulator::KrakenFuturesRules {
                tick_size: rules.tick_size,
                price_precision: rules
                    .tick_size
                    .to_string()
                    .split_once('.')
                    .map_or(0, |(_, d)| d.len() as u32),
                maker_protection_millis: rules.maker_protection_millis,
            });
        } else if rules.is_some() {
            return Err(CliError::Usage(format!(
                "{instrument}: unexpected kraken_futures rules"
            )));
        }
        max_order_latency_ms = max_order_latency_ms
            .max(match submit {
                SubmitLatency::Shared(ms) => ms,
                SubmitLatency::Explicit { alo_ms, non_alo_ms } => alo_ms.max(non_alo_ms),
            })
            .max(cancel_ms)
            .max(fill_delta_ms as u64);
        simulator_configs.push((instrument.clone(), sim_cfg));
    }

    let mut simulator = MultiInstrumentOrderBookExchangeSimulator::new(simulator_configs)
        .map_err(|error| CliError::Live(error.to_string()))?;
    // Post-trade logs already stream every action, response, and fill to disk;
    // unbounded in-memory simulator logs would grow forever in a live process.
    simulator.set_log_retention(false);

    let order_rules = resolve_order_rules(&instruments, &sim_config);
    let engine = build_live_sim_strategy_engine(
        config,
        signal_registry,
        0,
        sim_config.starting_positions,
        order_rules,
    )?;

    let venue_names: Vec<String> = config
        .venues
        .iter()
        .map(|venue| venue.venue_type().to_ascii_lowercase())
        .collect();
    let venue_label = format!("sim({})", venue_names.join("+"));
    let shutdown_grace = MIN_SIM_SHUTDOWN_GRACE.max(Duration::from_millis(
        max_order_latency_ms.saturating_mul(3).saturating_add(1_000),
    ));
    let venue = LiveSimVenue::new(simulator, venue_label, sim_config.max_feed_age_seconds);

    LiveRuntime::new(
        StrategyRunner::new(engine, venue, sink),
        config,
        shutdown_grace,
    )
}

fn load_sim_config(path: &Path) -> Result<LiveSimConfig, CliError> {
    let input = fs::read_to_string(path)?;
    serde_json::from_str(&input).map_err(|error| {
        CliError::Usage(format!("invalid --sim-config {}: {error}", path.display()))
    })
}

fn ensure_traded_keys<'a>(
    field: &str,
    keys: impl IntoIterator<Item = &'a InstrumentId>,
    instruments: &BTreeSet<InstrumentId>,
) -> Result<(), CliError> {
    for instrument in keys {
        if !instruments.contains(instrument) {
            return Err(CliError::Usage(format!(
                "--sim-config {field}.{instrument} is not traded by any venue in runtime config"
            )));
        }
    }
    Ok(())
}

fn validate_sim_config(
    sim_config: &LiveSimConfig,
    instruments: &BTreeSet<InstrumentId>,
) -> Result<(), CliError> {
    if let Some(fill_delta_ms) = sim_config.default_fill_delta_vs_md_ms
        && fill_delta_ms < 0
    {
        return Err(CliError::Usage(format!(
            "--sim-config default_fill_delta_vs_md_ms must be non-negative in --live-sim, got \
             {fill_delta_ms}"
        )));
    }
    if let Some(max_age) = sim_config.max_feed_age_seconds
        && (!max_age.is_finite() || max_age <= 0.0)
    {
        return Err(CliError::Usage(format!(
            "--sim-config max_feed_age_seconds must be finite and positive, got {max_age}"
        )));
    }
    let mut seen_simulators = BTreeSet::new();
    for spec in &sim_config.simulators {
        ensure_traded_keys("simulators", [&spec.instrument], instruments)?;
        if !seen_simulators.insert(spec.instrument.clone()) {
            return Err(CliError::Usage(format!(
                "--sim-config lists {} more than once in simulators",
                spec.instrument
            )));
        }
        if let Some(fill_delta_ms) = spec.fill_delta_vs_md_ms
            && fill_delta_ms < 0
        {
            return Err(CliError::Usage(format!(
                "--sim-config simulators.{}.fill_delta_vs_md_ms must be non-negative in \
                 --live-sim, got {fill_delta_ms}",
                spec.instrument
            )));
        }
        if let Some(exponent) = spec.level_cancel_ahead_exponent
            && !(exponent.is_finite() && exponent > 0.0)
        {
            return Err(CliError::Usage(format!(
                "--sim-config simulators.{}.level_cancel_ahead_exponent must be positive and \
                 finite; got {exponent}",
                spec.instrument
            )));
        }
        if spec.level_queue_model == LevelQueueModelSpec::RiskAverse
            && spec.level_cancel_ahead_exponent.is_some()
        {
            return Err(CliError::Usage(format!(
                "--sim-config simulators.{}.level_cancel_ahead_exponent cannot be set when \
                 level_queue_model is \"risk_averse\"",
                spec.instrument
            )));
        }
    }
    ensure_traded_keys(
        "starting_positions",
        sim_config.starting_positions.keys(),
        instruments,
    )?;
    if let Some((instrument, position)) = sim_config
        .starting_positions
        .iter()
        .find(|(_, position)| !position.is_finite())
    {
        return Err(CliError::Usage(format!(
            "--sim-config starting_positions.{instrument} must be finite, not {position}"
        )));
    }
    ensure_traded_keys("size_steps", sim_config.size_steps.keys(), instruments)?;
    ensure_traded_keys(
        "min_order_notionals",
        sim_config.min_order_notionals.keys(),
        instruments,
    )?;
    validate_order_size_inputs(&sim_config.size_steps, &sim_config.min_order_notionals)
        .map_err(|error| CliError::Usage(format!("--sim-config {error}")))
}

fn resolve_order_rules(
    instruments: &[InstrumentId],
    sim_config: &LiveSimConfig,
) -> BTreeMap<InstrumentId, OrderSizeRules> {
    instruments
        .iter()
        .filter_map(|instrument| {
            let rules = build_order_rules(
                instrument,
                sim_config.size_steps.get(instrument).copied(),
                sim_config.min_order_notionals.get(instrument).copied(),
            );
            (rules != OrderSizeRules::default()).then(|| (instrument.clone(), rules))
        })
        .collect()
}

#[cfg(test)]
#[path = "live_sim_tests.rs"]
mod tests;
