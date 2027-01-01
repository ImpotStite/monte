use anyhow::{Context, Result, anyhow};
use monte_core::{InstrumentId, SignalId, Timestamp};
use monte_execution::FillLiquidity;
use monte_post_trade::{ActionRecord, FillRecord};
use monte_signals::SignalSnapshot;
use monte_strategy::{StrategyEngine, StrategyMetrics, StrategyRuntime};
use serde::Serialize;
use std::collections::BTreeMap;

use super::feed_silence::SilentFeedStats;
use super::gas::InstrumentGas;
use super::interruptions::{EnteredMode, PauseCause, PauseStats};
use super::order_quota::OrderQuotaSummary;
use super::records::SimulationResponseRecord;
use crate::markouts::{FillCategory, MarkoutHorizonSummary};

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub(crate) enum SimulationRunSummary {
    Single(SimulationSummary),
    Multi {
        strategies: BTreeMap<String, SimulationSummary>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct SimulationSummary {
    /// Number of action records across all instruments. A modify counts once.
    pub(crate) num_actions: usize,
    pub(crate) pnl: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) max_drawdown: Option<f64>,
    /// How `pnl` changed in each period of the run, with the spec's
    /// `pnl_period_s`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) pnl_periods: Option<super::pnl_periods::PnlPeriodsSummary>,
    /// Whether the run turned drawdown limits off. Written only when true.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) ignore_drawdown_limits: bool,
    pub(crate) closed_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) funding_quote: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) yield_quote: Option<f64>,
    /// Pendle's maker rewards, in quote. Not part of `pnl`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) maker_rewards_quote: Option<f64>,
    /// Rewards from the spec's `holder_rewards`, not part of `pnl`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) holder_rewards_quote: Option<f64>,
    /// Gas, in quote, of the instruments the spec's `gas` lists; with it,
    /// the PnL net of it. Neither is written when the spec lists none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) gas_quote: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) pnl_after_gas: Option<f64>,
    /// What the orders cost beyond the quota trading earned, over the venues
    /// the spec's `order_quota` lists. Not part of `pnl`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) order_quota_quote: Option<f64>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) order_quota: BTreeMap<String, OrderQuotaSummary>,
    /// The strategy's feeds that went silent long enough to hold it.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) silent_feeds: BTreeMap<InstrumentId, SilentFeedStats>,
    /// The feeds whose book the strategy needs and lost before the end of the
    /// run, so it stopped trading early.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) missing_books: BTreeMap<InstrumentId, MissingBook>,
    /// When and why the strategy entered `Stopped` mode, if the run ended in
    /// it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) stopped_mode: Option<EnteredMode>,
    /// When and why the strategy first entered `ReducePosition` mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reduce_position_mode: Option<EnteredMode>,
    /// How often and how long the strategy could send no new order without
    /// being in `Stopped` mode. No two causes count the same time.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) paused: BTreeMap<PauseCause, PauseStats>,
    pub(crate) instr_stats: BTreeMap<InstrumentId, InstrumentStats>,
}

/// A book still missing, or crossed, at the end of a run.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub(crate) struct MissingBook {
    /// When the strategy lost it.
    pub(crate) open_since_ns: Timestamp,
}

pub(crate) fn missing_books(engine: &StrategyEngine) -> BTreeMap<InstrumentId, MissingBook> {
    (engine.missing_books_since().into_iter())
        .map(|(instrument, open_since_ns)| (instrument, MissingBook { open_since_ns }))
        .collect()
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct InstrumentStats {
    pub(crate) ending_position: f64,
    pub(crate) num_fills: usize,
    /// On a level venue, the fills and volume from book messages crossing our
    /// orders before any trade reached them. A trade can still print later
    /// where the book leads its trades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) num_book_cross_fills: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) book_cross_volume: Option<f64>,
    pub(crate) volume: f64,
    pub(crate) pass_volume: f64,
    pub(crate) aggr_volume: f64,
    /// `num_fills` and `volume` split by category: every category, except
    /// `Unknown` when it has no fills.
    pub(crate) fills_by_category: BTreeMap<FillCategory, CategoryFills>,
    pub(crate) num_submit_attempts: usize,
    pub(crate) num_submit_rejects: usize,
    pub(crate) num_submit_successes: usize,
    pub(crate) num_cancel_attempts: usize,
    pub(crate) num_cancel_rejects: usize,
    pub(crate) num_cancel_successes: usize,
    /// The rejects by reason, as `responses_csv` names it.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) submit_reject_reasons: BTreeMap<String, usize>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) cancel_reject_reasons: BTreeMap<String, usize>,
    pub(crate) min_position: f64,
    pub(crate) max_position: f64,
    pub(crate) ending_mark_price: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) gas: Option<InstrumentGas>,
    /// What `markouts` are marked to, reported beside them because markouts
    /// on different marks are not comparable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) pnl_mark_signal: Option<SignalId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) markouts: Option<Vec<MarkoutHorizonSummary>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct CategoryFills {
    pub(crate) num_fills: usize,
    pub(crate) volume: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct InstrumentStatsBuilder {
    num_fills: usize,
    volume: f64,
    pass_volume: f64,
    aggr_volume: f64,
    fills_by_category: BTreeMap<FillCategory, CategoryFills>,
    num_submit_attempts: usize,
    num_submit_rejects: usize,
    num_submit_successes: usize,
    num_cancel_attempts: usize,
    num_cancel_rejects: usize,
    num_cancel_successes: usize,
    submit_reject_reasons: BTreeMap<String, usize>,
    cancel_reject_reasons: BTreeMap<String, usize>,
    min_position: f64,
    max_position: f64,
}

impl InstrumentStatsBuilder {
    fn new(starting_position: f64) -> Self {
        Self {
            num_fills: 0,
            volume: 0.0,
            pass_volume: 0.0,
            aggr_volume: 0.0,
            fills_by_category: FillCategory::ALL
                .into_iter()
                .filter(|category| category.always_listed())
                .map(|category| (category, CategoryFills::default()))
                .collect(),
            num_submit_attempts: 0,
            num_submit_rejects: 0,
            num_submit_successes: 0,
            num_cancel_attempts: 0,
            num_cancel_rejects: 0,
            num_cancel_successes: 0,
            submit_reject_reasons: BTreeMap::new(),
            cancel_reject_reasons: BTreeMap::new(),
            min_position: starting_position,
            max_position: starting_position,
        }
    }

    fn observe_position(&mut self, position: f64) {
        self.min_position = self.min_position.min(position);
        self.max_position = self.max_position.max(position);
    }

    fn observe_fill(&mut self, actor_type: &str, liquidity: FillLiquidity, quantity: f64) {
        self.num_fills += 1;
        self.volume += quantity;
        match liquidity {
            FillLiquidity::Passive => self.pass_volume += quantity,
            FillLiquidity::Aggressive => self.aggr_volume += quantity,
            FillLiquidity::Unknown if actor_type == "Aggressor" => self.aggr_volume += quantity,
            FillLiquidity::Unknown => self.pass_volume += quantity,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SimulationSummaryBuilder {
    stats: BTreeMap<InstrumentId, InstrumentStatsBuilder>,
}

impl SimulationSummaryBuilder {
    pub(crate) fn from_engine(engine: &StrategyEngine) -> Self {
        let ending_positions = ending_positions(engine);
        Self {
            stats: initial_instrument_stats(engine, &ending_positions),
        }
    }

    pub(crate) fn record_action(&mut self, record: &ActionRecord) {
        let (submits, cancels) = record.action_type.submit_and_cancel_counts();
        if submits > 0 || cancels > 0 {
            let builder = self
                .stats
                .entry(record.instrument.clone())
                .or_insert_with(|| InstrumentStatsBuilder::new(0.0));
            builder.num_submit_attempts += submits;
            builder.num_cancel_attempts += cancels;
        }
    }

    pub(crate) fn record_fill(&mut self, record: &FillRecord) {
        let builder = self
            .stats
            .entry(record.instrument.clone())
            .or_insert_with(|| InstrumentStatsBuilder::new(0.0));
        builder.observe_fill(&record.actor_type, record.liquidity, record.quantity);
        builder.observe_position(record.position_instr_after_fill);
    }

    pub(crate) fn record_fill_category(&mut self, record: &FillRecord, category: FillCategory) {
        let builder = self
            .stats
            .entry(record.instrument.clone())
            .or_insert_with(|| InstrumentStatsBuilder::new(0.0));
        let fills = builder.fills_by_category.entry(category).or_default();
        fills.num_fills += 1;
        fills.volume += record.quantity;
    }

    pub(crate) fn record_response(
        &mut self,
        response: &SimulationResponseRecord,
        instrument: Option<&InstrumentId>,
    ) -> Result<()> {
        let Some((internal_order_id, update)) = response_stats_update(response) else {
            return Ok(());
        };
        let instrument = instrument.with_context(|| {
            format!("response for unknown internal order ID {internal_order_id}")
        })?;
        let builder = self
            .stats
            .entry(instrument.clone())
            .or_insert_with(|| InstrumentStatsBuilder::new(0.0));
        update(builder);
        match response {
            SimulationResponseRecord::Rejected { reject_reason, .. } => {
                count_reason(&mut builder.submit_reject_reasons, reject_reason);
            }
            SimulationResponseRecord::CancelRejected { reject_reason, .. } => {
                count_reason(&mut builder.cancel_reject_reasons, reject_reason);
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn finish(
        self,
        engine: &StrategyEngine,
        num_actions: usize,
        ending_mark_prices: &BTreeMap<InstrumentId, f64>,
    ) -> Result<SimulationSummary> {
        let pnl = pnl_from_valuations(&engine.strategy, ending_mark_prices)?;
        let ending_positions = ending_positions(engine);
        finish_summary(
            pnl,
            num_actions,
            self.stats,
            ending_positions,
            ending_mark_prices,
        )
    }
}

fn finish_summary(
    pnl: f64,
    num_actions: usize,
    stats: BTreeMap<InstrumentId, InstrumentStatsBuilder>,
    ending_positions: BTreeMap<InstrumentId, f64>,
    ending_mark_prices: &BTreeMap<InstrumentId, f64>,
) -> Result<SimulationSummary> {
    let mut instr_stats = BTreeMap::new();
    let mut ending_mark_value = 0.0;
    for (instrument, mut builder) in stats {
        let ending_position = ending_positions.get(&instrument).copied().unwrap_or(0.0);
        builder.observe_position(ending_position);
        let ending_mark_price = ending_mark_prices
            .get(&instrument)
            .copied()
            .with_context(|| format!("missing ending mark price for {instrument}"))?;
        ending_mark_value += ending_position * ending_mark_price;
        instr_stats.insert(
            instrument,
            InstrumentStats {
                ending_position,
                num_fills: builder.num_fills,
                num_book_cross_fills: None,
                book_cross_volume: None,
                volume: builder.volume,
                pass_volume: builder.pass_volume,
                aggr_volume: builder.aggr_volume,
                fills_by_category: builder.fills_by_category,
                num_submit_attempts: builder.num_submit_attempts,
                num_submit_rejects: builder.num_submit_rejects,
                num_submit_successes: builder.num_submit_successes,
                num_cancel_attempts: builder.num_cancel_attempts,
                num_cancel_rejects: builder.num_cancel_rejects,
                num_cancel_successes: builder.num_cancel_successes,
                submit_reject_reasons: builder.submit_reject_reasons,
                cancel_reject_reasons: builder.cancel_reject_reasons,
                min_position: builder.min_position,
                max_position: builder.max_position,
                ending_mark_price,
                gas: None,
                pnl_mark_signal: None,
                markouts: None,
            },
        );
    }

    Ok(SimulationSummary {
        num_actions,
        pnl,
        max_drawdown: None,
        pnl_periods: None,
        ignore_drawdown_limits: false,
        closed_usd: pnl - ending_mark_value,
        funding_quote: None,
        yield_quote: None,
        maker_rewards_quote: None,
        holder_rewards_quote: None,
        gas_quote: None,
        pnl_after_gas: None,
        order_quota_quote: None,
        order_quota: BTreeMap::new(),
        silent_feeds: BTreeMap::new(),
        missing_books: BTreeMap::new(),
        stopped_mode: None,
        reduce_position_mode: None,
        paused: BTreeMap::new(),
        instr_stats,
    })
}

fn count_reason(reasons: &mut BTreeMap<String, usize>, reason: &str) {
    match reasons.get_mut(reason) {
        Some(count) => *count += 1,
        None => {
            reasons.insert(reason.to_owned(), 1);
        }
    }
}

type StatsUpdate = fn(&mut InstrumentStatsBuilder);

fn response_stats_update(response: &SimulationResponseRecord) -> Option<(&str, StatsUpdate)> {
    match response {
        SimulationResponseRecord::Accepted {
            internal_order_id, ..
        } => Some((internal_order_id.as_str(), |builder| {
            builder.num_submit_successes += 1;
        })),
        SimulationResponseRecord::Rejected {
            internal_order_id, ..
        } => Some((internal_order_id.as_str(), |builder| {
            builder.num_submit_rejects += 1;
        })),
        SimulationResponseRecord::CancelAccepted {
            internal_order_id, ..
        } => Some((internal_order_id.as_str(), |builder| {
            builder.num_cancel_successes += 1;
        })),
        SimulationResponseRecord::CancelRejected {
            internal_order_id, ..
        } => Some((internal_order_id.as_str(), |builder| {
            builder.num_cancel_rejects += 1;
        })),
        SimulationResponseRecord::Expired { .. }
        | SimulationResponseRecord::Fill(_)
        | SimulationResponseRecord::FillReversed { .. } => None,
    }
}

pub(crate) fn final_pnl_marks(
    engine: &StrategyEngine,
    last_pnl_marks: Option<&BTreeMap<InstrumentId, f64>>,
    last_metrics: Option<StrategyMetrics>,
) -> Result<BTreeMap<InstrumentId, f64>> {
    or_last_marks(
        engine.pnl_mark_values(),
        engine,
        last_pnl_marks,
        last_metrics,
    )
}

pub(crate) fn final_pnl_marks_from_snapshots(
    engine: &StrategyEngine,
    fair_values: &BTreeMap<SignalId, SignalSnapshot>,
    last_pnl_marks: Option<&BTreeMap<InstrumentId, f64>>,
    last_metrics: Option<StrategyMetrics>,
) -> Result<BTreeMap<InstrumentId, f64>> {
    or_last_marks(
        engine.pnl_mark_values_from(fair_values),
        engine,
        last_pnl_marks,
        last_metrics,
    )
}

/// `marks`, or the last ones the run had if any instrument's is invalid now.
/// Those can predate a maturity, so what matured is still marked at what it
/// redeems for.
fn or_last_marks(
    marks: Option<BTreeMap<InstrumentId, f64>>,
    engine: &StrategyEngine,
    last_pnl_marks: Option<&BTreeMap<InstrumentId, f64>>,
    last_metrics: Option<StrategyMetrics>,
) -> Result<BTreeMap<InstrumentId, f64>> {
    let mut marks = marks
        .or_else(|| last_pnl_marks.cloned())
        .or_else(|| last_metrics.map(|metrics| fallback_valuations(engine, metrics.fair_value)))
        .ok_or_else(|| anyhow!("strategy produced no valid PnL mark during simulation"))?;
    marks.extend(engine.redemption_prices.clone());
    Ok(marks)
}

/// What the summary would report at the latest valid marks. `None` before
/// the first marks.
pub(super) fn pnl_at_last_marks(
    engine: &StrategyEngine,
    last_pnl_marks: Option<&BTreeMap<InstrumentId, f64>>,
    last_metrics: Option<StrategyMetrics>,
) -> Option<f64> {
    // Borrow the marks on each cycle unless a redemption needs to override them.
    if engine.redemption_prices.is_empty()
        && let Some(marks) = last_pnl_marks
    {
        return pnl_from_valuations(&engine.strategy, marks).ok();
    }
    let marks = or_last_marks(None, engine, last_pnl_marks, last_metrics).ok()?;
    pnl_from_valuations(&engine.strategy, &marks).ok()
}

pub(crate) fn ending_positions(engine: &StrategyEngine) -> BTreeMap<InstrumentId, f64> {
    let mut positions = BTreeMap::new();
    for slot in engine.strategy.actors() {
        positions.entry(slot.instrument.clone()).or_insert(0.0);
    }
    for (instrument, position) in engine.strategy.positions_by_instrument() {
        positions.insert(instrument.clone(), *position);
    }
    positions
}

fn pnl_from_valuations(
    strategy: &StrategyRuntime,
    valuations: &BTreeMap<InstrumentId, f64>,
) -> Result<f64> {
    let position_value = strategy
        .position_value(valuations)
        .ok_or_else(|| anyhow!("strategy has no PnL mark for an open position"))?;
    Ok(strategy.state.pnl_from_position_value(position_value))
}

fn initial_instrument_stats(
    engine: &StrategyEngine,
    ending_positions: &BTreeMap<InstrumentId, f64>,
) -> BTreeMap<InstrumentId, InstrumentStatsBuilder> {
    let mut stats = BTreeMap::new();
    for slot in engine.strategy.actors() {
        let starting_position = engine
            .strategy
            .starting_positions_by_instrument()
            .get(&slot.instrument)
            .copied()
            .unwrap_or(0.0);
        stats.insert(
            slot.instrument.clone(),
            InstrumentStatsBuilder::new(starting_position),
        );
    }
    for (instrument, starting_position) in engine.strategy.starting_positions_by_instrument() {
        stats
            .entry(instrument.clone())
            .or_insert_with(|| InstrumentStatsBuilder::new(*starting_position));
    }
    for instrument in ending_positions.keys() {
        stats
            .entry(instrument.clone())
            .or_insert_with(|| InstrumentStatsBuilder::new(0.0));
    }
    stats
}

fn fallback_valuations(engine: &StrategyEngine, fair_value: f64) -> BTreeMap<InstrumentId, f64> {
    engine
        .pnl_mark_signals
        .keys()
        .map(|instrument| (instrument.clone(), fair_value))
        .collect()
}
