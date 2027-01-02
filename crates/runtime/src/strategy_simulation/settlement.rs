//! Cash and marks a position settles without trading: funding on perpetuals,
//! interest on Pendle yield tokens, and redemption at a Pendle maturity.
use anyhow::{Result, anyhow, ensure};
use monte_core::{InstrumentId, SignalId, Timestamp};
use monte_market_data::funding;
use monte_market_data::pendle::yields::{token_and_maturity, yt_interest};
use monte_post_trade::ActionTriggerType;
use monte_signals::SignalSnapshot;
use monte_venues::pendle::definition::PendleTokenKind;
use std::{collections::BTreeMap, path::Path};

/// The share of `YT` interest Pendle keeps: `interestFeeRate()` of the current
/// yield contract factories.
pub(super) const DEFAULT_YIELD_FEE_RATE: f64 = 0.05;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Settlement {
    Funding(funding::Settlement),
    /// Interest per unit held, in quote, before and after Pendle's fee.
    Yield {
        gross: f64,
        net: f64,
    },
    /// The instrument matured and each unit redeems for this much quote.
    Redemption {
        price: f64,
    },
}

impl Settlement {
    fn interest(gross: f64, fee_rate: f64) -> Self {
        Self::Yield {
            gross,
            net: gross * (1.0 - fee_rate),
        }
    }
}

pub(crate) type Schedule = BTreeMap<Timestamp, Vec<(InstrumentId, Settlement)>>;

pub(super) fn add_funding(schedule: &mut Schedule, funding: funding::Schedule) {
    for (timestamp, rows) in funding {
        schedule.entry(timestamp).or_default().extend(
            rows.into_iter()
                .map(|(id, row)| (id, Settlement::Funding(row))),
        );
    }
}

/// Schedule `YT` interest and `PT`/`YT` redemption in `[start, end)` for the
/// Pendle instruments among `instruments`.
pub(super) fn add_yield<'a>(
    schedule: &mut Schedule,
    root: &Path,
    instruments: impl Iterator<Item = &'a InstrumentId>,
    start: Timestamp,
    end: Timestamp,
    fee_rate: f64,
) -> Result<()> {
    ensure!(
        (0.0..1.0).contains(&fee_rate),
        "yield_fee_rate must be at least 0 and below 1, got {fee_rate}"
    );
    for id in instruments {
        let Some((kind, maturity)) = token_and_maturity(id) else {
            continue;
        };
        ensure!(
            maturity > start,
            "{id} matures before the simulation starts"
        );
        let price = match kind {
            PendleTokenKind::Pt => 1.0,
            PendleTokenKind::Yt => {
                for (timestamp, gross) in yt_interest(root, id, start, end)? {
                    schedule
                        .entry(timestamp)
                        .or_default()
                        .push((id.clone(), Settlement::interest(gross, fee_rate)));
                }
                0.0
            }
        };
        if maturity < end {
            schedule
                .entry(maturity)
                .or_default()
                .push((id.clone(), Settlement::Redemption { price }));
        }
    }
    Ok(())
}

pub(super) fn next_deadline(schedule: &Schedule, other: Option<Timestamp>) -> Option<Timestamp> {
    schedule
        .keys()
        .next()
        .copied()
        .into_iter()
        .chain(other)
        .min()
}

/// What a cycle run for `rows` reports as its trigger.
pub(super) fn trigger(rows: &[(InstrumentId, Settlement)]) -> ActionTriggerType {
    if rows
        .iter()
        .any(|(_, row)| matches!(row, Settlement::Funding(_)))
    {
        ActionTriggerType::Funding
    } else {
        ActionTriggerType::Yield
    }
}

// All instruments settling together contribute to one drawdown check.
pub(super) fn settle(
    engine: &mut monte_strategy::StrategyEngine,
    venue: &monte_simulator::MultiInstrumentOrderBookExchangeSimulator,
    rows: &[(InstrumentId, Settlement)],
    marks: &BTreeMap<SignalId, SignalSnapshot>,
) -> Result<()> {
    let mut funding_quote = 0.0;
    let mut yield_quote = 0.0;
    for (id, row) in rows {
        let position = venue.venue_position(id, engine.strategy.position_for_instrument(id));
        match row {
            Settlement::Funding(row) => {
                if position == 0.0 || row.funding_rate == 0.0 {
                    continue;
                }
                let price = row
                    .reference_price
                    .or_else(|| {
                        let mark = marks.get(engine.pnl_mark_signals.get(id)?)?;
                        mark.is_valid.then(|| mark.value.as_f64()).flatten()
                    })
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .ok_or_else(|| {
                        anyhow!(
                            "missing valid funding reference price or PnL mark for {id} at {}",
                            row.timestamp_ns
                        )
                    })?;
                funding_quote -= position * price * row.funding_rate;
            }
            // Shorting YT is holding PT funded by borrowed SY, which costs the
            // whole interest: Pendle's fee comes out of the holder's share.
            Settlement::Yield { gross, net } => {
                yield_quote += position * if position > 0.0 { net } else { gross };
            }
            Settlement::Redemption { price } => {
                engine.redemption_prices.insert(id.clone(), *price);
            }
        }
    }
    let state = &mut engine.strategy.state;
    ensure!(
        (state.funding_quote + funding_quote).is_finite(),
        "nonfinite funding payment"
    );
    ensure!(
        (state.yield_quote + yield_quote).is_finite(),
        "nonfinite yield payment"
    );
    state.apply_funding(funding_quote);
    state.apply_yield(yield_quote);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::run::run_simulation;
    use super::super::spec::SimulationSpec;
    use super::super::summary::{SimulationRunSummary, SimulationSummary};
    use super::*;
    use monte_signals::SignalRegistry;
    use serde_json::json;

    const PT: &str = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C";
    const YT: &str = "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C";
    const START: Timestamp = 1_793_307_600_000_000_000;
    const SECOND: Timestamp = 1_000_000_000;
    const MATURITY: Timestamp = 1_801_094_400_000_000_000;

    /// Three minutes of the recorded sUSDe market held by one case per entry
    /// of `cases`, settling `rows` on top of what the spec loads. No Actor
    /// trades: it asks for a 90% edge.
    fn hold(
        name: &str,
        cases: &[(f64, f64)],
        rows: &[(Timestamp, &str, Settlement)],
    ) -> Vec<SimulationSummary> {
        hold_marking(
            name,
            cases,
            rows,
            &[(PT, "Midpoint:pt"), (YT, "Midpoint:yt")],
        )
    }

    /// [`hold`], with positions only on the instruments of `marked`, each
    /// marked to the signal beside it.
    fn hold_marking(
        name: &str,
        cases: &[(f64, f64)],
        rows: &[(Timestamp, &str, Settlement)],
        marked: &[(&str, &str)],
    ) -> Vec<SimulationSummary> {
        let dir =
            std::env::temp_dir().join(format!("monte-settlement-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let strategy = json!({
            "actors": [{
                "id": "Aggressor:hold", "type": "Aggressor", "instrument": PT,
                "valuation": "Constant:never", "baseline_edge_bps": 9000.0, "quantity": 1.0,
                "iterations_max": 1, "prop_skew_entry": 0.0, "prop_skew_exit": 0.0
            }],
            "signals": [
                {"id": "Constant:never", "type": "Constant", "value": 0.98},
                {"id": "Midpoint:pt", "type": "Midpoint", "instrument": PT},
                {"id": "Midpoint:yt", "type": "Midpoint", "instrument": YT},
                {"id": "TimeToExpiry:30s", "type": "TimeToExpiry", "expiry_s": START / SECOND + 30}
            ],
            "feeds": [{"instrument": PT}, {"instrument": YT}],
            "pnl_mark_signal": marked.iter().copied().collect::<BTreeMap<_, _>>(),
            "pnl_monitor_params": {"drawdown_reduce": 0.0, "drawdown_shutdown": 0.0}
        });
        std::fs::write(dir.join("strategy.json"), strategy.to_string()).unwrap();
        let fixtures =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        let simulator = |id| json!({"instrument": id, "latency_model": {"type": "constant_receive", "alo_submit_ms": 0, "non_alo_submit_ms": 0, "cancel_ms": 0}});
        let spec = json!({
            "include_yield": true,
            "pnl_period_s": 60,
            "market_data_root": fixtures,
            "instruments": [PT, YT],
            "start_ns": START,
            "end_ns": START + 180 * SECOND,
            "default_tick_size": 0.000001,
            "simulators": [simulator(PT)],
            "strategy_cases": cases.iter().enumerate().map(|(i, (pt, yt))| json!({
                "name": format!("case{i}"),
                "strategy_path": "strategy.json",
                "starting_positions": marked
                    .iter()
                    .map(|&(id, _)| (id, if id == PT { pt } else { yt }))
                    .collect::<BTreeMap<_, _>>()
            })).collect::<Vec<_>>()
        });
        let path = dir.join("simulation.json");
        std::fs::write(&path, spec.to_string()).unwrap();
        let mut spec = SimulationSpec::from_path(&path).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        // The index did not move in this recording.
        assert!(spec.settlements.is_empty());
        for (at, id, row) in rows {
            let at = spec.settlements.entry(*at).or_default();
            at.push(((*id).into(), row.clone()));
        }
        match run_simulation(spec, false, &SignalRegistry::with_builtins()).unwrap() {
            SimulationRunSummary::Single(summary) => vec![summary],
            SimulationRunSummary::Multi { strategies } => strategies.into_values().collect(),
        }
    }

    fn assert_close(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-9, "{actual} != {expected}");
    }

    #[test]
    fn interest_adds_to_pnl_and_only_holders_pay_pendles_fee() {
        const NAME: &str = "interest";
        let cases = [(0.0, 1000.0), (0.0, -1000.0), (1000.0, 0.0)];
        let interest = |at, gross: f64| {
            let row = Settlement::interest(gross, DEFAULT_YIELD_FEE_RATE);
            (START + at * SECOND, YT, row)
        };
        let without = hold(NAME, &cases, &[]);
        let with = hold(NAME, &cases, &[interest(90, 0.004), interest(150, 0.001)]);
        for ((with, without), expected) in with.iter().zip(&without).zip([4.75, -5.0, 0.0]) {
            assert_close(with.yield_quote.unwrap(), expected);
            assert_close(with.pnl - without.pnl, expected);
            assert_close(with.closed_usd - without.closed_usd, expected);
            assert_eq!(without.yield_quote, Some(0.0));
            assert_eq!(with.funding_quote, None);
        }
        // Alone, a case takes the single-strategy replay path.
        let alone = hold(
            NAME,
            &cases[..1],
            &[interest(90, 0.004), interest(150, 0.001)],
        );
        assert_eq!(alone[0], with[0]);
    }

    #[test]
    fn matured_tokens_are_marked_at_what_they_redeem_for() {
        const NAME: &str = "maturity";
        let at = START + 120 * SECOND;
        let rows = [
            (at, PT, Settlement::Redemption { price: 1.0 }),
            (at, YT, Settlement::Redemption { price: 0.0 }),
        ];
        let cases = [(1000.0, 0.0), (0.0, 1000.0), (1000.0, 1000.0)];
        let batch = hold(NAME, &cases, &rows);
        for summary in &batch {
            assert_eq!(summary.instr_stats[&PT.into()].ending_mark_price, 1.0);
            assert_eq!(summary.instr_stats[&YT.into()].ending_mark_price, 0.0);
        }
        // PT gains its discount and YT loses its price: together, nothing.
        assert!(batch[0].pnl > 1.0, "{}", batch[0].pnl);
        assert_close(batch[0].pnl + batch[1].pnl, batch[2].pnl);
        assert!(batch[2].pnl.abs() < 1e-3, "{}", batch[2].pnl);
        for (case, summary) in cases.iter().zip(&batch) {
            assert_eq!(&hold(NAME, &[*case], &rows)[0], summary);
        }
    }

    /// A batch whose only mark is the matured token's skips quiet packets on
    /// that mark. It must still end as each case does alone.
    #[test]
    fn a_batch_marked_only_by_the_matured_token_ends_as_each_case_alone() {
        const NAME: &str = "single-mark";
        for (price, sign) in [(1.0, 1.0), (0.0, -1.0)] {
            let rows = [(START + 60 * SECOND, PT, Settlement::Redemption { price })];
            let cases = [(1000.0, 0.0), (-500.0, 0.0), (0.0, 0.0)];
            let batch = hold_marking(NAME, &cases, &rows, &[(PT, "Midpoint:pt")]);
            for (case, summary) in cases.iter().zip(&batch) {
                assert_eq!(summary.instr_stats[&PT.into()].ending_mark_price, price);
                assert_eq!(
                    &hold_marking(NAME, &[*case], &rows, &[(PT, "Midpoint:pt")])[0],
                    summary
                );
            }
            assert!(batch[0].pnl * sign > 1.0, "{}", batch[0].pnl);
            assert_close(batch[0].pnl, -2.0 * batch[1].pnl);
            // The loss at maturity is a drawdown like any other.
            let loser = if sign > 0.0 { &batch[1] } else { &batch[0] };
            assert!(loser.max_drawdown.unwrap() >= -loser.pnl, "{loser:?}");
        }
    }

    /// Another instrument's mark goes invalid before maturity and stays so. The
    /// run ends on the marks it last had, but not for the matured token.
    #[test]
    fn a_matured_token_redeems_even_when_another_mark_is_lost() {
        const NAME: &str = "lost-mark";
        let lost = [(PT, "Midpoint:pt"), (YT, "TimeToExpiry:30s")];
        for price in [1.0, 0.0] {
            let rows = [(START + 60 * SECOND, PT, Settlement::Redemption { price })];
            let cases = [(1000.0, 0.0), (-500.0, 0.0)];
            let batch = hold_marking(NAME, &cases, &rows, &lost);
            for ((case, summary), kept) in cases.iter().zip(&batch).zip(hold(NAME, &cases, &rows)) {
                // Alone, a case takes the single-strategy replay path.
                let alone = &hold_marking(NAME, &[*case], &rows, &lost)[0];
                for summary in [summary, alone] {
                    let stats = &summary.instr_stats;
                    assert_eq!(stats[&PT.into()].ending_mark_price, price);
                    assert!(stats[&YT.into()].ending_mark_price > 0.0);
                    assert_close(summary.pnl, kept.pnl);
                    // The token redeems as the second of three minutes starts,
                    // so that is the minute it counts in.
                    let changes = &summary.pnl_periods.as_ref().unwrap().changes;
                    assert!(changes[1].abs() > 0.1, "{changes:?}");
                    assert_close(changes[0] + changes[1], kept.pnl);
                }
            }
        }
    }

    /// One instrument's mark goes invalid after 30 seconds. The other keeps
    /// its own, and the summary names the position valued at an old mark.
    #[test]
    fn losing_one_mark_does_not_freeze_the_others() {
        const NAME: &str = "one-stale-mark";
        let lost = [(PT, "Midpoint:pt"), (YT, "TimeToExpiry:30s")];
        let cases = [(100_000.0, 0.0), (100_000.0, 1.0)];
        let kept = &hold(NAME, &cases[..1], &[])[0];
        assert!(kept.stale_marks.is_empty());
        let batch = hold_marking(NAME, &cases, &[], &lost);
        for (case, summary) in cases.iter().zip(&batch) {
            // Alone, a case takes the single-strategy replay path.
            assert_eq!(&hold_marking(NAME, &[*case], &[], &lost)[0], summary);
            let mark = |summary: &SimulationSummary| {
                let stats = &summary.instr_stats[&PT.into()];
                stats.ending_mark_price
            };
            assert_eq!(mark(summary), mark(kept));
        }
        assert!(kept.pnl.abs() > 1e-3, "the PT mark must move: {}", kept.pnl);
        assert_close(batch[0].pnl, kept.pnl);
        let changes = |summary: &SimulationSummary| {
            let periods = summary.pnl_periods.as_ref().unwrap();
            periods.changes.clone()
        };
        assert_eq!(changes(&batch[0]), changes(kept));
        // Flat in YT, its old mark does not matter.
        assert!(batch[0].stale_marks.is_empty());
        let stale = &batch[1].stale_marks;
        assert_eq!(stale.keys().collect::<Vec<_>>(), [&YT.into()]);
        let since = stale[&YT.into()].open_since_ns;
        // The first packet after the signal expires shows it.
        let seconds = (since - START) / SECOND;
        assert!((30..60).contains(&seconds), "{seconds}");
    }

    /// The other mark moves PnL while one is invalid, and the drawdown follows.
    #[test]
    fn a_loss_while_a_mark_is_invalid_is_a_drawdown() {
        const NAME: &str = "lost-mark-drawdown";
        let lost = [(PT, "Midpoint:pt"), (YT, "TimeToExpiry:30s")];
        let cases = [(100_000.0, 1.0), (-100_000.0, 1.0)];
        let kept = hold(NAME, &cases[..1], &[])[0].max_drawdown.unwrap();
        let batch = hold_marking(NAME, &cases, &[], &lost);
        for (case, summary) in cases.iter().zip(&batch) {
            // Alone, a case takes the single-strategy replay path.
            assert_eq!(&hold_marking(NAME, &[*case], &[], &lost)[0], summary);
        }
        let (pnl, drawdown) = (batch[0].pnl, batch[0].max_drawdown.unwrap());
        assert!(pnl < -1.0, "the position must lose money: {pnl}");
        assert!(drawdown >= -pnl, "{drawdown} < {}", -pnl);
        // YT barely moves one unit's value, so losing its mark changes little.
        assert!((drawdown - kept).abs() < 0.1, "{drawdown} != {kept}");
    }

    /// Interest lifts PnL to a peak after the mark is lost, then is paid back.
    #[test]
    fn a_peak_while_a_mark_is_invalid_starts_a_drawdown() {
        const NAME: &str = "lost-mark-peak";
        let lost = [(PT, "Midpoint:pt"), (YT, "TimeToExpiry:30s")];
        let interest = |at, gross| {
            let row = Settlement::interest(gross, 0.0);
            (START + at * SECOND, YT, row)
        };
        let rows = [interest(60, 0.005), interest(120, -0.004)];
        let cases = [(0.0, 1000.0), (0.0, -1000.0)];
        let batch = hold_marking(NAME, &cases, &rows, &lost);
        for (case, summary) in cases.iter().zip(&batch) {
            assert_eq!(&hold_marking(NAME, &[*case], &rows, &lost)[0], summary);
        }
        // Gains 5 then loses 4, so it ends in profit with a drawdown of 4.
        let drawdown_from_peak = batch[0].max_drawdown.unwrap();
        let without_interest = &hold_marking(NAME, &cases, &[], &lost)[0];
        assert_close(batch[0].pnl - without_interest.pnl, 1.0);
        assert!(drawdown_from_peak >= 4.0 - 1e-9, "{drawdown_from_peak}");
    }

    #[test]
    fn maturity_is_scheduled_only_inside_the_window() {
        let schedule = |start, end| {
            let mut schedule = Schedule::new();
            let ids = [PT.into(), "KURU2.MONUSDC".into()];
            add_yield(
                &mut schedule,
                Path::new("none"),
                ids.iter(),
                start,
                end,
                0.05,
            )
            .map(|()| schedule)
        };
        let redeemed = vec![(PT.into(), Settlement::Redemption { price: 1.0 })];
        assert_eq!(
            schedule(START, MATURITY + 1).unwrap(),
            Schedule::from([(MATURITY, redeemed)])
        );
        assert!(schedule(START, MATURITY).unwrap().is_empty());
        assert!(schedule(MATURITY, MATURITY + 1).is_err());
    }

    #[test]
    fn a_yt_without_index_history_or_a_bad_fee_is_refused() {
        let add = |id: &str, fee| {
            let ids = [id.into()];
            let root = Path::new("none");
            add_yield(
                &mut Schedule::new(),
                root,
                ids.iter(),
                START,
                START + SECOND,
                fee,
            )
        };
        assert!(add(YT, 0.05).is_err());
        assert!(add(&YT.replace("PENDLE", "PENDLELOB"), 0.05).is_err());
        for fee in [-0.01, 1.0, f64::NAN] {
            assert!(add(PT, fee).is_err(), "{fee}");
        }
    }
}
