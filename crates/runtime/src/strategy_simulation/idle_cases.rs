//! Finds the cases of a batch that would do nothing on a packet or clock tick,
//! so that replay can leave them out of it.
//!
//! A case is settled once a full cycle leaves it with no request to send, no
//! deadline and its metrics marked at the shared PnL mark. Until something
//! happens to it, a settled case acts on an event only if one of its
//! valuations moves outside its hold range, the values at which its Actor
//! keeps its quotes. Cases whose Actors read the same valuations form a
//! [`ValuationGroup`], so that a sweep checks each valuation once, not once
//! per case.

use super::handler::SimulationStrategyCase;
use monte_core::{SignalId, Timestamp};
use monte_engine::MarketDataEngine;
use monte_signals::SignalNotification;
use monte_strategy::{ActorSlot, HoldRange, SideFairValues};
use std::collections::BTreeMap;

/// Where a case keeps its quotes, until its order history needs pruning.
struct Hold {
    range: HoldRange,
    prune_at: Option<Timestamp>,
}

impl Hold {
    fn contains(&self, timestamp: Timestamp, fair: SideFairValues) -> bool {
        self.prune_at.is_none_or(|at| timestamp < at) && self.range.contains(fair)
    }
}

/// The signal graph indices of the valuations a single Actor quotes from.
struct FairIndices {
    valuation: usize,
    bid: Option<usize>,
    ask: Option<usize>,
}

impl FairIndices {
    /// `None` if the graph lacks one of the Actor's valuations.
    fn new(data: &MarketDataEngine, actor: &ActorSlot) -> Option<Self> {
        let side = |id: &Option<SignalId>| match id {
            Some(id) => data.signal_index(id).map(Some),
            None => Some(None),
        };
        Some(Self {
            valuation: data.signal_index(&actor.valuation)?,
            bid: side(&actor.bid_valuation)?,
            ask: side(&actor.ask_valuation)?,
        })
    }

    fn values(&self, data: &MarketDataEngine) -> Option<SideFairValues> {
        let snapshot = |index| data.signal_snapshot_by_index(index);
        SideFairValues::new(
            snapshot(self.valuation)?,
            self.bid.and_then(snapshot),
            self.ask.and_then(snapshot),
        )
    }
}

/// Cases whose Actors read the same signals for the same purposes.
struct ValuationGroup {
    /// One of its cases, which stands for all when checking notifications.
    first: usize,
    /// `None` if its cases have several Actors, which never hold.
    fair: Option<FairIndices>,
    /// Whether the current event changed one of its signals.
    changed: bool,
    /// Its current values, while a hold range can be checked against them.
    values: Option<SideFairValues>,
}

struct CaseState {
    group: usize,
    settled: bool,
    /// Kept only while settled.
    hold: Option<Hold>,
    /// Whether the case sits out the current event.
    idle: bool,
}

pub(super) struct IdleCases {
    groups: Vec<ValuationGroup>,
    /// In case order.
    cases: Vec<CaseState>,
    /// The shared PnL mark, as bits, that every settled case last marked to.
    /// `None` settles no case.
    mark: Option<u64>,
}

impl IdleCases {
    pub(super) fn new(data: &MarketDataEngine, cases: &[SimulationStrategyCase]) -> Self {
        let mut groups = Vec::new();
        let mut by_signals = BTreeMap::new();
        let states = cases
            .iter()
            .enumerate()
            .map(|(first, case)| {
                let actors = case.runner.engine.strategy.actors();
                // Two cases can list the same signals but use them
                // differently, such as one for the bid and one for the ask.
                let signals: Vec<_> = actors
                    .iter()
                    .map(|actor| {
                        (
                            &actor.valuation,
                            &actor.bid_valuation,
                            &actor.ask_valuation,
                            &actor.edge_signal,
                            &actor.order_reference_price,
                        )
                    })
                    .collect();
                let group = *by_signals.entry(signals).or_insert_with(|| {
                    groups.push(ValuationGroup {
                        first,
                        fair: match actors {
                            [actor] => FairIndices::new(data, actor),
                            _ => None,
                        },
                        changed: true,
                        values: None,
                    });
                    groups.len() - 1
                });
                CaseState {
                    group,
                    settled: false,
                    hold: None,
                    idle: false,
                }
            })
            .collect();
        Self {
            groups,
            cases: states,
            mark: None,
        }
    }

    /// Something other than a packet or clock tick changed what `case` reads
    /// or holds, so its next cycle must run.
    pub(super) fn disturb(&mut self, case: usize) {
        self.cases[case].settled = false;
    }

    /// [`Self::disturb`] for every case.
    pub(super) fn disturb_all(&mut self) {
        self.mark = None;
    }

    /// The mark every settled case has, as bits.
    pub(super) fn mark(&self) -> Option<u64> {
        self.mark
    }

    /// Note which groups' signals `notifications` changed.
    pub(super) fn note_changes(
        &mut self,
        cases: &[SimulationStrategyCase],
        notifications: &[SignalNotification],
    ) {
        for group in &mut self.groups {
            group.changed = cases[group.first]
                .runner
                .engine
                .strategy
                .actor_valuation_notifications_changed(notifications);
        }
    }

    /// Whether the current event changed a signal the Actors of `case` read.
    pub(super) fn signals_changed(&self, case: usize) -> bool {
        self.groups[self.cases[case].group].changed
    }

    /// Decide which cases sit out the current event, and return whether all
    /// do. None can unless the feeds are valid, the traded books' best prices
    /// have not moved and the shared PnL mark is still [`Self::mark`], which
    /// the caller passes as `unchanged`.
    pub(super) fn find_idle(
        &mut self,
        data: &MarketDataEngine,
        timestamp: Timestamp,
        unchanged: bool,
    ) -> bool {
        if !unchanged || self.mark.is_none() {
            for case in &mut self.cases {
                case.idle = false;
            }
            return false;
        }
        for group in &mut self.groups {
            group.values = match &group.fair {
                Some(fair) if group.changed => fair.values(data),
                _ => None,
            };
        }
        let mut all = true;
        for case in &mut self.cases {
            let group = &self.groups[case.group];
            case.idle = case.settled
                && (!group.changed
                    || group.values.is_some_and(|fair| {
                        case.hold
                            .as_ref()
                            .is_some_and(|hold| hold.contains(timestamp, fair))
                    }));
            all &= case.idle;
        }
        all
    }

    pub(super) fn is_idle(&self, case: usize) -> bool {
        self.cases[case].idle
    }

    /// Whether `case` still has the metrics of [`Self::mark`].
    pub(super) fn is_settled(&self, case: usize) -> bool {
        self.cases[case].settled
    }

    /// Record the state a full cycle left `case` in. Call [`Self::set_mark`]
    /// once every case that ran has been recorded.
    pub(super) fn record(&mut self, index: usize, case: &SimulationStrategyCase, settled: bool) {
        let state = &mut self.cases[index];
        state.settled = settled;
        state.hold = if settled {
            case.runner
                .engine
                .batch_hold_range()
                .map(|(range, prune_at)| Hold {
                    range: range.clone(),
                    prune_at,
                })
        } else {
            None
        };
    }

    /// The shared mark the cycles just recorded used, or `None` if they
    /// shared none. An event that changes it must have run every case.
    pub(super) fn set_mark(&mut self, mark: Option<u64>) {
        debug_assert!(
            mark.is_none() || self.mark == mark || self.cases.iter().all(|case| !case.idle)
        );
        self.mark = mark;
    }
}

#[cfg(test)]
mod tests {
    use super::super::run::run_simulation;
    use super::super::spec::SimulationSpec;
    use super::*;
    use monte_config::SignalConfig;
    use monte_signals::SignalRegistry;
    use serde_json::{Value, json};
    use std::path::Path;

    const ANY: std::ops::RangeInclusive<f64> = 0.0..=1e9;

    /// Three signals, 99, 100 and 101, and one that is never valid.
    fn constants() -> MarketDataEngine {
        let signal = |id: &str, kind: &str, params: Value| SignalConfig {
            id: Some(id.into()),
            signal_type: Some(kind.into()),
            params: serde_json::from_value(params).unwrap(),
        };
        let mut signals = [99, 100, 101]
            .map(|value| {
                signal(
                    &format!("Constant:{value}"),
                    "Constant",
                    json!({"value": value}),
                )
            })
            .to_vec();
        signals.push(signal("Invalid:x", "Invalid", json!({})));
        MarketDataEngine::from_signal_configs(&signals, [], &SignalRegistry::with_builtins())
            .unwrap()
    }

    fn group(data: &MarketDataEngine, ids: [Option<&str>; 3], changed: bool) -> ValuationGroup {
        let index = |id: &str| data.signal_index(&id.into()).unwrap();
        ValuationGroup {
            first: 0,
            fair: Some(FairIndices {
                valuation: index(ids[0].unwrap()),
                bid: ids[1].map(index),
                ask: ids[2].map(index),
            }),
            changed,
            values: None,
        }
    }

    #[test]
    fn a_settled_case_is_idle_until_its_own_valuations_leave_its_range() {
        let data = constants();
        let (low, mid, high) = (
            Some("Constant:99"),
            Some("Constant:100"),
            Some("Constant:101"),
        );
        let groups = vec![
            group(&data, [mid, None, None], true),
            group(&data, [mid, low, high], true),
            // The same signals as each other, but for opposite sides.
            group(&data, [mid, low, None], true),
            group(&data, [mid, None, low], true),
            group(&data, [mid, Some("Invalid:x"), None], true),
            group(&data, [Some("Invalid:x"), low, high], true),
            // Nothing it reads changed, so its hold does not matter.
            group(&data, [mid, None, None], false),
        ];
        let range = HoldRange {
            bid: 98.5..=99.5,
            ask: 99.5..=101.5,
        };
        let any = HoldRange { bid: ANY, ask: ANY };
        let case = |group, settled, range: Option<&HoldRange>, prune_at| CaseState {
            group,
            settled,
            hold: range.cloned().map(|range| Hold { range, prune_at }),
            idle: false,
        };
        let expected = [
            (case(0, true, Some(&any), None), true),
            (case(0, true, Some(&range), None), false),
            (case(0, true, None, None), false),
            (case(0, false, Some(&any), None), false),
            (case(0, true, Some(&any), Some(11)), true),
            (case(0, true, Some(&any), Some(10)), false),
            (case(1, true, Some(&range), None), true),
            (case(2, true, Some(&range), None), true),
            (case(3, true, Some(&range), None), false),
            (case(4, true, Some(&any), None), false),
            (case(5, true, Some(&any), None), false),
            (case(6, true, None, None), true),
            (case(6, false, None, None), false),
        ];
        let (cases, expected): (Vec<_>, Vec<_>) = expected.into_iter().unzip();
        let mut idle = IdleCases {
            groups,
            cases,
            mark: Some(1),
        };
        let found = |idle: &IdleCases| -> Vec<bool> {
            (0..idle.cases.len())
                .map(|case| idle.is_idle(case))
                .collect()
        };
        assert!(!idle.find_idle(&data, 10, true));
        assert_eq!(found(&idle), expected);
        // Disturbing one case leaves the others idle.
        idle.disturb(0);
        assert!(!idle.find_idle(&data, 10, true));
        assert!(!idle.is_idle(0) && idle.is_idle(6));
        // Without unchanged feeds and marks, every case runs.
        assert!(!idle.find_idle(&data, 10, false));
        assert!(!found(&idle).contains(&true));
        idle.disturb_all();
        assert!(!idle.find_idle(&data, 10, true));
        assert!(!found(&idle).contains(&true));
        // Only once every case is idle does the whole batch skip the event.
        idle.mark = Some(1);
        idle.cases.retain(|case| case.group == 1);
        assert!(idle.find_idle(&data, 10, true));
    }

    /// Runs `cases` as one batch and returns each one's output files.
    fn simulate(
        dir: &Path,
        traded: &str,
        cases: &[(String, Value)],
    ) -> BTreeMap<String, Vec<String>> {
        const FILES: [&str; 4] = ["actions_csv", "responses_csv", "states_csv", "fills_csv"];
        let fixtures =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        std::fs::create_dir_all(dir).unwrap();
        let path = |name: &str, file: &str| dir.join(format!("{name}.{file}"));
        let strategies: Vec<_> = cases
            .iter()
            .map(|(name, strategy)| {
                std::fs::write(path(name, "json"), strategy.to_string()).unwrap();
                let mut output = json!({"summary_json": path(name, "summary")});
                for file in FILES {
                    output[file] = json!(path(name, file));
                }
                json!({"name": name, "strategy_path": path(name, "json"), "output": output})
            })
            .collect();
        let spec = json!({
            "include_markouts": true,
            "market_data_root": fixtures,
            "instruments": ["BYBIT.BTCUSDT", "COINBASE.BTCUSD", traded],
            "start_ns": 1_792_981_820_000_000_000_u64,
            "end_ns": 1_792_981_850_000_000_000_u64,
            "default_tick_size": 0.1,
            "tick_sizes": {"HYPERLIQUID.BTCUSDCP": 1.0},
            "simulators": [{"instrument": traded, "latency_model": {
                "type": "constant_receive",
                "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50
            }}],
            "strategy_cases": strategies,
        });
        std::fs::write(dir.join("simulation.json"), spec.to_string()).unwrap();
        let spec = SimulationSpec::from_path(&dir.join("simulation.json")).unwrap();
        run_simulation(spec, false, &SignalRegistry::with_builtins()).unwrap();
        let outputs = cases
            .iter()
            .map(|(name, _)| {
                let files = FILES.into_iter().chain(["summary"]);
                let read = files.map(|file| std::fs::read_to_string(path(name, file)).unwrap());
                (name.clone(), read.collect())
            })
            .collect();
        std::fs::remove_dir_all(dir).unwrap();
        outputs
    }

    /// Mixes Quoters with one valuation, a valuation per side, and valuations
    /// that keep turning invalid and recovering.
    #[test]
    fn mixed_valuations_in_one_batch_match_separate_runs() {
        for (traded, mode) in [
            ("BYBIT.BTCUSDTP", "cancel_and_submit"),
            ("HYPERLIQUID.BTCUSDCP", "modify"),
        ] {
            let expression = |id: &str, expression: &str| {
                json!({"id": format!("Expression:{id}"), "type": "Expression",
                    "expression": expression,
                    "signals": ["Midpoint:own", "Microprice:ref", "Midpoint:ref"]})
            };
            let signals = json!([
                {"id": "Midpoint:own", "type": "Midpoint", "instrument": traded},
                {"id": "Midpoint:ref", "type": "Midpoint", "instrument": "COINBASE.BTCUSD"},
                {"id": "Microprice:ref", "type": "Microprice", "instrument": "COINBASE.BTCUSD"},
                {"id": "Midpoint:spot", "type": "Midpoint", "instrument": "BYBIT.BTCUSDT"},
                expression("lead", "s0 + s1 - s2"),
                expression("below", "s0 - 2 * abs(s1 - s2)"),
                expression("above", "s0 + 2 * abs(s1 - s2)"),
                // Dividing by zero makes these invalid.
                expression("rising", "s0 / (s1 >= s2)"),
                expression("falling", "s0 / (s1 <= s2)"),
            ]);
            let (own, lead) = ("Midpoint:own", "Expression:lead");
            let (below, above) = (Some("Expression:below"), Some("Expression:above"));
            let (rising, falling) = (Some("Expression:rising"), Some("Expression:falling"));
            let policies = [
                ("own", own, None, None),
                ("lead", lead, None, None),
                ("wide", lead, below, above),
                // These two list the same signals, for opposite sides.
                ("bid_only", own, below, None),
                ("ask_only", own, None, below),
                ("gated_bid", own, rising, None),
                ("gated_sides", lead, falling, rising),
                ("gated_main", "Expression:rising", below, above),
            ];
            let feeds = ["BYBIT.BTCUSDT", "COINBASE.BTCUSD", traded]
                .map(|feed| json!({"instrument": feed}));
            let mut cases = Vec::new();
            for (name, valuation, bid, ask) in policies {
                for edge in [0.05, 1.0] {
                    let strategy = json!({
                        "actors": [{
                            "id": "Quoter:q1", "type": "Quoter", "instrument": traded,
                            "valuation": valuation, "bid_valuation": bid, "ask_valuation": ask,
                            "baseline_edge_bps": edge, "quantity": 0.001,
                            "iterations_widen": 2, "iterations_max": 3,
                            "prop_skew_entry": 2.0, "prop_skew_exit": 0.9, "prop_maintain": 0.5,
                            "price_change_mode": mode, "post_only": true
                        }],
                        "signals": signals,
                        "feeds": feeds,
                        "pnl_monitor_params": {
                            "drawdown_reduce": 500, "drawdown_shutdown": 1000,
                            "pnl_mark_resume_delay_seconds": 0
                        }
                    });
                    cases.push((format!("{name}_{edge}"), strategy));
                }
            }
            let dir = std::env::temp_dir().join(format!(
                "monte-mixed-valuations-{mode}-{}",
                std::process::id()
            ));
            let batch = simulate(&dir, traded, &cases);
            for case in &cases {
                let name = &case.0;
                let alone = simulate(&dir, traded, std::slice::from_ref(case));
                assert!(alone[name][0].lines().count() > 2, "{name} never traded");
                for (batch, alone) in batch[name].iter().zip(&alone[name]) {
                    assert!(batch == alone, "{mode}: {name} changed in the batch");
                }
            }
        }
    }
}
