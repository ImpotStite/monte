"""Tests for per-case simulator overrides and cross-scenario stress testing."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
import warnings

from monte.signals import Microprice, Midpoint
from monte.strategy import (
    ConstantReceive,
    Quoter,
    RiskAverseQueue,
    SimulationBatchResult,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
    StressReport,
    StressTest,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SIM_FIXTURES = REPO_ROOT / "tests/fixtures/simulations"


def _quoter_strategy(
    instrument: str,
    edge_bps: float,
    *,
    use_microprice_mark: bool = False,
) -> Strategy:
    mid = Midpoint(instrument)
    mark = Microprice(instrument, exclude_own_orders=True) if use_microprice_mark else mid
    return Strategy(
        actors=[
            Quoter(
                valuation=mid,
                instrument=instrument,
                quantity=0.01,
                iterations_widen=1,
                iterations_max=3,
                baseline_edge_bps=edge_bps,
                prop_skew_entry=0,
                prop_skew_exit=0,
                prop_maintain=0,
            )
        ],
        pnl_mark_signal=mark,
        pnl_monitor_params={"drawdown_reduce": 100, "drawdown_shutdown": 200},
    )


class SimulationStressTests(unittest.TestCase):
    def test_report_metrics_ties_sign_changes_and_safest_pick(self) -> None:
        # Three strategies across three scenarios:
        # - "aggressive" wins "base" (+10) but loses badly in "slow" (-4) -> sign changes,
        #   worst gap = 9 (behind steady's +5 in "slow").
        # - "steady" doesn't win "base" (+8 vs +10, gap 2), ties "tied" in "cautious" (+6),
        #   wins "slow" (+5) -> safest pick with worst gap 2.0 (not the base winner!).
        # - "tied" ties "steady" in "cautious" (+6) and finishes last in "base" (+4).
        summaries = {
            "aggressive": {
                "base": {"pnl": 10.0, "instr_stats": {"X": {"num_fills": 12}}},
                "cautious": {"pnl": 2.0, "instr_stats": {"X": {"num_fills": 8}}},
                "slow": {"pnl": -4.0, "instr_stats": {"X": {"num_fills": 5}}},
            },
            "steady": {
                "base": {"pnl": 8.0, "instr_stats": {"X": {"num_fills": 9}}},
                "cautious": {"pnl": 6.0, "instr_stats": {"X": {"num_fills": 7}}},
                "slow": {"pnl": 5.0, "instr_stats": {"X": {"num_fills": 6}}},
            },
            "tied": {
                "base": {"pnl": 4.0, "instr_stats": {"X": {"num_fills": 4}}},
                "cautious": {"pnl": 6.0, "instr_stats": {"X": {"num_fills": 4}}},
                "slow": {"pnl": 1.0, "instr_stats": {"X": {"num_fills": 3}}},
            },
        }
        report = StressReport.from_summaries(summaries, base="base")

        self.assertEqual(report.metric, "pnl")
        self.assertIsNone(report.consistent_winner)
        self.assertEqual(report.winners_by_scenario["base"], ("aggressive",))
        self.assertEqual(report.winners_by_scenario["cautious"], ("steady", "tied"))
        self.assertEqual(report.winners_by_scenario["slow"], ("steady",))

        rows = {row.strategy: row for row in report.rows}
        self.assertTrue(rows["aggressive"].sign_changes)
        self.assertEqual(rows["aggressive"].min_pnl, -4.0)
        self.assertEqual(rows["aggressive"].min_scenario, "slow")
        self.assertEqual(rows["aggressive"].max_pnl, 10.0)
        self.assertEqual(rows["aggressive"].max_scenario, "base")
        self.assertEqual(rows["aggressive"].wins, 1)
        self.assertAlmostEqual(rows["aggressive"].worst_gap_to_best, 9.0)
        self.assertEqual(rows["aggressive"].worst_gap_scenario, "slow")

        self.assertFalse(rows["steady"].sign_changes)
        self.assertEqual(rows["steady"].wins, 2)
        self.assertAlmostEqual(rows["steady"].worst_gap_to_best, 2.0)
        self.assertEqual(rows["steady"].worst_gap_scenario, "base")

        # Ties share the win.
        self.assertEqual(rows["tied"].wins, 1)

        # Full summaries remain accessible.
        self.assertEqual(report.summaries["aggressive"]["base"]["instr_stats"]["X"]["num_fills"], 12)

        table = report.table()
        self.assertIn("Metric: pnl", table)
        self.assertIn("no single strategy wins every scenario", table)
        self.assertIn("smallest worst gap: steady at 2.0000", table)

    def test_report_uses_pnl_after_gas_when_present_and_identifies_consistent_winner(self) -> None:
        # Before gas, "chatty" wins both scenarios; after gas, "quiet" wins every scenario.
        summaries = {
            "chatty": {
                "base": {"pnl": 5.0, "pnl_after_gas": 1.0},
                "slow": {"pnl": 4.0, "pnl_after_gas": 0.5},
            },
            "quiet": {
                "base": {"pnl": 3.5, "pnl_after_gas": 3.0},
                "slow": {"pnl": 3.0, "pnl_after_gas": 2.5},
            },
        }
        report = StressReport.from_summaries(summaries, base="base")

        self.assertEqual(report.metric, "pnl_after_gas")
        self.assertEqual(report.consistent_winner, "quiet")
        rows = {row.strategy: row for row in report.rows}
        self.assertEqual(rows["quiet"].base_pnl, 3.0)
        self.assertEqual(rows["quiet"].wins, 2)
        self.assertEqual(rows["quiet"].worst_gap_to_best, 0.0)

        table = report.table()
        self.assertIn("Metric: pnl_after_gas", table)
        self.assertIn("Winner: quiet wins every scenario (2/2).", table)

    def test_all_in_metric_ranks_with_rewards_and_order_costs(self) -> None:
        """"busy" trades best, but what it pays for orders beats its lead, and
        "patient" earns the most in rewards."""

        def summary(pnl: float, rewards: float, quota: float) -> dict[str, float]:
            return {
                "pnl": pnl,
                "maker_rewards_quote": rewards,
                "order_quota_quote": quota,
                "pnl_all_in": pnl + rewards - quota,
            }

        summaries = {
            "busy": {"base": summary(5.0, 1.0, 4.0)},
            "patient": {"base": summary(1.0, 3.0, 0.5)},
        }
        default = StressReport.from_summaries(summaries, base="base")
        self.assertEqual((default.metric, default.consistent_winner), ("pnl", "busy"))
        self.assertIn(
            "Not counted in pnl: maker_rewards_quote, order_quota_quote.", default.table()
        )

        report = StressReport.from_summaries(summaries, base="base", metric="pnl_all_in")
        self.assertEqual(report.consistent_winner, "patient")
        self.assertEqual([row.base_pnl for row in report.rows], [2.0, 3.5])
        self.assertIn("Metric: pnl_all_in", report.table())
        self.assertNotIn("Not counted", report.table())

        # With gas, the default ranks after gas and still leaves the rest out.
        for by_scenario in summaries.values():
            by_scenario["base"] |= {"gas_quote": 0.1, "pnl_after_gas": 1.0}
        table = StressReport.from_summaries(summaries, base="base").table()
        self.assertIn(
            "Not counted in pnl_after_gas: maker_rewards_quote, order_quota_quote.", table
        )

    def test_all_in_metric_without_a_total(self) -> None:
        # Nothing is reported beside the PnL, so the PnL is the total.
        plain = {"s": {"base": {"pnl": 2.0}}}
        report = StressReport.from_summaries(plain, base="base", metric="pnl_all_in")
        self.assertEqual(report.rows[0].base_pnl, 2.0)
        # A runner from before ``pnl_all_in`` must not rank as if it had it.
        old = {"s": {"base": {"pnl": 2.0, "maker_rewards_quote": 1.0}}}
        with self.assertRaisesRegex(ValueError, "maker_rewards_quote but no pnl_all_in"):
            StressReport.from_summaries(old, base="base", metric="pnl_all_in")
        with self.assertRaisesRegex(ValueError, "metric must be one of"):
            StressReport.from_summaries(plain, base="base", metric="profit")  # type: ignore[arg-type]

    def test_single_strategy_table_omits_wins_every_scenario_line(self) -> None:
        report = StressReport.from_summaries(
            {"only": {"base": {"pnl": 1.0}, "slow": {"pnl": -0.5}}},
            base="base",
        )
        table = report.table()
        self.assertNotIn("wins every scenario", table)
        self.assertNotIn("Winner:", table)

    def test_simulation_case_without_override_serializes_identically(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = SimulationOutput(Path(tmp) / "case_a")
            case = SimulationCase(
                name="case_a",
                strategy=_quoter_strategy("BYBIT.BTCUSDTP", 2.0),
                output=out,
            )
            payload = case.to_dict()
            self.assertNotIn("simulators", payload)
            self.assertEqual(
                set(payload.keys()),
                {"name", "strategy_path", "output"},
            )

    def test_stress_test_refuses_duplicate_strategy_names(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inst = "BYBIT.BTCUSDTP"
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("a", _quoter_strategy(inst, 1.0), SimulationOutput(root / "a1")),
                    SimulationCase("a", _quoter_strategy(inst, 4.0), SimulationOutput(root / "a2")),
                ],
                market_data_root=REPO_ROOT / "tests/fixtures/market_data",
                start_ns=1,
                end_ns=2,
                simulator=SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50)),
            )
            with self.assertRaisesRegex(ValueError, "duplicate strategy case name 'a'"):
                StressTest(
                    batch,
                    scenarios={"base": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50))},
                )

    def test_stress_test_refuses_case_with_existing_simulator(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inst = "BYBIT.BTCUSDTP"
            sim = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50))
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("custom_case", _quoter_strategy(inst, 2.0), SimulationOutput(root / "c1"), simulator=sim),
                ],
                market_data_root=REPO_ROOT / "tests/fixtures/market_data",
                start_ns=1,
                end_ns=2,
                simulator=sim,
            )
            with self.assertRaisesRegex(ValueError, "custom_case"):
                StressTest(batch, scenarios={"base": sim})

    def test_stress_test_does_not_overwrite_batch_config_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inst = "BYBIT.BTCUSDTP"
            sim = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50))
            # Default config_json_path (cases[0]/simulation.json)
            batch_default = StrategySimulationBatch(
                cases=[
                    SimulationCase("s1", _quoter_strategy(inst, 2.0), SimulationOutput(root / "s1")),
                ],
                market_data_root=REPO_ROOT / "tests/fixtures/market_data",
                start_ns=1,
                end_ns=2,
                simulator=sim,
            )
            expanded_default = StressTest(batch_default, scenarios={"base": sim}).to_batch()
            self.assertNotEqual(expanded_default.config_json_path, batch_default.config_json_path)

            # Explicit config_json
            explicit_cfg = root / "my_batch.json"
            batch_explicit = StrategySimulationBatch(
                cases=[
                    SimulationCase("s1", _quoter_strategy(inst, 2.0), SimulationOutput(root / "s1")),
                ],
                market_data_root=REPO_ROOT / "tests/fixtures/market_data",
                start_ns=1,
                end_ns=2,
                simulator=sim,
                config_json=explicit_cfg,
            )
            expanded_explicit = StressTest(batch_explicit, scenarios={"base": sim}).to_batch()
            self.assertNotEqual(expanded_explicit.config_json_path, explicit_cfg)

    def test_stress_test_warns_on_mismatched_pnl_marks_and_isolates_case_insensitive_dirs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inst = "BYBIT.BTCUSDTP"
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(
                        name="mid_mark",
                        strategy=_quoter_strategy(inst, 2.0, use_microprice_mark=False),
                        output=SimulationOutput(root / "mid_mark"),
                    ),
                    SimulationCase(
                        name="micro_mark",
                        strategy=_quoter_strategy(inst, 2.0, use_microprice_mark=True),
                        output=SimulationOutput(root / "micro_mark"),
                    ),
                ],
                market_data_root=REPO_ROOT / "tests/fixtures/market_data",
                start_ns=1,
                end_ns=2,
                simulator=SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50)),
            )
            stress = StressTest(
                batch,
                scenarios={
                    "fast/50ms": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50)),
                    "fast 50ms": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=60, non_alo_submit_ms=60, cancel_ms=60)),
                    "fast_50ms": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=70, non_alo_submit_ms=70, cancel_ms=70)),
                    "Slow": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=100, non_alo_submit_ms=100, cancel_ms=100)),
                    "slow": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=200, non_alo_submit_ms=200, cancel_ms=200)),
                },
                base="fast/50ms",
            )
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                expanded = stress.to_batch()

            self.assertTrue(
                any("pnl_mark_signal" in str(w.message) for w in caught),
                f"expected pnl_mark_signal warning, got {[str(w.message) for w in caught]}",
            )
            dirs_lower = [str(case.output.directory).lower() for case in expanded.cases]
            self.assertEqual(len(dirs_lower), 10)
            self.assertEqual(len(set(dirs_lower)), 10)

    def test_stress_test_report_from_external_batch_result(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inst = "BYBIT.BTCUSDTP"
            sim_base = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50))
            sim_slow = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=200, non_alo_submit_ms=200, cancel_ms=200))
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("s1", _quoter_strategy(inst, 2.0), SimulationOutput(root / "s1")),
                    SimulationCase("s2", _quoter_strategy(inst, 4.0), SimulationOutput(root / "s2")),
                ],
                market_data_root=REPO_ROOT / "tests/fixtures/market_data",
                start_ns=1,
                end_ns=2,
                simulator=sim_base,
            )
            scenarios = {"base": sim_base, "slow": sim_slow}
            with self.assertRaisesRegex(ValueError, "metric must be one of"):
                StressTest(batch, scenarios, metric="profit")  # type: ignore[arg-type]
            stress = StressTest(batch, scenarios, base="base", metric="pnl_all_in")
            expanded = stress.to_batch()
            # Simulate a remote runner (e.g. run_simulation_batch) returning SimulationBatchResult.
            fake_result = SimulationBatchResult(
                summary={
                    "strategies": {
                        "s1 [base]": {"pnl": 3.0},
                        "s1 [slow]": {"pnl": -1.0},
                        "s2 [base]": {"pnl": 2.0},
                        "s2 [slow]": {"pnl": 1.5},
                    }
                },
                outputs={case.name: case.output for case in expanded.cases},
                stdout="",
                stderr="",
            )
            report = stress.report(fake_result)
            self.assertEqual(report.metric, "pnl_all_in")
            rows = {row.strategy: row for row in report.rows}
            self.assertTrue(rows["s1"].sign_changes)
            self.assertEqual(rows["s2"].worst_gap_to_best, 1.0)
            self.assertEqual(report.outputs["s1"]["base"], expanded.cases[0].output)

    def test_stress_test_on_bundled_fixture_matches_separate_runs(self) -> None:
        fixture_dir = SIM_FIXTURES / "bybit_btcusdtp_2026-10-26_023020_023120"
        fixture_spec = json.loads((fixture_dir / "simulation.json").read_text(encoding="utf-8"))
        inst = "BYBIT.BTCUSDTP"
        market_data_root = REPO_ROOT / fixture_spec["market_data_root"]
        start_ns = int(fixture_spec["start_ns"])
        end_ns = int(fixture_spec["end_ns"])
        tick_sizes = fixture_spec["tick_sizes"]

        strat_2 = _quoter_strategy(inst, 2.0)
        strat_4 = _quoter_strategy(inst, 4.0)
        scenarios = {
            "base": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50)),
            "slow": SimulatorConfig(inst, ConstantReceive(alo_submit_ms=200, non_alo_submit_ms=200, cancel_ms=200)),
            "cautious queue": SimulatorConfig(
                inst,
                ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50),
                level_queue_model=RiskAverseQueue(),
            ),
        }

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("edge_2bps", strat_2, SimulationOutput(root / "stress/edge_2bps")),
                    SimulationCase("edge_4bps", strat_4, SimulationOutput(root / "stress/edge_4bps")),
                ],
                market_data_root=market_data_root,
                start_ns=start_ns,
                end_ns=end_ns,
                simulator=scenarios["base"],
                instruments=[inst],
                tick_sizes=tick_sizes,
            )
            report = StressTest(batch, scenarios=scenarios, base="base").run(REPO_ROOT)
            self.assertIn("Metric: pnl", report.table())

            for strat_name, strategy in (("edge_2bps", strat_2), ("edge_4bps", strat_4)):
                for scen_name, sim_cfg in scenarios.items():
                    single = StrategySimulation(
                        strategy=strategy,
                        market_data_root=market_data_root,
                        start_ns=start_ns,
                        end_ns=end_ns,
                        output=SimulationOutput(root / f"separate/{strat_name}/{scen_name}"),
                        simulator=sim_cfg,
                        instruments=[inst],
                        tick_sizes=tick_sizes,
                    ).run(REPO_ROOT)
                    self.assertEqual(
                        report.summaries[strat_name][scen_name],
                        single.summary,
                        f"mismatch for {strat_name} / {scen_name}",
                    )

    def test_stress_test_single_strategy_single_scenario_real_run(self) -> None:
        fixture_dir = SIM_FIXTURES / "bybit_btcusdtp_2026-10-26_023020_023120"
        fixture_spec = json.loads((fixture_dir / "simulation.json").read_text(encoding="utf-8"))
        inst = "BYBIT.BTCUSDTP"
        sim = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("only", _quoter_strategy(inst, 2.0), SimulationOutput(root / "only")),
                ],
                market_data_root=REPO_ROOT / fixture_spec["market_data_root"],
                start_ns=int(fixture_spec["start_ns"]),
                end_ns=int(fixture_spec["end_ns"]),
                simulator=sim,
                instruments=[inst],
                tick_sizes=fixture_spec["tick_sizes"],
            )
            report = StressTest(batch, scenarios={"base": sim}, base="base").run(REPO_ROOT)
            self.assertEqual(len(report.rows), 1)
            self.assertEqual(report.rows[0].strategy, "only")
            self.assertIn("Metric: pnl", report.table())
            self.assertNotIn("Winner:", report.table())

    def test_remote_prefetch_end_uses_per_case_lookahead_and_preserves_default(self) -> None:
        from monte.signal_sampling.historical_research import _simulation_prefetch_end

        end_ns = 1_700_000_000_000_000_000
        # Batch with no per-case overrides keeps the shared simulator's lookahead.
        plain_batch = {
            "end_ns": end_ns,
            "simulators": [{"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50, "fill_delta_vs_md_ms": -10}}],
            "strategy_cases": [{"name": "a"}, {"name": "b"}],
        }
        self.assertEqual(_simulation_prefetch_end(plain_batch), end_ns + 10_000_000)

        # Case override with larger lookahead extends prefetch past end_ns.
        override_batch = {
            "end_ns": end_ns,
            "simulators": [{"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50, "fill_delta_vs_md_ms": 0}}],
            "strategy_cases": [
                {"name": "a"},
                {
                    "name": "b",
                    "simulators": [{"instrument": "BYBIT.BTCUSDTP", "latency_model": {"type": "constant_receive", "alo_submit_ms": 50, "non_alo_submit_ms": 50, "cancel_ms": 50, "fill_delta_vs_md_ms": -20}}],
                },
            ],
        }
        self.assertEqual(_simulation_prefetch_end(override_batch), end_ns + 20_000_000)

    def test_stress_test_preserves_nested_original_output_directories(self) -> None:
        fixture_dir = SIM_FIXTURES / "bybit_btcusdtp_2026-10-26_023020_023120"
        fixture_spec = json.loads((fixture_dir / "simulation.json").read_text(encoding="utf-8"))
        inst = "BYBIT.BTCUSDTP"
        sim_base = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50))
        sim_slow = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=200, non_alo_submit_ms=200, cancel_ms=200))

        with tempfile.TemporaryDirectory() as tmp:
            runs = Path(tmp) / "runs"
            dir_a = runs / "a"
            dir_b = runs / "a" / "base"
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("a", _quoter_strategy(inst, 2.0), SimulationOutput(dir_a, {"fills"})),
                    SimulationCase("b", _quoter_strategy(inst, 4.0), SimulationOutput(dir_b, {"fills"})),
                ],
                market_data_root=REPO_ROOT / fixture_spec["market_data_root"],
                start_ns=int(fixture_spec["start_ns"]),
                end_ns=int(fixture_spec["end_ns"]),
                simulator=sim_base,
                instruments=[inst],
                tick_sizes=fixture_spec["tick_sizes"],
            )
            batch.run(REPO_ROOT)

            # Snapshot every file written by the ordinary batch run.
            original_files = {
                path: path.read_bytes()
                for directory in (dir_a, dir_b)
                for path in directory.iterdir()
                if path.is_file()
            }
            self.assertTrue(original_files)

            StressTest(
                batch,
                scenarios={"base": sim_base, "slow": sim_slow},
                base="base",
            ).run(REPO_ROOT)

            for path, expected_bytes in original_files.items():
                self.assertTrue(path.exists(), f"original file deleted: {path}")
                self.assertEqual(path.read_bytes(), expected_bytes, f"original file overwritten: {path}")

    def test_from_summaries_missing_scenario_raises_clear_value_error(self) -> None:
        summaries = {
            "a": {"base": {"pnl": 1.0}, "slow": {"pnl": 0.5}},
            "b": {"base": {"pnl": 2.0}},
        }
        with self.assertRaisesRegex(ValueError, "strategy 'b' under scenario 'slow'"):
            StressReport.from_summaries(summaries, base="base")




    def test_shared_stress_folder_preserves_original_remote_summaries(self) -> None:
        import io
        import tarfile
        from unittest.mock import patch
        from monte.signal_sampling.historical_research import (
            _extract_remote_simulation_batch_results,
            _local_simulation_batch_summary_path,
        )

        inst = "BYBIT.BTCUSDTP"
        sim_base = SimulatorConfig(
            inst, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50)
        )
        sim_slow = SimulatorConfig(
            inst, ConstantReceive(alo_submit_ms=200, non_alo_submit_ms=200, cancel_ms=200)
        )

        for count in (1, 2):
            with self.subTest(strategies=count), tempfile.TemporaryDirectory() as tmp:
                runs = Path(tmp) / "runs"
                names = ["a"] if count == 1 else ["a", "b"]
                cases = [
                    SimulationCase(
                        name,
                        _quoter_strategy(inst, 2.0 + i),
                        SimulationOutput(runs / name),
                    )
                    for i, name in enumerate(names)
                ]
                # Pre-populate original summary.json and source_manifest.json
                # in both the shared parent (runs/) and each strategy dir (runs/a, runs/b).
                originals: dict[Path, bytes] = {}
                for target_dir in [runs, *(runs / n for n in names)]:
                    target_dir.mkdir(parents=True, exist_ok=True)
                    for fname in ("summary.json", "source_manifest.json"):
                        fpath = target_dir / fname
                        content = f'{{"original": "{target_dir.name}/{fname}"}}\n'.encode()
                        fpath.write_bytes(content)
                        originals[fpath] = content

                batch = StrategySimulationBatch(
                    cases=cases,
                    market_data_root=Path(tmp) / "md",
                    start_ns=1,
                    end_ns=2,
                    simulator=sim_base,
                    instruments=[inst],
                    config_json=runs / "batch.json",
                )
                stress = StressTest(
                    batch,
                    scenarios={"base": sim_base, "slow": sim_slow},
                    base="base",
                )
                expanded = stress.to_batch()
                expected_stress_root = (runs / "a" / "stress") if count == 1 else (runs / "stress")
                self.assertEqual(
                    expanded.config_json,
                    expected_stress_root / "batch_stress.json",
                )

                local_outputs = {case.name: case.output for case in expanded.cases}
                summary_path = _local_simulation_batch_summary_path(local_outputs)
                # Build a fake remote result tar.gz and extract it.
                archive_path = Path(tmp) / "remote_results.tar.gz"
                combined_summary = {
                    "strategies": {
                        case.name: {"pnl": 1.25, "instr_stats": {}}
                        for case in expanded.cases
                    }
                }
                with tarfile.open(archive_path, "w:gz") as tar:
                    for arcname, payload in (
                        ("summary.json", json.dumps(combined_summary).encode()),
                        ("source_manifest.json", b'{"remote": true}\n'),
                    ):
                        info = tarfile.TarInfo(arcname)
                        info.size = len(payload)
                        tar.addfile(info, io.BytesIO(payload))

                _extract_remote_simulation_batch_results(
                    archive_path,
                    outputs=local_outputs,
                    case_dirs={case.name: f"case_{i}" for i, case in enumerate(expanded.cases)},
                    summary_path=summary_path,
                )

                # Every original file must be untouched!
                for fpath, expected in originals.items():
                    self.assertEqual(fpath.read_bytes(), expected, f"overwrote {fpath}")
                # Stress combined summary and manifest were written inside the stress folder.
                self.assertTrue(summary_path.exists())
                self.assertTrue((summary_path.parent / "source_manifest.json").exists())
                self.assertIn("stress", summary_path.parts)

        # No common parent (e.g. different Windows drives) raises a clear ValueError.
        with tempfile.TemporaryDirectory() as tmp:
            runs = Path(tmp) / "runs"
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("a", _quoter_strategy(inst, 2.0), SimulationOutput(runs / "a")),
                    SimulationCase("b", _quoter_strategy(inst, 4.0), SimulationOutput(runs / "b")),
                ],
                market_data_root=Path(tmp) / "md",
                start_ns=1,
                end_ns=2,
                simulator=sim_base,
                instruments=[inst],
            )
            stress = StressTest(batch, scenarios={"base": sim_base}, base="base")
            with patch("os.path.commonpath", side_effect=ValueError("Paths don't have the same drive")):
                with self.assertRaisesRegex(ValueError, "common parent"):
                    stress.to_batch()


    def test_output_dir_chosen_folder_and_remote_summary(self) -> None:
        import io
        import tarfile
        from monte.signal_sampling.historical_research import (
            _extract_remote_simulation_batch_results,
            _local_simulation_batch_summary_path,
        )

        inst = "BYBIT.BTCUSDTP"
        sim_base = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=5, non_alo_submit_ms=5, cancel_ms=5))
        sim_slow = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=20, non_alo_submit_ms=20, cancel_ms=20))

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runs = root / "runs"
            a_dir = runs / "a"
            b_dir = runs / "b"
            chosen = root / "custom_stress"

            originals: dict[Path, bytes] = {}
            for target_dir in (runs, a_dir, b_dir):
                target_dir.mkdir(parents=True, exist_ok=True)
                for fname in ("summary.json", "source_manifest.json"):
                    fpath = target_dir / fname
                    content = f'{{"original": "{target_dir.name}/{fname}"}}\n'.encode()
                    fpath.write_bytes(content)
                    originals[fpath] = content

            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("a", _quoter_strategy(inst, 2.0), SimulationOutput(a_dir)),
                    SimulationCase("b", _quoter_strategy(inst, 4.0), SimulationOutput(b_dir)),
                ],
                market_data_root=root / "md",
                start_ns=1,
                end_ns=2,
                simulator=sim_base,
                instruments=[inst],
                config_json=runs / "batch.json",
            )
            stress = StressTest(
                batch,
                scenarios={"base": sim_base, "slow": sim_slow},
                base="base",
                output_dir=chosen,
            )
            expanded = stress.to_batch()
            self.assertEqual(expanded.config_json, chosen.resolve() / "batch_stress.json")
            for case in expanded.cases:
                self.assertIn(chosen.resolve(), case.output.directory.resolve().parents)

            local_outputs = {case.name: case.output for case in expanded.cases}
            summary_path = _local_simulation_batch_summary_path(local_outputs)
            self.assertEqual(summary_path.resolve(), chosen.resolve() / "summary.json")

            archive_path = root / "remote_results.tar.gz"
            combined_summary = {
                "strategies": {
                    case.name: {"pnl": 1.25, "instr_stats": {}}
                    for case in expanded.cases
                }
            }
            with tarfile.open(archive_path, "w:gz") as tar:
                for arcname, payload in (
                    ("summary.json", json.dumps(combined_summary).encode()),
                    ("source_manifest.json", b'{"remote": true}\n'),
                ):
                    info = tarfile.TarInfo(arcname)
                    info.size = len(payload)
                    tar.addfile(info, io.BytesIO(payload))

            _extract_remote_simulation_batch_results(
                archive_path,
                outputs=local_outputs,
                case_dirs={case.name: f"case_{i}" for i, case in enumerate(expanded.cases)},
                summary_path=summary_path,
            )
            self.assertTrue(summary_path.exists())
            self.assertTrue((chosen / "source_manifest.json").exists())
            for fpath, expected in originals.items():
                self.assertEqual(fpath.read_bytes(), expected, f"overwrote {fpath}")

    def test_output_dir_rejects_overlap_and_disk_root(self) -> None:
        inst = "BYBIT.BTCUSDTP"
        sim_base = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=5, non_alo_submit_ms=5, cancel_ms=5))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_dir = root / "runs" / "a"
            batch = StrategySimulationBatch(
                cases=[SimulationCase("a", _quoter_strategy(inst, 2.0), SimulationOutput(a_dir))],
                market_data_root=root / "md",
                start_ns=1,
                end_ns=2,
                simulator=sim_base,
                instruments=[inst],
            )
            for bad in (a_dir, root / "runs", a_dir / "stress", a_dir / "sub", Path("/")):
                with self.assertRaises(ValueError):
                    StressTest(batch, scenarios={"base": sim_base}, output_dir=bad)
            self.assertFalse((a_dir / "stress").exists())
            self.assertFalse((a_dir / "sub").exists())

    def test_unrelated_folders_and_disk_root_common_parent_create_nothing(self) -> None:
        from unittest.mock import patch

        inst = "BYBIT.BTCUSDTP"
        sim_base = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=5, non_alo_submit_ms=5, cancel_ms=5))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("a", _quoter_strategy(inst, 2.0), SimulationOutput(root / "a")),
                    SimulationCase("b", _quoter_strategy(inst, 4.0), SimulationOutput(root / "b")),
                ],
                market_data_root=root / "md",
                start_ns=1,
                end_ns=2,
                simulator=sim_base,
                instruments=[inst],
            )
            with patch("os.path.commonpath", side_effect=ValueError("different drives")):
                with self.assertRaisesRegex(ValueError, "output_dir"):
                    StressTest(batch, scenarios={"base": sim_base})
            self.assertFalse((root / "stress").exists())

            with patch("os.path.commonpath", return_value="/"):
                with self.assertRaisesRegex(ValueError, "output_dir"):
                    StressTest(batch, scenarios={"base": sim_base})
            self.assertFalse((root / "stress").exists())

    def test_original_run_inside_default_stress_moves_to_stress_2(self) -> None:
        inst = "BYBIT.BTCUSDTP"
        sim_base = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=5, non_alo_submit_ms=5, cancel_ms=5))
        sim_slow = SimulatorConfig(inst, ConstantReceive(alo_submit_ms=20, non_alo_submit_ms=20, cancel_ms=20))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runs = root / "runs"
            a_dir = runs / "stress" / "a" / "base"
            b_dir = runs / "b"
            a_dir.mkdir(parents=True, exist_ok=True)
            b_dir.mkdir(parents=True, exist_ok=True)
            (a_dir / "summary.json").write_text('{"orig": "a"}\n', encoding="utf-8")

            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("a", _quoter_strategy(inst, 2.0), SimulationOutput(a_dir)),
                    SimulationCase("b", _quoter_strategy(inst, 4.0), SimulationOutput(b_dir)),
                ],
                market_data_root=root / "md",
                start_ns=1,
                end_ns=2,
                simulator=sim_base,
                instruments=[inst],
            )
            stress = StressTest(batch, scenarios={"base": sim_base, "slow": sim_slow}, base="base")
            expanded = stress.to_batch()
            expected_root = (runs / "stress_2").resolve()
            self.assertEqual(expanded.config_json, expected_root / "stress_simulation.json")
            for case in expanded.cases:
                self.assertIn(expected_root, case.output.directory.resolve().parents)
            self.assertEqual((a_dir / "summary.json").read_text(encoding="utf-8"), '{"orig": "a"}\n')

if __name__ == "__main__":
    unittest.main()
