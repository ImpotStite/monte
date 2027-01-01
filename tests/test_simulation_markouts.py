from __future__ import annotations

import csv
import json
import os
import shutil
import unittest
from collections import Counter
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from monte.signals import Midpoint
from monte.strategy import (
    Aggressor,
    Quoter,
    SIMULATION_CSVS,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
)
from monte.strategy.simulation import run_strategy_simulation_binary
from tests.simulator_latency import receive_latency


class SimulationMarkoutsTest(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    FIXTURES = REPO_ROOT / "tests" / "fixtures"
    MARKET_DATA = FIXTURES / "market_data"

    def _require_backend(self) -> str:
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        return cargo or "cargo"

    @staticmethod
    def _reference_strategy(
        *,
        baseline_edge_bps: float = 0.5,
        quantity: float = 1_000,
        quoter_valuation: Midpoint | None = None,
    ) -> Strategy:
        valuation = Midpoint("KURU2.MONUSDC")
        quoter = Quoter(
            valuation=quoter_valuation or valuation,
            instrument="KURU2.MONUSDC",
            quantity=quantity,
            iterations_widen=1,
            iterations_max=3,
            baseline_edge_bps=baseline_edge_bps,
            prop_skew_entry=0,
            prop_skew_exit=0,
            prop_maintain=0,
        )
        return Strategy(
            actors=[quoter],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1_000,
            },
            max_short_position=10_000,
        )

    def _reference_simulation(
        self,
        output: SimulationOutput,
        *,
        include_markouts: bool = False,
        strategy: Strategy | None = None,
    ) -> StrategySimulation:
        return StrategySimulation(
            strategy=strategy or self._reference_strategy(),
            market_data_root=self.MARKET_DATA,
            start_ns=1_792_421_220_000_000_000,
            end_ns=1_792_421_820_000_000_000,
            output=output,
            simulator=SimulatorConfig(
                "KURU2.MONUSDC",
                receive_latency(400),
            ),
            instruments=["KURU2.MONUSDC"],
            tick_sizes={"KURU2.MONUSDC": 0.000001},
            include_markouts=include_markouts,
        )

    def test_python_include_markouts_omitted_when_false(self) -> None:
        strategy = self._reference_strategy()
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            sim_default = self._reference_simulation(SimulationOutput(root / "single"))
            self.assertNotIn("include_markouts", sim_default.to_dict())

            sim_enabled = self._reference_simulation(
                SimulationOutput(root / "single_on"), include_markouts=True
            )
            self.assertIs(sim_enabled.to_dict()["include_markouts"], True)

            case = SimulationCase("a", strategy, SimulationOutput(root / "batch_a"))
            batch_default = StrategySimulationBatch(
                cases=[case],
                market_data_root=self.MARKET_DATA,
                start_ns=1_792_421_220_000_000_000,
                end_ns=1_792_421_820_000_000_000,
                simulator=SimulatorConfig("KURU2.MONUSDC", receive_latency(400)),
            )
            self.assertNotIn("include_markouts", batch_default.to_dict())

            batch_enabled = StrategySimulationBatch(
                cases=[case],
                market_data_root=self.MARKET_DATA,
                start_ns=1_792_421_220_000_000_000,
                end_ns=1_792_421_820_000_000_000,
                simulator=SimulatorConfig("KURU2.MONUSDC", receive_latency(400)),
                include_markouts=True,
            )
            self.assertIs(batch_enabled.to_dict()["include_markouts"], True)

    @staticmethod
    def _fills_by_category(output: SimulationOutput) -> dict[str, tuple[int, float, float]]:
        """The number, volume and notional of the fills in each category, read from a
        run's CSVs. KURU2 charges makers 1 bp and takers 2, so the fee tells
        whether a fill was aggressive."""

        def rows(path: Path) -> list[dict[str, str]]:
            with path.open(newline="") as handle:
                return list(csv.DictReader(handle))

        # At one timestamp, responses apply before the actions they lead to.
        events = [(int(row["timestamp"]), 1, row) for row in rows(output.actions_csv)]
        for path in (output.responses_csv, output.fills_csv):
            events += [(int(row["timestamp"]), 0, row) for row in rows(path)]
        canceling: set[str] = set()
        ioc: set[str] = set()
        totals: dict[str, tuple[int, float, float]] = {}
        for _, is_action, row in sorted(events, key=lambda event: event[:2]):
            order_id = row["internal_order_id"]
            if is_action:
                if row["action_type"] == "cancel":
                    canceling.add(order_id)
                elif row["time_in_force"] == "ioc":
                    ioc.add(order_id)
            elif row["response_type"] == "cancel_rejected":
                canceling.discard(order_id)
            elif row["response_type"] == "fill":
                notional = float(row["price"]) * float(row["quantity"])
                if float(row["fee_quote"]) / notional > 1.5e-4:
                    category = "aggressive_ioc" if order_id in ioc else "aggressive_gtc"
                elif order_id in canceling:
                    category = "passive_canceling"
                else:
                    category = "passive_not_canceling"
                count, volume, total = totals.get(category, (0, 0.0, 0.0))
                volume += float(row["quantity"])
                totals[category] = (count + 1, volume, total + notional)
        return totals

    def test_kuru2_reference_markouts_follow_the_pnl_mark_and_keep_csvs(self) -> None:
        """The same 20 fills scored against each PnL mark. The configured
        midpoint and the default microprice differ only in the mark, so
        counts, fees and notionals match and only the markouts move.
        """
        cargo = self._require_backend()
        reference = self._reference_strategy()
        midpoint = reference.pnl_mark_signal
        # Horizon, fills scored, fills unmarked, fees and notional. The replay
        # ends 13s after the last fill and 43s after the one before it, and 12
        # fills come at least 256s before the end.
        fills = [
            (0, 20, 0, 0.021049, 210.486958),
            (1, 20, 0, 0.021049, 210.486958),
            (2, 20, 0, 0.021049, 210.486958),
            (4, 20, 0, 0.021049, 210.486958),
            (8, 20, 0, 0.021049, 210.486958),
            (16, 19, 1, 0.019048, 190.481212),
            (32, 19, 1, 0.019048, 190.481212),
            (64, 18, 2, 0.017953, 179.531486),
            (128, 18, 2, 0.017953, 179.531486),
            (256, 12, 8, 0.011758, 117.583152),
        ]
        marks = [
            (
                reference,
                midpoint.id,
                0.232407,
                [
                    (0.017366, -0.1750),
                    (0.001291, -0.9387),
                    (-0.006804, -1.3233),
                    (-0.004536, -1.2155),
                    (-0.034672, -2.6472),
                    (-0.109322, -6.7392),
                    (-0.164404, -9.6310),
                    (-0.248404, -14.8362),
                    (-0.207858, -12.5778),
                    (-0.038519, -4.2759),
                ],
            ),
            (
                replace(reference, pnl_mark_signal=None),
                "Microprice:pnl_mark_KURU2_MONUSDC",
                0.239482,
                [
                    (0.017997, -0.1450),
                    (-0.005099, -1.2423),
                    (-0.012131, -1.5763),
                    (0.003171, -0.8494),
                    (-0.050915, -3.4189),
                    (-0.131515, -7.9044),
                    (-0.183295, -10.6227),
                    (-0.269080, -15.9879),
                    (-0.207005, -12.5303),
                    (-0.043257, -4.6788),
                ],
            ),
        ]
        for strategy, signal, max_drawdown, expected in marks:
            with self.subTest(mark=signal), TemporaryDirectory() as tmp:
                root = Path(tmp)
                outputs = {on: SimulationOutput(root / str(on), SIMULATION_CSVS) for on in (False, True)}
                off, on = (
                    self._reference_simulation(
                        outputs[include], include_markouts=include, strategy=strategy
                    )
                    .run(self.REPO_ROOT, cargo=cargo)
                    .summary
                    for include in (False, True)
                )

                self.assertNotIn("markouts", off["instr_stats"]["KURU2.MONUSDC"])
                self.assertNotIn("pnl_mark_signal", off["instr_stats"]["KURU2.MONUSDC"])
                self.assertAlmostEqual(off["max_drawdown"], max_drawdown, places=6)
                self.assertEqual(off["max_drawdown"], on["max_drawdown"])

                stats = on["instr_stats"]["KURU2.MONUSDC"]
                self.assertEqual(stats["pnl_mark_signal"], signal)
                self.assertEqual(len(stats["markouts"]), len(expected))
                for row, (*counts, fee, notional), (markout, bps) in zip(
                    stats["markouts"], fills, expected, strict=True
                ):
                    self.assertEqual(
                        [row["horizon_seconds"], row["num_fills"], row["num_unmarked"]], counts
                    )
                    self.assertEqual(row["num_fills"] + row["num_unmarked"], stats["num_fills"])
                    self.assertAlmostEqual(row["fee_quote"], fee, places=6)
                    self.assertAlmostEqual(row["notional_quote"], notional, places=6)
                    self.assertAlmostEqual(row["markout_quote"], markout, places=6)
                    self.assertAlmostEqual(row["net_markout_bps"], bps, places=4)

                for name in SIMULATION_CSVS:
                    self.assertEqual(
                        outputs[False].csv_path(name).read_bytes(),
                        outputs[True].csv_path(name).read_bytes(),
                        f"{name}.csv differed with include_markouts",
                    )

    def test_fill_categories_match_the_order_records(self) -> None:
        """A Quoter that follows Coinbase on KURU2 is filled while resting, while
        its cancel is on the way, and by crossing on arrival. An Aggressor beside
        it adds the IOC fills."""
        cargo = self._require_backend()
        strategy = self._reference_strategy(
            baseline_edge_bps=2,
            quantity=10_000,
            quoter_valuation=Midpoint("COINBASE.MONUSD"),
        )
        aggressor = Aggressor(
            valuation=Midpoint("COINBASE.MONUSD"),
            instrument="KURU2.MONUSDC",
            quantity=2_000,
            iterations_max=3,
            baseline_edge_bps=0,
            prop_skew_entry=0,
            prop_skew_exit=0,
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            summary = (
                StrategySimulation(
                    strategy=replace(
                        strategy, actors=[*strategy.actors, aggressor], max_short_position=None
                    ),
                    market_data_root=self.MARKET_DATA,
                    start_ns=1_796_396_400_000_000_000,
                    end_ns=1_796_397_299_000_000_000,
                    output=output,
                    simulator=SimulatorConfig("KURU2.MONUSDC", receive_latency(400)),
                    instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
                    tick_sizes={"KURU2.MONUSDC": 0.000001},
                    include_markouts=True,
                )
                .run(self.REPO_ROOT, cargo=cargo)
                .summary
            )
            expected = self._fills_by_category(output)
            with output.fills_csv.open(newline="") as handle:
                fill_rows = list(csv.DictReader(handle))
        stats = summary["instr_stats"]["KURU2.MONUSDC"]
        markouts = stats["markouts"]
        self.assertEqual(
            set(expected),
            {"passive_not_canceling", "passive_canceling", "aggressive_gtc", "aggressive_ioc"},
        )
        self.assertEqual(set(markouts[0]["by_category"]), set(expected))
        self.assertEqual(set(stats["fills_by_category"]), set(expected))
        for category, (count, volume, notional) in expected.items():
            fills = stats["fills_by_category"][category]
            self.assertEqual(fills["num_fills"], count, category)
            self.assertAlmostEqual(fills["volume"], volume, places=6)
            at_fill = markouts[0]["by_category"][category]
            self.assertEqual((at_fill["num_fills"], at_fill["num_unmarked"]), (count, 0), category)
            self.assertAlmostEqual(at_fill["notional_quote"], notional, places=6)
        for row in markouts:
            for name in ("num_fills", "num_unmarked", "notional_quote", "markout_quote", "fee_quote"):
                total = sum(fills[name] for fills in row["by_category"].values())
                self.assertAlmostEqual(total, row[name], places=6)
            for category, (count, _, _) in expected.items():
                fills = row["by_category"][category]
                self.assertEqual(fills["num_fills"] + fills["num_unmarked"], count)

        # The columns of fills.csv alone give the same categories.
        by_columns: Counter[str] = Counter()
        for fill in fill_rows:
            if fill["liquidity"] == "aggressive":
                by_columns[f"aggressive_{fill['time_in_force']}"] += 1
            elif fill["while_canceling"] == "true":
                by_columns["passive_canceling"] += 1
            else:
                by_columns["passive_not_canceling"] += 1
        self.assertEqual(by_columns, {name: count for name, (count, *_) in expected.items()})

    def test_a_mark_on_another_venue_scores_both_legs(self) -> None:
        """Hyperliquid's midpoint is the PnL mark of the Lighter leg too."""
        _, on = self._run_fixture_pair("hyperliquid_lighter_monusdcp_2026-12-15_204245_204355")
        self.assertEqual(set(on["instr_stats"]), {"HYPERLIQUID.MONUSDCP", "LIGHTER.MONUSDCP"})
        for stats in on["instr_stats"].values():
            self.assertEqual(stats["pnl_mark_signal"], "Midpoint:0aa4b2831ad64b42")
            for row in stats["markouts"]:
                self.assertEqual(row["num_fills"] + row["num_unmarked"], stats["num_fills"])

    def test_batch_equals_single_and_csvs_identical_with_different_peer(self) -> None:
        cargo = self._require_backend()
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            single_out = SimulationOutput(root / "single", SIMULATION_CSVS)
            single = self._reference_simulation(single_out, include_markouts=True).run(
                self.REPO_ROOT, cargo=cargo
            )

            def run_batch(tag: str, include_markouts: bool):
                out_ref = SimulationOutput(root / f"{tag}_ref", SIMULATION_CSVS)
                out_peer = SimulationOutput(root / f"{tag}_peer", SIMULATION_CSVS)
                batch = StrategySimulationBatch(
                    cases=[
                        SimulationCase("ref", self._reference_strategy(), out_ref),
                        SimulationCase(
                            "peer",
                            self._reference_strategy(baseline_edge_bps=3.0, quantity=500),
                            out_peer,
                        ),
                    ],
                    market_data_root=self.MARKET_DATA,
                    start_ns=1_792_421_220_000_000_000,
                    end_ns=1_792_421_820_000_000_000,
                    simulator=SimulatorConfig(
                        "KURU2.MONUSDC",
                        receive_latency(400),
                    ),
                    instruments=["KURU2.MONUSDC"],
                    tick_sizes={"KURU2.MONUSDC": 0.000001},
                    include_markouts=include_markouts,
                )
                return batch.run(self.REPO_ROOT, cargo=cargo), out_ref, out_peer

            batch_off, off_ref, off_peer = run_batch("off", False)
            batch_on, on_ref, on_peer = run_batch("on", True)

            ref_summary = batch_on.summary["strategies"]["ref"]
            self.assertEqual(
                ref_summary["instr_stats"]["KURU2.MONUSDC"]["markouts"],
                single.summary["instr_stats"]["KURU2.MONUSDC"]["markouts"],
            )
            self.assertEqual(ref_summary["max_drawdown"], single.summary["max_drawdown"])
            self.assertNotIn(
                "markouts",
                batch_off.summary["strategies"]["ref"]["instr_stats"]["KURU2.MONUSDC"],
            )

            for name in SIMULATION_CSVS:
                self.assertEqual(
                    off_ref.csv_path(name).read_bytes(),
                    on_ref.csv_path(name).read_bytes(),
                    f"batch ref {name}.csv differed",
                )
                self.assertEqual(
                    off_peer.csv_path(name).read_bytes(),
                    on_peer.csv_path(name).read_bytes(),
                    f"batch peer {name}.csv differed",
                )

    def _run_fixture_pair(self, fixture_name: str) -> tuple[dict, dict]:
        cargo = self._require_backend()
        fixture_dir = self.FIXTURES / "simulations" / fixture_name
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            results = {}
            outputs = {}
            for label, include_markouts in (("off", False), ("on", True)):
                run_dir = root / label
                run_dir.mkdir()
                out = SimulationOutput(run_dir, SIMULATION_CSVS)
                outputs[label] = out
                shutil.copyfile(fixture_dir / "strategy.json", run_dir / "strategy.json")
                cfg = json.loads((fixture_dir / "simulation.json").read_text(encoding="utf-8"))
                cfg["market_data_root"] = str(self.MARKET_DATA)
                cfg["strategy_path"] = "strategy.json"
                cfg["output"] = out.to_dict()
                if include_markouts:
                    cfg["include_markouts"] = True
                else:
                    cfg.pop("include_markouts", None)
                cfg_path = run_dir / "simulation.json"
                cfg_path.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
                completed = run_strategy_simulation_binary(cfg_path, self.REPO_ROOT, cargo=cargo)
                self.assertEqual(
                    completed.returncode,
                    0,
                    f"{fixture_name} ({label}) failed:\n{completed.stderr}",
                )
                results[label] = json.loads(completed.stdout)

            for name in SIMULATION_CSVS:
                self.assertEqual(
                    outputs["off"].csv_path(name).read_bytes(),
                    outputs["on"].csv_path(name).read_bytes(),
                    f"{fixture_name} {name}.csv differed with include_markouts",
                )
            return results["off"], results["on"]

    def test_level_venue_and_venue_time_markouts_and_identical_csvs(self) -> None:
        for fixture_name in (
            "bybit_btcusdtp_2026-10-26_023020_023120",
            "bybit_btcusdtp_venue_time_2026-10-26_023020_023120",
        ):
            with self.subTest(fixture=fixture_name):
                off, on = self._run_fixture_pair(fixture_name)
                self.assertEqual(off["max_drawdown"], on["max_drawdown"])
                self.assertIsInstance(on["max_drawdown"], float)
                self.assertNotIn("markouts", off["instr_stats"]["BYBIT.BTCUSDTP"])

                stats = on["instr_stats"]["BYBIT.BTCUSDTP"]
                markouts = stats["markouts"]
                self.assertEqual([row["horizon_seconds"] for row in markouts], [0, 1, 2, 4, 8, 16, 32, 64, 128, 256])
                for row in markouts:
                    self.assertEqual(row["num_fills"] + row["num_unmarked"], stats["num_fills"])
                    if row["num_fills"] > 0:
                        expected_bps = (
                            (row["markout_quote"] - row["fee_quote"])
                            / row["notional_quote"]
                            * 10_000.0
                        )
                        self.assertAlmostEqual(row["net_markout_bps"], expected_bps, places=9)
                    else:
                        self.assertNotIn("net_markout_bps", row)
                # 0s horizon scores every fill in this minute.
                self.assertEqual(markouts[0]["num_fills"], stats["num_fills"])
                self.assertEqual(markouts[0]["num_unmarked"], 0)


if __name__ == "__main__":
    unittest.main()
