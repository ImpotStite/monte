from __future__ import annotations

import json
import os
import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from monte.signals import Midpoint
from monte.strategy import (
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
    def _reference_strategy(*, baseline_edge_bps: float = 0.5, quantity: float = 1_000) -> Strategy:
        valuation = Midpoint("KURU2.MONUSDC")
        quoter = Quoter(
            valuation=valuation,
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
                alo_submit_latency_ms=400,
                non_alo_submit_latency_ms=400,
                cancel_latency_ms=400,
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
                simulator=SimulatorConfig("KURU2.MONUSDC", 400, 400),
            )
            self.assertNotIn("include_markouts", batch_default.to_dict())

            batch_enabled = StrategySimulationBatch(
                cases=[case],
                market_data_root=self.MARKET_DATA,
                start_ns=1_792_421_220_000_000_000,
                end_ns=1_792_421_820_000_000_000,
                simulator=SimulatorConfig("KURU2.MONUSDC", 400, 400),
                include_markouts=True,
            )
            self.assertIs(batch_enabled.to_dict()["include_markouts"], True)

    def test_kuru2_reference_markouts_max_drawdown_and_identical_csvs(self) -> None:
        cargo = self._require_backend()
        expected = [
            (0, 20, 0, 0.017997, 0.021049, 210.486958, -0.1450),
            (1, 20, 0, -0.005099, 0.021049, 210.486958, -1.2423),
            (2, 20, 0, -0.012131, 0.021049, 210.486958, -1.5763),
            (4, 20, 0, 0.003171, 0.021049, 210.486958, -0.8494),
            (8, 20, 0, -0.050915, 0.021049, 210.486958, -3.4189),
            (16, 19, 1, -0.131515, 0.019048, 190.481212, -7.9044),
        ]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_off = SimulationOutput(root / "off", SIMULATION_CSVS)
            out_on = SimulationOutput(root / "on", SIMULATION_CSVS)

            res_off = self._reference_simulation(out_off, include_markouts=False).run(
                self.REPO_ROOT, cargo=cargo
            )
            res_on = self._reference_simulation(out_on, include_markouts=True).run(
                self.REPO_ROOT, cargo=cargo
            )

            self.assertNotIn("markouts", res_off.summary["instr_stats"]["KURU2.MONUSDC"])
            self.assertAlmostEqual(res_off.summary["max_drawdown"], 0.232407, places=6)
            self.assertAlmostEqual(res_on.summary["max_drawdown"], 0.232407, places=6)

            stats = res_on.summary["instr_stats"]["KURU2.MONUSDC"]
            markouts = stats["markouts"]
            self.assertEqual(len(markouts), len(expected))
            for row, (h, scored, unmarked, mq, fq, nq, bps) in zip(markouts, expected):
                self.assertEqual(row["horizon_seconds"], h)
                self.assertEqual(row["num_fills"], scored)
                self.assertEqual(row["num_unmarked"], unmarked)
                self.assertEqual(row["num_fills"] + row["num_unmarked"], stats["num_fills"])
                self.assertAlmostEqual(row["markout_quote"], mq, places=6)
                self.assertAlmostEqual(row["fee_quote"], fq, places=6)
                self.assertAlmostEqual(row["notional_quote"], nq, places=6)
                self.assertAlmostEqual(row["net_markout_bps"], bps, places=4)

            for name in SIMULATION_CSVS:
                self.assertEqual(
                    out_off.csv_path(name).read_bytes(),
                    out_on.csv_path(name).read_bytes(),
                    f"{name}.csv differed with include_markouts",
                )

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
                        alo_submit_latency_ms=400,
                        non_alo_submit_latency_ms=400,
                        cancel_latency_ms=400,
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
                self.assertEqual([row["horizon_seconds"] for row in markouts], [0, 1, 2, 4, 8, 16])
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
