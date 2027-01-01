from __future__ import annotations

import csv
import os
import shutil
import unittest
from dataclasses import replace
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
from tests.simulator_latency import receive_latency


class SimulationDrawdownLimitsTest(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    WINDOW = dict(
        market_data_root=REPO_ROOT / "tests" / "fixtures" / "market_data",
        start_ns=1_792_421_220_000_000_000,
        end_ns=1_792_421_820_000_000_000,
        simulator=SimulatorConfig("KURU2.MONUSDC", receive_latency(400)),
        instruments=["KURU2.MONUSDC"],
        tick_sizes={"KURU2.MONUSDC": 0.000001},
    )

    @staticmethod
    def _strategy(reduce: float, shutdown: float) -> Strategy:
        valuation = Midpoint("KURU2.MONUSDC")
        return Strategy(
            actors=[
                Quoter(
                    valuation=valuation,
                    instrument="KURU2.MONUSDC",
                    quantity=1_000,
                    iterations_widen=1,
                    iterations_max=3,
                    baseline_edge_bps=0.5,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=valuation,
            pnl_monitor_params={"drawdown_reduce": reduce, "drawdown_shutdown": shutdown},
            max_short_position=10_000,
        )

    def test_payload_omits_the_option_when_false(self) -> None:
        strategy = self._strategy(500, 1_000)
        output = SimulationOutput(Path("out"))
        single = StrategySimulation(strategy=strategy, output=output, **self.WINDOW)
        batch = StrategySimulationBatch(
            cases=[SimulationCase("a", strategy, output)], **self.WINDOW
        )
        for simulation in (single, batch):
            self.assertNotIn("ignore_drawdown_limits", simulation.to_dict())
            enabled = replace(simulation, ignore_drawdown_limits=True)
            self.assertIs(enabled.to_dict()["ignore_drawdown_limits"], True)

    def test_ignored_limits_replay_as_if_they_were_never_reached(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        tight, wide = self._strategy(0.05, 0.1), self._strategy(500, 1_000)
        with TemporaryDirectory() as tmp:

            def run(name: str, strategy: Strategy, ignore: bool):
                output = SimulationOutput(Path(tmp) / name, SIMULATION_CSVS)
                result = StrategySimulation(
                    strategy=strategy,
                    output=output,
                    ignore_drawdown_limits=ignore,
                    **self.WINDOW,
                ).run(self.REPO_ROOT, cargo=cargo or "cargo")
                csvs = {n: output.csv_path(n).read_bytes() for n in SIMULATION_CSVS}
                return result.summary, csvs

            limited, limited_csvs = run("limited", tight, False)
            limited_states = list(
                csv.DictReader(limited_csvs["states"].decode().splitlines())
            )
            limited_batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(name, strategy, SimulationOutput(Path(tmp) / f"limits_{name}"))
                    for name, strategy in (("tight", tight), ("wide", wide))
                ],
                **self.WINDOW,
            ).run(self.REPO_ROOT, cargo=cargo or "cargo")
            ignored, ignored_csvs = run("ignored", tight, True)
            unreached, unreached_csvs = run("unreached", wide, False)

            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(name, strategy, SimulationOutput(Path(tmp) / f"batch_{name}"))
                    for name, strategy in (("tight", tight), ("wide", wide))
                ],
                ignore_drawdown_limits=True,
                **self.WINDOW,
            ).run(self.REPO_ROOT, cargo=cargo or "cargo")

        self.assertLess(
            limited["instr_stats"]["KURU2.MONUSDC"]["num_fills"],
            ignored["instr_stats"]["KURU2.MONUSDC"]["num_fills"],
        )
        # The summary says which limit ended the trading, and when.
        reduced, stopped = limited["reduce_position_mode"], limited["stopped_mode"]
        self.assertEqual(reduced["cause"], "drawdown_reduce")
        self.assertRegex(reduced["reason"], r"^drawdown 0\.\d+ reached drawdown_reduce 0\.05$")
        states = {row["state"]: int(row["timestamp"]) for row in reversed(limited_states)}
        self.assertEqual(reduced["at_ns"], states["reduce_position"])
        self.assertEqual(stopped["at_ns"], states["stopped"])
        self.assertIn(stopped["cause"], ("flat", "drawdown_shutdown"))
        self.assertEqual(limited_batch.summary["strategies"]["tight"], limited)
        for name in ("reduce_position_mode", "stopped_mode"):
            self.assertNotIn(name, ignored)
        # The summary says the limits were off, and is otherwise the same.
        self.assertNotIn("ignore_drawdown_limits", limited)
        self.assertEqual(ignored, {**unreached, "ignore_drawdown_limits": True})
        self.assertEqual(ignored_csvs, unreached_csvs)
        self.assertGreater(ignored["max_drawdown"], 0.1)
        for name in ("tight", "wide"):
            self.assertEqual(batch.summary["strategies"][name], ignored)


if __name__ == "__main__":
    unittest.main()
