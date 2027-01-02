from __future__ import annotations

import math
import os
import shutil
import statistics
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from monte.signals import Aggregate, Midpoint
from monte.strategy import (
    Quoter,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
)
from tests.simulator_latency import receive_latency

REPO_ROOT = Path(__file__).resolve().parents[1]
INSTRUMENT = "KURU2.MONUSDC"
START_NS = 1_792_421_220_000_000_000
MINUTE_NS = 60_000_000_000


def _strategy(baseline_edge_bps: float = 0.5) -> Strategy:
    valuation = Midpoint(INSTRUMENT)
    return Strategy(
        actors=[
            Quoter(
                valuation=valuation,
                instrument=INSTRUMENT,
                quantity=1_000,
                iterations_widen=1,
                iterations_max=3,
                baseline_edge_bps=baseline_edge_bps,
                prop_skew_entry=0,
                prop_skew_exit=0,
                prop_maintain=0,
            )
        ],
        pnl_mark_signal=valuation,
        pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1_000},
        max_short_position=10_000,
    )


def _simulation(folder: Path, minutes: int, pnl_period_s: int | None) -> StrategySimulation:
    return StrategySimulation(
        strategy=_strategy(),
        market_data_root=REPO_ROOT / "tests/fixtures/market_data",
        start_ns=START_NS,
        end_ns=START_NS + minutes * MINUTE_NS,
        output=SimulationOutput(folder),
        simulator=SimulatorConfig(INSTRUMENT, receive_latency(400)),
        tick_sizes={INSTRUMENT: 0.000001},
        pnl_period_s=pnl_period_s,
    )


class SimulationPnlPeriodsTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def _require_backend(self) -> None:
        if shutil.which("cargo") is None and not os.environ.get(
            "MONTE_STRATEGY_SIMULATION_BINARY"
        ):
            self.skipTest("cargo is required to run the Rust simulation backend")

    def _run(self, name: str, minutes: int, pnl_period_s: int | None) -> dict:
        self._require_backend()
        return _simulation(self.folder / name, minutes, pnl_period_s).run(REPO_ROOT).summary

    def test_a_simulation_asks_for_periods_only_when_set(self) -> None:
        simulation = _simulation(self.folder, 10, None)
        self.assertNotIn("pnl_period_s", simulation.to_dict())
        self.assertEqual(replace(simulation, pnl_period_s=60).to_dict()["pnl_period_s"], 60)

    def test_changes_add_up_to_what_a_run_ending_there_makes(self) -> None:
        plain = self._run("plain", 10, None)
        summary = self._run("periods", 10, 30)
        periods = summary.pop("pnl_periods")
        self.assertEqual(summary, plain)
        changes = periods["changes"]
        self.assertEqual((periods["period_s"], len(changes)), (30, 20))
        self.assertGreater(len(set(changes)), 5)
        self.assertAlmostEqual(sum(changes), plain["pnl"])
        for minutes in (3, 7):
            self.assertAlmostEqual(
                sum(changes[: 2 * minutes]), self._run(f"first_{minutes}", minutes, None)["pnl"]
            )
        self.assertAlmostEqual(periods["std"], statistics.stdev(changes))
        self.assertAlmostEqual(periods["total_std"], periods["std"] * math.sqrt(20))
        self.assertAlmostEqual(periods["t_stat"], sum(changes) / periods["total_std"])

    def test_periods_use_the_mark_after_the_last_packet_of_each_period(self) -> None:
        self._require_backend()
        # Aggregate samples at the end of each packet, after cycle metrics.
        # Starting inventory makes the change visible even without fills.
        mark = Aggregate(Midpoint(INSTRUMENT), mode="mean")
        strategy = replace(_strategy(500), pnl_mark_signal=mark)
        single = replace(
            _simulation(self.folder / "single", 1, 20),
            strategy=strategy,
            starting_positions={INSTRUMENT: 5_000},
        )
        first = (
            replace(
                single,
                end_ns=START_NS + 20_000_000_000,
                output=SimulationOutput(self.folder / "first"),
                pnl_period_s=None,
            )
            .run(REPO_ROOT)
            .summary
        )
        alone = single.run(REPO_ROOT).summary
        batch = StrategySimulationBatch(
            cases=[SimulationCase(name, strategy, SimulationOutput(self.folder / name)) for name in ("a", "b")],
            market_data_root=single.market_data_root,
            start_ns=single.start_ns,
            end_ns=single.end_ns,
            simulator=single.simulator,
            tick_sizes=single.tick_sizes,
            starting_positions=single.starting_positions,
            pnl_period_s=single.pnl_period_s,
        ).run(REPO_ROOT)
        for name, summary in {"alone": alone, **batch.summary["strategies"]}.items():
            with self.subTest(case=name):
                self.assertAlmostEqual(summary["pnl_periods"]["changes"][0], first["pnl"])
                self.assertEqual(summary["pnl_periods"], alone["pnl_periods"])

    def test_a_batch_gives_each_case_what_it_gives_alone(self) -> None:
        alone = self._run("alone", 10, 60)
        self.assertGreater(alone["pnl_periods"]["std"], 0)
        self.assertNotIn("t_stat", alone["pnl_periods"])  # Fewer than 20 periods.
        single = _simulation(self.folder / "single", 10, 60)
        batch = StrategySimulationBatch(
            cases=[
                SimulationCase("base", _strategy(), SimulationOutput(self.folder / "base")),
                SimulationCase("wide", _strategy(50), SimulationOutput(self.folder / "wide")),
            ],
            market_data_root=single.market_data_root,
            start_ns=single.start_ns,
            end_ns=single.end_ns,
            simulator=single.simulator,
            tick_sizes=single.tick_sizes,
            pnl_period_s=60,
        ).run(REPO_ROOT)
        cases = batch.summary["strategies"]
        self.assertEqual(cases["base"]["pnl_periods"], alone["pnl_periods"])
        wide = cases["wide"]["pnl_periods"]
        self.assertEqual(len(wide["changes"]), 10)
        self.assertAlmostEqual(sum(wide["changes"]), cases["wide"]["pnl"])


if __name__ == "__main__":
    unittest.main()
