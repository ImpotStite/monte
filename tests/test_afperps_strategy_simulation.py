"""End-to-end Python strategy simulation tests on the live mainnet `AFPERPS.BTCUSDCP` fixture.

Exercises `Quoter` + `Microprice(..., exclude_own_orders=True)` against the
recorded `AFPERPS.BTCUSDCP` order-by-order book (`OrderByOrder` queue model,
default `-0.5` bps maker / `4.5` bps taker fees, and market-definition size
rules from the Avro segment header).
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

from monte.signals import Microprice
from monte.strategy import (
    Quoter,
    SIMULATION_CSVS,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
)
from monte.strategy.simulation import run_strategy_simulation_binary
from tests.simulator_latency import receive_latency

REPO_ROOT = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO_ROOT / "tests" / "fixtures" / "market_data"
INSTRUMENT = "AFPERPS.BTCUSDCP"

# Matches the live mainnet AFPERPS.BTCUSDCP fixture (2026-12-11T05:14:01Z..05:14:59Z).
START_NS = 1_796_966_041_000_000_000
END_NS = 1_796_966_099_000_000_000


def _build_strategy(*, post_only: bool, baseline_edge_bps: float) -> Strategy:
    mark = Microprice(INSTRUMENT, exclude_own_orders=True)
    return Strategy(
        actors=[
            Quoter(
                instrument=INSTRUMENT,
                valuation=mark,
                quantity=0.005,
                iterations_widen=4,
                iterations_max=6,
                baseline_edge_bps=baseline_edge_bps,
                prop_skew_entry=0.1,
                prop_skew_exit=0.0,
                prop_maintain=0.1,
                price_change_mode="cancel_and_submit",
                post_only=post_only,
            )
        ],
        pnl_mark_signal=mark,
        pnl_monitor_params={
            "drawdown_reduce": 5000,
            "drawdown_shutdown": 10000,
            "pnl_mark_resume_delay_seconds": 0,
        },
    )


def _run_simulation(
    case_dir: Path,
    cargo: str,
    *,
    post_only: bool,
    baseline_edge_bps: float,
    submit_latency_ms: int = 250,
    cancel_latency_ms: int = 250,
):
    output = SimulationOutput(case_dir, SIMULATION_CSVS)
    output.prepare()
    simulation = StrategySimulation(
        strategy=_build_strategy(
            post_only=post_only,
            baseline_edge_bps=baseline_edge_bps,
        ),
        market_data_root=MARKET_DATA_ROOT,
        start_ns=START_NS,
        end_ns=END_NS,
        output=output,
        simulator=SimulatorConfig(
            instrument=INSTRUMENT,
            latency_model=receive_latency(submit_latency_ms, cancel_latency_ms),
        ),
        instruments=[INSTRUMENT],
        default_tick_size=0.001,
        tick_sizes={INSTRUMENT: 0.001},
    )
    simulation.strategy_json_path.write_text(
        simulation.strategy.to_json(),
        encoding="utf-8",
    )
    config_path = case_dir / "simulation.json"
    config_path.write_text(
        json.dumps(simulation.to_dict(), indent=2),
        encoding="utf-8",
    )
    completed = run_strategy_simulation_binary(config_path, REPO_ROOT, cargo=cargo)
    return completed, output


class AfperpsStrategySimulationTests(unittest.TestCase):
    def test_quoter_order_by_order_simulation_on_live_fixture(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            # Passive post-only quoter tracks the live book and cancels/submits cleanly.
            completed_po, output_po = _run_simulation(
                root / "post_only",
                cargo,
                post_only=True,
                baseline_edge_bps=1.0,
            )
            self.assertEqual(
                completed_po.returncode,
                0,
                f"post-only AFPERPS simulation failed:\nstderr:\n{completed_po.stderr}",
            )
            summary_po = json.loads(completed_po.stdout)
            self.assertEqual(
                json.loads(output_po.summary_json.read_text(encoding="utf-8")),
                summary_po,
            )
            stats_po = summary_po["instr_stats"][INSTRUMENT]
            self.assertGreater(stats_po["num_submit_attempts"], 0)
            self.assertGreater(stats_po["num_submit_successes"], 0)
            self.assertEqual(stats_po["aggr_volume"], 0.0)
            self.assertGreater(stats_po["ending_mark_price"], 0.0)

            # Tight non-post-only quoter exercises fills, default AFPERPS fees
            # (-0.5 / 4.5 bps), and exact mark-to-market PnL accounting.
            completed_aggr, output_aggr = _run_simulation(
                root / "crossing",
                cargo,
                post_only=False,
                baseline_edge_bps=0.0,
            )
            self.assertEqual(
                completed_aggr.returncode,
                0,
                f"crossing AFPERPS simulation failed:\nstderr:\n{completed_aggr.stderr}",
            )
            summary_aggr = json.loads(completed_aggr.stdout)
            stats_aggr = summary_aggr["instr_stats"][INSTRUMENT]
            self.assertGreater(stats_aggr["num_fills"], 0)
            self.assertGreater(stats_aggr["volume"], 0.0)
            self.assertAlmostEqual(
                stats_aggr["pass_volume"] + stats_aggr["aggr_volume"],
                stats_aggr["volume"],
                places=9,
            )
            mark_value = stats_aggr["ending_position"] * stats_aggr["ending_mark_price"]
            self.assertAlmostEqual(
                summary_aggr["pnl"],
                summary_aggr["closed_usd"] + mark_value,
                places=6,
            )
            with (root / "crossing" / "fills.csv").open() as handle:
                fills = list(csv.DictReader(handle))
            self.assertEqual(len(fills), stats_aggr["num_fills"])


if __name__ == "__main__":
    unittest.main()
