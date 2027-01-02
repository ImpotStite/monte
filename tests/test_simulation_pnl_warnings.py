"""Warnings that a simulation's `pnl` leaves something out or rests on an old price."""

from __future__ import annotations

import json
import shutil
import unittest
import warnings
from pathlib import Path
from tempfile import TemporaryDirectory

from monte.signals import Constant, Microprice
from monte.strategy import (
    Aggressor,
    ConstantReceive,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
)
from monte.strategy.simulation import run_strategy_simulation_binary
from tests.fixtures.market_data.external.generate_synthetic import (
    _book_snapshot,
    _canonical_row,
    _write_avro_ocf,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES = REPO_ROOT / "tests/fixtures"
PREFIX = "MONTE_SIM_WARNING: "
PT = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"
YT = "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"
SECOND = 1_000_000_000


@unittest.skipUnless(shutil.which("cargo"), "cargo is required to run the Rust simulation backend")
class SimulationPnlWarningTests(unittest.TestCase):
    def _hold(self, root: Path, held: dict[str, float], **settings: object) -> StrategySimulation:
        """Three minutes of the recorded sUSDe market. The Actor never trades."""
        start_ns = 1_793_307_600 * SECOND
        idle = Aggressor(
            valuation=Constant(0.98),
            instrument=PT,
            quantity=1,
            iterations_max=1,
            baseline_edge_bps=9000,
            prop_skew_entry=0,
            prop_skew_exit=0,
        )
        marks = {id: Microprice(id, exclude_own_orders=True) for id in (PT, YT)}
        return StrategySimulation(
            strategy=Strategy(
                actors=[idle],
                pnl_mark_signal=marks,
                pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
            ),
            market_data_root=FIXTURES / "market_data",
            start_ns=start_ns,
            end_ns=start_ns + 180 * SECOND,
            output=SimulationOutput(root),
            simulator=SimulatorConfig(
                PT, ConstantReceive(alo_submit_ms=10, non_alo_submit_ms=10, cancel_ms=10)
            ),
            instruments=[PT, YT],
            tick_sizes={PT: 0.000001},
            starting_positions=held,
            **settings,
        )

    def _run(self, simulation: StrategySimulation | StrategySimulationBatch) -> tuple[dict, list[str]]:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = simulation.run(REPO_ROOT)
        return result.summary, [str(w.message) for w in caught if w.category is UserWarning]

    def test_yt_held_without_its_interest_warns(self) -> None:
        for held, include_yield, warns in [
            ({YT: 1000}, False, True),
            ({YT: -1000}, False, True),
            ({YT: 1000}, True, False),
            ({PT: 1000}, False, False),
        ]:
            with self.subTest(held=held, include_yield=include_yield), TemporaryDirectory() as tmp:
                _, messages = self._run(self._hold(Path(tmp), held, include_yield=include_yield))
                self.assertEqual(len(messages), int(warns), messages)
                if warns:
                    self.assertIn(f"pnl leaves out the interest on {YT}, so", messages[0])
                    self.assertIn("include_yield=True", messages[0])

    def test_a_batch_warns_once_and_names_the_cases_that_held_the_yt(self) -> None:
        with TemporaryDirectory() as tmp:
            single = self._hold(Path(tmp), {})
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(
                        name,
                        single.strategy,
                        SimulationOutput(Path(tmp) / name),
                        starting_positions=held,
                    )
                    for name, held in {"flat": {}, "long": {YT: 5}, "pt": {PT: 5}, "short": {YT: -5}}.items()
                ],
                market_data_root=single.market_data_root,
                start_ns=single.start_ns,
                end_ns=single.end_ns,
                simulator=single.simulator,
                instruments=[PT, YT],
                tick_sizes=single.tick_sizes,
            )
            _, messages = self._run(batch)
        self.assertEqual(len(messages), 1, messages)
        self.assertIn(f"{YT} in strategy cases long, short, so", messages[0])

    def test_a_position_marked_to_a_book_left_with_one_side_warns(self) -> None:
        """Bids only, from two seconds in. The position keeps the last price
        that had both sides, in a batch as alone."""
        instrument = "BYBIT.BTCUSDTP"
        fixture = FIXTURES / "simulations/bybit_btcusdtp_venue_time_2026-10-26_023020_023120"
        base = json.loads((fixture / "simulation.json").read_text())
        strategy = json.loads((fixture / "strategy.json").read_text())
        strategy["feed_settings"] = {instrument: {"archive_source": "external"}}
        # Too far from the market to fill.
        strategy["actors"][0]["baseline_edge_bps"] = 5000
        init, start = base["init_ns"], base["start_ns"]
        end = start + 5 * SECOND

        def run(asks_return: bool, positions: list[float]) -> tuple[list[dict], list[str]]:
            books = [(init + 1, 79999, True), (start + SECOND, 80999, True), (start + 2 * SECOND, 70999, False)]
            books.append((start + 3 * SECOND, 70999, asks_return))
            rows = [
                _canonical_row(
                    at, "BYBIT", instrument, "default", seq,
                    [_book_snapshot([(bid, 1)], [(bid + 2, 1)] if two_sided else [])],
                )
                for seq, (at, bid, two_sided) in enumerate(books)
            ]
            with TemporaryDirectory() as tmp:
                root = Path(tmp)
                _write_avro_ocf(
                    root / f"external/bybit/btcusdtp/default/2026/10/26/{init}_{end}.avro", {}, rows
                )
                (root / "strategy.json").write_text(json.dumps(strategy))
                config = {k: v for k, v in base.items() if k not in ("output", "strategy_path")}
                config.update(market_data_root=tmp, end_ns=end, strategy_cases=[
                    {
                        "name": f"case{i}",
                        "strategy_path": "strategy.json",
                        "output": {},
                        "starting_positions": {instrument: position},
                    }
                    for i, position in enumerate(positions)
                ])
                path = root / "simulation.json"
                path.write_text(json.dumps(config))
                result = run_strategy_simulation_binary(path, REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)
            summary = json.loads(result.stdout)
            found = [line.removeprefix(PREFIX) for line in result.stderr.splitlines() if line.startswith(PREFIX)]
            return list(summary["strategies"].values()) if "strategies" in summary else [summary], found

        for positions, where in [([0.001], ""), ([0.0, 0.001], " in strategy case case1")]:
            with self.subTest(positions=positions):
                summaries, messages = run(False, positions)
                mark = summaries[-1]["instr_stats"][instrument]["ending_mark_price"]
                self.assertEqual(mark, 81000)
                self.assertNotIn("one_sided_marks", summaries[-1])
                [message] = [m for m in messages if "PnL mark" in m]
                self.assertTrue(
                    message.startswith(
                        f"{instrument}'s PnL mark was invalid at the end of the run{where}, "
                        f"with orders on only one side of the {instrument} book"
                    ),
                    message,
                )
                # Nothing to warn about once the asks are back.
                summaries, messages = run(True, positions)
                mark = summaries[-1]["instr_stats"][instrument]["ending_mark_price"]
                self.assertEqual(mark, 71000)
                self.assertFalse([m for m in messages if "PnL mark" in m])
        # Nor without a position.
        self.assertFalse([m for m in run(False, [0.0])[1] if "PnL mark" in m])


if __name__ == "__main__":
    unittest.main()
