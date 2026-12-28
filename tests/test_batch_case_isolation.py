"""A batch case must match its solo run byte for byte.

See "Does each batch case match its solo run?" in
docs/checklists/simulator-invariants.md.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import csv
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from typing import Any
import unittest

from monte.signals import (
    Constant,
    EMA,
    ExternalScalar,
    Microprice,
    Midpoint,
    PreviousPacket,
    Signal,
    TimeClock,
    TimeLag,
)
from monte.strategy import (
    Aggressor,
    Quoter,
    SIMULATION_CSVS,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulationBatch,
    TradingHours,
)
from tests.fixtures.market_data.external.generate_synthetic import (
    _book_snapshot,
    _canonical_row,
    _scalar_update,
    _write_avro_ocf,
)
from tests.simulator_latency import receive_latency

SECOND = 1_000_000_000
KURU2 = "KURU2.MONUSDC"
COINBASE = "COINBASE.MONUSD"
BINANCE = "BINANCE.MONUSDTP"


def strategy(
    valuation: Signal,
    instrument: str = KURU2,
    quantity: float = 2000,
    aggressor: bool = False,
    edge: float | Signal = 0.5,
    **settings: Any,
) -> Strategy:
    common: dict[str, Any] = dict(
        valuation=valuation,
        instrument=instrument,
        quantity=quantity,
        iterations_max=3,
        baseline_edge_bps=edge,
        prop_skew_entry=0.1,
        prop_skew_exit=0.1,
    )
    actor = (
        Aggressor(**common)
        if aggressor
        else Quoter(iterations_widen=3, prop_maintain=0.1, **common)
    )
    return Strategy(
        actors=[actor],
        pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
        **settings,
    )


@unittest.skipUnless(shutil.which("cargo"), "cargo is required to run the simulator")
class BatchCaseIsolationTest(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    START_NS = 1_796_396_400_000_000_000

    def changed_by_batching(
        self,
        strategies: Mapping[str, Strategy],
        instruments: Sequence[str],
        latency_ms: Mapping[str, int] | None = None,
        **settings: Any,
    ) -> dict[str, list[str]]:
        """The output files that differ between each case's solo run and one
        batch of them all, by case. A failed run raises."""
        run_settings: dict[str, Any] = {
            "market_data_root": self.REPO_ROOT / "tests/fixtures/market_data",
            "start_ns": self.START_NS,
            "end_ns": self.START_NS + 30 * SECOND,
            "tick_sizes": {KURU2: 0.000001},
            **settings,
        }

        def run(root: Path, names: Sequence[str]) -> dict[str, dict[str, bytes]]:
            cases = []
            for name in names:
                traded = strategies[name].actors[0].instrument
                latency = receive_latency((latency_ms or {}).get(name, 50))
                cases.append(
                    SimulationCase(
                        name,
                        strategies[name],
                        SimulationOutput(root / name, SIMULATION_CSVS),
                        simulator=SimulatorConfig(traded, latency_model=latency),
                    )
                )
            StrategySimulationBatch(
                cases=cases,
                instruments=instruments,
                simulator=cases[0].simulator,
                include_markouts=True,
                config_json=root / "simulation.json",
                **run_settings,
            ).run(self.REPO_ROOT)
            files = [*(f"{csv}.csv" for csv in SIMULATION_CSVS), "summary.json"]
            return {
                name: {file: (root / name / file).read_bytes() for file in files}
                for name in names
            }

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            batch = run(root / "batch", list(strategies))
            changed = {}
            for name in strategies:
                solo = run(root / "solo" / name, [name])[name]
                self.assertGreater(
                    len(solo["actions.csv"].splitlines()), 1, f"{name} never traded"
                )
                files = [file for file in solo if solo[file] != batch[name][file]]
                if files:
                    changed[name] = files
            return changed

    def test_cases_reading_the_same_feeds_match_their_solo_runs(self) -> None:
        midpoint = Midpoint(COINBASE)
        cases = {
            "midpoint": strategy(midpoint),
            "microprice": strategy(Microprice(COINBASE), pnl_mark_signal=midpoint),
            "lagged": strategy(TimeLag(midpoint, 0.7)),
            "aggressor": strategy(TimeLag(midpoint, 3), aggressor=True),
            "hours": strategy(
                midpoint,
                trading_hours=TradingHours("America/New_York", "10:00:10", "10:00:20"),
            ),
        }
        changed = self.changed_by_batching(
            cases, [COINBASE, KURU2], latency_ms={"microprice": 0, "lagged": 400}
        )
        self.assertEqual(changed, {})

    def test_cases_with_the_same_clock_match_their_solo_runs(self) -> None:
        average = EMA(Midpoint(COINBASE), TimeClock(0.3), Constant(5))
        cases = {
            "average": strategy(average),
            "lagged": strategy(TimeLag(average, 0.7)),
        }
        self.assertEqual(self.changed_by_batching(cases, [COINBASE, KURU2]), {})

    def test_an_edge_that_changes_in_cleanup_reprices_a_quiet_batch(self) -> None:
        """Only the edge moves, 15 seconds in, so nothing else can wake the
        Quoter or end the state that lets the batch skip packets."""
        traded, scalars = "BYBIT.BTCUSDTP", "EXT_SYNTH.FAIR"
        start = 1_792_981_820 * SECOND
        init, end = start - 10 * SECOND, start + 30 * SECOND
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for instrument, payload in (
                (traded, lambda i: _book_snapshot([(79_000, 1)], [(81_000, 1)])),
                (scalars, lambda i: _scalar_update("edge", 2.0 if i < 25 else 10.0)),
            ):
                venue, symbol = instrument.split(".")
                day = root / f"external/{venue}/{symbol}/default/2026/10/26".lower()
                rows = [
                    _canonical_row(
                        init + i * SECOND + 1, venue, instrument, "default", i, [payload(i)]
                    )
                    for i in range(41)
                ]
                _write_avro_ocf(day / f"{init}_{end + SECOND}.avro", {}, rows)

            def case(edge: float | Signal) -> Strategy:
                return strategy(
                    Constant(80_000),
                    traded,
                    0.001,
                    edge=edge,
                    feed_settings={traded: {"archive_source": "external"}},
                )

            cases = {
                "signal": case(PreviousPacket(ExternalScalar(scalars, "edge"))),
                "fixed": case(2),
            }
            settings: dict[str, Any] = dict(
                market_data_root=root,
                start_ns=start,
                end_ns=end,
                init_ns=init,
                tick_sizes={traded: 0.1, scalars: 0.1},
            )
            self.assertEqual(
                self.changed_by_batching(cases, [traded, scalars], **settings), {}
            )
            output = SimulationOutput(root / "out", {"actions"})
            peer = SimulationOutput(root / "peer", {"actions"})
            simulator = SimulatorConfig(traded, latency_model=receive_latency(50))
            StrategySimulationBatch(
                cases=[
                    SimulationCase("signal", cases["signal"], output, simulator=simulator),
                    SimulationCase("fixed", cases["fixed"], peer, simulator=simulator),
                ],
                instruments=[traded, scalars],
                simulator=simulator,
                config_json=root / "simulation.json",
                **settings,
            ).run(self.REPO_ROOT)
            with (root / "out/actions.csv").open() as file:
                rows = list(csv.DictReader(file))
        prices = [float(row["price"]) for row in rows if row["action_type"] == "submit"]
        self.assertEqual(prices, [79_984, 80_016, 79_920, 80_080], rows)

    # The tests below record known violations, so that a fix has to update
    # them: change assertIn to assertEqual(changed, {}), and remove the row
    # from the table in docs/checklists/simulator-invariants.md.

    def test_known_violation_an_unread_feed_runs_every_case(self) -> None:
        cases = {
            "lagged": strategy(TimeLag(Midpoint(COINBASE), 0.7)),
            "peer": strategy(Midpoint(COINBASE)),
        }
        changed = self.changed_by_batching(cases, [BINANCE, COINBASE, KURU2])
        self.assertIn("actions.csv", changed.get("lagged", []))

    def test_known_violation_a_peers_clock_runs_every_case(self) -> None:
        midpoint = Midpoint(COINBASE)
        cases = {
            "lagged": strategy(TimeLag(midpoint, 0.7)),
            "peer": strategy(EMA(midpoint, TimeClock(0.1), Constant(5))),
        }
        changed = self.changed_by_batching(cases, [COINBASE, KURU2])
        self.assertIn("actions.csv", changed.get("lagged", []))

    def test_known_violation_a_peers_book_subscription_delays_a_scalar_feed(self) -> None:
        """The feed publishes a scalar every second, but no book until 20
        seconds into the run."""
        traded, scalars = "BYBIT.BTCUSDTP", "EXT_SYNTH.FAIR"
        start = 1_792_981_820 * SECOND
        init, end = start - 10 * SECOND, start + 30 * SECOND

        def book(bid: float) -> dict[str, Any]:
            return _book_snapshot([(bid, 1)], [(bid + 2, 1)])

        def write(root: Path, instrument: str, updates: list[tuple[int, list]]) -> None:
            venue, symbol = instrument.split(".")
            day = root / f"external/{venue}/{symbol}/default/2026/10/26".lower()
            rows = [
                _canonical_row(timestamp, venue, instrument, "default", seq, payload)
                for seq, (timestamp, payload) in enumerate(updates)
            ]
            _write_avro_ocf(day / f"{init}_{end + SECOND}.avro", {}, rows)

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write(
                root,
                traded,
                [(init + i * SECOND // 2 + 1, [book(79_999 - i % 2)]) for i in range(81)],
            )
            write(
                root,
                scalars,
                [
                    (
                        init + i * SECOND + 7,
                        [_scalar_update("fair", 80_000.0 + i % 3)]
                        + ([book(79_999)] if i == 30 else []),
                    )
                    for i in range(41)
                ],
            )
            settings: dict[str, Any] = dict(
                instrument=traded,
                quantity=0.001,
                feed_settings={traded: {"archive_source": "external"}},
            )
            changed = self.changed_by_batching(
                {
                    "scalar": strategy(ExternalScalar(scalars, "fair"), **settings),
                    "peer": strategy(Midpoint(scalars), **settings),
                },
                [traded, scalars],
                market_data_root=root,
                start_ns=start,
                end_ns=end,
                init_ns=init,
                tick_sizes={traded: 0.1, scalars: 0.1},
            )
        self.assertIn("actions.csv", changed.get("scalar", []))


if __name__ == "__main__":
    unittest.main()
