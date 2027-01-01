"""A batch case must match its solo run byte for byte.

See "Does each batch case match its solo run?" in
docs/checklists/simulator-invariants.md.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import csv
from dataclasses import replace
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from typing import Any
import unittest

from monte.signals import (
    Accumulator,
    Aggregate,
    AggressorTradeImpulse,
    Constant,
    EMA,
    Expression,
    ExternalScalar,
    ImpliedApy,
    LinearCombination,
    Microprice,
    Midpoint,
    Now,
    PreviousPacket,
    Signal,
    TimeClock,
    TimeLag,
    TimeToExpiry,
)
from monte.strategy import (
    Aggressor,
    LatencyModel,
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
from tests.simulator_latency import receive_latency, venue_latency

SECOND = 1_000_000_000
KURU2 = "KURU2.MONUSDC"
COINBASE = "COINBASE.MONUSD"
BINANCE = "BINANCE.MONUSDTP"
BYBIT = "BYBIT.MONUSDT"


def strategy(
    valuation: Signal,
    instrument: str = KURU2,
    quantity: float = 2000,
    aggressor: bool = False,
    edge: float | Signal = 0.5,
    quoter: Mapping[str, Any] | None = None,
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
        else Quoter(
            **{"iterations_widen": 3, "prop_maintain": 0.1, **common, **(quoter or {})}
        )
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
    SCALARS_TRADED, SCALARS = "BYBIT.BTCUSDTP", "EXT_SYNTH.FAIR"

    def changed_by_batching(
        self,
        strategies: Mapping[str, Strategy],
        instruments: Sequence[str],
        latencies: Mapping[str, LatencyModel] | None = None,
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
                latency = (latencies or {}).get(name, receive_latency(50))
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
            cases,
            [COINBASE, KURU2],
            {"microprice": receive_latency(0), "lagged": receive_latency(400)},
        )
        self.assertEqual(changed, {})

    def test_cases_with_different_side_valuations_match_their_solo_runs(self) -> None:
        """Most cases sit out most packets here, each for its own reasons."""
        mid, micro = Midpoint(COINBASE), Microprice(COINBASE)
        below = Expression("s0 - 2 * abs(s0 - s1)", [mid, micro])
        above = Expression("s0 + 2 * abs(s0 - s1)", [mid, micro])
        # Each is invalid while the microprice is on the other side.
        rising = Expression("s0 / (s1 >= s0)", [mid, micro])
        falling = Expression("s0 / (s1 <= s0)", [mid, micro])
        policies: dict[str, tuple[Signal, dict[str, Any]]] = {
            "mid": (mid, {}),
            "micro": (micro, {}),
            "both": (mid, {"bid_valuation": below, "ask_valuation": above}),
            # These two read the same Signals, for opposite sides.
            "bid": (mid, {"bid_valuation": below}),
            "ask": (mid, {"ask_valuation": below}),
            "gated": (mid, {"bid_valuation": rising, "ask_valuation": falling}),
            "gated_main": (rising, {"bid_valuation": below, "ask_valuation": above}),
        }
        modes: dict[str, dict[str, Any]] = {
            "replace": {"price_change_mode": "cancel_and_submit"},
            "modify": {"price_change_mode": "modify", "post_only": True},
        }
        cases = {
            f"{policy}_{mode}": strategy(
                valuation, edge=3, quoter={"prop_maintain": 0.5, **sides, **settings}
            )
            for policy, (valuation, sides) in policies.items()
            for mode, settings in modes.items()
        }
        self.assertEqual(self.changed_by_batching(cases, [COINBASE, KURU2]), {})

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

    def test_cases_match_their_solo_runs_when_a_market_matures(self) -> None:
        """A Pendle market matures 20 seconds in. `lob` then sends nothing, and
        `amm` only an empty book. Neither stops a Quoter on another market,
        unless they price it."""
        traded = "BYBIT.BTCUSDTP"
        lob = "PENDLELOB.1.PT_AAA_27OCT2026_AAAAAA"
        amm = "PENDLE.1.PT_AAA_27OCT2026_AAAAAA"
        maturity = 1_793_059_200 * SECOND
        start, end = maturity - 20 * SECOND, maturity + 60 * SECOND
        init = start - 10 * SECOND

        def other(i: int) -> dict[str, Any]:
            return _book_snapshot([(79_000 + 20 * i, 1)], [(81_000 + 20 * i, 1)])

        def pendle(i: int) -> dict[str, Any]:
            bid = 0.98 + 0.0001 * (i % 7)
            return _book_snapshot([(bid, 1_000)], [(bid + 0.001, 1_000)])

        rows = {
            traded: [other(i) for i in range(91)],
            lob: [pendle(i) for i in range(30)],
            amm: [pendle(i) for i in range(30)] + [_book_snapshot([], [])] * 61,
        }
        external = {"archive_source": "external"}

        def case(valuation: Signal, *reads: str) -> Strategy:
            instruments = (traded, *reads)
            return strategy(
                valuation,
                traded,
                0.001,
                feed_settings={instrument: external for instrument in instruments},
                pnl_mark_signal={i: Midpoint(i) for i in instruments},
            )

        own = Midpoint(traded)
        cases = {
            "alone": case(own),
            "reads_lob": case(own, lob),
            "reads_amm": case(own, amm),
            "priced_by_lob": case(Expression("81000 * s0", [Midpoint(lob)]), lob),
            "priced_by_amm": case(Expression("81000 * s0", [Midpoint(amm)]), amm),
        }
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for instrument, payloads in rows.items():
                venue, symbol = instrument.split(".", 1)
                for day in ("2026/10/26", "2026/10/27"):
                    path = root / f"external/{venue}/{symbol}/default/{day}".lower()
                    packets = [
                        _canonical_row(at, venue, instrument, "default", i, [payload])
                        for i, payload in enumerate(payloads)
                        if (at := init + i * SECOND + 1) // (86_400 * SECOND)
                        == maturity // (86_400 * SECOND) - (day == "2026/10/26")
                    ]
                    first, last = (
                        (init, maturity)
                        if day == "2026/10/26"
                        else (maturity, end + SECOND)
                    )
                    _write_avro_ocf(path / f"{first}_{last}.avro", {}, packets)
            settings: dict[str, Any] = dict(
                market_data_root=root,
                start_ns=start,
                end_ns=end,
                init_ns=init,
                tick_sizes={traded: 0.1, lob: 0.0001, amm: 0.0001},
            )
            instruments = [traded, lob, amm]
            self.assertEqual(
                self.changed_by_batching(cases, instruments, **settings), {}
            )
            simulator = SimulatorConfig(traded, latency_model=receive_latency(50))
            StrategySimulationBatch(
                cases=[
                    SimulationCase(
                        name,
                        case,
                        SimulationOutput(root / name, {"actions"}),
                        simulator=simulator,
                    )
                    for name, case in cases.items()
                ],
                instruments=instruments,
                simulator=simulator,
                config_json=root / "simulation.json",
                **settings,
            ).run(self.REPO_ROOT)
            after = {}
            for name in cases:
                with (root / name / "actions.csv").open() as file:
                    after[name] = [
                        (row["timestamp"], row["action_type"], row["price"])
                        for row in csv.DictReader(file)
                        if int(row["timestamp"]) >= maturity
                    ]
        self.assertGreater(len(after["alone"]), 50)
        self.assertEqual(after["reads_lob"], after["alone"])
        self.assertEqual(after["reads_amm"], after["alone"])
        for name in ("priced_by_lob", "priced_by_amm"):
            actions = {(at, action) for at, action, _ in after[name]}
            self.assertEqual(actions, {(str(maturity), "cancel")}, name)

    def test_an_edge_that_moves_in_cleanup_wakes_a_case_that_sat_out(self) -> None:
        """The edge takes each Coinbase price once that packet is over, and
        nothing else the first case reads moves then. The peer reads the same
        feeds, so that both can sit out packets."""
        coinbase, own = Midpoint(COINBASE), Midpoint(KURU2)
        edge = Expression(
            "5 + 20000 * abs(s0 / s1 - 1)", [PreviousPacket(coinbase), Constant(0.0081)]
        )
        cases = {
            "edge": strategy(own, edge=edge),
            "peer": strategy(coinbase, edge=5),
        }
        self.assertEqual(self.changed_by_batching(cases, [COINBASE, KURU2]), {})

    def test_a_feed_only_the_run_lists_does_not_run_a_case(self) -> None:
        cases = {
            "lagged": strategy(TimeLag(Midpoint(COINBASE), 0.7)),
            "peer": strategy(Midpoint(COINBASE)),
        }
        changed = self.changed_by_batching(cases, [BINANCE, COINBASE, KURU2])
        self.assertEqual(changed, {})

    def test_a_peers_clock_does_not_run_a_case(self) -> None:
        midpoint = Midpoint(COINBASE)
        cases = {
            "lagged": strategy(TimeLag(midpoint, 0.7)),
            "peer": strategy(EMA(midpoint, TimeClock(0.1), Constant(5))),
        }
        changed = self.changed_by_batching(cases, [COINBASE, KURU2])
        self.assertEqual(changed, {})

    def test_a_peers_clock_does_not_change_an_edge(self) -> None:
        midpoint = Midpoint(COINBASE)
        moved = LinearCombination([1.0, -1.0], [midpoint, TimeLag(midpoint, 0.7)])
        edge = LinearCombination([1.0, 1e4], [Constant(5), moved])
        cases = {
            "edge": strategy(midpoint, edge=edge),
            "peer": strategy(EMA(midpoint, TimeClock(0.1), Constant(5))),
        }
        self.assertEqual(self.changed_by_batching(cases, [COINBASE, KURU2]), {})

    def test_signals_that_see_every_event_ignore_a_peers_events(self) -> None:
        """Each of these changes on events that change none of its inputs, so
        a peer's clock and feed would show in it."""
        midpoint = Midpoint(COINBASE)
        expiry_s = self.START_NS // SECOND + 20
        now_offset = Constant(-self.START_NS * 1e-15)

        def near(signal: Signal, weight: float) -> Signal:
            return LinearCombination([1.0, weight], [midpoint, signal])

        valuations = {
            "previous_packet": PreviousPacket(midpoint),
            "aggregate": Aggregate(TimeLag(midpoint, 0.7), "mean"),
            "accumulator": near(
                Accumulator(
                    AggressorTradeImpulse(COINBASE, "notional"), PreviousPacket(midpoint)
                ),
                1e-7,
            ),
            "now": LinearCombination([1.0, 1e-15, 1.0], [midpoint, Now(), now_offset]),
            "time_to_expiry": near(TimeToExpiry(expiry_s, "seconds"), 1e-6),
            "implied_apy": near(ImpliedApy(midpoint, expiry_s + 10_000_000), 1e-6),
        }
        cases = {name: strategy(valuation) for name, valuation in valuations.items()}
        cases["peer"] = strategy(EMA(Midpoint(BINANCE), TimeClock(0.1), Constant(5)))
        changed = self.changed_by_batching(cases, [BINANCE, COINBASE, KURU2])
        self.assertEqual(changed, {})

    def test_cases_on_different_timelines_match_their_solo_runs(self) -> None:
        """Venue time, lookahead and receive time each show the simulators
        packets the strategies have yet to see, on each case's own feeds."""
        ahead = replace(receive_latency(40), fill_delta_vs_md_ms=-40)
        latencies = {
            "venue": venue_latency(45, response_ms=5),
            "ahead": ahead,
            "receive": receive_latency(10),
        }
        cases = {
            "venue": strategy(TimeLag(Midpoint(COINBASE), 0.4), BYBIT),
            "ahead": strategy(TimeLag(Midpoint(BINANCE), 0.4), BYBIT),
            "receive": strategy(EMA(Midpoint(COINBASE), TimeClock(0.3), Constant(5)), BYBIT),
        }
        changed = self.changed_by_batching(
            cases, [BINANCE, BYBIT, COINBASE], latencies, tick_sizes={BYBIT: 0.00001}
        )
        self.assertEqual(changed, {})

    def test_a_peers_lookahead_does_not_extend_a_venue_time_case(self) -> None:
        """The peer's lookahead loads packets received after the run ends. Their
        venue times can be before it."""
        latencies = {
            "venue": venue_latency(45, response_ms=5),
            "ahead": replace(receive_latency(400), fill_delta_vs_md_ms=-400),
        }
        cases = {
            "venue": strategy(Microprice(BYBIT), BYBIT),
            "ahead": strategy(Midpoint(BYBIT), BYBIT),
        }
        changed = self.changed_by_batching(
            cases, [BYBIT], latencies, tick_sizes={BYBIT: 0.00001}
        )
        self.assertEqual(changed, {})

    def test_a_silent_feed_holds_only_the_cases_that_read_it(self) -> None:
        def silent_after(instrument: str, seconds: float) -> dict[str, Any]:
            return {"feed_settings": {instrument: {"max_feed_silence_seconds": seconds}}}

        cases = {
            "coinbase": strategy(Midpoint(COINBASE), **silent_after(COINBASE, 0.5)),
            "binance": strategy(TimeLag(Midpoint(BINANCE), 0.7), **silent_after(BINANCE, 1)),
        }
        changed = self.changed_by_batching(cases, [BINANCE, COINBASE, KURU2])
        self.assertEqual(changed, {})

    def changed_with_scalars(
        self, peer: Signal, fair: Signal, key: str = "fair"
    ) -> dict[str, list[str]]:
        """Batch a case that values with `fair` and a `peer`, over a feed that
        publishes the scalar `key` every second, but no book until 20 seconds
        into the run."""
        traded = self.SCALARS_TRADED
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
                self.SCALARS,
                [
                    (
                        init + i * SECOND + 7,
                        [_scalar_update(key, 80_000.0 + i % 3)]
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
            return self.changed_by_batching(
                {"scalar": strategy(fair, **settings), "peer": strategy(peer, **settings)},
                [traded, self.SCALARS],
                market_data_root=root,
                start_ns=start,
                end_ns=end,
                init_ns=init,
                tick_sizes={traded: 0.1, self.SCALARS: 0.1},
            )

    def test_a_peers_book_subscription_does_not_delay_a_scalar_feed(self) -> None:
        changed = self.changed_with_scalars(
            peer=Midpoint(self.SCALARS), fair=ExternalScalar(self.SCALARS, "fair")
        )
        self.assertEqual(changed, {})

    def test_a_scalar_key_may_match_the_id_of_a_copied_signal(self) -> None:
        """A peer's clock gives `Now` a copy per group, with its own ID. A
        scalar whose key is the original ID still reads that key."""
        key = Now().id
        fair = ExternalScalar(self.SCALARS, key)
        valuation = LinearCombination([1.0, 1e-15], [fair, Now()])
        average = EMA(fair, TimeClock(1), Constant(5))
        peer = LinearCombination([1.0, 1e-15], [average, Now()])
        self.assertEqual(self.changed_with_scalars(peer, valuation, key), {})

    def test_a_peers_scalar_does_not_seed_a_feed_whose_book_is_needed(self) -> None:
        """The case reads only trades from the feed, through a signal that
        subscribes to neither its book nor its scalars, and waits for its book."""
        changed = self.changed_with_scalars(
            peer=ExternalScalar(self.SCALARS, "fair"),
            fair=LinearCombination(
                [1.0, 1e-9],
                [Midpoint(self.SCALARS_TRADED), AggressorTradeImpulse(self.SCALARS, "notional")],
            ),
        )
        self.assertEqual(changed, {})


if __name__ == "__main__":
    unittest.main()
