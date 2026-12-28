#!/usr/bin/env python3
"""Check on random strategies that a batch gives each case its solo result.

Each seed builds a batch of two to four random strategies, simulates them
together and then one at a time, and compares each case's summary and CSVs byte
for byte. See "Does each batch case match its solo run?" in
docs/checklists/simulator-invariants.md.

    python3 scripts/simulation/fuzz_batch_isolation.py                # 40 batches
    python3 scripts/simulation/fuzz_batch_isolation.py --seed 1000 --batches 200
    python3 scripts/simulation/fuzz_batch_isolation.py --seed 1017 --batches 1 --verbose

A seed always gives the same batch, so the last form repeats one that failed.
Half the seeds replay the checked-in recordings of real venues. The other half
replay feeds made up from the seed, whose books start late and pause while their
scalars and trades continue, as few recordings do.

Each case ends up as one of:

- match: every file is the same. `idle` counts those that placed no order,
  which show little.
- refused: the batch would not run these cases together, which is allowed.
- DIFF: some file differs. This is a bug.
- ERROR: a run failed for another reason.

Exits with 1 after any DIFF or ERROR, or if no case that traded matched.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from itertools import zip_longest
import json
import os
from pathlib import Path
import random
import subprocess
import sys
from tempfile import TemporaryDirectory
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO_ROOT / "src"), str(REPO_ROOT)]

from monte import signals as s  # noqa: E402
from monte._cargo import (  # noqa: E402
    STRATEGY_SIMULATION_BINARY_ENV,
    cargo_profile_args,
    cargo_target_args,
)
from monte.strategy import (  # noqa: E402
    SIMULATION_CSVS,
    Aggressor,
    LatencyModel,
    Quoter,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulationBatch,
    TradingHours,
)
from tests.fixtures.market_data.external.generate_synthetic import (  # noqa: E402
    _book_snapshot,
    _canonical_row,
    _scalar_update,
    _trade_update,
    _write_avro_ocf,
)
from tests.simulator_latency import receive_latency, venue_latency  # noqa: E402

SECOND = 1_000_000_000
# What the simulator says when it will not run some cases in one batch.
REFUSAL = "run them in separate batches"
# The second key is spelled like the ID of a signal that a batch copies.
SCALAR_KEYS = ("fair", s.Now().id)


@dataclass(frozen=True)
class Market:
    """The feeds a batch replays."""

    root: Path
    start_ns: int
    # Instruments an Actor may trade, with the quantity it quotes.
    traded: Mapping[str, float]
    references: Sequence[str]
    tick_sizes: Mapping[str, float]
    # Feeds that publish `SCALAR_KEYS`.
    scalars: Sequence[str] = ()
    feed_settings: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)

    @property
    def instruments(self) -> list[str]:
        return sorted({*self.traded, *self.references})


@dataclass(frozen=True)
class Case:
    """A random strategy, with what to print about it."""

    strategy: Strategy
    simulators: Sequence[SimulatorConfig]
    label: str


# --- Market data ---


def recorded_market() -> Market:
    level = {"BYBIT.MONUSDT": 2000.0, "BYBIT.MONUSDTP": 2000.0}
    return Market(
        root=REPO_ROOT / "tests/fixtures/market_data",
        start_ns=1_796_396_400 * SECOND,
        traded={"KURU2.MONUSDC": 2000.0, **level},
        references=["COINBASE.MONUSD", "BINANCE.MONUSDTP", *level, "KURU2.MONUSDC"],
        tick_sizes={"KURU2.MONUSDC": 1e-6, **dict.fromkeys(level, 1e-5)},
    )


def synthetic_market(rng: random.Random, root: Path, seconds: int) -> Market:
    """One traded feed, one external feed and one from a venue where only a
    book update shows that the feed is current."""
    traded = "BYBIT.BTCUSDTP"
    book_timed = rng.choice(
        ["ASTER.BTCUSDTP", "BULLET.BTCUSDP", "GUM.BTCUSDP", "KALSHI.BTCUSDP"]
    )
    references = ["EXT_SYNTH.FAIR", book_timed]
    start_ns = 1_792_981_820 * SECOND
    init_ns, end_ns = start_ns - 10 * SECOND, start_ns + seconds * SECOND

    def times(start: float, every: float) -> list[int]:
        """Nanoseconds from the first record, `every` seconds or so apart."""
        at, result = start, []
        while at < seconds + 10:
            result.append(int(at * SECOND) + rng.randrange(1000))
            at += every * rng.uniform(0.5, 1.5)
        return result

    def record(instrument: str, updates: list[tuple[int, list[dict[str, Any]]]]) -> None:
        venue, symbol = instrument.split(".")
        rows = [
            _canonical_row(init_ns + at, venue, instrument, "default", seq, payload)
            for seq, (at, payload) in enumerate(sorted(updates, key=lambda update: update[0]))
        ]
        folder = root / f"external/{venue}/{symbol}/default/2026/10/26".lower()
        _write_avro_ocf(folder / f"{init_ns}_{end_ns + SECOND}.avro", {}, rows)

    def price() -> float:
        return 80_000 + rng.randrange(-40, 41) / 2

    def books(at: Sequence[int]) -> list[tuple[int, list[dict[str, Any]]]]:
        bids = [(ns, price()) for ns in at]
        return [(ns, [_book_snapshot([(bid, 1)], [(bid + 1, 1)])]) for ns, bid in bids]

    def trades(at: Sequence[int]) -> list[tuple[int, list[dict[str, Any]]]]:
        return [(ns, [_trade_update(rng.choice(["Buy", "Sell"]), price(), 0.01)]) for ns in at]

    record(traded, books(times(0, 0.3)) + trades(times(0.1, 0.5)))
    for instrument in references:
        first_book = rng.choice([0, 5, 15, 25])
        pause = rng.uniform(first_book, seconds + 10)
        book_times = [
            ns
            for ns in times(first_book, rng.choice([0.3, 1]))
            if not pause <= ns / SECOND <= pause + 8
        ]
        scalars = [
            (ns, [_scalar_update(key, price()) for key in SCALAR_KEYS])
            for ns in times(0.2, rng.choice([0.4, 1]))
        ]
        record(instrument, books(book_times) + scalars + trades(times(0.4, 1)))
    return Market(
        root=root,
        start_ns=start_ns,
        traded={traded: 0.001},
        references=[*references, traded],
        tick_sizes=dict.fromkeys([traded, *references], 0.1),
        scalars=references,
        feed_settings={x: {"archive_source": "external"} for x in (traded, book_timed)},
    )


# --- Strategies ---


def random_valuation(
    rng: random.Random, market: Market, traded: str, bookless: str | None
) -> tuple[s.Signal, str]:
    """A valuation near the traded price, and what it is. With `bookless`, it
    reads that feed's scalars or trades, but not its book."""
    reference = bookless or rng.choice(market.references)
    only_trades = bookless is not None and rng.random() < 0.5
    price: s.Signal = s.Midpoint(reference)
    source = "book"
    if only_trades:
        source = "trades"
    elif bookless or (reference in market.scalars and rng.random() < 0.5):
        source = rng.choice(SCALAR_KEYS)
        price = s.ExternalScalar(reference, source)
    clock = s.TimeClock(rng.choice([0.3, 1]))
    lag = s.TimeLag(price, rng.choice([0.4, 0.7, 3]))
    own = s.Midpoint(traded)
    start_s = market.start_ns // SECOND

    def near(base: s.Signal, weight: float, signal: s.Signal) -> s.Signal:
        return s.LinearCombination([1.0, weight], [base, signal])

    def with_now(base: s.Signal) -> s.Signal:
        offset = s.Constant(-market.start_ns * 1e-15)
        return s.LinearCombination([1.0, 1e-15, 1.0], [base, s.Now(), offset])

    # An implied APY needs a price below 1.
    discount = s.LinearCombination([1e-5], [price])
    buys = s.AggressorTradeImpulse(reference, "notional")
    choices: dict[str, s.Signal] = {
        "price": price,
        "microprice": s.Microprice(reference),
        "mixed": s.LinearCombination([0.5, 0.5], [price, own]),
        "lag": lag,
        "previous_packet": s.PreviousPacket(price),
        "lagged_previous_packet": s.TimeLag(s.PreviousPacket(price), 0.4),
        "ema": s.EMA(price, clock, s.Constant(5)),
        "mean": s.Aggregate(price, "mean"),
        "mean_on_clock": s.Aggregate(price, "mean", clock),
        "last_lag": s.Aggregate(lag, "last"),
        "now": with_now(price),
        "expiry": near(price, 1e-6, s.TimeToExpiry(start_s + 40, "seconds")),
        "implied_apy": near(price, 1e-6, s.ImpliedApy(discount, start_s + 10**7)),
        "realized_apy": near(
            price,
            1e-4,
            s.RealizedApy(s.LinearCombination([1e-3, 1.0], [price, s.Constant(1.0)]), 20, 0.7),
        ),
        "packets": near(price, 1e-7, s.MarketDataCounter(reference, "packets")),
        "passive_ofi": near(price, 1e-8, s.PassiveOFIImpulse(reference)),
        "covariance": near(
            price, 1e-5, s.EWCovariance(lag, own, s.TimeClock(0.3), half_life_s=10.0)
        ),
        "trades_on_clock": near(price, 1e-7, s.Accumulator(buys, clock)),
        "trades_on_packet": near(price, 1e-7, s.Accumulator(buys, s.PreviousPacket(price))),
        # Reads the reference's trades but neither its book nor its scalars.
        "only_trades": near(own, 1e-7, buys),
    }
    if only_trades:
        kind = "only_trades"
    else:
        # These read more of a feed than its scalars.
        reads_more = {"microprice", "packets", "passive_ofi", "only_trades"}
        kind = rng.choice(sorted(choices.keys() - (reads_more if bookless else set())))
    valuation = choices[kind]
    if source == s.Now().id and kind != "now":
        # Config validation takes the key for a reference to this signal.
        valuation = with_now(valuation)
    return valuation, f"{kind}({reference} {source})"


def random_edge(rng: random.Random, market: Market, traded: str) -> tuple[float | s.Signal, str]:
    """An edge in basis points, sometimes one that follows the traded price and
    can turn negative, which pulls the quotes."""
    if rng.random() < 0.7:
        edge = rng.choice([0.05, 0.5, 2])
        return edge, f"{edge} bps"
    price = s.Midpoint(traded)
    choices: dict[str, s.Signal] = {
        "lag": s.TimeLag(price, 0.7),
        "previous_packet": s.PreviousPacket(price),
        "ema": s.EMA(price, s.TimeClock(rng.choice([0.3, 1])), s.Constant(5)),
    }
    kind = rng.choice(sorted(choices))
    per_tick = 0.1 / market.tick_sizes[traded]
    edge = s.LinearCombination([1.0, per_tick, -per_tick], [s.Constant(2), price, choices[kind]])
    return edge, f"{kind} signal"


def random_latency(rng: random.Random, timeline: str) -> tuple[LatencyModel, str]:
    if timeline == "mixed":
        timeline = rng.choice(["receive", "lookahead", "venue"])
    if timeline == "venue":
        request_ms, response_ms = rng.choice([(2, 1), (45, 5), (20, 20)])
        return venue_latency(request_ms, response_ms), f"venue {request_ms}/{response_ms} ms"
    ms = rng.choice([0, 10, 50, 400])
    latency = receive_latency(ms)
    if timeline == "lookahead" and ms:
        return replace(latency, fill_delta_vs_md_ms=-ms), f"lookahead {ms} ms"
    return latency, f"receive {ms} ms"


def random_case(
    rng: random.Random,
    market: Market,
    timeline: str,
    traded_instruments: Sequence[str],
    silence_s: Mapping[str, float],
    bookless: str | None,
    shared: Mapping[str, tuple[s.Signal, str]],
) -> Case:
    """`shared` holds a valuation of each traded instrument that several cases
    may use, as the cases of a sweep do."""
    traded = rng.choice(traded_instruments)

    def pick_valuation() -> tuple[s.Signal, str]:
        if rng.random() < 0.4:
            return shared[traded]
        return random_valuation(rng, market, traded, bookless)

    valuation, described = pick_valuation()
    edge, edge_label = random_edge(rng, market, traded)
    actor_types = ["quoter", "quoter", "aggressor"]
    if traded.startswith("KURU2."):
        actor_types.append("modifying quoter")
    actor_type = rng.choice(actor_types)
    common: dict[str, Any] = dict(
        valuation=valuation,
        instrument=traded,
        quantity=market.traded[traded],
        iterations_max=3,
        baseline_edge_bps=edge,
        prop_skew_entry=0.1,
        prop_skew_exit=0.1,
    )
    if actor_type == "aggressor":
        actor: Any = Aggressor(**common)
    else:
        modify = dict(price_change_mode="modify", post_only=True)
        mode: dict[str, Any] = modify if actor_type == "modifying quoter" else {}
        # A wider band than the edge step leaves quotes alone on more packets.
        maintain = rng.choice([0.1, 0.5, 0.9])
        described += f", maintain {maintain}"
        for side in ("bid_valuation", "ask_valuation"):
            if rng.random() < 0.3:
                mode[side], side_described = pick_valuation()
                if rng.random() < 0.5:
                    # Invalid while the traded book's microprice is below its midpoint.
                    prices = [mode[side], s.Microprice(traded), s.Midpoint(traded)]
                    mode[side] = s.Expression("s0 / (s1 >= s2)", prices)
                    side_described = f"gated {side_described}"
                described += f", {side} {side_described}"
        actor = Quoter(iterations_widen=3, prop_maintain=maintain, **common, **mode)
    hours = rng.choice([None, None, None, (7, 20), (10, 40)])
    drawdown = rng.choice([500, 500, 0.02])
    resume_s = rng.choice([0, 0, 2])
    marks_valuation = rng.random() < 0.3
    trading_hours = None
    if hours:
        opens, closes = (
            datetime.fromtimestamp(market.start_ns // SECOND + after, timezone.utc)
            for after in hours
        )
        trading_hours = TradingHours("UTC", f"{opens:%H:%M:%S}", f"{closes:%H:%M:%S}")

    def build(feeds: Sequence[str]) -> Strategy:
        settings = {
            feed: {
                **market.feed_settings.get(feed, {}),
                **({"max_feed_silence_seconds": silence_s[feed]} if feed in silence_s else {}),
            }
            for feed in feeds
        }
        return Strategy(
            actors=[actor],
            pnl_mark_signal=valuation if marks_valuation else None,
            pnl_monitor_params={
                "drawdown_reduce": drawdown,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": resume_s,
            },
            trading_hours=trading_hours,
            feed_settings={feed: value for feed, value in settings.items() if value},
        )

    # A strategy may set only the feeds it reads.
    read = {feed["instrument"] for feed in json.loads(build([]).to_json())["feeds"]}
    strategy = build(sorted(read))
    latency, latency_label = random_latency(rng, timeline)
    label = (
        f"{actor_type} on {traded}, {described}, edge {edge_label}, {latency_label}, "
        f"trades in seconds {hours}, "
        f"drawdown {drawdown}, resume {resume_s} s, marks valuation {marks_valuation}"
    )
    simulators = [SimulatorConfig(x, latency_model=latency) for x in traded_instruments]
    return Case(strategy, simulators, label)


# --- Comparison ---


class RunFailed(Exception):
    pass


def simulate(
    root: Path, market: Market, cases: Mapping[str, Case], seconds: int
) -> dict[str, dict[str, bytes]]:
    """Each case's output files, by name."""
    batch = StrategySimulationBatch(
        cases=[
            SimulationCase(
                name,
                case.strategy,
                SimulationOutput(root / name, SIMULATION_CSVS),
                simulator=case.simulators,
            )
            for name, case in cases.items()
        ],
        market_data_root=market.root,
        start_ns=market.start_ns,
        end_ns=market.start_ns + seconds * SECOND,
        simulator=next(iter(cases.values())).simulators,
        instruments=market.instruments,
        tick_sizes=market.tick_sizes,
        include_markouts=True,
        config_json=root / "simulation.json",
    )
    try:
        batch.run(REPO_ROOT)
    except Exception as error:
        # The simulator's own message comes last, after its output.
        raise RunFailed(str(error).rpartition("Error: ")[2].strip()) from error
    files = [*(f"{csv}.csv" for csv in SIMULATION_CSVS), "summary.json"]
    return {name: {file: (root / name / file).read_bytes() for file in files} for name in cases}


def first_difference(solo: Mapping[str, bytes], batch: Mapping[str, bytes]) -> str | None:
    differing = [file for file in solo if solo[file] != batch[file]]
    if not differing:
        return None
    file = differing[0]
    lines = zip_longest(solo[file].splitlines(), batch[file].splitlines(), fillvalue=b"<end>")
    # Equal lines mean the files differ only in how their lines end.
    row, (alone, together) = next(
        ((i, pair) for i, pair in enumerate(lines, 1) if pair[0] != pair[1]),
        (0, (b"<line endings>", b"<line endings>")),
    )
    return (
        f"{', '.join(differing)} differ, first at {file}:{row}\n"
        f"      solo:  {alone.decode()[:300]}\n"
        f"      batch: {together.decode()[:300]}"
    )


def check_seed(seed: int, seconds: int, scratch: Path) -> tuple[Counter[str], list[str]]:
    """Counts of each outcome, and a line on each case."""
    rng = random.Random(seed)
    counts: Counter[str] = Counter()
    lines = []
    with TemporaryDirectory(dir=scratch) as tmp:
        root = Path(tmp)
        if seed % 2:
            market = synthetic_market(rng, root / "market_data", seconds)
        else:
            market = recorded_market()
        timeline = rng.choice(["receive", "lookahead", "venue", "mixed", "mixed"])
        # Kuru recordings lack the venue timestamps that venue time needs.
        tradable = [
            x
            for x in market.traded
            if timeline in ("receive", "lookahead") or not x.startswith("KURU2.")
        ]
        traded = rng.sample(tradable, rng.randint(1, min(2, len(tradable))))
        silence_s = {
            x: rng.choice([0.5, 1.5, 4]) for x in market.instruments if rng.random() < 0.35
        }
        # Whether a scalar makes a feed ready depends on what else reads it, which
        # shows only when no case reads its book. Chance rarely gives such a batch.
        # The other scalar feed's venue refuses to mix these cases.
        bookless = "EXT_SYNTH.FAIR" if market.scalars and rng.random() < 0.4 else None
        shared = {x: random_valuation(rng, market, x, bookless) for x in traded}
        cases = {
            f"case{i}": random_case(
                rng, market, timeline, traded, silence_s, bookless, shared
            )
            for i in range(rng.choice([2, 2, 3, 4]))
        }
        batch: dict[str, dict[str, bytes]] = {}
        batch_error = None
        try:
            batch = simulate(root / "batch", market, cases, seconds)
        except RunFailed as error:
            batch_error = str(error)
        for name, case in cases.items():
            outcome, detail = "match", ""
            try:
                solo = simulate(root / "solo" / name, market, {name: case}, seconds)[name]
            except RunFailed as error:
                outcome, detail = "ERROR", f"solo run failed: {error}"
            else:
                orders = len(solo["actions.csv"].splitlines()) - 1
                fills = len(solo["fills.csv"].splitlines()) - 1
                if batch_error is not None:
                    outcome = "refused" if REFUSAL in batch_error else "ERROR"
                    detail = f"batch failed: {batch_error}"
                elif difference := first_difference(solo, batch[name]):
                    outcome, detail = "DIFF", difference
                else:
                    detail = f"{orders} actions, {fills} fills"
                    counts["idle"] += orders == 0
                    counts["fills"] += fills
            counts[outcome] += 1
            lines.append(
                f"{outcome} seed {seed} {name}: {case.label}, silence limits {silence_s}\n"
                f"    {detail}"
            )
    return counts, lines


def build_simulator() -> Path:
    """Build the simulator once, so that parallel runs do not wait on Cargo."""
    command = [
        "cargo",
        "build",
        *cargo_profile_args(),
        *cargo_target_args("monte-runtime", "strategy_simulation"),
        "--message-format=json-render-diagnostics",
    ]
    result = subprocess.run(
        command, cwd=REPO_ROOT, stdout=subprocess.PIPE, text=True, check=True
    )
    artifacts = [json.loads(line) for line in result.stdout.splitlines()]
    return Path(next(a["executable"] for a in reversed(artifacts) if a.get("executable")))


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--seed", type=int, default=0, help="first seed (default 0)")
    parser.add_argument("--batches", type=int, default=40, help="seeds to run (default 40)")
    parser.add_argument("--seconds", type=int, default=30, help="simulated time (default 30)")
    parser.add_argument("--jobs", type=int, default=max(1, (os.cpu_count() or 2) - 1))
    parser.add_argument("--verbose", action="store_true", help="print the cases that match too")
    args = parser.parse_args()

    if not os.environ.get(STRATEGY_SIMULATION_BINARY_ENV):
        os.environ[STRATEGY_SIMULATION_BINARY_ENV] = str(build_simulator())
    totals: Counter[str] = Counter()
    with TemporaryDirectory(prefix="fuzz-batch-") as tmp, ThreadPoolExecutor(args.jobs) as pool:
        seeds = range(args.seed, args.seed + args.batches)
        for counts, lines in pool.map(
            lambda seed: check_seed(seed, args.seconds, Path(tmp)), seeds
        ):
            totals.update(counts)
            for line in lines:
                if args.verbose or line.startswith(("DIFF", "ERROR")):
                    print(line, flush=True)
    print(
        f"{totals['match']} match ({totals['idle']} idle, {totals['fills']} fills), "
        f"{totals['refused']} refused, {totals['DIFF']} DIFF, {totals['ERROR']} ERROR"
    )
    failed = totals["DIFF"] or totals["ERROR"] or totals["match"] == totals["idle"]
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
