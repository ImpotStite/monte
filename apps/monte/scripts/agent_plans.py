"""Compile a bounded research proposal into a private, reviewable replay."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sys

from monte.simulation_research import SimulationResearch

DATA = Path(__file__).resolve().parents[3] / "tests/fixtures/market_data"
DEMO = "DEMO.MONUSDC"


@dataclass(frozen=True)
class Recording:
    folder: str
    tick: float
    quantity: float
    warmup_seconds: int
    example: tuple[float, float]


# Paths, sizing and simulator assumptions belong to local replay templates.
# A model may select a market and vary one parameter, never supply a path.
RECORDINGS = {
    "LIGHTER.MONUSDCP": Recording("lighter/perp/events/MON", 0.00001, 1000, 6, (5, 10)),
    "LIGHTER.BTCUSDCP": Recording("lighter/perp/events/BTC", 0.1, 0.001, 12, (0.25, 1)),
    "BYBIT.BTCUSDT": Recording("bybit/spot/events/BTCUSDT", 0.1, 0.001, 12, (0.25, 1)),
    "BYBIT.BTCUSDTP": Recording("bybit/linear/events/BTCUSDT", 0.1, 0.001, 12, (0.25, 1)),
    "BINANCE.BTCUSDTP": Recording("binance/usdm/events/BTCUSDT", 0.1, 0.001, 10, (0.25, 1)),
    "BINANCE.ETHUSDTP": Recording("binance/usdm/events/ETHUSDT", 0.01, 0.01, 5, (0.5, 2)),
}


def window(recording: Recording):
    second = 10**9
    candidates = []
    for path in (DATA / recording.folder).glob("*/*/*/*_*.avro"):
        parts = path.stem.split("_")
        if len(parts) != 2 or not all(p.isdecimal() for p in parts) or not path.is_file():
            continue
        init, until = map(int, parts)
        start = ((init + second - 1) // second + recording.warmup_seconds) * second
        end = until // second * second
        if end - start >= 30 * second and path.stat().st_size:
            candidates.append((end - start, init, start, end))
    if candidates:
        return max(candidates)[1:]


def sources():
    result = [dict(instrument=DEMO, parameter="fee per fill (bps)", example=[2, 1], synthetic=True)]
    if sys.version_info >= (3, 10):
        for market, recording in RECORDINGS.items():
            span = window(recording)
            if span:
                _, start, end = span
                result.append(dict(
                    instrument=market, parameter="baseline edge (bps)", example=recording.example,
                    start=datetime.fromtimestamp(start // 10**9, timezone.utc).isoformat(),
                    seconds=(end - start) // 10**9, synthetic=False,
                ))
    return result


def validate(proposal: dict):
    if not isinstance(proposal, dict) or set(proposal) != {"instrument", "values"}:
        raise ValueError("Invalid proposal")
    instrument, values = proposal["instrument"], proposal["values"]
    demo = instrument == DEMO
    if not demo and instrument not in RECORDINGS:
        raise ValueError("Unsupported recording")
    if (not isinstance(values, list) or not 2 <= len(values) <= 4
            or not all(type(v) in (float, int) and (0 if demo else 0.01) <= v <= 100
                       and v == round(v, 3) for v in values)
            or len(set(values)) != len(values)):
        raise ValueError("Expected distinct basis point values")
    return instrument, tuple(float(v) for v in values)


def prepare(directory: Path, market: str, edges: tuple[float, ...]) -> Path:
    from monte.signals import Microprice
    from monte.strategy import (
        ConstantReceive, Quoter, SimulationCase, SimulationOutput, SimulatorConfig, Strategy, StrategySimulationBatch,
    )

    recording = RECORDINGS[market]
    span = window(recording)
    if not span:
        raise ValueError("Missing recording")
    init, start, end = span
    tick, quantity = recording.tick, recording.quantity
    mark = Microprice(instrument=market, exclude_own_orders=True)
    cases = []
    for i, edge in enumerate(edges):
        quoter = Quoter(
            valuation=mark, instrument=market, quantity=quantity, iterations_widen=5,
            iterations_max=5, baseline_edge_bps=edge, prop_skew_entry=0, prop_skew_exit=0,
            prop_maintain=0.5, post_only=True,
        )
        strategy = Strategy(
            actors=[quoter], pnl_mark_signal=mark, max_short_position=5 * quantity,
            pnl_monitor_params=dict(drawdown_reduce=50, drawdown_shutdown=100, pnl_mark_resume_delay_seconds=0),
        )
        cases.append(SimulationCase(f"Edge {edge:g} bps", strategy, SimulationOutput(directory.parent / str(i))))
    batch = StrategySimulationBatch(
        cases=cases, market_data_root=DATA, init_ns=init, start_ns=start, end_ns=end,
        simulator=SimulatorConfig(market, ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50)),
        default_tick_size=tick, tick_sizes={market: tick},
    )
    return SimulationResearch(
        directory, "How does quote width affect fills, rejects and PnL over the same replay?",
        f"{market} · Quote width", baseline=cases[0].name, dataset="Recorded test fixture",
        parameters=f"Post-only Quoter with Microprice valuation. {quantity:g} units per order. "
                   f"Assumed tick {tick:.8f}".rstrip("0") + " and 50 ms submit and cancel latencies.",
        limitations=f"{(end - start) // 10**9}-second sample. Timing and sizing are test assumptions. "
                    "No out-of-sample evaluation or evidence of profitability.",
    ).prepare_plan(batch)
