"""Historical candle signal sampling and target-position simulation."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
from pathlib import Path
import subprocess

from monte._atomic_output import atomic_output
from monte._cargo import CANDLE_REPLAY_BINARY_ENV, cargo_profile_args, cargo_target_args, prebuilt_binary_override
from monte.market_data.candles import download_candles
from monte.signals import Signal

__all__ = ["CandleSimulation", "download_candles", "replay_candles"]


@dataclass(frozen=True)
class CandleSimulation:
    """Target in base units. Limit each change to a fraction of prior volume."""

    target_position: Signal
    slippage_bps: float
    taker_fee_bps: float
    max_participation: float


def replay_candles(
    path: str | Path,
    output_path: str | Path,
    *,
    outputs: Mapping[str, Signal] | None = None,
    simulation: CandleSimulation | None = None,
) -> Path:
    """Sample the shared SignalGraph once per close, optionally simulating fills."""
    path = Path(path).resolve()
    output_path = Path(output_path)
    if path == output_path.resolve():
        raise ValueError("candle input and output must be different files")
    if not outputs and simulation is None:
        raise ValueError("provide outputs or a simulation")
    outputs = outputs or {}
    roots = list(outputs.values())
    spec = None
    if simulation is not None:
        roots.append(simulation.target_position)
        spec = dict(
            target_position=simulation.target_position.id,
            slippage_bps=simulation.slippage_bps,
            taker_fee_bps=simulation.taker_fee_bps,
            max_participation=simulation.max_participation,
        )
    signals = {s.id: s.to_json() for root in roots for s in root.closure()}
    config = dict(
        signals=list(signals.values()),
        outputs={name: signal.id for name, signal in outputs.items()},
        simulation=spec,
    )
    binary = prebuilt_binary_override(CANDLE_REPLAY_BINARY_ENV)
    command = (
        [str(binary)]
        if binary
        else [
            "cargo",
            "run",
            "-q",
            *cargo_profile_args(),
            *cargo_target_args("monte-runtime", "candle_replay"),
            "--",
        ]
    )
    with atomic_output(output_path) as output:
        result = subprocess.run(
            [*command, str(path)],
            cwd=None if binary else Path(__file__).resolve().parents[2],
            input=json.dumps(config, allow_nan=False),
            text=True,
            stdout=output,
            stderr=subprocess.PIPE,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or f"candle replay exited {result.returncode}")
    return output_path
