#!/usr/bin/env python3
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Mapping

from strategy_recipe import (  # noqa: E402
    CASE_CONFIGS,
    DEFAULT_VALUATION_PATH,
    REFERENCE_INSTRUMENTS,
    REPO_ROOT,
    TARGET_INSTRUMENT,
    build_strategy,
)
from monte.deployment.research_files import research_deploy_files  # noqa: E402
from monte.signal_sampling.historical_research import (  # noqa: E402
    RemoteHistoricalResearchClient,
    RemoteHistoricalResearchConfig,
)
from monte.strategy import (  # noqa: E402
    ConstantReceive,
    SimulationBatchResult,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    StrategySimulationBatch,
)


DEFAULT_START = "2026-06-29T22:00:00Z"
DEFAULT_END = "2026-07-09T22:00:00Z"
DEFAULT_OUTPUT_DIR = REPO_ROOT / "target" / "simulations" / "kuru_xaut0usdc"
NS_PER_SECOND = 1_000_000_000


def parse_timestamp_ns(raw: str) -> int:
    if raw.isdigit():
        return int(raw)
    value = raw.replace("Z", "+00:00")
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    else:
        timestamp = timestamp.astimezone(timezone.utc)
    return int(timestamp.timestamp() * NS_PER_SECOND)


def build_batch(args: argparse.Namespace) -> StrategySimulationBatch:
    valuation_path = args.valuation_path.expanduser()
    output_dir = args.output_dir.expanduser()
    start_ns = parse_timestamp_ns(args.start)
    end_ns = parse_timestamp_ns(args.end)
    if end_ns <= start_ns:
        raise ValueError("--end must be after --start")
    init_ns = max(0, start_ns - int(args.init_lookback_seconds * NS_PER_SECOND))

    cases = []
    for config in CASE_CONFIGS:
        case_dir = output_dir / config.name
        cases.append(
            SimulationCase(
                name=config.name,
                strategy=build_strategy(config, valuation_path),
                output=SimulationOutput(case_dir),
                strategy_json=case_dir / "strategy.json",
            )
        )

    return StrategySimulationBatch(
        cases=cases,
        market_data_root=args.market_data_root.expanduser(),
        start_ns=start_ns,
        end_ns=end_ns,
        init_ns=init_ns,
        simulator=SimulatorConfig(
            TARGET_INSTRUMENT,
            ConstantReceive(
                alo_submit_ms=args.submit_latency_to_md_ms,
                non_alo_submit_ms=args.submit_latency_to_md_ms,
                cancel_ms=args.cancel_latency_to_md_ms,
                fill_delta_vs_md_ms=args.fill_delta_vs_md_ms,
            ),
        ),
        instruments=[TARGET_INSTRUMENT, *REFERENCE_INSTRUMENTS],
        tick_sizes={TARGET_INSTRUMENT: args.tick_size},
        config_json=output_dir / "simulation.json",
    )


def write_batch_inputs(batch: StrategySimulationBatch) -> None:
    for case in batch.cases:
        case.output.directory.mkdir(parents=True, exist_ok=True)
        case.strategy_json_path.parent.mkdir(parents=True, exist_ok=True)
        case.strategy_json_path.write_text(case.strategy.to_json(), encoding="utf-8")
    config_path = batch.config_json_path
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(batch.to_json(), encoding="utf-8")


def write_summary(output_dir: Path, result: SimulationBatchResult) -> None:
    summary_path = output_dir / "summary.json"
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(
        f"{json.dumps(result.summary, indent=2, sort_keys=True)}\n",
        encoding="utf-8",
    )


def print_result(output_dir: Path, result: SimulationBatchResult) -> None:
    write_summary(output_dir, result)
    strategies = result.summary.get("strategies", {})
    print(f"summary_json={output_dir / 'summary.json'}")
    if isinstance(strategies, Mapping):
        for name, summary in strategies.items():
            if isinstance(summary, Mapping):
                pnl = summary.get("pnl")
                instr_stats = summary.get("instr_stats", {})
                if not isinstance(instr_stats, Mapping):
                    instr_stats = {}
                orders = sum(
                    stats.get("num_orders_sent", 0)
                    for stats in instr_stats.values()
                    if isinstance(stats, Mapping)
                )
                fills = sum(
                    stats.get("num_fills", 0)
                    for stats in instr_stats.values()
                    if isinstance(stats, Mapping)
                )
                ending_positions = {
                    instrument: stats.get("ending_position")
                    for instrument, stats in instr_stats.items()
                    if isinstance(stats, Mapping)
                }
                print(
                    f"{name}: pnl={pnl} orders={orders} fills={fills} "
                    f"ending_positions={ending_positions}"
                )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run KURU1.XAUT0USDC strategy simulations over several Quoter configs."
    )
    parser.add_argument("--start", default=DEFAULT_START, help="simulation start ISO time or ns")
    parser.add_argument("--end", default=DEFAULT_END, help="simulation end ISO time or ns")
    parser.add_argument(
        "--init-lookback-seconds",
        type=float,
        default=600.0,
        help="seconds of warmup before --start",
    )
    parser.add_argument(
        "--valuation-path",
        type=Path,
        default=DEFAULT_VALUATION_PATH,
        help="saved valuation signal JSON",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="directory for simulation configs and CSV outputs",
    )
    parser.add_argument(
        "--market-data-root",
        type=Path,
        default=Path(os.environ.get("MARKET_DATA_ROOT", REPO_ROOT / "data")),
        help="local market-data root; ignored for remote execution",
    )
    parser.add_argument("--tick-size", type=float, default=0.000001)
    parser.add_argument("--submit-latency-to-md-ms", type=int, default=400)
    parser.add_argument("--cancel-latency-to-md-ms", type=int, default=400)
    parser.add_argument("--fill-delta-vs-md-ms", type=int, default=0)
    parser.add_argument(
        "--remote",
        action="store_true",
        help="run on the historical host configured in deploy/production-*.json",
    )
    parser.add_argument("--no-prefetch", action="store_true")
    parser.add_argument("--no-refresh-manifest", action="store_true")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="write simulation.json and strategy.json files without running",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    batch = build_batch(args)
    write_batch_inputs(batch)
    print(f"simulation_json={batch.config_json_path}")

    if args.dry_run:
        print("dry_run=true")
        return 0

    if args.remote:
        client = RemoteHistoricalResearchClient(
            RemoteHistoricalResearchConfig.from_deployment_files(
                *research_deploy_files(),
                colo="fal",
            )
        )
        result = client.run_simulation_batch(
            batch,
            prefetch=not args.no_prefetch,
            refresh_manifest=not args.no_refresh_manifest,
        )
    else:
        result = batch.run(REPO_ROOT)

    print_result(args.output_dir.expanduser(), result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
