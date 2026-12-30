"""First custom local experiment on the bundled multi-venue fixtures.

Demonstrates both core levers of strategy research in a single
`StrategySimulationBatch` pass over the 15-minute bundled test window:

1. Valuation comparison (holding Quoter fixed at 4 bps):
   - local_midpoint       : Midpoint on KURU2.MONUSDC alone (baseline)
   - cex_midpoints        : equal blend of Coinbase, Binance, and Bybit midpoints
   - cex_microprice_depth : size-aware Microprice + PriceForSize(25k) blend
   - spread_guarded       : cex_microprice_depth gated with Cond(..., Invalid())
                            when the local KURU2 spread exceeds 30 bps
2. Quoter edge sweep (2, 4, 6, 8 bps with inventory skew) on the spread-guarded
   cross-venue valuation.

Usage:
    python3 examples/first_experiment.py
    python3 examples/first_experiment.py --out /tmp/my_first_experiment
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
import tempfile

# Before the `monte` imports, so an old interpreter gets this message instead
# of an error from newer syntax. macOS's own python3 is 3.9.
if sys.version_info < (3, 10):
    raise SystemExit(
        f"monte needs Python 3.10 or newer; this is {sys.version.split()[0]}. "
        "Re-run with a newer one, such as `python3.12 examples/first_experiment.py`."
    )

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from monte._release_binaries import run_example
from monte.signals import (
    BookField,
    Cond,
    Expression,
    Invalid,
    LinearCombination,
    Microprice,
    Midpoint,
    PriceForSize,
    Signal,
)
from monte.strategy import (
    ConstantReceive,
    Quoter,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulationBatch,
)

MARKET_DATA_ROOT = REPO_ROOT / "tests" / "fixtures" / "market_data"

# Held-out 15-minute test window from the bundled fixtures (with 1-min warmup)
INIT_NS = 1_796_396_340_000_000_000
START_NS = 1_796_396_400_000_000_000
END_NS = 1_796_397_299_000_000_000

TRADED = "KURU2.MONUSDC"
REFS = ["COINBASE.MONUSD", "BINANCE.MONUSDTP", "BYBIT.MONUSDTP", "BYBIT.MONUSDT"]
EDGES_BPS = (2.0, 4.0, 6.0, 8.0)


def build_valuations() -> dict[str, Signal]:
    """Build four candidate fair-value Signals to compare side by side."""
    local_midpoint = Midpoint(TRADED)

    cex_midpoints = LinearCombination(
        weights=[1 / 3, 1 / 3, 1 / 3],
        signals=[
            Midpoint("COINBASE.MONUSD"),
            Midpoint("BINANCE.MONUSDTP"),
            Midpoint("BYBIT.MONUSDTP"),
        ],
    )

    cex_microprice_depth = LinearCombination(
        weights=[0.5, 0.3, 0.2],
        signals=[
            Microprice("COINBASE.MONUSD"),
            PriceForSize("BINANCE.MONUSDTP", target_qty=25_000, max_depth_bps=200),
            Midpoint("BYBIT.MONUSDTP"),
        ],
    )

    # Gate the valuation with Invalid() whenever local KURU2 spread > 30 bps
    bid = BookField(TRADED, side="bid", field="price")
    ask = BookField(TRADED, side="ask", field="price")
    spread_ok = Expression("10000 * (s1 - s0) / ((s1 + s0) / 2) <= 30.0", [bid, ask])
    spread_guarded = Cond(spread_ok, cex_microprice_depth, Invalid())

    # Anchor mostly to the traded venue to reduce raw cross-venue basis offset
    anchored_blend = Cond(
        spread_ok,
        LinearCombination(weights=[0.7, 0.3], signals=[local_midpoint, cex_microprice_depth]),
        Invalid(),
    )

    return {
        "local_midpoint": local_midpoint,
        "cex_midpoints": cex_midpoints,
        "cex_microprice_depth": cex_microprice_depth,
        "spread_guarded": spread_guarded,
        "anchored_blend": anchored_blend,
    }


def make_strategy(
    valuation: Signal,
    pnl_mark: Signal,
    edge_bps: float = 4.0,
    skew_entry: float = 0.0,
    skew_exit: float = 0.0,
) -> Strategy:
    return Strategy(
        actors=[
            Quoter(
                instrument=TRADED,
                valuation=valuation,
                quantity=10_000,
                baseline_edge_bps=edge_bps,
                price_change_mode="cancel_and_submit",
                prop_maintain=0.2,
                prop_skew_entry=skew_entry,
                prop_skew_exit=skew_exit,
                iterations_widen=5,
                iterations_max=10,
            )
        ],
        pnl_mark_signal=pnl_mark,
        pnl_monitor_params={"drawdown_reduce": 4000, "drawdown_shutdown": 5000},
    )


def print_table(title: str, names: list[str], result_summary: dict) -> None:
    print(f"=== {title} ===")
    header = f"{'Case':<24s} {'PnL ($)':>10s} {'Fills':>7s} {'Pass Vol':>12s} {'End Pos':>10s}"
    print(header)
    print("-" * len(header))
    for name in names:
        summary = result_summary["strategies"][name]
        stats = summary["instr_stats"][TRADED]
        print(
            f"{name:<24s} "
            f"{summary['pnl']:>10.2f} "
            f"{stats['num_fills']:>7d} "
            f"{stats['pass_volume']:>12,.0f} "
            f"{stats['ending_position']:>10,.0f}"
        )
    print()


def run_experiment(out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    valuations = build_valuations()
    pnl_mark = Midpoint(TRADED)

    cases: list[SimulationCase] = []
    val_case_names: list[str] = []
    edge_case_names: list[str] = []

    # Part 1: compare valuations at a fixed 4 bps Quoter
    for name, valuation in valuations.items():
        val_case_names.append(name)
        cases.append(
            SimulationCase(
                name=name,
                strategy=make_strategy(valuation, pnl_mark, edge_bps=4.0),
                output=SimulationOutput(out_dir / name, csvs=("fills", "actions")),
            )
        )

    # Part 2: sweep baseline_edge_bps with inventory skew on anchored_blend
    for edge_bps in EDGES_BPS:
        name = f"skew_edge_{int(edge_bps)}bps"
        edge_case_names.append(name)
        cases.append(
            SimulationCase(
                name=name,
                strategy=make_strategy(
                    valuations["anchored_blend"],
                    pnl_mark,
                    edge_bps=edge_bps,
                    skew_entry=0.3,
                    skew_exit=0.15,
                ),
                output=SimulationOutput(out_dir / name, csvs=("fills", "actions")),
            )
        )

    batch = StrategySimulationBatch(
        cases=cases,
        market_data_root=MARKET_DATA_ROOT,
        init_ns=INIT_NS,
        start_ns=START_NS,
        end_ns=END_NS,
        simulator=SimulatorConfig(
            instrument=TRADED,
            latency_model=ConstantReceive(
                alo_submit_ms=400, non_alo_submit_ms=400, cancel_ms=400
            ),
        ),
        instruments=[*REFS, TRADED],
        tick_sizes={TRADED: 0.000001},
    )

    result = batch.run(REPO_ROOT)

    print(f"Outputs written to: {out_dir}\n")
    print_table("Part 1: Valuation Comparison (4 bps, no skew)", val_case_names, result.summary)
    print_table("Part 2: Edge Sweep on anchored_blend (with skew)", edge_case_names, result.summary)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="First custom local strategy experiment.")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(tempfile.gettempdir()) / "my_first_experiment",
        help="Output directory for simulation CSVs and summaries.",
    )
    parser.add_argument(
        "--build",
        action="store_true",
        help="Compile this checkout's Rust binaries instead of using release binaries.",
    )
    args = parser.parse_args(argv)
    # Resolve here: simulation specs resolve relative paths against other
    # directories (strategy_path against the spec's own directory, outputs
    # against the repo root), so a relative --out would point elsewhere.
    out_dir = args.out.resolve()
    run_example(REPO_ROOT, lambda: run_experiment(out_dir), names=["strategy_simulation"], build=args.build)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
