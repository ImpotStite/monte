"""5-minute zero-infra local quickstart for monte.

Runs the full research-to-simulation loop locally on the repository's bundled
multi-venue Avro fixtures (no cloud server, Postgres, API keys, or third-party
Python packages required):

1. Signal sampling (Rust `signal_sampling` binary) over 15 minutes of
   overlapping multi-venue data (COINBASE, BINANCE, BYBIT).
2. Zero-intercept NNLS valuation fitting predicting 2-second future
   `KURU2.MONUSDC` price moves from multi-venue CEX order-book signals.
3. Out-of-sample strategy simulation (Rust `strategy_simulation` binary) over
   the held-out 15-minute window quoting `KURU2.MONUSDC`, comparing a simple
   midpoint baseline against the fitted multi-venue valuation.
4. Export of production-compatible `valuation.json` and `strategy.json`.

Usage:
    python3 examples/local_quickstart.py
    python3 examples/local_quickstart.py --out /tmp/my_quickstart
"""

from __future__ import annotations

import argparse
from collections import OrderedDict
import csv
import math
from pathlib import Path
import sys
import tempfile
import time

# Before the `monte` imports, so an old interpreter gets this message instead
# of an error from newer syntax. macOS's own python3 is 3.9.
if sys.version_info < (3, 10):
    raise SystemExit(
        f"monte needs Python 3.10 or newer; this is {sys.version.split()[0]}. "
        "Re-run with a newer one, such as `python3.12 examples/local_quickstart.py`."
    )

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from monte._release_binaries import run_example
from monte.fitting import save_signal
from monte.signal_sampling import (
    SignalSampling,
    SignalSamplingSpec,
    TimeLookahead,
    TradeSampler,
)
from monte.signals import (
    LinearCombination,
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

# Bundled 30-minute multi-venue fixture window (2026-12-04 14:45–15:15 UTC):
# - Train (~15 min): 14:45:10 – 15:00:00 UTC (after initial KURU2 snapshot seeds)
# - Test  (15 min) : 15:00:00 – 15:14:59 UTC (with 1-minute warmup before start)
MARKET_DATA_ROOT = REPO_ROOT / "tests" / "fixtures" / "market_data"
TRAIN_START_NS = 1_796_395_510_000_000_000
TRAIN_END_NS = 1_796_396_400_000_000_000
TEST_INIT_NS = 1_796_396_340_000_000_000
TEST_START_NS = 1_796_396_400_000_000_000
TEST_END_NS = 1_796_397_299_000_000_000

TRADED_INSTRUMENT = "KURU2.MONUSDC"
TARGET_INSTRUMENT = "KURU2.MONUSDC"
REFERENCE_INSTRUMENTS = {
    "coinbase": "COINBASE.MONUSD",
    "binance_perp": "BINANCE.MONUSDTP",
    "bybit_perp": "BYBIT.MONUSDTP",
    "bybit_spot": "BYBIT.MONUSDT",
}
DEPTH_QUANTITIES = (25_000, 100_000)
LOOKAHEAD_SECONDS = 2.0


def build_candidate_signals() -> tuple[Signal, OrderedDict[str, Signal]]:
    """Build the target midpoint and candidate price-centered reference signals."""
    target_midpoint = Midpoint(TARGET_INSTRUMENT)
    candidates: OrderedDict[str, Signal] = OrderedDict()

    for venue_key, instrument in REFERENCE_INSTRUMENTS.items():
        if instrument != TARGET_INSTRUMENT:
            candidates[f"{venue_key}_midpoint"] = Midpoint(instrument)
        for qty in DEPTH_QUANTITIES:
            candidates[f"{venue_key}_pfs_{qty // 1000}k"] = PriceForSize(
                instrument, target_qty=qty, max_depth_bps=200
            )

    return target_midpoint, candidates


def run_sampling(
    target_midpoint: Signal,
    candidates: OrderedDict[str, Signal],
    sample_csv: Path,
) -> tuple[TimeLookahead, float]:
    """Run the Rust `signal_sampling` binary over the 15-minute training window."""
    lookahead = TimeLookahead(target_midpoint, seconds=LOOKAHEAD_SECONDS)
    output_signals = [target_midpoint, *candidates.values()]
    samplers = [TradeSampler(instrument) for instrument in REFERENCE_INSTRUMENTS.values()]

    spec = SignalSamplingSpec(
        name="local_quickstart_train",
        signals=output_signals,
        output_signals=output_signals,
        lookaheads=[lookahead],
        samplers=samplers,
        start_ts=TRAIN_START_NS,
        end_ts=TRAIN_END_NS,
        output_path=sample_csv,
    )

    t0 = time.perf_counter()
    SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)})
    return lookahead, time.perf_counter() - t0


def _parse_float(raw: str) -> float | None:
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def fit_nnls_stdlib(
    x_rows: list[list[float]],
    y_values: list[float],
    *,
    max_iter: int = 500,
    tol: float = 1e-12,
) -> tuple[list[float], float, float]:
    """Fit zero-intercept non-negative least squares using pure Python stdlib.

    Minimizes ||X w - y||_2^2 subject to w >= 0 via standardized cyclic
    projected coordinate descent. Returns (weights, r2, rmse).
    """
    n_rows = len(y_values)
    n_cols = len(x_rows[0])
    if n_rows <= n_cols:
        raise ValueError(f"Need more rows than features (got {n_rows} rows, {n_cols} features)")

    # Standardize columns for numerical conditioning.
    scales: list[float] = []
    for j in range(n_cols):
        mean_j = sum(row[j] for row in x_rows) / n_rows
        var_j = sum((row[j] - mean_j) ** 2 for row in x_rows) / n_rows
        scales.append(math.sqrt(var_j) if var_j > 0.0 else 1.0)

    xs = [[row[j] / scales[j] for j in range(n_cols)] for row in x_rows]

    # Precompute Gram matrix G = X^T X and c = X^T y.
    gram = [[0.0] * n_cols for _ in range(n_cols)]
    xty = [0.0] * n_cols
    for row, y in zip(xs, y_values):
        for j in range(n_cols):
            rj = row[j]
            xty[j] += rj * y
            gj = gram[j]
            for k in range(j, n_cols):
                gj[k] += rj * row[k]
    for j in range(n_cols):
        for k in range(j):
            gram[j][k] = gram[k][j]

    beta = [0.0] * n_cols
    for _ in range(max_iter):
        max_delta = 0.0
        for j in range(n_cols):
            diag = gram[j][j]
            if diag <= 0.0:
                continue
            dot = sum(gram[j][k] * beta[k] for k in range(n_cols)) - diag * beta[j]
            new_b = max(0.0, (xty[j] - dot) / diag)
            delta = abs(new_b - beta[j])
            if delta > max_delta:
                max_delta = delta
            beta[j] = new_b
        if max_delta < tol:
            break

    weights = [beta[j] / scales[j] for j in range(n_cols)]

    y_mean = sum(y_values) / n_rows
    ss_tot = sum((y - y_mean) ** 2 for y in y_values)
    ss_res = 0.0
    for row, y in zip(x_rows, y_values):
        pred = sum(w * x for w, x in zip(weights, row))
        err = y - pred
        ss_res += err * err
    r2 = 1.0 - (ss_res / ss_tot) if ss_tot > 0.0 else float("nan")
    rmse = math.sqrt(ss_res / n_rows)
    return weights, r2, rmse


def fit_valuation_from_csv(
    sample_csv: Path,
    target_midpoint: Signal,
    candidates: OrderedDict[str, Signal],
    lookahead: TimeLookahead,
) -> tuple[Signal, dict[str, float], int, float, float]:
    """Load the sample table, fit NNLS weights, and build the valuation Signal."""
    feature_names = list(candidates.keys())
    feature_ids = [candidates[name].id for name in feature_names]
    base_col = target_midpoint.id
    future_col = lookahead.id

    x_rows: list[list[float]] = []
    y_values: list[float] = []
    base_prices: list[float] = []

    with sample_csv.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            base = _parse_float(row.get(base_col, ""))
            future = _parse_float(row.get(future_col, ""))
            if base is None or future is None or base <= 0.0:
                continue
            feats: list[float] = []
            valid = True
            for col_id in feature_ids:
                val = _parse_float(row.get(col_id, ""))
                if val is None:
                    valid = False
                    break
                feats.append(val - base)
            if not valid:
                continue
            x_rows.append(feats)
            y_values.append(future - base)
            base_prices.append(base)

    weights, r2, rmse = fit_nnls_stdlib(x_rows, y_values)
    mean_price = sum(base_prices) / len(base_prices)
    rmse_bps = (rmse / mean_price) * 10_000.0

    # Combine: valuation = target_midpoint + sum_i w_i * (signal_i - target_midpoint)
    #                    = (1 - sum_i w_i) * target_midpoint + sum_i w_i * signal_i
    learned: dict[str, float] = {}
    comb_weights: list[float] = []
    comb_signals: list[Signal] = []
    weight_sum = 0.0
    for name, weight in zip(feature_names, weights):
        if weight > 1e-9:
            learned[name] = weight
            comb_weights.append(weight)
            comb_signals.append(candidates[name])
            weight_sum += weight

    base_weight = 1.0 - weight_sum
    if abs(base_weight) > 1e-12 or not comb_signals:
        comb_weights.insert(0, base_weight)
        comb_signals.insert(0, target_midpoint)

    valuation = LinearCombination(weights=comb_weights, signals=comb_signals)
    return valuation, learned, len(y_values), r2, rmse_bps


def build_strategy(valuation: Signal, pnl_mark: Signal) -> Strategy:
    """Build a quoting strategy on KURU2.MONUSDC using the given valuation."""
    return Strategy(
        actors=[
            Quoter(
                instrument=TRADED_INSTRUMENT,
                valuation=valuation,
                quantity=10_000,
                baseline_edge_bps=3.0,
                price_change_mode="cancel_and_submit",
                prop_maintain=0.0,
                prop_skew_entry=0.0,
                prop_skew_exit=0.0,
                iterations_widen=10,
                iterations_max=10,
            )
        ],
        pnl_mark_signal=pnl_mark,
        pnl_monitor_params={"drawdown_reduce": 4000, "drawdown_shutdown": 5000},
    )


def run_quickstart(out_dir: Path) -> dict[str, object]:
    """Run sampling, fitting, and out-of-sample simulation; return summary dict."""
    out_dir.mkdir(parents=True, exist_ok=True)
    sample_csv = out_dir / "train_samples.csv"

    print(f"Output directory: {out_dir}")
    print(f"Market data root: {MARKET_DATA_ROOT}")

    print("\n[1/3] Sampling 15 minutes of multi-venue training data (Rust signal_sampling)...")
    target_midpoint, candidates = build_candidate_signals()
    lookahead, sample_secs = run_sampling(target_midpoint, candidates, sample_csv)
    print(f"      Sampled to {sample_csv.name} in {sample_secs:.2f}s")

    print("\n[2/3] Fitting zero-intercept NNLS valuation (2s KURU2.MONUSDC lookahead)...")
    valuation, learned_weights, n_rows, r2, rmse_bps = fit_valuation_from_csv(
        sample_csv, target_midpoint, candidates, lookahead
    )
    valuation_path = out_dir / "valuation.json"
    save_signal(
        valuation_path,
        valuation,
        metadata={
            "target_instrument": TARGET_INSTRUMENT,
            "lookahead_seconds": LOOKAHEAD_SECONDS,
            "train_rows": n_rows,
            "train_r2": r2,
        },
    )
    print(f"      Training rows : {n_rows:,}")
    print(f"      In-sample R^2 : {r2:.4f}  (RMSE: {rmse_bps:.2f} bps)")
    print("      Learned weights:")
    for name, weight in sorted(learned_weights.items(), key=lambda kv: -kv[1]):
        print(f"        {name:24s}  {weight:.4f}")
    print(f"      Saved valuation JSON to {valuation_path}")

    print("\n[3/3] Simulating out-of-sample 15-minute test window on KURU2.MONUSDC...")
    baseline_strategy = build_strategy(target_midpoint, target_midpoint)
    fitted_strategy = build_strategy(valuation, target_midpoint)

    batch = StrategySimulationBatch(
        cases=[
            SimulationCase(
                name="baseline_midpoint",
                strategy=baseline_strategy,
                output=SimulationOutput(out_dir / "sim_baseline", csvs=("fills",)),
            ),
            SimulationCase(
                name="fitted_nnls",
                strategy=fitted_strategy,
                output=SimulationOutput(out_dir / "sim_fitted", csvs=("fills",)),
            ),
        ],
        market_data_root=MARKET_DATA_ROOT,
        init_ns=TEST_INIT_NS,
        start_ns=TEST_START_NS,
        end_ns=TEST_END_NS,
        simulator=SimulatorConfig(
            instrument=TRADED_INSTRUMENT,
            latency_model=ConstantReceive(
                alo_submit_ms=400, non_alo_submit_ms=400, cancel_ms=400
            ),
        ),
        instruments=[*REFERENCE_INSTRUMENTS.values(), TRADED_INSTRUMENT],
        tick_sizes={TRADED_INSTRUMENT: 0.000001},
    )

    t0 = time.perf_counter()
    result = batch.run(REPO_ROOT)
    sim_secs = time.perf_counter() - t0
    print(f"      Completed 2 strategy simulations in {sim_secs:.2f}s")

    print("\n=== Out-of-Sample Simulation Results (KURU2.MONUSDC, 15 min) ===")
    header = (
        f"{'Strategy':<20s} {'PnL ($)':>10s} {'Fills':>7s} {'Pass Vol':>12s} "
        f"{'Aggr Vol':>10s} {'End Pos':>10s} {'Submits':>9s} {'Cancels':>9s}"
    )
    print(header)
    print("-" * len(header))
    for case_name in ("baseline_midpoint", "fitted_nnls"):
        case_summary = result.summary["strategies"][case_name]
        stats = case_summary["instr_stats"][TRADED_INSTRUMENT]
        print(
            f"{case_name:<20s} "
            f"{case_summary['pnl']:>10.2f} "
            f"{stats['num_fills']:>7d} "
            f"{stats['pass_volume']:>12,.0f} "
            f"{stats['aggr_volume']:>10,.0f} "
            f"{stats['ending_position']:>10,.0f} "
            f"{stats['num_submit_attempts']:>9d} "
            f"{stats['num_cancel_attempts']:>9d}"
        )

    print(f"\nExported strategy JSON : {out_dir / 'sim_fitted' / 'strategy.json'}")
    print(f"Exported valuation JSON: {valuation_path}")

    return {
        "train_rows": n_rows,
        "train_r2": r2,
        "learned_weights": learned_weights,
        "summary": result.summary,
        "valuation_path": str(valuation_path),
        "strategy_path": str(out_dir / "sim_fitted" / "strategy.json"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="5-minute zero-infra local quickstart.")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(tempfile.gettempdir()) / "monte_quickstart",
        help="Directory for generated samples, valuation.json, and simulation outputs.",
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
    run_example(REPO_ROOT, lambda: run_quickstart(out_dir), build=args.build)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
