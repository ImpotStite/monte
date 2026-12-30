# Quickstart: Your First Strategy in 5 Minutes

Run the entire research-to-simulation loop locally on bundled multi-venue Avro
fixtures — **no cloud server, Postgres database, API keys, or third-party
Python packages required**.

> **New to trading?** Read the 5-minute [Trading & Market-Making Primer](trading-primer.md)
> first for plain-English explanations of order books, spreads, edge, skew, and PnL.
>
> **Ready for a live server?** See [Production Setup](operations/production-setup.md)
> for deploying recorders, Postgres, the Data Dashboard, and live strategies on
> a cloud host.

## Prerequisites

- **Python `3.10+`** (standard library only for this quickstart). macOS's own
  `python3` is 3.9, so use a newer one, such as `python3.12`.
- **Rust `1.95+`** (pinned in `rust-toolchain.toml`), unless your machine can use
  the [release binaries](#release-binaries-or-your-own-build).

## 1. Clone and run

```sh
git clone https://github.com/monad-xyz/monte.git
cd monte

python3 examples/local_quickstart.py
```

The first run downloads monte's Rust binaries (about 90 MB), or compiles them
if your machine can't use the download, which can take several minutes. Later runs
finish in a few seconds. Each run prints:

```text
[1/3] Sampling 15 minutes of multi-venue training data (Rust signal_sampling)...
      Sampled to train_samples.csv in 1.2s

[2/3] Fitting zero-intercept NNLS valuation (2s KURU2.MONUSDC lookahead)...
      Training rows : ...
      In-sample R^2 : 0.4555  (RMSE: ... bps)
      Learned weights:
        ...
      Saved valuation JSON to .../valuation.json

[3/3] Simulating out-of-sample 15-minute test window on KURU2.MONUSDC...
      Completed 2 strategy simulations in 1.4s

=== Out-of-Sample Simulation Results (KURU2.MONUSDC, 15 min) ===
Strategy                PnL ($)   Fills     Pass Vol   Aggr Vol    End Pos   Submits   Cancels
----------------------------------------------------------------------------------------------
baseline_midpoint         -1.26     ...
fitted_nnls                6.46     ...
```

> **Tip:** On large real datasets, set `MONTE_CARGO_PROFILE=release` so the
> Python wrappers build and run release binaries (5–7× faster, identical output).

### Release binaries or your own build

The simulator and signal sampler are Rust programs. On Apple silicon Macs and
x86-64 Linux with glibc 2.39 or newer (such as Ubuntu 24.04), the example scripts
download them from the [release](https://github.com/monad-xyz/monte/releases)
named in `pyproject.toml`, check their SHA-256 digests, and keep them in
`~/.cache/monte/releases`.

The scripts compile your checkout with Cargo instead when:

- you pass `--build`, which you need to run Rust changes you have committed
- the checkout has uncommitted Rust changes, or has built both programs before
- `MONTE_CARGO_PROFILE` or `MONTE_CARGO_MANIFEST_PATH` is set
- the download fails, or no release suits your machine

Only `examples/local_quickstart.py` and `examples/first_experiment.py` choose
binaries this way. Your own scripts compile with Cargo unless you set
`MONTE_SIGNAL_SAMPLING_BINARY` and `MONTE_STRATEGY_SIMULATION_BINARY`.

### Reading the output

| Column | Meaning |
| --- | --- |
| `PnL ($)` | Net profit or loss in quote currency (USDC), counting both realized cash from fills and the marked value of any remaining inventory. |
| `Fills` | Number of order executions during the 15-minute window. |
| `Pass Vol` | Passive (maker) volume in **base units** (MON) filled by resting limit orders on the book. |
| `Aggr Vol` | Aggressive (taker) volume in **base units** (MON) filled by crossing the spread. Not `0` here even though `Quoter` only posts limit orders: it does not set `post_only`, so a quote that is already marketable when it reaches the book after the simulated order latency fills immediately as a taker. With `post_only=True` the venue rejects such orders instead. |
| `End Pos` | Ending inventory in **base units** (MON). Positive = long, negative = short, `0` = flat. |
| `Submits` / `Cancels` | Total order placements and cancellations sent to the simulated exchange. |

**Why did `fitted_nnls` beat `baseline_midpoint`?** Quoting around a single
venue's local midpoint ignores price discovery happening across the broader
market (`Coinbase`, `Binance`, `Bybit`). When broader market prices shift, a
local-midpoint quote stays stale and gets picked off (adverse selection). The
fitted valuation combines multi-venue order-book signals to predict where
`KURU2.MONUSDC` is heading 2 seconds ahead, repricing quotes before they get
hit.

### Try a 2-minute tweak

Open `examples/local_quickstart.py`, change `baseline_edge_bps=3.0` to `10.0`
(requiring a wider profit margin on each quote), and re-run:

```sh
python3 examples/local_quickstart.py
```

Watch how `Fills` and `Pass Vol` drop because your quotes sit further from fair
value. You can also inspect the generated JSON files (`valuation.json` and
`strategy.json`) printed in the output — those are the exact artifacts Rust
executes in both simulation and live trading.

---

## 2. Walkthrough: what just happened

`examples/local_quickstart.py` exercises the exact same Rust engine and Python
config layer used in production, over a bundled 30-minute multi-venue window
(`KURU2.MONUSDC`, `COINBASE.MONUSD`, `BINANCE.MONUSDTP`, `BYBIT.MONUSDTP`,
`BYBIT.MONUSDT`):

```mermaid
flowchart LR
    Avro[(Bundled Avro Segments)] --> Sample[1. signal_sampling]
    Sample --> CSV[train_samples.csv]
    CSV --> Fit[2. Python Linear Fit]
    Fit --> Val[valuation.json]
    Val --> Sim[3. strategy_simulation]
    Avro --> Sim
    Sim --> Res[Baseline vs Fitted PnL]
```

### Step A — Define candidate Signals in Python

Signals are immutable Python objects that serialize to JSON for Rust to execute.
Here we build a target `Midpoint` on `KURU2.MONUSDC` and candidate reference
signals (`Midpoint` and `PriceForSize` — the volume-weighted price to fill 25k
or 100k MON into the book, capturing depth beyond the BBO) across centralized
exchange (CEX) venues:

```python
from monte.signals import Midpoint, PriceForSize

target_midpoint = Midpoint("KURU2.MONUSDC")
coinbase_mid = Midpoint("COINBASE.MONUSD")
coinbase_depth = PriceForSize("COINBASE.MONUSD", target_qty=25_000, max_depth_bps=200)
```

Learn more: [Signals](concepts/signals.md) and [Signal Library](signals/README.md).

### Step B — Sample at informative moments (`signal_sampling`)

We attach a 2-second `TimeLookahead` on `KURU2.MONUSDC` (the label we want to
predict) and a `TradeSampler` on each reference venue so we record a row
whenever a reference trade prints:

```python
from monte.signal_sampling import (
    SignalSampling,
    SignalSamplingSpec,
    TimeLookahead,
    TradeSampler,
)

spec = SignalSamplingSpec(
    name="local_quickstart_train",
    signals=[target_midpoint, *candidates.values()],
    output_signals=[target_midpoint, *candidates.values()],
    lookaheads=[TimeLookahead(target_midpoint, seconds=2.0)],
    samplers=[TradeSampler(inst) for inst in reference_instruments],
    start_ts=TRAIN_START_NS,
    end_ts=TRAIN_END_NS,
    output_path=sample_csv,
)
SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)})
```

Rust replays the 15-minute training window through `MarketDataEngine` and
writes `train_samples.csv`. Learn more: [Signal Sampling](core-workflow/signal-sampling.md).

### Step C — Fit a `LinearCombination` valuation

Using `train_samples.csv`, Python runs a linear regression predicting the
2-second price move from the reference signals relative to the target midpoint
(`ref_signal - target_midpoint`; this quickstart script
uses a simple non-negative linear fit to stay stdlib-only; in your own research
you can use ordinary linear regression, Lasso, Ridge, decision trees, etc.), and
wraps the result into a `LinearCombination` signal:

```python
from monte.fitting import save_signal
from monte.signals import LinearCombination

valuation = LinearCombination(weights=comb_weights, signals=comb_signals)
save_signal(out_dir / "valuation.json", valuation)
```

The saved `valuation.json` is directly loadable by both simulation and the live
strategy process. Learn more: [Fit a Model](core-workflow/fitting-a-model.md).

### Step D — Plug into a `Quoter` and simulate out of sample

We build two `Strategy` configs — one quoting around the raw `KURU2.MONUSDC`
midpoint, and one quoting around our fitted `valuation` — and run both in
parallel over the held-out 15-minute window with realistic 400 ms order latency
(matching Monad's on-chain block cadence):

```python
from monte.strategy import (
    Quoter,
    SimulationCase,
    SimulatorConfig,
    Strategy,
    StrategySimulationBatch,
)

strategy = Strategy(
    actors=[
        Quoter(
            instrument="KURU2.MONUSDC",
            valuation=valuation,
            quantity=10_000,
            baseline_edge_bps=3.0,
            price_change_mode="cancel_and_submit",
        )
    ],
    pnl_mark_signal=target_midpoint,
    # Quote-currency ($) drawdown thresholds: switch to ReducePosition at $4k, Stopped at $5k
    pnl_monitor_params={"drawdown_reduce": 4000, "drawdown_shutdown": 5000},
)
```

Because `KURU2` is an order-by-order venue, the simulator tracks exact queue
position for every passive order. Learn more:
[Strategies](concepts/strategies/README.md) and
[Build a Strategy & Simulate](core-workflow/build-a-strategy.md).

---

## 3. Repository map

If you are exploring the codebase as a developer, here is how Python and Rust
fit together:

| Path | Language | Role |
| --- | --- | --- |
| `src/monte/` | Python (stdlib) | Builds deterministic JSON configs for Signals, sampling specs, and Strategies; launches Rust binaries; post-trade & fitting helpers. |
| `crates/` | Rust | Performance-critical engine: `market_data` (recorders & normalizers), `signals` (reactive Signal DAG), `simulator` (queue-accurate exchange sim), `runtime` (`monte_bot`), `venues` (live order entry). |
| `examples/` | Python / Jupyter | Runnable end-to-end scripts (`local_quickstart.py`, `build_strategy.ipynb`). |
| `scripts/` | Python / Shell | CLI entry points for deployment (`scripts/deployment/`), market stats, backfills, and research. |
| `apps/docs/` | TypeScript | VitePress documentation site. |
| `docker/` | Docker | Local LiveViewer + multi-venue recorder stack (`docker-compose.yml`). |
| `control-repo-example/` | JSON / CSV | Template for your private production config repo. |

## 4. Explore further locally

- **Watch real live order books on your laptop (Docker Compose):** the fastest
  way to *see* multi-venue order books, spreads, and trades in action with no
  API keys:

  ```sh
  docker compose -f docker/docker-compose.yml up --build
  # Open http://127.0.0.1:8787
  ```

- **Interactive Signal Viewer Demo (no build required):** step through a real
  `signal_sampling` + `strategy_simulation` trace in your browser at
  [monte.trade/demo/signal-viewer/](https://monte.trade/demo/signal-viewer/),
  or locally with `python3 -m http.server 8000 --directory demo/signal-viewer`.
- **Run the test suites:**

  ```sh
  cargo test --workspace
  PYTHONPATH=src python3 -m unittest discover -s tests
  ```

## Where to go next

- **Try writing your own local experiment:** [Your First Custom Experiment (Local)](core-workflow/first-experiment.md) — build a custom Signal and sweep `baseline_edge_bps` on these same bundled fixtures.
- New to trading concepts? Read the [Trading & Market-Making Primer](trading-primer.md).
- Understand the core abstractions: [Market Data](concepts/market-data.md) →
  [Signals](concepts/signals.md) → [Actors](concepts/actors/README.md) →
  [Strategies](concepts/strategies/README.md).
- Follow the full research loop in a notebook:
  `examples/build_strategy.ipynb` and [Quant Workflow](quant-workflow.md).
- Deploy recorders and live strategies on a cloud server:
  [Production Setup](operations/production-setup.md).
