# Quant Workflow

A map of the research loop, from market data to live strategy and back, with a
link to the doc that owns each step. The premise: research, replay, recording,
and live trading share one market-data and Signal path, so a Signal that works
in signal sampling is the same Signal a live Actor reads.

```mermaid
flowchart LR
    Seg[(Avro Segments)] --> Samp["signal_sampling (Rust)"]
    Samp --> CSV["samples.csv (features + targets)"]
    CSV --> Fit["Fit Valuation (Python)"]
    Fit --> Val[valuation / Strategy config]
    Val --> Sim["strategy_simulation (Rust)"]
    Seg --> Sim
    Sim --> PTA[Post-Trade & Markout Analysis]
    Val --> Live["monte_bot (--shadow-live → --live)"]
    Live --> LivePTA[Live Post-Trade & Latencies]
    LivePTA -.->|calibrate latencies & parity| Sim
    LivePTA -.->|iterate signals & actors| Fit
    PTA -.->|iterate signals & actors| Fit
```

## Quick Reference

| Stage | Tool / Module | Output | Canonical Doc |
| --- | --- | --- | --- |
| Explore data | `SignalSampling`, Data Dashboard, Segment Index, `market_stats` | Market data tables, coverage, spreads, volume | [Signal Sampling](core-workflow/signal-sampling.md), [Segment Index](architecture/segment-index.md), [Dashboard](operations/dashboard.md), [Market Stats](operations/market-stats.md) |
| Build Signals | `monte.signals`, `fit_signals` (fit-ready feature Signals) | Signal graph spec | [Signal Library](signals/README.md), [Fit Signals](signals/fit-signals.md) |
| Sample & targets | `signal_sampling` (`MONTE_CARGO_PROFILE=release`) | `samples.csv` (features + lookaheads) | [Signal Sampling](core-workflow/signal-sampling.md), [Signal Viewer](core-workflow/signal-viewer.md) |
| Fit & validate | Python (`pandas`, any modeling library) | Runtime Signal valuation | [Fitting A Model](core-workflow/fitting-a-model.md) |
| Simulate & sweep | `StrategySimulation`, `StrategySimulationBatch` | `result.json`, `actions.csv`, `responses.csv`, `fills.csv` | [Build A Strategy](core-workflow/build-a-strategy.md), [Fill Model](concepts/simulator-fill-model/README.md) |
| Deploy & monitor | `monte_bot`, `LiveViewer`, strategy repo | Live post-trade CSV/JSONL, telemetry | [Live Strategies](operations/live-strategies.md), [LiveViewer](core-workflow/live-viewer/README.md), [Strategy Repo](operations/strategy-repo.md) |
| Measure & profile | Post-trade analysis, `--profile` / callgrind | Markouts, hop latencies, CPU profile | [Post-Trade Analysis](core-workflow/post-trade-analysis.md), [Profiling](core-workflow/profiling.md) |

## Practical Rules Before You Start

- **Use release builds for real-data runs:** set `MONTE_CARGO_PROFILE=release`
  for `signal_sampling` and `strategy_simulation` (identical output, 5–7×
  faster). Leave it unset (`dev`) for tests.
- **Keep fit and simulation periods separate:** fit on one window and evaluate
  out of sample in simulation before deploying.
- **Put regime filters in the Signal graph, not in pandas:** express wide-spread
  or stale-reference guards as Signals so simulation and live trading pause in
  the exact same regime.
- **Account for fees and on-chain gas:** simulation deducts default venue fees
  (override via `fees_bps`), but does **not** charge on-chain gas by default. Set
  [`gas`](reference/config-schema.md#gas) on KURU2 and Pendle, and account for it
  separately on other on-chain venues.

## 1. Explore And Verify Data

- Start by looking at the market data itself: you can pull recorded market data
  into Python by running a `SignalSampling`
  ([Signal Sampling](core-workflow/signal-sampling.md)) to inspect quotes,
  spreads, trades, and book behavior directly.
- Replayed data is drawn from recorded segments. Check what instruments and
  time windows have been recorded and are healthy in the
  [Segment Index](architecture/segment-index.md) or the
  [Data Dashboard](operations/dashboard.md) (which summarizes it), and use
  [Market Stats](operations/market-stats.md) for summary metrics.
- Check venue microstructure and simulator assumptions for the target market:
  order-by-order vs. aggregate-level fill model (aggregate books require
  queue-position estimation in simulation;
  [Simulator Fill Model](concepts/simulator-fill-model/README.md)), and whether
  trades lead book updates (where the Engine locally subtracts trade size so
  Signals do not see stale depth;
  [Leading Trades](analysis/leading-trades.md)).

## 2. Have A Signal Idea And Write Signals

- **What a Signal is:** an object that measures something about the market. It
  listens to a subset of updates (book, trade, clock) from one or more
  instruments, maintains internal state, and outputs a single value along with
  a boolean indicating whether it is valid.
- **Why we write Signals:** a Signal summarizes very high-dimensional data (all
  of the current and historical sizes across every level of the order book, plus
  all of the trades seen up to now) into a single dimension. A core part of
  quant research is writing new Signals that summarize this data differently to
  generate insight about where the market is going.
- **Start from a hypothesis and iterate:** for example, you might have an idea
  about computing short-term momentum over trades (or cross-venue fair value,
  book imbalance, trade flow, or a spread/liquidity regime — these are just
  examples). Think about the formula you want to compute, keep ideas
  parameterized, and experiment with different behaviors and variants to measure
  how much predictive power each one has.
- **Compose vs. write in Rust:** the Signal infrastructure supports both
  composing existing building-block Signals and writing a new Signal in Rust. If
  your Signal can be expressed as a composition of existing building blocks, it
  is usually better to do it that way: see
  [Signal Library](signals/README.md),
  [Fit Signals](signals/fit-signals.md), and
  [Signals](concepts/signals.md). When you need custom state or
  logic, see [Writing A New Signal](core-workflow/writing-a-new-signal.md).

## 3. Sample Features And Targets In One Pass

- A single `signal_sampling` run replays Avro segments through
  `MarketDataEngine` (the same Engine used by simulation and live trading) and
  writes `samples.csv` containing both feature columns and lookahead target
  columns.
- **Samplers** (`BookSampler`, `TradeSampler`, `ClockSampler`, `ImpulseSampler`,
  `EOPSignalSampler`) choose which rows the fit sees; the fitted valuation still
  evaluates on every packet where its inputs change.
- **Targets** are built from lookahead columns (for example,
  `future_midpoint_bps = (future_midpoint - current_midpoint) / current_midpoint * 10000`)
  and are research-side labels only — never inputs to a live Signal.
- Visually inspect sampled Signals and regimes with
  [Signal Viewer](core-workflow/signal-viewer.md).
- See [Signal Sampling](core-workflow/signal-sampling.md).

## 4. Fit And Validate A Valuation

- Inspect missing/invalid rates and outliers first (which often expose bugs in
  underlying Signals), then fit whatever model makes sense for the problem —
  linear models (with or without an intercept), nonlinear or tree-based models,
  regime-switching rules, or hand-crafted combinations. Validate out of sample
  and compare against simple baselines such as the current midpoint.
- Express the selected valuation as runtime Signals (for example, using
  `LinearCombination`, `Expression`, `Cond`, or a custom Rust Signal if needed)
  so simulation and live trading evaluate the exact same formula.
- See [Fitting A Model](core-workflow/fitting-a-model.md).

## 5. Plug The Valuation Into Actors And Simulate

- `Quoter` places passive orders around fair value; `Aggressor` sends IOC orders
  when the market is sufficiently mispriced. See
  [Actors](concepts/actors/README.md) and
  [Build A Strategy](core-workflow/build-a-strategy.md).
- Use `StrategySimulationBatch` to sweep Actor parameters (edge, skew,
  price-change mode, sizing) and candidate valuations in a single pass over the
  data; each case gets its own simulator copy so cases never take each other's
  liquidity.
- Check [Simulating Each Venue](core-workflow/build-a-strategy.md#simulating-each-venue)
  for the clock and latency settings that match live on each venue, and review
  [Replay Vs Live](architecture/overview.md#replay-vs-live).

## 6. Deploy Shadow, Then Live

- Validate the config offline (`--dry-run`) and run `--shadow-live` first: it
  runs the same config, Signals, Actors, and live packet path as live mode while
  a local client acknowledges orders without sending them to the venue.
- Deploy live (`--live`) through the [Strategy Repo](operations/strategy-repo.md).
  Strategies load in `Stopped` mode by default: verify quotes, positions, and
  feed health in [LiveViewer](core-workflow/live-viewer/README.md) before
  switching to `Normal`.
- See [Running Live Strategies](operations/live-strategies.md).

## 7. Measure, Calibrate, And Iterate

- **Post-trade analysis & markouts:** inspect fills, order-generation edge
  (edge vs. valuation at submit time), reject rates, and hop latencies
  (per-stage receipt-to-reply timings) in
  [Post-Trade Analysis](core-workflow/post-trade-analysis.md). Compute
  markouts against the strategy's PnL mark, as live trading and simulation do,
  and only compare markouts that use the same mark. The default, the
  instrument's `Microprice` with `exclude_own_orders: true`, is usually the
  best choice: marking to midpoint falsely reads a fill on the thin side of an
  imbalanced book as an instant loss before the market moves, and including own
  resting orders distorts the mark.
- **Live-to-replay parity:** replay a live window in simulation using observed
  hop latencies and fees to separate model error from latency/adverse selection
  or sim-vs-live divergence.
- **Performance:** use [Profiling](core-workflow/profiling.md) when offline
  runs or live tick-to-trade hops become a bottleneck.
- **CLI reference:** [CLI Commands](reference/cli-commands.md).
