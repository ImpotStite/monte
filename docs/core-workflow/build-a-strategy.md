# Build A Strategy

This page shows how to wire a valuation Signal into one or more Actors
(`Quoter`, `Aggressor`), configure risk and drawdown limits in a `Strategy`, and
simulate it with `StrategySimulation` / `StrategySimulationBatch`. For a
zero-setup runnable example on bundled test data, see
`examples/local_quickstart.py` and the [5-Minute Quickstart](../quickstart.md).
New to market-making concepts (`edge`, `skew`, `iterations`, `GTC`/`IOC`,
`drawdown`)? See the [Trading & Market-Making Primer](../trading-primer.md).

Key rules:

- **You configure a Strategy in Python and run it in Rust.** `Strategy`
  collects the Signals used for Actor valuations, the PnL mark and the order
  reference price. It infers the required feeds unless you supply them explicitly.
- **Simulation runs the same code as live.** Signals, Actors, and the order
  manager run unchanged; the exchange simulator stands in for the venue.
- **Simulated fills pay fees,** by default each venue's lowest-volume tier;
  set `fees_bps` to simulate others. Gas is not charged: account for it on
  on-chain venues separately.
- **Simulate out of sample from the fitting period** before trading live, and
  review when the valuation was invalid or produced outliers.
- **Compare parameter sets in one batch.** It reads data and evaluates Signals
  once, and each case gets its own simulator copy, so cases never take each
  other's liquidity.
- **Positions are per instrument,** so they appear in the action and response
  CSVs, not in `states.csv`.
- **Check [Simulating Each Venue](#simulating-each-venue)** for the clock
  and latencies that have matched live on a venue.
- **Set `MONTE_CARGO_PROFILE=release` for simulations over real data.**
  The wrapper otherwise runs a `dev` build, which gives identical results
  5-7x slower.

Concepts: [Strategies](../concepts/strategies/README.md),
[Actors](../concepts/actors/README.md). Simulator rules:
[Execution And Simulator Semantics](../concepts/execution-and-simulator-semantics.md).

## Contents

- [Workflow](#workflow)
- [Configure Actors and Strategy](#configure-actors-and-strategy)
- [Run A Strategy Simulation](#run-a-strategy-simulation)
- [Funding in perpetual simulations](#funding-in-perpetual-simulations)
- [Why a run stopped trading](#why-a-run-stopped-trading)
- [Fill markouts in simulations](#fill-markouts-in-simulations)
- [Statistical significance of PnL](#statistical-significance-of-pnl)
- [Compare Parameterizations](#compare-parameterizations)
- [Outputs](#outputs)
- [Validation](#validation)
- [Simulating Each Venue](#simulating-each-venue)

## Workflow

1. Produce fair value from Signals.
2. Choose Actor parameters.
3. Replay or simulate.
4. Run live with the same Signal graph.

Signals define fair value; Actors consume it. A Strategy config bundles the
Signals, Actors, risk parameters, and PnL monitor parameters.

## Configure Actors and Strategy

Suppose the MON/USDC book on KURU2 is thin. You can use the midpoint of
a more liquid market for the [order reference price](../concepts/strategies/config.md#order-reference-price).
Here the Quoter prices orders around a blend of Coinbase and OKX prices.
The price collar blocks orders more than 500 basis points (5%) from the
Coinbase midpoint. The example assumes USD, USDT and USDC trade at parity.

```python
from monte.fit_signals import SpreadFilteredMidpointFitSignal
from monte.signals import LinearCombination, Midpoint, PriceForSize
from monte.strategy import Quoter, Strategy

instrument = "KURU2.MONUSDC"

fair_value = LinearCombination(
    weights=[0.8, 0.2],
    signals=[
        PriceForSize("COINBASE.MONUSD", target_qty=10_000, max_depth_bps=200),
        Midpoint("OKX.MONUSDT"),
    ],
)

quoter = Quoter(
    valuation=fair_value,        # fair-value Signal to price resting orders around
    instrument=instrument,       # traded instrument
    quantity=1_000,              # order size in base units (MON)
    iterations_widen=50,         # inventory (in order multiples) where skew reaches full strength
    iterations_max=100,          # hard inventory cap (in order multiples) stopping the growing side
    baseline_edge_bps=2,         # target half-spread from fair value when flat (bps)
    prop_skew_entry=0.5,         # fraction of baseline edge added to widen the risk-increasing side
    prop_skew_exit=0.25,         # fraction of baseline edge subtracted to tighten the risk-reducing side
    prop_maintain=0.3,           # tolerance band before canceling/replacing a resting order (avoids churn)
)

pnl_mark_signal = SpreadFilteredMidpointFitSignal(
    instrument,
    max_relative_spread=0.01,
).get_signal()

strategy = Strategy(
    actors=[quoter],
    order_reference_price=Midpoint("COINBASE.MONUSD"),
    max_order_price_deviation_bps={instrument: 500},
    pnl_mark_signal=pnl_mark_signal,  # marks open inventory for PnL & drawdown monitoring
    pnl_monitor_params={
        "drawdown_reduce": 500,               # enter ReducePosition mode after $500 drawdown from peak PnL
        "drawdown_shutdown": 1_500,           # enter Stopped mode after $1,500 drawdown from peak PnL
        "pnl_mark_resume_delay_seconds": 10,  # wait 10s of valid mark after a pause before resuming
    },
)
```

The Coinbase midpoint also sets the reference for the live order notional
limit. The PnL monitor still marks inventory using the spread-filtered KURU2
midpoint. If the Coinbase midpoint becomes invalid, the Strategy requests
cancellation of working orders and blocks new orders until it recovers.

Parameter meanings are
in [Actors](../concepts/actors/README.md#shared-parameters) and
[Strategy Config](../concepts/strategies/config.md#top-level-keys).

## Run A Strategy Simulation

Strategy simulation replays historical market-data files and routes the
Strategy's orders into the Rust exchange simulator: the main bridge between
fitted research Signals and live deployment.

`StrategySimulation` builds the simulation spec, writes it as a JSON config
next to the requested outputs, and runs the `strategy_simulation` binary from
`monte-runtime`. The spec holds:

- The generated Strategy config. The PnL mark comes from it
  (`pnl_mark_signal`), not from the simulation spec.
- Historical feed instruments and the time window (`start_ns`, `end_ns`, and
  an optional earlier `init_ns` for warm-up).
- The executable instrument (`SimulatorConfig`) with its
  [latency parameters](../concepts/execution-and-simulator-semantics.md#latency-parameters),
  and optional `tick_sizes` overrides. When `tick_sizes` is omitted for a
  simulated instrument whose recording carries a single fixed tick for the
  replay window, the simulator uses that recorded tick instead of
  `default_tick_size` (and rejects any configured tick that is not a positive
  whole multiple of it); if no tick is recorded and none is configured, it
  falls back to `default_tick_size` with a warning.
- Which of the action, response, fill, and state CSVs to write, and where;
  a run writes only the ones it names (see [Outputs](#outputs)).

The example below replays the checked-in `KURU2.MONUSDC` test-data window using
the traded instrument's own midpoint as a minimal valuation. In practice, a
strategy's valuation can use signals from the traded instrument itself (such as
book imbalance or trade flow), reference venues (as in the config example
above), or both.

```python
import csv
from pathlib import Path

from monte.signals import Midpoint
from monte.strategy import (
    ConstantReceive,
    Quoter,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
)

repo = Path.cwd()
valuation = Midpoint("KURU2.MONUSDC")

quoter = Quoter(
    valuation=valuation,
    instrument="KURU2.MONUSDC",
    quantity=1_000,
    iterations_widen=1,
    iterations_max=3,
    baseline_edge_bps=0.5,
    prop_skew_entry=0,
    prop_skew_exit=0,
    prop_maintain=0,
)

strategy = Strategy(
    actors=[quoter],
    pnl_mark_signal=valuation,
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_000,
    },
    max_short_position=10_000,
)

# The run writes only the CSVs it names; this example reads fills and states.
output = SimulationOutput(repo / "target/simulation", {"fills", "states"})

simulation = StrategySimulation(
    strategy=strategy,
    market_data_root=repo / "tests/fixtures/market_data",
    start_ns=1792421220000000000,
    end_ns=1792421820000000000,
    output=output,
    simulator=SimulatorConfig(
        "KURU2.MONUSDC",
        ConstantReceive(alo_submit_ms=400, non_alo_submit_ms=400, cancel_ms=400),
    ),
    instruments=["KURU2.MONUSDC"],
    tick_sizes={"KURU2.MONUSDC": 0.000001},
)

result = simulation.run(repo)
fills = list(csv.DictReader(result.fills_csv.open()))
states = list(csv.DictReader(result.states_csv.open()))

print(result.summary)
print(fills[:3])
print(states)
```

### What the simulator models

- **The same code path as live.** Signals, Actors, and the order manager run
  unchanged; the simulator answers in the same order-event shape a live
  venue does.
- **Latency is set per instrument** by the `latency_model` in `SimulatorConfig`.
  `ConstantReceive` takes fixed latencies for post-only submits, other submits
  and cancels, each running to the market data that shows the request's effect.
  Include any venue speed bump (a delay the venue adds to some requests).
  Modifies take the longer of the submit and cancel latency. Set all three to
  `0` for a zero-latency baseline.
  When replay supplies venue timestamps, `ConstantVenue` matches on the venue's
  own time instead, with `response_ms` from the venue to the Strategy; see
  [Venue Time](../concepts/execution-and-simulator-semantics.md#venue-time).
  In `--live-sim`, set latencies in `--sim-config`.
- **Passive orders queue behind real orders (FIFO queue priority)** at their
  price, and fill from recorded trades: a trade through our price (executing at
  or past our limit price) fills us, up to the trade's size. On a level venue
  the queue ahead is an estimate.
- **Crossing orders** (orders whose price meets or passes the opposite BBO,
  executing immediately as a taker) **fill against visible recorded liquidity**
  at its prices, and liquidity a simulated order takes stays taken.
- **Fees:** a passive fill pays its instrument's maker fee and any other its
  taker fee, in bps of notional (`price × quantity`), as its `fee_quote`.
  Defaults are each venue's lowest-volume tier (`default_fee_bps` in
  `crates/venues/src/fees.rs`); `fees_bps` overrides them per instrument,
  for example to see what a better tier is worth.
- **Order quota:** some venues charge for orders beyond what your trading earns.
  Set [`order_quota`](../reference/config-schema.md#order-quota) to see that cost
  beside `pnl`.
- **Simplifications:** no gas, simulated orders never match each other, and
  only GTC (Good-Til-Canceled) limit and IOC (Immediate-or-Cancel) orders.

The full rules: [Execution And Simulator Semantics](../concepts/execution-and-simulator-semantics.md)
and the [Simulator Fill Model](../concepts/simulator-fill-model/README.md).

### Yield in Pendle simulations

Interest on Pendle Yield Tokens (`YT`) and redemption at maturity are off by
default. Set `include_yield=True` to count them; see
[Yield and maturity](../venues/market-data/pendle.md#yield-and-maturity).

Some markets also pay a reward, such as MON, to whoever holds their `YT`. Give
its rate in `holder_rewards` to see what a strategy would have earned; see
[Rewards for holding PT or YT](../venues/market-data/pendle.md#rewards-for-holding-pt-or-yt).

Pendle also pays makers for resting limit orders near the market rate. Set
`maker_rewards` to see what the simulated orders would have earned, beside the
PnL; see [Maker rewards](../venues/market-data/pendle-lob.md#maker-rewards).

### Funding in perpetual simulations

Funding is off by default. Set `include_funding=True` on a
`StrategySimulation` or `StrategySimulationBatch`. For example, given an
existing perpetual batch and a configured remote research client, run

```python
from dataclasses import replace

batch = replace(batch, include_funding=True)
result = client.run_simulation_batch(batch)
for name, summary in result.summary["strategies"].items():
    print(name, summary["pnl"], summary["funding_quote"])
```

The signed `funding_quote` is already included in `pnl` and `closed_usd`.
Adding it again would double-count funding.

1. **Collection runs ahead of research.** Once deployed, the hourly
   [collector](../operations/data-backfill/README.md#collection) saves settled
   rates for registered perpetuals in the shared `univ` archive. Simulations
   never contact exchanges.
2. **Prefetch uses the trading window.** The remote client requests only the
   UTC days overlapping `[start_ns, end_ns)` for simulated perpetuals and
   nonzero perpetual starting positions across all cases, including static
   hedges. Spot legs, reference feeds and warmup add no requests. The client
   reuses cached daily files, though it can refresh their manifests. If the
   window includes today, it also refreshes those instruments' rolling snapshots.
3. **Replay checks coverage before trading.** Unsupported perpetuals and
   missing coverage stop the run. A verified window with zero settlements
   is valid. At each settlement, the simulator uses each case's position to
   calculate the [payment](../operations/data-backfill/README.md#perpetual-funding)
   and checks drawdown, even between market data packets.

For example, extending a cached seven-day run by one completed UTC day
requires just one more daily file per perpetual. If today's snapshot ends
at 10:05 UTC, a run through 10:30 must wait for a later sync. After midnight
UTC, replay requires the finalized file for the previous day.

Locally, `batch.run(repo)` checks the cache first. With
[object storage configured](../operations/data-backfill/README.md#coverage),
the Python wrapper fetches on a coverage failure and retries once. The Rust
CLI reads local files only.

#### Reuse funding across a remote sweep

If the books are already on the research host, `prefetch=False` skips book
downloads and leaves funding prefetch enabled. For repeated runs over the
same instruments and window, fetch and validate funding once, then skip both
downloads on each run.

```python
client.prefetch_funding(batch)
result = client.run_simulation_batch(batch, prefetch=False, prefetch_funding=False)
```

`client.prefetch_funding` uses `target/release/funding_sync` on the research
host. Pass `binary=` to override its path. Replay still checks coverage on
every run. To stage funding alongside book quality checks, use
[`--funding-spec`](../market-data-quality.md#stage-funding-for-a-simulation).

### Fill categories

`instr_stats.<instrument>.fills_by_category` splits an instrument's fills by how
they came about, with the `num_fills` and `volume` (in base units) of each. It is
always there. Every fill is in exactly one category:

| Category | The fill | What it helps answer |
| --- | --- | --- |
| `passive_not_canceling` | Our order was resting, and the Strategy had not sent a cancel or modify for it when the fill arrived | Are the quotes good? |
| `passive_canceling` | Our order was resting, but the Strategy had already sent a cancel or modify for it | What does canceling too slowly cost? |
| `aggressive_gtc` | A GTC (Good-Til-Canceled) order crossed the book on arrival, because it was late or priced through the book | What do quotes that take instead of resting cost? |
| `aggressive_ioc` | An IOC (Immediate-or-Cancel) order, which only ever takes | Is an Aggressor's edge real? |
| `unknown` | A GTC order's fill, where the venue did not say whether it was passive or aggressive | How much of the split is missing? |

The first four are always listed. `unknown` is listed only when it has fills,
which never happens in a simulation: only some live venues do not say which side
a fill was on. Such a fill may be a late order that took, so it is not counted as
passive.

When the liquidity is known, it and the order type decide the category:

| | Passive, not canceling | Passive, canceling | Aggressive |
| --- | --- | --- | --- |
| **ALO** (`post_only: true`) | `passive_not_canceling` | `passive_canceling` | Impossible |
| **GTC** | `passive_not_canceling` | `passive_canceling` | `aggressive_gtc` |
| **IOC** | Impossible | Impossible | `aggressive_ioc` |

- **A partial fill does not stop a cancel,** so one order can count in
  `passive_canceling` more than once.
- **An aggressive fill stays aggressive** even if the Strategy had already sent
  a cancel for its order.

For what each category's fills were worth, turn on
[markouts](#fill-markouts-in-simulations).

### Why a run stopped trading

A Strategy can stop trading long before the replay ends, for example after a
large loss or too many rejected orders. Its PnL then covers only the time before
that, so check the summary before you compare it with another run:

| Field | What it tells you |
| --- | --- |
| `stopped_mode` | The run ended in `Stopped` mode. It sent no new order after `at_ns`. |
| `reduce_position_mode` | From `at_ns`, the Strategy only reduced its position. It moves to `Stopped` mode once flat. |
| `missing_books` | A book the Strategy needs was lost and never came back. |
| `paused` | How long the Strategy could send no new order without being in `Stopped` mode. |

For example, this Strategy reached its `drawdown_reduce` limit, sold what it
held, and stopped a minute later:

```json
{
  "reduce_position_mode": {
    "at_ns": 1792421340000000000,
    "cause": "drawdown_reduce",
    "reason": "drawdown 50.1200 reached drawdown_reduce 50"
  },
  "stopped_mode": {
    "at_ns": 1792421400000000000,
    "cause": "flat",
    "reason": "flat in ReducePosition"
  },
  "paused": {"feeds_invalid": {"count": 2, "seconds": 3.5}}
}
```

Other causes of `stopped_mode` are `drawdown_shutdown`, `submit_rejects` and
`rate_limited`. For rejects, `submit_reject_reasons` in `instr_stats` says what
the venue refused.

`paused` splits the time by cause:

- **`feeds_invalid`**: a feed the Strategy needs had
  [no valid data](../architecture/feed-validity.md), such as a missing, crossed
  or silent book.
- **`pnl_marks_invalid`**: the Strategy was in a `*Paused`
  [mode](../glossary.md#strategy-status). Its PnL mark was invalid, or had not
  been valid again for `pnl_mark_resume_delay_seconds`.
- **`outside_trading_hours`**: the Strategy's `trading_hours` were closed.

No moment counts twice. A book lost for 5 seconds with a 10-second resume delay
gives 5 seconds of `feeds_invalid`, then 10 of `pnl_marks_invalid`. Time before
the first market data of the run, or in `Stopped` mode, is not counted.

These fields are left out when there is nothing to report, and they never change
a result.

### Fill markouts in simulations

Fill markouts are off by default so existing configs and run times stay
unchanged. Set `include_markouts=True` on `StrategySimulation` or
`StrategySimulationBatch` to score every fill against the Strategy's PnL mark
at `0`, `1`, `2`, `4`, `8`, `16`, `32`, `64`, `128`, and `256` seconds after
fill receipt. The PnL mark is `pnl_mark_signal`, or when unset, each traded
instrument's own `Microprice` with `exclude_own_orders: true`:

```python
simulation = StrategySimulation(
    ...,
    include_markouts=True,
)
result = simulation.run(repo)
print(result.summary["max_drawdown"])
stats = result.summary["instr_stats"]["KURU2.MONUSDC"]
print(stats["pnl_mark_signal"])
for row in stats["markouts"]:
    print(row["horizon_seconds"], row["num_fills"], row.get("net_markout_bps"))
```

Each entry in `instr_stats.<instrument>.markouts` reports `horizon_seconds`,
`num_fills`, `num_unmarked`, `notional_quote`, `markout_quote` (gross, before
fees), `fee_quote` (covering only the fills scored at that horizon), and
`net_markout_bps` (`(markout_quote - fee_quote) / notional_quote * 10_000`,
omitted when `num_fills == 0`). Both `max_drawdown` and `markouts` are before
gas, like `pnl` and unlike `pnl_after_gas`. Enabling `include_markouts` never
changes strategy decisions, fills, or CSV outputs.

A fill too close to the end of the simulation to reach a horizon is counted in
that horizon's `num_unmarked` instead. For example, a fill 100 seconds before
the end is scored through `64` seconds but not at `128` or `256`. Check
`num_unmarked` before comparing horizons: in a short simulation, the long ones
can cover far fewer fills than the short ones.

Each entry also has `by_category`, which splits its fills into the same
[fill categories](#fill-categories). The counts and sums add up to the entry's
own. The first four are always there, and `unknown` only when it has fills, marked
or not. Each has `num_fills`, `num_unmarked`, `notional_quote`, `markout_quote`,
`fee_quote` and `net_markout_bps` (omitted when its `num_fills` is `0`):

```python
row = stats["markouts"][3]  # 4 seconds
for category, fills in row["by_category"].items():
    print(category, fills["num_fills"], fills.get("net_markout_bps"))
```

- **Compare categories at 1 second or later.** At `0` seconds a passive fill has
  usually just earned part of the spread and an aggressive one has just paid it,
  so the gap between them says little about which fills were good.
- **To see what latency costs,** compare runs that differ only in
  `latency_model`. With `non_alo_submit_ms` at `0`, most `aggressive_gtc` fills
  left are from quotes priced through the book.

`instr_stats.<instrument>.pnl_mark_signal` names the Signal the fills were
marked to. When comparing Strategies by markout, check that it matches: a
different mark changes the numbers even for identical fills. See
[Fill Edge vs. Markouts](post-trade-analysis.md#fill-edge-vs-markouts).

### Statistical significance of PnL

A strategy that holds a position gains and loses as the price moves, so one PnL
number can be mostly noise. Set `pnl_period_s=3600` to see how much PnL changed in
each hour, and how the total compares with how much those changes vary:

```python
periods = result.summary["pnl_periods"]
print(sum(periods["changes"]), periods["total_std"], periods.get("t_stat"))
```

- **`total_std`** is the PnL volatility over the whole run: the standard deviation
  of the total PnL. A PnL of $119 with a volatility of $171 says little. $60 with
  $39 says more.
- **`t_stat`** is the total divided by `total_std`. As a rule of thumb, if
  `abs(t_stat)` is below about 2, the PnL is hard to distinguish from zero.
  A large negative value is evidence of a loss. If you tried many settings, the
  best one needs a higher `t_stat` because of selection bias. The summary omits
  `t_stat` when every period changed by the same amount, as in a run with no
  starting inventory and no fills.
- **Choose a period longer than most positions last,** and a run with at least 20
  to 30 of them. The formula assumes that one period says nothing about the next.
- **To compare two strategies,** run them in one batch and look at the difference
  in each period. That removes the price moves they share:

```python
from statistics import mean, stdev

a, b = (batch.summary["strategies"][name]["pnl_periods"]["changes"] for name in ("a", "b"))
gaps = [x - y for x, y in zip(a, b)]
spread = stdev(gaps)  # zero if both did exactly the same
print(sum(gaps), mean(gaps) / spread * len(gaps) ** 0.5 if spread else None)
```

A high `t_stat` doesn't make up for a simulator that is wrong. It only covers
how PnL varied within this run, so also
[stress-test the simulator settings](#stress-test-simulator-settings) and test on
days you didn't use to choose the strategy.

A last period cut short by the end of the run is left out. While an instrument has
no valid mark, all positions are valued at the last marks from when each had one.
Like `pnl`, the changes don't include gas or rewards.

### Compare strategies without drawdown limits

A Strategy's [drawdown limits](../concepts/strategies/README.md#drawdown-thresholds)
are mainly a production safeguard: after a large enough loss from its highest
PnL, the Strategy only reduces its position, then stops. In production, a
person can look at what happened and restart it. Nobody does that in a
simulation, so one early loss can cut short the rest of the replay. Suppose two
similar Strategies replay the same volatile day, and one touches its limit at
06:30. It misses the rest of the day, so the results compare 6 hours of trading
with 24.

Set `ignore_drawdown_limits=True` on `StrategySimulation` or
`StrategySimulationBatch` to turn both limits off for every case:

```python
simulation = StrategySimulation(
    ...,
    ignore_drawdown_limits=True,
)
result = simulation.run(repo)
print(result.summary["max_drawdown"])
```

The Strategy JSON files keep their limits, and `max_drawdown` reports the
largest drawdown over the whole window, so you can still reject a Strategy
that loses too much. The summary also has `ignore_drawdown_limits: true`, so a
saved result shows that its limits were off: its PnL can include a recovery
that a live Strategy would have missed after stopping.

| You want to | `ignore_drawdown_limits` |
| --- | --- |
| Compare parameters, valuations, or a new Strategy with the current one | `True` for every Strategy compared |
| Check the exact Strategy you plan to run live | `False` (the default) |
| Choose or test the limits themselves | `False` |

## Compare Parameterizations

Use `StrategySimulationBatch` to replay several Strategies over the same
window. It reads market data and evaluates the union of all Signals once, then
fans the signal context out to each case; each case has its own order manager
and simulator copy, so cases do not take each other's simulated liquidity.
Each case gets the same result as running it alone, even when the others read
different feeds or clocks.

```python
from monte.strategy import SimulationCase, StrategySimulationBatch

cases = []
for edge_bps in [1, 2, 4, 8]:
    strategy = Strategy(
        actors=[
            Quoter(
                valuation=valuation,
                instrument="KURU2.MONUSDC",
                quantity=1_000,
                iterations_widen=1,
                iterations_max=3,
                baseline_edge_bps=edge_bps,
                prop_skew_entry=0,
                prop_skew_exit=0,
                prop_maintain=0,
            )
        ],
        pnl_mark_signal=valuation,
        pnl_monitor_params={
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1_000,
        },
    )
    name = f"edge_{edge_bps}bps"
    cases.append(
        SimulationCase(
            name=name,
            strategy=strategy,
            # Summary only; pass CSV names to write rows too.
            output=SimulationOutput(repo / "target/sim_batch" / name),
        )
    )

batch = StrategySimulationBatch(
    cases=cases,
    market_data_root=repo / "tests/fixtures/market_data",
    start_ns=1792421220000000000,
    end_ns=1792421820000000000,
    simulator=SimulatorConfig(
        "KURU2.MONUSDC",
        ConstantReceive(alo_submit_ms=400, non_alo_submit_ms=400, cancel_ms=400),
    ),
    instruments=["KURU2.MONUSDC"],
    tick_sizes={"KURU2.MONUSDC": 0.000001},
)

batch_result = batch.run(repo)
print(batch_result.summary["strategies"])
```

## Stress-Test Simulator Settings

A backtest's PnL depends on simulator assumptions such as order latency and how
the queue ahead of a resting order shrinks on a level venue. Use `StressTest`
to run every Strategy in a `StrategySimulationBatch` under several named
simulator scenarios in one batch, then compare which Strategies hold up:

```python
from monte.strategy import ConstantReceive, SimulatorConfig, StressTest

inst = "KURU2.MONUSDC"
stress = StressTest(
    batch,
    scenarios={
        "fast": SimulatorConfig(
            inst,
            ConstantReceive(alo_submit_ms=200, non_alo_submit_ms=200, cancel_ms=200),
        ),
        "base": SimulatorConfig(
            inst,
            ConstantReceive(alo_submit_ms=400, non_alo_submit_ms=400, cancel_ms=400),
        ),
        "slow": SimulatorConfig(
            inst,
            ConstantReceive(alo_submit_ms=800, non_alo_submit_ms=800, cancel_ms=800),
        ),
    },
    base="base",
)
report = stress.run(repo)
print(report.table())
```

On venues that send price levels (L2), `level_queue_model` can also be varied
as a scenario: for example `RiskAverseQueue()` alongside the default
`PowerQueue()`. For Pendle limit orders, also compare
`PendleFrontQueue()`, which joins ahead of the quantity shown at the same rate.
When many fills come from the book crossing a quote before any trade reaches it
(`num_book_cross_fills`), add a scenario with
[`fill_on_book_cross=False`](../concepts/simulator-fill-model/level-venues.md#turning-book-cross-fills-off).

The report prints each Strategy's PnL in the `base` scenario, its lowest and
highest PnL across scenarios, whether the sign flips, how many scenarios it
won (ties share the win), and its **worst gap to the best strategy** (the
largest deficit behind the scenario winner — the smallest worst gap points to
the safest choice when you do not know which simulator setting is true). It
uses `pnl_after_gas` when the summary includes gas and `pnl` otherwise, and
keeps every `(strategy, scenario)` summary in `report.summaries` so you can
compare markouts or fill counts too.

Keep three points in mind when choosing and reading scenarios:

- **Pick plausible settings.** Extreme latencies or queue settings always
  produce wide ranges. Reasonable starting points are latencies bracketing
  your measured round-trip time (for example 5 ms, 50 ms, and 200 ms) paired
  with the default queue model (`power`, exponent `2`) and `risk_averse`.
- **Not a confidence interval.** The range measures sensitivity to simulator
  assumptions, not statistical uncertainty, and does not replace testing on a
  longer sample.
- **Not mainly a speed feature.** A batch keeps scenario results together in
  one run, rather than serving primarily as a speedup over separate batches.

Stress outputs and the default stress config are written under
`<common parent>/stress` (or `output_dir` if you pass one to `StressTest`).

For remote runs, call `expanded = stress.to_batch()`, pass `expanded` to
`run_simulation_batch(...)`, and build the report with `stress.report(result)`.

## Outputs

`simulation.run(...)` returns a `SimulationResult`:

- `summary`: parsed summary JSON with aggregate counts, PnL, and
  per-instrument stats. Single-case top-level fields are `num_actions`, `pnl`,
  `max_drawdown` (the largest `StrategyMetrics.drawdown` observed during the
  run, omitted if the strategy never produced valid metrics), `closed_usd`
  (cash flow in quote currency including any funding, excluding unrealized
  open-position value), and `instr_stats` (which includes per-horizon
  `markouts` when `include_markouts=True`); a batch summary maps each case name
  to its summary under `strategies`.
- `summary_json`: the path of the same summary on disk, `summary.json` in the
  run's directory. Every run writes it; a batch writes each case's own summary
  in that case's directory. If one case's directory contains all the others
  (such as `run/` for a baseline and `run/tuned/` for a tuned variant), a remote
  batch's `run/summary.json` holds only that outer case. Use
  `result.summary["strategies"]` to read every case.

`SimulationOutput(directory, csvs)` names the directory for the run's
`simulation.json`, `strategy.json`, and `summary.json`, and which CSVs to write there as
`<name>.csv`: any of `"actions"`, `"responses"`, `"fills"`, and `"states"`
(`SIMULATION_CSVS`). It writes none by default, leaving the summary as the
whole result; `{"fills", "states"}` is a common choice. A relative directory
starts at Python's working directory, not the repository. `result.actions_csv`,
`result.responses_csv`, `result.fills_csv`, and `result.states_csv` are each
the file's path, or `None` when the run did not write it. Before running, a
simulation deletes any of those four CSVs and any `summary.json` already in
the directory, so a rerun that asks for fewer, or fails, leaves none from the
earlier run behind; other files there are kept.

- `actions_csv`: Strategy submits, cancels, modifies, and IOC submits with
  decision context, including `position_instr`, the instrument position at the
  action. For packet-driven actions, `trigger_exchange` and `trigger_instrument`
  identify the feed that drove the decision, which can differ from the traded
  instrument. External archives also supply `trigger_channel`,
  `trigger_publisher_session_id`, `trigger_publisher_sequence` and
  `trigger_source_sequence` when recorded. Use the same
  [packet identifiers as live actions](../operations/live-strategies.md)
  to compare decisions. Native archives lack the publisher envelope.
  Unavailable fields and triggers for actions without a packet stay blank.
- `responses_csv`: simulated `accepted`, `rejected`, `cancel_accepted`,
  `cancel_rejected`, and `expired` rows: every response but fills.
- `fills_csv`: `fill` rows, with the same columns as `responses_csv`,
  including `position_instr_after_fill`.
- `states_csv`: one row when the run is ready and one per Strategy mode
  change (for example `normal` to `normal_paused`), with PnL, high-water mark
  (peak PnL reached so far), drawdown (`high-water mark - current PnL`), fair
  value, and fair value validity at that moment. Positions are per instrument,
  so they are in the action and fill CSVs instead.

Read the paths with `csv.DictReader`, pandas, DuckDB, or any CSV reader. Row
contents are described in [Post-Trade Analysis](post-trade-analysis.md).

To follow every response in order, concatenate `responses_csv` and
`fills_csv` (they share columns) and sort by `timestamp`. Order IDs in every
file are numbered the same whichever CSVs a run writes, so
`internal_order_id` joins rows across files.

## Validation

Simulated PnL is after trading fees at the instrument's default tier, or
`fees_bps`, but before gas. Include gas in a separate cost analysis for
on-chain venues.

Before live trading:

- Simulate on a period out of sample from fitting.
- Review valuation outliers and the share of time the valuation is invalid;
  repeated issues often point to Signal behavior that should be understood
  before promotion.
- Inspect action and response records for bad fills, unexpected cancels, and
  periods where the Strategy was active with stale or invalid fair value.
- Use interesting fills as starting points in [Signal Viewer](signal-viewer.md).
- Compare performance across liquidity regimes with
  [Market Stats](../operations/market-stats.md).

## Simulating Each Venue

Settings that have matched live trading, by venue. Set latencies from what
the live host measures, not by fitting simulated volume to live.

- **Recordings made while your strategy traded show its own orders,** and a
  simulation over them queues behind those orders, so it fills less than
  live did.

### Hyperliquid

- **Simulate on venue time** (`ConstantVenue`).
- **Request latencies** (`alo_submit_ms`, `non_alo_submit_ms`, `cancel_ms`):
  the median trip
  from the strategy's host to the venue; see
  [Hyperliquid order entry timestamps](../venues/order-entry/hyperliquid.md#timestamps).
  225 ms from the tok colo.
- **`response_ms`:** the median from a fill's Hyperliquid time to
  the strategy receiving it. 230 ms from the tok colo.
- **Replay the colo the strategy trades from:** the feed's delay differs by
  colo.
