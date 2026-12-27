# Your First Custom Experiment (Local)

You just ran [Quickstart](../quickstart.md) (`examples/local_quickstart.py`).
Before setting up a cloud server or Postgres database, you can use the repo's
bundled 30-minute multi-venue test data (`tests/fixtures/market_data`) as a fast
local sandbox to compare fair-value Signals, sweep strategy parameters, and
inspect fills.

> **New to trading terminology?** Terms like *basis*, *bps*, *spread*, *skew*,
> *fair value*, *maker/taker*, and *markout* are explained in the
> [Trading & Market-Making Primer](../trading-primer.md) and
> [Glossary](../glossary.md).

## What You'll Build

[`examples/first_experiment.py`](../../examples/first_experiment.py) (stdlib
only) tests **both core levers** of quant research in a single
`StrategySimulationBatch` pass:

1. **Part 1 — Compare five fair-value Signals** (holding `Quoter` fixed at
   `4 bps`, no skew):
   - `local_midpoint`: `Midpoint("KURU2.MONUSDC")` baseline.
   - `cex_midpoints`: equal blend of Coinbase, Binance, and Bybit midpoints.
   - `cex_microprice_depth`: size-aware `Microprice` + `PriceForSize(25k)` blend.
   - `spread_guarded`: gates `cex_microprice_depth` with `Cond(..., Invalid())`
     whenever the local spread exceeds `30 bps` (demonstrating Signal validity).
   - `anchored_blend`: blends `70%` local midpoint + `30%` cross-venue depth to
     reduce raw cross-venue basis offset.
2. **Part 2 — Sweep `Quoter` edge (`2`, `4`, `6`, `8` bps)** with inventory
   skew (`prop_skew_entry=0.3`, `prop_skew_exit=0.15`) on `anchored_blend`.

## 1. Run the experiment script

Run it directly from the repo root:

```sh
python3 examples/first_experiment.py
```

It replays the 15-minute held-out test-data window once for all 9 cases and
prints both tables:

```text
=== Part 1: Valuation Comparison (4 bps, no skew) ===
Case                        PnL ($)   Fills     Pass Vol    End Pos
-------------------------------------------------------------------
local_midpoint                -0.71      22       60,192    -16,599
cex_midpoints                -13.48      17       15,425   -104,031
cex_microprice_depth         -10.16      20       15,425   -101,488
spread_guarded                -9.26      20       15,425   -101,488
anchored_blend                -2.35      17       55,468    -49,985

=== Part 2: Edge Sweep on anchored_blend (with skew) ===
Case                        PnL ($)   Fills     Pass Vol    End Pos
-------------------------------------------------------------------
skew_edge_2bps                -3.74      31       75,468    -75,516
skew_edge_4bps                -2.84      14       55,615    -50,131
skew_edge_6bps                -1.05      10       36,035    -10,897
skew_edge_8bps                -0.67       8       16,035    -10,897
```

- **`Pass Vol`**: total base units (`MON`) traded via passive (maker) orders.
- **`End Pos`**: ending net base inventory (`-` means short, `+` means long,
  `0` means flat).
- **Why every PnL is negative:** these are un-fitted, hand-crafted baselines
  replayed over a single 15-minute window after maker fees. The goal here is
  **relative comparison** — seeing how basis, validity guards, and edge/skew
  settings move PnL, volume, and inventory before fitting a real model.

> **Tip:** Prefix with `MONTE_CARGO_PROFILE=release` when running larger
> datasets (5–7× faster, identical output).

### What the numbers teach you

- **Watch out for cross-venue basis:** **basis** is a persistent price offset
  between two venues or contract types (here Coinbase quotes in USD and
  Binance/Bybit perpetuals trade at an offset to spot `KURU2.MONUSDC`). When
  your blended CEX fair value sits persistently below the local book, the
  Quoter posts its asks too cheaply (below the local market) and its bids too
  far below the touch — so takers repeatedly lift its asks while its bids
  rarely fill, piling up `-104,031` short inventory and losing `$13.48`.
  Blending raw cross-venue prices without adjusting for basis skews your
  resting orders to one side — which is why real valuations either anchor/fit
  weights (as in `examples/local_quickstart.py`) or use ratio-adjusted recipes
  like `AutoRatioRelativePriceFitSignal` ([Fitting A Model](fitting-a-model.md)).
- **Validity guards work live and in sim:** `spread_guarded` uses
  `Cond(spread_ok, valuation, Invalid())` so the Quoter automatically pulls its
  resting orders whenever the local spread widens past `30 bps`.
- **Edge trades volume for safety:** in Part 2, widening `baseline_edge_bps`
  from `2` to `8` bps cuts `Pass Vol` from `75,468` to `16,035`, shrinks ending
  inventory from `-75,516` to `-10,897`, and improves PnL from `-$3.74` to
  `-$0.67`.

## 2. How the valuations are built

```python
from monte.signals import (
    BookField,
    Cond,
    Expression,
    Invalid,
    LinearCombination,
    Microprice,
    Midpoint,
    PriceForSize,
)

local_midpoint = Midpoint("KURU2.MONUSDC")
cex_microprice_depth = LinearCombination(
    weights=[0.5, 0.3, 0.2],
    signals=[
        Microprice("COINBASE.MONUSD"),
        PriceForSize("BINANCE.MONUSDTP", target_qty=25_000, max_depth_bps=200),
        Midpoint("BYBIT.MONUSDTP"),
    ],
)

bid = BookField("KURU2.MONUSDC", side="bid", field="price")
ask = BookField("KURU2.MONUSDC", side="ask", field="price")
spread_ok = Expression("10000 * (s1 - s0) / ((s1 + s0) / 2) <= 30.0", [bid, ask])

anchored_blend = Cond(
    spread_ok,
    LinearCombination(weights=[0.7, 0.3], signals=[local_midpoint, cex_microprice_depth]),
    Invalid(),
)
```

Open [`examples/first_experiment.py`](../../examples/first_experiment.py) to
see the full script, including `StrategySimulationBatch` setup.

## 3. Inspect the outputs

Each case writes its own directory under `/tmp/my_first_experiment/<case>/`:

- `fills.csv` — every fill with timestamp, side, price, quantity, fee, and
  resulting position.
- `actions.csv` — every order submit/cancel decision and the fair-value signal
  that produced it.
- `summary.json` — summary PnL, `max_drawdown`, volumes, and order counts
  (plus per-horizon fill `markouts` when `include_markouts=True`).

To evaluate whether your fills were profitable *after* the fill (pass
`include_markouts=True` on `StrategySimulation` or `StrategySimulationBatch`,
as described in
[Fill markouts in simulations](build-a-strategy.md#fill-markouts-in-simulations))
and see which files answer which debugging questions, see
[Post-Trade Analysis](post-trade-analysis.md).

## 4. Ideas to try next

- **Remove the basis offset properly:** try `AutoRatioRelativePriceFitSignal`
  from `monte.fit_signals` or fit weights on the first 15 minutes using
  `examples/build_strategy.ipynb` and [Fitting A Model](fitting-a-model.md).
- **Add an `Aggressor`:** pair an [Aggressor](../concepts/actors/aggressor.md)
  (an Actor that sends aggressive IOC orders to take liquidity when the book
  crosses far enough through `fair_value`) with `Quoter` inside
  `Strategy(actors=[...])`.
- **Browse more Signals:** see the [Signal Library](../signals/README.md) and
  [Fit Signals](../signals/fit-signals.md) for `TradeFlowImbalance`,
  `TopOfBookImbalance`, `VolumeClockedEMA`, and `BollingerBand`.
- **Scale up to real recorded data:** set up a cloud host with
  [Production Setup](../operations/production-setup.md).
