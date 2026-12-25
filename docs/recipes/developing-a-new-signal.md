# Developing a New Signal: PassiveOFIImpulse

[Writing A New Signal](../core-workflow/writing-a-new-signal.md) covers the
Rust and Python APIs for adding a Signal. This walkthrough shows how we
researched and built [`PassiveOFIImpulse`](../signals/passive-ofi-impulse.md)
on real market data.

Sometimes a price move up happens because of a buy trade. Other times it
happens because bids get added to the book or offers get cancelled. We wanted
a Signal that captures that passive book activity quantitatively — passive
**Order Flow Imbalance (OFI)**.

To get there, we followed an exploration loop:

1. **Look at concrete examples** of how the book moves before price ticks, and
   see what our existing Signals already catch.
2. **Draft a formula** to measure that passive activity, kept small in Rust so
   we can test variations quickly in Python.
3. **Measure predictive power** on real recordings, trying both different
   *formulations* (how we define the measurement) and different
   *parameterizations* (depth scope, decay horizons, transforms).
4. **Iterate across multiple instruments** to see what generalizes, then
   harden the winning version in Rust and pin it with tests.

A Signal is only as useful as the predictive power of its best-parameterized
version, so each section below walks through one stage of that loop —
including the bugs we caught and the ideas we dropped along the way.

## Contents

- [1. Look at Examples: What Happens Before a Move?](#1-look-at-examples-what-happens-before-a-move)
- [2. Draft the First Formula and Evaluation Harness](#2-draft-the-first-formula-and-evaluation-harness)
- [3. Measure Predictive Power and Iterate Across Instruments](#3-measure-predictive-power-and-iterate-across-instruments)
- [4. Harden the Winning Formula in Rust](#4-harden-the-winning-formula-in-rust)
- [5. Lock Down Behavior With Tests](#5-lock-down-behavior-with-tests)
- [6. The Final Signal: What We Shipped and How to Aggregate It](#6-the-final-signal-what-we-shipped-and-how-to-aggregate-it)
- [Checklist for Your Next Signal](#checklist-for-your-next-signal)

---

## 1. Look at Examples: What Happens Before a Move?

We start by looking at what our current valuation models already predict and
the residual they still miss.

Some of an instrument's short-term price action is driven by moves on faster
reference venues (`lead_mids`, leader venues' midpoints relative to this
instrument's midpoint), and some is driven internally by activity on its own
book (`own_imb`, own-book top-of-book imbalance `Microprice - Midpoint`). Even
with both in the model, a large residual remains unexplained. We wanted to see
how much of that residual we could predict with a new Signal that measures
passive book additions and cancellations.

Measuring a price change while it is happening is straightforward. Predicting
a *future* price change over the next 1–10 seconds is hard, so a Signal that
adds real forward predictive power on top of our existing baseline is
genuinely useful.

### A 200 ms Book Trace

Here is an illustrative 200 ms sequence on a liquid centralized exchange when
true value ticks up by 1–2 bps:

| Time | Book event | `Midpoint` (`lead_mids`) | `Trade` impulse | `PassiveOFI` (`queue_cancel`) |
| --- | --- | ---: | ---: | ---: |
| `0 ms` | BBO is `3000.00 × 50` / `3000.01 × 40` (bid price × size / ask price × size) | `3000.005` (`0 bps`) | `0` | `0` |
| `40 ms` | Fast market makers spot an outside move and pull `32` off the `3000.01` ask to avoid getting sniped (filled at a stale price by a faster taker) | `3000.005` (`0 bps`) | `0` | **`+32`** |
| `110 ms` | Another market maker adds `20` to the `3000.00` bid | `3000.005` (`0 bps`) | `0` | `+20` (`queue_add`) |
| `180 ms` | A taker sweeps (aggressively fills all remaining size at) the last `8` at `3000.01`; BBO ticks to `3000.01 / 3000.02` | **`3000.015`** (`+0.33 bps`) | `+8` | `0` (trade excluded) |

At `40 ms`, `lead_mids` is still flat because the ask level has not broken
(been completely cleared) yet. `TradePacketAccumulatorImpulse` is still zero
because no trade has printed. `Microprice` sees a thin ask, though it cannot
tell whether that ask has been thin for ten seconds or five market makers just
pulled their quotes at once.

Nothing in the library measured signed passive flow: limit-order additions and
cancellations near the touch (the BBO — best bid and best ask) with aggressive
trades removed. On centralized exchanges, those passive book updates happen far
more often than trades and frequently appear before midpoint moves.

Two rules before writing code (see
[Signal Research Best Practices](../core-workflow/signal-research-best-practices.md)
for the full protocol):

- **Separate contemporaneous R² from forward R².** High R² over the same
  10-second window confirms the flow moves prices concurrently. A trading
  model needs forward, out-of-sample lift over the next 1–10 seconds.
- **Use real recordings for research.** The data under
  `tests/fixtures/market_data/` is synthetic CI test data. Use it to verify
  signs and edge cases, and run all empirical tests on real recordings on a
  research host.

---

## 2. Draft the First Formula and Evaluation Harness

Next, we draft the simplest formula that measures passive additions and
cancellations, and build a fast way to test different parameterizations.

### What the v1 Formula Computes

On each market-data packet, v1 compares the order book before and after the
update, subtracts any quantity filled by trades in that packet, and sums
signed passive changes (`+` for upward buying pressure — bid additions and ask
cancellations; `-` for downward selling pressure — bid cancellations and ask
additions). We started with two spatial scopes and two units:

- **BBO mode (`band_bps = 0`, Cont–Kukanov–Stoikov):** looks only at the best
  bid and best ask. If the best bid steps up, the full new bid size counts as
  an add; if it steps down, the full old bid size counts as a cancel; if the
  price stays put, it takes `q_new - q_prev` (and the mirror image on the
  ask).
- **Band mode (`band_bps > 0`, e.g. `15`):** diffs every bid and ask level
  within `±band_bps` of the pre-update midpoint (`ΔOFI = Σ_bid Δq - Σ_ask Δq`).
- **Units (`notional` vs. `normalized`):** `notional` measures dollar volume
  (`price * Δqty`); `normalized` divides dollar OFI by resting depth in the
  same scope so values stay comparable across quiet and busy books.
- **Component (`net`):** v1 summed passive adds and passive cancels into a
  single signed number.

### Keep the Rust Primitive Small and Compose in Python

Instead of putting bucketing and smoothing inside Rust, we emit this
packet-level impulse (`PassiveOFIImpulse`) and compose it with existing
Signals in Python (`Accumulator`, `EMA`, `WeightedEMA`, `Expression`,
`LinearCombination`, `EOPSignalSampler`). That lets you sweep decay horizons
and compare parameterizations without recompiling Rust.

```mermaid
flowchart LR
    MU["Book & trade updates in packet"] --> Imp["PassiveOFIImpulse\n(accumulates packet_ofi)"]
    Imp --> EOP["Before-EOP consumers\n(Accumulator, EOPSignalSampler)"]
    EOP --> AP["on_after_packet\n(resets impulse to 0.0)"]
```

To turn the impulse into a time-decayed EMA at any horizon in Python, wire
`Accumulator`, `TimeClock`, and `EMA` together:

```python
import math
from monte.signals import Accumulator, Constant, EMA, PassiveOFIImpulse, TimeClock

def passive_ofi_ema(
    instrument: str,
    horizon_s: float,
    dt_s: float = 0.1,
    **ofi_kwargs,
) -> EMA:
    clock = TimeClock(dt_s)
    impulse = PassiveOFIImpulse(instrument, **ofi_kwargs)
    bucket = Accumulator(
        input_signal=impulse,
        snap_signal=Constant(1.0),  # always nonzero: accumulate every packet's impulse
        reset_signal=clock,
    )
    alpha = 1.0 - math.exp(-dt_s / horizon_s)
    length = max(2.0, round(2.0 / alpha - 1.0, 2))  # EMA uses alpha = 2 / (length + 1)
    return EMA(input=bucket, clock=clock, length=Constant(length))
```

On each `TimeClock` tick, `on_time_clock` updates `EMA` while `bucket` still
holds the completed interval's sum. Then `on_before_end_of_packet` resets
`bucket` to `0.0` for the next interval.

### Start With a Linear Evaluation Harness

Start with OLS or Ridge regression. A linear model makes wrong signs, tail
outliers, and redundancy with the baseline obvious right away, and production
valuations in `monte` are linear combinations.

Once `SignalSampling.run(...)` (with `MONTE_CARGO_PROFILE=release`) writes
1-second rows to CSV, you can measure incremental OOS ΔR² over your baseline
in about 25 lines:

```python
import numpy as np
from sklearn.linear_model import RidgeCV
from sklearn.preprocessing import StandardScaler

def expanding_cv_delta_r2(df, base_cols, new_cols, target_col, split_idxs, purge_rows=60):
    deltas = []
    for split in split_idxs:
        # Drop purge_rows (60s) before val so forward lookahead targets do not leak across the split.
        train = df.iloc[: split - purge_rows]
        val = df.iloc[split:]
        y_tr, y_va = train[target_col].to_numpy(), val[target_col].to_numpy()
        ss_tot = np.sum((y_va - y_va.mean()) ** 2)

        def eval_cols(cols):
            scaler = StandardScaler()
            X_tr = scaler.fit_transform(train[cols].to_numpy())
            X_va = scaler.transform(val[cols].to_numpy())
            model = RidgeCV(alphas=np.logspace(-1, 5, 13)).fit(X_tr, y_tr)
            pred = model.predict(X_va)
            return 1.0 - np.sum((y_va - pred) ** 2) / ss_tot

        deltas.append(eval_cols(base_cols + new_cols) - eval_cols(base_cols))
    return float(np.mean(deltas))
```

A quick note on scale for 1-second crypto returns: most of a 1-second return
is unpredictable future news and random order flow. On top of
`own_imb + lead_mids`, an incremental OOS ΔR² of `+0.5%` to `+3.0%` over
hundreds of thousands of rows is a strong gain. `+0.02%` is noise. Negative
OOS R² means predictions are worse than zero, usually from overfitting or
unclipped outliers.

---

## 3. Measure Predictive Power and Iterate Across Instruments

Now we run the exploration loop on real recordings: verify our draft formula,
fix what breaks, try better formulations and parameterizations, and test
across multiple instruments to see what generalizes.

Here is the full sequence of changes we made in this loop:

| Problem we saw | What it looked like in the data | What we changed |
| --- | --- | --- |
| Aggressive fills | Double-counted `TradePacketAccumulatorImpulse` | Subtract same-packet trades with the leading-trade identity |
| Target bounce | Inverted `t = -18` to `-46` weights | Target `Microprice(t + h) - Midpoint(t)` instead of `ΔMicroprice` |
| Thin-book spikes | `10,000+` outliers blew up OOS MSE | Normalize by `max(prev_depth, new_depth)` |
| Passive adds diluted cancels | 40–55% contemporaneous R², weak forward R² | Split `add` and `cancel` into separate components |
| Whale tails (rare huge orders dominating variance) & fixed-bps mismatch | High variance; `15 bps` is 50 levels on ETH vs. 1–2 on alts | Add `power = 0.5` and rank-weighted `levels = 3` |
| Post-tick overlap & slow EMAs | Flat on Bybit ETH (`+0.03%`) and SOL (`-0.003%`) | Split `queue` vs. `reprice` and add `100ms`/`500ms` EMAs |

All experiments below follow
[Signal Research Best Practices](../core-workflow/signal-research-best-practices.md):
real multi-day recordings, strict chronological splits, inner-CV Ridge, and
locked holdouts.

### 3.1 Sanity-Check the First Formula on Contemporaneous Moves

First, we checked whether our v1 formula even explains price changes over the
*same* 10-second window. If passive OFI cannot explain contemporaneous moves,
either the code has a bug or the hypothesis is wrong.

Across 48 hours of MON recordings (`2026-12-05` and `2026-12-06`,
`N = 17,218` non-overlapping 10-second windows per venue),
`PassiveOFIImpulse` explained 2.5×–15× more contemporaneous variance than
aggressive trade flow:

| Venue | Trade Flow R² | `PassiveOFI` (notional, 15 bps) | `PassiveOFI` (normalized, 15 bps) |
| --- | ---: | ---: | ---: |
| `BINANCE.MONUSDTP` | 16.5% | **54.6%** | 44.9% |
| `BYBIT.MONUSDTP` | 11.8% | **52.7%** | 29.1% |
| `BYBIT.MONUSDT` | 6.8% | **42.3%** | 37.5% |
| `COINBASE.MONUSD` | 3.4% | 12.4% | **19.2%** |
| `OKX.MONUSDT` | 2.8% | 41.8% | **51.6%** |

### 3.2 First Forward Test: Fixing Target Coupling and Normalization

Next, we measured forward 1-second predictive power on the same 48-hour
dataset (`n = 169,168`, Day 1 train `83,376` → Day 2 OOS `85,792`). Two bugs
showed up right away:

1. **Inverted t-stats (`t = -18` to `-46`) came from target coupling.**
   We first regressed against `Microprice(t + h) - Microprice(t)`. Both static
   microprice imbalance and BBO OFI came back with huge negative t-stats. When
   a regression weight is strongly significant in the wrong direction, check
   your target before trusting the sign. Because `Microprice` uses inverse size
   weighting (weighting the ask by bid size and the bid by ask size), a passive
   bid add immediately lifts `Microprice(t)` above `Midpoint(t)` toward the
   ask, so when the book later rebalances around an unchanged midpoint,
   `Microprice(t + h) - Microprice(t)` mechanically reverts downward. Switching
   to `Microprice(t + h) - Midpoint(t)` (the forward default mark relative to
   current midpoint) fixed the coupling and restored positive signs.

2. **Bad OOS MSE came from thin-book denominator spikes.**
   We normalize flow by book depth so a `$50k` cancel means something
   consistent whether resting depth is `$20k` or `$5M`. In v1,
   `unit="normalized"` divided by `prev_depth_notional`. Whenever depth briefly
   thinned to a few dollars right before a large quote arrived,
   `ΔOFI / prev_depth` spiked above `10,000`. Under squared error, one `100×`
   outlier gets `10,000×` the weight and ruins the fit. Dividing by
   `max(prev_depth_notional, new_depth_notional)` bounded every transition in
   `[-1, 1]` and handled empty-to-filled bands cleanly with no ad-hoc clipping.

### 3.3 Iterating on the Formulation: Split `add` and `cancel`

With those bugs fixed, we swept parameterizations of the v1 `net` formula —
comparing `band_bps = 0` against `band_bps = 15`, `notional` against
`normalized`, and `1s`, `2s`, and `5s` EMA horizons. Every parameterization
showed the same pattern: 40–55% contemporaneous R², yet modest forward OOS R².
Searching across those knobs ruled out a simple parameterization issue and
pointed to the formulation itself.

On an order book, cancels and adds come from different motives:
- **Passive cancels** are often fast market makers pulling quotes to avoid
  getting sniped. That pull carries strong forward information.
- **Passive adds** mix real buying interest with slow spread-capture quotes
  and transient orders that often mean-revert when price does not follow.

Summing them into `component="net"` forced both to share one weight and let
adds dilute cancels. Splitting into `component="add"` (only passive joins —
adding size at an existing price level — and price improvements — posting a new
order inside the current BBO) and `component="cancel"` (only passive pulls,
excluding trades) let the regression weight them separately.

Here is the 1-second Day 1 → Day 2 OOS R² lift over the baseline
(`own_imb + lead_mids`), using `BINANCE.MONUSDTP`, `BYBIT.MONUSDTP`, and
`OKX.MONUSDT` as leaders with `1s` / `2s` / `5s` EMAs:

| Target (1s horizon) | Baseline (`own_imb + lead_mids`) | + Leader Trades | + Leader `PassiveOFI` |
| --- | ---: | ---: | ---: |
| `COINBASE.MONUSD` | 2.50% | 3.91% (+1.41%) | **6.38% (+3.88%)** |
| `BYBIT.MONUSDTP` | 61.88% | 61.89% (+0.01%) | **63.31% (+1.43%)** |
| `BINANCE.MONUSDTP` | 63.99% | 64.24% (+0.25%) | **65.10% (+1.11%)** |
| `KURU2.MONUSDC` | 14.22% | 14.28% (+0.06%) | **14.42% (+0.20%)** |

The same pattern held at 2s and 5s horizons. On every target, passive OFI
delivered 2.7×–7× the incremental lift of aggressive trade flow.

#### What the cross-venue differences tell you

- **Binance/Bybit Perp vs. Coinbase:** Binance and Bybit perps are both
  USDT-margined and tightly arbed (arbitrageurs keep the two perpetuals'
  midpoints locked together), so `own_imb + lead_mids` already hits 62–64% OOS
  R² at 1s. Coinbase spot is USD-quoted with a slowly drifting perp-spot
  [basis](../trading-primer.md#7-quant-jargon-cheat-sheet) (a persistent price
  gap between perpetuals and spot driven by funding rates and USDT/USD
  differences); a Day 1 midpoint offset overfits that drift and drops to
  `-0.78%` OOS at 2s. Because `PassiveOFIImpulse` is a zero-mean flow immune
  to basis drift, it adds its biggest lift (`+3.88%` / `+3.77%`) on Coinbase.
- **KURU2:** On-chain books update at block cadence with wider spreads, so
  fast CEX queue flickers partially wash out before the next block lands.
  `PassiveOFIImpulse` still beats leader trades by more than 3× (`+0.20%` vs.
  `+0.06%`).
- **Bybit standalone:** Splitting `add` and `cancel` jumped standalone Day 2
  OOS R² on `BYBIT.MONUSDTP` from `1.92%` to `8.99%` at 1s because passive
  adds stopped diluting cancel bursts.

### 3.4 Testing Formulations and Parameterizations Across Four Instruments

Iterating on one instrument and one test day makes it easy to overfit to that
coin's spread and tick size. To see what actually generalizes, we ran the next
rounds of formulation and parameterization experiments across four distinct
assets — **ETH**, **SOL**, **HYPE**, and **MON** (12 venue targets, >1M
1-second rows) — using 3 expanding chronological CV folds (`2026-11-15..18`,
60s purge gap) and a locked holdout (`2026-11-21..22`, 345k unseen rows)
opened once at the end.

Three changes held up across all four assets:

1. **Concave compression (`power = 0.5`).** Even bounded notional updates have
   heavy right tails, and market impact grows sub-linearly with size. Applying
   `sign(x) * sqrt(|x|)` per level adds zero extra model parameters and beat
   `power = 1.0` on every target across ETH and MON.
2. **Rank-weighted top-`N` (`levels = 3`, weight `1 / (1 + rank)`).** A 15 bps
   band covers 50+ noisy levels on a 1 bps major (high-liquidity asset like BTC
   or ETH) and only 1–2 levels on a wider-spread alt (smaller, thinner token).
   Market makers quote relative to the touch (levels 0, 1, 2), so counting by
   book rank with parameter-free harmonic weights works across tick and spread
   regimes in `O(N)` per update.
3. **4-way `queue` vs. `reprice` + sub-second EMAs (`100ms` / `500ms`).**
   Even after tuning band widths and `1s`/`2s`/`5s` EMAs, plain BBO
   `add`/`cancel` stayed nearly flat on tight-spread majors (`BYBIT.ETHUSDTP`
   `+0.03%`, `BYBIT.SOLUSDTP` `-0.003%`). So we split `add` and `cancel` one
   step further by whether a price level already existed before the packet:
   - `queue_add` / `queue_cancel`: size increases or decreases at price levels
     that were already on the book (`40 ms` in the Section 1 trace).
   - `reprice_add` / `reprice_cancel`: size at newly quoted price levels or
     levels that were completely cleared (`180 ms` in the trace).

   When a touch level breaks (`reprice`), `lead_mids` just moved, so `reprice`
   overlaps heavily with the baseline. `queue_cancel` and `queue_add` fire
   *before* the BBO ticks, where the baseline is blind. Because that lead time
   is hundreds of milliseconds, a 5-second EMA smears a 200 ms warning across
   25× too much stale history, so we paired the 4-way split with `100ms` and
   `500ms` EMAs in Python.

On the untouched locked holdout (`2026-11-21..22`, 345k rows), combining all
three beat BBO `add`/`cancel` on **12/12 targets** (winning both holdout days
individually on 11/12 at 1s and 12/12 at 2s):

| Asset | Venue Target | BBO `add`/`cancel` (1s ΔR²) | Upgraded (`levels=3`, `power=0.5`, 4-way, `100ms`+`500ms`) | Gain |
| --- | --- | ---: | ---: | ---: |
| **ETH** | `BINANCE.ETHUSDTP` | `+0.24%` | **`+0.82%`** | **3.5×** |
| **ETH** | `BYBIT.ETHUSDTP` | `+0.03%` | **`+0.59%`** | **~20×** |
| **SOL** | `BINANCE.SOLUSDTP` | `+1.20%` | **`+2.97%`** | **2.5×** |
| **SOL** | `BYBIT.SOLUSDTP` | `-0.003%` | **`+0.42%`** | neg → pos |
| **SOL** | `COINBASE.SOLUSD` | `+1.00%` | **`+1.61%`** | **1.6×** |
| **HYPE** | `BINANCE.HYPEUSDTP` | `+1.16%` | **`+2.02%`** | **1.7×** |
| **HYPE** | `BYBIT.HYPEUSDTP` | `+0.70%` | **`+1.30%`** | **1.8×** |
| **HYPE** | `COINBASE.HYPEUSD` | `+1.26%` | **`+3.18%`** | **2.5×** |
| **MON** | `COINBASE.MONUSD` | `+6.59%` | **`+8.03%`** | **1.2×** |
| **MON** | `BINANCE.MONUSDTP` | `+1.16%` | **`+1.68%`** | **1.4×** |
| **MON** | `BYBIT.MONUSDTP` | `+0.16%` | **`+0.31%`** | **2.0×** |

The biggest relative gains landed on tight-spread majors (`BYBIT.ETHUSDTP`
`+0.03% → +0.59%`, `BYBIT.SOLUSDTP` `-0.003% → +0.42%`). On majors, plain BBO
`add`/`cancel` overlapped heavily with `lead_mids` and decayed too slowly;
separating `queue` from `reprice` and moving to `100ms`/`500ms` EMAs made the
signal work there too.

#### Ideas that failed across instruments

We also tested **per-side depth normalization** (dividing bid deltas by bid
depth and ask deltas by ask depth). It helped on MON CV and degraded ETH CV
ΔR² by more than 2×. On a deep, tight-spread book like ETH, one side of the
BBO often shrinks to a 1-lot stub (a single tiny remaining order) right before
ticking. Dividing by that single side's depth turned 1-lot flickers into
maximal `±1.0` impulses that drowned out real six-figure cancels. Testing only
on MON would have shipped a regression for majors.

We dropped two other ideas that failed to beat simpler options: a rolling 10s
EWMA depth denominator (tied instantaneous `max(prev_depth, new_depth)`) and
tunable geometric rank decay `r^rank` (tied parameter-free `1 / (1 + rank)`).

### 3.5 Aggregating the Impulse for Fits

Because `PassiveOFIImpulse` resets to `0.0` at the end of every packet, you
cannot feed it directly into a valuation fit — a model sampling on a clock or
quoting on live updates needs a continuous summary of recent passive flow.

To find the best way to aggregate the winning impulse (`levels=3`,
`power=0.5`, `unit="normalized"`, 4-way `queue`/`reprice`), we benchmarked
three choices on **BTC** (3 days, `2026-12-04..06`, 259k rows) and **MON** (2
days, `2026-12-05..06`, 172k rows), using expanding chronological splits:

1. **Packet-clocked `EMA` vs. time-clocked bucketed `EMA`:** updating an `EMA`
   on every non-zero impulse packet (`EMA(input=impulse, clock=abs(impulse)>0)`)
   versus bucketing packets with `Accumulator` on a fixed `TimeClock(dt_s)`
   and decaying with `EMA`.
2. **Bucket width `dt_s`:** `50ms` vs. `100ms` vs. `250ms` vs. `500ms`.
3. **Horizon ladder:** single horizons (`100ms`–`5s`), 2-horizon pairs
   (`100ms + 500ms`, `100ms + 1s`), and a 5-horizon ladder (`100ms..5s`).

Here are the 1-second incremental OOS ΔR² results over `own_imb + lead_mids`
across four representative venues:

| Aggregation | `BINANCE.BTCUSDT` | `COINBASE.BTCUSD` | `BINANCE.MONUSDTP` | `COINBASE.MONUSD` |
| --- | ---: | ---: | ---: | ---: |
| Packet-clocked EMA (`10+30+100` pkts) | `+1.76%` | `+9.90%` | `-0.18%` | `+1.83%` |
| Time EMA, `100ms` only (`dt=50ms`) | `+2.06%` | `+16.17%` | `+1.61%` | `+3.56%` |
| Time EMA, `500ms` only (`dt=50ms`) | `+1.68%` | `+19.31%` | `+1.43%` | `+5.16%` |
| Time EMA, **`100ms + 500ms` (`dt=50ms`)** | **`+2.25%`** | **`+20.69%`** | **`+1.92%`** | **`+5.36%`** |
| Time EMA, `100ms + 500ms` (`dt=100ms`) | `+1.99%` | `+20.58%` | `+1.91%` | `+5.21%` |
| Time EMA, full 5-horizon (`100ms..5s`, `dt=50ms`) | `+2.29%` | `+20.21%` | `+1.50%` | `+4.52%` |

Three clear conclusions came out of that test:

- **Time-clocked beats packet-clocked across the board.** When a venue goes
  quiet for two seconds after a cancel burst, a packet-clocked EMA stays
  frozen at its stale value until new packets arrive. A time-clocked EMA
  decays toward zero during silence, which matches how fast book information
  actually ages. On `BINANCE.MONUSDTP`, packet-clocked EMA went negative
  (`-0.18%`) while time-clocked hit `+1.92%`.
- **Keep `dt_s` small (`50ms`).** Because `EMA` only updates on
  `TimeClock(dt_s)` ticks, coarser buckets add clock lag before a cancel burst
  enters the EMA. `dt_s = 0.05` (`50 ms`) beat `dt_s = 0.10` (`100 ms`) across
  all targets for `100ms + 500ms`, and coarsening to `250ms`–`500ms` (tested
  at `500ms + 2s`) lost 25–45% of the lift.
- **Two horizons (`100ms + 500ms` or `100ms + 1s`) beat the 5-horizon ladder.**
  Fast leaders peak at `100ms` and slower followers like Coinbase peak at
  `500ms`. Pairing `100ms` with `500ms` (or `1s`) covers both, beats the full
  5-horizon ladder on most targets, and uses 2.5× fewer features in the fit.

### 3.6 From Predictive Power to Trading PnL

Strong holdout R² shows the Signal improves fair-value prediction, and
strategy simulation decides whether a bot can monetize it:

- **Quoters benefit more than takers.** A taker has to cross the half-spread
  (the distance from midpoint to the opposite BBO) and pay taker fees, so a
  0.5–1 bps fair-value shift rarely pays to cross a 2 bps spread. A quoter
  already rests on the book: shifting quotes 0.5–1 bps earlier on a
  `100ms`/`500ms` cancel burst avoids getting picked off on one side and
  improves queue fills on the other, with no taker fee.
- **Reaction latency matters.** A `100ms` EMA helps when your cancel/modify
  latency is tens of milliseconds on a co-located CEX, and helps much less if
  your reaction time is 500 ms.
- **Next step:** run an actual valuation fit with the new Signal included
  alongside your existing features, simulate it in `strategy_simulation` on
  unseen days, **re-optimize the strategy parameters** (such as
  `baseline_edge_bps`, skew, and order sizing) for the new valuation, and
  compare its net PnL and fill markouts (on the same PnL
  mark) against what you had before. A sharper, faster
  valuation dodges toxic fills (fills where the market immediately moves
  against you) better and can often quote tighter to capture more volume at
  stronger markouts, so comparing only under the old strategy's edge settings
  can understate the gain.

---

## 4. Harden the Winning Formula in Rust

Once the winning formulation and parameterizations hold up on the locked
holdout, harden the Rust implementation so it stays fast and exact across
every venue archetype in `monte`.

### Spatial Modes and Allocation-Free Diffs

`PassiveOFIImpulse` supports three spatial modes:

- **BBO mode (`band_bps = 0`, Cont–Kukanov–Stoikov 2014):** tracks best
  bid/ask price and quantity transitions `(P_b, q_b, P_a, q_a)`:
  - Bid steps up: `+q_new_b` (add). Bid steps down: `-q_prev_b` (cancel).
    Unchanged: `q_new_b - q_prev_b`.
  - Ask steps down (undercut): `-q_new_a` (add). Ask steps up: `+q_prev_a`
    (cancel). Unchanged: `-(q_new_a - q_prev_a)`.
- **Near-touch band mode (`band_bps > 0`, e.g. `15`):** diffs all bid and ask
  levels within `±band_bps` of the pre-update midpoint `mid_prev`:
  `ΔOFI = Σ_bid (q_new - q_prev) * w(p) - Σ_ask (q_new - q_prev) * w(p)`.
- **Rank-weighted top-`N` mode (`levels = N`, e.g. `3`):** diffs the top `N`
  levels on each side with harmonic rank weight `1 / (1 + rank)`.

Two implementation details prevent subtle bugs:

- **Fix the band to the pre-update midpoint.** Recomputing the band from the
  post-update midpoint makes far-edge resting levels pop in and out on small
  price moves, creating fake OFI impulses. Retaining reference levels slightly
  wider than `band_bps` (`max(2 * band_bps, band_bps + 50)` bps) ensures you
  always have `q_prev(p)` for every price inside the current band.
- **Keep the hot path allocation-free.** `Feed::buy_book().levels()` and
  `Feed::sell_book().levels()` are already sorted from the touch outward.
  Keeping `prev_bids` and `prev_asks` in reusable `Vec<(f64, f64)>` buffers
  lets you diff them in a single `O(K)` two-pointer merge with zero `HashMap`
  allocations.

### Isolate Passive Flow Across Venue Archetypes

A naive book diff counts every aggressive buy trade that eats resting ask
depth as positive book OFI, double-counting `TradePacketAccumulatorImpulse`.
Venues also deliver trades and book updates in different orders (see
[Handling Leading Trades](../analysis/leading-trades.md)):

1. **Leading-trade venues (`BINANCE`, `BYBIT`, `OKX`, `LIGHTER`, `KRAKEN`):**
   `MarketDataEngine` runs `Feed::apply_trade_impact` before
   `on_trade_update`, fires a synthetic book callback (`is_synthetic = true`),
   and 5–80 ms later the venue sends the real book update showing the same
   reduced depth.
2. **Order-by-order venues (`KURU2`, `CRYSTAL`):** a
   `TradeOrderUpdate` runs `on_book_update` (removing the filled order) and
   `on_trade_update` in the same packet.
3. **Non-leading-trade aggregate venues (`COINBASE`):** `apply_trade_impact`
   is off; book updates and trade prints arrive independently.

Blindly subtracting `trade_ofi` in `on_trade_update` while ignoring synthetic
book callbacks double-subtracts trades on leading-trade venues. Instead,
handle all three paths with one identity in `on_trade_update`:

1. Measure `synthetic_delta = compute_delta(prev_book, event.feed)`. On
   leading-trade venues this equals the depth `apply_trade_impact` just
   removed; on other venues it is `0`.
2. Sync `prev_book` to `event.feed` so the venue's delayed book delta later
   emits `0`.
3. Subtract only the unmatched remainder `trade_ofi - synthetic_delta.cancel`
   from `packet_ofi`.

Across every venue archetype:

```text
(raw_book_ofi - synthetic_cancel) - (trade_ofi - synthetic_cancel)
  == raw_book_ofi - trade_ofi
```

- On leading-trade venues, `synthetic_cancel` cancels `trade_ofi` at the trade
  timestamp and the later venue book delta sees `new_qty == prev_qty`.
- On order-by-order venues, `on_book_update` adds `+trade_ofi` and
  `on_trade_update` subtracts `trade_ofi` in the same packet, leaving `0.0` at
  end of packet.
- On `BookSnapshot` (`is_snapshot = true`) or post-invalidation recovery,
  reset `prev_book` without emitting an impulse.

### Wire Into Rust and Python

See [Writing A New Signal](../core-workflow/writing-a-new-signal.md) for the
full checklist:

1. Implement `Signal` in `crates/signals/src/signals/passive_ofi_impulse.rs`
   and export `build_passive_ofi_impulse_signal` in `signals/mod.rs`.
2. Register `"PassiveOFIImpulse"` in `SignalRegistry::with_builtins()`
   (`crates/signals/src/lib.rs`) and `ValidationRegistry::default()`
   (`crates/config/src/validation.rs`).
3. Add the frozen dataclass wrapper in `src/monte/signals/book.py` and export
   it from `src/monte/signals/__init__.py` (`serde.py` auto-discovers `Signal`
   subclasses).

---

## 5. Lock Down Behavior With Tests

Finally, pin the behavior with unit tests and a real-data sampling fixture:

1. **Rust unit tests** (`crates/signals/src/signals/passive_ofi_impulse.rs`):
   - Band-mode, BBO-mode, and rank-mode (`levels`) signs for bid add/cancel,
     ask add/cancel, and BBO price steps.
   - Trade exclusion on both leading-trade (`apply_trade_impact` + synthetic
     callback + delayed venue delta) and non-leading / order-by-order paths.
   - Snapshot reseeds, feed invalidation, and recovery emit `0.0`.
   - `unit`, `component` (including `queue_*` / `reprice_*`), `power`,
     `decay_bps`, `levels`, and invalid parameter rejection.
2. **200+ row signal sampling test**
   (`tests/test_passive_ofi_signal_sampling.py`):
   - Uses `EOPSignalSampler` over an `Expression` (`abs(s0) >= 250`) to sample
     319 non-zero packets.
   - Includes BBO context (`best_bid_price_0`, `best_bid_quantity_0`,
     `best_ask_quantity_0`, `best_ask_price_0`),
     `TradeAttrImpulse(signed_quantity)`, and `TradeAttrImpulse(price)`.
   - Hand-check sample rows against BBO deltas (for example, a BBO bid drop of
     `-38,541` at `0.02119` produces `-816.68379` in both band and BBO
     notional columns, `0` in `add`, and `-816.68379` in `cancel`).
3. **Run both full suites before opening a PR:**
   ```sh
   cargo test --workspace
   PYTHONPATH=src python3 -m unittest discover -s tests
   ```

---

## 6. The Final Signal: What We Shipped and How to Aggregate It

After all those iterations, here is the finished product we shipped in
[`PassiveOFIImpulse`](../signals/passive-ofi-impulse.md):

- **What it measures per packet:** diffs the top `levels = 3` book levels on
  each side with parameter-free harmonic weights `1 / (1 + rank)`, strips out
  same-packet aggressive trades (`passive_only = True`) across every venue
  archetype, normalizes by `max(prev_depth_notional, new_depth_notional)` so
  every packet transition stays bounded in `[-1, 1]`, and applies concave
  compression `power = 0.5` (`sign(x) * sqrt(|x|)`) to dampen whale tails.
- **How it splits passive flow:** exposes four orthogonal components —
  `queue_add`, `queue_cancel`, `reprice_add`, and `reprice_cancel` — so a
  valuation fit can weight pre-tick defensive cancels separately from passive
  adds and post-tick reprices.
- **Safety and resets:** stays invalid until the first valid book snapshot
  (and across feed invalidations/reseeds), then emits the packet's passive
  delta and resets to `0.0` in `on_after_packet`.

### Recommended Aggregation for Valuation Fits

To turn the packet-level impulse into fit-ready features for a leader
instrument, bucket it on a `50ms` `TimeClock` and smooth it with a 2-horizon
`EMA` pair (`100ms` + `500ms`, or `100ms` + `1s`). That gives 8 compact
features per leader (`4 components × 2 horizons`):

```python
import math
from monte.signals import Accumulator, Constant, EMA, PassiveOFIImpulse, TimeClock

COMPONENTS = ("queue_add", "queue_cancel", "reprice_add", "reprice_cancel")

def passive_ofi_features(
    instrument: str,
    horizons_s: tuple[float, ...] = (0.1, 0.5),
    dt_s: float = 0.05,
) -> dict[str, EMA]:
    """Build fit-ready time-decayed PassiveOFI features for one leader instrument."""
    clock = TimeClock(dt_s)
    features: dict[str, EMA] = {}
    for comp in COMPONENTS:
        impulse = PassiveOFIImpulse(
            instrument,
            levels=3,
            unit="normalized",
            component=comp,
            passive_only=True,
            power=0.5,
        )
        bucket = Accumulator(
            input_signal=impulse,
            snap_signal=Constant(1.0),
            reset_signal=clock,
        )
        for h_s in horizons_s:
            alpha = 1.0 - math.exp(-dt_s / h_s)
            length = max(2.0, round(2.0 / alpha - 1.0, 2))
            label = f"{int(h_s * 1000)}ms" if h_s < 1.0 else f"{int(h_s)}s"
            features[f"pofi_{comp}_{label}"] = EMA(
                input=bucket,
                clock=clock,
                length=Constant(length),
            )
    return features
```

For the full list of parameters (including BBO mode `band_bps = 0` and band
mode `band_bps > 0`), see the
[`PassiveOFIImpulse` reference](../signals/passive-ofi-impulse.md).

### Next Step: Fit, Simulate, and Re-Optimize

Getting the Signal into the library is the halfway mark. From here, run a full
valuation fit with `passive_ofi_features` included alongside your existing
candidate features, simulate the resulting valuation in `strategy_simulation`
on unseen days, re-optimize the strategy's parameters (like edge and skew) for
the new valuation, and compare its markouts (on the same PnL mark)
and net PnL against what you had before.

---

## Checklist for Your Next Signal

- [ ] Look at concrete examples of market events and check that your
      hypothesis targets something `own_imb + lead_mids` misses.
- [ ] Draft a small Rust primitive (usually a packet-level impulse) and
      compose smoothing and parameterizations in Python.
- [ ] Check contemporaneous R² first, then evaluate incremental forward OOS R²
      on real recordings with multi-asset chronological CV and a locked
      holdout ([Signal Research Best Practices](../core-workflow/signal-research-best-practices.md)).
- [ ] Iterate on both formulations and parameterizations, and drop anything
      that fails to generalize across instruments.
- [ ] Run a full valuation fit with the new Signal, simulate on unseen days,
      re-optimize strategy parameters for the new valuation, and compare PnL
      and markouts (on the same PnL mark) against your
      prior strategy.
- [ ] Handle every venue archetype, document parameters under
      [Signal Library](../signals/README.md), add unit tests and a ≥200-row
      sampling fixture, and run both full test suites.
