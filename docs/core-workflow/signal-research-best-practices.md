# Signal Research Best Practices

Standards for researching, evaluating, and iterating on new Signals and
valuation features before adding them to the codebase or promoting them to
simulation and live trading. For trading and microstructure definitions (such
as `BBO`, `Microprice`, `bps`, and `markout`), see the
[Trading & Market-Making Primer](../trading-primer.md).

## 1. Use Real Recorded Data — Never Synthetic Fixtures

- The CEX and perp DEX segments under `tests/fixtures/market_data/` are
  synthetic test data built for deterministic CI. Use them to verify signs,
  callbacks, and edge cases, **never** to evaluate predictive power, tune
  parameters, or select features.
- Run empirical research on real recorded archives (on a research host) with
  `MONTE_CARGO_PROFILE=release`.

## 2. Sample Enough Data (At Least 100k Rows Across Multiple Days)

- Do not draw conclusions from a few thousand rows or a single 1–2 hour
  trending window. Target **at least 100,000 sampled rows spanning multiple
  UTC days** (for example, 48+ hours on a 1s or 500ms clock, or event-sampled
  across multiple days) so the sample covers quiet, volatile, trending, and
  mean-reverting regimes.
- Report both the total row count (`n`) and the number of independent
  non-overlapping lookahead windows (`N`) whenever quoting R² or t-statistics.
  Overlapping lookahead windows share most of their return interval and are
  strongly serially correlated, so naive t-statistics computed from `n` can be
  greatly overstated.

## 3. Use Strict Chronological Train/Test Splits With an Embargo

- Never random-shuffle time-series rows: overlapping lookaheads leak future
  returns across train and test sets and inflate out-of-sample R².
- Split strictly by time — ideally across day boundaries (for example, Day 1
  train → Day 2 out-of-sample test, or rolling walk-forward folds) — with an
  embargo gap at least as long as the longest lookahead horizon.

## 4. Separate Contemporaneous R² From Forward Predictive R²

- **Contemporaneous R²** (return over `[t - h, t]` vs. flow — recent order-book
  and trade activity — over `[t - h, t]`) is a useful sanity check that a
  Signal captures the intended market microstructure phenomenon, but it does
  **not** prove tradeable alpha (genuine forward predictive edge you can profit
  from after acting on it). Aggressive buys over `[t - h, t]` naturally
  correlate with prices rising over `[t - h, t]`, because those trades *caused*
  the move that already happened — by time `t`, that return is gone.
- **Forward out-of-sample R²** (return over `[t, t + h]` predicted from state
  at `t`) is the minimum bar for model inclusion, followed by out-of-sample
  strategy simulation PnL and markouts (post-fill price movement after `N`
  seconds).

## 5. Choose an Uncontaminated Target Baseline

- For fair-value modeling, predict the forward `Microprice` (the default PnL
  and markout mark) relative to the **current midpoint**:
  `10000 * (Microprice(t + h, exclude_own_orders=True) - Midpoint(t)) / Midpoint(t)`
  (or `Midpoint(t + h) - Midpoint(t)`).
- Avoid regressing book or BBO flow signals against
  `Microprice(t + h) - Microprice(t)`: `Microprice(t)` jumps immediately when
  top-of-book size shifts, leaning toward the thinner side before the midpoint
  has moved. Subtracting `Microprice(t)` removes that immediate book-flow
  impact, so when top-of-book depth later replenishes it introduces mechanical
  mean-reversion that can make genuinely predictive signals look zero or
  negative even when they forecast the subsequent midpoint move.

## 6. Check Sign Stability, Outliers, and Bounded Normalization

- Inspect univariate correlations, t-statistics, and regression coefficients
  separately on train and out-of-sample test splits. A feature whose sign
  flips between train and test is noise or regime-overfit.
- Inspect tail ratios (`max / p99`) and invalid/missing rates before trusting
  OLS. Never divide an impulse by an instantaneous thin denominator (such as
  `prev_depth`, the resting book quantity at the top level(s) before the
  update) that can approach zero; bound ratios symmetrically (for example,
  `max(prev_depth, new_depth)` so each transition lies in `[-1, 1]`).

## 7. Measure Incremental Lift Over Realistic Baselines

- Univariate R² alone is not enough. Always measure **incremental out-of-sample
  R²** on top of strong baselines:
  - Own-instrument `Microprice` imbalance (`(Microprice - Midpoint) / Midpoint`)
  - Leader-venue midpoint gaps (`(leader_mid - target_mid) / target_mid`)
  - Aggressive trade flow EMAs (signed taker volume — buys minus sells — via
    `TradePacketAccumulatorImpulse`)
- Confirm that regularized regression or forward stepwise selection actually
  selects the new Signal and improves out-of-sample R².

## 8. Test Both Same-Venue and Cross-Venue, and Decompose Asymmetries

- On-chain and follower spot venues often gain their largest out-of-sample lift
  from **leader-venue** Signals (such as Binance, Bybit, or OKX) rather than
  same-venue flow alone, because deeper, faster venues incorporate new price
  information first and slower or on-chain venues adjust afterward.
- When microstructure theory suggests opposite effects — such as passive
  liquidity additions vs. passive cancellations (resting limit orders added to
  or removed from the book), or aggressive buys vs. sells (taker orders
  crossing the spread) — test them as separate components so linear models can
  learn distinct weights instead of letting opposite signs cancel out.

## 9. Keep Research and Live Semantics Identical

- Prefer composable Rust primitives (such as packet-level impulses) composed
  with `Accumulator`, `EMA`, `Expression`, `Cond`, and `LinearCombination` in
  Python over ad-hoc pandas post-processing.
- Encode regime guards and validity rules inside the Signal graph so replay,
  simulation, and live trading behave identically.
- Before merging a new Signal, pin its invariants with Rust unit tests and a
  ≥200-row signal sampling fixture test per
  [Writing A New Signal](writing-a-new-signal.md).
