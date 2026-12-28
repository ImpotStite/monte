# Signal Library

Built-in Signals in the `signals` crate and how to choose and compose them in
Python without writing Rust. New to how Signals work (validity, impulses,
callbacks)? Read [Signals](../concepts/signals.md) first, and see the
[Trading & Market-Making Primer](../trading-primer.md) for trading terms like
BBO, bps, and notional.

Every Signal config has an `id` and a `type`; the Python wrappers in
`src/monte/signals` compute deterministic IDs as:

```text
{SignalType}:{first_16_hex_chars_of_sha256(sorted_json_params)}
```

Nested Signal parameters are represented by the nested Signal ID when computing
the hash and when serializing the Rust config.

In Python, pass `Signal` instances to constructors such as `EMA` and
`Expression`. Passing a dictionary or an ID as a dependency raises
`TypeError`. If you have serialized configs, use `deserialize_signal` from
`monte.signals` with the complete list of configs for the Signal and its
dependencies. This example smooths a saved Signal every second.

```python
from monte.signals import Constant, EMA, TimeClock, deserialize_signal

source = deserialize_signal(source_id, signal_specs)
smoothed = EMA(input=source, clock=TimeClock(1), length=Constant(10))
```

Key rules:

- **Compose building blocks when they fit, or write a Rust Signal when
  needed.** Both workflows are first-class; composing simple library Signals is
  usually cleaner when existing pieces express the idea.
- **Validity is an output, not a cleaning step.** Actors, PnL mark signals,
  signal sampling, and strategy simulation all see it.
  [`Cond`](cond.md)`(condition, signal, `[`Invalid`](invalid.md)`())` makes a
  Signal disappear outside a regime.
- **The unselected branch does not count.** An invalid unselected branch of
  [`Cond`](cond.md) or of [`Expression`](expression.md)'s `if(...)` does not
  make the result invalid.
- **Fit signals** (`monte.fit_signals`) add fitting metadata and a
  stable feature name around a Signal or recipe; `get_signal()` returns the
  concrete graph. See [Fit Signals](fit-signals.md).
- **Limit book walks on thin books with `max_depth_bps`.** A **book walk**
  simulates filling an order across successive book levels to compute a
  size-weighted fill price; without `max_depth_bps` (in basis points;
  `1 bps = 0.01%`), a stray far-away order can dominate
  [`PriceForNotional`](price-for-notional.md) or
  [`PriceForSize`](price-for-size.md). The fit signals and signal families
  default to 25 bps, so their feature names carry `_d25`; deep walks may need a
  wider limit.

Validity and impulses: [Signals](../concepts/signals.md). Common wrappers and
recipes: [Fit Signals](fit-signals.md). Implementing a new Signal:
[Writing A New Signal](../core-workflow/writing-a-new-signal.md).

## Contents

- [Price And Depth Signals](#price-and-depth-signals)
- [Trade And Metadata Signals](#trade-and-metadata-signals)
- [Time And State Signals](#time-and-state-signals)
- [Smoothing And Band Signals](#smoothing-and-band-signals)
- [Math And Control-Flow Signals](#math-and-control-flow-signals)
- [Choosing A Signal Shape](#choosing-a-signal-shape)
- [Validity As A First-Class Output](#validity-as-a-first-class-output)
- [Subscriptions, Dependencies, And Impulses](#subscriptions-dependencies-and-impulses)
- [When To Add A New Rust Signal](#when-to-add-a-new-rust-signal)

## Price And Depth Signals

Book-update subscribers that read prices, quantities, or depth directly from an
instrument's order book.

| Signal | Description |
| --- | --- |
| [`Midpoint`](midpoint.md) | Best bid/ask midpoint: `(best_bid + best_ask) / 2`, optionally excluding this strategy's own resting orders. |
| [`Microprice`](microprice.md) | Best-level quantity-weighted midpoint, optionally excluding this strategy's own resting orders. |
| [`PriceForSize`](price-for-size.md) | Average fill price (VWAP) to execute a target base quantity, with optional `max_depth_bps`. |
| [`PriceForNotional`](price-for-notional.md) | Average fill price (VWAP) to execute a target quote notional, with optional `max_depth_bps`. |
| [`PriceForRestingQuantity`](price-for-resting-quantity.md) | Depth price inferred by walking opposite-side liquidity for the quantity resting on the inside levels. |
| [`BookField`](book-field.md) | Price, quantity, or AMM curve range (`near_price`, `far_price`) at a zero-indexed aggregate book level, optionally excluding this strategy's own resting orders. |
| [`BookActivityImpulse`](book-activity-impulse.md) | Packet additions, cancellations and net liquidity across both sides or per side, with optional trade deductions. |
| [`PassiveOFIImpulse`](passive-ofi-impulse.md) | Packet-local passive order-flow imbalance impulse (net near-touch book additions minus cancellations, optionally excluding same-packet trades). |

## Trade And Metadata Signals

Signals that expose trades, completed candles, chain metadata, or packet/update counts.

| Signal | Description |
| --- | --- |
| [`TradeAttrImpulse`](trade-attr-impulse.md) | Per-trade impulse emitting `side`, `price`, `quantity`, or `signed_quantity`. |
| [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md) | Packet-local trade aggregate impulse (`count`, `quantity`, `signed_quantity`, `average_price`, `notional`, `buy_notional`, `sell_notional`, `min_price`, `max_price`). |
| [`AggressorTradeImpulse`](aggressor-trade-impulse.md) | Running-mode aggressor trade impulse combining multi-fill sweeps by venue aggressor key (`count`, `quantity`, `signed_quantity`, `average_price`, `notional`, `buy_notional`, `sell_notional`, `min_price`, `max_price`, `side`, `aggressor_key`). |
| [`TradeImpactImpulse`](trade-impact-impulse.md) | Packet-local non-linear trade impact impulse (`signed_power_notional` or pre-mid `impact_bps` with configurable notional `power`). |
| [`CandleField`](candle-field.md) | Open, high, low, close or base volume in historical candle replay. |
| [`BlockchainAttr`](blockchain-attr.md) | Chain metadata carried by an on-chain feed (`BlockNumber`, `TransactionIndex`, `LogIndex`, `TransactionHash`). |
| [`ExternalScalar`](external-scalar.md) | Keyed numeric scalar carried on an instrument's feed via `ScalarUpdate` events, with explicit invalidation. |
| [`MarketDataCounter`](market-data-counter.md) | Cumulative count of subscribed packets or book/trade updates for an instrument. |

## Time And State Signals

Clocks, timestamps, latching, and accumulation over packets or runs.

| Signal | Description |
| --- | --- |
| [`TimeClock`](time-clock.md) | Emits `1.0` on an absolute fixed-interval time grid and resets to `0.0` during clock cleanup. |
| [`TimeLag`](time-lag.md) | Event-time lagged value of another numeric Signal (`input` at `now_ns - lag_seconds`). |
| [`Now`](now.md) | Timestamp in integer nanoseconds of the packet or clock event currently being applied. |
| [`TimeToExpiry`](time-to-expiry.md) | Remaining time until a fixed UNIX expiry timestamp in 365-day years or seconds; invalid at or past expiry. |
| [`Hold`](hold.md) | Latches the latest input value whenever an update trigger is nonzero. |
| [`PreviousPacket`](previous-packet.md) | Publishes an input Signal's value from the pre-cleanup end of the previous packet. |
| [`Accumulator`](accumulator.md) | Rolling sum that snapshots an input at the end of a packet when a snap signal is nonzero, with optional reset. |
| [`Aggregate`](aggregate.md) | Run-wide `sum`, `delta`, `min`, `max`, `mean`, `first`, `last`, or `count` from an optional `start_ns` (pair with `EndSampler`). |

## Smoothing And Band Signals

Exponential moving averages and dispersion bands over Signal inputs.

| Signal | Description |
| --- | --- |
| [`EMA`](ema.md) | Exponentially weighted moving average updated whenever a clock signal is nonzero. |
| [`WeightedEMA`](weighted-ema.md) | Quantity- or weight-weighted exponential moving average updated on a clock signal. |
| [`VolumeClockedEMA`](volume-clocked-ema.md) | Exponential moving average whose decay advances by observed volume (`half_life`), with optional bias correction. |
| [`EWCovariance`](ew-covariance.md) | Clocked, exponentially weighted covariance, correlation, regression slope, residual or R² for two numeric Signals. |
| [`BollingerBand`](bollinger-band.md) | Exponentially weighted Bollinger band output (`middle`, `upper`, `lower`, or `percent_b`) on an explicit clock. |
| [`RollingRank`](rolling-rank.md) | Clocked percentile rank, quartiles, interquartile range, or median-centered scaling over a fixed sample window. |

## Math And Control-Flow Signals

Stateless arithmetic, linear and tree models, branching, and literal values.

| Signal | Description |
| --- | --- |
| [`Expression`](expression.md) | Formula over positional child Signals (`s0`, `s1`, ...) with arithmetic, comparisons, scalar functions, and lazy `if(...)`. |
| [`ImpliedApy`](implied-apy.md) | Annualized implied APY derived from any zero-coupon PT (or YT) price Signal and UNIX expiry timestamp. |
| [`RealizedApy`](realized-apy.md) | Annualized growth of an index over a chosen window, such as what a Pendle asset earned over the last seven days. |
| [`LinearCombination`](linear-combination.md) | Weighted sum `sum(weights[i] * signals[i])`, commonly used for fitted fair-value models. |
| [`TreeEnsemble`](tree-ensemble.md) | Gradient-boosted decision tree ensemble (for example, exported XGBoost models via `monte.fitting.xgboost_to_signal`). |
| [`Cond`](cond.md) | Branches between two Signals based on a condition Signal; the unselected branch does not affect validity. |
| [`Constant`](constant.md) | Fixed numeric value, always valid. |
| [`Invalid`](invalid.md) | Always-invalid Signal, commonly paired with `Cond` for regime gating. |

## Choosing A Signal Shape

Start with the simplest object that can express the idea:

| Need | Prefer |
| --- | --- |
| Best executable reference price | [`Midpoint`](midpoint.md), [`PriceForNotional`](price-for-notional.md), [`PriceForSize`](price-for-size.md), or [`PriceForRestingQuantity`](price-for-resting-quantity.md) |
| Reference price leaning toward the thinner side of the best level, optionally without our own orders | [`Microprice`](microprice.md) |
| One book field for diagnostics or formulas | [`BookField`](book-field.md) |
| Trade-time impulse or recent trade price | [`TradeAttrImpulse`](trade-attr-impulse.md), [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md), [`Hold`](hold.md), [`EMA`](ema.md), [`WeightedEMA`](weighted-ema.md), or [`VolumeClockedEMA`](volume-clocked-ema.md) |
| Fixed formula over existing values | [`Expression`](expression.md) |
| Linear fitted fair value | [`LinearCombination`](linear-combination.md) |
| Boosted-tree (XGBoost) fitted model | [`TreeEnsemble`](tree-ensemble.md) with `monte.fitting.xgboost_to_signal` |
| Market-regime gate with validity semantics | [`Cond`](cond.md)`(..., real_signal, `[`Invalid`](invalid.md)`())` |
| Snapshot latest value when a trigger fires | [`Hold`](hold.md) |
| Packet-local accumulation | [`Accumulator`](accumulator.md) |
| Window statistics in one row: totals, ranges, averages | [`Aggregate`](aggregate.md) with `EndSampler` |
| Periodic sampling or decay | [`TimeClock`](time-clock.md) plus [`EMA`](ema.md) |
| Remaining time to maturity or annualized implied APY from PT/YT prices | [`TimeToExpiry`](time-to-expiry.md) and [`ImpliedApy`](implied-apy.md) |
| What an asset actually earned over the last hours or days | [`RealizedApy`](realized-apy.md) |
| Percentile rank or distance from the median in interquartile ranges | [`RollingRank`](rolling-rank.md) (`rank`, `scaled`) |
| Recent range or dispersion of a value, or where it sits in that range | [`BollingerBand`](bollinger-band.md) (`upper`, `lower`, `percent_b`) on the same clock as an [`EMA`](ema.md) |

For recurring multi-Signal constructions and model features with fitting
metadata, see [Fit Signals](fit-signals.md).

## Validity As A First-Class Output

Invalidity is not just a pandas cleaning step: Actors, PnL mark signals,
signal sampling, and strategy simulation all see it. Patterns:

- A book-derived price should be invalid when the relevant side or depth is
  missing.
- A fair value should be invalid when a reference venue is too wide, empty, or
  otherwise not trustworthy.
- A [`Cond`](cond.md) is valid only when its condition and selected branch are
  valid. The unselected branch does not affect output validity.
- `Cond(condition, signal_if_true, Invalid())` is the standard way to make a
  Signal disappear outside a regime.
- [`Expression`](expression.md) supports lazy
  `if(condition, true_value, false_value)`, so an invalid unselected branch does
  not make the expression invalid.

Example spread-filtered midpoint:

```python
from monte.signals import BookField, Cond, Expression, Invalid, Midpoint

instrument = "KURU2.MONUSDC"
bid = BookField(instrument, side="bid", field="price")
ask = BookField(instrument, side="ask", field="price")
# Relative spread (ask - bid) / midpoint <= 1%; wide spreads make midpoint unreliable.
spread_ok = Expression("(s1 - s0) * 2 / (s1 + s0) <= 0.01", [bid, ask])
fair_value = Cond(spread_ok, Midpoint(instrument), Invalid())
```

The same construction is available as `SpreadFilteredMidpointFitSignal` in
[Fit Signals](fit-signals.md#spreadfilteredmidpointfitsignal).

## Subscriptions, Dependencies, And Impulses

Signals that read market data subscribe to the updates they need.

- **Book-update subscribers:** [`Midpoint`](midpoint.md),
  [`Microprice`](microprice.md), [`PriceForSize`](price-for-size.md),
  [`PriceForNotional`](price-for-notional.md),
  [`PriceForRestingQuantity`](price-for-resting-quantity.md),
  [`BookField`](book-field.md), [`BookActivityImpulse`](book-activity-impulse.md),
  [`PassiveOFIImpulse`](passive-ofi-impulse.md),
  [`TradeImpactImpulse`](trade-impact-impulse.md),
  [`BlockchainAttr`](blockchain-attr.md),
  [`MarketDataCounter`](market-data-counter.md). Book-update subscribers receive
  both single-level and multi-level book callbacks; see
  [Market-Data Callbacks](../concepts/signal-callbacks.md#market-data-callbacks).
- **Trade-update subscribers:** [`TradeAttrImpulse`](trade-attr-impulse.md),
  [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md),
  [`TradeImpactImpulse`](trade-impact-impulse.md),
  [`BookActivityImpulse`](book-activity-impulse.md) with `passive_only=True`,
  [`PassiveOFIImpulse`](passive-ofi-impulse.md),
  [`MarketDataCounter`](market-data-counter.md).
- **Scalar-update subscribers:** [`ExternalScalar`](external-scalar.md).
- **Direct `MarketDataUpdate` subscribers:**
  [`AggressorTradeImpulse`](aggressor-trade-impulse.md) (reads raw trade
  updates before `Feed` applies them so it can access venue-specific aggressor
  identifiers).
- [`CandleField`](candle-field.md) subscribes to completed candles during historical replay.
- **Signal-dependency Signals:** [`Cond`](cond.md),
  [`Accumulator`](accumulator.md), [`Aggregate`](aggregate.md),
  [`Hold`](hold.md), [`PreviousPacket`](previous-packet.md),
  [`TimeLag`](time-lag.md), [`Expression`](expression.md), [`EMA`](ema.md),
  [`WeightedEMA`](weighted-ema.md), [`VolumeClockedEMA`](volume-clocked-ema.md),
  [`BollingerBand`](bollinger-band.md), [`RollingRank`](rolling-rank.md),
  [`LinearCombination`](linear-combination.md),
  [`ImpliedApy`](implied-apy.md), [`RealizedApy`](realized-apy.md),
  [`TreeEnsemble`](tree-ensemble.md).
- **`now_ns` subscribers:** [`Now`](now.md), [`TimeToExpiry`](time-to-expiry.md),
  [`TimeLag`](time-lag.md), [`ImpliedApy`](implied-apy.md), and
  [`RealizedApy`](realized-apy.md).
- **Impulse Signals:** [`BookActivityImpulse`](book-activity-impulse.md),
  [`PassiveOFIImpulse`](passive-ofi-impulse.md),
  [`TradeAttrImpulse`](trade-attr-impulse.md),
  [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md),
  [`TradeImpactImpulse`](trade-impact-impulse.md), and
  [`AggressorTradeImpulse`](aggressor-trade-impulse.md). Their value lasts only
  for the packet that produced it and resets during after-packet cleanup. See
  [Impulses](../concepts/signals.md#impulses).

How subscriptions and dependencies differ is in
[Dependencies Vs Feed Subscriptions](../concepts/signals.md#dependencies-vs-feed-subscriptions);
the exact callback order is in
[Packet Lifecycle](../architecture/packet-lifecycle.md).

## When To Add A New Rust Signal

Only add a new Rust Signal when existing pieces cannot express the behavior
cleanly—that is, when composition would hide important state, need custom
callback timing, or be harder to reason about than a named component. Common
reasons:

- It needs direct access to raw book, trade, blockchain, or packet metadata.
- It has state that must update at a specific callback phase.
- The composed graph would be very large or easy to misuse.
- The behavior is reusable enough to deserve a named validated config type.

Then follow [Writing A New Signal](../core-workflow/writing-a-new-signal.md).
