# TradeImpactImpulse

`TradeImpactImpulse` adds up trades in one packet. Choose the metric based
on the question you want to answer.

- **`signed_power_notional`** measures the balance of buying and selling.
  Use it to count trades, sum signed notional, or give smaller trades more
  influence relative to large ones.
- **`impact_bps`** measures how far execution prices were above or below
  the midpoint just before each trade. Use it to capture the cost of
  crossing the spread and trading through multiple price levels.

Both metrics apply a weight to **each trade before summing**. The exponent
`power` controls how much trade size matters.

```text
notional = price × size
weight   = notional ^ power
```

## Signed trade flow

With the default metric, a buy adds its weight and a sell subtracts it.

```text
contribution = side_sign × weight
side_sign    = +1 for a buy, −1 for a sell
```

| Power | What the sum measures | Buy of 100 notional | Buy of 10,000 notional |
| ---: | --- | ---: | ---: |
| 0 | Buys minus sells by trade count | +1 | +1 |
| 0.5 (default) | Signed square root of each trade's notional | +10 | +100 |
| 1 | Net signed notional | +100 | +10,000 |
| 1.5 | Signed flow with extra weight on large trades | +1,000 | +1,000,000 |

**Splitting a trade changes the result.** With `power=0.5`, ten buys of
100 each contribute a total of `10 × √100 = 100`. One buy of 1,000
contributes only `√1,000 ≈ 31.62`. Choose `power=1` if both should produce
the same signed flow. Above 1, the single large trade contributes more.

## Execution displacement

With `metric="impact_bps"`, the execution price relative to the pre-trade
[`Midpoint`](midpoint.md) determines the sign. A trade above the midpoint
contributes a positive value, even if the reported side is sell.

```text
pre_mid          = (best bid + best ask) / 2 before the trade
displacement_bps = 10,000 × (trade price − pre_mid) / pre_mid
contribution     = displacement_bps × weight
```

Use **`power=0` for unweighted basis points**. The default `power=0.5`
multiplies each displacement by the square root of trade notional.
The packet output is a sum, so two trades at +5 bps each give +10 bps
with `power=0`.

### A buy sweeps two ask levels

Suppose the best bid is 99, the best ask is 101, and the next ask is 105.
The feed links each execution to its book change. The first fill clears
101, leaving 105 as the new best ask. The bid stays at 99.

| Fill | Book before fill | Pre-trade midpoint | Contribution at power 0 |
| --- | --- | ---: | ---: |
| Buy at 101 | 99 / 101 | 100 | +100.00 bps |
| Buy at 105 | 99 / 105 | 102 | +294.12 bps |

The packet total is **+394.12 bps**. The first fill pays half the spread
even if the market never moves afterward. This metric measures displacement
at execution and says nothing about subsequent price movement.

For linked fills, each book change updates the reference midpoint only
after the corresponding trade is scored. On feeds where a trade causes
a synthetic book update, the Signal ignores that update and keeps the last
midpoint from a non-synthetic book update.

## Packet lifecycle

Here is the default signed flow calculation for three trades in one packet.

| Event | Contribution | Signal value |
| --- | ---: | ---: |
| Start of packet | — | 0 |
| Buy of 400 notional | +20 | 20 |
| Sell of 100 notional | −10 | 10 |
| Buy of 900 notional | +30 | 40 |
| End-of-packet observation | — | 40 |
| After-packet cleanup | — | 0 |

A consumer that needs the packet total should read it before cleanup.
To measure flow over a longer interval, accumulate the packet totals.

## Python usage

```python
from monte.signals import TradeImpactImpulse

instrument = "HYPERLIQUID.HYPEUSDCP"
flow = TradeImpactImpulse(instrument)
displacement = TradeImpactImpulse(instrument, metric="impact_bps", power=0)
```

### Smooth 50 ms buckets with a 500 ms decay time

```python
from monte.signals import (
    Accumulator, Constant, EMA, PreviousPacket, TimeClock, TradeImpactImpulse,
)

clock = TimeClock(0.05)
flow = TradeImpactImpulse("HYPERLIQUID.HYPEUSDCP")
bucket = Accumulator(input_signal=flow, snap_signal=Constant(1.0), reset_signal=clock)
flow_500ms = EMA(input=PreviousPacket(bucket), clock=clock, length=Constant(19.99))
```

1. [`Accumulator`](accumulator.md) adds the packet total before the impulse
   resets. [`TimeClock`](time-clock.md) clears the bucket every 50 ms.
2. [`PreviousPacket`](previous-packet.md) holds the completed bucket while
   the accumulator resets. The EMA samples once per tick, avoiding a second
   update with the reset zero.
3. [`EMA`](ema.md) gives each new bucket a weight of
   `2 / (19.99 + 1) ≈ 9.53%`. With no further trades, ten ticks later
   (500 ms) about `(1 − 0.0953)^10 ≈ 37%` of the original value remains.
   Older trades continue to contribute with decreasing weight.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `instrument` | `str` | Required | Feed instrument to observe. |
| `metric` | `str` | `"signed_power_notional"` | Select signed flow or `"impact_bps"` for execution displacement. |
| `power` | `float` | `0.5` | Finite, non-negative exponent applied to each trade's notional. |

## Validity and skipped trades

- Each packet starts at a valid zero. A skipped trade leaves the sum
  unchanged, so zero can also mean that no trades qualified.
- Both metrics skip non-finite prices or sizes, non-positive or non-finite
  notionals, and non-finite weights or contributions.
- `impact_bps` also skips a trade if either side of the reference book is
  missing, a best price is non-positive or non-finite, the book is crossed,
  or the midpoint is non-finite. Signed flow needs no book.
- If adding finite contributions overflows the sum, the Signal stays
  invalid for the rest of the packet. Cleanup restores a valid zero.
