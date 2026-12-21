# TimeLag

`TimeLag(mid, 1.0)` gives you the midpoint one second ago. Use it to
calculate a trailing return or compare how far two venues moved over the
same interval, even when their books update at different times.

The signal graph looks back from its current event time, [`Now`](now.md).
It uses the **last value at or before the target time**. There is no
interpolation between observations.

```text
target time = current event time − lag
output      = input at the latest timestamp ≤ target time
```

## Example with irregular updates

Suppose the midpoint starts at 100, rises to 102 at 0.3 seconds, then rises
to 105 at 0.8 seconds. The remaining events are clock ticks. With a one-second
lag, the output follows the same steps one second later.

| Event time | Event | Current midpoint | Target time | TimeLag |
| ---: | --- | ---: | ---: | ---: |
| 0.0 s | First quote | 100 | −1.0 s | Invalid |
| 0.3 s | Quote | 102 | −0.7 s | Invalid |
| 0.8 s | Quote | 105 | −0.2 s | Invalid |
| 1.0 s | Clock tick | 105 | 0.0 s | 100 |
| 1.2 s | Clock tick | 105 | 0.2 s | 100 |
| 1.3 s | Clock tick | 105 | 0.3 s | 102 |
| 1.8 s | Clock tick | 105 | 0.8 s | 105 |

At 1.2 s the target falls between quotes. The midpoint was still 100 at
0.2 s, so the result stays at 100. At 1.3 s the target lands exactly on the
second quote, so the result becomes 102.

## Why TimeLag uses existing events

**TimeLag schedules no timer of its own.** It looks up the correct historical
value whenever an event advances the graph's time. This avoids scheduling
an extra wakeup for every input change at every lag horizon.

The trade-off is that downstream Signals can miss intermediate values.
In the example above, remove the clock ticks between 1.0 s and 1.8 s.
The output jumps from 100 to 105 at 1.8 s. A packet for another subscribed
instrument at 1.4 s would instead let the graph observe 102 at that point.
Changing which feeds the graph receives can therefore change when a
strategy reacts.

For example, a price jump can roll out of a one-second return window while
the market is quiet. A strategy waiting for the return to fall below a
threshold can only react when graph time next advances. If timing matters,
include a [`TimeClock`](time-clock.md) in the graph. A 10 ms clock gives
the graph a chance to update every 10 ms, even without market data.
For regular observations in signal sampling, use a `ClockSampler`.

## Python usage

### One-second return

Compare the current [`Midpoint`](midpoint.md) with its lagged value. The
factor of 10,000 converts the fractional return to basis points (bps).

```python
from monte.signals import Midpoint, TimeLag

mid = Midpoint("BINANCE.BTCUSDT")
past = TimeLag(mid, lag_seconds=1.0)
return_bps = 10_000 * (mid - past) / past
```

At 1.3 s in the example, the return is
`10,000 × (105 − 102) / 102 ≈ 294.12 bps`.

### Cross-venue lead-lag differential

Compare two trailing returns to find moves that have reached one venue
more strongly than the other.

```python
from monte.signals import Midpoint, TimeLag

def return_bps(instrument):
    mid = Midpoint(instrument)
    past = TimeLag(mid, lag_seconds=1.0)
    return 10_000 * (mid - past) / past

gap_bps = return_bps("BINANCE.BTCUSDT") - return_bps("OKX.BTCUSDT")
```

If Binance rose 8 bps and OKX rose 3 bps, the gap is +5 bps. To test whether
Binance leads OKX, check whether that gap predicts a subsequent move on OKX.
The gap alone cannot establish which venue leads.

## Parameters

| Parameter | Type | Description |
| --- | --- | --- |
| `input` | `Signal` | Required numeric Signal to look up. |
| `lag_seconds` | `float` | Required finite duration in seconds. Rounded to the nearest nanosecond, it must be at least 1 ns and fit in a `u64`. |

## History and validity

- History starts at the first event, even for an input that starts valid.
  The output stays invalid until a full lag has elapsed.
- An invalid or non-finite observation produces an invalid result when the
  target reaches it. The lookup never skips back to an older valid value.
- If several updates share a timestamp, the last one wins, including
  after-packet cleanup. For example, a [`TradeImpactImpulse`](trade-impact-impulse.md)
  that resets from 40 to zero leaves zero in history. To retain trade flow,
  accumulate it with [`Accumulator`](accumulator.md) before applying the lag.
- The graph records changes in a queue. As time advances it discards older
  entries, keeping the last observation at or before the target and all
  newer observations.
