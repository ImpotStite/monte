# CandleField

Reads one field of the latest completed candle during
[historical candle replay](../core-workflow/candle-replay.md).

- **Feed subscription:** none. Candle replay supplies closed candles for `instrument`.
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID matching the candle file |
| `field` | `str` | required | `"open"`, `"high"`, `"low"`, `"close"`, or `"volume"` |

## Behavior And Validity

- Starts invalid. All five fields, including the open, become available together
  at the exclusive end of the first interval.
- Prices are in quote per base unit. Volume is in base units. Zero volume is valid.
- `open` is the venue's reported open. It can differ from the first trade
  in the interval. See [Execution And Accounting](../core-workflow/candle-replay.md#execution-and-accounting).
- Equal consecutive values do not trigger a value change. To sample every close,
  use a `TimeClock` with the file's interval in seconds.
- Each close sets `Now()`, updates the fields, fires the clock and finishes one
  packet. Replay publishes the previous row and resets the clock together, so
  clock-gated inputs keep the value seen in that row.
- Candle replay rejects tick inputs, other instruments and mismatched clocks.
  Tick replay and live strategies reject `CandleField`.

## Python Usage

```python
from monte.signals import CandleField, Constant, EMA, PreviousPacket, TimeClock

close = CandleField("BINANCE.BTCUSDT", "close")
change = close - PreviousPacket(close)
hourly_average = EMA(close, TimeClock(3600), Constant(24))
```

For one EMA observation per candle, use an input that has settled before
the clock fires, such as `close` above. An [Accumulator](accumulator.md)
changes at the end of the packet while the clock is still active. An EMA
reading it can update twice, once when the clock fires and again when the sum changes.

## Related Signals

- [`PreviousPacket`](previous-packet.md) holds the preceding close after the
  first row, where it is invalid.
- [`TimeClock`](time-clock.md) drives a clocked [`EMA`](ema.md) even when
  consecutive closes are equal.
