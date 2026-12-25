# RollingRank

Use `RollingRank` to compare the latest observation with recent values of the
same feature. For example, a trade of 1,000 units can be routine on one
instrument and unusually large on another. Choose `rank` for a bounded score
or `scaled` to retain the size of an unusual move.

## Python example

```python
from monte.signals import RollingRank, TradeAttrImpulse

instrument = "BINANCE.MONUSDTP"
quantity = TradeAttrImpulse(instrument, "signed_quantity")
trade = TradeAttrImpulse(instrument, "price")
rank = RollingRank(quantity, trade, window=100, min_periods=20)
scaled = RollingRank(quantity, trade, window=100, output="scaled")
```

Here `rank` starts on trade 20 and uses every trade so far until the window
fills. The scaled score waits for 100 trades. From then on both use the same
last 100 trades. A smaller minimum shortens startup after a restart, but
estimates based on fewer observations can vary more.

The trade price impulse triggers a sample on each trade. Signed quantity
is positive for buyer-initiated trades and negative for seller-initiated
trades. A high rank therefore indicates a value near the buying end of the
recent distribution. For regular time intervals, use a [TimeClock](time-clock.md)
with a continuous input such as [Midpoint](midpoint.md).

## Parameters

| Parameter | Type | Meaning |
| --- | --- | --- |
| `input` | Signal, required | Numeric observation to sample |
| `clock` | Signal, required | A valid, finite, nonzero value enables sampling |
| `window` | int, required | Fixed number of observations, at least 2, including the current sample |
| `output` | str, default `"rank"` | One of the six selectors below |
| `min_periods` | int or `None`, keyword only, default `None` | Minimum observations before publishing, from 2 through `window`. `None` requires the full window. |

## Calculation

Let N be the number of available samples, capped at `window`. Sort the last N
observations in ascending order. Number positions from 0 to
N − 1. The quantile at fraction p is the value at position p × (N − 1),
linearly interpolated between neighbors for fractional positions.

| Output | Calculation |
| --- | --- |
| `rank` | Average position of all observations tied with the latest value, divided by N − 1. A unique minimum gives 0, a unique maximum gives 1, and an all-equal window gives 0.5. |
| `q25` | Lower quartile (25th percentile) |
| `median` | Middle value (50th percentile) |
| `q75` | Upper quartile (75th percentile) |
| `iqr` | Interquartile range (IQR), the width of the middle half of observations, equal to `q75 - q25` |
| `scaled` | `(input - median) / iqr` at the last sample. Positive above the median, negative below it, with no clipping. |

The quartiles and IQR have the same units as the input. Rank and scaled
scores are dimensionless.

For a window of five samples `[10, 11, 12, 13, 1000]`, the quartiles are
11 and 13, the median is 12, and the IQR is 2. The spike has rank 1 and
a scaled score of 494. Increasing the spike leaves both quartiles unchanged.
If the next sample is 11, the oldest value 10 drops out. The two 11s share
positions 0 and 1, giving rank 0.125 and a scaled score of −0.5.

## Timing and validity

The Signal starts at zero and invalid. It depends only on `input` and
`clock` and has no direct feed subscriptions. Each dependency propagation
that changes a value or validity while the clock is active samples once.
A continuously active clock can therefore sample on each input change.
In the example, the quantity supplies the observation and the trade price
sets the sampling time. Both can change on one trade, which still adds
only one observation. After-packet cleanup resets the impulses to zero.
The Signal ignores that reset because it represents no new trade. The
output holds between samples, including when the clock is inactive or invalid.

Each output stays invalid until its own minimum is met. A sampled invalid or
non-finite input clears shared history and restarts warmup for all outputs.
Zero IQR invalidates
only `scaled`, which recovers when the spread returns. Non-finite results
are invalid. Always check [Signal validity](../concepts/signals.md).

## Window size and performance

Outputs with matching input, clock and window share one history,
even with different `min_periods`. Each requested quartile is calculated at most
once per sample. The graph picks
the implementation at construction from the fixed window size.

- Below 8,192 observations, a sorted array gives constant-time access to
  quartiles. Inserting and evicting samples can move up to the entire array.
- At 8,192 observations and above, a balanced search tree counts repeated
  values and tracks the number of observations in each subtree. Updates,
  ranks and quartile lookups take logarithmic time in the number of distinct
  values.

Both implementations use linear storage and give the same exact ranks and
interpolated quartiles. The tree uses more memory for distinct values.

Use [BollingerBand](bollinger-band.md) for exponentially weighted mean and
standard deviation bands when older observations should fade gradually.
