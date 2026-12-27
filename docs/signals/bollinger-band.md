# BollingerBand

Computes one output (`middle`, `upper`, `lower`, or `percent_b`) of
exponentially weighted Bollinger bands on an explicit `clock` signal.

Bollinger bands form a rolling volatility envelope around the input's moving
average: `upper` and `lower` widen during volatile regimes and tighten when the
market is calm, giving a regime-adaptive sense of how extreme the current value
is. `percent_b` rescales that position like a z-score—`0.5` sits right at the
rolling mean, `0` and `1` sit at `±num_std` standard deviations, and values
below `0` or above `1` indicate moves outside the band.

```text
alpha         = 2.0 / (max(length, 2.0) + 1.0)
diff          = (input - previous_input) + previous_residual
residual      = (1.0 - alpha) * diff
mean          = input - residual
variance      = (1.0 - alpha) * (variance + alpha * diff^2)
effective_std = max(sqrt(variance), min_std)   # min_std defaults to 0
upper         = mean + num_std * effective_std
lower         = mean - num_std * effective_std
percent_b     = 0.5 + residual / (2 * num_std * effective_std)
```

- **Dependencies:** `input`, `clock`, `length`, `num_std`, optional `min_std`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input` | `Signal` | required | Numeric Signal to track |
| `clock` | `Signal` | required | Numeric Signal; samples when `clock` is valid and nonzero |
| `length` | `Signal` | required | Numeric Signal (typically [`Constant`](constant.md)); clamped to `max(length, 2.0)` |
| `num_std` | `Signal` | required | Numeric Signal (typically [`Constant`](constant.md)); must be non-negative when read |
| `output` | `str` | required | `"middle"`, `"upper"`, `"lower"`, or `"percent_b"` |
| `min_std` | `Signal \| None` | `None` | Optional numeric Signal setting a non-negative floor on the standard deviation; omit for `0.0` |

## Behavior And Validity

- Samples `input` on the exact same schedule and with the same `alpha` as
  [`EMA`](ema.md) with the same `input`, `clock`, and `length`, so
  `output="middle"` equals that `EMA`.
- The first valid sample sets `mean = input`, `residual = 0`, and `variance = 0`, so the band
  starts narrow and widens over roughly `length` samples.
- **`min_std` floor:** After the input has been flat long enough for `variance`
  to reach about zero, the first move sets both the band width and the distance
  from the mean, so its size cancels out. `percent_b` then jumps to the same
  value for any upward move, `0.5 + sqrt((1 - alpha) / alpha) / (2 * num_std)`:
  `1.858` at `length = 60`, `num_std = 2`. A one-tick quote change looks like a
  breakout. Set `min_std`, in the same units as `input`, to stop the band from
  getting that narrow. For example, with `num_std = 2` and a `min_std` of one
  tick, `percent_b` cannot leave `0` to `1` until `input` is more than two ticks
  from the mean. The floor has no effect while `sqrt(variance)` is above it.
  Pass the same `min_std` to every output you use together; otherwise they
  describe different bands.
- While `clock` stays nonzero, such as a [`Constant`](constant.md) clock, a change
  in `num_std` or `min_std` also takes a sample. Bands with a changing
  `min_std` can then differ from the `EMA`. A [`TimeClock`](time-clock.md)
  avoids this, because it is nonzero only when it ticks.
- **`output`:**
  - `middle`: exponentially weighted mean (ignores `num_std` and `min_std`).
  - `upper` / `lower`: `middle ± num_std * max(sqrt(variance), min_std)`.
  - `percent_b`: `(input - lower) / (upper - lower)` for the last sampled input
    (`0` at `lower`, `1` at `upper`). Invalid while the band has zero width
    (`upper == lower`) or twice the half-width overflows. Using the residual
    directly avoids subtracting nearly equal prices when the band is narrow.
- **Invalidation and restart:**
  - A clocked update where `input` or `length` is invalid invalidates the
    output and restarts from the next valid sample.
  - An invalid or negative `num_std` or `min_std` invalidates `upper`, `lower`,
    and `percent_b` (not `middle`). The mean and variance are kept, so the
    outputs return as soon as the parameter is valid again.
- Each `output` is its own Signal with its own state.

## Python Usage

```python
from monte.signals import BollingerBand, Constant, Expression, Midpoint, TimeClock

mid = Midpoint("COINBASE.MONUSD")
clock = TimeClock(interval_seconds=1.0)
length = Constant(60)
num_std = Constant(2.0)
min_std = Expression("s0 * 5e-4", [mid])  # 5 bps, so the band is at least ±10 bps wide

upper = BollingerBand(mid, clock, length, num_std, output="upper", min_std=min_std)
lower = BollingerBand(mid, clock, length, num_std, output="lower", min_std=min_std)
pct_b = BollingerBand(mid, clock, length, num_std, output="percent_b", min_std=min_std)
```

## Related Signals

- [`EMA`](ema.md): identical to `BollingerBand(..., output="middle")` without
  tracking variance.
- [`TimeClock`](time-clock.md): typical `clock` input for fixed-interval bands.
