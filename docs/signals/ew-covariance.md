# EWCovariance

In `EWCovariance`, **EW** stands for **Exponentially Weighted**. The Signal
tracks how two numeric Signals move together, giving more weight to recent
observations. Each half-life halves the weight of an older observation.

A positive slope (`beta`) means that higher values of `x` tend to accompany
higher values of `y`. A positive residual means the latest `y` exceeds the
fitted value.
The slope has units of `y` per unit of `x`, the residual has units of `y`,
and covariance has units of `x` times `y`. Correlation and R² are dimensionless.

## Subscriptions, Callbacks, And Skip Logic

- **Signal dependencies:** `x`, `y`, and `clock` (deduplicated if any share an
  ID). `x` and `y` must be declared in `dependencies()` so `EWCovariance` can
  read their latest snapshots from `SignalContext` on clock ticks.
- **Feed subscriptions:** None (derived signal; never subscribes to raw book or
  trade feeds, `on_after_packet`, or global `now` — `now_subscribed() == false`).
- **Clock behavior** — On a value or validity change to any dependency,
  the signal checks whether `clock` is valid, finite and nonzero. If it is
  inactive, the callback returns before reading `x` or `y` or borrowing shared
  state. A clock that stays nonzero allows subsequent input changes to trigger
  samples. A nonzero clock becoming valid can also trigger a sample without
  changing its value.
- **One sample per tick** — Use a pulse clock such as `TimeClock`. Its cleanup
  resets it to zero, so input changes between ticks do no work beyond the
  clock check. The output holds its level between samples and across
  after-packet impulse resets.
- **Shared state** — Siblings with the same `(x, y, clock, half_life_s, demean)`
  share moments even when output thresholds differ. `PropagationGate` runs
  the update once per propagation. After a valid sample, callbacks with
  `now <= last_ts` leave the state unchanged.

## Parameters

```python
EWCovariance(
    x: Signal,
    y: Signal,
    clock: Signal,
    *,
    output: str = "beta",
    half_life_s: int | float = 300.0,
    min_samples: int = 10,
    min_var: int | float = 1e-12,
    demean: bool = True,
    min_w_sum: int | float = 0.0,
)
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `x` | `Signal` | required | Explanatory / leader numeric signal. |
| `y` | `Signal` | required | Response / target numeric signal. |
| `clock` | `Signal` | required | Sampling gate. Use a pulse such as `TimeClock(1.0)` for periodic sampling. |
| `output` | `str` | `"beta"` | One of `"beta"`, `"corr"`, `"cov"`, `"residual"`, `"r2"`. |
| `half_life_s` | `int \| float` | `300.0` | Continuous-time exponential half-life in seconds (`> 0`, finite). |
| `min_samples` | `int` | `10` | Minimum valid clocked samples before emitting valid output (`>= 2`). |
| `min_var` | `int \| float` | `1e-12` | Non-negative variance floor / ridge shrinkage on `var_x` for `beta` (and `residual` via `beta`) and denominator guard for `corr` / `r2` (`>= 0`, finite). |
| `demean` | `bool` | `True` | When `True`, estimates EW means online (Finch central moments). When `False`, fixes `mean_x = mean_y = 0` and computes uncentered EW second moments (`residual = y - beta * x`), reducing variance for zero-mean short-horizon returns. |
| `min_w_sum` | `int \| float` | `0.0` | Minimum decayed weight required for valid output (finite, `>= 0`). Only values above 1 can require re-warming after a gap. |

Python raises `TypeError` if `x`, `y`, or `clock` is not a Signal. Invalid
keyword parameter types or out-of-range values raise `ValueError`. Rust
reports invalid configuration through `BuildError`.

## Behavior And Validity

On each active `clock` tick where both `x` and `y` are valid finite numbers:

- First sample seeds `w_sum = 1.0`. With `demean=True`, `mean_x = x`,
  `mean_y = y`, `var_x = var_y = cov_xy = 0.0`. With `demean=False`,
  `mean_x = mean_y = 0.0`, `var_x = x^2`, `var_y = y^2`, `cov_xy = x * y`.
- Subsequent samples with `dt = (now_ns - last_ts) * 1e-9 > 0` use `libm::exp`
  and `libm::sqrt` for cross-platform determinism:
  - `d = exp(-ln(2) * dt / half_life_s)`
  - `decayed_weight = d * w_sum`, `w_sum = decayed_weight + 1.0`
  - `alpha = 1.0 / w_sum`, `prior = decayed_weight / w_sum`. Computing a small
    prior weight directly preserves it even when `alpha` rounds to 1.
  - With `demean=True` (Finch 2009):
    - `dx = x - mean_x`, `dy = y - mean_y`
    - When `decayed_weight < 1`, use `mean_x = x - prior * dx` and
      `mean_y = y - prior * dy` to avoid cancellation after long gaps.
      Otherwise use `mean_x += alpha * dx` and `mean_y += alpha * dy`.
    - Each mean retains the rounding error from the last addition. The next
      update and the residual use that correction so small changes still
      count when the inputs have a large constant offset.
    - `var_x = max(0, prior * (var_x + alpha * dx^2))`
    - `var_y = max(0, prior * (var_y + alpha * dy^2))`
    - `cov_xy = prior * (cov_xy + alpha * dx * dy)`
  - With `demean=False` (uncentered / zero-mean):
    - `var_x = max(0, prior * var_x + alpha * x^2)`
    - `var_y = max(0, prior * var_y + alpha * y^2)`
    - `cov_xy = prior * cov_xy + alpha * x * y`

| Output | Formula | Range |
| --- | --- | --- |
| `cov` | `cov_xy` | signed |
| `beta` | `cov_xy / (var_x + min_var)` (`0.0` if denom `<= 0`) | signed |
| `corr` | `clamp((cov_xy / sqrt(var_x)) / sqrt(var_y), -1, 1)` (`0.0` if `var_x <= min_var` or `var_y <= min_var`) | `[-1, 1]` |
| `r2` | `clamp(corr^2, 0, 1)` (`0.0` if `var_x <= min_var` or `var_y <= min_var`) | `[0, 1]` |
| `residual` | `(y - mean_y) - beta * (x - mean_x)` (equals `y - beta * x` when `demean=False`) | signed |

Each accepted sample contributes 1 to `w_sum`, so thresholds from 0 through 1
always pass the weight check. The check uses the updated weight when valid
sampling resumes. Choose a threshold the clock can reach. For example, with
two half-lives between samples, `w_sum` approaches 4/3 and a threshold of 2
keeps the output invalid indefinitely.

- **Validity, recovery, and non-finite reset:** Initial state is `0.0` and
  invalid until `samples >= min_samples` **and** `w_sum >= min_w_sum`. If `x`
  or `y` is invalid on a clock tick after warm-up, moments and `last_ts` do not
  advance (`dt` spans the full gap once valid inputs resume): `beta`, `corr`,
  `cov`, and `r2` retain their last valid estimate while `residual` invalidates
  (`None`). If a long gap decays `w_sum` below `min_w_sum` upon resumption, all
  outputs invalidate until `w_sum >= min_w_sum` again. If any moment overflows
  to non-finite, `CovState` resets cleanly so it can recover on subsequent
  valid ticks, and non-finite outputs are never emitted as valid.

### Worked Example

With `half_life_s = 1.0`, `min_samples = 3`, `min_var = 0.0`, and `dt = 1.0`s
(`d = 0.5`):

1. `t = 1s`, `(x, y) = (0, 0)`: seeds `w_sum = 1`, `mean_x = 0`, `mean_y = 0` (invalid: `1 < 3`).
2. `t = 2s`, `(x, y) = (2, 4)`: `w_sum = 1.5`, `alpha = 2/3`, `mean_x = 4/3`, `mean_y = 8/3`, `var_x = 8/9`, `var_y = 32/9`, `cov_xy = 16/9` (invalid: `2 < 3`).
3. `t = 3s`, `(x, y) = (4, 6)`: `w_sum = 1.75`, `alpha = 4/7`, `mean_x = 20/7`, `mean_y = 32/7`, `var_x = 104/49 ≈ 2.1224`, `var_y = 208/49 ≈ 4.2449`, `cov_xy = 144/49 ≈ 2.9388`. Now valid (`samples == 3`):
   - `beta = 144 / 104 = 18/13 ≈ 1.3846`
   - `corr = 144 / sqrt(104 * 208) ≈ 0.9791`, `r2 ≈ 0.9586`
   - `residual = (6 - 32/7) - (18/13) * (4 - 20/7) = -2/13 ≈ -0.1538`.

## Python Usage

Estimate a slope between one-second returns. The clock samples both returns
once per second. All three outputs use the same moments.

```python
from monte.signals import EWCovariance, Expression, Midpoint, TimeClock, TimeLag

clk = TimeClock(1.0)
btc = Midpoint("BINANCE.BTCUSDTP")
mon = Midpoint("HYPERLIQUID.MONUSDCP")
r_btc = Expression("(s0 - s1) / s1", [btc, TimeLag(btc, 1.0)])
r_mon = Expression("(s0 - s1) / s1", [mon, TimeLag(mon, 1.0)])

beta = EWCovariance(r_btc, r_mon, clk, output="beta", half_life_s=300.0)
corr = EWCovariance(r_btc, r_mon, clk, output="corr", half_life_s=300.0)
resid = EWCovariance(r_btc, r_mon, clk, output="residual", half_life_s=300.0)
print(beta.id, corr.id, resid.id)
```

## Related Signals

- [TimeClock](time-clock.md) supplies regular sampling pulses.
- [EMA](ema.md) smooths a single input.
- [BollingerBand](bollinger-band.md) measures dispersion around a moving average.
