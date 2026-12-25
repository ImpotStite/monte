# Expression

Evaluates a scalar formula over positional child Signals (`s0`, `s1`, ...),
supporting arithmetic, comparisons, standard math functions, and lazy
`if(condition, true_value, false_value)` branching.

- **Dependencies:** all Signals listed in `signals`
- **Feed subscriptions:** none. The child Signals supply all inputs.
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `expression` | `str` | required | Formula string using `s0`, `s1`, ... (see [Syntax](#syntax)) |
| `signals` | `Sequence[Signal]` | required | Ordered list of child Signals bound to `s0`, `s1`, ... |

## Behavior And Validity

Expression starts invalid. The graph schedules evaluation at initialization
if any child is valid. There is no additional warm-up.
Each child in `signals` supplies a positional input. A value update or a
change in validity can change the result, so either triggers evaluation.
Between updates, the result stays unchanged. Unrelated feed events require
no work. Omit unused children to avoid unnecessary evaluations.

If a child is an [impulse](../concepts/signal-callbacks.md), consumers can
read its transformed value during the packet. After the packet, Expression
recomputes when the child resets so the next packet cannot inherit the old
value. For example, a signed trade quantity of `10000` gives
`tanh(s0 / 10000)` ≈ `0.7616` and `log1p(abs(s0))` ≈ `9.2104`. Both return
to zero when the quantity resets to zero. A formula with a nonzero value
at zero resets to that value. For example, `sigmoid(s0)` returns to `0.5`.

- The result is valid when every input used by the formula is valid and
  every evaluated step is finite. A division by zero or `log1p(-1)` makes
  the result invalid until the formula can be evaluated successfully again.
- **Lazy `if(...)`:** `if(condition, true_value, false_value)` evaluates
  `condition` first, then evaluates only the selected branch. An invalid Signal
  in the unselected branch does not make the expression invalid.
- Comparisons emit `1.0` for true and `0.0` for false. Unary `!` emits `1.0`
  when its input is `0.0`, otherwise `0.0`.
- Integer inputs (such as [`Now`](now.md)) are converted to `f64` during
  evaluation.

## Syntax

`Expression` supports:

- **Variables:** `s0`, `s1`, `s2`, ... (0-based indices into `signals`)
- **Numeric literals** and **parentheses** `(...)`
- **Arithmetic:** `+`, `-`, `*`, `/`
- **Unary operators:** negation `-x`, logical negation `!x`
- **Comparisons:** `>`, `>=`, `<`, `<=`, `==`, `!=`
- **Functions:**
  - `min(x, ...)`: minimum of one or more values.
  - `max(x, ...)`: maximum of one or more values.
  - `exp(x)`: $e^x$.
  - `expm1(x)` computes $e^x - 1$ accurately near zero. For example, it
    converts a log return to a fractional price change.
  - `asinh(x)` is the inverse hyperbolic sine. It preserves the sign of a
    trade quantity, stays close to the input near zero and compresses large
    values logarithmically.
  - `tanh(x)`: hyperbolic tangent, which smoothly bounds a value between `-1`
    and `1`. It stays finite even when `exp(2 * x)` would overflow.
  - `sigmoid(x)` maps a score to the range from 0 to 1 using $1/(1+e^{-x})$.
  - `softplus(x)` computes $\ln(1+e^x)$, a smooth approximation to
    `max(0, x)`. Both `sigmoid` and `softplus` avoid exponential overflow.
  - `erf(x)` is the Gaussian error function. `erfc(x)` computes its
    complement accurately even when `erf(x)` rounds to 1.
  - `sin(x)` and `cos(x)` take angles in radians. `atan(x)` returns the
    inverse tangent in radians.
  - `abs(x)`: absolute value.
  - `clamp(x, lo, hi)`: `x` bounded to `[lo, hi]`. If `lo > hi` or any argument
    is `NaN`, the result is `NaN`.
  - `ln(x)`: natural logarithm.
  - `log2(x)` computes the base-two logarithm. Inputs `x <= 0` invalidate
    the Expression.
  - `log1p(x)`: natural logarithm of `1 + x`, accurate even when `x` is so
    small that `1 + x` rounds to `1`. Inputs `x <= -1` invalidate the
    Expression.
  - `sqrt(x)`: square root.
  - `hypot(x, y)` computes $\sqrt{x^2+y^2}$ without overflowing or
    underflowing the intermediate squares.
  - `pow(x, y)`: $x^y$.
  - `sign(x)`: `-1.0` for negative values, `0.0` for zero, `1.0` for positive
    values, and `NaN` for `NaN`.
  - `if(condition, true_value, false_value)`: emits `true_value` when
    `condition != 0.0`, otherwise emits `false_value`.
  - `floor(x)`: largest integer less than or equal to `x`.
  - `ceil(x)` returns the smallest integer greater than or equal to `x`.
  - `round(x)` returns the nearest integer, with ties away from zero.
    For example, `round(-2.5)` returns `-3`.
  - `mod(x, y)`: Euclidean remainder of `x / y` in `[0, |y|)` (`rem_euclid`).
    Invalidates when `y == 0.0`.

## Python Usage

```python
from monte.signals import BookField, Expression, TradeAttrImpulse

bid = BookField("KURU2.MONUSDC", side="bid", field="price")
ask = BookField("KURU2.MONUSDC", side="ask", field="price")

rel_spread = Expression("(s1 - s0) * 2 / (s1 + s0)", [bid, ask])

quantity = TradeAttrImpulse("BINANCE.MONUSDTP", "signed_quantity")
bounded_quantity = Expression("tanh(s0 / 10000)", [quantity])
log_size = Expression("log1p(abs(s0))", [quantity])
compressed_quantity = Expression("asinh(s0 / 10000)", [quantity])
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

`Expression` is used across many recipe `FitSignal`s, including
[`SpreadFilteredMidpointFitSignal`](fit-signals.md#spreadfilteredmidpointfitsignal),
[`TopOfBookImbalanceFitSignal`](fit-signals.md#topofbookimbalancefitsignal),
[`StaticRatioRelativePriceFitSignal`](fit-signals.md#staticratiorelativepricefitsignal),
and [`AutoRatioRelativePriceFitSignal`](fit-signals.md#autoratiorelativepricefitsignal).

## Related Signals

- [`LinearCombination`](linear-combination.md): specialized weighted sum for
  fitted linear models.
- [`Cond`](cond.md): top-level branching between two Signals (including
  [`Invalid`](invalid.md)).
