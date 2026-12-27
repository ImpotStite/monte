# LinearCombination

Computes a weighted sum of child Signals:

```text
sum(weights[i] * signals[i])
```

Commonly used as the fair-value `valuation` Signal produced by a fitted linear
model.

- **Dependencies:** all Signals listed in `signals`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `weights` | `Sequence[int \| float]` | required | Must have the same length as `signals` |
| `signals` | `Sequence[Signal]` | required | Must have the same length as `weights` |

## Behavior And Validity

- Updates whenever any dependency in `signals` updates.
- Emits `sum(weights[i] * signals[i])`.
- **Invalid when:** any dependency in `signals` is invalid.

## Python Usage

```python
from monte.signals import LinearCombination, PriceForNotional

fair_value = LinearCombination(
    weights=[0.7, 0.3],
    signals=[
        PriceForNotional("COINBASE.MONUSD", 10_000, metric="mean", max_depth_bps=200),
        PriceForNotional("BINANCE.MONUSDTP", 10_000, metric="mean", max_depth_bps=200),
    ],
)
```

## Related Signals

- [`Expression`](expression.md): arbitrary nonlinear formulas, comparisons, and
  lazy `if(...)` branching.
- [`Cond`](cond.md): gate a `LinearCombination` with validity semantics (for
  example, falling back when one reference venue is invalid).
