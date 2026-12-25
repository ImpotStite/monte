# Microprice

Best-level quantity-weighted midpoint for a single instrument—the midpoint
leaned toward the side with less resting quantity:

```text
(best_bid * best_ask_quantity + best_ask * best_bid_quantity)
  / (best_bid_quantity + best_ask_quantity)
```

Notice the **cross-weighting**: `best_ask` is weighted by `best_bid_quantity`,
and `best_bid` is weighted by `best_ask_quantity`. When the bid is heavy and
the ask is thin—say `1,000` resting at `$100.00` bid versus only `10` at
`$100.01` ask—the thin ask is far more likely to be consumed next, pulling the
expected next price up toward `$100.01` (`$100.0099` instead of the `$100.005`
midpoint).

Optionally excludes this strategy's own resting orders from the book before
computing the best levels.

- **Feed subscription:** book updates for `instrument`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `exclude_own_orders` | `bool` | `false` | If `true`, subtracts this strategy's own resting orders before reading the top of book |

## Behavior And Validity

- Starts invalid until the first book update for `instrument`.
- Updates on every book update for `instrument`.
- **Excluding own orders (`exclude_own_orders=true`):**
  - This strategy's own resting quantity is subtracted from each level first,
    and any level left empty is skipped. Only this strategy's orders are
    excluded, not other strategies' on the same account.
  - Without exclusion, a live strategy can trigger a self-impact feedback loop:
    posting a large bid increases `best_bid_quantity`, which lifts its own
    `Microprice`, causing it to raise its resting orders even further.
  - A live strategy passes the graph its orders that the venue's book shows
    (accepted good-til-cancelled orders, including those with a cancel or
    modify unanswered) before each market data packet and clock tick.
  - When a packet updates `instrument`'s book, dirty own orders are staged
    without notifying first so `Microprice` recomputes once against the updated
    book (matching simulation).
  - Signal sampling and simulation replay recorded books, which never show the
    strategy's orders, so offline both settings give the same value. Setting
    `exclude_own_orders=true` keeps live and offline configs identical.
- **Invalid when:**
  - Either side is missing (with `exclude_own_orders=true`, also when the top
    16 levels of a side are all ours).
  - Either best quantity is not positive.
  - The book is crossed (`best_bid > best_ask`).
- A locked book (`best_bid == best_ask`) is valid and emits the shared price.

## Markouts

`Microprice(instrument, exclude_own_orders=True)` is the default mark for
PnL and markouts, used live and in simulation unless a Strategy sets
`pnl_mark_signal`. Research scripts without a Strategy use it too. Unlike
[`Midpoint`](midpoint.md), which misreads a fill on the thin side of an
imbalanced book as an immediate loss before the market moves, `Microprice`
reflects top-of-book depth imbalance. See [Glossary](../glossary.md).

## Python Usage

```python
from monte.signals import Microprice

mark = Microprice("KURU2.MONUSDC", exclude_own_orders=True)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

- [`MicropriceFitSignal`](fit-signals.md#micropricefitsignal): `price_centered`
  wrapper around `Microprice`. Defaults to `exclude_own_orders=True` (unlike
  raw `Microprice`, which defaults to `False`) so live fitted models read the
  book without our own orders, matching recorded books sampled during fitting.

## Related Signals

- [`Midpoint`](midpoint.md): unweighted best bid/ask midpoint.
- [`PriceForRestingQuantity`](price-for-resting-quantity.md): depth-aware price
  driven by resting quantity across one or more levels.
