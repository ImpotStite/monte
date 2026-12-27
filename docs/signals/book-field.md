# BookField

Exposes a single field (`price`, `quantity`, `near_price`, or `far_price`) at a
zero-indexed aggregate order book level for one instrument.

- **Feed subscription:** book updates for `instrument`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `side` | `str` | required | `"bid"` or `"ask"` |
| `field` | `str` | required | `"price"`, `"quantity"`, `"near_price"`, or `"far_price"` |
| `level` | `int` | `0` | Zero-based aggregate book level (`>= 0`) |
| `exclude_own_orders` | `bool` | `false` | If `true`, reads the book without this strategy's own resting orders. `price` and `quantity` only |

## Behavior And Validity

- Starts invalid until the first book update for `instrument`.
- Updates on every book update for `instrument` and emits the selected field at
  aggregate level `level`. An aggregate book merges all resting orders sharing
  the same price into one level, sorted best-first: bids from highest price
  down, asks from lowest price up, so `level=0` is always the top of book (best
  bid or best ask), `level=1` is the second-best price, and so on.
- **AMM curve fields (`near_price`, `far_price`):** concentrated-liquidity AMMs
  (UNIV3, UNIV4, SLIPSTREAM) have no discrete resting orders; Monte instead
  represents each tick range as a synthetic book level whose execution price
  moves continuously along the pool's bonding curve from `near_price` (where a
  taker starts) to `far_price` (where consuming the entire level ends), both
  before pool fees (`near_price` at `level=0` is the pool's exact spot price).
  On UNIV3 and UNIV4, `field="price"` equals `far_price` before fees. Include
  [taker costs](../venues/market-data/univ4.md#using-pre-fee-prices) separately
  when comparing prices across venues. SLIPSTREAM includes the fee in
  `price`. Only these three venues carry curve ranges.
- **Excluding own orders (`exclude_own_orders=true`):** our quantity is taken off
  each level first and a level left empty is skipped, as in
  [`Microprice`](microprice.md#behavior-and-validity), so `level` counts the
  levels holding someone else's quantity. Recorded books never show our orders,
  so offline both settings give the same value.
- **Invalid when:**
  - The requested `level` does not exist on `side`.
  - With `exclude_own_orders=true`, reaching the requested level would require
    skipping 16 or more levels occupied entirely by our orders.
  - `field` is `near_price` or `far_price` and the level has no AMM curve
    range.

## Python Usage

```python
from monte.signals import BookField

best_bid = BookField("KURU2.MONUSDC", side="bid", field="price", level=0)
best_ask_qty = BookField("KURU2.MONUSDC", side="ask", field="quantity", level=0)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

`BookField` has no standalone `FitSignal` wrapper, but it is used as a building
block in:

- [`SpreadFilteredMidpointFitSignal`](fit-signals.md#spreadfilteredmidpointfitsignal)
- [`TopOfBookImbalanceFitSignal`](fit-signals.md#topofbookimbalancefitsignal)

## Related Signals

- [`Midpoint`](midpoint.md), [`Microprice`](microprice.md): top-of-book
  composite prices.
- [`Expression`](expression.md): combine multiple `BookField` signals (for
  example, spread or imbalance).
