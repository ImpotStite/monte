# PriceForSize

Average fill price (VWAP — Volume-Weighted Average Price) to execute a target
base quantity (amount of the base asset, e.g. `10,000` MON on `MONUSD`) against
an instrument's aggregate order book.

Walking through real book depth filters out tiny top-of-book noise orders that
can distort [`Midpoint`](midpoint.md), showing what a fixed base clip actually
costs to execute. Use `PriceForSize` when you want a fixed number of base units
(for example, matching a fixed strategy order size), and
[`PriceForNotional`](price-for-notional.md) when you want a fixed quote/dollar
value that stays invariant across price levels.

- **Feed subscription:** book updates for `instrument`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `target_qty` | `int \| float` | required | Must be positive (base units) |
| `metric` | `str` | `"mean"` | `"bid"`, `"ask"`, or `"mean"` |
| `invalid_if_out_of_size` | `bool` | `true` | If `true`, becomes invalid when displayed depth is insufficient |
| `max_depth_bps` | `int \| float \| None` | `None` | Optional; must be finite and non-negative |
| `exclude_own_orders` | `bool` | `false` | If `true`, prices the book without this strategy's own resting orders |

## Behavior And Validity

- Starts invalid until the first book update for `instrument`.
- **`metric`:**
  - `bid`: walks aggregate bid depth and emits the average fill price to sell
    `target_qty`.
  - `ask`: walks aggregate ask depth and emits the average fill price to buy
    `target_qty`.
  - `mean`: emits the average of the `bid` and `ask` VWAP prices.
- **AMM pool levels:** levels whose feed carries a curve range (UNIV3, UNIV4, SLIPSTREAM) are
  priced along the curve rather than at the level's far-edge price. Flat AMM levels without
  curve metadata, such as PENDLE AMM's telescoping slices, are priced at their level price.
- **Depth limits (`max_depth_bps`, in basis points where `1 bps = 0.01%`):**
  - Measured from the best price on the side being consumed. Levels farther
    than `max_depth_bps` from that best price are ignored.
  - On thin books, setting `max_depth_bps` prevents a stray far-away order from
    dominating the walk. Note that `invalid_if_out_of_size=true` alone does not
    prevent this, since a large stray order counts as available depth.
  - With `invalid_if_out_of_size=true`, insufficient depth inside the limit
    makes the signal invalid.
  - With `invalid_if_out_of_size=false`, if the limit excluded a level,
    remaining size is priced at the limit price; if the book simply ends inside
    the limit, remaining size is priced at the outermost available level (as
    without a limit).
  - Large walks on deep books can reach past 25 bps; pass a wider limit, or
    `max_depth_bps=None` to walk the whole book.
  - **The limit can't be deeper than the book the feed keeps**, which is 200 bps
    by default on many venues. A deeper limit, or none, fails when the config
    loads unless you raise
    [`max_book_depth_bps`](../concepts/strategies/config.md#max_book_depth_bps)
    or set it to `0` to keep every level.
- **Excluding own orders (`exclude_own_orders=true`):** our quantity is taken
  off each level first, and a level holding only ours is skipped, as in
  [`Microprice`](microprice.md#behavior-and-validity). The walk and
  `max_depth_bps` then start from the best level that is not only ours. Set it
  when an Actor is valued with the book it quotes: live, our own quote moves the
  price, which moves the quote again. However many levels hold only our orders,
  the walk goes on to the liquidity behind them. `max_depth_bps` starting deeper
  can, rarely, reach past the levels a trimmed feed keeps
  ([`max_book_depth_bps`](../concepts/strategies/config.md#max_book_depth_bps),
  200 bps from the midpoint by default). With `max_depth_bps=25`, the best price
  that is not ours would have to be about 175 bps from the midpoint; the price
  then treats the kept levels as the whole book. Recorded books never show our
  orders, so offline both settings give the same value.
- **Invalid when:** a required side is empty, or lacks enough displayed depth
  (within `max_depth_bps` if set) and `invalid_if_out_of_size=true`.

## Python Usage

```python
from monte.signals import PriceForSize

pfs = PriceForSize(
    "COINBASE.MONUSD",
    target_qty=10_000,
    metric="mean",
    max_depth_bps=25,
)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

- [`PriceForSizeFitSignal`](fit-signals.md#priceforsizefitsignal):
  `price_centered` wrapper around `PriceForSize`. Defaults to
  `invalid_if_out_of_size=False` and `max_depth_bps=25` (adding `_d25` to the
  feature name).

## Related Signals

- [`PriceForNotional`](price-for-notional.md): same book walk targeting quote
  notional instead of base quantity.
- [`PriceForRestingQuantity`](price-for-resting-quantity.md): target size
  derived from opposite-side resting quantity.
- [`Midpoint`](midpoint.md), [`Microprice`](microprice.md): top-of-book prices.
