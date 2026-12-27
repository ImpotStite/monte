# PriceForRestingQuantity

Depth-aware book price inferred by summing resting quantity across the inside
levels (the top/best levels closest to the midpoint) of one side and walking
the opposite side's depth for that quantity.

Walking the **opposite** side for the resting quantity generalizes
[`Microprice`](microprice.md) across multiple book levels. When resting bid
depth is heavy and the ask side is thin, walking the asks for that large bid
quantity penetrates deeper up the ask ladder and pulls `mean` upward; when asks
outweigh bids, the reverse pulls `mean` downward. Because the walk size comes
from the book itself, it adapts automatically to changing liquidity regimes
without hardcoding a fixed clip size.

- **Feed subscription:** book updates for `instrument`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `max_depth_bps` | `int \| float` | required | Must be finite and non-negative |
| `metric` | `str` | `"mean"` | `"bid"`, `"ask"`, or `"mean"` |
| `levels` | `int` | `1` | Must be a positive integer |
| `max_size` | `int \| float \| None` | `None` | Optional; when present, must be positive |

## Behavior And Validity

- Starts invalid until the first book update for `instrument`.
- **`metric`:**
  - `ask`: sums quantity resting on the inside (best) `levels` bids, optionally
    caps that quantity at `max_size`, then walks ask depth and emits the average
    fill price to buy that quantity.
  - `bid`: performs the symmetric calculation from the inside (best) `levels`
    asks into bid depth.
  - `mean`: emits the average of the `bid` and `ask` prices.
- **Depth cap (`max_depth_bps`):**
  - Measured from the quantity-weighted average price (VWAP) of the inside
    `levels` on the **resting** side (unlike [`PriceForSize`](price-for-size.md)
    and [`PriceForNotional`](price-for-notional.md), which measure from the best
    price on the side being consumed). Anchoring to the resting side's VWAP
    bounds the walk relative to where the driving liquidity actually sits, so a
    wide spread or empty top level on the opposite side cannot shift the cap
    arbitrarily far away.
  - If the opposite-side walk reaches a price beyond `max_depth_bps`, or runs
    out of displayed levels, any remaining quantity is filled at the capped
    price.
  - It can't be deeper than the book the feed keeps
    ([`max_book_depth_bps`](../concepts/strategies/config.md#max_book_depth_bps),
    200 bps by default on many venues), or the config fails to load.
- **AMM pool levels:** levels drawn from an AMM pool (UNIV3, UNIV4, SLIPSTREAM) are priced
  along their curve range rather than at their far-edge price.
- **Invalid when:** the resting side required by `metric` has fewer than
  `levels` levels.

## Python Usage

```python
from monte.signals import PriceForRestingQuantity

pfrq = PriceForRestingQuantity(
    "KURU2.MONUSDC",
    max_depth_bps=25,
    metric="mean",
    levels=1,
    max_size=10_000,
)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

- [`PriceForRestingQuantityFitSignal`](fit-signals.md#priceforrestingquantityfitsignal):
  `price_centered` wrapper around `PriceForRestingQuantity`.

## Related Signals

- [`PriceForSize`](price-for-size.md), [`PriceForNotional`](price-for-notional.md):
  book walks with fixed base quantity or quote notional targets.
- [`Microprice`](microprice.md): top-of-book quantity-weighted midpoint.
