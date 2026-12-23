# Midpoint

Best bid/ask midpoint for a single instrument:

```text
(best_bid_price + best_ask_price) / 2
```

Because `Midpoint` looks only at the two top prices, it ignores top-of-book
size imbalance, wide spreads, and tiny dust orders sitting at the touch. When
those matter, prefer [`Microprice`](microprice.md) for top-of-book size
imbalance,
[`SpreadFilteredMidpointFitSignal`](fit-signals.md#spreadfilteredmidpointfitsignal)
to gate out wide spreads, or [`PriceForNotional`](price-for-notional.md) /
[`PriceForSize`](price-for-size.md) to walk past tiny top-of-book orders.

- **Feed subscription:** book updates for `instrument`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `exclude_own_orders` | `bool` | `false` | If `true`, reads the best prices without this strategy's own resting orders |

## Behavior And Validity

- Starts invalid until the first book update for `instrument`.
- Updates on every book update for `instrument`.
- **Excluding own orders (`exclude_own_orders=true`):** a level holding only our
  own quantity is skipped, as in
  [`Microprice`](microprice.md#behavior-and-validity). Set it when an Actor is
  valued with the `Midpoint` of the instrument it quotes: live, our own quote at
  the top of the book moves the midpoint, which moves the quote again.
  Recorded books never show our orders, so offline both settings give the same
  value and a simulation does not show the loop.
- **Invalid when:** either side of the book is missing (with
  `exclude_own_orders=true`, also when the top 16 levels of a side are all
  ours), or the book is crossed (`best_bid_price > best_ask_price`).
- A locked book (`best_bid_price == best_ask_price`) is valid and emits the
  shared price.

## Python Usage

```python
from monte.signals import Midpoint

mid = Midpoint("KURU2.MONUSDC")
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

- [`MidpointFitSignal`](fit-signals.md#midpointfitsignal): direct
  `price_centered` wrapper around `Midpoint`.
- [`SpreadFilteredMidpointFitSignal`](fit-signals.md#spreadfilteredmidpointfitsignal):
  gates `Midpoint` with a maximum relative spread using [`BookField`](book-field.md),
  [`Expression`](expression.md), [`Cond`](cond.md), and [`Invalid`](invalid.md).

## Related Signals

- [`Microprice`](microprice.md): best-level quantity-weighted midpoint.
- [`PriceForNotional`](price-for-notional.md), [`PriceForSize`](price-for-size.md):
  size-aware book prices.
- [`BookField`](book-field.md): individual bid/ask price or quantity levels.
