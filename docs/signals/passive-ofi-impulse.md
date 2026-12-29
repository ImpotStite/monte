# PassiveOFIImpulse

Packet-local [impulse](../concepts/signals.md#impulses) Signal that measures
near-touch (close to the best bid and ask) passive order-flow imbalance (net
additions minus cancellations on bids vs. asks within a price band in basis
points, `1 bps = 0.01%`, or top-N book levels).

Positive values reflect upward buying pressure (new bids added or resting asks
pulled), and negative values reflect downward selling pressure (bids pulled or
new asks added). Setting `passive_only=true` subtracts same-packet trades so
voluntary maker cancellations are isolated from aggressive fills instead of
double-counting trade flow. Splitting `component` into `queue_*` vs.
`reprice_*` separates pre-move queue pulling at existing levels from post-move
level shifts, while `decay_bps` emphasizes levels near the touch and
`power < 1` dampens large outlier order changes.

- **Feed subscription:** book and trade updates for `instrument`
- **Impulse:** yes (resets to `0.0` during after-packet cleanup)

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `band_bps` | `float` | `15` | `0` selects the best bid and ask. Positive values set the band around the previous midpoint in basis points. Ignored when `levels` is set. |
| `unit` | `str` | `"notional"` | `"notional"`, `"base"`, or `"normalized"` |
| `component` | `str` | `"net"` | `"net"`, `"add"`, `"cancel"`, `"queue_add"`, `"queue_cancel"`, `"reprice_add"`, or `"reprice_cancel"` |
| `passive_only` | `bool` | `true` | When `true`, subtracts same-packet trade quantities from near-touch book decreases |
| `decay_bps` | `float \| None` | `None` | Optional `> 0`; exponential distance decay `exp(-dist_bps / decay_bps)` from the previous midpoint (band mode) |
| `levels` | `int \| None` | `None` | Optional `>= 1`; uses the top `levels` prices on each side of the pre-update book to set the price cutoffs instead of `band_bps` |
| `power` | `float` | `1.0` | `>= 0`; exponent applied to the magnitude of each transition (`0` counts events, `0.5` is square-root dampening, `1.0` is linear) |

With `levels` set, the Signal ranks distinct prices from both the old and new
books together on each side, best first, within the pre-update cutoff. A price
at rank `n` gets weight `1 / n`. For example, if one update replaces the best
bid of 100 with 101 and `levels=1`, the addition at 101 gets weight 1 and the
removal at 100 gets weight ½.

## Requesting Multiple Outputs

Within one `SignalGraph`, Signals that differ only in `component` or `power`
share the previous book and compute the change once per feed event. For
example, requesting `net`, `add`, and `cancel` together with the same settings
requires one book comparison. Each output keeps its own trade matching state,
packet total, and validity.

Sharing requires the same `instrument`, `unit`, `passive_only`, and depth
settings. With `levels` set, only the level count matters for depth. Otherwise
the band width must match, and positive bands must also use the same
`decay_bps`. If all requested components are `add`, `queue_add`, or
`reprice_add`, the shared book skips tracking removals for trade matching.

## Behavior And Validity

The signal compares the visible book before and after each update and adds
the resulting contributions within the packet.

- Bid quantity increases and ask quantity decreases contribute positively; bid
  quantity decreases and ask quantity increases contribute negatively.
- With `passive_only=true`, match trades to decreases in base quantity at the
  same resting side and price within a packet. A linked order update takes
  priority. Otherwise match in arrival order. Unlinked trades and independent
  cancellations at the same price can be ambiguous.
- Either update may arrive first. A trade without a matching decrease publishes
  a provisional deduction immediately. A later match revises the original
  contribution using the observed queue reduction or level wipe, its original
  weight and depth, and only the remaining passive quantity. For example, two
  buys of 2 and 3 followed by a 5-unit ask wipe leave both cancel components at
  zero. Other tracked levels swept by a leading trade remain passive
  cancellations even when the execution price is outside the tracked window.
- An off-book trade fills an order the visible book never showed, such as a
  Retail Price Improvement (RPI) order on Binance, Bitget, Bybit, KuCoin or OKX. It
  takes nothing from visible depth, so it never changes this signal. This relies on the venue
  flagging the trade. Recordings made before the flag was archived treat it
  as an ordinary trade.
- Apply `power` to each transition's signed residual after weighting and
  normalization. The queue and reprice components sum to `cancel` for linear
  output (`power=1`). Nonlinear compression need not preserve that identity.
- `component` selects either the signed total (`"net"`), all passive additions
  (`"add"`), all passive cancellations (`"cancel"`), or the 4-way
  queue-vs.-reprice decomposition:
  - `"queue_add"` / `"queue_cancel"`: quantity changes at price levels that
    already existed on that side before the update.
  - `"reprice_add"` / `"reprice_cancel"`: quantity appearing at newly quoted
    price levels or disappearing from levels that were completely pulled.
- `unit="notional"` weights each level's delta by its price (quote currency
  value, `price * Δqty`), `unit="base"` uses base quantity, and
  `unit="normalized"` divides a book contribution by the larger of the
  pre-update and post-update weighted notional depths inside the scope.

**Reset and validity:**

- Invalid until the first valid book snapshot is observed (seeding the baseline
  book without emitting a spurious delta), and invalid across feed resets or
  empty/crossed books.
- **Full snapshots are resyncs:** a full snapshot update (`is_snapshot`, such as
  every `PENDLELOB` image) reseeds the baseline and contributes no passive flow,
  so changes to resting depth shown only through snapshots score zero.
- Otherwise emits the packet's passive OFI delta and resets to `0.0` during
  after-packet cleanup.

## Python Usage

```python
from monte.signals import PassiveOFIImpulse

ofi = PassiveOFIImpulse(
    "BINANCE_PERP.ETHUSDT",
    levels=1,
    unit="notional",
    component="queue_cancel",
    power=0.5,
)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

`PassiveOFIImpulse` has no built-in `FitSignal` wrapper yet.

## Related Signals

- [`BookActivityImpulse`](book-activity-impulse.md) measures gross and side-specific
  changes in liquidity with equal weights across tracked price levels.
- [`BookField`](book-field.md): exposes individual aggregate book level prices
  and quantities.
- [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md):
  measures aggressive trade flow per packet.
- [`EMA`](ema.md): smooths impulse streams across packets.
