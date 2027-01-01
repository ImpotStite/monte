# Quoter

- **A Quoter rests limit orders around fair value** and keeps each one while
  its edge stays inside a band, so small fair-value moves do not churn cancels
  and submits.
- **An order is repriced** when its edge drops below
  `side_edge * (1 - prop_maintain)`, when its edge exceeds
  `side_edge * (1 + prop_improve)` and a tighter price is available, or when
  it is larger than the desired size.
- **Between `iterations_widen` and `iterations_max` it keeps quoting the entry
  side, but wider** by `prop_skew_entry_widen` (default `0`: no widening). At
  `iterations_max` that side stops.
- **`price_change_mode` sequences a reprice** (default `cancel_and_submit`).
  `modify` needs a single level and a venue with a
  [native modify](../order-management.md#modifies).
- **`num_levels > 1` rests a ladder** spaced by `level_spacing`. The band
  applies to the innermost order; while it holds, the ladder holds.
- **`bid_valuation` and `ask_valuation` price one side off its own Signal**
  instead of `valuation`, so a side can move ahead of fair value in a fast
  move while the other stays put.

Read [Actors](README.md) first for fair value, edge, skew, and limits.
Related: [Aggressor](aggressor.md), [Global Position](global-position.md).

## Contents

- [Submit vs maintenance edges](#submit-vs-maintenance-edges)
- [Worked example](#worked-example)
- [Parameters](#parameters)
- [Widening](#widening)
- [Price change modes](#price-change-modes)
- [Levels](#levels)
- [Per-side valuations](#per-side-valuations)

## Submit vs maintenance edges

When `baseline_edge_bps` is [a Signal](README.md#edge-from-a-signal), a change
in it alone can move a resting order. As the required edge grows, the Quoter moves the
order outward if its edge falls below the new band. Inside the band it
keeps its queue position. An invalid, non-finite or negative value
pulls both sides until it recovers.

Fair value jitters around tick boundaries. Repricing every time the ideal
price moves a tick would churn cancels and submits and give up queue priority
at that price level, so a Quoter submits at one edge and keeps an order while
it stays within a band:

```text
submit_edge_bps     = side_edge_bps                       (from skew)
cancel_outward_edge = submit_edge_bps * (1 - prop_maintain)
cancel_inward_edge  = submit_edge_bps * (1 + prop_improve)
```

When `submit_edge_bps <= 1e-9` (zero, near-zero float residue, or negative edge
from aggressive exit skew), the band width scales off
`scale = baseline_edge_bps` (the edge before skew) so the band does not
invert or collapse:

```text
cancel_outward_edge = submit_edge_bps - scale * prop_maintain
cancel_inward_edge  = submit_edge_bps + scale * prop_improve
```

An existing order is repriced when:

- **Its edge is below `cancel_outward_edge`** (fair value moved *closer* to the
  order, shrinking its edge and raising adverse-selection risk): replace it
  with a wider order.
- **Its edge is above `cancel_inward_edge` and the new submit price is
  tighter** (fair value moved *away* from the order, leaving it too passive to
  fill): replace it with a tighter order.
- **It is larger than the desired quantity**, for example after
  `ReducePosition` clips the size.

Otherwise it stays; the band edges are inclusive.

### Orders that rest at a rate

On [`PENDLELOB`](../../venues/market-data/pendle-lob.md#simulation) an order
fixes an implied rate, so its price moves with time. The Quoter measures the
edge at the order's price now, not at the price it submitted. For example, an
ask for a Yield Token (`YT`) 13 days before maturity loses about 0.3% of its
price in an hour. If fair value has not moved, an edge of 50 bps is down to
about 18, and the ask is repriced. If fair value fell with it, the rate has not
moved and the ask stays.

Pendle's displayed prices can be up to 200 s old, so the order's price is only
known to within 200 s of this drift. The Quoter keeps an order that could still
be inside the band, and does not tighten one for a gain within this margin plus
one tick. The margin is negligible far from maturity, but on a `YT` it reaches
about 0.2% of the price one day before it, and 5% one hour before.

## Worked example

```python
from monte.strategy import Quoter

quoter = Quoter(
    valuation=fair_value,
    instrument="KURU2.MONUSDC",
    quantity=1_000,
    iterations_widen=50,
    iterations_max=100,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
```

With fair value `5.00`, tick `0.0001`, and the Strategy long 25,000
(`p = 25 / 50 = 0.5`):

| | Bid | Ask |
| --- | --- | --- |
| Skew | `+0.5` (entry) | `-0.25` (exit) |
| Edge | `2 * (1 + 0.5 * 0.5) = 2.5` bps | `2 * (1 - 0.5 * 0.25) = 1.75` bps |
| Raw price | `4.99875` | `5.000875` |
| Rounded outward | `4.9987` | `5.0009` |
| Maintain band | `1.75` to `2.5` bps | `1.225` to `1.75` bps |

- The bid is kept until fair value falls below about `4.99957`, where its edge
  drops under 1.75 bps; then it is repriced lower.
- With `prop_improve = 0`, it is repriced higher as soon as fair value reaches
  about `5.00005`, where the submit price rounds to `4.9988`.
- Being long, the Quoter bids further away and offers closer: it leans toward
  selling back to flat.

## Parameters

On top of the [shared parameters](README.md#shared-parameters):

| Parameter | Default | Effect |
| --- | --- | --- |
| `iterations_widen` | required | Position, in iterations, at which skew reaches full effect and the entry side starts to widen. At most `iterations_max`. |
| `prop_skew_entry_widen` | `0` | Extra widening of the entry side from `iterations_widen` on, applied in full at once. |
| `prop_maintain` | required | Share of submit edge an existing order may lose before it is repriced wider. |
| `prop_improve` | `0` | Share of extra edge an existing order may have before it is repriced tighter. |
| `price_change_mode` | `cancel_and_submit` | How a reprice is sequenced; see [Price change modes](#price-change-modes). |
| `post_only` | `False` | Mark limit orders [post-only](../../trading-primer.md#7-quant-jargon-cheat-sheet) (rest passively as maker; reject instead of crossing the spread) at venues that support it. |
| `num_levels` | `1` | Orders rested per side. |
| `level_spacing` | tick size | Price grid for every order and distance between levels. A multiple of the tick size; required when `num_levels > 1`. |
| `bid_valuation` | none | Signal the bid is priced and maintained against instead of `valuation`. See [Per-side valuations](#per-side-valuations). |
| `ask_valuation` | none | Signal the ask is priced and maintained against instead of `valuation`. |

## Widening

Between `iterations_widen` and `iterations_max` a Quoter keeps quoting its
entry side, but wider:

- Skew grows linearly up to `iterations_widen`, as in
  [Edge And Position Skew](README.md#edge-and-position-skew).
- From `iterations_widen`, the entry side also takes the full
  `prop_skew_entry_widen` at once. At the default `0` it does not widen.
- At `iterations_max` the entry side stops.
- Requires `iterations_max >= iterations_widen > 0`. With the two equal, the
  Quoter skews and stops as the old `max_position = iterations_max × quantity`
  did.

## Price change modes

`price_change_mode` sequences a reprice:

| Mode | Behavior | Tradeoff |
| --- | --- | --- |
| `cancel_then_submit` | Cancel the old order; submit the new one once the cancel is accepted. | Zero double-fill risk, but leaves an unquoted gap during the cancel round trip. |
| `cancel_and_submit` | Send the cancel and the new order together. | Fast repricing without waiting a round trip, but both orders can briefly rest and double-fill if the submit lands before the cancel. |
| `submit_then_cancel` | Submit the new order first. The old one stays resting, and no other replacement is sent while the new one is pending. Once it is accepted, cancel stale same-side orders by internal order ID. | Continuous quoting with no gap even if the new order rejects, at the cost of higher double-fill risk while both orders rest. |
| `modify` | One request cancels the old order and submits the new price and size as a new order. Until the venue answers, the old order cannot be canceled or modified again. | Atomic single request with no double-fill gap, saving venue rate-limit budget and on-chain gas where supported. |

`modify` needs a venue with a native modify, such as Binance, OKX or
Hyperliquid. On any other, strategy validation rejects the Quoter, live and in
simulation. [Modifies](../order-management.md#modifies) lists the venues that have
one, which of them limit it (KURU2 needs `post_only: true`), and whether the old
quote survives when the new one would cross.

A modify can also cost less than a cancel and a submit: one transaction instead
of two on chain, or one request against a rate limit. Where the venue allows
[pipelined modifies](../order-management.md#pipelined-modifies), the Quoter can
reprice again before its last modify is answered.

## Levels

`num_levels` and `level_spacing` set a ladder of orders per side, letting a
Quoter catch larger incoming sweeps at progressively wider edge while outer
levels stay put with minimal cancel/submit churn.

- **`level_spacing` alone** (`num_levels = 1`) only changes the rounding grid:
  every price is a multiple of it.
- **`num_levels > 1`** rests a ladder. The innermost level is the usual price
  rounded outward to the grid; each further level is one `level_spacing`
  wider:

```text
bid_levels = [bid_inner, bid_inner - level_spacing, ..., bid_inner - (num_levels - 1) * level_spacing]
ask_levels = [ask_inner, ask_inner + level_spacing, ..., ask_inner + (num_levels - 1) * level_spacing]
```

### How the ladder moves

The maintenance band applies to the innermost resting order; while it holds,
the ladder holds. A ladder keeps `num_levels` or `num_levels - 1` orders, so
fair value moving back and forth by one level does not keep canceling and
resubmitting the outermost order:

- **Moving out** (the innermost order lost too much edge): cancel it. The new
  levels usually already rest. Submit outer levels only to get back up to
  `num_levels - 1`.
- **Moving in** (the innermost order has more edge than `prop_improve` allows
  and a tighter level is available): submit the new inner level. From a full
  ladder, also cancel the order now outside the outermost level.
- **A fill at the inside:** the next order becomes innermost if it is inside
  the band; otherwise the Quoter refills the inside.
- **No order on the ladder yet**, such as the first quote: build it to
  `num_levels`.

### Ladder rules

- **`ReducePosition`:** remaining reducible quantity (`abs(position)`) is
  allocated from the innermost level outward, each level resting
  `min(quantity, remaining)` on the venue's size grid (see [Actors](README.md))
  and stopping once the remaining quantity falls below the venue's size grid or
  minimum order size/value, so total resting quantity across the ladder never
  exceeds `abs(position)`. Because the outermost slot is not refilled while
  inner levels rest, a partial fill that shrinks an outer level's allocation
  below its resting order cancels that outer order without refilling it,
  temporarily reducing ladder coverage below the remaining position — a
  deliberate tradeoff to avoid overshooting flat.
- **`cancel_then_submit`** submits only once no cancel on that side is in
  flight; **`submit_then_cancel`** cancels only once every level rests.
- **Pending submits:** on a venue that can cancel an order only once accepted
  (`can_cancel_pending_submit = false`), a side with a pending submit adds no
  new levels until it is accepted. A fast move then cannot stack a ladder per
  update; the ladder follows about one acceptance later. `submit_then_cancel`
  waits like this on every venue.
- **`modify`** is not supported with more than one level: a modify names a
  side, not the order at one end of the ladder.

### Tight plus depth

A common setup is two Quoters on one instrument: a tight one with
`num_levels = 1`, and a depth one with several levels on a wider
`level_spacing`. The depth Quoter moves only when its innermost level changes
grid level, so it sends far fewer cancels and submits.

```python
depth_quoter = Quoter(
    valuation=fair_value,
    instrument="KURU2.MONUSDC",
    quantity=1_000,
    iterations_widen=50,
    iterations_max=100,
    baseline_edge_bps=4,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.5,
    prop_improve=1,
    num_levels=3,
    level_spacing=0.00001,
)
```

## Per-side valuations

A Quoter prices both sides off one fair value, so in a fast move a new order
on the side the price is moving toward goes out at the usual edge from a fair
value that has not caught up. On a venue where an order cannot be canceled
until it is accepted, it then sits there through the move. `bid_valuation`
and `ask_valuation` let each side be priced against its own Signal, such as an
ask valuation that adds a predicted up-move from a leading venue to fair
value.

- **A side valuation replaces `valuation` for that side only:** its submit
  price, and the edge its resting order is maintained by. Edge, skew,
  widening, rounding, and levels work as before, measured from it.
- **`valuation` is still the Actor's fair value.** Post-trade records and
  fill edge are measured against it. While it is invalid the Quoter cancels
  everything, whatever the side valuations say.
- **A side valuation that is invalid cancels its side only;** the other side
  keeps quoting.
- **A change to a side valuation wakes the Quoter** just as a change to
  `valuation` does, including a change to its validity alone.
- **Nothing keeps a side valuation outside fair value.** A bid valuation above
  `valuation` bids above fair value; build the Signal so it moves only the
  way it should, for example by adding `max(0, predicted move)`.
- Only a Quoter takes them; an Aggressor with either is refused.

```python
ask_valuation = Expression(...)  # fair value plus a predicted up-move

quoter = Quoter(
    valuation=fair_value,
    ask_valuation=ask_valuation,
    ...
)
```
