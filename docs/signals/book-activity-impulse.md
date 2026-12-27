# BookActivityImpulse

Use `BookActivityImpulse` to measure how much displayed liquidity traders add
or withdraw during a [packet](../glossary.md). If traders pull four units
from the bid and four from the ask, directional pressure can be zero while
eight units of liquidity disappear. This Signal reports both the total and
the contribution from each side.

## Python usage

```python
from monte.signals import BookActivityImpulse

instrument = "COINBASE.BTCUSD"
withdrawals = BookActivityImpulse(instrument, metric="gross_cancel", unit="base")
replenishment = BookActivityImpulse(instrument, metric="gross_add", unit="base")
net = BookActivityImpulse(instrument, metric="net_liquidity", unit="base")
print(withdrawals.id, replenishment.id, net.id)
```

## Parameters

| Name | Python type | Default | Meaning |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Nonempty instrument ID. |
| `metric` | `str` | `"gross_cancel"` | One of the seven outputs below. |
| `levels` | `int` | `3` | Number of best prices to track on each side, from 1 to 20. All ranks have equal weight. |
| `unit` | `str` | `"normalized"` | `"base"` for quantity, `"notional"` for quantity times price, or `"normalized"` for a fraction of displayed depth. |
| `passive_only` | `bool` | `True` | Deduct aggressive executions matched to book reductions in this packet. With `False`, count all visible reductions, including synthetic trade impact. |

| Metric | Packet output |
| --- | --- |
| `bid_add`, `ask_add` | Quantity added on the named side. |
| `bid_cancel`, `ask_cancel` | Quantity removed on the named side after any trade deductions. |
| `gross_add` | Sum of both sides' additions. |
| `gross_cancel` | Sum of both sides' removals. |
| `net_liquidity` | Gross additions minus gross cancellations. Positive means net replenishment. |

Only `net_liquidity` can be negative. Repeated updates can accumulate more
than one book's worth of normalized activity in a packet.

## Calculation

The Signal compares prices in the previous and current top `levels` on
each side. An increase at a price is an addition. A decrease is a potential
cancellation. Moving into or out of the tracked window alone contributes
nothing. When a side has fewer than `levels` prices, all its visible depth
is tracked. The limit of 20 matches the depth every feed keeps, so a level
the feed drops for being far from the midpoint is never counted as a
cancellation.

If a batch changes a price that enters or leaves the window, the Signal
counts the change from its quantity before the batch to its final quantity.
For example, with `levels=1`, suppose the best bid has 10 units at 100.
A batch adds 8 units at 101 and cuts the bid at 100 to 4. The Signal counts
8 added and 6 removed. If the bid at 100 had stayed at 10, the Signal would
count only the 8 added. Moving an order works the same way: its quantity
counts as removed at the old price and added at the new one, provided each
price is in the window before or after the move.

For normalized output, sum price times quantity over both sides' tracked
levels before and after each update. Divide each notional change by the
larger of these two depths. A zero denominator contributes zero. Each
single-level update has its own denominator. A multi-level batch has one
denominator for the whole batch.

With `passive_only=True`, an aggressive buy matches a reduction on the ask
and a sell matches a reduction on the bid, at the exact execution price.
For example, if a buy at 102 also clears five units at 101, those five
units count as withdrawals even when 102 is outside the tracked window.
The buy uses up the quantity it took at 102, so a later cancellation there
still counts.
Either callback may arrive first. A trade alone contributes zero. An
ordinary reduction is visible immediately and a later match revises it
using the original depth. Matches consume quantities in arrival order at
each price, including split fills. An explicitly linked order reduction
waits for its own execution before publishing any unfilled remainder.
Unrelated updates at other prices leave those matches intact. An unlinked
execution and an independent cancellation at the same price can be ambiguous.

An off-book trade fills an order the visible book never showed, such as a
Retail Price Improvement (RPI) order on Binance, Bitget, Bybit, KuCoin or OKX. It is
never matched to a reduction, so a real cancellation at its price still counts. This relies on
the venue flagging the trade. Recordings made before the flag was archived
treat it as an ordinary trade.

## Worked example

With two levels, seed bids at 100 and 99 and asks at 101 and 102, each
holding 10 units. Total notional depth is 4,020.

1. The bid at 100 drops to 6. This adds 4 base units to `bid_cancel`.
2. In a second update in the same packet, the ask at 101 drops to 6.
   This adds 4 units to `ask_cancel`. Gross cancellations are now 8 base
   units, 804 notional, or `400 / 4020 + 404 / 3620` normalized.
3. If a buy of 3 at 101 then arrives in that packet without further
   book impact, passive ask cancellations fall to 1. Gross cancellations
   become 5 base units and net liquidity is −5. The normalized gross
   cancellation becomes `400 / 4020 + 101 / 3620`.

## Callbacks and validity

- There are no Signal dependencies. Book callbacks supply displayed depth.
  A change strictly behind a full window can skip the comparison when it
  affects only that price. Moving an order or removing crossed quotes can
  change other prices too, so the Signal checks both sides in those cases.
- Only passive attribution subscribes to trades. If the feed applies a trade
  before the book update arrives, the trade callback accounts for the changes
  immediately. The following synthetic book callback leaves them unchanged.
- The Signal starts invalid. The first valid book seeds at zero. Missing or
  crossed quotes discard packet activity and pending matches. A valid book
  restores a zero baseline. A snapshot also starts a new baseline, even
  partway through a packet.
- Packet consumers see the accumulated values before `on_after_packet`.
  Cleanup resets valid outputs to zero and discards all unmatched quantities,
  including on trade-only packets. A later packet cannot revise an earlier one.
- Outputs with the same instrument, level count and passive setting in one
  graph share the book comparison and matching work across metrics and units.

## Related Signals

- [PassiveOFIImpulse](passive-ofi-impulse.md) measures directional pressure.
  Its top-level mode weights prices by inverse rank and publishes provisional
  trade deductions. The two Signals share price comparison and matching code.
- [TradePacketAccumulatorImpulse](trade-packet-accumulator-impulse.md) measures
  aggressive executions directly.
