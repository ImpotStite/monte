# Actors

An **Actor** is the decision-making component that turns a fair-value
`valuation` Signal and your current inventory into concrete order requests
(submit, cancel, modify). New to market-making concepts like edge, skew, and
IOC orders? See the [Trading & Market-Making Primer](../../trading-primer.md) first.

Key rules:

- **One instrument per Actor:** each Actor trades one instrument around its
  `valuation` Signal. While that Signal is invalid, it places no orders.
- **Two built-in types:** a **`Quoter`** rests passive limit orders on both
  sides of the book to earn the spread; an **`Aggressor`** fires immediate
  (IOC) orders when the book crosses far enough through fair value. Several
  Actors can share an instrument and its position.
- **Edge is how far from fair value an Actor must trade** (below it to buy,
  above it to sell), set by `baseline_edge_bps` and rounded outward to the
  price grid.
- **Position skews edge back toward flat:** the side that would grow the
  position widens, the side that would shrink it tightens.
- **`iterations_max` is a hard side limit.** At that position the growing
  side stops, but orders already resting can still fill past it.
- **Strategy mode gates every Actor:** `ReducePosition` trades only toward
  flat, and the paused modes and `Stopped` cancel resting orders and send
  none.

Per type: [Quoter](quoter.md), [Aggressor](aggressor.md), and
[Global Position](global-position.md) for skew and limits across
instruments.

## Contents

- [Inputs](#inputs)
- [Fair Value](#fair-value)
- [Shared Parameters](#shared-parameters)
- [Edge And Position Skew](#edge-and-position-skew)
- [Limits And Strategy Mode](#limits-and-strategy-mode)
- [When Actors Reevaluate](#when-actors-reevaluate)

## Inputs

A Strategy holds one or more Actors. Each Actor trades one instrument and
decides what orders it wants from:

- Fair value and its validity (its `valuation` Signal).
- The edge and its validity, if `baseline_edge_bps` is a Signal.
- Instrument position (`instrument_position`): the Strategy's position in the
  Actor's instrument, shared by every Actor on that instrument.
- Global position (`global_position`), only with a
  [global position projector](global-position.md).
- Strategy mode (`mode`), which the
  [PnL monitor](../strategies/README.md#pnl-monitor) changes on drawdown.
- The book and tick size of its instrument.
- Its own resting orders.

| | [`Quoter`](quoter.md) | [`Aggressor`](aggressor.md) |
| --- | --- | --- |
| Sends | Limit orders, typically passive | IOC orders |
| Use when | You want to earn spread and provide liquidity | The signal is strong enough to cross the spread |
| Order logic | Submit, maintain, cancel, reprice | Fire or not; nothing rests |

Several Actors can share an instrument, for example Quoters at different sizes
and edges plus an Aggressor.

## Fair Value

Fair value is the Strategy's estimate of the base/quote exchange rate:
`fair_value = quote amount / 1 base`.

- It may come from a constant (tests), a midpoint Signal, a fitted model over
  signal sampling features, or a cross-venue blend.
- While fair value is invalid, Actors place no orders.
- Python builds the same Signal graph the Strategy config uses:

```python
from monte.signals import LinearCombination, Midpoint, PriceForSize

coinbase_depth = PriceForSize(
    instrument="COINBASE.MONUSD",
    target_qty=10_000,
    metric="mean",
    max_depth_bps=200,
)
okx_midpoint = Midpoint(instrument="OKX.MONUSDT")

fair_value = LinearCombination(
    weights=[0.8, 0.2],
    signals=[coinbase_depth, okx_midpoint],
)
```

## Shared Parameters

Both Actor types take these:

| Parameter | Effect |
| --- | --- |
| `valuation` | The fair-value Signal. |
| `instrument` | The instrument traded. |
| `quantity` | Order size in base units: a Quoter's resting size, an Aggressor's maximum IOC size. Must be positive, since limits count in multiples of it. |
| `baseline_edge_bps` | Edge per side, in basis points, before position skew: a non-negative number, or a [Signal](#edge-from-a-signal) for an edge that changes over time. |
| `iterations_max` | Position, in iterations, at which the side that would grow it stops. |
| `prop_skew_entry` | How much to widen the side that would increase the position (both sides when flat). |
| `prop_skew_exit` | How much to tighten the side that would reduce the position. |

Type-specific parameters are on [Quoter](quoter.md#parameters),
[Aggressor](aggressor.md#parameters), and
[Global Position](global-position.md#parameters).

## Edge And Position Skew

**Edge** is the profit margin an Actor requires relative to fair value: buy
below fair value, sell above it. **Skew** shifts those margins based on your
current inventory so you steer back toward flat.

**Concrete example:** suppose fair value is `$1.0000` and `baseline_edge_bps`
is `5` (`$0.0005`):
- **When flat (`0` position):** you bid `$0.9995` and ask `$1.0005`.
- **After a buy fill (now long):** you want to sell more than you want to buy,
  so skew widens your bid (e.g. `$0.9992`, less eager to buy) and tightens your
  ask (e.g. `$1.0004`, more eager to sell back to flat).

Both Actor types compute required edge per side using **iterations** (how many
orders' worth of inventory you hold):

```text
iterations = abs(instrument_position) / quantity

Quoter:     p = min(iterations / iterations_widen, 1)
            widen = prop_skew_entry_widen if iterations >= iterations_widen else 0
Aggressor:  p = min(iterations / iterations_max, 1)
            widen = 0

entry = +(prop_skew_entry * p + widen)    # the side that grows the position
exit  = -(prop_skew_exit * p)             # the side that shrinks it

                long (> 0)   short (< 0)   flat
skew_bid        entry        exit          entry
skew_ask        exit         entry         entry

bid_edge_bps = baseline_edge_bps * (1 + skew_bid + skew_global_bid)
ask_edge_bps = baseline_edge_bps * (1 + skew_ask + skew_global_ask)
```

- **The effect is a bias back toward flat.** The Strategy's
  [objective](../strategies/README.md#position-model) is to accumulate quote;
  base is the risk being managed.
- **Quoter:** skew grows linearly up to `iterations_widen`. From there the
  entry side also takes the full `prop_skew_entry_widen` at once, so it quotes
  wider instead of stopping. See [Quoter](quoter.md#widening).
- **Aggressor:** skew grows to `iterations_max` and it stops taking there.
- **`skew_global_*`** apply only with a
  [global position projector](global-position.md#global-skew); otherwise they
  are zero.
- **Example:** with entry `0.2`, exit `0.1`, and widen `0.5`, a Quoter at
  `iterations_widen` long asks for 1.7x the baseline edge to buy more and 0.9x to
  sell.
- **Rounding:** iterations within 1e-9 of a threshold count as reaching it, so
  a position of exactly `n × quantity` is `n` iterations.

### Edge from a Signal

`baseline_edge_bps` can be a Signal instead of a number, for example to
quote wider when recent volatility rises. The Actor uses the Signal's current
value wherever the formulas above use `baseline_edge_bps`.

- **Set your own bounds.** Nothing limits the Signal's value, and an edge near
  zero quotes at fair value. Bound it with an [Expression](../../signals/expression.md),
  such as `Expression("clamp(s0, 1, 10)", [edge])` for 1 to 10 bps. The bounds
  apply before skew, so a skewed side can still fall outside them.
- **An unusable value stops trading.** While the Signal is invalid, not finite
  or negative, the Quoter pulls both sides and the Aggressor sends no orders.
  A negative edge would bid above fair value and offer below it.

[An edge that follows volatility](../strategies/config.md#an-edge-that-follows-volatility)
has a full example.

### From edge to price

Edge converts to a price rounded outward to the price grid (the tick size, or
a Quoter's `level_spacing`):

```text
bid_price = round_down_to_tick(fair_value * (1 - bid_edge_bps / 10,000))
ask_price = round_up_to_tick(fair_value * (1 + ask_edge_bps / 10,000))
```

- Rounding outward protects the requested edge: a bid rounded up would pay
  more than intended, an ask rounded down would sell cheaper.
- The edge of an existing price is `(fair_value / price - 1) * 10,000` for a
  bid and `(price / fair_value - 1) * 10,000` for an ask.

## Limits And Strategy Mode

`iterations_max`, and `global_iterations_max` if set, are hard side limits:

- **Long `iterations_max` or more:** no bids or buys. A Quoter cancels any
  existing bid but may still quote the ask, with the full exit skew.
- **Short `iterations_max` or more:** no asks or sells, symmetrically.
- **The limit wins over edge.** A Quoter cancels a position-increasing order
  even if it still has enough edge; an Aggressor skips IOCs on that side.
- **It stops new entry orders; it does not shrink them.** Orders already
  resting can still fill, so a [ladder of `num_levels` bids](quoter.md#levels)
  can carry the position past `iterations_max` in one sweep (one large incoming
  sell filling multiple levels at once).
- **An Aggressor also counts its unanswered IOCs**; see
  [In-flight IOCs](aggressor.md#in-flight-iocs).
- **The Strategy adds `max_short_position`** on top; see
  [Position Model](../strategies/README.md#position-model).

[Strategy mode](../strategies/README.md#strategy-state-machine) gates both
types:

| Mode | Actors may |
| --- | --- |
| `Normal` | Trade either side, subject to edge and the limits above. |
| `ReducePosition` | Trade only the side that reduces absolute `instrument_position`, sized `min(quantity, abs(position))` so it does not overshoot flat. Once flat, the Strategy moves to `Stopped`. |
| `NormalPaused`, `ReducePositionPaused`, `NormalOutsideTradingHours`, `ReducePositionOutsideTradingHours`, `Stopped` | Send no new orders; resting orders are canceled. |

### Order size rules and minimums

Every order is checked against the venue's size grid, minimum quantity, and
minimum notional value (`price × quantity`, `OrderSizeRules`), read from the
venue at startup live and from the recording/spec in simulation (plus the live
minimum value on Aftermath, HelloTrade and Hyperliquid, which recordings do
not hold):

- **Configured `quantity` is never rounded:** a `quantity` off the venue's size
  grid or below its minimum quantity fails strategy build immediately.
- **Reducing orders snap to the grid:** because position is a running sum of
  floating-point fills, `min(quantity, abs(position))` can carry residue like
  `0.00009000000000000021`. Residue snaps to the nearest grid step, and sizes
  between steps round down.
- **Below minimums → no order sent:** in every mode, if an order falls below one
  grid unit, minimum quantity, or minimum value, the Actor skips it rather than
  sending a guaranteed reject. Crystal's minimum value covers only resting
  orders, so an Aggressor there can still trade less.
- **Aftermath** checks the minimum at its mark price. Monte uses the
  strategy's PnL mark as an estimate for both orders and price-drop warnings.
  If the two marks differ, an order near the minimum can still be rejected
  or skipped. A missing or nonpositive PnL mark blocks new orders when the
  minimum applies.
- **Price-drop warnings:** because minimum value depends on price, a previously
  valid `quantity` can drop below the venue's minimum value if the asset price
  falls. The live loop logs a warning and an info line once the order recovers
  with 1% headroom. Except on Aftermath, it estimates the order price at 1%
  below the lower of fair value and [bid-side fair value](quoter.md#per-side-valuations).

## When Actors Reevaluate

- When their fair value, or the Signal that sets their edge, changes in value
  or validity.
- When the best bid or ask price on the instrument they trade changes,
  including when a side appears or disappears. A change in quantity alone
  does not trigger reevaluation unless it changes a valuation or edge Signal.
- On any fill in the Strategy. The Strategy updates instrument positions and
  global position projectors, then wakes every Actor as for a fair-value
  update. The Actor that owns the order also gets its order-event callback.
- On events applied to their own orders; see
  [Order Management](../order-management.md#what-actors-see).

The Strategy compares best prices, valuations and edge Signals before and after the
packet’s main updates. It then compares those Signals again around the
end-of-packet Signal updates. A move that reverses within either phase
does not by itself wake the Actor. A move in the main updates that reverses
during the end-of-packet updates can trigger both callbacks.

If a valuation or edge Signal is invalid at both ends of a phase, the Actor ignores
changes to its stored number. A change from valid to invalid or back
still wakes the Actor, even when the number stays the same.

Downstream Signals still receive every impulse. An impulse that leaves the
values and validity of these Signals unchanged does not wake the Actor on its own.
Packet cleanup resets impulses without waking Actors, so the same nonzero
impulse in two consecutive packets can wake an Actor twice.

An edge Signal can also change during cleanup, as a `PreviousPacket` does. No
Actor acts during cleanup, so the Strategy reevaluates the Actors on that
instrument at its next decision, usually the next packet or clock tick. An edge
built directly on an impulse therefore reprices twice: when the impulse arrives
and again after it resets.

A fill can change skew without fair value moving. A Quoter may then
reprice, cancel a side that is no longer allowed, or refill a filled side.
Partial fills wake Actors too.

Actors and their Signals are combined into a config by
[`Strategy`](../strategies/README.md).
