# Aggressor

- **An Aggressor sends IOC orders and never rests liquidity.** It buys at
  `aggressor_buy_price` when the best ask is at or below it, sells at
  `aggressor_sell_price` when the best bid is at or above it, and otherwise
  does nothing.
- **Every IOC is `quantity`,** less any [reduce-only](#parameters) trim,
  whatever the best level shows. Its limit
  keeps every unit it fills within the edge, so it may fill past the best
  level; what does not fill expires.
- **Unanswered IOCs count toward a limit.** The side that grows the position
  stops once the filled position plus that side's in-flight IOCs reaches
  `iterations_max_with_inflights`, which defaults to `iterations_max`, so a
  burst of IOCs cannot carry the position past the limit. Raise it for a
  buffer, since IOCs often miss.
- **Only this Aggressor's IOCs count,** and each stays in flight until a fill,
  expiry, or reject.
- **It does not fire twice at the same liquidity.** While an IOC is in
  flight, another on that side goes out only if it crosses a level past the
  in-flight IOC's limit; see [Firing again](#firing-again).

Read [Actors](README.md) first for fair value, edge, skew, and limits.
Related: [Quoter](quoter.md), [Global Position](global-position.md).

## Contents

- [When it fires](#when-it-fires)
- [In-flight IOCs](#in-flight-iocs)
- [Firing again](#firing-again)
- [Parameters](#parameters)

## When it fires

How can a resting ask ever sit *below* `fair_value - edge`? When price
discovery on faster reference venues moves `fair_value` up before slower makers
on the traded venue cancel their stale asks, creating a brief mispricing wide
enough to pay taker fees and still clear your required edge. For example, if
`fair_value` jumps to `$1.0020` and `bid_edge_bps` is `5` (`aggressor_buy_price
= $1.0015`), a stale ask resting at `$1.0010` triggers an immediate IOC buy.

When `baseline_edge_bps` is [a Signal](README.md#edge-from-a-signal), a rise in
the required edge lowers the maximum buy price and raises the minimum sell
price, even if fair value stays put. An invalid, non-finite or
negative value stops new IOCs until it recovers.

Using the skewed edges from
[Edge And Position Skew](README.md#edge-and-position-skew):

```text
aggressor_buy_price  = fair_value * (1 - bid_edge_bps / 10,000)   (max buy price)
aggressor_sell_price = fair_value * (1 + ask_edge_bps / 10,000)   (min sell price)
```

- If `aggressor_buy_price >= best ask`: IOC buy at `aggressor_buy_price`.
- If `aggressor_sell_price <= best bid`: IOC sell at `aggressor_sell_price`.
- Otherwise do nothing.
- IOC quantity is `quantity`, less any position-limit or reduce-only trim.
- Skew uses the filled position, reaching full effect at `iterations_max`.

## In-flight IOCs

An IOC the Aggressor has sent can still fill until the venue answers it
(`ActorContext::in_flight_ioc`, the unfilled quantity per side). So the side
that grows the position stops when either:

- the filled position reaches `iterations_max`, or
- the filled position plus that side's in-flight quantity reaches
  `iterations_max_with_inflights`.

`global_iterations_max` and `global_iterations_max_with_inflights` work the
same way on the global position.

- **The default is safe.** Both limits default to `iterations_max`, so a burst
  of IOCs sent before the first fill arrives cannot carry the position past
  the limit.
- **Set the in-flight limit higher for a buffer.** IOCs often miss (other
  takers grab the liquidity first, or makers cancel before your order arrives),
  so counting every one as filled can stop entry long before the position is
  near the limit.
- **`ReducePosition` counts in-flight IOCs in full**, whatever the in-flight
  limit is, so they cannot carry the position past flat. One that misses only
  delays the rest of the reduction until it is answered.
- **Only this Aggressor's IOCs count.** Other Actors on the same instrument
  share the position but do not see them. The Strategy's
  `max_short_position` is different: it counts every Actor's unanswered IOC
  sells in full, whatever these limits are.
- **An IOC stays in flight until a fill, expiry, or reject.** A venue adapter
  that never answers one would keep that side stopped.

## Firing again

Until the venue answers an IOC, the book the Aggressor sees still shows the
liquidity that IOC is taking, so firing on every update would send IOC after
IOC at the same levels. Instead, while IOCs are in flight on a side
(`ActorContext::in_flight_ioc`'s `buy_limit` and `sell_limit`, the most
aggressive in-flight limit per side):

- **A buy goes out only if its limit crosses an ask above the highest
  in-flight buy limit,** and a sell only if it crosses a bid below the lowest
  in-flight sell limit.
- **So several can be in flight at different levels,** each reaching
  liquidity the earlier ones cannot, but never two for the same level.
- **A more aggressive limit alone is not enough:** with nothing on the book
  past the in-flight limit, the new IOC could only take what the in-flight
  one is already taking.
- **Example:** IOC #1 is in flight with a buy limit of `$1.0040`, and an ask
  rests at `$1.0050`. If `fair_value` rises so the new buy limit is `$1.0060`,
  IOC #2 fires because it reaches the `$1.0050` ask that IOC #1 cannot fill;
  with no ask between `$1.0040` and `$1.0060`, IOC #2 would not fire.
- **Once the IOC is answered,** the side is back to the plain rule in
  [When it fires](#when-it-fires).

## Parameters

On top of the [shared parameters](README.md#shared-parameters) (and the
[global position](global-position.md#parameters) ones):

| Parameter | Default | Effect |
| --- | --- | --- |
| `global_reduce_only` | `False` | Trade only to reduce the [global position](global-position.md#hedge-on-another-venue), sizing each IOC so it cannot go past flat. Needs `global_position_projector`. |
| `iterations_max_with_inflights` | `iterations_max` | The side that grows the position stops once the filled position plus that side's unanswered IOCs reaches this many iterations. At least `iterations_max`. |

It takes none of the Quoter's order-maintenance parameters: `prop_maintain`,
`prop_improve`, `price_change_mode`, or `post_only`.

```python
from monte.strategy import Aggressor

aggressor = Aggressor(
    valuation=fair_value,
    instrument="KURU2.MONUSDC",
    quantity=1_000,
    iterations_max=100,
    baseline_edge_bps=1,
    prop_skew_entry=0.3,
    prop_skew_exit=0.15,
)
```
