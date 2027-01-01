# Order Management

`OrderManager` owns the lifecycle of every order a Strategy sends — turning
Actor `OrderIntent`s into venue `OrderRequest`s and applying venue/simulator
`OrderEvent`s back to order state — using the exact same state machine in live
trading, shadow trading, and simulation.

- **Two order IDs:** every order gets our own internal order ID (which venues
  never see, including the new order created by a modify) and a venue order ID
  once acknowledged.
- **Venue capabilities live in one table** (`monte_core::venue_capabilities`):
  cancels before the venue's [ack](../glossary.md#orders) (its reply that it
  accepted the order), native modifies, pipelined modifies, and required
  [post-only](../trading-primer.md#7-quant-jargon-cheat-sheet) (limit orders
  that must rest passively as maker and reject if they would cross the opposite
  BBO). Live validation, the order manager, and the simulator all read it so
  simulation matches live behavior.
- **Post-only and IOC are mutually exclusive.** A post-only order must rest
  on the book, while an IOC order must execute immediately or expire. If a
  replacement requests both, execution rejects it before canceling the parent.
- **At most one cancel in flight per order:** nothing is queued behind an
  unanswered cancel (except where a venue explicitly supports pipelined
  modifies).
- **Rejects escalate automatically:** repeated submit or cancel rejects back
  off, block a side, or stop the strategy depending on the reject kind and
  mode (see [Rejects](#rejects)).

Simulator timing and fills:
[Execution And Simulator Semantics](execution-and-simulator-semantics.md).
Live policies: [Prod Strategy Architecture](../architecture/prod-strategy-architecture.md#risk-and-shutdown-behavior).

## Contents

- [Flow](#flow)
- [Order IDs](#order-ids)
- [Order States](#order-states)
- [One Cancel In Flight](#one-cancel-in-flight)
- [Modifies](#modifies)
- [What Actors See](#what-actors-see)
- [Rejects](#rejects)
- [Code](#code)

## Flow

The order manager (`OrderManager`, in `crates/execution`) owns every order a
Strategy sends, in live trading, shadow trading, and simulation alike:

- `OrderIntent`: what an Actor wants (submit, cancel, modify).
- `OrderRequest`: a venue-facing request, built by `OrderManager` from an
  intent that passed the Strategy risk gates.
- `OrderEvent`: the venue's answer (accepted, rejected, cancel accepted or
  rejected, fill, expiry), applied to the order manager's book of orders. Live
  venues and the simulator answer in the same shape.

```text
Actor --OrderIntent--> risk gates --> OrderManager --OrderRequest--> ExecutionVenue
Actor <--ActorOrderEvent-- OrderManager <--OrderEvent-- ExecutionVenue
```

## Order IDs

| Name | Whose ID | Example |
| --- | --- | --- |
| Internal order ID (`internal_order_id`) | Ours, assigned by the order manager. Venues never see it. | `Strategy:s\|Quoter:q\|buy\|2` |
| Venue order ID (`venue_order_id`) | The venue's ID for one of our orders, from its ack. | A KURU2 order ID, `sim-3` |
| Order ID (`order_id`) | Any order in market data, ours or anyone's. | A book order in a KURU2 update |

Every order has its own internal order ID, including the new order a modify
creates. Many venues also let us attach an ID of our own to an order, usually
called a client order ID. It keeps the venue's name for it, and is not our
internal order ID.

## Order States

| Status | Meaning |
| --- | --- |
| `PendingSubmit` | Sent; the venue has not acknowledged it. |
| `Resting` | On the book. A partial fill leaves it resting with less remaining. |
| `PendingCancel` | A cancel is in flight for a resting order. |
| `PendingSubmitAndCancel` | A cancel was sent before the submit's ack. |
| `PendingFill` | Off the book and waiting for the venue to report outstanding fills. |
| `Filled`, `Canceled`, `Rejected`, `Expired` | Terminal. |

| From | Event | To |
| --- | --- | --- |
| `PendingSubmit` | Accepted | `Resting` |
| `PendingSubmit` | Rejected | `Rejected` |
| `PendingSubmit` | Cancel sent, if the venue allows it | `PendingSubmitAndCancel` |
| `PendingSubmitAndCancel` | Accepted | `PendingCancel` |
| `PendingSubmitAndCancel` | Rejected | `Rejected` |
| `PendingSubmitAndCancel` | Cancel accepted | `Canceled` |
| `PendingSubmitAndCancel` | Cancel rejected as `order already filled` | `PendingFill` |
| `PendingSubmitAndCancel` | Cancel rejected for any other reason | `PendingSubmit` |
| `Resting` | Cancel or modify sent | `PendingCancel` |
| `PendingCancel` | Cancel accepted | `Canceled` |
| `PendingCancel` | Cancel rejected as `order already filled` | `PendingFill` |
| `Resting` or `PendingCancel` | The venue reports a canceled modify version with outstanding fills (`ModifyFillPending`, only with [pipelined modifies](#pipelined-modifies)) | `PendingFill` |
| `PendingFill` | Cancel accepted after the outstanding fills arrive | `Canceled` |
| `PendingCancel` | Cancel rejected for any other reason | `Resting` |
| Any open status | Fill | Same status, or `Filled` if nothing remains. A fill before the ack moves a pending submit to `Resting` and a pending submit-and-cancel to `PendingCancel`. |
| Any open status | Expired | `Expired` |
| `Canceled` | Fill | Stays `Canceled`; the fill still counts, up to the quantity the order never filled. |

- A `Canceled`, `Rejected`, or `Expired` order is pruned from the order
  manager two minutes (`PRUNED_ORDER_RETENTION_NS`) after it reached that
  state, in market time, so a long run does not keep every order it placed.
  A fill that arrives for a canceled order later than that no longer
  matches it.
- The order manager ignores later non-fill events for a pruned order. If it
  receives a fill for that order, it returns
  `OrderManagerError::PrunedOrderFill` with the fill ID for reconciliation. The
  runner applies and records the other valid fills in the same live poll without
  running Actors or sending requests, then reports the error. An event for an
  order the manager never created still returns
  `OrderManagerError::UnknownOrder`.
- `Filled` orders are kept in live trading, so a fill the venue reports again
  is recognized and not counted twice. The exchange simulator reports each fill
  once, so in simulation they are pruned after the same two minutes: a long
  batch would otherwise keep millions of them in memory.

```mermaid
stateDiagram-v2
    direction LR
    state Open {
        [*] --> PendingSubmit: submit sent
        PendingSubmit --> Resting: accepted, or partial fill
        PendingSubmit --> PendingSubmitAndCancel: cancel sent, if the venue allows it
        PendingSubmitAndCancel --> PendingSubmit: cancel rejected
        PendingSubmitAndCancel --> PendingFill: cancel rejected as already filled
        PendingSubmitAndCancel --> PendingCancel: accepted, or partial fill
        Resting --> PendingCancel: cancel or modify sent
        PendingCancel --> Resting: cancel rejected
        PendingCancel --> PendingFill: already filled or canceled with outstanding fills
        Resting --> PendingFill: canceled with outstanding fills
    }
    PendingSubmit --> Rejected: rejected
    PendingSubmitAndCancel --> Rejected: rejected
    PendingSubmitAndCancel --> Canceled: cancel accepted
    PendingCancel --> Canceled: cancel accepted
    Canceled --> Canceled: late fill
    Open --> Filled: fill, nothing remains
    PendingFill --> Canceled: cancel accepted
    Open --> Expired: expired
```

A `PendingFill` order cannot be cancelled or modified, so nothing more is sent
for it. The wait can last several seconds on a venue whose fills arrive
separately from its answers, such as KURU2, where they come from market data.
With pipelined modifies, a canceled version can still be waiting for partial
fills, and the adapter reports its final cancellation or expiry once they arrive.
A rate-limited cancel leaves a live order resting.

Late answers for an order that has already left the book, such as a cancel
reject after a fill, are still written to
[post-trade responses](../core-workflow/post-trade-analysis.md#response-data),
but they do not change the order, its position, or wake its Actor.

A fill is the exception: it happened, so it counts even when it reaches us after
the order's cancel was acknowledged. The venue filled part of the order, then
the cancel removed the rest. This is common where answers and fills arrive
separately: on KURU2, a cancel's receipt arrives before the market data carrying
a trade one block earlier. The fill updates the order's filled quantity and the
strategy's position, and the order stays `Canceled`. A fill for more than the
order never filled is rejected.

## One Cancel In Flight

An order has at most one cancel in flight: once a cancel or modify is sent, the
order manager sends no other cancel or modify for that order until the venue
answers it. Nothing is queued. When the answer arrives, the Actor decides again
what it wants. The one exception is a venue that pipelines modifies; see
[Pipelined modifies](#pipelined-modifies).

A strategy may want to cancel an order before its ack arrives. Say it sends a buy
at 100 and, 2 ms later, its fair value drops to 99. The buy is now overpriced, and
each millisecond spent waiting for the ack is a chance for someone to sell to it.
Whether the cancel can go out at once, while the order is `PendingSubmit`, depends
on which ID the venue's cancels name:

- **An ID we assign before sending.** The order can be cancelled straight away,
  before the ack. On Binance, for example, each order carries a
  `newClientOrderId` that we choose, and a cancel names it. This is the common
  case.
- **An ID only the venue's ack provides.** The order has to rest first. Actors
  see `can_cancel_pending_submit = false`, leave pending orders alone, and
  reconsider once the ack arrives. The order can fill in the meantime.

These venues wait for the ack:

| Waits for the ack | Why |
| --- | --- |
| [Aftermath Perps](../venues/order-entry/aftermath-perps.md), [Arcus](../venues/order-entry/arcus.md), [Coinbase](../venues/order-entry/coinbase.md), [Kalshi](../venues/order-entry/kalshi.md), [KURU2](../venues/order-entry/kuru2.md), [Ondo Perps](../venues/order-entry/ondo.md), [Phoenix](../venues/order-entry/phoenix.md), [Polymarket](../venues/order-entry/polymarket.md), [Travix](../venues/order-entry/travix.md) | Cancels name the venue's order ID |
| [EdgeX](../venues/order-entry/edgex.md) | Cancels name our ID, but the worker sends one request at a time |

The setting is `client_order_ids` in the venue capability table
(`monte_core::venue_capabilities`). Live trading and strategy simulation both
read it, so a simulated order follows the same rule as a live one.
`monte_strategy::cancel_identifier_for_exchange` turns it into a
`CancelOrderIdentifier`. A harness that builds its own `RuntimeBuildOptions`
sets it with `with_cancel_identifier_for_instrument`; an instrument without one
is cancelled by internal order ID.

## Modifies

A modify (`OrderIntent::ModifyLimit`, sent by a Quoter in
`price_change_mode: modify`) is a cancel of the old order plus a submit of a
new order. The order manager sends both as one `ReplaceOrderRequest`:

- The old order, the **parent**, goes to `PendingCancel`.
- The new order gets its own internal order ID, names its parent
  (`parent_internal_order_id`), and goes to `PendingSubmit`.

Only a `Resting` order the venue can cancel can be modified, except on a venue
that pipelines modifies (below). The order manager has no modify state: until
the venue answers, the parent cannot be cancelled or modified again, and the
new order, like any other `PendingSubmit` order, can be cancelled only on a
venue that allows it. Only the two ends know about modifies: the Actor asks for
one, and the venue decides how to send it.

Modifies need a venue with a **native modify**: one request that cancels the old
order and rests the new one. Two separate requests would not be safe. If the old
order had just filled, its cancel would fail but the new order would still rest.
Repeated on each price change, that could buy far more than intended.

A venue can also refuse the new order. The usual case is a
[post-only](../trading-primer.md#7-quant-jargon-cheat-sheet) order, which must
rest on the book, at a price that would trade immediately (**cross**). For
example, a Quoter has a post-only bid at 98 and asks to move it to 101. If the
lowest ask is 101 by the time the request arrives, the new bid would buy at once,
so the venue refuses it. What happens to the old bid at 98 depends on the venue:

| If the new order would cross | Venues |
| --- | --- |
| The old order keeps resting | [Aftermath Perps](../venues/order-entry/aftermath-perps.md), [Based](../venues/order-entry/based.md) perpetuals, [Crystal](../venues/order-entry/crystal.md), [Kalshi](../venues/order-entry/kalshi.md), [OKX](../venues/order-entry/okx.md), [QFEX](../venues/order-entry/qfex.md), [UNIV3](../venues/order-entry/univ3.md), [UNIV4](../venues/order-entry/univ4.md) |
| The old order is cancelled anyway, so nothing rests | [Binance](../venues/order-entry/binance.md), [Extended](../venues/order-entry/extended.md), [Hyperliquid](../venues/order-entry/hyperliquid.md), [KURU2](../venues/order-entry/kuru2.md) |

On every other venue with order entry, Monte has no native modify to send, and
strategy validation rejects a Quoter in `modify` mode, live and in simulation.
Two of the venues above also limit which orders can be modified:

| Venue | Only |
| --- | --- |
| [KURU2](../venues/order-entry/kuru2.md) | Post-only Quoters. Validation rejects any other |
| [QFEX](../venues/order-entry/qfex.md) | Orders with no fills yet. A modify of a partly filled order is refused |

The settings are `modify` and `rejected_modify_keeps_parent` in the venue
capability table. Each venue's page says which request it sends. The simulator
sends one modify, using the longer of the replacement's submit delay and the
cancel delay, including
[speed bumps](execution-and-simulator-semantics.md#latency-parameters), and
follows the same table. Shadow trading acknowledges a cancel and a submit locally.

A venue with a native modify reports the outcome as one event per order
(`Replacement` in `crates/execution/src/replace.rs`):

| Outcome | Parent | New order |
| --- | --- | --- |
| Accepted | `CancelAccepted` | `Accepted` |
| Nothing changed | `CancelRejected` (`atomic cancel/replace batch reverted`) | `Rejected` |
| Parent canceled, new order did not rest | `CancelAccepted` | `Rejected` |
| Parent already left the book | none | `Rejected` (`replaced order already left the book`) |

A failed modify is a submit reject for the new order and a cancel reject for
the parent, which is resting again. The parent is not then cancelled on its
own: the strategy asked to move it, not to remove it, so its Actor decides
again whether to keep or reprice it.

### Pipelined modifies

Where the venue allows it (`modify_pipelining` in the venue capability table), a
Quoter can send another modify before its previous modify is acknowledged. In a
fast market, it can then follow the price without waiting a round trip for each
change. Only
[Hyperliquid](../venues/order-entry/hyperliquid.md#orders) does today. A fresh
submit still needs an acknowledgment. The order manager limits the pipeline to
eight unanswered modifies.

Each modify uses the original client order ID (`cloid`) for both the target
and the new order. The venue can apply the requests in any order. For
example, if prices B, C and D are requested and the venue applies C, D,
then B, the resting price is B.

Each request still has a distinct internal order ID. The adapter matches
post replies to requests and uses the venue order ID (`oid`) to route fills
and terminal updates. When an earlier request survives, the order manager
returns that order to `Resting` and the Quoter reevaluates the latest signal
immediately. The quote can fill at the older price before the correction.

The simulator applies modifies in send order. A cancel of the last pending
order cancels the whole chain in simulation.

## What Actors See

Each Actor gets its open orders as `RestingOrder`s: internal order ID, side,
price, `remaining_quantity`, `filled_quantity`, status, and
`parent_internal_order_id` for the new order of a modify. Actors see
`PendingSubmitAndCancel` and `PendingFill` as `PendingCancel`.

For each Actor and instrument, the order manager lists resting orders oldest
first by creation nonce, even when several share a timestamp or the venue
acknowledges them out of order. A cancel or modify that specifies only a
side targets the oldest eligible order on that side.

While a modify is in flight, an Actor sees both orders: the parent in
`PendingCancel` and the new order in `PendingSubmit`. A Quoter treats the new
order as its quote.

The short-position limit (`max_short_position`) must allow for every sell that
could still fill. It counts a modify in flight once, as the larger of its two
orders, since at most one ends up resting. With pipelined modifies, one order can
have several versions in flight, and the same idea applies:

| Open sells | Counted | Why |
| --- | ---: | --- |
| One order of 100, with modifies to 80 and then 120 in flight | 120 | Only one version can end up resting, so the largest is the worst case |
| A separate sell of 50 | 50 | It can fill as well as the first |
| A version the venue canceled, with 30 still to be reported as filled or canceled (`PendingFill`) | 30 | Those fills are on top of whatever the surviving version sells |
| **Total** | **200** | |

The limit counts every open sell, whatever its status: an order in
`PendingCancel` still counts until the venue confirms the cancel, and an IOC
until its fill, expiry, or reject. See
[Short limit](strategies/README.md#short-limit).

An Actor is woken by the events applied to its orders. A Quoter requotes when an
order is accepted, and in [`cancel_then_submit` and `submit_then_cancel`
modes](actors/quoter.md#price-change-modes) when a cancel is accepted.

The events the strategy takes from a venue at once are all applied before any
Actor runs, and then the Actors run once. A receipt that both acknowledges and
fills an order, or answers a cancel and a submit, is acted on as a whole: an
Actor never decides on an order the next event has already filled or ended.
Live, that is every event waiting when the strategy polls. A simulator's poll
covers the time since the last one, so simulation handles together only the
events with the same timestamp, which a live strategy would have seen
together. The Actors' requests are recorded with the last fill among them as
their trigger, or else the last event.

## Rejects

Every reject carries a `RejectReason`, and every reason belongs to one of
four kinds:

| Kind | Meaning | Reasons |
| --- | --- | --- |
| Local check | Refused before anything was sent. The same order fails the same way every time. | `InvalidPrice`, `InvalidSize`, `BelowMinimumValue`, `InvalidOrder` |
| Expected | What a moving market does to orders — for example, a post-only order (maker-only limit) arriving after the opposite BBO moved across its price (`PostOnlyWouldCross`). Routine, though a long run of them means the venue or our view of it is wrong. | `PostOnlyWouldCross`, `PostOnlyMode`, `OrderAlreadyFilled`, `OrderNotLive`, `ReplacedOrderGone`, `BatchRolledBack`, `NoFreeSlot` |
| Unexpected | The venue refused for another reason. | `Reverted`, `RateLimited`, `VenueError` |
| Unknown outcome | Unsent or without a confirmed outcome. | `NotSent`, `Reconnecting` |

### Submit rejects

A submit reject, including the new order of a failed modify, goes through
four rules at once, in simulation and live (all but `RateLimited`; see
below):

| Rule | Effect | Counts | Reset by |
| --- | --- | --- | --- |
| Hold the identical order | The same submit or modify is held back for 5 s; a held modify cancels the side's resting order. | Every submit reject except `ReplacedOrderGone`, `OrderNotLive`, and `RateLimited` | Time |
| Block the side | 3 rejects on one Actor's side within 10 s block submits on that side for 30 s; Quoters cancel stale resting orders on that side while blocked and re-quote when the block ends. | Every submit reject except `ReplacedOrderGone`, `OrderNotLive`, and `RateLimited` | Time |
| Run stop, per kind | Rejects of one kind in a row on one Actor's side stop the strategy: **3 local checks, 50 expected, 25 unexpected, or 10 of unknown outcome.** | Every submit reject except `RateLimited` and `Reconnecting`, grouped by kind | Only a submit accepted on that side |
| Burst stop | 6 rejects for one Actor and instrument within 10 s stop the strategy. | Local check, unexpected, and unknown-outcome rejects except `RateLimited` and `Reconnecting` | Time |

How the rules relate:

- **Only the run stop is per kind.** It keeps a separate count for each kind
  on each Actor's side. The hold and the side block apply to most expected
  rejects, including post-only orders that would cross. The burst stop
  excludes expected rejects, rate limits, and local recovery refusals.
- **Kinds do not reset each other.** Two local checks with crosses between
  them still stop the strategy at the third local check. Only an accepted
  submit on that side resets that side's counts.
- **The cooldowns cannot keep a stuck side below the run stop.** The hold and
  the side block slow a side that keeps failing to a few attempts a minute,
  which never reaches the burst stop's 6 in 10 s. The run stop has no
  window, so it is reached however slowly the side retries.
- **Expected rejects stop the strategy only by their run limit of 50.** A fast
  market makes bursts of crossing post-only quotes with nothing wrong, so they
  do not count toward the burst stop.
- **`ReplacedOrderGone` and `OrderNotLive`** skip both cooldowns. A modify
  can receive either when its parent has already left the book or has yet
  to reach the venue. Both count toward the run of 50 expected rejects.
  An `OrderNotLive` refusal alone does not make the Actor send the modify
  again. The Actor rechecks its quotes on its next input, such as a
  fair-value change or an answer to another of its orders.
- **`Reconnecting`** means the venue worker refused a new request locally
  during connection recovery. These submit rejects trigger both cooldowns
  and neither advance nor clear either stop counter. Once recovery succeeds
  and cooldowns expire, the Actor can submit fresh quotes. Orders with
  uncertain outcomes still count under `NotSent`.
- **`RateLimited`** counts toward none of the rules: the strategy's
  [rate-limit backoff](../architecture/prod-strategy-architecture.md#rate-limits)
  mutes the venue's submits instead.
- **A stop sets the mode to `Stopped`.** The strategy cancels its orders and
  sends no new ones; the process keeps running until an operator sets a mode.

The limits (`ConsecutiveRejectLimits::live`) follow from what each kind
means. A local check fails the same way every time, so three in a row is
already a stuck loop. Expected and unexpected rejects come in runs during
normal trading, such as crossing post-only quotes or undecoded reverts, so
their limits sit well above those runs while still stopping a side that
never succeeds. A dropped connection resolves within a few attempts.

### Cancel rejects

Unlike submit rejects, an order you cannot cancel is uncontrolled risk resting
on the book, so repeated cancel rejects escalate to process shutdown rather
than `Stopped` mode. The live process counts cancel rejects per order.

| Cancel reject | Effect |
| --- | --- |
| Any reason not below | Counts for that order: 3 start a graceful shutdown, 6 stop the process at once. The count clears when the order's cancel is accepted, it expires, or it is rejected. |
| `BatchRolledBack`: rolled back with its batch, including a failed modify's parent | Not counted. The order rests untouched and is cancelled on its own (below). |
| `RateLimited` | Not counted; the [rate-limit backoff](../architecture/prod-strategy-architecture.md#rate-limits) delays the venue's cancels. |
| `Reconnecting` | Not counted. The cancel is sent again every 250 ms until the venue's connection is back. |
| `ModifyOvertaken` | Not counted. The surviving quote returns to `Resting` and the Quoter reevaluates it. |
| `OrderAlreadyFilled`, `ModifyFillPending` | Not counted. If the order remains in `PendingFill` for 60 seconds, the process starts a graceful shutdown. |

On a venue that sends a cycle's cancels and submits as one batch, the batch can
revert as a whole. The order whose cancel rolled back is then cancelled on its
own, and new limit orders on that side wait until it has left the book. A failed
modify's parent is the exception: it stays resting for its Actor to decide on.

See [Prod Strategy Architecture](../architecture/prod-strategy-architecture.md#risk-and-shutdown-behavior)
for the live policies and how each venue reports rejects.

## Code

| File | Contents |
| --- | --- |
| `crates/execution/src/manager.rs` | `OrderManager`: intents to requests, events to order state, the Actor view. |
| `crates/execution/src/transitions.rs` | The state transitions above. |
| `crates/execution/src/order.rs` | `LiveOrder`, `OrderStatus`, and which orders can be cancelled or modified. |
| `crates/execution/src/request.rs` | `OrderRequest`, including `ReplaceOrderRequest`. |
| `crates/execution/src/replace.rs` | `Replacement`: a native modify's outcome as events. |
| `crates/execution/src/venue.rs` | `ExecutionVenue`, with the default cancel-then-submit replace. |
| `crates/strategy/src/cancel_recovery.rs` | Standalone cancels after a reverted batch. |
| `crates/strategy/src/submit_reject_policy.rs` | The submit-reject policy. |
