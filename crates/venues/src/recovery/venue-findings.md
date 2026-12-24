# Order recovery findings across six venues

The most useful shared unit is an order observed at the exchange. We may know
it traded before we know which local request owns it. We may know it closed
before we know its final quantity. Treating either gap as a verdict creates
both unsafe resumes and unnecessary stops.

This comparison covers [Extended](https://github.com/monad-xyz/monte/pull/1080),
[Travix](https://github.com/monad-xyz/monte/pull/1083),
[Hyperliquid, Lighter and QFEX](https://github.com/monad-xyz/monte/pull/1100)
and [offline Aster recovery](aster.rs). The five live workers own shutdown
and fatal cleanup. The [recovery guide](README.md) describes how each
worker decides when it can resume trading.

| Venue | Recovery decision | What the integration established | Remaining limit |
| --- | --- | --- | --- |
| Extended | Keep confirmed resting orders, re-arm protection | Closure, publication and fill completeness are independent. A stale open row requires another read. Interrupted requests must preserve evidence. | Spot checks two local accounts of fills. It has no independent position endpoint. Protection still depends on worker scheduling. |
| Travix | Keep confirmed resting orders without re-arm | A later identity can unlock a trade or cancellation missing from the next page. Disappearance cannot settle a cancel. Cumulative quantities constrain fills across reads. | Identity, relevance and ordering are split across the adapter and ledger. Recent history and trades are bounded to 100 rows each. |
| Hyperliquid | Sweep, then confirm an empty book and position together | Offset fills can hide behind a flat position. A REST-only sighting must survive cancellation and trigger a history check. Identical modifies may only be attributable as a group. | The native tracker decides when the group is complete. The manager sees only its projected position. Sweep timing depends on the cost of discovery and each cancel batch. |
| Lighter | Sweep one key or target original client indexes per key | Stable client indexes allow individual accounting before exchange IDs arrive. IOC orders need accounting even when excluded from sweeps. A missing reply proves nothing about placement. | A dropped transaction with no order history now causes a stop. Recent inactive orders are bounded. A retry needs the right nonce even if only part of a batch landed. |
| Aster (offline) | Keep confirmed resting orders in one-way mode | A trade can supply side and exchange order ID before any client ID. Replaying the execution over REST and the stream must count once. | Synthetic V3 responses only. Market data is available, but there is no order-entry worker. Paging, session scope and shutdown remain unverified. |
| QFEX | Keep confirmed resting orders with the configured cancel-on-disconnect setting | A trade can identify an exchange order before an active row links it to a client. A native modify changes the exchange ID while retaining the client ID. | A disconnected account can lose the terminal report. Active orders and trades alone may never prove why a partially executed order disappeared. |

## What QFEX adds

QFEX exercises the same delayed side check as Aster in a worker with a
fake authenticated socket and REST server. It also separates two cases
that look similar on Hyperliquid. QFEX allows only one outstanding modify
per parent. A confirmed new exchange ID under the same client ID can
identify that child uniquely. Seeing only the parent or an empty snapshot
does not establish the fate of a delayed modify. The ledger keeps both
requests until the adapter can establish their relationship.

The previous worker settled absent orders before replaying buffered
reports. Tests now cover stale opens overtaken by cancellations, a lost
placement reply with flat inventory, missing executions after a published
closure, and a trade that survives socket loss before attribution.
The [adapter](../qfex/recovery.rs) also recognizes definitive placement
rejections without an exchange ID and applies reduce-only conversions
before translating modify rejections.

A live rollout still needs evidence of how to obtain final quantities
after cancel-on-disconnect. Without it, an ordinary disconnect can stop
the worker. Per-order cleanup also depends on having a usable socket.

## What Aster adds

Travix and Aster both need late binding. Aster's [V3 account trade list](https://github.com/asterdex/api-docs/blob/master/V3%28Recommended%29/EN/aster-finance-futures-api-v3.md#account-trade-list-user_data)
also exposes a concrete validation gap. A sell trade attributed later to a
buy order would move inventory in the wrong direction if the adapter kept
only its ID and size. Pending trades now carry an optional side. The ledger
checks it when the owner becomes known, before publishing the batch.
The offline tests cover both arrival orders, missing history on reconnect,
REST and socket duplicates, and a contradictory side. A live adapter would
also need to establish which trades belong to the session and whether the
history window is complete. A matching position cannot establish either.

## Lighter trade replays

The [session tracker](../lighter/orders/updates.rs) used to discard every
previously seen trade ID, including contradictory replays after reconnect.
It now retains the facts behind fills published during this session, even
after the order is gone. Only pre-session trades retain ID-only filtering.
A replay can add an exchange order index, maker status or fee rate.
The tracker retains these facts across sparse replays. The adapter checks
a newly learned index against the order even if the fill was already
counted. Recovery validates the full trade batch before the ledger commits it.
The [regressions](../lighter/order_entry_tests.rs) cover changes across
episodes, conflicting socket and REST prices, and a malformed second trade
that previously left inventory changed.

## Generated replay results

The [shared schedules](generated.rs) replay one history across six venues.
Each venue receives 96 variations of two fills and a cancellation. Run
`cargo test -p monte-venues --lib generated_recovery_history` to exercise
those schedules. The following additional regressions run in the default
suite. Run them separately with
`cargo test -p monte-venues --lib generated_counterexample`.

| Trace | Previously observed | Current behavior |
| --- | --- | --- |
| Travix late binding | Splitting the page reversed executions 1 and 2. Execution 1 carried `left_book`. | The [ledger](ledger.rs) orders retained and current trades together. Execution 2 removes the order. An unknown status can also supply a binding. |
| Hyperliquid before group binding | A partial cancellation without a client ID triggered an untracked fill error. | The [recovery book](../hyperliquid/orders/recovery_book.rs) compares terminal quantities with the current group projection. Losing the projection restores the requirement to account for the execution. |
| Hyperliquid after group commit | A stale open row, partial cancellation and duplicate trade triggered a stop on reconnect. | [Group settlement](../hyperliquid/orders/settle.rs) remembers IDs with any execution. Only full execution affects the choice between expiry and cancel acceptance. |

The [Travix adapter tests](../travix/order_entry_tests.rs) also cover missing,
zero, malformed and off-grid partial sizes. In
`invalid_partial_history_only_constrains_its_owner`, the matching trade
arrives in the same read or after a reconnect. In both cases the error
prevents publication only when the trade identifies the historical order
as ours. A private report with a missing partial size fails immediately.

## Protection and progress

The [shared sweep clock](driver.rs) keeps cancellations running during
reconciliation reads. Worker tests exercise the following cases with
local HTTP and WebSocket servers.

- [Hyperliquid](../hyperliquid/order_entry_tests.rs) previously started
  more reads after a stalled status lookup exhausted the retry budget.
  The tests hold status and position replies, reject the first cancellation
  and require another attempt on the same order before releasing the reply.
  An earlier timestamp discovered mid-read also requires a wider history read.
  Other tests queue offsetting partial cancellations during position checks
  and re-arm. The worker rechecks the staged group before committing it and
  drains stale commands after the last socket check.
- [Lighter](../lighter/order_entry_tests.rs) retains a socket-only cancellation
  through a second disconnect. A duplicated execution on the replacement
  socket releases one fill and one expiry. Subscription evidence alone
  cannot certify a complete REST read. If a conflicting socket report is
  queued when REST returns, the ledger rejects the batch before publishing
  an expiry. If it arrives during position confirmation, the worker drops
  that check and reconciles the new evidence within the same deadline.
  An unknown socket open requires a new active-orders read. If the order
  still rests, recovery stops.
- Lighter holds the inactive orders reply
  and checks for a second market sweep. Split-key tests stall a nonce read
  or a cancel send on one key and check that the other key targets its own
  pre-disconnect order before the stalled reply is released. They also
  hold the taker handshake while the maker cancellation proceeds and
  verify that a lost REST sweep reply cannot block later submissions.
- Extended tests disconnect during re-arm and a stalled switch refresh.
  Uncertain exposure keeps protection armed on shutdown.

Hyperliquid and Lighter use the [queue shutdown signal](../live_session.rs)
during recovery. Tests hold network replies through worker exit, including
a Hyperliquid subscription, status lookup and re-arm, and a Lighter history
lookup and cancellation send. Hyperliquid also receives an open before
the last subscription acknowledgment, then shuts down while the cancel
reply is pending. Cleanup cancels that ID even though REST never lists it.
The shared test fills the queue and closes it
while a recovery result is ready. Other commands and socket frames still
wait for the worker to service them during recovery.

For every prefix, require no duplicate fills or closures, no publication from
a contradictory batch, no resume with unresolved session exposure, and no
loss of protection while waiting. Once complete consistent evidence arrives
within budget, require progress. Compare signed inventory, trade IDs, final
quantities, live exposure and cancel outcomes across equivalent histories.
Only require event ordering where it has a causal consequence, such as
acceptance before a fill or a deferred expiry after the last missing fill.

## Deferred findings

| Venue | Remaining case | Consequence |
| --- | --- | --- |
| [Hyperliquid](README.md#hyperliquid) | A socket `filled` update omits the client ID for an ambiguous modify whose fills are already accounted for. | The tracker can stop recovery despite consistent history and trades. |
| [QFEX](README.md#qfex) | A cancellation names only an exchange ID first linked to the client in the same batch. | The adapter can stop recovery before the ledger learns the link. |
| [QFEX](README.md#qfex) | An earlier trade arrives in the read that identifies a later, previously unbound trade. | Both trades count, but discovery order can put `left_book` on the earlier execution. |
