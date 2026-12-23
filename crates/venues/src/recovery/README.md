# RecoveryManager

A socket can drop after the venue receives an order but before the worker
receives its acknowledgment. An empty open-orders response could mean the
order filled, was rejected, or hasn't appeared yet. Resuming too early risks
placing a second order or trading with the wrong position.

[RecoveryManager](../recovery.rs) decides when one instrument can resume
trading after a disconnect. It reconciles order identities, fills and the
signed position across repeated reads. Workers share these checks so that
the same evidence leads to the same order events even when venues use
different protocols.

**Extended and Travix use the manager live.** Both keep confirmed resting
orders. The [other venue policies](#venue-policies) model recovery in tests.
Those workers still run their own recovery code.

## Who does what

```mermaid
flowchart LR
    W[Venue worker] -->|Wire reports and commands| A[Venue adapter]
    A -->|Normalized inputs| M[RecoveryManager]
    M -->|Order evidence| L[Ledger]
    L -->|Order decisions and position| M
    M -->|Ordered actions| A
    A -->|Requests and order events| W
```

- The **worker** owns the socket, credentials, network requests, timers,
  command refusals and cleanup. It continues processing account updates
  while requests are in flight.
- The **adapter** maps order IDs, converts quantities to integer size steps
  and retains the wire data needed to publish events. Both live adapters
  use [KeepRecovery](keep.rs) to track the current request and its token.
- The **manager** takes one input at a time and returns actions in order.
  It can publish a proven fill while still waiting for another order.
  Only `Resume` authorizes trading.
- The **[ledger](ledger.rs)** retains evidence for the whole episode. It
  counts each fill once and tracks the resulting signed position. The
  manager compares that position with the adapter's position report.

## When trading can resume

Both live workers use the `Keep` policy. They check the position separately
after reconciling orders. Extended also re-arms its dead-man switch.

```mermaid
flowchart TD
    Connect -->|Connected| Read
    Read -->|Incomplete evidence or failed read| Read
    Read -->|Orders settled and book verified| Position
    Position -->|Mismatch| Read
    Position -->|Match on Extended| Arm
    Position -->|Match on Travix| Drain
    Arm -->|Armed| Drain
    Drain -->|Drained| Resume
    Drain -->|Account changed| Read
    Arm -->|Account changed| Read
    Arm -->|Re-arm failed| Stop
    Read -->|Contradictory evidence| Stop
```

A new account update can also invalidate an in-flight position check.
The manager requests a fresh read and ignores replies carrying the old
token. Another disconnect returns recovery to `Connect` without resetting
the settlement budget. Running out of time or losing protection stops
recovery. The worker handles fatal cleanup.

## Example of a missed fill

In [the missed-fill test](tests.rs), two buy orders, A and B, each for
10 size steps, are unacknowledged when the socket drops. The starting
position is zero. The test uses `Keep` with no re-arm and includes the
position in each snapshot.

| Observation | Manager decision |
| --- | --- |
| The first read shows no open orders, a fill for all 10 steps of A and a position of +10. | Emit `Accepted` for A before `Filled`. Read again because B is still uncertain, even though the position matches. |
| A new submit and a cancel for B arrive during recovery. | Refuse both commands. |
| The next read repeats A's fill, shows B resting and still reports +10. | Count no additional fill. Emit `Accepted` for B and request `Drain`. |
| The worker drains queued commands and reports `Drained` with no intervening account change. | Emit `Resume`. B remains live and the position is +10. |

## Order evidence

The ledger retains each order until the episode ends. Stream updates and
snapshots use the same identity, fill and closure checks. A snapshot is
applied to a copy of the ledger so a contradiction discards the whole batch
before any actions escape. The manager pays for that simplicity by copying
the replay window on every read.

| State | May still be live | Evidence required to settle |
| --- | --- | --- |
| Queued | No | Refuse locally because the request never went on the wire. |
| Uncertain | Yes | Resolve placement. An empty read alone cannot do this. |
| Accepted | Yes | Confirm it resting in this read under a keep policy, or establish closure. |
| Closed | No | Account for the exact final cumulative fill size. |
| Rejected | No | The exact fill total is zero. An acceptance or positive fill report contradicts the rejection. |

The ledger groups pending executions, cumulative reports and terminal
reports by venue order ID. A later acknowledgment, trade or open row can
link these facts to an internal order. The ledger validates the combined
evidence before publishing any actions. A repeated trade must agree on
venue order ID and quantity. A pending trade can settle from the identity
link alone, even if the next page omits the execution.

Unresolved executions and private reports block resumption. History can
include earlier sessions, so an unmatched historical report only constrains
an order once the venue ID matches. A historical closure still takes effect
if the first matching row is a stale open order several reads later.

An order may have multiple observations in one batch. Acknowledgments
establish identity, while only the current open-orders read can confirm
a resting order. If a read is interrupted after fetching open orders,
those observations survive as acknowledgments. Rejection contradicts
either observation. An open read and a closure can coexist when the closure overtakes the read. That batch
can publish the closure, but resuming requires another read.

The live trackers and the ledger share `FillProgress` in integer size steps.
It records executions from distinct trades, the highest reported cumulative
fill and the final total, if known. A lower cumulative report can be stale.
A final total below an execution or a reported quantity is contradictory in
either arrival order. The ledger waits for missing trades even when the
order still rests and the net position matches. Adapters validate reports
for previously settled session orders before filtering them out of a batch.

A closed order records the final quantity, if known, and whether the
worker already published the closure. This lets a late trade update
position without issuing a second cancellation or expiry. A missing
final quantity stays unknown until a terminal report or full fill proves it.
Once established, a later report without a quantity cannot erase it.

A full fill establishes closure. Replaying an identical trade, acknowledgment
or terminal report emits no duplicate event. A mismatched venue ID or final
size stops recovery, even if learned in a later read. An open-orders read
can predate a fill, so a stale open blocks readiness until a fresh read.
Only active orders are candidates for cancellation. An order can be closed
and still block readiness while the worker waits for missing trades.

## Worker contract

1. Start from one consistent snapshot of outstanding requests, already
   accounted fills and signed position. Use integer size units. Mark only
   requests known never to have gone on the wire as queued.
2. Associate every reply with the episode and request number that produced
   it. Keep driving ticks and processing commands and fills during waits.
   Back off retries in the worker. A failed request for a read cannot stand
   in for a successful read returning no orders.
3. Supply complete, scoped evidence. Retain trade IDs across reconnects.
   Keep ambiguous trades out of the attributed fill list and mark history
   incomplete until attribution is resolved. Prior fills reserve both order
   IDs through the replay window, including for orders closed before
   recovery. Supply a terminal cumulative size only
   when authoritative. A full fill and a conflicting terminal report in
   the same read stop recovery before the model emits either outcome.
4. A sweep action asks the worker to attempt cancellation. Confirm the
   result from subsequent reads. For split keys, refresh nonces, map the
   internal order IDs to client indexes and batch separately on each key.
   If startup validation fails, use the entire input to target submitted
   orders eligible to rest, including those after the invalid record.
5. Keep any required periodic protection running independently. Report loss
   immediately. Drain queued commands and buffered account updates before
   replying `Drained`. Report order status changes with `AccountChanged` and
   include the new evidence in the next read. This invalidates any outstanding
   read, re-arm or drain. Only `Resume` authorizes trading. `Stop` requires
   escalation even if the final cancellation attempt succeeds.

A pending cancel on a confirmed resting order becomes `Retryable` only at
the final drain. Its rejection reason must return the order to resting.
A terminal report for the entire quantity with missing trades produces
`PendingFill` once and blocks readiness until the trades arrive. A confirmed
cancellation with all trades accounted for produces `Accepted`.

## Venue policies

| Worker | Manager integration | Policy | Recovery behavior |
| --- | --- | --- | --- |
| Extended | Live | `Keep` with re-arm | Preserve an uncertain placement through empty reads, process other fills and re-arm protection before trading. |
| Travix | Live | `Keep` | Recover the venue order ID by client order ID and release an unsuccessful cancel when the order is confirmed resting. |
| Hyperliquid | Tests only | `SweepMarket` | Cover cancels during recovery, sweep late opens, verify complete fill history and give the final position check a fresh budget. Re-arm when enabled. |
| Lighter, one key | Tests only | `SweepSingleKey` | Sweep the market and verify the position within the original settlement budget. |
| Lighter, split keys | Tests only | `SweepByKey` | Cancel only pre-disconnect orders eligible to rest, using the originating key. Still settle IOC fills. |
| KURU2 Relay | Tests only | `Kuru2` | Compare finalized account slots with the local slot book and require a verified signing-gate sweep on shutdown. |

## Extended

The adapter in `extended/orders/recovery.rs` seeds outstanding orders and
the starting position plus already published fills in size steps. The session
tracker filters prior trade IDs, retains cumulative fill reports across
failed REST reads and keeps the wire metadata needed to publish decisions.
The manager applies attributed fills and terminal reports atomically.
When a trade first proves acceptance, the acceptance uses the trade's
venue time. A deferred closure retains its report across reads.

- A fresh open-orders read can confirm a resting order. Absence alone
  cannot settle an uncertain submit or a lost cancel. A cancellation needs
  terminal history or a stream report with the final cumulative quantity.
  An explicit rejection or complete fill can also close an order.
- `Reply::Orders` separates order settlement from the final position read.
  Perpetuals use the venue position. Spot cross-checks the tracker's signed
  fills against the ledger, with no independent position endpoint.
- A position mismatch requests another order read. A buffered account report
  invalidates an in-flight position check or re-arm. Losing the replacement
  socket requests another connection within the original worker deadline.
  A socket loss cannot interrupt a periodic dead-man switch refresh.
  The worker keeps polling the socket for fatal account events during the
  refresh. A liquidation interrupts it immediately.
- After re-arm, drain queued commands before releasing retryable cancels
  and resuming trading. An unresolved order or mismatch at the deadline
  stops the session and triggers a market cancellation attempt.
- The worker owns shutdown and fatal cleanup. On shutdown it leaves the
  switch armed after a failed sweep, while a placement is uncertain or
  when the account cannot be confirmed empty.

## Travix

The worker authenticates a replacement socket, then starts a single settlement
budget. While reading REST it monitors the private stream for account events
and refuses stale commands. It retains order observations across retries and
checks position only after the ledger accounts for the orders. Travix skips the
re-arm step because the venue has no dead-man switch.

An open order, a private update or a trade can bind a client ID to its venue ID.
If an order disappears, `GET /api/v1/order/history` can supply a terminal
status and cumulative size. The worker submits attributable trades and
private reports to the ledger before waiting for history. A complete fill
can therefore avoid history entirely. Before validating open orders the
worker indexes buffered history and private reports. When an uncertain
placement has a trade without a client ID, the worker keeps its wire record
across socket loss and asks history for the missing identity. Other trades
on the same page can publish immediately. The worker reads up to 100 recent history rows
and 100 recent trades per pass. A missing row never proves cancellation.
An unresolved order at the deadline triggers a best-effort sweep and stops
the session. If a trade first establishes identity, the adapter emits acceptance
before the fill. It waits for outstanding trades before publishing a new closure.

## Hyperliquid and Lighter models

Hyperliquid tracks unexpected opens by venue ID until the adapter supplies
explicit cancellation evidence in `canceled_untracked`. An empty book alone
cannot clear those IDs. The worker must escalate unexpected executions.
Hyperliquid repeats the market sweep on failed reads or incomplete history.
The worker owns the timing of sweeps during backoff. A current settlement
poll already in flight can finish at or after the retry deadline and start
the position budget if it settles the orders. It cannot start another
settlement retry. A timeout tick that arrives first still stops recovery.

Lighter's split-key reconnect sweep targets eligible tracked orders only.
On fatal exit the live worker also attempts account-wide cancellation.
That fallback remains the worker's responsibility on `Stop`, including
when there are no tracked targets.

## KURU2 Relay evidence

KURU2 accepts only `Reply::Kuru2`. A generic snapshot stops recovery, even
during shutdown. The KURU2 tests pass decoded receipt events and real local
slot snapshots to the shadow adapter. They supply the finalized anchor, account read,
passive fills and sweep confirmation. A live integration would have to
obtain those inputs from the worker and runtime. In particular, a periodic
`ReconcileObservation` alone cannot establish finality.

- Pin the slot and balance read to a finalized block at least as recent as
  the evidence it checks. Wait strictly past the signed deadline for lost
  intents. Only a matching non-execution result from the lost-intent resolver
  can turn `NotSent` into a definitive rejection.
- Validate the side and terminal quantity of trades for tracked orders even
  on replay. Count each trade ID once.
- Check every slot by index and order ID. A slot with an unsettled leg blocks
  readiness even when it looks empty. Use AccountCore free plus reserved base
  minus the target base quantity, in the same size units used for orders.
- `StartKuru2Sweep` requests the existing one-shot Relay shutdown procedure.
  It closes signing across keys, waits for finality past the latest deadline,
  cancels remaining slots and verifies the result. An empty read cannot
  substitute for completion of that procedure. The reducer still needs
  terminal order evidence to finish accounting.

## Other venue integrations

The reducer uses conservative rules where the workers differ. Lighter can
reject an unacknowledged placement at the settlement deadline. The manager
stops on unresolved exposure unless the adapter supplies definitive rejection
evidence. It also requires a final open-orders check for every policy and
keeps the original settlement deadline across repeated disconnects.

Native modify groups, Hyperliquid group fill attribution, transaction nonces,
venue-specific history pagination and the conversion of decisions into timed
order events are adapter responsibilities.

## Offline comparisons

The Extended and Travix conformance tests also replay lost cancels (including
generated sequences) and the missed fill during an uncertain submit. The
model takes order IDs and resting state from the fake account. Tests compare
the ordered decisions with worker events and keep the original independent
wire and quantity assertions. Each recovery episode starts fresh. These
comparisons cover outcomes, not network timing or every intermediate read.

Run `cargo test -p monte-venues --lib -- extended:: travix::` for both workers.
Run `cargo test -p monte-venues --lib recovery::tests` for the pure model or
`cargo test -p monte-venues --lib recovery` for the wider regression suite.
