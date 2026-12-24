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

Extended, Travix, Lighter and QFEX use the shared ledger for individual
orders. Hyperliquid uses its native tracker for group accounting and
reports the projected position to the manager. See the
[venue policies](#venue-policies) and [six-venue comparison](venue-findings.md)
for coverage and known limits.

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
  command refusals and cleanup. It passes buffered account updates to
  the adapter before confirming recovery.
- The **adapter** maps order IDs, converts quantities to integer size steps
  and retains the wire data needed to publish events. The five workers
  use [RecoveryDriver](driver.rs) to track the request token and deadline.
- The **manager** takes one input at a time and returns actions in order.
  It can publish a proven fill while still waiting for another order.
  Only `Resume` authorizes trading.
- For individual orders, the **[ledger](ledger.rs)** retains evidence for
  the whole episode. It counts each fill once and tracks the resulting
  signed position. The manager compares that position with the adapter's
  position report.

## When trading can resume

This diagram follows Extended, Travix and QFEX under the `Keep` policy.
They check the position separately after reconciling orders. Extended also
re-arms its dead-man switch.

```mermaid
flowchart TD
    Connect -->|Connected| Read
    Read -->|Incomplete evidence or failed read| Read
    Read -->|Orders settled and book verified| Position
    Position -->|Mismatch| Read
    Position -->|Match on Extended| Arm
    Position -->|Match on Travix or QFEX| Drain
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

## Venue policies

| Worker | Manager integration | Policy | Recovery behavior |
| --- | --- | --- | --- |
| Extended | Live | `Keep` with re-arm | Preserve an uncertain placement through empty reads, process other fills and re-arm protection before trading. |
| Travix | Live | `Keep` | Recover the venue order ID by client order ID and release an unsuccessful cancel when the order is confirmed resting. |
| Hyperliquid | Live | `SweepMarket` | Cover cancels during recovery, sweep late opens, verify complete fill history and give the final position check a fresh budget. Re-arm when enabled. |
| Lighter, one key | Live | `SweepSingleKey` | Sweep the market and verify the position within the original settlement budget. |
| Lighter, split keys | Live | `SweepByKey` | Cancel only pre-disconnect orders eligible to rest, using the originating key. Still settle IOC fills. |
| QFEX | Live | `Keep` | Restore the configured cancel-on-disconnect setting and resolve pending modifies before resuming. |
| Aster | Tests only | `Keep` | Attribute trades by exchange order ID and verify the side when a client ID becomes available. |
| KURU2 Relay | Tests only | `Kuru2` | Compare finalized account slots with the local slot book and require a verified signing-gate sweep on shutdown. |

## Generated histories

Run `cargo test -p monte-venues --lib generated_` for the deterministic
[recovery harness](generated.rs). These tests run in the workspace suite.
They use exchange facts as the expected outcome. Changing the delivery
schedule must preserve the outcome even if intermediate events differ.

- Each venue replays the same order history under 96 delivery schedules.
  One buy order receives two equal-sized fills, then the venue cancels the
  remainder. The generator varies the order of the three reports (6 ways),
  page boundaries (4 ways), duplication (2 ways) and connection loss
  (2 ways). Within a page the adapter determines the processing order.
  Every schedule requires exactly two distinct fills, one closure and
  progress once all evidence arrives. Separate worker tests exercise
  socket timing and shutdown during network requests.
- Extended, Travix, Lighter and QFEX exercise their recovery adapters,
  including a failed read after reconnect. Hyperliquid exercises native
  order settlement. Aster exercises its offline V3 translation and checks
  ledger actions. No authenticated sessions or wall-clock sleeps are needed.
- The model independently injects loss, shutdown, timeout and protection
  loss at each request, plus new account evidence after connection.
  Superseded replies must have no effect. Two offsetting executions leave
  the position unchanged. Grouped accounting uses the projection boundary.
  The 96 cases exercise the manager's transitions, including combinations
  of re-arm and shutdown that a live worker may handle itself.
- Another 144 cases vary buy and sell quantities and the subset of
  executions and acknowledgments on a truncated first page. A surviving
  bid, a rejected submission and a terminal ask exercise exact signed
  position, duplicate replay and release of a lost cancel after the drain.

The [venue comparison](venue-findings.md) describes three additional
regressions covered by the same command. These exercise late binding on
Travix and partial executions before and after Hyperliquid group settlement.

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

## Protective sweeps during reads

[`SweepSchedule`](driver.rs) keeps the same reconciliation read in flight
while the worker retries cancellation. Its clock spans a read pass, including
page boundaries. Each completed sweep starts the next interval. A slow sweep
cannot build up a backlog of timers. The worker awaits the sweep before
processing the read result. No task survives recovery to cancel new orders.

Hyperliquid and Lighter use the worker's poll interval. A tick alone
cannot advance settlement, replace the current request token or extend the
episode deadline. Success still requires the usual account checks. The
interval controls when to attempt another sweep. Network latency and signing
time still determine when the exchange receives a cancel.

## Shutdown during recovery

Hyperliquid and Lighter pair the strategy command queue with a
[shutdown signal](../live_session.rs). Dropping the queue wakes the worker
even during reconnect, a stalled REST request or a retry wait. Shutdown
takes priority if the recovery result is ready at the same time. The worker
drops the recovery future before starting cleanup. There is no background
task that can resume trading. During ordinary trading the worker still
drains queued shutdown cancels through the command channel.

Canceling a future cannot recall a request that reached the venue. Each
worker therefore performs its own final cleanup and waits for those network
operations. The shutdown signal interrupts recovery only. It does not
guarantee that the exchange received or honored the closing cancels.

- Hyperliquid keeps the dead-man switch armed on interruption, including
  when a re-arm reply is outstanding. The session retains updates received
  while subscribing or waiting for cancel replies. If shutdown interrupts
  the handshake, the worker applies those updates before cleanup so it can
  cancel an order by ID even when REST has yet to list it.
  The closing socket attempt, REST
  discovery, each REST cancel batch and the empty-book confirmation each
  get one poll interval. The REST sweep still runs if the socket fails.
- Lighter reads a fresh nonce before sweeping outstanding orders. When a
  taker order can rest, the maker and taker keys sweep independently.
  After interrupted recovery each key has the shutdown send grace period
  for its nonce read and send together.

## Hyperliquid

Hyperliquid can have several unresolved modify attempts with the same
client ID, price and size. The tracker can prove the total fills for that
group even when no individual assignment is possible. The worker starts
a grouped `SweepMarket` episode. It cancels by client ID during the
handshake so a rejected chunk retries the whole handshake. The manager
requests another market sweep while settlement is incomplete.

Hyperliquid’s `RecoveryBook` records observations by venue order ID.
A REST row can belong to an unanswered modify. The worker keeps targeting
that ID during protective sweeps while history determines ownership.
Terminal evidence ends cancellation retries. The tracker compares the
original and executed sizes of a cancellation with the current group plan
by exchange ID. It retains cancellation sizes even for orders that closed
during the outage and appear only in history. The plan uses the shared
`FillProgress` checks for each ID.
Discarding a plan leaves the observation intact. Conflicting sizes or an
unexplained partial execution block resumption even if net inventory matches.
The tracker remembers recent completed fills across all time-in-force
types so delayed opens cannot turn an accounted fill into an unknown one.

The clock spans order status, history and all fill pages. Position reads
also run with protection. Discovery and each cancel batch have separate
timeouts of one poll interval. If openOrders stalls, the worker still
attempts known IDs. A sweep that widens the history window during a read
requires a new pass. The last order read pass may finish after the retry
deadline, with a maximum overrun of one REST timeout.

The worker checks the same settlement conditions before projecting
position, after each retry wait and before accepting an account check.
New evidence invalidates the projection within the original budget.
The tracker resolves individual orders, pages through fills and stages
ambiguous groups. It supplies `Reply::Projection` in signed lots only once
every order and fill is accounted for. An individually seeded episode
rejects a projection. A grouped episode rejects individual snapshots.

The manager gives the account check its own retry budget. Each
`Reply::Account` must confirm the projected position and a fresh empty
book in the same pass. A replacement socket requires a new projection
within the remaining budget.

After account confirmation the [worker](../hyperliquid/live/recovery.rs)
drains commands and re-arms protection if enabled. It processes queued
socket updates and checks the group plan again. Even offsetting executions
can invalidate the plan while leaving the projected position unchanged.
The socket check can wait for a Pong write, so the worker drains commands
again immediately before `Reply::Drained`. It refuses queued submissions and
replacements with `Reconnecting`. Only after the manager authorizes resume
does the worker commit staged groups and publish their events.

**Known limitation.** A `filled` update without a client ID can stop recovery
for an ambiguous modify even when history and trades already account for
the full fill. The tracker currently treats that update as unexpected.

## Lighter

After rejecting unsent placements, the worker seeds the ledger with every
sent order, prior executions, pending cancellations and any terminal totals
already received. The client index identifies an order across both keys.
The adapter separately checks the exchange order index when present.
The session tracker remembers pre-session trade IDs and the executions it
counted during this session. A replay must agree on client index, side,
size and price, plus exchange index, liquidity and fee rate when both
reports supply them. The tracker checks the same facts for live updates
and recovery reads, including after the order leaves the book. It retains
optional fields as they arrive. For example, if a replay first supplies an
exchange order index, the adapter checks it against the order’s identity
without counting the fill again. A conflicting index stops recovery.

Single-key recovery sweeps the market. Split-key recovery targets resting
candidates on their original API keys and omits IOC orders from cancellation.
The [worker](../lighter/live/recovery.rs) starts the sweep once the primary
socket connects and repeats it while the taker socket reconnects.
Each targeted key independently reads its nonce on reconnect. If a REST
sweep loses its reply, the worker removes that request from the in-flight
list and refreshes the affected key’s nonce before retrying. It still needs
evidence of each order’s outcome. Batches on that key remain sequential.
Other keys can send during a stalled nonce lookup or cancel. An idle key
refreshes its nonce through the normal trading loop when it next has work.

Both paths still account for IOC fills. Lighter can cancel the remainder
of a partially filled order for insufficient margin. Live updates and
recovery use the same rule. If the cancellation reports a positive filled
amount, wait for the trades and publish the fills before expiring the
remainder. An unacknowledged order with zero fills can still be rejected.

During a slow read, the manager
supplies another sweep only while an active order can rest. A pending
sweep uses the same targets as an ordinary retry and the original settlement
deadline. The worker reads recent terminal orders, paginated trades and then
active orders. Successful reads contribute facts even when another read
fails. It requires an empty book, settled orders, a matching position and a
command drain before returning. A second disconnect keeps the same ledger,
history start and settlement budget.

Order reports and trade updates received during subscription or between
order reads join the next REST batch, even across another disconnect.
The subscription trade snapshot can include prior sessions and is ignored.
Only the active orders endpoint certifies the current book. An unknown
socket open invalidates the current book check. A fresh empty read clears
that concern. An unmanaged order still present in the active list stops
recovery. Socket updates cannot substitute for a successful history read.
New account evidence during the position check or final drain invalidates
that request and requires another read within the original deadline.

An unanswered placement can now stop the worker even when the account
looks flat. The previous worker inferred rejection at timeout. The new
worker needs definitive evidence. Shutdown and fatal cleanup still use
the existing worker paths.

## QFEX

The [worker](../qfex/live/recovery.rs) uses the keep policy after a Trade
WebSocket disconnect. It restores the configured cancel-on-disconnect
setting while authenticating. A single ledger and settlement deadline
survive further disconnects. Account frames received during queries join
the order and trade observations. A later frame invalidates position or
drain and requires another read. Only a confirmed resting order can
release a pending cancel for retry.

The [adapter](../qfex/recovery.rs) seeds each unresolved native modify as
a separate child. A new exchange ID with the same client ID can establish
the child. QFEX disallows modifying partially filled orders, so a successful
modify also establishes a zero-fill closure for its parent. The worker
publishes the native replacement pair. Trades without client IDs wait for
a binding and retain fees and timestamps. The ledger checks the trade side
when the binding arrives.

A cancel for a pending child goes out under the shared client ID, so it
can reach whichever order rests. The ledger keeps the cancel request on
the child across disconnects. Seeing only the parent cannot release that
cancel for retry. If the child is still resting after reconciliation, the
final drain emits a retryable cancel rejection for the child.

A definitive placement rejection can resolve an unanswered submission by
client ID alone. For a post-only order with no acknowledgment or cancel
request, the adapter interprets a zero-fill `CANCELLED` on entry as a
rejection because the order would have crossed the book. It applies
`SET_REDUCE_ONLY_ALL` conversions before translating a modify rejection,
so the rejection reflects the state of the parent that remains on the book.

An absent order, an unresolved modify or a missing final quantity can now
cause a stop even with a matching position. Cleanup uses per-order cancels
on the available socket. Pending modifies use the common client ID. The
worker never issues an account-wide cancel.

**Known limitations**

- A queued cancellation carrying only an exchange ID can stop recovery if
  the active-orders response first links that ID to a client in the same
  batch. The adapter looks up the cancellation before the ledger receives
  the new binding.
- When executions from different reads become attributable together,
  QFEX can publish them in discovery order. The total position is correct,
  but the earlier execution can carry `left_book` because QFEX does not
  supply the ledger with execution timestamps for sorting.

## Aster offline experiment

The [Aster harness](aster.rs) uses the existing market definition resolver
and exact LOT_SIZE step. It exercises the keep policy with synthetic
[Aster V3 futures responses](https://github.com/asterdex/api-docs/blob/master/V3%28Recommended%29/EN/aster-finance-futures-api-v3.md).
Only a fresh openOrders response establishes resting exposure. allOrders
and ORDER_TRADE_UPDATE can bind the exchange ID to the client order.
userTrades can arrive before either. The ledger keeps the reported side
until it can check that binding and deduplicates executions by trade ID.
A single positionRisk row for the requested symbol in one-way mode checks
signed inventory.

The fixtures use session-scoped rows, explicit pagination completeness
and internal IDs as client IDs. They exercise neither authenticated I/O
nor shutdown. Monte currently has [Aster market data](../../../../docs/venues/market-data/aster.md)
and no Aster order-entry worker. Run `cargo test -p monte-venues --lib recovery::aster`.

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

The ledger learns every binding in a batch before applying trades. A bare
binding establishes neither acceptance nor current exposure. When an adapter
supplies `Snapshot.trade_order`, the ledger retains each key until publication
and merges newly attributable trades with the current page in venue order.
Travix uses creation time in milliseconds with trade ID as a tie breaker.
A previously published execution is never reordered.

Unresolved executions and private reports block resumption. History can
include earlier sessions, so an unmatched historical report only constrains
an order once the venue ID matches. A historical closure still takes effect
if the first matching row is a stale open order several reads later.
The adapter distinguishes a valid absent cumulative size from a malformed
one. The ledger retains a historical quantity error with the venue ID and
rejects the entire batch that links it to the session. An invalid private
report fails immediately, even before the order is identified.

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

## Offline comparisons

The Extended and Travix conformance tests also replay lost cancels (including
generated sequences) and the missed fill during an uncertain submit. The
model takes order IDs and resting state from the fake account. Tests compare
the ordered decisions with worker events and keep the original independent
wire and quantity assertions. Each recovery episode starts fresh. These
comparisons cover outcomes, not network timing or every intermediate read.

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

The live Hyperliquid worker tracks unexpected opens by venue ID in its
`RecoveryBook`. An empty book alone cannot clear those IDs. The worker
requires terminal evidence and must account for any executions before it
can report a projection. It repeats the market sweep on failed reads or
incomplete history.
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

Native modify groups, Hyperliquid group fill attribution, transaction nonces,
venue-specific history pagination and the conversion of decisions into timed
order events are adapter responsibilities.

Run `cargo test -p monte-venues --lib -- extended:: travix:: hyperliquid:: lighter:: qfex::` for all five workers.
Run `cargo test -p monte-venues --lib recovery::tests` for the pure model or
`cargo test -p monte-venues --lib recovery` for the wider regression suite.
