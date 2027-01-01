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

Arcus, Atlas, Extended, Hyperliquid, Kalshi, Lighter, Phoenix, Polymarket, Travix and QFEX
use shared records for individual orders during live trading and recovery.
Binance, Based, Bitget, Bybit, Coinbase, HelloTrade, Kraken spot and OKX
use the ledger continuously for live updates and history. Binance and Based
also register outstanding orders at disconnect, along with Atlas, Kalshi,
Hyperliquid, Phoenix and Polymarket. Hyperliquid reports the projected position or
balance to the manager. Atlas, Kalshi, Phoenix and Polymarket pass their reconciled
book and account read through the [native tracker interface](native.rs).
See the [venue policies](#venue-policies) and [six-venue comparison](venue-findings.md)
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
  and retains the wire data needed to publish events. The workers
  use [RecoveryDriver](driver.rs) to track the request token and deadline.
- The **manager** takes one input at a time and returns actions in order.
  It can publish a proven fill while still waiting for another order.
  Only `Resume` authorizes trading.
- For individual orders, the **[ledger](ledger.rs)** retains evidence for
  the whole episode. It counts each fill once and tracks the resulting
  signed position. The manager compares that position with the adapter's
  position report.

## When trading can resume

This diagram follows Arcus, Extended, Travix and QFEX under the `Keep` policy.
They check the position separately after reconciling orders. Arcus and Extended
also re-arm their dead-man switches.

```mermaid
flowchart TD
    Connect -->|Connected| Read
    Read -->|Incomplete evidence or failed read| Read
    Read -->|Orders settled and book verified| Position
    Position -->|Mismatch| Read
    Position -->|Match on Arcus or Extended| Arm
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
| Arcus | Live | `Keep` with re-arm | Take the old connection's last replies, keep an uncertain placement through empty reads, read the position separately and re-arm the dead-man switch before trading. |
| Travix | Live | `Keep` | Recover the venue order ID by client order ID and release an unsuccessful cancel when the order is confirmed resting. |
| Hyperliquid | Live | `SweepMarket` | Cover cancels during recovery, sweep late opens, verify complete fill history and give the final position check a fresh budget. Re-arm when enabled. |
| Binance | Live | `SweepSymbol` | Cancel orders on the symbol, reconcile cumulative fills and verify an empty book and the account within one settlement deadline. |
| Based | Live | `SweepSymbol` | Same checks as Binance. Re-arm the dead-man switch for perpetuals before resuming. |
| Lighter, one key | Live | `SweepSingleKey` | Sweep the market and verify the position within the original settlement budget. |
| Lighter, split keys | Live | `SweepByKey` | Cancel only pre-disconnect orders, using the originating key. If the first history read leaves the outcome of an IOC unknown, cancel it too, so the cancel can use its nonce. Still settle IOC fills. |
| QFEX | Live | `Keep` | Restore the configured cancel-on-disconnect setting and resolve pending modifies before resuming. |
| Phoenix | Live | Native | Verify surviving order sequences and quantities against REST and compare the position with published fills. Stop on ambiguous attribution. |
| Atlas | Live | Native | Replay account reports and resolve unanswered writes within the nonce window. Wait for trades reported by placement replies even if the remainder rests. |
| Kalshi | Live | Native | Resolve ambiguous creates and amendments against the listing and fill history. Charge delayed fills to each replacement and update the position once. |
| Bitget | Live | Streaming ledger | Verify the contract is clear, compare the position and refresh protection when enabled. |
| Bybit | Live | Streaming ledger | Check execution history, order status and the listing for the symbol before confirming the account. |
| Coinbase | Live | Streaming ledger | Cancel orders on the product, settle from history and verify a fresh listing and base balance. |
| HelloTrade | Live | Streaming ledger | Resolve sent orders from terminal history and price any missed quantity from cumulative notional. Reject an unacknowledged placement missing from history once a cancel-all has used its nonce. |
| Kraken spot | Live | Streaming ledger | Reconcile executions and order totals, then verify the pair is clear and the base balance matches. |
| OKX | Live | Streaming ledger | Resolve amendments before fills, verify the instrument is clear and re-arm automatic cancellation. |
| Polymarket | Live | Native | Wait for failed trades to settle individually, verify the token book and balance, then restore the user socket and heartbeat. |
| Aster | Tests only | `Keep` | Attribute trades by exchange order ID and verify the side when a client ID becomes available. |
| KURU2 Relay | Tests only | `Kuru2` | Compare finalized account slots with the local slot book and require a verified signing-gate sweep on shutdown. |

## Binance and Based

Suppose a buy order for 0.010 BTC is canceled after trading 0.002 BTC.
The order query can report the cancellation before trade history contains
the fill. Publishing the cancellation immediately would leave the strategy
with the wrong inventory.

Both workers use [the same order record](../binance_compat/order.rs)
during trading and recovery. A trade marked `FILLED` can arrive first.
For example, if it reports a final total of 0.010 BTC but identifies only
0.004 BTC, the ledger publishes that trade and waits for the other 0.006 BTC.
It checks the quantity before the worker records the trade ID or changes
the position. On an in-place modify, the adapter identifies the new owner
and the ledger carries the cumulative fills to the replacement. A Binance
spot cancel-and-replace gets a new client ID and starts at zero.

Both workers use the [same recovery loop](../binance_compat/sweep.rs).
After reconnecting, the worker cancels all orders on its symbol and queries
each tracked order by client order ID. A missing row after an ambiguous
placement remains unresolved. An in-place modify can keep the same exchange
order ID, so the native tracker resolves ownership before applying trades.

The worker replays trades from the same starting cursor on every attempt
and deduplicates by trade ID. If a cumulative report shows a missing
trade, replay starts at the beginning of the session. Otherwise the latest
trade ID could skip an earlier trade that arrived out of order.
Before closing an order the worker checks that the
fills match the exchange's cumulative quantity and cover any earlier
terminal stream report. In the example, the worker publishes the 0.002 BTC
fill before expiring the remainder.

The manager requires a fresh empty open-orders list for the symbol and an
independent account read. For perpetuals, the signed position must match in
whole quantity steps. For spot, the worker accounts for fees charged in the
base asset and allows a quarter of a quantity step in the balance comparison.
Based also refreshes its automatic cancellation timer for perpetuals.

A failed read, late open order, mismatch or failed final refresh starts
another sweep within the same deadline. The worker rejects commands queued
during recovery before resuming. If evidence stays incomplete through the
deadline, the worker stops and attempts a final cancel. Shutdown and socket
management remain in each worker.

## Workers using the streaming ledger

Suppose a cancellation reports two filled size steps and only one execution
of one step has arrived. The [streaming ledger](ledger/live.rs) holds the
cancellation until the second step arrives. A new execution for two steps
would exceed the final total. The worker stops before publishing that
execution or changing its position.

The worker registers the order ID when it builds the outbound request.
Each order carries its ledger record alongside the data needed for venue
requests. The ledger checks cumulative reports and individual executions,
emits acceptance before a fill and decides whether the remainder expires
or confirms a pending cancel. Only a completed record can release the ID.
Dropping the venue data leaves the ID outstanding.

Bybit, Coinbase, HelloTrade, Kraken spot and OKX can close on full
execution. Bitget also requires a terminal report.
A Bitget execution missing its fee raises the minimum known filled quantity
while the worker requests fee details. Workers handle fee conversion, position projection and transport retries.

Kraken spot uses execution IDs to deduplicate trades. If the trade marked
as final arrives first, the ledger waits for the remaining executions.
Kraken Futures shares this order record and stops on disconnect.

Coinbase reports a running total. The worker prices the increase using the
change in traded value and fees. HelloTrade uses match IDs during live
trading. During recovery it subtracts the value of published fills from
the total value in terminal history to price the missed quantity. Either
worker can publish several missed trades as one fill.

An OKX amendment changes a resting order in place. Monte assigns a new
internal order ID to the replacement, while OKX keeps the same exchange
order ID. The [ledger](ledger/live/amend.rs) tracks both IDs until it
knows the outcome. A gateway acknowledgment alone leaves both outstanding.
On success, the replacement inherits the original executions. On refusal,
the original order still needs its own resolution.

For example, suppose one lot has traded and a replacement asks for three
more. OKX receives a total of four lots. If recovery confirms the amendment
and a cancellation with two lots traded, the worker still needs one more
execution. Replaying the first trade does not count twice.

A trade can also arrive before the amendment outcome. Even if that trade
fills the old size, the order might still be resting at a larger size.
The ledger retains the cumulative quantity and blocks closure. OKX reads
the order status before replaying trades against the confirmed owner.
A matching amendment result resolves ownership. A recovery snapshot
without a request ID can also prove a distinct new size, or confirm that
an ended order kept its old size. If the worker still cannot tell which
order traded by the deadline, it stops.

### Reports after closure

While a worker retains a closed order ID, it keeps the [final quantity
and exchange time](ledger/live/closed.rs). A repeated terminal total
changes nothing. A different total or a report exceeding that quantity
stops the worker, even if the report is old.

An active report with a compatible quantity is stale only when its
exchange time strictly precedes closure. If either timestamp is missing
or the update is as recent as closure, Bitget requests an order lookup.
Bybit, Coinbase, HelloTrade, Kraken spot and OKX stop when they cannot
establish that the active report is stale. A live report for a rejected placement also
stops the worker.

Bybit, HelloTrade and Kraken spot use the shared history of the last
2,048 keys per index. Kraken spot indexes by client and exchange order ID.
Even when a trade closes an order, the worker checks the final quantity
returned by the order lookup in the same recovery poll.

For example, HelloTrade history may report ten filled steps after the
worker saw only four steps in individual matches. Recovery publishes
the missing six steps once. Late matches can identify those six steps
without changing the position again. A new match beyond that total or
a match ID repeated with a different quantity stops the worker. Once
the record expires, an unrecognized execution also stops the worker.

## Workers with native order trackers

An order can appear in several places at once. For example, Kalshi may list
an amended order with zero fills while the worker already knows that four
contracts traded. An open order's cumulative quantity is a lower bound.
The ledger keeps the four executions. If a listing instead reports six,
the worker must account for two more before resuming. A later empty listing
cannot erase those missing executions.

Binance, Based, Hyperliquid, Atlas, Kalshi, Phoenix and Polymarket register every outstanding order
with the [ledger](exposure.rs), including pending cancellations and both
requests in a replacement. During recovery the ledger observes events sent
through [WorkerOutput](../worker.rs). If a tracker forgets an order,
an empty local order list and a matching balance still cannot clear it.
The final drain requires evidence of closure or a confirmed resting order
for every registered ID.

Hyperliquid can sometimes identify trades for a group of replacements
without attributing each trade to an individual request. Once the worker
reconciles the group by exchange order ID and verifies the account, it
passes the member IDs to the ledger before committing the group.

Bitget, Bybit, HelloTrade and OKX use the shared [polling loop](native.rs).
The manager requests account verification after all orders settle.
The loop checks for socket updates between history reads. Bybit uses one
deadline from the cancellation sweep through account verification.
Other workers retain their protocol-specific polling sequences.

Atlas and Kalshi use the [shared order record](ledger/keep.rs) for fill
progress and closure. Each worker still identifies which order a message
belongs to and which reports establish a final quantity.

- Atlas can receive trades before the signed placement reply. It buffers
  them until acceptance. If the reply reports two filled steps and three
  resting, a successful cancel still leaves two steps to publish.
- Kalshi can keep the same exchange order ID across amendments. Suppose an
  order for ten contracts is reduced to six. Four trades of one contract
  each arrive on the new client ID, then a delayed trade for two contracts
  arrives on the original client ID. The worker publishes that trade once
  and expires the replacement because it has no capacity left. It checks
  the entire chain before recording the trade ID or changing the position.

Polymarket counts shares in millionths. An order with 2.000001 matched
shares and trades for 2 shares still owes one unit. Cancellation waits for
that unit and any outstanding trade IDs. A single trade can fill several
orders. The worker checks every local leg before recording any fills,
changing the position or marking the trade confirmed. The venue can report
a failed settlement after a match, so the worker tracks confirmations
separately from executed size.

Atlas, Kalshi, Phoenix and Polymarket use the native tracker interface to publish
order events themselves. They share the following recovery checks with
workers using the streaming ledger.

- The ledger checks the identity and fill progress of surviving orders. An
  immediate-or-cancel order cannot survive. Atlas and Kalshi can keep
  confirmed resting orders. Other workers require their own orders to settle.
- Bitget, Bybit, Coinbase, Kraken spot and OKX check the exchange listing
  again after cancellation. A missing listing or an order that arrived late
  requires another read. Polymarket also verifies the token listing.
- The manager checks the account against the tracker's projection. A retry
  requires a new observation. Workers may finish the last read already in flight.
- Only after any required protection refresh and refusal of stale commands
  can the manager authorize trading.

Bybit, Bitget, Coinbase, HelloTrade, Kraken spot and OKX stop when a sent
placement remains unresolved through the deadline. A placement still in
the worker's unsent queue can be rejected immediately.

The manager does not reconstruct every historical execution in this mode.
For a cleared book the native tracker still proves individual closures and
deduplicates trades. The worker owns shutdown and fatal cleanup. Kraken
Futures stops after losing the private stream and reconnects for cleanup
only. Transaction receipt and finalized slot recovery remain separate.

## Generated histories

Run `cargo test -p monte-venues --lib generated_` for the deterministic
[recovery harness](generated.rs). These tests run in the workspace suite.
They use exchange facts as the expected outcome. Changing the delivery
schedule must preserve the outcome even if intermediate events differ.

- The harness generates 96 delivery schedules for each of the 17 live
  workers and the offline Aster adapter.
  One buy order receives two equal-sized fills, then the venue cancels the
  remainder. The generator varies the order of the three reports (6 ways),
  page boundaries (4 ways), duplication (2 ways) and connection loss
  (2 ways). Within a page the adapter determines the processing order.
  Every schedule requires exactly two distinct fills, one closure and
  progress once all evidence arrives. Separate worker tests exercise
  socket timing and shutdown during network requests.
- Arcus, Extended, Travix, Lighter and QFEX exercise their recovery adapters,
  including a failed read after reconnect. Hyperliquid exercises native
  order settlement. Binance and Based exercise perpetual order
  handlers, the streaming ledger and the manager, including delayed trade history.
  Aster exercises its offline V3 translation and checks
  ledger actions. No authenticated sessions or wall-clock sleeps are needed.
- Bitget, Bybit, Coinbase, HelloTrade, Kraken spot and OKX feed schedules
  through their order handlers, verify the account and drain commands.
  For Coinbase and HelloTrade, the harness checks total published quantity
  because one cumulative report can cover both trades.
  Atlas, Kalshi and Polymarket
  start from a submitted order in the venue tracker and replay normalized
  reports and events through the ledger. These three tests cover missing
  rows and delayed executions. Their fixtures deduplicate trades before
  publication, so they do not test protocol parsing or native deduplication.
- Polymarket also runs each schedule twice through the user stream and
  REST trade handlers. A failed settlement arrives before the match in
  one run and after it in the other. The test replays both confirmations,
  delivers stale failures and checks published fills, order removal, the
  token balance and the final command drain.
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

## Resting orders across reconnects

Suppose an order for three steps trades one step during recovery and the
other two remain on the book. After trading resumes, a cancellation says
that two steps traded. The worker still owes one fill. It publishes that
fill before confirming cancellation, even if the socket disconnects again.

Extended and Travix use the [same order transitions](ledger/keep.rs) for
live executions and recovery batches. The manager stages a copy of each
outstanding order while it validates a batch. The worker then installs the
validated records, including changes that emitted no event. It uses the
original trade data for pricing, fees and timestamps. A recovered execution
updates the worker's position once. Replaying it on the live stream adds
nothing.

## Arcus

The adapter is `arcus/recovery.rs`. An acknowledgement on the order socket
proves nothing about the order, so only a report or the account's records can
settle one.

- Before reconnecting, the worker waits up to 1 s for replies still due on the
  old socket. A refusal is final proof that an order never rested, and the
  account's records don't show it.
- It subscribes on the new socket before reading, then reads open orders,
  history and fills in that order. An order that ends during the reads is then
  in the history.
- An order that no source lists stays uncertain. At the 60-second deadline the
  worker stops with the switch armed, rather than report the order rejected.
- Reports that arrive during the position read or the re-arm cause another read.

## Extended

The adapter in `extended/orders/recovery.rs` seeds outstanding orders and
the starting position plus already published fills in size steps. The session
tracker filters prior trade IDs, retains cumulative fill reports across
failed REST reads and keeps the wire metadata needed to publish decisions.
The manager applies attributed fills and terminal reports atomically.
When a trade first proves acceptance, the acceptance uses the trade's
venue time. A deferred closure retains its report across reads.
If a live cancellation omits the final quantity, Extended immediately
reports that the order left the book. Recovery still needs the final
quantity and any missing fills before trading can resume.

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
Live trades carry no client ID, so in practice they wait for one of the others.
The worker passes the ledger order ID and trade ID together as the trade ID,
since two of our own orders that match each other could share a `match_id`.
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

When an execution belongs to one order, the shared record checks its size
against both the submitted size and any final quantity. For example, if
a cancellation reports two filled lots out of three, a trade for three
lots conflicts with that report. The worker validates the price, fee and
size before recording the trade ID or changing the position. An acceptance
can release trades buffered before the exchange order ID was known, so
the worker records any accompanying fill total first.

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

An open order can report a fill before the trade arrives. Suppose an order
for 2,500 units reports 500 filled just before a disconnect. A later stale
open report of zero cannot erase those 500 units. A cancellation claiming
zero executions conflicts with the earlier report and stops recovery.

The live worker records cumulative sizes and trades in the shared order
record. After rejecting unsent placements, it copies each sent order into
the recovery ledger, including the reported and executed quantities,
pending cancellation and any final total. Recovery takes over publication
of pending closures. The client index identifies an order across both keys.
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

Live updates and recovery use the same [order record](ledger/keep.rs).
For example, a cancellation says 0.5 of a 2-unit order traded. The worker
waits for the 0.5 execution before publishing the cancellation, even across
a disconnect. When a live report omits the final quantity, the worker
announces removal once. Recovery still requires the missing quantity.
Zero remaining on an immediate-or-cancel fill alone does not prove that
the entire order traded.

A queued cancellation that names only an exchange ID can use a client ID
from an active order, trade or acknowledgment in the same read. The ledger
sorts trades that become attributable together by execution time when
available, with trade ID as a tie breaker. Only the last execution of a
fully filled order carries `left_book`. A trade already published in an
earlier read keeps its place.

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
Travix uses creation time in milliseconds, then order ID and trade ID.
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

Run `cargo test -p monte-venues --lib` for all live workers and the shared model.
Run `cargo test -p monte-venues --lib recovery::tests` for the pure model or
`cargo test -p monte-venues --lib recovery` for the wider regression suite.
