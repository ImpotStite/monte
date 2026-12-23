# RecoveryManager prototype

This module is compiled only in tests. No live worker calls it. It models
one recovery episode on one instrument. The worker still owns the network,
timers, credentials, order identity mapping and the normal trading loop.

## Order evidence

The ledger retains each order until the episode ends. Stream updates and
snapshots use the same identity, fill and closure checks. A snapshot is
applied to a copy of the ledger so a contradiction discards the whole batch
before any actions escape. The prototype pays for that simplicity by copying
the replay window on every read.

| State | May still be live | Evidence required to settle |
| --- | --- | --- |
| Queued | No | Refuse locally because the request never went on the wire. |
| Uncertain | Yes | Resolve placement. An empty read alone cannot do this. |
| Accepted | Yes | Confirm it resting in this read under a keep policy, or establish closure. |
| Closed | No | Account for the exact final cumulative fill size. |
| Rejected | No | None. An acceptance or fill contradicts the rejection. |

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

## Policies to compare in shadow mode

| Worker | Policy | What to compare |
| --- | --- | --- |
| Extended | `Keep` with re-arm | Preserve an uncertain placement through empty reads, process other fills and re-arm protection before trading. |
| Travix | `Keep` | Recover the venue order ID by client order ID and release an unsuccessful cancel when the order is confirmed resting. |
| Hyperliquid | `SweepMarket` | Cover cancels during recovery, sweep late opens, verify complete fill history and give the final position check a fresh budget. Re-arm when enabled. |
| Lighter, one key | `SweepSingleKey` | Sweep the market and verify the position within the original settlement budget. |
| Lighter, split keys | `SweepByKey` | Cancel only pre-disconnect orders eligible to rest, using the originating key. Still settle IOC fills. |
| KURU2 Relay | `Kuru2` | Compare finalized account slots with the local slot book and require a verified signing-gate sweep on shutdown. |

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

## Limits before live integration

The reducer uses conservative rules where the workers differ. Lighter can
reject an unacknowledged placement at the settlement deadline. This prototype
stops on unresolved exposure unless the adapter supplies definitive rejection
evidence. It also requires a final open-orders check for every policy and
keeps the original settlement deadline across repeated disconnects.

Native modify groups, Hyperliquid group fill attribution, transaction nonces,
venue-specific history pagination and the conversion of decisions into timed
order events remain outside this prototype. Compare decisions with the live
worker before allowing the reducer to dispatch any actions. During shadow
comparison the existing worker alone sends requests and emits events.

Run `cargo test -p monte-venues --lib recovery::tests` for the pure model or
`cargo test -p monte-venues --lib recovery` for the wider regression suite.
