# Prod Strategy Architecture

This page explains how a strategy runs in production: how market data reaches it, how
its orders go out, and what stops it when something goes wrong. Read the
[Trading Primer](../trading-primer.md) first if order books, fills and positions are
new to you. The [Glossary](../glossary.md) defines Monte's own terms.

- **A live strategy is one long-running process** (`monte_bot --live`). It reads
  market data from NATS, the message bus, and runs the same Engine, Signals and
  Actors as simulation. It sends orders through a **venue adapter**, the code that
  speaks one exchange's API. A strategy trading several venues has one adapter for
  each, and each trades one instrument.
- **One main thread makes every decision.** Signing, network calls, disk writes and
  telemetry run on other threads. Operator commands, order acks and fills reach the
  main thread in order with market data.
- **It starts in `Stopped`** and sends no orders until an operator enables it. After
  that, only an operator or a risk rule changes the mode. Losing too much moves it
  to `ReducePosition` or `Stopped`. `ReducePosition` becomes `Stopped` once the
  position is zero. An invalid price for valuing the position (the PnL mark) pauses
  it.
- **A refused order never ends the process.** Repeated refusals block that order,
  then that side, then stop the strategy. The process keeps running until an
  operator sets a mode.
- **A cancel that keeps failing does,** since we may be unable to take an order off
  the book. Three cancel rejects on one order, or a fatal error, start a graceful
  shutdown: cancel every open order possible and wait a limited time (the
  **grace**). Orders still open after that stay on the book. Six cancel rejects on
  one order stop it at once.
- **The next run cleans up.** On every live venue, startup cancels the orders
  an earlier run left resting in the strategy's market.

How to run it: [Running Live Strategies](../operations/live-strategies.md).
Order states and modifies: [Order Management](../concepts/order-management.md).

## Contents

- [Overview](#overview)
- [Artifacts](#artifacts)
- [Startup](#startup)
- [Live Data Path](#live-data-path)
- [Threading Model](#threading-model)
- [Telemetry And Control](#telemetry-and-control)
- [LiveViewer](#liveviewer)
- [Order Submission And Order Events](#order-submission-and-order-events)
- [Risk And Shutdown Behavior](#risk-and-shutdown-behavior)
- [Post-Trade Records](#post-trade-records)
- [Envelope Timing](#envelope-timing)
- [Operational Assumptions](#operational-assumptions)

## Overview

A production strategy is one long-running process that:

- consumes normalized market data from the live stream (NATS);
- runs the same Engine, signal graph, and actors as strategy simulation;
- sends orders through a venue adapter;
- publishes telemetry and accepts operator controls;
- writes post-trade records.

Three design decisions hold across venues:

- **Deterministic market-data processing**: live data and replayed recordings go
  through the same code, which decides the order updates are applied in. The same
  data then leads to the same decisions, live or simulated.
- **The strategy loop never waits on the network or disk**: signing, sends,
  receipts, disk, and telemetry run on other threads behind bounded queues.
- **Explicit operator intervention**: the process starts `Stopped` by default
  (unless `--initial-strategy-mode` says otherwise), and after that only an
  operator command (or a risk rule) changes its mode.

## Artifacts

Production artifacts belong in the owning team's repo, not this one; see
[Tracking Production Strategies](../operations/strategy-repo.md).

| Artifact | Contents | Notes |
| --- | --- | --- |
| `strategy.json` | Behavior only: feeds, signals, actors, PnL mark, drawdown defaults. | Shared by simulation, shadow live, and live. Its canonical JSON hash is the strategy identity across runs. |
| `runtime.json` | Venue wiring (`venue`, or `venues` for several), strategy id, tick size, runtime limits and order guardrails, and `onchain_blocks`: whether on-chain feeds follow `finalized` blocks (the default) or `proposed` ones, which are earlier but can still change. | Does not embed the strategy and must not contain `strategy_path`. Output files go to `monte_bot --output-dir`, not here. |
| `secrets.env` | `STRATEGY_PRIVATE_KEY`, RPC URL, chain settings, fee overrides. | Host-local, never in a repo. |

The strategy process takes each separately, so the same strategy payload runs in simulation
and production while host paths, limits, and secrets stay in the runtime layer:

```sh
target/release/monte_bot \
  --config /data/runtime/<strategy_slug>/runtime.json \
  --strategy /data/runtime/<strategy_slug>/strategy.json \
  --secrets-env /data/runtime/<strategy_slug>/secrets.env \
  --prod-strategy-id <id> \
  --live
```

## Startup

- The strategy loads in `Stopped` mode by default. It still connects to the
  live stream, builds the signal graph, publishes telemetry, accepts controls,
  and shows in the UI, but sends no new orders until an operator sets
  `Normal`.
- `--initial-strategy-mode normal` loads straight into `Normal` and starts
  sending orders immediately.
- This separates deploying (and getting telemetry) from deciding to trade.
- Venue startup checks (resting orders, account position, market parameters)
  are per venue; see
  [Running Live Strategies](../operations/live-strategies.md#live-mode).

## Live Data Path

The process subscribes to the live stream subject for every instrument in the
strategy's feeds: the `default` channel, or for an on-chain venue the
`proposed` one when `runtime.json` sets `"onchain_blocks": "proposed"` (see
[Proposed Channel](../reference/market-data-spec/onchain-engine.md#proposed-channel)). The main thread decodes each envelope and passes packets
through `VenueEventLoop::live`, the same packet ordering boundary historical
replay uses.

After each packet the runner:

1. Updates feeds and dependent signals.
2. Runs actor decisions.
3. Enqueues any order requests to the venue.
4. Polls venue events without blocking on RPC work.
5. Publishes strategy status if the status interval has elapsed.

Before waiting for the next message, the main loop also applies any operator commands
and venue answers that have arrived. Only the main thread changes strategy state, so
an ack or a fill can never change it in the middle of a decision.

- **A venue's answer wakes the loop.** When a venue thread queues an ack, fill,
  timing or failure, it also wakes the main thread, so the answer is applied at once
  rather than when the next market data message arrives. (The signal is
  `monte_execution::live_wake`: an eventfd the loop waits on beside the NATS socket,
  or a flag it checks while busy polling.)
- **Operator commands wait for the next pass**, at most 100 ms while the feed is
  quiet.

**How the strategy builds its book.** A live stream mostly sends changes to the
book, so the strategy needs a full copy to start from (a **snapshot**). For feeds
that report every order separately (order-by-order feeds):

- The first book snapshot the feed's recorder publishes is the starting copy.
  Changes are applied to it from then on.
- The recorder also publishes a snapshot every minute. These later ones are
  ignored. If a message goes missing, the feed is marked invalid instead of being
  repaired from a snapshot (see [Gapped](feed-validity.md#gapped)). The one
  exception is the first snapshot after the feed's publisher session changes, which
  starts the book again.
- A snapshot from the venue itself is dropped once the book has started, and
  reported once per feed (see [Not yet seeded](feed-validity.md#not-yet-seeded)).
  The source event type tells the two apart: a recorder's snapshot has the
  venue's `OrderBookSnapshot`.

Feeds that report only the total size at each price (level feeds) do apply venue
snapshots. Hyperliquid, for example, sends every book update as one, as does Binance
when configured with `BINANCE_BOOK_STREAM=partial`.

## Threading Model

One thread, the main thread, makes every trading decision. Anything that could
make it wait, such as a network call or a disk write, runs on another thread and
passes results back through a queue. A slow disk or venue then cannot delay the
strategy's next decision.

Every strategy runs these:

| Thread | What it does | Runs |
| --- | --- | --- |
| Main | Applies market data, updates signals, runs Actors, and applies operator commands and venue answers | On each message or venue answer, and at least every 100 ms |
| Post-trade writer | Writes the [post-trade records](#post-trade-records) to disk | On each record |
| Status publisher | Sends status and logs to [LiveViewer](#liveviewer), and writes the strategy log file | Status at most every 250 ms unless forced, and logs after each step that produced any |
| Control listener | Receives operator commands and hands them to the main thread | On each command |
| Wallet balances | Reads the strategy wallet's balances for display. Runs only with a signing key | 30 s after each read |

Sending orders takes more threads, and which ones depends on the venue:

| Venue | Threads |
| --- | --- |
| Off-chain venues, such as Binance, plus Phoenix and Aftermath Perps | [Order-entry worker](#order-entry-worker) |
| Crystal, UNIV3 and UNIV4 | Order-entry worker, [chain reader](#threads-for-evm-venues), send threads, gas-price thread |
| KURU2 through [Kuru Relay](kuru-relay.md), its default | [Relay workers](#threads-for-kuru2), receipt poller, slot checks, gas-price thread |
| KURU2 with `"order_entry": "direct"` | Signer, send threads, receipt poller, slot checks, gas-price thread |

#### Order-entry worker

Named `<venue>-oe`, this thread runs the venue's order-entry client. It takes
requests off a queue, signs and sends them, and queues the venue's answers for the
main thread. It also keeps the connection alive. Every venue has one except KURU2.
Market data does not pass through it.
[Order Entry](../venues/order-entry/README.md#comparison) names each venue's
worker and transport.

#### Threads for EVM venues

On an EVM chain, an order is a transaction. Its receipt exists only once a block
includes it, so a send can take a while.

- **Send threads:** each send has a thread to itself, so a slow one does not hold
  up the next. A thread that finishes is reused for a later send. A send takes at
  most 22 s, including one resend, and at most 256 run at once. Reaching that
  limit means sends have stopped completing, so it is a fatal error.
- **Chain reader (`<venue>-reads`)**, on Crystal, UNIV3 and UNIV4: the order-entry
  worker also polls the chain for its account's fills. This thread makes those
  reads (latest block, block headers, logs and receipts), so an order never waits
  behind one. A poll starts every 250 ms and right after a send, and every 25 ms
  while behind the chain. It continues as each read is answered.
- **Gas-price thread:** refreshes the cached gas price 1 s after each fetch, so
  signing never waits for it. It does not run when both gas fees are fixed. On
  KURU2 it also runs through Relay, although Relay pays the gas.

#### Threads for KURU2

KURU2 has its own client instead of an order-entry worker.

- **Relay workers (`kuru2-relay-<n>`):** one per trading key. Each takes the next
  call from a shared queue, signs it, sends it to Relay, and waits for its receipt
  before taking another. [Kuru Relay order entry](kuru-relay.md) explains why, and
  how a worker keeps its connection open. Two helper threads feed that queue
  (`kuru2-relay-dispatch`) and catch calls that ran when we thought they had not
  (`kuru2-relay-verify`). The second checks the chain once a call that was retried
  or reported failed has expired.
- **Signer**, for direct sends: gives each transaction its
  [nonce](../glossary.md#orders) and signs it, in the order the strategy asked.
- **Receipt poller:** asks the chain for the receipt of every call sent through
  Relay, and of any direct send that returned none. It asks every 15 ms for the
  first 300 ms, then every 50 ms. It gives up after 30 s, or after up to 5.5 min
  for a direct send whose nonce is still unused, since that one can still land.
- **Slot checks:** KURU2 keeps each account's resting orders in numbered slots.
  `kuru2-slot-confirm` checks that a slot is empty when market data says its order
  is gone. `kuru2-reconcile` regularly compares all slots and the base balance
  with the strategy's own record, through a second node.

#### When the telemetry connection drops

- **Status publisher:** each message tries to reconnect once. If that fails, the
  message is dropped and the thread pauses for 500 ms.
- **Control listener:** retries every 1 s.

#### Queues

Queues isolate the main loop from I/O:

| Queue | Capacity | When full |
| --- | ---: | --- |
| KURU2 commands | `4096` | Venue error. |
| Order-entry worker commands | `1024` | Venue error. |
| Strategy telemetry | `256` | Drop the status update or log batch. |
| Strategy controls | `16` | Reject the command. |
| Post-trade records | Runtime setting | Count the dropped record. |

## Telemetry And Control

| Subject | Direction | Payload |
| --- | --- | --- |
| `strategy.<strategy_id_token>.status` | Published | Status JSON. |
| `strategy.<strategy_id_token>.control` | Received | Operator commands. |
| `strategy.<strategy_id_token>.log` | Published | Batches of venue acks, fills, rejects, and runtime errors. |

- The log batches are also appended to a per-run file that outlives the bus
  and the viewer; see
  [the strategy log file](../operations/live-strategies.md#strategy-log-file).
- Subjects can be overridden by CLI flags. The status payload carries the
  actual status and control subjects, `prod_strategy_id`, strategy id, a
  session id, and a monotonically increasing sequence. The UI uses status
  freshness, session id, and sequence to decide whether the process is running
  and updating.

Status includes:

- strategy mode, including internal paused modes;
- per-instrument positions, PnL, drawdown, high-water mark, and drawdown
  parameters;
- PnL mark validity and current fair value;
- per-actor valuation name, fair value, and validity;
- active orders: internal and venue order IDs, actor id, instrument, side,
  price, quantity, remaining and filled quantity, fee, and status.

Controls are deliberately narrower than telemetry:

- Operators may set only `Normal`, `ReducePosition`, or `Stopped`.
- The internal paused modes (`NormalPaused`, `ReducePositionPaused`) and
  outside-trading-hours modes (`NormalOutsideTradingHours`,
  `ReducePositionOutsideTradingHours`) show in telemetry but cannot be set.
  The LiveViewer's mode dropdown shows the mode each one comes from.
- Drawdown parameter changes and the high-water mark reset are in-memory only.
  A raised `drawdown_reduce` or `drawdown_shutdown` is lost on restart unless
  the strategy artifact is regenerated.

## LiveViewer

LiveViewer is the operator UI for inspecting and controlling live strategies;
see [LiveViewer](../core-workflow/live-viewer/README.md) for running it.

- It is a separate process. It subscribes to the live stream for book state
  (kept in its own `MarketDataEngine`) and to `strategy.*.status` and
  `strategy.*.log`, and serves the browser over HTTP/SSE.
- The browser shows ladders (live order-book views), mode, PnL, positions,
  drawdown, fair-value validity, active orders, status sequence, freshness, and
  the log (acks, fills, rejects with decoded venue reasons, runtime errors).
- Controls go browser -> `/strategy-control` -> a NATS request on the
  strategy's control subject -> the strategy's reply. The viewer never mutates
  strategy state; a successful control shows up in the next status.
- It is outside the hot path:
  - viewer down: the strategy keeps trading;
  - strategy down: the viewer still shows market data and marks the strategy
    stale or offline;
  - viewer restart: it rebuilds ladders from fresh live data and waits for the
    next status.

## Order Submission And Order Events

The strategy loop hands an order over and moves on. Other threads send it, and the
answer comes back later as an **order event**.

This section follows an order on KURU2, an on-chain order book on Monad, where each
request is a transaction and the answer is its receipt. Its code keeps the Kuru names (`KuruAsyncExecutionClient` and the
like). Where it says "signer", it describes KURU2's direct sends; by default, KURU2
sends through [Kuru Relay](kuru-relay.md) instead.

Crystal, UNIV3 and UNIV4 send transactions and number them the same way, through the
shared `evm::sync_send`, but sign on their order-entry thread (`evm::transport` and
`evm::live`). Other venues work differently: see each venue's page in
[Order Entry](../venues/order-entry/README.md).

### Sending

1. The strategy loop puts each request on a bounded queue. It does not wait for
   signing, sending or receipts.
2. One signer thread takes requests in order, gives each a [nonce](#nonces) and signs
   it.
3. A send thread makes one call for it (`eth_sendRawTransactionSync`), which returns
   the receipt once the transaction's block executes. Up to 256 sends run at once.

The chain runs an account's transactions in nonce order. So they execute in the
order the strategy asked for, even though the sends race each other to the node.

If a send goes wrong:

- **No answer:** it is sent once more, and then the receipt is polled for.
- **No receipt within 30 s:** the transaction is reported unconfirmed and the
  strategy stops. A dead node then shows up at once, instead of leaving orders
  pending.
- **No receipt within 30 s, but the account has not used that nonce:** the
  transaction can still land. For example, the network's base fee may have risen
  above our maximum and could fall again. It is polled for up to 5 more minutes,
  because stopping sooner would leave its order on the book with nobody tracking it.
- **Any other error, including a nonce error:** the strategy stops. The same goes for
  a send refused because 256 are already running, which means sends have stopped
  completing. Transactions signed after the failed one can still land during
  shutdown.

`send_done_ts`, when the request was written, stays empty, because the call returns
only with the receipt. `answer_observed_ts` is when the receipt arrived. On Crystal,
UNIV3 and UNIV4 the strategy gets the result later, once the worker has also read the
transaction's block and logs from the chain.
For what each venue records, see
[Latency Timestamps](../core-workflow/post-trade-analysis.md#latency-timestamps).

### Nonces

- The signer asks the node for the next nonce once, then counts by itself.
- **A rejected send leaves a gap.** Say nonce 11 is rejected while 12 and 13 are already on
  their way. They cannot run until some transaction uses 11, so the signer gives 11
  to its next send. It does not ask the node, which would answer 11 and then lead it
  to hand out 12 and 13 again. One of each duplicate pair would be dropped, with
  nothing to say so.
- **A nonce error means the chain disagrees with our count.** Only then does the
  signer ask the node again, after waiting up to 22 s for sends in flight to finish.
- The signer keeps running after a fatal error, so that shutdown cancels can be sent.

### Batched Replacements

When a decision replaces orders on one side, that side's cancels and post-only limit
orders go out as one call, `replaceBySlotPacked`. KURU2 keeps each resting order in a
numbered slot, and a new order takes the slot of the one it replaces (see
[Kuru2 Live](../venues/order-entry/kuru2.md#orders)).

- **One part can fail without the rest.** Two failures are normal:
  - The order to cancel has already filled. Its cancel is rejected with
    `order already filled`.
  - A [post-only](../trading-primer.md#7-quant-jargon-cheat-sheet) order would trade
    immediately. It is rejected with `post-only order would cross`. This is expected
    whenever the on-chain book has moved ahead of our copy of it.
- **If the whole call reverts,** every part is rejected and the old quote
  stays on the book. The strategy retries those cancels one by one. It places no new
  limit orders on that side until the old ones are canceled, filled or expired.
- Decisions that only cancel, such as at shutdown, are not batched.

### Gas

- Each call has a fixed gas limit. For a packed call it depends on the number of orders,
  and an IOC has its own. Per-venue values are in the
  [venue table](../venues/order-entry/README.md#comparison). Through Kuru Relay,
  Relay pays.
- Monte does not ask the node to estimate gas for each order. That saves a round
  trip, and keeps the most an order can cost predictable.
- The strategy config chooses post-only and the price-change mode. The venue adapter
  turns orders into chain calls.

### Order Events

| Event | Where it comes from |
| --- | --- |
| `Accepted` | The receipt shows the order on the book, with the Kuru order ID that becomes its venue order ID. An order that does not rest, such as an IOC, uses its transaction hash |
| Taker fill (our order traded on arrival) | The trades in the receipt: from an IOC, or a limit order that crosses |
| Maker fill (someone traded against our resting order) | `KURU2` trades on the market data stream, matched to our orders by maker order ID |
| `Expired` | The part of an IOC that did not fill, from its receipt. Also a cancel stopped by the [cancel guard](#cancel-guard) |
| `CancelAccepted` | The receipt shows the order left the book in that transaction |
| `Rejected`, `CancelRejected` | The call failed, or its receipt shows that part of it did. See [Rejects](#rejects) |

- **Why fills have two sources:** a taker fill happens inside our own transaction, so
  our receipt shows it. A maker fill happens later, in someone else's transaction, so
  we learn of it from market data. Nothing polls for fills separately.
- **Maker fills arrive later than receipts.** The stream waits until blocks are final,
  while a receipt arrives as soon as its block executes. Simulation also takes fills
  from market data, so live and simulation share a fill source.
- **All waiting events are applied before the Actors run.** The main thread collects
  them after every packet and command, and before each wait. If one receipt both
  accepts and fills an order, no Actor tries to cancel it in between (see
  [What Actors See](../concepts/order-management.md#what-actors-see)).

### Actions In Flight

Many requests can be waiting for answers at once, for different orders and on both
sides. For a single order (see [Order Management](../concepts/order-management.md)):

- **It can be cancelled only once its receipt arrives,** because KURU2 cancels name
  the venue's order ID. Until then Actors see `can_cancel_pending_submit = false` and
  leave the order (`PendingSubmit`) alone. Many other venues can
  [cancel before the ack](../concepts/order-management.md#one-cancel-in-flight).
- **Only one cancel at a time.** An order whose cancel is waiting for an answer is
  not cancelled again.
- **A Quoter in `modify` mode must be post-only,** because its modify goes out as one
  `replaceBySlotPacked`. Startup refuses any other on KURU2.
- **The Quoter's `price_change_mode` decides what goes first** on each side (see
  [Actors](../concepts/actors/README.md)). In `submit_then_cancel`, it waits for the
  new order's receipt before cancelling the old one, so both rest until that cancel
  lands.

### Cancel Guard

A cancel for an order that is already gone wastes a transaction. On-chain order-book
venues therefore check each cancel against a local list of our orders on the book:

- **An order joins the list** when its submit is accepted, or when market data shows
  it. The receipt normally arrives before the order appears in market data, so
  adding it on acceptance lets a cancel go out straight away.
- **It leaves the list** when order-level market data shows nothing of it remains,
  whether it was filled, canceled or removed.
- **If an order is not on the list,** the cancel is not sent. The order is marked
  `Expired`, so the strategy stops trying.
- **Book snapshots never change the list.** Market data is behind receipts, so a
  snapshot can be older than an order a receipt has just confirmed. Removing that
  order would block its cancel and leave it on the chain.

An order can still fill after the check. Its cancel then fails, and the
`CancelRejected` is written to the post-trade responses. If the order manager already
knows the order filled, that late reject does nothing else: it wakes no Actor, does
not reopen the order, and does not count as a cancel failure.

### Rejects

A submit is `Rejected` when:

- it is a post-only order that would cross (`post-only order would cross`),
  usually because our copy of the book was behind the chain;
- its transaction reverts. Monte finds out why with
  `debug_traceTransaction` and decodes Kuru's error. Otherwise the reason is the
  tracer's own error, such as `out of gas`;
- the call succeeds but has no result for that order.

A cancel is `CancelRejected` when:

- the order had already left the book, usually because it filled first
  (`order already filled`);
- its packed call reverts (`atomic cancel/replace batch reverted`).

Finding the reason takes up to 2 s, and delays the reject by as long. If it fails,
the reason stays `transaction reverted`.

Some orders are refused before they reach the chain:

| Cause | Reported as |
| --- | --- |
| Breaks a market rule: price, size or minimum value | A local check |
| No free slot | `NoFreeSlot` |
| The send never reached the chain | `NotSent` |

Each of these counts toward the submit reject policy
([Order Management](../concepts/order-management.md#rejects)). Breaking an execution
limit, or a send that cannot be made at all, is fatal; see
[Fatal Errors](#fatal-errors).

## Risk And Shutdown Behavior

A strategy is always in one mode, which decides what its Actors may do. **PnL** is
profit and loss, and the **PnL mark** is the price used to value the position:

| Mode | Behavior |
| --- | --- |
| `Normal` | Actors place, cancel, and update orders normally. |
| `ReducePosition` | New orders only if they reduce position. Cancels allowed. Moves to `Stopped` once flat (zero position) with no open orders. |
| `NormalPaused` | Entered from `Normal` when the PnL mark is invalid. Cancels only. |
| `ReducePositionPaused` | Entered from `ReducePosition` when the PnL mark is invalid. Cancels only. |
| `NormalOutsideTradingHours` | Entered from `Normal` or `NormalPaused` outside the strategy's trading hours. Cancels only. |
| `ReducePositionOutsideTradingHours` | Entered from `ReducePosition` or `ReducePositionPaused` outside the strategy's trading hours. Cancels only. |
| `Stopped` | Cancels only. An operator can change the underlying mode but cannot clear an external hold. |

- In the cancel-only modes, Quoters cancel their resting orders.
- **Drawdown** is how far PnL has fallen from its peak (the **high-water mark**).
  Reaching `drawdown_reduce` moves to `ReducePosition`, and `drawdown_shutdown` to
  `Stopped`.
- An invalid PnL mark pauses the active mode until the mark has been valid again for
  the configured delay. Without a valid price for what we hold, we cannot tell how
  much we have lost.
- Outside the strategy's `trading_hours`, if it has them, the active mode
  becomes its outside-trading-hours mode until they open.

### Submit Rejects

Without a limit, a strategy whose order is refused could send the same order again at
once, over and over. Each reject therefore counts toward these limits before the
order's Actor sees it:

| Rejects | Within | Effect |
| --- | --- | --- |
| 1 | — | The identical order (Actor, instrument, side, order type, price, quantity) is blocked for 5 s. If it was a modify, the side's resting order is canceled |
| 3 for one Actor, instrument and side | 10 s | That side is blocked for 30 s. Quoters cancel out-of-date orders on it, and quote again when the block ends |
| 6 for one Actor and instrument, not counting expected rejects | 10 s | The strategy moves to `Stopped` |
| A run of one kind on one Actor's side, with no submit accepted there in between: 3 local checks, 50 expected, 25 unexpected, or 10 with an unknown outcome | — | The strategy moves to `Stopped` |

- **Expected rejects** are part of normal quoting, such as `PostOnlyWouldCross` or
  `BatchRolledBack`. They count toward the two blocks and their own run of 50, but
  not the 6 in 10 s. [Rejects](../concepts/order-management.md#rejects) lists each
  kind.
- **Also counted:** each submit in a packed call that reverted, and the new order of a
  rejected modify. The same blocks hold back a matching modify.
- **Counted toward the blocks only:** a submit refused while the venue is
  reconnecting (`reconnecting`). It never stops the strategy.
- **Not counted:** a modify of an order that had already left the book
  (`replaced order already left the book`), and a venue's rate limit
  (`rate_limited`), which [Rate Limits](#rate-limits) handles.
- **When a side's block ends,** every Actor runs again (trigger
  `submit_reject_cooldown`). Otherwise the side could stay without quotes until the
  market next moved.
- **After a stop, the process keeps running** and cancels its orders, until an
  operator sets a mode.

### Cancel Rejects

An order we cannot cancel is dangerous: it can fill at a price we no longer want. On
every live venue, cancel rejects are counted for each order:

- **3 on the same order:** graceful shutdown.
- **6 on the same order:** stop immediately rather than send more cancels.
- The count clears when the order is cancelled, expires, or is rejected.

These do not count:

| Cancel reject | What happens instead |
| --- | --- |
| The whole batch failed, including the old order of a modify that changed nothing | The order is still resting and can be cancelled again |
| It arrived after the order had already ended | Only logged as a response |
| The order had already filled (`order already filled`) | It waits for its fill. See below |
| The venue's rate limit (`rate_limited`) | See [Rate Limits](#rate-limits) |
| The venue is reconnecting (`reconnecting`) | The cancel is sent again every 250 ms. New orders on that venue wait until the order ends |

**When the order had already filled,** someone traded with it before our cancel
landed. It waits in `PendingFill`, and nothing cancels or modifies it again. On KURU2
the fill comes from market data, which has been up to 16 s behind the receipt. If the
fill has not arrived 60 s after the reject, we missed it and our position is wrong, so
the strategy shuts down gracefully (`fill_unconfirmed`).

LiveViewer's **CxlRej** column counts cancel rejects, except failed batches. **Rej**
counts rejected orders.

### Rate Limits

Venues limit how many requests an account may send. When one refuses a request for
that reason, the strategy waits before sending more, a little longer each time. Each
adapter reports its venue's own codes, such as HTTP 429, as `rate_limited`; the
venue's page lists them.

The limit covers the whole account, so the wait applies to the whole venue: both
sides, and every Actor on it. Submits and cancels wait separately, so cancels can
still go out while submits wait:

| Refused | Effect | Waits |
| --- | --- | --- |
| A submit | No submits to that venue | 1, 2, 4, 8, 16 s |
| A cancel | Cancels are delayed. No submits either, until every order whose cancel was refused has ended | 250 ms, 500 ms, 1, 2, 4 s |

Cancels wait less than submits, because an order we cannot cancel in a fast market is
the bigger risk.

- **One more refusal after the last wait** puts the strategy in `Stopped`. It keeps
  cancelling its orders, with the same cancel delays.
- **Several refusals at once count as one.** A burst of requests is usually refused
  together. A refusal that arrives during a wait answers a request sent before it,
  so it does not make the wait longer.
- **The waits start over** once a venue has refused nothing for twice the last wait.
- **While submits wait, orders at old prices are canceled.** A Quoter that would have
  moved an order cancels it instead, and any modify becomes a cancel of its side.
- **No cancel is lost.** One that was refused, or dropped during the delay, is sent
  again when the delay ends, whether or not an Actor still asks for it.
- **When a wait ends,** every Actor runs again (trigger `rate_limit_backoff`), so
  quoting resumes even if the market is quiet.

### Fatal Errors

After these, the strategy can no longer trust its view of its orders, or can no longer
send them. The first one starts a graceful shutdown:

- an error sending to the blockchain node (RPC) other than a timeout, including nonce
  errors;
- a transaction still unconfirmed 30 s after its send, or, while the account
  has not used its nonce, 5.5 minutes after;
- a send refused because 256 are already in flight;
- a full venue command queue;
- a failed local order check: non-positive price or quantity, the
  `runtime.json` order guardrails, or a price or size too large for the
  contract call;
- an order event the order manager cannot apply;
- a failed control command;
- a venue thread reporting that it has failed (the execution health channel).

SIGINT, SIGTERM, a NATS read error, and a panic in the live loop also shut
down gracefully.

### Graceful Shutdown

1. The strategy moves to `Stopped`.
2. It asks to cancel every open order the venue can cancel. Where cancels need the
   venue's order ID, an order must be acknowledged first.
3. Every `250ms` it reads the venue's answers and asks again, so an order
   acknowledged during shutdown is cancelled too. It does not read market data. This
   ends when no orders are open or the grace runs out.
4. The venue's own **sweep** runs last, even if the cancels failed or panicked. It
   cancels what is left in the market. Orders still open after it stay on the book.

More detail:

- The grace is `shutdown_grace_secs`, `10s` by default. These differ:

  | Venue | Grace |
  | --- | --- |
  | [Crystal](../venues/order-entry/crystal.md), [UNIV3](../venues/order-entry/univ3.md), [UNIV4](../venues/order-entry/univ4.md) | `30s` by default, as long as a transaction can go unconfirmed |
  | [Phoenix](../venues/order-entry/phoenix.md) | `20s` by default |
  | [Ondo Perps](../venues/order-entry/ondo.md) | `15s`, fixed |
  | [KURU2](../venues/order-entry/kuru2.md) | `5s`, fixed |

- A failed round of cancels does not end shutdown; the first error is reported at the
  end. Step 3 ends at once if the venue reports itself unhealthy.
- A KURU2 fill that does not fit its order stops the run, but the cancels still go
  out. The shutdown summary names the fill under `rejected_fills`.
- A new process does not learn about orders from an earlier run, so every live
  venue cancels them at startup
  ([Orders Resting At Startup](../operations/live-strategies.md#orders-resting-at-startup)).

### Independent trading holds

An application that embeds Monte may have several reasons to pause trading, such as a
bad feed or its own circuit breaker. A **hold** pauses trading for one reason, and
trading resumes only when every hold is lifted. Register a key for each reason once,
then use it on the same runner:

```rust
let feed = runner.engine.strategy.register_hold("feed");
let breaker = runner.engine.strategy.register_hold("breaker");
runner.hold(feed, t1)?;
runner.hold(breaker, t2)?;
runner.lift(feed, t3)?;     // The breaker still prevents trading.
runner.lift(breaker, t4)?;  // Re-evaluate with current risk and feed checks.
```

`hold` and `lift` read the runner's own market data. Runners using shared
market data should call `hold_with_context` and `lift_with_context` with
the current fair values, books and feeds from the same shared snapshot.
This lets the final release evaluate the strategy immediately, even when
the runner's own books have never been seeded.

Keys are independent even when names match. Holding or lifting the same key
twice is idempotent. The first hold runs a cancellation cycle immediately;
fills and acknowledgements still reach Actors, but their intents are ignored.
If sending fails, the hold stays active and subsequent cycles retry eligible
cancels. The first hold and last release return a cycle; other changes return
`None`.

Use `StrategyRuntime::effective_mode()` for trading permissions. It reports
`Stopped` during a hold, as do live status and replay records. Live status
also lists `active_holds` while held. Native risk checks keep updating
`state.mode` independently. Holds are local to the runtime; reapply any
outstanding restrictions before starting a new session.

## Post-Trade Records

- Post-trade output is runtime data, not strategy definition. The strategy
  process writes `<session>-post_trade.jsonl`, `<session>-actions.csv`,
  `<session>-responses.csv`, and `<session>-fills.csv` under `--output-dir`
  (default `/data/post_trade/<name>`); `runtime.json` sets only the writer's
  `async_queue_capacity`.
- The writer is off-thread, so a slow or broken disk shows up in counters
  instead of stalling the strategy loop. The main status line includes
  `post_trade_enqueued`, `post_trade_dropped_full`,
  `post_trade_dropped_disconnected`, and `post_trade_write_errors`.

## Envelope Timing

An **envelope** is one market data message from NATS. If the main thread takes too
long over one, the next waits and the strategy acts on old prices. The live and
shadow-live loops therefore time every envelope, and the status line reports three
measurements. Each covers the time since the previous status line:

| Measurement | From | To | Names start with |
| --- | --- | --- | --- |
| **Envelope time** | Reading an envelope from NATS | Finishing everything it set off: parsing, decisions and venue work | `envelope` |
| **Busy time** | A read returning, with a message or on a timeout | The next read starting | `busy_` |
| **Delivery** | The recorder publishing the envelope (`published_ts_ns`) | The loop reading it | `delivery_` |

The names, where p50, p90 and p99 are the median, 90th and 99th percentiles in
microseconds:

| Measurement | Count | Percentiles and maximum | Other |
| --- | --- | --- | --- |
| Envelope time | `envelopes_timed` | `envelope_p50_us`, `envelope_p90_us`, `envelope_p99_us`, `envelope_max_us` | `envelope_max_instrument`, `envelopes_over_1ms`, `envelopes_over_10ms` |
| Busy time | `busy_timed` | `busy_p50_us`, `busy_p90_us`, `busy_p99_us`, `busy_max_us` | `busy_max_cause`, `busy_over_1ms`, `busy_over_10ms` |
| Delivery | `delivery_timed` | `delivery_p50_us`, `delivery_p90_us`, `delivery_p99_us`, `delivery_max_us` | |

- **To find what is causing a backlog,** look for a high `envelope_max_us` or
  `envelopes_over_10ms`. An envelope that takes longer than the gap to the next one
  makes the next one wait.
- **Busy time includes everything that keeps the next message waiting:** the envelope
  itself, the status line, operator commands, venue events and the decisions their
  fills set off, and clock events.
- **`busy_max_cause`** says what the longest stretch was:
  - the envelope's instrument;
  - `heartbeat`, `bad_envelope` or `timeout`;
  - `venue`: the wait ended for a venue event;
  - `direct_connection`: a connection to a recorder came, went, or lost messages.

  `+clock` is added when a clock event ran in the stretch.
- **Delivery covers** the trip through NATS, the loop waking, and any wait behind the
  envelope before. It compares two clocks, so trust it only when the recorder runs on
  the strategy's host. Feeds
  [read straight from a recorder](../operations/live-strategies.md#reading-a-recorder-directly)
  are counted apart, under the same names starting with `direct_delivery_`.
- **Percentiles are approximate:** at most 12.5% above the true value, and never above
  the window's maximum. Heartbeats and envelopes that fail to parse are not timed as
  envelopes.
- An action's `decision_ts` exists only for envelopes that led to an action. These
  measurements cover all of them.
- The per-order times behind these, from the venue's update to the applied
  response:
  [Latency Timestamps](../core-workflow/post-trade-analysis.md#latency-timestamps).

## Operational Assumptions

- The strategy process does not authenticate control requests itself; who
  may publish to a control subject is the NATS server's per-user permissions
  (see [NATS Server](../operations/nats-server.md)).
- The UI is an operator surface, not the source of truth. The strategy process
  owns mode, drawdown parameters, high-water mark, active orders, and telemetry
  sequence.
- Status is stale if none has arrived within the UI's configured heartbeat
  window.
- The recorders and NATS are external dependencies. If the live stream stops,
  the strategy process stays alive, and once a feed has been silent for 30 s
  (90 s on chain) it is stale and every open order is cancelled (see
  [Silent feeds](feed-validity.md#silent-feeds)).
- Change strategy behavior by regenerating and redeploying `strategy.json`,
  not by editing live runtime state.
