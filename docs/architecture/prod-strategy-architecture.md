# Prod Strategy Architecture

- **A live strategy is one long-running process** (`monte_bot --live`): it
  reads the live stream from NATS, runs the same Engine, Signals, and Actors
  as simulation, and sends orders through a venue adapter: one per venue,
  each trading one instrument, when a strategy trades several.
- **One main thread owns all strategy state.** Signing, sends, receipts, disk,
  and telemetry run on worker threads behind bounded queues, and controls,
  acks, and fills reach the main thread in order with market data.
- **It loads in `Stopped` by default.** After that, only an operator command
  or a risk rule changes the mode: drawdown limits move it to
  `ReducePosition` or `Stopped`, `ReducePosition` moves to `Stopped` once
  flat, and an invalid PnL mark pauses it.
- **Submit rejects never end the process.** They block the identical order,
  then a side, then stop the strategy, which keeps running until an operator
  sets a mode.
- **Three cancel rejects on one order, or a fatal error, shut down
  gracefully:** the strategy stops, cancels every open order it can, and polls
  for up to the venue's grace; orders still open stay on the book. Six cancel
  rejects stop it at once.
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

- **Deterministic market-data processing**: live packets go through the same
  ordering boundary as replay, so live stays close to simulation.
- **No blocking I/O on the strategy loop**: signing, sends, receipts, disk, and
  telemetry run on other threads behind bounded queues.
- **Explicit operator intervention**: the process starts `Stopped` by default
  (unless `--initial-strategy-mode` says otherwise), and after that only an
  operator command (or a risk rule) changes its mode.

## Artifacts

Production artifacts belong in the owning team's repo, not this one; see
[Tracking Production Strategies](../operations/strategy-repo.md).

| Artifact | Contents | Notes |
| --- | --- | --- |
| `strategy.json` | Behavior only: feeds, signals, actors, PnL mark, drawdown defaults. | Shared by simulation, shadow live, and live. Its canonical JSON hash is the strategy identity across runs. |
| `runtime.json` | Venue wiring (`venue`, or `venues` for several), strategy id, tick size, runtime limits and order guardrails, and `onchain_blocks`: whether on-chain feeds follow `finalized` blocks (the default) or `proposed` ones. | Does not embed the strategy and must not contain `strategy_path`. Output files go to `monte_bot --output-dir`, not here. |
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

Before waiting for the next message, the main loop also drains pending control
commands and venue events. Operator commands, acks, and fills are thus
serialized with strategy state changes rather than mutating state from another
thread.

- **Venue events wake the loop.** Every venue thread that queues an ack, fill,
  timing, or failure for the loop wakes it (`monte_execution::live_wake`,
  an eventfd the loop waits on beside the NATS socket, or a flag it checks
  while busy polling). So an answer is applied as soon as the venue has it,
  not when the next market data message arrives.
- **Controls still wait for the next pass**, at most 100 ms while the feed is
  quiet.

Book seeding for order-by-order feeds:

- Each feed is seeded from the first book snapshot its recorder publishes, then
  follows incremental updates.
- Later once-a-minute book snapshots are dropped, not used to resync; a missed
  message holds the feed invalid instead (see
  [Gapped](feed-validity.md#gapped)). The exception is the first book
  snapshot after the feed's publisher session changes, which re-seeds it.
- Venue snapshots are applied on level feeds (for example, Hyperliquid sends
  every book update as a venue snapshot, as does Binance when configured with
  `BINANCE_BOOK_STREAM=partial`). On a seeded order-by-order feed a venue
  snapshot is dropped and reported once per feed (see
  [Not yet seeded](feed-validity.md#not-yet-seeded)). A recorder's book snapshot is marked by its
  source event type, the venue's `OrderBookSnapshot`.

## Threading Model

| Worker | Responsibility | Cadence |
| --- | --- | --- |
| Main thread | Market data, signals, actors, controls, and venue events. | Each bus message, and each venue event as it is queued; wakes after 100 ms of silence to take controls and check feed holds and shutdown. |
| Post-trade writer | Write JSONL and CSV records. | Each queued record. |
| Status publisher | Serialize and publish telemetry; append the strategy log file. | Each queued message: a status at most every 250 ms unless forced, and a log batch per runtime step. While disconnected, each message tries one reconnect; on failure the message is dropped and the thread pauses 500 ms. |
| Control listener | Forward operator commands to the main thread. | Each command. On a dropped connection, retries every 1 s until reconnected. |
| Kuru signer | KURU2 with `order_entry` `direct`: assign nonces and sign. | Each order request. |
| KURU2 Relay workers (`kuru2-relay-<n>`) | KURU2 through Kuru Relay, one per trading key: take the next call from a shared queue, sign it as that key's intent, submit it, hand the `BROADCAST` hash to the receipt poller, and wait for its receipt before taking another (see [Kuru Relay order entry](kuru-relay.md)). | Each order request; checks every 5 s while idle and between orders once 5 s has passed, renewing the Relay token 2 min before expiry and reopening its socket. |
| Send workers | On-chain venues: send transactions concurrently and decode synchronous receipts. | One per transaction, alive at most 22 s (send, one resend, slack). At most 256 at once; a refusal at that ceiling is a fatal execution error. |
| Receipt poller | KURU2: resolve sends that returned no receipt, and every Relay broadcast. | Every 15 ms for the first 300 ms after a send is tracked, then every 50 ms while unresolved; gives up after 30 s, or for a direct send whose nonce is still unused, after up to 5.5 min. |
| Order-entry worker (`<venue>-oe`) | Every venue except KURU2: run the venue's order-entry client, so the main thread only enqueues requests and drains events. Websocket and REST venues send queued requests over their session and keep it alive. On EVM venues (Crystal, UNIV3, UNIV4) it signs here and polls the chain for the account's order events. Market data does not pass through it. [Order Entry](../venues/order-entry/README.md#comparison) names each venue's worker and transport. | Each request. EVM venues also poll every 250 ms, at once after a send or a read's answer, and every 25 ms while behind. |
| Chain reader (`<venue>-reads`) | Crystal, UNIV3 and UNIV4: makes the order-entry worker's polling reads (head, block headers, logs, receipts), so a request never waits behind a poll's round trips to the node. A poll runs until its first read not yet answered, then again with each answer. | Each read a poll asks for. |
| Gas-price worker | On-chain venues: refresh the cached gas price, unless both fees are fixed. | 1 s between fetches. |
| Wallet balances | With a signing key: read the strategy wallet's balances for telemetry. | 30 s between reads. |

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

The general decision: transaction submission and receipt handling are
separated from the strategy loop. This section describes the KURU2 path, whose
components keep the Kuru names (`KuruAsyncExecutionClient` and the like).
Crystal, UNIV3 and UNIV4 send and allocate nonces the same way, through the
shared `evm::sync_send`, but sign on their order-entry thread (`evm::transport`
and `evm::live`). Other venues work differently: see each venue's page in
[Order Entry](../venues/order-entry/README.md).

### Sending

- The strategy loop puts each order request on a bounded command queue and
  does not wait for signing, submission, or receipts.
- One signer thread assigns nonces and signs in queue order, then gives each
  transaction its own thread for one `eth_sendRawTransactionSync` call, which
  returns the receipt once the transaction's block executes. Up to 256 sends
  run concurrently.
- Because nonces follow request order, transactions execute on chain in the
  order the strategy issued them, even though the sends race to the node.
- A send with no answer is resent once and falls back to receipt polling. No
  receipt within 30 s: the transaction is reported unconfirmed and the strategy
  stops, so a dead RPC endpoint surfaces instead of leaving orders pending.
  Unless the account has not used the send's nonce yet (read from the chain):
  then it can still land, for example once a base fee that rose above its max
  fee falls back, so it is polled on for up to 5 more minutes. Stopping then
  would leave the order it places untracked when it lands.
- Any other send error, including a nonce error, stops the strategy. So does a
  send refused at the 256 ceiling, which means sends have stopped completing.
  Since sends are concurrent, transactions signed after the failed one can still
  land during shutdown.
- `send_done_ts` is the receipt time. What each venue records for its
  sends and receipts:
  [Latency Timestamps](../core-workflow/post-trade-analysis.md#latency-timestamps).

### Nonces

- The signer fetches the account's pending nonce once and counts locally.
- A rejected send leaves its nonce unused while later sends are live at higher
  nonces. The signer reuses that nonce for its next send instead of asking the
  node: the node would report the unused nonce as next pending, so a refetch
  would hand out the live nonces again and one transaction of each colliding
  pair would be dropped with no event.
- Only a nonce error (the chain disagrees with the whole sequence) triggers a
  refetch, after waiting up to 22 s for in-flight sends to finish.
- The signer keeps running after fatal errors so shutdown cancels can be sent.

### Batched Replacements

- When a cycle replaces orders on one side, that side's cancels and post-only
  limit orders go out as one `replaceBySlotPacked`: a replaced order's new
  order takes its slot in the same op (see
  [Kuru2 Live](../venues/order-entry/kuru2.md#orders)).
- A leg that cannot apply does not revert the call: a cancel of an order
  already off the book is rejected with `order already filled`, and a
  post-only order (a maker-only limit order that must rest rather than match
  immediately) whose price would cross the opposite side is rejected with
  `post-only order would cross` — an expected race whenever the on-chain book
  moves ahead of the strategy's local view.
- If the call reverts anyway, every leg is rejected and the old quote stays
  live. The strategy retries rolled-back cancels independently and holds new
  limit quotes on that side until the old orders are cancelled, filled, or
  expired.
- Cancel-only cycles, such as shutdown, are not batched.

### Gas

- Each call carries a fixed gas limit: a packed call sizes its own from its
  number of orders, and an IOC (Immediate-or-Cancel, an aggressive order that
  fills immediately and cancels any unfilled remainder) has its own. Through
  Kuru Relay, Relay pays.
  Per-venue values are in the
  [venue table](../venues/order-entry/README.md#comparison).
- There is no per-action gas estimate: this avoids an RPC round trip per order
  and gives a predictable bound for submission.
- The strategy config selects post-only behavior and the price-change mode;
  the venue adapter converts order intents into chain calls.

### Order Events

| Event | Source |
| --- | --- |
| `Accepted` | The receipt's live book record for the order's op, which carries the Kuru order id used as the venue order id. An order that does not rest, such as an IOC, uses its transaction hash. |
| Taker fill | Trade records in the receipt: IOC orders, or a limit order that crosses on arrival. |
| Passive (maker) fill | `KURU2` trade updates on the live stream, matched to open orders by maker order id. |
| `Expired` | An IOC's unfilled remainder, from its receipt, or a cancel suppressed by the [cancel guard](#cancel-guard). |
| `CancelAccepted` | The receipt shows the order left the book in that transaction. |
| `Rejected`, `CancelRejected` | A reverted receipt. See [Rejects](#rejects). |

- Taker fills come from the transaction receipt because an aggressive order
  matches inside our own transaction, whereas a passive (maker) order rests on
  the book until someone else's later transaction hits it, so maker fills come
  from the live market-data stream. There is no separate fill polling. The live
  stream follows finalized blocks, so a maker fill arrives about one finality
  lag after it executes, while receipts arrive at execution. Simulation fills
  are also driven by market data, so live and simulation share a fill source.
- Receipt events reach the main thread over a channel, drained without
  blocking after every packet and control command and before each wait.
  Everything one drain takes is applied before the Actors run once, so an
  order a receipt both acknowledges and fills is never cancelled as if it
  still rested (see
  [What Actors See](../concepts/order-management.md#what-actors-see)).

### Actions In Flight

Many actions can be in flight at once, across orders and sides. For one order
(see [Order Management](../concepts/order-management.md)):

- KURU2 cancels by venue order id, so an order cannot be cancelled until its
  submit receipt arrives. Actors see `can_cancel_pending_submit = false` and
  leave `PendingSubmit` orders alone. Other venues can
  [cancel before the ack](../concepts/order-management.md#one-cancel-in-flight).
- An order with a cancel in flight is not cancelled again.
- A post-only Quoter's modify goes out as one in-place `replaceBySlotPacked`, so
  startup takes a `modify` Quoter on KURU2 only when it is post-only.
- The Quoter's `price_change_mode` sets the per-side sequence (see
  [Actors](../concepts/actors/README.md)). In `submit_then_cancel`, a side waits for
  its replacement's receipt before cancelling the stale quote, so both rest
  until that cancel lands.

### Cancel Guard

On-chain order-book venues check each cancel locally before sending it:

- The runtime keeps a set of venue order ids from submit acknowledgements and
  order-level market data. If the id is no longer in the set, the on-chain
  cancel is suppressed and an `Expired` event is emitted so local state stops
  trying to cancel it.
- The set is optimistic on submit: an accepted submit adds its venue order id
  immediately. The receipt normally beats the order into finalized market data,
  so this is what lets an immediate post-ack cancel go out.
- Order-level market data removes the id when remaining size reaches zero
  (fill, cancel, or other removal).
- Book snapshots never change the set: market data lags receipts, so a book
  snapshot can predate an order a receipt already confirmed, and dropping it
  would expire the cancel locally and leave the order resting on chain.
- The guard is separate from venue responses. If a sent cancel reverts because
  the order filled first, the `CancelRejected` is still written to post-trade
  responses for auditability. If the order manager has already marked the
  order filled, that stale reject does not wake Actors, revive the order, or
  count as a surprising cancel failure.

### Rejects

A submit is `Rejected` when:

- it is a post-only order that would cross (`post-only order would cross`),
  usually because the local book was behind the chain;
- its transaction reverts. The reason is decoded with
  `debug_traceTransaction` against Kuru's errors, or is the tracer's own error
  such as `out of gas`;
- the call succeeds without a result for its op.

A cancel is `CancelRejected` when:

- the order had already left the book, usually because a fill landed first
  (`order already filled`);
- its packed call reverts (`atomic cancel/replace batch reverted`).

Revert tracing is bounded at 2 s and delays the reject by up to that long; if
it fails, the reason stays `transaction reverted`. An order refused before
the chain, for breaking a market rule (price, size, minimum value) or for
want of a free slot, is rejected as a local check or as `NoFreeSlot`; a send
that never reached the chain is `NotSent`. Each counts toward the submit
reject policy's runs ([Order Management](../concepts/order-management.md#rejects)).
Execution limits, and sends that cannot be made at all, are fatal; see
[Fatal Errors](#fatal-errors).

## Risk And Shutdown Behavior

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
- Drawdown compares current PnL to the high-water mark: `drawdown_reduce`
  moves to `ReducePosition`, `drawdown_shutdown` to `Stopped`.
- An invalid PnL mark pauses the active mode until the mark is valid again for
  the configured delay, because drawdown limits cannot be trusted when held
  inventory has no valid reference price.
- Outside the strategy's `trading_hours`, if it has them, the active mode
  becomes its outside-trading-hours mode until they open.

### Submit Rejects

Applied submit rejects feed this policy before the rejected order's Actor sees
the event, so a bad quote or venue constraint cannot cause a tight
reject/resubmit loop:

| Rejects | Within | Effect |
| --- | --- | --- |
| 1 | — | The identical intent (actor, instrument, side, order type, price, quantity) is blocked for 5 s; a held modify cancels the side's resting order. |
| 3 for one actor, instrument, and side | 10 s | Submits on that side are blocked for 30 s; Quoters cancel stale resting orders on that side while blocked and re-quote when the block ends. |
| 6 for one actor and instrument, not counting expected rejects | 10 s | The strategy moves to `Stopped`. |
| A run of one kind on one actor's side, with no submit on that side accepted since: 3 local check, 50 expected, 25 unexpected, or 10 unknown outcome | — | The strategy moves to `Stopped`. |

- A submit refused locally during recovery (`reconnecting`) counts toward
  both cooldowns and neither stop threshold.
- The end of a side block runs a cycle that evaluates every Actor (trigger
  `submit_reject_cooldown`), so a quiet book does not leave the side
  unquoted.
- Submit rejects never end the process: after a stop it keeps running and
  cancels its orders until an operator sets a mode.
- Counted: submit legs of a reverted packed call, and the new order of a
  rejected modify. Expected rejects (such as `PostOnlyWouldCross` or
  `BatchRolledBack`) count toward the cooldowns and their own run limit, not
  the 6 in 10 s; see
  [Rejects](../concepts/order-management.md#rejects). The same cooldowns also hold back a matching modify.
- Not counted: a modify of an order that had already left the book
  (`replaced order already left the book`), and a venue's rate limit
  (`rate_limited`), which the [rate-limit backoff](#rate-limits) handles.

### Cancel Rejects

On every live venue, repeated applied cancel rejects on one order are a
safety condition:

- 3 on the same order: graceful shutdown.
- 6 on the same order: stop immediately rather than send more cancels.
- The count clears when the order is cancelled, expires, or is rejected.
- Not counted: batch rollbacks (including the old order of a modify that
  changed nothing), and stale cancel rejects arriving after the order is
  terminal (still logged as responses).
- Not counted: a cancel rejected as `order already filled`. The order was
  picked off (filled by another trader before our cancel landed) and waits in
  `PendingFill` for its fill, which comes from market data and can lag the
  receipt (KURU2's feed has lagged by 16 s); nothing cancels or modifies it
  again meanwhile. If it is still waiting 60 s after the reject, its fill was
  missed and the position is wrong: graceful shutdown (`fill_unconfirmed`).
- Not counted: a cancel refused by the venue's rate limit (`rate_limited`);
  see [Rate Limits](#rate-limits).
- Not counted: a cancel refused while the venue recovers its connection
  (`reconnecting`). It is sent again every 250 ms, and the venue's submits
  stay muted until the order ends.
- LiveViewer's **CxlRej** column counts applied cancel rejects, batch
  rollbacks excepted; **Rej** counts rejected orders.

### Rate Limits

A venue that refuses a request over its rate limit (`rate_limited`) is backed
off. Each adapter maps its venue's own codes to `rate_limited`, such as HTTP
429; they are on the venue's page. The limit is a budget for the whole account,
so a refusal mutes the venue: both sides and every Actor on it, not just the
order's side. Submits and cancels back off separately, so cancels can still go
out while submits wait:

| Refused | Effect | Waits |
| --- | --- | --- |
| A submit | The venue's submits are muted. | 1, 2, 4, 8, 16 s |
| A cancel | The venue's cancels are delayed, and its submits muted until every refused cancel's order has ended. | 250 ms, 500 ms, 1, 2, 4 s |

- One more refusal after the last wait puts the strategy in `Stopped` mode,
  which keeps cancelling its orders through the same cancel delays.
- A refusal that arrives while its kind is already waiting answers a request
  sent before the wait began (a burst is refused in one go), so it does not
  count. A venue that refuses nothing for twice the last wait starts over at
  the first wait.
- While submits are muted, a Quoter cancels an order it would reprice rather
  than leave it at a price the strategy moved away from, and the engine turns
  any modify into a cancel of its side. A refused cancel, and any cancel
  dropped while cancels are delayed, is sent again when the delay ends,
  whether or not an Actor still asks for it.
- The end of each wait runs a cycle that evaluates every Actor (trigger
  `rate_limit_backoff`), so a quiet book does not hold quoting back.
- Cancels are shorter-delayed than submits because an order that cannot be
  cancelled in a fast market is the exposure the backoff exists to limit.

### Fatal Errors

These stop the strategy on first occurrence, through graceful shutdown:

- an RPC send error other than a timeout, including nonce errors;
- a transaction still unconfirmed 30 s after its send, or, while the account
  has not used its nonce, 5.5 minutes after;
- a send refused because 256 are already in flight;
- a full venue command queue;
- a failed local order check: non-positive price or quantity, the
  `runtime.json` order guardrails, or a price or size too large for the
  contract call;
- an order event the order manager cannot apply;
- a failed control command;
- a failure of the execution health channel.

SIGINT, SIGTERM, a NATS read error, and a panic in the live loop also shut
down gracefully.

### Graceful Shutdown

- Sets the strategy to `Stopped` and requests cancels for every open order the
  venue can cancel. Where cancels need the venue's order ID, an order must be
  acknowledged first.
- Polls venue events every `250ms` for up to the venue's shutdown grace,
  repeating the cancels each time, so orders whose submit receipts arrive
  during shutdown are cancelled too. It does not read market data.
- Grace: `shutdown_grace_secs`, `10s` by default. These differ:

  | Venue | Grace |
  | --- | --- |
  | [Crystal](../venues/order-entry/crystal.md), [UNIV3](../venues/order-entry/univ3.md), [UNIV4](../venues/order-entry/univ4.md) | `30s` by default, as long as a transaction can go unconfirmed |
  | [Phoenix](../venues/order-entry/phoenix.md) | `20s` by default |
  | [Ondo Perps](../venues/order-entry/ondo.md) | `15s`, fixed |
  | [KURU2](../venues/order-entry/kuru2.md) | `5s`, fixed |

- A failed round does not end it; the first error is reported at the end.
  It ends at once if the venue reports itself unhealthy.
- Ends when no orders are open or the grace runs out.
- The venue's shutdown sweep then runs even if the cancels failed or
  panicked. Orders still open after it stay on the book.
- A new process does not learn about orders from an earlier run, so every live
  venue cancels them at startup
  ([Orders Resting At Startup](../operations/live-strategies.md#orders-resting-at-startup)).

### Independent trading holds

Applications embedding Monte can register a separate key for each reason to
suspend trading. Register once, then use the key on the same runner:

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

- The live and shadow-live loops time every envelope, from reading it off
  NATS through the parse, the strategy cycles it sets off, and the venue
  work after them. Action records' `decision_ts` covers only envelopes that
  produced an action.
- Each status line reports the envelopes since the previous one, then starts
  a new window: `envelopes_timed`, `envelope_p50_us`, `envelope_p90_us`,
  `envelope_p99_us`, `envelope_max_us` with `envelope_max_instrument`, and
  `envelopes_over_1ms` and `envelopes_over_10ms`.
- Quantiles come from a log-scale histogram: each is at most 12.5% above the
  true value and never above the window's maximum. Heartbeats and envelopes
  that fail to parse are not timed.
- An envelope that takes longer than the gap to the next one makes the next
  wait in the socket, so a high `envelope_max_us` or `envelopes_over_10ms`
  shows where a backlog comes from.
- Busy time covers every stretch the loop spends between reads: from
  a read returning, with a message or on a timeout, until the next read
  starts. Beyond the envelope's own time it holds the status line, control
  commands, venue events and the strategy cycles their fills set off, and
  clock events, all of which keep the next message waiting. Reported as
  `busy_timed`, `busy_p50_us`, `busy_p90_us`, `busy_p99_us`, `busy_max_us`,
  `busy_max_cause`, `busy_over_1ms`, and `busy_over_10ms`. The cause is the
  envelope's instrument, `heartbeat`, `bad_envelope`, `timeout`, `venue`
  (the wait ended for a venue event), or `direct_connection` (a connection to a
  recorder came, went, or lost messages), with `+clock` when a clock event ran in
  the stretch.
- Delivery, from the recorder's publish (the envelope's `published_ts_ns`)
  to the loop's read, is reported the same way: `delivery_timed`,
  `delivery_p50_us`, `delivery_p90_us`, `delivery_p99_us`, and
  `delivery_max_us`. It covers the NATS hop, the loop waking, and any wait
  behind the envelope before. It compares wall clocks, so it holds only when
  the recorder runs on the strategy's host. Feeds
  [read straight from a recorder](../operations/live-strategies.md#reading-a-recorder-directly)
  are counted apart, under the same names starting with `direct_delivery_`.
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
