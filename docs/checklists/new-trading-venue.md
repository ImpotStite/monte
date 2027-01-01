# New Trading Venues

Read [Production Strategy Architecture](../architecture/prod-strategy-architecture.md)
and [Order Management](../concepts/order-management.md) first. The reference
adapters are Hyperliquid (#320, then #411) for an off-chain venue and Crystal
for an on-chain one. For trading terms, see the
[Trading Primer](../trading-primer.md); for Monte's own, the
[Glossary](../glossary.md).

## Design for the core invariants

Think about the adapter as a whole before working through the details below. Aim
for the simplest design that always keeps these true:

- **Every order is accounted for.** We know whether each order we sent is open,
  filled, canceled or rejected, or we are finding out. Until we know, it counts as
  one that could still fill, and is never sent again.
- **Every fill counts once,** on the right order, so our position matches the
  account's.
- **Cancels get out,** including while submits are slow or rate limited.
- **A stop leaves nothing behind.** Shutdown cancels our open orders, and the next
  startup clears any that remain.
- **The main thread never waits** on the network.

Keep them with as few mechanisms as possible. Simple does not mean skipping a check
on position, cancels or recovery. This applies to anyone writing or reviewing an
adapter, including AI agents.

### Avoid over-engineering

- **Look at other adapters first.** Before adding a mechanism, see how two or three
  similar venues solve the problem, and use the shared code: `UntimedRequests`,
  `RecoveryManager` and `live_session`. If you do it differently, say what about the
  venue requires it.
- **Fix shared problems in shared code.** If other venues have the same flaw, do not
  work around it in one adapter. Fix the shared helper in its own PR, or note the
  flaw and move on.
- **A bug you can reproduce is not always worth fixing.** A fake server can produce
  any order of events. Ask what has to go wrong at once, how likely that is on the
  live venue, and what happens if it does. Then decide by the consequence:

  | If it happens | Do |
  | --- | --- |
  | We trade on a wrong position, orders rest unnoticed, or cancels are blocked | Handle it, even if it is rare, with the simplest fix that works. That can be to reconnect or stop |
  | It is rare, and already ends in recovery or a clean stop | Usually leave it |
  | Only latency records or logs are wrong | Add no state to the adapter for it |

- **Let recovery do its job.** For a rare case, reconnecting and checking orders,
  fills and position is often cheaper than new state that avoids a reconnect. But
  recovery refuses new requests, including cancels, so normal trading must not
  trigger it.
- **Prefer the smallest fix.** Change a condition or add a timeout before adding a
  struct, map or queue. If the fix is much larger than the problem, reconsider it.
- **When reviewing,** give each finding's likelihood and consequence, and say whether
  `main` already has it. "Real, but not worth fixing" is a valid conclusion.

For example, [#1440](https://github.com/monad-xyz/monte/pull/1440) made Travix send
orders concurrently. After its review, an earlier draft of the fixes that was never
pushed added about 210 lines of production code: a deadline for each order, stored
copies of trades that matched no order, and a ticket system to keep request timings
in order. The final version (commit `59bda1a8`) added about 25, and removed almost as
many:

- one clock for missing fills, which fills on other orders cannot restart;
- a 2-second timeout on each read of trades;
- no reconnect for a trade that is only waiting for its submit's reply.

The stored trades mattered only if 100 or more newer trades arrived before one
submit was answered, and the strategy would most likely have stopped anyway. The
timing problem affected only latency records, and Based and Coinbase match timings
the same way.

The rest of this checklist is there to check the invariants above. Skip an item that
cannot apply to the venue, and say why in the PR description.

## Market data and simulation

- Record the venue first (see [New Market Data Sources](new-market-data-source.md)):
  strategies trade from its live stream, and simulation replays its recordings.
- Make the venue simulatable before trading it live:
  - Add a `SourceExchange` variant and classify it in every method there
    (on-chain, order-by-order, book depth cap, snapshot wait, trades leading
    the book).
  - Give it a queue model in `QueueModel::for_instrument`
    (`crates/simulator/src/simulator/level_queue.rs`): `OrderByOrder` for a book
    keyed by order, or `Levels` for an aggregate book.
  - Never guess a `Levels` model: with the wrong book lead, a trade the book
    showed first counts twice against the queue ahead of our order. Measure from
    recordings how trades are ordered against the book messages that show them,
    and set `images` (whether the venue sends periodic full-book snapshots) and
    `book_lead_ns` from the result. Record it under
    [Enabling another venue](../concepts/simulator-fill-model/level-venue-measurements.md#enabling-another-venue).
  - Add the instrument to
    `accepts_a_simulator_on_an_order_by_order_or_level_venue`, and a Quoter
    fixture whose fills are checked against the recorded trades (#204 is the
    model).
  - Choose the remaining checks from
    [Simulator Invariants](simulator-invariants.md#which-checks-apply).

## Venue rules and configuration

- Add the venue to `monte_core::venue_capabilities` and
  `each_venue_has_its_rules`, with a comment saying how each value was
  established (venue docs, or measured on testnet). A wrong entry makes
  simulation disagree with live without failing anything, and a missing one gets
  `NO_ADAPTER`, which claims client order IDs and modifies. An adapter that sets
  `client_order_ids` must put the ID on every order.
- Add default fees to `default_fee_bps` in `crates/venues/src/fees.rs`: the
  lowest-volume tier, with the source and date. Where fills carry no fee, set
  `fills_report_fees: false`; the adapter then charges configured or default
  fees.
- Verify fees against settled maker and taker fills: whether a zero field is real
  or a deprecated placeholder, any market-specific schedule and its rounding on
  buys and sells, and which asset pays. Reconcile position and cash, including
  when recovery replays a fill.
- Size live orders with the venue's quantity step, minimum quantity, and minimum
  value (notional, `price × quantity`) from `order_rules`. Record the same limits
  in the market definition so `recorded_size_rules` gives them to simulation.
- Test extreme sizes: a quantity step above one, an order exactly at the
  minimum, and an account balance far larger than any order.
- Wire the config through: a `VenueConfig` variant with its `KeyUse`,
  validation, `worker_venue`, `multi_venue`, `venue_position`, `wallet_lock`
  (claim the key, and the account if it differs), `wallet_telemetry`, and
  `wallet_balances`. The compiler finds these matches; check that each is right,
  not just that it compiles.

## Worker

- Run order entry on its own `<venue>-oe` worker thread (`WorkerVenue`). The main
  thread only enqueues requests and drains events; it never blocks on the network.
- Reuse `live_session` (websocket venues), `evm::live` (on-chain venues),
  `UntimedRequests`, and `resting_at_startup`, and move common logic into shared
  helpers rather than copying it.
- At startup, before any order, check the configured instrument and tick against
  the venue's own market data, cancel resting orders through
  `resting_at_startup`, and read the starting position in `venue_position`: from
  the account (perps) or `target_base_quantity` (spot). Refuse to start on an
  order in another market: someone else is trading from the wallet.
- List everything read at startup that can change or expire during a run, such
  as a gas balance, network fee, signing key or epoch, session token, or
  connection time limit. Say how each is refreshed, and test it changing mid-run
  and just before the shutdown cancels.
- On a perpetual, report each funding payment the account settles once with
  `WorkerOutput::funding`, including one that settles while disconnected.
- Record every
  [latency timestamp](../core-workflow/post-trade-analysis.md#latency-timestamps),
  and say what each holds under **Timestamps** on the venue's page. Add a row to
  "These venues differ" there only if none of its transport patterns fits.
  - Time every request (`WorkerOutput::time`), or its action record is never
    written: `send_start_ts` (after signing), `send_done_ts` once the request is
    written, and `receipt_poll_start_ts` when polling receipts. Leave
    `send_done_ts` empty if the client returns only with the response, as
    `reqwest` does: never record the response's time there. Use default timing when
    nothing is sent: a request refused, already covered, or dropped in recovery
    or after a fatal.
  - On every response, set `answer_observed_ts` on receipt, and `venue_ts` to the
    venue's own time whenever it provides one.
  - `UntimedRequests` tracks this for a worker that queues requests. Test it as
    `every_request_is_timed_sent_or_not` does.

## Orders and rejects

- Map every documented order status and error code to what happened to the order
  (accepted, filled, canceled, expired, or rejected) before choosing any
  `RejectReason`. An error is not always a reject: some venues report an IOC that
  found nothing to match as one, and counting it as a reject stops a healthy
  strategy after a few misses. Ask which order types and ordinary market
  conditions produce each code, and list misleading ones on the venue's page.
- Then give each refusal a specific `RejectReason`. Classify local checks (tick,
  size, minimum value) as such, so a strategy repeating them stops quickly.
  `VenueError` is only for refusals nothing else covers.
- Send each supported order type through the worker as `OrderManager` produces it,
  and inspect what reaches the fake venue. For IOC, cover both the Aggressor's IOC
  order type and a limit order with IOC time in force. Test no match and a partial
  fill, and expire what is left, even when the venue reports no match as an HTTP
  error or a reverted transaction.
- Partly fill a resting order, then fill, cancel, and modify the rest. The order
  must stay open until nothing remains: some venues send `FILLED` for a partial
  fill.
- Map venue throttles to `RejectReason::RateLimited`, and apply the venue's
  cooldown alongside the
  [strategy's backoff](../architecture/prod-strategy-architecture.md#rate-limits).
  Check which requests share each quota (account, IP, endpoint, or connection)
  and how batches, retries, startup, and recovery use it. Test that:
  - Each documented throttle code, including errors inside HTTP 200 or WebSocket
    replies, applies backoff and does not count toward stop thresholds.
  - After a throttle such as HTTP 429 with `Retry-After`, no new send on that
    quota starts before the deadline, even one that already reserved capacity or
    was waiting. Replies and fills in flight are still processed.
  - When throttles overlap, the later deadline wins, whichever arrives first.
  - The cooldown and any unexpired usage survive a disconnect or restart.
  - A cancel with its own quota still goes out while submits wait. One sharing the
    throttled quota waits, then is retried if its order is still open, after
    reconciling fills and uncertain placements.

## Recovery and shutdown

- After a reconnect, settle every open order from the venue's order status and
  fill history, or fail. Stop on a fill the strategy did not place, a liquidation
  (forced venue close on low margin), or a position the fills do not explain. On a
  fatal, and on shutdown, cancel any open orders.
- Test recovery against a fake account whose state is independent of worker
  events:
  - Lose a placement reply, replay missed fills, and lose a cancel reply before
    and after the cancel takes effect. No placement is duplicated, each fill
    counts once, late acknowledgments cannot reopen terminal orders, and
    unresolved exposure stays reserved and blocks trading.
  - Lose a modify reply before and after the modify takes effect, with a fill on
    each side of it. Each fill must land on the right order. Include a modify
    that changes only the price, which comparing sizes cannot detect.
  - Disconnect with one placement queued and another sent without a reply. The
    unsent one has no send timestamps, and its refusal does not advance submit
    stop counters. Reconcile the sent one before allowing a replacement.
  - Find an order that ended while disconnected and is past the first page of
    history.
  - Fail a recovery read, or drop the new connection mid-recovery. Test both a
    retry that succeeds after an intervening fill and running out of retries.
    Exercise shutdown while reads fail.
- Add the tests for the venue's recovery policy:
  - **Preserve resting orders** (Extended, Travix), for workers that recover by
    client order ID and refuse cancels locally during recovery: implement
    `Fixture` from `crates/venues/src/recovery_conformance.rs`, register
    `recovery_suite!(YourServer, preserve_resting)`, and run
    `cargo test -p monte-venues --lib recovery_conformance`.
  - **Cancel on reconnect** (Hyperliquid, Lighter): test that the sweep covers the
    intended orders, including pending cancels, which can succeed without a
    separate send. Check fills during cancellation, and confirm settlement before
    resuming.
  - **On-chain recovery:** test the evidence needed for finality. On KURU2 Relay,
    an empty slot does not settle a placement while its signed intent can still
    land.
  - Keep protocol-specific checks, such as cancellation timer refreshes, in the
    venue's tests, and shared scenarios in the suite.
- If the worker renews a private stream, deliver one fill only on the old
  connection during the handoff and another on both. Each must count once.
  Interrupt the handoff, and require reconciliation before trading resumes if
  continuous coverage cannot be established.

## Speed

- If the venue offers several ways to send orders (websocket or REST, batch or
  single, direct or relayed), benchmark them and document the results and choice
  on its page.
- Do not allow only one request in flight (sent, with no reply yet). It makes
  every request wait for the replies to all those ahead of it. With a 100 ms
  reply time, the worker sends at most 10 requests a second, and the fifth in a
  burst leaves 400 ms late. That hurts in several ways:
  - **Late cancels and modifies:** when the market moves, a resting order's price
    is out of date. Until its cancel gets through, faster traders can fill it at
    a loss to us.
  - **Late submits:**
    - An Aggressor, which trades against orders already on the book, finds that
      the one it wanted is gone.
    - A [hedge](../trading-primer.md#7-quant-jargon-cheat-sheet), which offsets a
      position's risk, leaves that risk open for longer.
    - A new quote joins the back of the line. Most venues fill orders at one price
      in arrival order, so it fills later or not at all.
  - **Incomplete quotes:** a Quoter usually wants a bid and an ask resting
    together, often at several prices. Sent one by one, some are missing in the
    meantime. With only a bid resting, it can buy but not sell.
  - **Stalls:** one slow or lost reply holds up every other order until it arrives
    or times out.

  To avoid it:
  - Send requests for different orders concurrently, up to a documented limit
    (Hyperliquid allows 64). Batching helps, but one batch at a time still makes
    the next request wait.
  - [Nonces](../glossary.md#orders) are not a reason to wait for replies.
    Assign them locally and send in order, as Lighter does, or use several keys,
    as KURU2 Relay does.
  - Keep only the ordering that correctness needs, and only between the requests
    that need it, such as a cancel that must follow its own order's placement.
  - Test it: hold one submit's reply in the fake venue, and check that another
    order's submit and cancel still go out. Then return replies out of order.
  - If the venue itself forces one at a time, send waiting cancels before waiting
    submits, and put the evidence and the measured delay on the venue's page and
    in the PR description. Simpler code is not a sufficient reason.
- Keep the hot path allocation-lean, and profile it before opening a PR:
  - **Prepare, encode, and sign:** measure wall-clock (`us/op`) and callgrind
    (`Ir`) for submit, cancel, and modify. Do not recompute EIP-712 domain
    separators or keys per order, build `serde_json::Value` trees instead of typed
    `Serialize` structs, re-parse config, hex, or decimals, or fetch a nonce, gas,
    or metadata over the network.
  - **Parse responses and fills:** use typed `Deserialize` structs, not
    `serde_json::Value`, and keep HTTP, TLS, and websocket connections open.
  - **Live or testnet:** report p50/p99 for each hop from `decision_ts` to
    `answer_observed_ts` (see
    [Live tick-to-trade](performance-optimization.md#live-tick-to-trade)).
  - **Simulation:** if the venue adds its own simulator or fill-model code,
    [profile](../core-workflow/profiling.md) `strategy_simulation` with callgrind
    and `--profile`.

## Testing and documentation

- Test against a fake venue in the venue's crate: replies, rejects, fills,
  recovery, and the startup and shutdown cancels. Check signing byte for byte
  against the venue's reference SDK.
- Make the fake as strict as the venue, or it only confirms our assumptions. Use
  captured replies, noting their source and date, and refuse any request the venue
  would. Send raw replies and stream frames through the live decoder, including
  startup replies, unsolicited account events, and fields whose shape or spelling
  differs between message types or between REST and the stream.
- Observe the replies to routine outcomes: an IOC (and a fill-or-kill order, if
  supported) that misses, a post-only order that would cross, and a cancel of an
  order that already filled. Use testnet, a minimum-size order, or the venue's
  transaction simulation; docs and contract code list the codes, but not always
  when each is sent.
- Add a strategy simulation fixture on the venue's recorded data.
- Before calling it done, check on testnet or with minimum size: fills and
  position, reject texts, startup and shutdown cancels, and recovery after a
  disconnect.
- Add `docs/venues/order-entry/<venue>.md` using the
  [Order Entry Page Standard](order-entry-page-standard.md). Add the venue to the
  venue and comparison tables in `docs/venues/order-entry/README.md`, the venue
  table in `docs/README.md`, and the sidebar in `apps/docs/.vitepress/config.mts`.
- Add the venue's `type` and required fields to
  [Venue fields](../reference/config-schema.md#venue-fields). The other shared
  pages state each rule once and list only the venues that differ: add a row there
  only if this venue breaks the rule. Check
  [Order Management](../concepts/order-management.md) (cancels before the ack,
  modifies) and [Running Live Strategies](../operations/live-strategies.md)
  (resting orders at startup, wallet locks). Everything else goes on its page; see
  [Where venue details go](new-market-data-source.md#where-venue-details-go).
- When a bug adds a rule to this checklist, check the existing venues for the same
  bug.

## PR description

- **Scope and size:** the main directories or modules changed and what changed in
  each, with total lines added and removed, counted separately
  (`git diff --stat origin/main...HEAD` for a PR targeting `main`).
- **Decisions and trade-offs:** each nontrivial decision, why you made it, and any
  venue-specific constraints or consequences. Say which rare cases you
  left to recovery or a stop. Cover transport, batching, signing or nonces, rate
  limits, rejects, and recovery where relevant.
- **Live verification:** what you checked live, and what remains unverified,
  including any routine reply you could not observe.
