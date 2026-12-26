# New Trading Venues

- Read `docs/architecture/prod-strategy-architecture.md` and
  `docs/concepts/order-management.md` first. Hyperliquid (#320, then #411)
  is the reference for an off-chain venue, Crystal for an on-chain
  one.
- Record the venue first (see [New Market Data Sources](new-market-data-source.md)).
  A strategy trades from its live stream, and simulation replays its recordings.
- Make the venue simulatable before trading it live, so strategies are
  developed in simulation on the same rules. Give it a `SourceExchange`
  variant and classify it in every method there (on-chain, order-by-order,
  book depth cap, snapshot wait, trades leading the book). Then give it a
  queue model in `QueueModel::for_instrument`
  (`crates/simulator/src/simulator/level_queue.rs`): `OrderByOrder` for a
  book keyed by order, or `Levels` for an aggregate book. A level venue is
  enabled only once recordings show how its trades are ordered against the
  book messages that show them. Measure this as described in
  `docs/concepts/simulator-fill-model/level-venue-measurements.md`
  ("Enabling another venue"), record the result there, and set `images`
  (whether the venue sends periodic full-book snapshots) and
  `book_lead_ns` from it. A venue with no queue model is refused by the
  simulation spec, and the queue model must never be guessed: with the wrong
  book lead, a trade the book showed first is counted twice against the
  queue ahead of our order. Add the instrument to
  `accepts_a_simulator_on_an_order_by_order_or_level_venue`, plus a Quoter
  fixture whose fills are checked against the recorded trades (#204 is
  the model).
- Follow [Simulator Invariants](simulator-invariants.md#which-checks-apply)
  to choose the checks for a new venue or queue model.
- Add the venue to the venue capability table
  (`monte_core::venue_capabilities`), with a comment that says how each
  value was established (venue docs, or measured on testnet), and to
  `each_venue_has_its_rules`. Live config validation, the order manager,
  cancel identifiers, and the simulator all read it, so a wrong entry makes
  simulation disagree with live without failing anything. If the adapter
  sets `client_order_ids`, it must put the ID on every order. Leaving a
  venue out gives it `NO_ADAPTER`, which claims client order IDs and modifies.
- Exercise supported order types through the worker with the requests
  `OrderManager` produces. Inspect the outbound order at the fake venue.
  For IOC, cover both the Aggressor's IOC order type with IOC time in
  force and a limit order with IOC time in force. Test no match and a
  partial fill. Expire the unfilled quantity even when the venue reports
  no match as an HTTP error. Distinguish that response from a refusal.
- Add default fees to `default_fee_bps` in `crates/venues/src/fees.rs`: the
  lowest-volume tier, with the source and date. Where fills carry no fee,
  set `fills_report_fees: false`; the adapter then charges configured or
  default fees.
- Verify the fee source against settled maker and taker fills. Check
  whether a zero field is authoritative or a deprecated placeholder.
  For market-specific fees, test the schedule and rounding on buys and
  sells. Verify which asset pays the fee and reconcile position and cash,
  including when recovery replays a fill.
- Live order size rules and simulated ones must agree. Size the strategy's
  orders with the venue's grid (quantity step), minimum quantity, and minimum
  value (notional, `price × quantity`) from `order_rules`, and record the same
  limits in the market definition so `recorded_size_rules` gives them to
  simulation.
- Avoid duplicating order-entry boilerplate across venues. Order entry runs on
  its own `<venue>-oe` worker thread (`WorkerVenue`), so the main thread only
  enqueues requests and drains events. Reuse shared infrastructure
  (`live_session` for websocket venues, `evm::live` for on-chain venues,
  `UntimedRequests`, `resting_at_startup`), and consolidate common logic into
  shared helpers rather than copy-pasting across adapters. Do not block the
  main thread on the network.
- Startup, before any order: check the configured instrument and tick
  against the venue's own market data, cancel resting orders through
  `resting_at_startup`, and read the starting position from the account
  (perps) or from `target_base_quantity` (spot) in `venue_position`. Refuse
  to start on an order in another market (which signals another strategy or
  trader is sharing this wallet).
- Record all common order-entry timestamps
  (`docs/core-workflow/post-trade-analysis.md`, "Latency Timestamps") and do
  not throw away exchange timestamps. The strategy holds each action record
  until the worker times its request (`WorkerOutput::time`), so time every
  request: `send_start_ts` and `send_done_ts` around the send, after signing
  (plus `receipt_poll_start_ts` when polling on-chain receipts), and default
  timing for one nothing is sent for (refused, already covered, or dropped in
  recovery or after a fatal), or its record is never written. On every
  response, set `answer_observed_ts` when the worker receives the reply or
  update, and map the venue's own timestamp (fill time, order-update time,
  execution-report time, or block time) to `venue_ts` whenever the venue
  provides one. `UntimedRequests` keeps that account for a worker that queues
  requests; test it as `every_request_is_timed_sent_or_not` does, and add
  the venue to the table in `docs/core-workflow/post-trade-analysis.md`
  ("What each venue sets").
- On a perpetual, report each funding payment the account settles once with
  `WorkerOutput::funding`, including one that settles while disconnected.
- When a venue offers multiple order-entry mechanisms or transport options
  (such as websocket vs. REST, batch vs. single-order endpoints, or direct
  vs. relayed/forwarded submission), benchmark them to see which is faster
  and document the measurements and chosen path on the venue's page under
  `docs/venues/order-entry/`.
- Keep the order-entry hot path allocation-lean and profile it before opening
  a PR:
  - **Local prepare/encode/sign (`action_enqueue_ts -> send_start_ts`):**
    measure wall-clock (`us/op`) and callgrind (`Ir`) on submit, cancel, and
    modify encoding and signing (e.g. against the fake venue or a small release
    benchmark) and remediate clear hotspots — such as recomputing static
    EIP-712 domain separators or key derivations per order, building
    `serde_json::Value` / `json!()` trees instead of typed `Serialize` structs,
    re-parsing config/hex/decimals per request, or making synchronous RPC/REST
    lookups (nonce, gas, metadata) on the hot path instead of caching or
    incrementing locally.
  - **Private response/fill parsing (`answer_observed_ts -> response_apply_ts`)
    and transport reuse:** parse private websocket order-update and fill
    streams with typed `Deserialize` structs rather than `serde_json::Value`
    DOM trees, and keep HTTP/TLS clients and websocket connections persistent
    (never creating a client or handshake per request).
  - **Live/testnet hop breakdown:** during the live/testnet check, inspect and
    report p50/p99 hop latencies from `actions.csv` and `responses.csv`
    (`action_enqueue_ts -> send_start_ts`, `send_start_ts -> send_done_ts`, and
    `send_done_ts -> answer_observed_ts`; see
    `docs/checklists/performance-optimization.md#live-tick-to-trade`) to catch
    head-of-line blocking or slow local signing/serialization.
  - **Offline simulation:** if the venue adds custom simulator or fill-model
    code rather than reusing the shared `Levels` / `OrderByOrder` models, also
    profile `strategy_simulation` with callgrind and `--profile` (see
    `docs/core-workflow/profiling.md`).
- Send raw replies and private stream frames through the live decoder in
  fake venue tests. Include startup replies and unsolicited account events.
  Test fields whose shape varies by message type, such as a text error
  and a structured report under the same key.
- Map every venue refusal to a specific `RejectReason`. Local checks
  (tick, size, minimum value) must be classified as such, so a strategy
  repeating them stops quickly. `VenueError` is for refusals nothing else
  covers, not the default.
- Map venue throttles to `RejectReason::RateLimited`. Check which requests
  share each quota (account, IP, endpoint or connection) and how batches,
  retries, startup and recovery requests consume it. Apply the venue's
  cooldown alongside the [strategy's rate-limit backoff](../architecture/prod-strategy-architecture.md#rate-limits).
  Test these cases against a fake venue.
  - Exercise each documented throttle code, including application errors
    in HTTP 200 or WebSocket replies. Verify that backoff applies and
    the throttle does not count toward submit or cancel stop thresholds.
  - Return a throttle such as HTTP 429 with `Retry-After` while other requests
    are queued. Record when sends begin. Once the worker observes the
    throttle, no new send using that quota may start before the deadline,
    even if the request already reserved capacity. Recheck after any wait
    before sending. Continue processing replies and fills already in flight.
  - Deliver overlapping throttles in reverse deadline order. Keep the later
    deadline. Disconnect or restart during the wait and verify that the
    first request sharing the quota still respects the remaining cooldown
    and any unexpired usage, including during startup and recovery.
  - If cancels have independent capacity, verify a cancel can still go out
    while submits wait. If they share the throttled quota, keep the cancel
    pending and retry when permitted if the order is still open. Reconcile
    fills and resolve uncertain placements before retrying them.
- Disconnect with one placement queued locally and another sent without
  a reply. Verify the unsent request has no send timestamps and its local
  reconnect refusal does not advance submit stop counters. Reconcile the
  sent request before allowing a replacement.
- Recover a lost connection, or fail. After a reconnect, settle every open
  order from the venue's order status and fill history. A fill the strategy
  did not place, a liquidation (forced venue close on low margin), or a
  position the fills do not explain is fatal. On a fatal, and on shutdown with
  orders open, cancel them.
- If the worker renews a private stream, deliver a fill only on the old
  connection during handoff and another on both connections. Verify both
  count once. Interrupt the handoff and require reconciliation before
  trading resumes if continuous coverage cannot be established.
- Wire the config through: a `VenueConfig` variant with its `KeyUse`,
  validation, `worker_venue`, `multi_venue`, `venue_position`,
  `wallet_lock` (claim the key, and the account if it differs),
  `wallet_telemetry`, and `wallet_balances`. These matches are exhaustive, so
  the compiler finds them, but check each one's meaning, not just that it
  compiles.
- Test the venue's recovery policy against a fake account whose state is
  independent of worker events. For every policy, lose a placement reply,
  replay missed fills, and lose a cancel reply both before and after the
  cancel takes effect. Verify that no placement is duplicated, each fill is
  counted once, late acknowledgments cannot reopen terminal orders, and
  unresolved exposure blocks trading. Exercise shutdown during failed reads.
  Fail a recovery read or drop the replacement connection mid-recovery.
  Test both a successful retry with an intervening fill and exhaustion
  of the retry limit. Keep unresolved exposure reserved throughout.
  - **Preserve resting orders.** For workers like Extended and Travix that
    recover by client order ID and refuse cancels locally during recovery,
    implement `Fixture` from `crates/venues/src/recovery_conformance.rs` and
    register `recovery_suite!(YourServer, preserve_resting)`. The suite checks
    that a still-open order can be canceled again, local refusals have no
    send timestamps, and shutdown clears resting orders. Run it with
    `cargo test -p monte-venues --lib recovery_conformance`.
  - **Cancel on reconnect.** For workers like Hyperliquid and Lighter, test
    that the sweep covers the intended orders, including pending cancels.
    Check fills during cancellation and confirm settlement before resuming.
    A cancel covered by the sweep can succeed without a separate send.
  - **On-chain recovery.** Test the evidence needed for finality. For KURU2
    Relay, an empty slot while a signed intent can still land is insufficient
    to settle the placement.
  - Keep protocol-specific checks, including cancellation timer refreshes,
    in the venue tests. Add shared scenarios to the suite for their policy.
- Test against a fake venue in the venue's crate: replies, rejects, fills,
  reconnect recovery, and the startup and shutdown cancels, including any
  signing checked byte for byte against the venue's reference SDK. Add a
  strategy simulation fixture on the venue's recorded data. Before calling
  it done, check on testnet or with minimum size: fills and position, reject
  texts, startup and shutdown cancels, and recovery after a disconnect.
  Say in the PR which of these was checked live.
- Add `docs/venues/order-entry/<venue>.md` using the
  [Order entry page standard](#order-entry-page-standard) below.
  Add a row to `docs/venues/order-entry/README.md`'s venue and comparison tables.
  Add the venue to the venue table in `docs/README.md`, the sidebar in
  `apps/docs/.vitepress/config.mts`, and the venue lists in
  `docs/operations/live-strategies.md` and
  `docs/reference/config-schema.md`.

## PR description

Include the following in the PR description.

- **Scope and size** — List the main directories or modules changed and what
  changed in each. Report total lines added and removed separately across the
  full PR. Use `git diff --stat origin/main...HEAD` for a PR targeting `main`.
- **Decisions and trade-offs** — Explain each nontrivial decision, why you
  chose that approach and any venue-specific constraints or consequences.
  Cover transport and batching choices, signing or nonce rules, rate limits,
  reject semantics and reconnect recovery where relevant.
- **Live verification** — State which behaviors you checked live and which
  remain unverified.

## Order entry page standard

Use [Binance Order Entry](../venues/order-entry/binance.md) as the
model for the **Order Entry Briefing**. Start with `# <Venue> Order Entry`
and one sentence identifying the products and order entry transport.

Follow with a two-column **At a Glance** table. Use these rows in order.
Distinguish products where their behavior differs and explicitly mark
unsupported capabilities.

| Row | What to document |
| --- | --- |
| **Products & IDs** | Supported products and an instrument ID example for each. |
| **Transport** | Submission and private event channels, and the worker that owns them. |
| **Auth & gas** | Signing method, credential variable names and any gas requirements. |
| **Order types** | Supported order types, time in force and post-only restrictions. |
| **Client order IDs** | ID support and whether a cancel can precede acknowledgement. |
| **Native modify** | In-place or cancel/replace semantics, ID changes and whether a rejected modify leaves the parent live. |
| **Fills** | Authoritative fill source for each product. |
| **Fees** | Reported or configured fees and any fallback. |
| **Position & margin** | Position source, account mode and leverage requirements. |
| **Startup** | Checks that block startup and scope of cancellations. |
| **Shutdown** | Cancellation scope and grace period. |
| **Dead-man switch** | Availability, expiry and renewal behavior. |
| **Reconnect & recovery** | What happens to resting orders and how the worker reconciles state. |
| **Market data** | Link to the market data page and its **Simulation** section (`../market-data/<venue>.md#simulation`). |

Put a `::: warning Watch out` callout immediately below the table. Highlight
account prerequisites and order or balance behavior that could surprise an
operator. Link to [Running Live Strategies](../operations/live-strategies.md)
and the [venue comparison](../venues/order-entry/README.md#comparison).

Use these level-two headings in order.

1. **Orders** covers **Endpoints & wire mapping** and **Order mechanics**.
   Map submit, cancel and modify to venue requests. Explain rounding, limits,
   acknowledgements, rejects and the fate of the parent order.
   Document any differences between simulated and live order behavior here.
   Keep clock support and fill model assumptions on the market data page.
2. **Fills and Fees** explains fill identification, deduplication, fee assets,
   conversion and handling of missing or unexpected fees.
3. **Position and Margin** explains how balances or positions become signed
   inventory and which account settings the worker checks.
4. **Startup and Shutdown** walks through checks, locks, cancellation scope,
   timeouts and final cleanup in execution order.
5. **Failures and Recovery** uses a failure handling table with columns
   **Condition**, **Severity** and **Behavior**. Cover rate limits, disconnects,
   unknown orders or fills, position mismatches and failed recovery. Say
   when trading resumes or stops and what happens to open orders. For rate
   limits, document which requests share a quota, how the worker handles
   queued requests and restarts, and when cancels can still go out.
6. **Timestamps** is optional for venue-specific timing details.
7. **Configuration** gives copyable `runtime.json` examples for each distinct
   configuration, a **Config fields** table with requirements and defaults,
   and a **Secrets (`secrets.env`)** table with variable names and overrides.
   Keep credential values out of examples.
8. **Implementation Notes** maps components to source paths and summarizes
   transport choices. Use `::: details` for nonce rules, benchmark tables
   and live-check records.
