# Aftermath Perps Order Entry

Live trading on Aftermath Perpetuals — an on-chain order-by-order perpetuals DEX on Sui — by building and signing native Sui Programmable Transaction Blocks (PTBs) directly against the `clearing_house` Move package (v2) on a dedicated `aftermath-perps-oe` worker (`WorkerVenue`).

| | |
| --- | --- |
| **Products & IDs** | Sui perpetuals (`AFPERPS.BTCUSDCP`, `market_id`) |
| **Transport** | Native Sui Move PTBs over gRPC v2 (`aftermath-perps-oe` worker) + GraphQL startup object resolution |
| **Auth & gas** | `STRATEGY_PRIVATE_KEY` (Ed25519, ML-DSA-65, 2-of-2 Hybrid, or Sui Address Alias) + `AuthorityCap` (`ADMIN` or `ASSISTANT`) · SUI `AddressBalanceGas` (`max_gas_budget_mist` default `25_000_000` MIST, `1 MIST = 10^-9 SUI`) |
| **Order types** | Post-Only GTC, Standard GTC, IOC, and FOK (`post_only` not required; Market refused by live config validation) |
| **Client order IDs** | No for cancels (`client_order_ids: false`; `u64` client ID echoed in `PostedOrder`, but cancels require venue `u128` order ID after ack) |
| **Native modify** | Atomic PTB (`cancel_orders` + `place_limit_order`; refused replace reverts and keeps parent; not pipelined) |
| **Fills** | Taker: same-tx events (`FilledMakerOrders` + `FilledTakerOrder`) · Maker: finalized Sui `CheckpointFeed` (~225 ms cadence; pre-checkpoint streaming `feed_mode: "executed"` wired and coming soon) |
| **Fees** | Reported per fill (`fills_report_fees: true`; default `-0.5` bps maker rebate / `4.5` bps taker; priority gas triggers `priority_taker_fee`, e.g. `10` bps) |
| **Position & margin** | Shared `Account<USDC>` with per-market `Position`; starting position from `/api/perpetuals/accounts/positions` |
| **Startup** | Verifies package/market state, initializes missing `Position`, sets optional `leverage`, cancels own market (other market stops startup) |
| **Shutdown** | Batched `try_cancel_orders` by `u128` order ID (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None — rely on mandatory finite `order_ttl_ms` + strategy kill switch |
| **Reconnect & recovery** | Reconciles ambiguous submits by tx digest before reusing gas budget or mutating order state; fatal error runs `try_cancel_orders` sweep |
| **Market data** | [Aftermath Perps Market Data](../market-data/aftermath-perps.md) |

::: warning Watch out
- **~225 ms maker-fill lag on finalized checkpoints:** passive maker fills currently arrive over finalized Sui gRPC v2 checkpoints (~225 ms Mysticeti cadence, `feed_mode: "finalized"`). Pre-checkpoint executed-finality streaming (`feed_mode: "executed"` + `stream_url` via `AftermathExecutedFeed`) is wired end-to-end but fails fast with `FeedError::NotYetAvailable` until Aftermath releases its streaming API.
- **Keep `gas_price_mist` at `epoch_RGP` (RGP toxicity filter):** paying gas above the epoch reference gas price signals priority latency-arbitrage ("toxic") flow, so Aftermath charges a punitive `priority_taker_fee` (10 bps on BTCUSD) on taking fills or aborts with `market` code `1004` if priority taking is disabled. Leave `gas_price_mist` unset to track `epoch_RGP` automatically.
- **No dead-man switch — pin `order_ttl_ms`:** Aftermath has no on-chain dead-man switch, so every order carries an explicit `order_ttl_ms` expiry bounding how long resting quotes can outlive a crashed process.
- **No pre-ack cancels:** on-chain `cancel_orders` and `try_cancel_orders` accept only the venue's `u128` order ID (`client_order_ids: false`), so an order cannot be cancelled until its placement lands and emits `PostedOrder`.
- **Use an `ASSISTANT` cap on trading servers:** both owner (`ADMIN`) and agent (`ASSISTANT`) `AuthorityCap` wallets work out of the box, but `withdraw_collateral` and cap administration require `ADMIN` — delegate an `ASSISTANT` cap and pin `capability_role: "assistant"` in production.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

Code: `crates/venues/src/sui/exec/` (`monte_venues::sui::exec`: PTB building,
Ed25519 + ML-DSA-65 signing, `AddressBalanceGas`, `GasCoinPool`, transaction
simulation, and the compile-time `SubmitPermit` gate) and
`crates/venues/src/aftermath_perps/order_entry/` (the venue adapter and
`aftermath-perps-oe` worker).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Execution Best Practices on Sui and Aftermath](#execution-best-practices-on-sui-and-aftermath)
- [Timestamps](#timestamps)
- [Configuration](#configuration)
- [Implementation Notes](#implementation-notes)

## Orders

Every order cycle is a native Sui Programmable Transaction Block (PTB) calling
the Aftermath Perpetuals `clearing_house` module (package v2). A market is a
shared `ClearingHouse<USDC>` object, so every transaction goes through Sui
consensus.

### Atomic PTB command order

One strategy cycle is packed into one atomic PTB in this order:

1. `clearing_house::try_cancel_orders` for plain cancels: an order already
   filled or canceled is skipped instead of aborting the batch.
2. `clearing_house::cancel_orders` for the parents of replaces/modifies:
   aborts if any parent is already gone, so a replace's cancel and new order
   commit together or roll back atomically (keeping the parent if refused).
3. Optional `account::create_integrator_info` + `0x1::option::some` when a v3
   `builder_code` (`integrator_id`, `integrator_fee_bps`) is configured.
4. `clearing_house::start_session`, followed by one
   `clearing_house::place_limit_order` per order,
   `clearing_house::end_session`, and `clearing_house::share` (because
   `start_session` consumes the `ClearingHouse` by value and `end_session`
   returns it).

The low-level PTB builder (`calls.rs`) also exposes:

- `create_market_position` — one-time per-market position initialization on a
  new `Account<USDC>`.
- `set_position_initial_margin_ratio` — leverage / initial margin ratio
  configuration (`leverage_to_margin_ratio_u256`).
- `place_market_order` — market orders inside a session (`SessionOrder::Market`).

### Order types, grid, IDs, and expiration

- **All five order types** (see the [Trading Primer](../../trading-primer.md#7-quant-jargon-cheat-sheet) for maker/taker and TIF definitions):
  - **Post-Only GTC** (`VenueOrderType::PostOnly`, code `2`): `OrderType::Limit` + `post_only: true` (Good-Til-Cancelled maker order; aborts rather than crossing the book).
  - **Standard GTC** (`VenueOrderType::Standard`, code `0`): `OrderType::Limit` + `post_only: false` (crosses what is available immediately and rests any remainder on the book).
  - **Immediate-or-Cancel (IOC)** (`VenueOrderType::ImmediateOrCancel`, code `3`): `OrderType::Ioc` with default `ioc_order_type: "ioc"` (fills what it can immediately at or better than the limit price and expires any remainder; one that fills nothing aborts with code 11).
  - **Fill-or-Kill (FOK)** (`VenueOrderType::FillOrKill`, code `1`): `OrderType::Ioc` with `ioc_order_type: "fok"` (all-or-nothing: fills in full at or better than the limit price or aborts with code 46).
  - **Market** (`clearing_house::place_market_order`): built by `calls.rs`, but
    config validation refuses `ioc_order_type: "market"`. A market order
    carries no limit price, so nothing bounds its fills, while the order
    manager refuses a fill past the strategy's IOC limit price, which would
    leave `monte`'s position out of step with the chain's.
  When a batch contains taking orders (Standard GTC, IOC, or FOK), the
  worker packs **at most one taking order per PTB** so each immediate fill's
  `FilledMakerOrders` / `FilledTakerOrder` events map unambiguously to that
  order's `monte` order ID.
- **A missed IOC or FOK is `Expired`, not rejected**, so it does not count
  toward the strategy's [reject limits](../../concepts/order-management.md#submit-rejects).
  Its abort still rolls back the cancels and orders in the same transaction.
- **Prices and sizes on the exact 9-decimal grid:** Raw values have 9 decimals;
  `tick_size` and `lot_size` are read from `ClearingHouse.market_params.core_params`
  at startup. Off-grid prices or sizes are refused locally (`InvalidPrice` /
  `InvalidSize`), never silently rounded.
- **Venue order IDs vs. client order IDs:** Each order carries a monotonic
  `u64` client order ID echoed by `PostedOrder`, which the adapter maps back to
  `monte`'s internal order ID. On-chain `cancel_orders` and `try_cancel_orders`
  accept only the venue's `u128` order ID, so `venue_capabilities("AFPERPS")`
  sets `client_order_ids: false` (cancels require the venue ack's `u128` ID).
- **Order expiration (`order_ttl_ms`):** Every order sets
  `expiration_timestamp_ms = now_ms + order_ttl_ms`. Aftermath has no on-chain
  dead-man switch, so `order_ttl_ms` bounds how long a resting quote can
  outlive a crashed process. Aftermath stops matching an expired order but
  leaves it on the book and emits nothing, so the worker reports it `Expired`
  at the first checkpoint past its expiration and cancels it in its next
  transaction.
- **No oracle update per order:** `start_session` reads the market's two shared
  `PriceFeedStorage` objects directly (resolved automatically at startup via
  Sui GraphQL) and checks oracle freshness on chain.

### Native PTB building vs. HTTP transaction builder API

Transactions are constructed natively in Rust with typed BCS commands rather
than calling `POST /api/perpetuals/account/transactions/place-limit-order`.
Native building avoids an extra HTTP round trip before every order (~0.60 s
measured across three calls: 0.59 s, 0.60 s, 0.60 s vs. < 1 ms local BCS
encoding), and for a post-only order emits byte-identical Move commands
(package, module, function, type arguments, object inputs with version and
mutability, and pure arguments). Every shared object is validated once at
startup against live chain state.

## Fills and Fees

- **Immediate (taker) fills:** Standard GTC and IOC orders that cross the book
  in the submitted PTB emit `FilledMakerOrders` and `FilledTakerOrder` in the
  same transaction's events. The adapter decodes every aggressive fill from the
  transaction response, splitting `taker_fees + integrator_fee_paid_usd`
  pro-rata across fills so `OrderEvent::Filled` reports exact realized fees
  (`fills_report_fees: true`). Any remaining resting size from a Standard GTC
  order emits `PostedOrder` and transitions to resting.
- **Passive (maker) fills:** Resting orders filled by other accounts arrive in
  subsequent finalized Sui checkpoints read by the worker's `CheckpointFeed`
  subscription (`decode_checkpoint_maker_events`). A cancel or replace is
  answered before the checkpoint with the fills that came before it, so a fill
  can follow its order's `CancelAccepted`. Low-latency pre-checkpoint
  streaming (`AftermathExecutedFeed`) is **coming soon**.
- **Fee schedule & RGP toxicity filter:** Default fees in `crates/venues/src/fees.rs`
  are **-0.5 bps maker (rebate)** and **4.5 bps taker** (verified against live
  mainnet `ClearingHouse.market_params.fees_params`). Because paying gas
  strictly above Sui's epoch reference gas price (RGP) signals informed
  latency-arbitrage ("toxic") flow racing to snipe stale quotes, Aftermath
  flags priority-gas sessions and charges the market's punitive
  `priority_taker_fee` (10 bps on BTCUSD) on taking fills, or aborts with
  `market` code 1004 if the market disables priority taking.
- **Builder / integrator fees (v3):** Optional `builder_code`
  (`integrator_id`, `integrator_fee_bps`) attaches an `account::IntegratorInfo`
  to `start_session`, enabling third-party frontends and trading bots to
  collect on-chain integrator fees.

## Position and Margin

- **Account model:** Margin lives in a shared `Account<USDC>` object with
  per-market `Position` dynamic fields.
- **Startup position & balances:** At startup, `venue_position` queries
  Aftermath's `POST /api/perpetuals/accounts/positions` (`fetch_account_snapshot_blocking`)
  to seed the starting position, and `wallet_balances` / `wallet_telemetry`
  report total USDC collateral (account plus the position's allocation) and
  the position via `AftermathBalanceSource`. A position amount or resting
  order ID the API answers in a form that cannot be read is an error, never
  a flat position; market IDs match in full or shortened (`0x5b5c…`) form.
- **Both wallet roles (`ADMIN` owner & `ASSISTANT` agent):** What authorizes
  actions on an `Account<USDC>` is an `AuthorityCap<ACCOUNT, role>` consensus
  party object. Both the owner's `ADMIN` capability and a delegated agent's
  `ASSISTANT` capability (granted via `account::new_assistant_account_cap` and
  revoked via `revoke_assistant_account_cap`) are supported out of the box and
  auto-detected from the on-chain capability object. Set optional
  `capability_role: "assistant"` (or `"admin"`) to pin a required role at
  startup. Prefer `ASSISTANT` on trading servers because `withdraw_collateral`
  and cap administration require `ADMIN`.

## Startup and Shutdown

At startup, before accepting orders:

1. Read and verify `ClearingHouse<USDC>`, `Account<USDC>`, `AuthorityCap`, and
   the two `PriceFeedStorage` objects (auto-resolved by `storage_id` via Sui
   GraphQL `objects_by_type_json` unless explicitly pinned in config).
2. Refuse to start if the clearing house package version does not match
   `Deployment`, if `is_frozen == true`, or if `market_pause_mode != 0`
   (paused or cancel-only).
3. Verify the configured instrument, tick size, and lot size against the
   on-chain `ClearingHouse` parameters. The instrument must be the market at
   `market_id`, resolved the way the recorder resolves it (Sui GraphQL and the
   venue's market list), before anything is signed.
4. Read the starting position and resting orders from `/api/perpetuals/accounts/positions`,
   refuse to start if foreign-market resting orders exist, and when
   `submit_enabled: true` submit one atomic startup preparation PTB that
   creates the market position if missing (`create_market_position`), sets
   `leverage` if configured (`set_position_initial_margin_ratio`), and cancels
   pre-existing resting orders (`try_cancel_orders`) before confirming the
   market is clear.

During live trading, the worker uses a two-epoch `ValidDuring` window
(`through_next_epoch: true`) and refreshes Sui epoch and reference gas price
every 60 seconds so long-running strategies cross ~24-hour epoch rollovers
cleanly.

On graceful shutdown (or after a fatal error), the worker automatically sweeps
and cancels all tracked resting orders with `try_cancel_orders` within
`shutdown_grace_secs` (default 10 s). The sweep goes out even when local gas
accounting has no budget free (one held for an ambiguous submit), since only
the chain knows the balance. Aftermath has no built-in on-chain
dead-man switch, so combine `order_ttl_ms` with process monitoring and the
strategy kill switch.

## Failures and Recovery

- **Low-level safety gate (`SubmitPermit`):** `monte_venues::sui::exec::Executor::new`
  defaults to `SubmitPolicy::Disabled` and `Transport::execute` requires a
  `SubmitPermit` only `Executor::submit` can mint (pinned by `compile_fail`
  doctests). In `--live` runtime configs, `AftermathPerpsVenueConfig.submit_enabled`
  defaults to `true` (consistent with every other live venue in `monte`); set
  `"submit_enabled": false` for a dry-run that builds PTBs without broadcasting.
- **Ambiguous submits & single-node reconciliation:** Timeouts, dropped
  connections, unreadable replies, `ResourceExhausted`, and post-submission
  `InvalidArgument` aborts return `SubmitError::Ambiguous` carrying the
  transaction digest. The worker never assumes an ambiguous transaction failed;
  it reconciles by digest (`Executor::reconcile` → `Executed`, `Pending`, or
  `Expired` once the `ValidDuring` epoch window passes) against the same node
  before reusing gas budget or changing order state.
- **Gas lease quarantine:** A `BudgetLease` (or `GasCoinLease`) marked sent and
  dropped without a definite outcome remains reserved until reconciled.
- **Self-matching (expire-maker STP — self-trade prevention):** A post-only order that crosses only the
  account's own resting order does **not** abort; the venue removes the resting
  order without emitting `CanceledOrder` and reports a zero-fill entry
  (`filled_size == 0`, `remaining_size == 0`, `canceled_size == resting_size`,
  reason `6`) in `FilledMakerOrders`. The adapter emits `OrderEvent::Expired`
  for that resting order so `monte` never leaves a phantom order on its book.
- **Atomic batch rollback:** An abort raised placing one order rolls back the
  whole PTB. That order carries the abort's reason; every other order in the
  batch is rejected with `BatchRolledBack` (an expected reject), so one
  crossing post-only quote does not count once per sibling toward the
  strategy's reject kill switch.
- **Fills this venue did not send:** A maker fill on the account for an order
  the adapter has no record of (traded from another client, or left from an
  earlier run the startup sweep missed) stops the worker, which then sweeps
  its resting orders: `monte`'s position would otherwise drift from the chain's.
- **Move v2 abort code mapping:** Every known abort code from `clearing_house`
  v2 bytecode is mapped to a specific `RejectReason`:

| Module and code | Condition | `RejectReason` | Verified |
| --- | --- | --- | --- |
| `clearing_house` 47 | Post-only order would cross another account | `PostOnlyWouldCross` | Simulated |
| `clearing_house` 20 | Price off the tick grid | `InvalidPrice` | Simulated |
| `clearing_house` 19 | Size off the lot grid | `InvalidSize` | Simulated |
| `clearing_house` 3 | Notional below `min_order_usd_value` | `BelowMinimumValue` | Simulated |
| `clearing_house` 14 | Expiration not after Sui clock | `InvalidOrder` | Simulated |
| `clearing_house` 30 | `end_session_`: insufficient account margin | `VenueError` | Simulated |
| `clearing_house` 3900 | Price 0 or >= 2^63 | `InvalidPrice` | Bytecode |
| `clearing_house` 1 | Size zero | `InvalidSize` | Bytecode |
| `clearing_house` 37 | Exceeds `max_pending_orders` | `NoFreeSlot` | Bytecode |
| `clearing_house` 11 | A session that placed and filled nothing: an IOC that missed | None: the IOC is `Expired` | Mainnet orders |
| `clearing_house` 46 | An FOK that cannot fill in full | None: the FOK is `Expired` | Mainnet orders |
| `clearing_house` 44, 6 | Bad order type, empty cancel list | `InvalidOrder` | Bytecode |
| `clearing_house` 10, 32, 35 | Package version mismatch, market paused, market closed | `VenueError` | Bytecode |
| `account` 4000 | Capability invalid or revoked for account | `VenueError` | Bytecode |
| `orderbook` 3000 | Cancel of another account's order | `InvalidOrder` | Bytecode |
| `market` 1004 | Priority gas price on a market without `priority_taker_fee` | `VenueError` | Bytecode |
| `ordered_map::remove_from_leaf` | `cancel_orders` on an order already gone | `ReplacedOrderGone` | Simulated |
| `0x2::dynamic_field` 1 at `start_session` | Account has no `Position` in this market | `VenueError` | Simulated |
| `EXECUTION_CANCELED_DUE_TO_CONSENSUS_OBJECT_CONGESTION` | Shared object congestion cancel | `RateLimited` | Protocol |

## Execution Best Practices on Sui and Aftermath

1. **Pay gas from SUI address balance (`AddressBalanceGas`), not gas coins:**
   With `gas_data.payment` empty, Sui deducts gas from the sender's address
   balance via per-commit funds-withdrawal reservations and requires `ValidDuring`
   epoch expiration plus a unique nonce. Because `AuthorityCap` is a consensus
   party object and `ClearingHouse` / `Account` / `PriceFeedStorage` are shared
   objects, **order transactions touch zero address-owned objects**, eliminating
   owned-object equivocation locks under concurrent pipelining.
2. **Both wallet roles & key schemes supported (prefer `ASSISTANT` + PQ-ready):**
   Both owner (`ADMIN`) and agent (`ASSISTANT`) `AuthorityCap` wallets work out
   of the box. For production servers, mint an `ASSISTANT` cap so a compromised
   trading key cannot withdraw collateral, and optionally pin
   `"capability_role": "assistant"`.
3. **Keep `gas_price == epoch_RGP` for quoting and normal taking:** Setting
   `gas_price_mist` above the epoch reference gas price activates Aftermath's
   RGP toxicity filter (`priority_taker_fee`, 10 bps on BTCUSD, or abort
   `market` 1004 if disabled). Leave `gas_price_mist` unset (default) to track
   `epoch_RGP` dynamically across epoch rollovers; only set a higher fixed
   `gas_price_mist` when intentionally buying SIP-45 (Sui Improvement Proposal 45)
   priority gas ordering in consensus.
4. **Batch actions in one PTB (~24-action sweet spot):** Sui's post-v138/v139
   gas schedule charges per-object storage upfront and returns a **99.99%
   storage rebate** when orders are canceled or filled, so net gas for a cancel
   is often negative (net rebate). Size `max_gas_budget_mist` to cover peak
   upfront storage before rebates (default `25_000_000` MIST, where `1 MIST = 10^-9 SUI`)
   and pack plain cancels + replaces + new quotes for a cycle into a single PTB
   (up to ~24 actions before diminishing returns).
5. **All Sui signing schemes (`SuiAccountSigner`):** Supports classical
   **Ed25519** (`suiprivkey1...`, Base64 `sui.keystore`, or raw 32-byte hex),
   post-quantum **ML-DSA-65** (`suiprivkey1...` or Base64), **2-of-2 Hybrid
   Ed25519 + ML-DSA-65 Multisig** (via `pq_private_key_env`), and **Sui Address
   Alias** rotation (via `sender_address`). Private keys are read from env vars
   and redacted in all `Debug` output.
6. **Pin `order_ttl_ms`:** Always set a finite `order_ttl_ms` (e.g. `30_000` ms)
   because Aftermath has no built-in dead-man switch.

## Timestamps

See [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) for stage definitions:

- **Send (#7, #8):** `send_start_ts` and `send_done_ts` bracket `Transport::execute` on the gRPC v2 submit; locally refused or dropped requests receive default timing via `UntimedRequests` so every action record is closed.
- **Answer (#10):** when the worker processes the transaction execution reply (acks, rejects, and immediate taker fills) or the finalized `CheckpointFeed` maker-fill event (~225 ms Mysticeti cadence).

## Configuration

Example `runtime.json` venue entry:

```json
{
  "type": "AftermathPerps",
  "instrument": "AFPERPS.BTCUSDCP",
  "tick_size": 0.001,
  "grpc_url": "https://fullnode.mainnet.sui.io:443",
  "market_id": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1",
  "account_id": "0x...",
  "capability_id": "0x...",
  "capability_role": "assistant",
  "ioc_order_type": "ioc",
  "leverage": 5.0,
  "order_ttl_ms": 30000,
  "max_gas_budget_mist": 25000000,
  "submit_enabled": true,
  "feed_mode": "finalized",
  "builder_code": {
    "integrator_id": 1,
    "integrator_fee_bps": 1.0
  }
}
```

Environment variables:

- `STRATEGY_PRIVATE_KEY` (or `private_key_env`): Sui signing key (`suiprivkey1...` Ed25519 or ML-DSA-65, Base64 `sui.keystore`, or 32-byte hex Ed25519).
- Optional `pq_private_key_env`: ML-DSA-65 co-signing key for a 2-of-2 Hybrid Ed25519 + ML-DSA-65 multisig wallet.
- Optional `stream_api_key_env`: API key for `stream_url` when `feed_mode: "executed"` is enabled after Aftermath releases its streaming API.

Optional fields: `graphql_url` (default `https://graphql.mainnet.sui.io/graphql`),
`api_url` (default `https://aftermath.finance`), `capability_role` (`"admin"`
or `"assistant"`; omit to accept either), `sender_address` (Sui Address Alias),
`ioc_order_type` (`"ioc"` or `"fok"`; `"market"` is refused), `leverage`,
`allocate_missing_margin` (default `true`), `deallocate_free_collateral`
(default `false`), `gas_price_mist` (default tracks `epoch_RGP`),
`base_price_feed_id`, `collateral_price_feed_id` (auto-resolved via GraphQL if
omitted), `call_package_override` + `package_version_override`, `feed_mode`
(`"finalized"` or `"executed"`), `stream_url`, `pending_timeout_secs` (default
`30`), `shutdown_grace_secs` (default `10`), `max_order_quantity`,
`max_order_quote_notional`.

## Implementation Notes

- **Worker thread:** `spawn_aftermath_perps_worker` in
  `crates/venues/src/aftermath_perps/order_entry/worker.rs` owns the Sui gRPC
  transport, `AddressBalanceGas`, `UntimedRequests`, and finalized
  `CheckpointFeed` maker-fill task on `aftermath-perps-oe`. Every request is
  timed (`send_start_ts` / `send_done_ts` around `execute`, default timing for
  refused/dropped requests), verified by
  `every_request_is_timed_sent_or_not_including_submit_cancel_and_reconcile`.
- **Signing vectors:** `crates/venues/tests/sui_signing_vectors.rs` pins
  BLAKE2b-256 intent `[0, 0, 0]` + BCS transaction bytes, transaction digest,
  signing digest, and Ed25519 signature byte-for-byte against independent
  Python vectors using RFC 8032 section 7.1 TEST 1.
- **Package IDs:** Move calls target v2
  (`0xe54757433d663835bda85cfc89c6c44bc8d952e941affa5ae57bba0baa226c1b`,
  overridable via `call_package_override` + `package_version_override`); types
  and events keep original v1
  (`0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7`).

::: details Proof by Transaction Simulation
Verified against Sui mainnet (epoch 1336, RGP 100 MIST, address-balance gas
with 25,000,000 MIST budget) using `SimulateTransaction` (no signature, nothing
broadcast, `SubmitPolicy::Disabled`) via the ignored live test
`aftermath_perps::order_entry::live_proof::simulate_orders_on_a_live_market`:

| Case | Status | Detail |
| --- | --- | --- |
| Post-only ask 2% above best ask (`ADMIN` cap) | Success | `PostedOrder` with client order ID, full size, exact price; net gas 497,530 MIST |
| Same at 2x RGP (200 MIST) | Success | Computation 200,000 MIST vs. 100,000 MIST; storage unchanged |
| Cancel one resting order (`try_cancel_orders`) | Success | `CanceledOrder`; net gas -232,508 MIST (storage rebate) |
| Cancel + place bid and ask in one PTB | Success | 1 `CanceledOrder`, 2 `PostedOrder`; net gas 558,696 MIST |
| `ASSISTANT` agent cap: cancel one resting order | Success | `CanceledOrder` |
| `ASSISTANT` agent cap: place without sufficient margin | Abort 30 | `clearing_house::end_session_`, command 3 |
| `ASSISTANT` agent cap: place in market with no position | Abort 1 | `0x2::dynamic_field::borrow_child_object_mut`, command 1 (`start_session`) |
| Post-only ask at account's own best bid | Success | Expire-maker STP: zero-fill `FilledMakerOrders` (reason 6) + `PostedOrder` |
:::
