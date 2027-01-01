# Aftermath Perps Order Entry

Live trading on Aftermath Perpetuals, an exchange for perpetuals that runs as a program
on the Sui blockchain, with a full order book on chain. Orders go out as Sui
transactions that Monte builds and signs itself, sent to a Sui node over gRPC. A
transaction can hold several steps that all succeed or all fail together; Sui calls this
a Programmable Transaction Block (PTB). The node's reply says what the transaction did,
including any immediate fills. Fills of resting orders arrive later, in Sui's
*checkpoints*: batches of finalized transactions, about every 225 ms. One worker thread,
`aftermath-perps-oe` (`WorkerVenue`), handles all of it.

| | |
| --- | --- |
| **Products & IDs** | Sui perpetuals (`AFPERPS.BTCUSDCP`, `market_id`) |
| **Transport** | Sui transactions (PTBs) over gRPC v2 (`aftermath-perps-oe` worker) · GraphQL at startup, to find on-chain objects |
| **Auth & gas** | `STRATEGY_PRIVATE_KEY` + an `AuthorityCap` (`ADMIN` or `ASSISTANT`), the on-chain permission to trade the account · Gas in SUI from the wallet's address balance (`max_gas_budget_mist`: `25_000_000` MIST) |
| **Order types** | Post-only GTC, standard GTC, IOC, and FOK (`post_only` not required; Market refused by live config validation) |
| **Client order IDs** | No (`client_order_ids: false`). A cancel needs the venue's `u128` order ID, known only after the ack |
| **Native modify** | Cancel and new order in one PTB (`cancel_orders` + `place_limit_order`). A refused replace keeps the parent; not pipelined |
| **Fills** | Taker: events in our own transaction (`FilledMakerOrders` + `FilledTakerOrder`) · Maker: finalized checkpoints (`CheckpointFeed`, about every 225 ms) |
| **Fees** | Reported per fill (`fills_report_fees: true`); default `-0.5` bps maker (a rebate) / `4.5` bps taker. Paying extra gas raises the taker fee, e.g. to `10` bps |
| **Position & margin** | USDC in an on-chain account (`Account<USDC>`), with a `Position` per market. Starting position from `/api/perpetuals/accounts/positions` |
| **Startup** | Checks the program and market, cancels orders on this market, then creates a missing `Position` and sets optional `leverage`. An order in another market stops startup |
| **Shutdown** | One batched cancel by order ID (`try_cancel_orders`) (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None. Set `order_ttl_ms` so orders expire by themselves; it is **optional and unset by default** |
| **Reconnect & recovery** | Looks up a transaction with an unknown outcome by its ID (digest) before acting on it. A lost checkpoint stream stops the strategy |
| **Market data** | [Aftermath Perps Market Data](../market-data/aftermath-perps.md) |

::: warning Watch out
- **Always set `order_ttl_ms`.** Aftermath has no dead-man switch, so after a crash our orders stay on the book. With `order_ttl_ms`, each order carries an expiry that bounds how long it can outlive the process. It is optional: without it, **orders never expire**.
- **Fills of resting orders arrive late.** They come from finalized checkpoints (`feed_mode: "finalized"`), which Sui's consensus, Mysticeti, produces about every 225 ms. A faster stream that does not wait for checkpoints is built but not usable: `feed_mode: "executed"` (with `stream_url`, via `AftermathExecutedFeed`) fails fast with `FeedError::NotYetAvailable` until Aftermath releases its streaming API.
- **Do not pay extra for gas.** Leave `gas_price_mist` unset, so it follows Sui's standard price for the current epoch (`epoch_RGP`, the reference gas price). Aftermath treats a higher price as a sign of a trader racing to hit stale quotes, and charges a punitive `priority_taker_fee` on taking fills (10 bps on BTCUSD). If the market has priority taking disabled, the transaction fails (`market` code `1004`).
- **An order cannot be canceled until it is on chain.** Cancels (`cancel_orders`, `try_cancel_orders`) take only the venue's `u128` order ID, which Aftermath gives when the order lands (`PostedOrder`; `client_order_ids: false`).
- **Do not put the owner's key on a trading server.** Both the owner's `ADMIN` capability and an agent's `ASSISTANT` capability can trade, but only `ADMIN` can withdraw collateral (`withdraw_collateral`) or manage capabilities. Delegate an `ASSISTANT` one, and set `capability_role: "assistant"` in production.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

These Sui terms come up throughout:

| Term | Meaning |
| --- | --- |
| **Move**, **package**, **module** | Move is Sui's language for on-chain programs. A package is a published program, made of modules |
| **Object** | A piece of on-chain data with its own ID, such as a market or our account. A *shared* object can be used by anyone's transactions |
| **Abort** | A program step failing with a numbered code. It undoes the whole transaction |
| **Digest** | A transaction's ID, known before it is sent |
| **Epoch** | A period of about 24 hours. Sui sets a new reference gas price (RGP) for each |
| **MIST** | The smallest unit of SUI: `1 MIST = 10^-9 SUI` |
| **BCS** | Sui's binary encoding for transactions |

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

Each round of cancels and new orders is one PTB that calls Aftermath's
`clearing_house` module (package v2). A market is a shared `ClearingHouse<USDC>`
object, so every transaction goes through Sui consensus.

### Atomic PTB command order

One strategy cycle is packed into one atomic PTB in this order:

1. **Plain cancels** (`clearing_house::try_cancel_orders`). An order already
   filled or canceled is skipped instead of aborting the batch.
2. **Cancels of the parents of modifies** (`clearing_house::cancel_orders`).
   These abort if any parent is already gone. The cancel and the new order
   therefore happen together or not at all, and a refused replace keeps the
   parent.
3. **Builder fee, if configured** (`account::create_integrator_info` +
   `0x1::option::some`), for a v3 `builder_code` (`integrator_id`,
   `integrator_fee_bps`).
4. **New orders.** `clearing_house::start_session`, one
   `clearing_house::place_limit_order` per order,
   `clearing_house::end_session`, then `clearing_house::share`. The last is
   needed because `start_session` consumes the `ClearingHouse` by value and
   `end_session` returns it.

The low-level PTB builder (`calls.rs`) also exposes:

- `create_market_position` — one-time per-market position initialization on a
  new `Account<USDC>`.
- `set_position_initial_margin_ratio` — leverage / initial margin ratio
  configuration (`leverage_to_margin_ratio_u256`).
- `place_market_order` — market orders inside a session (`SessionOrder::Market`).

### Order types, grid, IDs, and expiration

Aftermath has five order types. The [Trading Primer](../../trading-primer.md#7-quant-jargon-cheat-sheet)
explains maker, taker and time in force.

| Order type | Monte order | What it does |
| --- | --- | --- |
| **Post-Only GTC** (`VenueOrderType::PostOnly`, code `2`) | `OrderType::Limit` + `post_only: true` | Rests as a maker order. Aborts rather than crossing the book |
| **Standard GTC** (`VenueOrderType::Standard`, code `0`) | `OrderType::Limit` + `post_only: false` | Trades what it can immediately and rests the remainder |
| **Immediate-or-Cancel (IOC)** (`VenueOrderType::ImmediateOrCancel`, code `3`) | `OrderType::Ioc`, default `ioc_order_type: "ioc"` | Fills what it can at or better than the limit price; the remainder expires. If nothing fills, it aborts with code 11 |
| **Fill-or-Kill (FOK)** (`VenueOrderType::FillOrKill`, code `1`) | `OrderType::Ioc` with `ioc_order_type: "fok"` | Fills in full at or better than the limit price, or aborts with code 46 |
| **Market** (`clearing_house::place_market_order`) | None: config validation refuses `ioc_order_type: "market"` | Would trade at any price. Built by `calls.rs` only |

- **Why market orders are refused:** they carry no limit price, so nothing bounds
  their fills. The order manager refuses a fill past the strategy's IOC limit
  price, which would leave Monte's position out of step with the chain's.
- **At most one taking order per PTB.** Standard GTC, IOC and FOK orders can take.
  With one per PTB, each immediate fill's `FilledMakerOrders` / `FilledTakerOrder`
  events can only belong to that order.
- **A missed IOC or FOK is `Expired`, not rejected**, so it does not count
  toward the strategy's [reject limits](../../concepts/order-management.md#submit-rejects).
  Its abort still rolls back the cancels and orders in the same transaction.
- **Off-grid prices and sizes are refused locally** (`InvalidPrice` /
  `InvalidSize`), never silently rounded. On-chain values have 9 decimals;
  `tick_size` and `lot_size` are read from
  `ClearingHouse.market_params.core_params` at startup.
- **Order IDs:** each order carries a `u64` client order ID that only goes up.
  `PostedOrder` repeats it, which is how the adapter finds Monte's order.
  Cancels accept only the venue's `u128` ID, so `venue_capabilities("AFPERPS")`
  sets `client_order_ids: false`.
- **Expiry (`order_ttl_ms`):** when set, every order gets
  `expiration_timestamp_ms = now_ms + order_ttl_ms`. When unset, orders never
  expire. Aftermath stops matching an expired order but leaves it on the book
  and emits nothing. The worker therefore reports it `Expired` at the first
  checkpoint past its expiry, and cancels it in its next transaction.
- **No oracle update per order:** an oracle publishes outside prices on chain.
  `start_session` reads the market's two shared `PriceFeedStorage` objects
  directly (found at startup via Sui GraphQL) and checks on chain that the
  prices are fresh.

### Native PTB building vs. HTTP transaction builder API

Aftermath offers an HTTP API that builds transactions
(`POST /api/perpetuals/account/transactions/place-limit-order`). Monte builds them
itself in Rust instead:

- **Speed:** it avoids an HTTP round trip before every order. That took ~0.60 s
  in three measured calls (0.59 s, 0.60 s, 0.60 s), against < 1 ms for local BCS
  encoding.
- **Same result:** for a post-only order, the Move commands are byte-identical
  (package, module, function, type arguments, object inputs with version and
  mutability, and pure arguments).
- **Checked once:** every shared object is validated at startup against live chain
  state.

## Fills and Fees

- **Immediate (taker) fills:** an order that crosses the book emits
  `FilledMakerOrders` and `FilledTakerOrder` in its own transaction's events,
  so these fills are in the reply. The fee
  (`taker_fees + integrator_fee_paid_usd`) is split pro-rata across the fills, so
  `OrderEvent::Filled` reports exact fees (`fills_report_fees: true`). If part
  of a Standard GTC order is left, it emits `PostedOrder` and rests.
- **Passive (maker) fills:** a resting order filled by someone else shows up in a
  later finalized checkpoint, from the worker's `CheckpointFeed` subscription
  (`decode_checkpoint_maker_events`). A cancel or replace is answered before the
  checkpoint with the fills that came before it, so **a fill can follow its
  order's `CancelAccepted`**. A faster stream (`AftermathExecutedFeed`) is
  **coming soon**.
- **Default fees:** **-0.5 bps maker (rebate)** and **4.5 bps taker**, in
  `crates/venues/src/fees.rs` (verified against live mainnet
  `ClearingHouse.market_params.fees_params`).
- **Extra gas raises the fee (RGP toxicity filter):** a gas price strictly above
  Sui's reference gas price (RGP) gets a transaction ordered sooner. Traders pay it
  to hit quotes that have not caught up with the market, which market makers call
  "toxic" flow. Aftermath charges such sessions the market's punitive
  `priority_taker_fee` (10 bps on BTCUSD) on taking fills, or aborts with
  `market` code 1004 if the market disables priority taking.
- **Builder / integrator fees (v3):** an optional `builder_code`
  (`integrator_id`, `integrator_fee_bps`) lets a third-party frontend or bot
  collect its own on-chain fee. It attaches an `account::IntegratorInfo` to
  `start_session`.

## Position and Margin

- **Account model:** margin (the USDC backing the positions) lives in a shared
  `Account<USDC>` object, with a `Position` for each market (dynamic fields).
- **Starting position:** read from Aftermath's
  `POST /api/perpetuals/accounts/positions` (`venue_position`,
  `fetch_account_snapshot_blocking`).
- **Wallet telemetry:** `wallet_balances` / `wallet_telemetry` report the position
  and total USDC collateral, which is the account's plus what is allocated to the
  position (`AftermathBalanceSource`).
- **Unreadable answers are errors.** A position amount or resting order ID the API
  answers in a form that cannot be read is never treated as a flat position.
  Market IDs match in full or shortened (`0x5b5c…`) form.
- **Who may trade the account:** the holder of an
  `AuthorityCap<ACCOUNT, role>`, an on-chain permission object. The owner has
  `ADMIN`. An agent gets `ASSISTANT` from the owner
  (`account::new_assistant_account_cap`, revoked with
  `revoke_assistant_account_cap`). Monte works with either, and reads the role
  from the object. Set `capability_role: "assistant"` (or `"admin"`) to require one
  at startup. Prefer `ASSISTANT` on trading servers, because
  `withdraw_collateral` and managing capabilities need `ADMIN`.

## Startup and Shutdown

At startup, before accepting orders:

1. **Checks the instrument.** It must be the market at `market_id`, resolved the
   way the recorder resolves it (Sui GraphQL and the venue's market list). This
   comes before anything is signed.
2. **Locks the signing address and the Aftermath account,** so no other strategy
   on this host can use them.
3. **Reads the on-chain objects:** `ClearingHouse<USDC>`, `Account<USDC>`,
   `AuthorityCap`, and the two `PriceFeedStorage` objects. The last two are found by
   `storage_id` via Sui GraphQL (`objects_by_type_json`) unless set in the config.
4. **Checks the market.** Refuses to start if the package version does not match
   `Deployment`, if `is_frozen == true`, or if `market_pause_mode != 0` (paused or
   cancel-only). `tick_size` must fit the on-chain grid; the lot size is read
   from the chain.
5. **Reads the position and resting orders**
   (`/api/perpetuals/accounts/positions`). Cancels orders on this market in one
   transaction (`try_cancel_orders`) and confirms the market is clear. A resting
   order in another market stops startup.
6. **Prepares the account,** in a second transaction, only if needed: creates the
   market position if missing (`create_market_position`) and sets `leverage` if
   configured (`set_position_initial_margin_ratio`).

With `submit_enabled: false`, nothing is sent: step 6 is skipped, and an order
already resting on this market stops startup because it cannot be canceled.

**During live trading,** each transaction is valid for two epochs (a `ValidDuring`
window with `through_next_epoch: true`), and the worker refreshes the epoch and
reference gas price every 60 seconds. A long-running strategy therefore crosses the
~24-hour epoch change cleanly.

**On graceful shutdown, or after a fatal error,** the worker cancels all tracked
resting orders with `try_cancel_orders`, within `shutdown_grace_secs` (default 10 s).
It sends this even when local gas accounting shows no free budget (one held for an
ambiguous submit), since only the chain knows the balance. Because there is no
on-chain dead-man switch, also use `order_ttl_ms`, process monitoring and the strategy
kill switch.

## Failures and Recovery

- **Unknown outcomes (ambiguous submits).** A timeout, dropped connection,
  unreadable reply, `ResourceExhausted`, or post-submission `InvalidArgument`
  abort does not say whether the transaction ran (`SubmitError::Ambiguous`). The
  worker never assumes it failed. It asks the same node about the digest
  (`Executor::reconcile`) before reusing the gas budget or changing order state.
  The answer is `Executed`, `Pending`, or `Expired` once the `ValidDuring` epoch
  window passes. With no final answer within `pending_timeout_secs` (default
  `30`), the strategy stops.
- **Gas held back.** The gas budget of a transaction with no definite outcome
  (a `BudgetLease` or `GasCoinLease`) stays reserved until it is reconciled.
- **A lost checkpoint stream stops the strategy.** The worker does not reconnect
  it. It stops, then sweeps its resting orders.
- **Our own orders meeting (self-trade prevention, STP).** A post-only order that
  crosses only our own resting order does **not** abort. Aftermath removes the
  resting order ("expire maker") without emitting `CanceledOrder`, and shows it in
  `FilledMakerOrders` as a fill of zero (`filled_size == 0`,
  `remaining_size == 0`, `canceled_size == resting_size`, reason `6`). The adapter
  emits `OrderEvent::Expired` for it, so Monte never keeps an order that is gone.
- **One bad order undoes its whole batch.** An abort raised placing one order rolls
  back the PTB. That order gets the abort's reason, and every other order in the
  batch is rejected with `BatchRolledBack`, an expected reject. One crossing
  post-only quote therefore does not count once per sibling toward the
  strategy's reject kill switch.
- **Fills Monte did not expect stop the strategy.** This is a maker fill for an
  order the adapter has no record of: one from another client, or left from an
  earlier run that the startup sweep missed. The worker stops and sweeps its
  resting orders, since Monte's position would otherwise drift from the chain's.
- **Dry runs:** set `"submit_enabled": false` to build PTBs without broadcasting.
  In `--live` configs it defaults to `true`, like every other live venue
  (`AftermathPerpsVenueConfig.submit_enabled`). In the code,
  `monte_venues::sui::exec::Executor::new` defaults to `SubmitPolicy::Disabled`,
  and `Transport::execute` requires a `SubmitPermit` that only `Executor::submit`
  can mint (pinned by `compile_fail` doctests).
- **Abort codes:** every known abort code from `clearing_house` v2 bytecode maps
  to a specific `RejectReason`:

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

1. **Pay gas from the SUI address balance (`AddressBalanceGas`), not gas coins.**
   SUI can be held as separate coin objects or as one balance on the address.
   A coin object can be locked by two transactions that use it at once
   (equivocation). With the balance, **order transactions touch zero
   address-owned objects**, so several can be in flight without such locks:
   `AuthorityCap` is a consensus party object, and `ClearingHouse` / `Account` /
   `PriceFeedStorage` are shared. To use it, `gas_data.payment` is empty, and the
   transaction needs a `ValidDuring` epoch expiration and a unique nonce. Sui
   reserves the gas from the balance in each consensus commit.
2. **Trade with an `ASSISTANT` capability.** Both owner (`ADMIN`) and agent
   (`ASSISTANT`) `AuthorityCap` wallets work out of the box. On production
   servers, use an `ASSISTANT` one, so a stolen trading key cannot withdraw
   collateral, and optionally pin `"capability_role": "assistant"`.
3. **Keep `gas_price == epoch_RGP`, for quoting and normal taking.** Leave
   `gas_price_mist` unset (default) and it follows `epoch_RGP` across epochs. A
   higher price activates Aftermath's RGP toxicity filter (`priority_taker_fee`,
   10 bps on BTCUSD, or abort `market` 1004 if disabled). Set a higher fixed
   `gas_price_mist` only when intentionally buying priority ordering in consensus
   (SIP-45, Sui Improvement Proposal 45).
4. **Batch actions in one PTB, up to ~24.** Pack a cycle's plain cancels,
   replaces and new quotes together; returns diminish after ~24 actions. Since
   v138/v139, Sui charges for storage upfront per object and returns **99.99%** of
   it when orders are canceled or filled, so a cancel often earns more than it
   costs. Set `max_gas_budget_mist` to cover the peak upfront storage before
   rebates (default `25_000_000` MIST).
5. **Choose any Sui signing scheme (`SuiAccountSigner`).** Private keys are read
   from env vars and redacted in all `Debug` output.
   - **Ed25519**, the classical scheme: `suiprivkey1...`, Base64 `sui.keystore`, or raw 32-byte hex.
   - **ML-DSA-65**, a post-quantum scheme (made to resist quantum computers): `suiprivkey1...` or Base64.
   - **2-of-2 Hybrid Ed25519 + ML-DSA-65 Multisig**, where both keys must sign (via `pq_private_key_env`).
   - **Sui Address Alias**, which lets a new key sign for an existing address (via `sender_address`).
6. **Always set a finite `order_ttl_ms`** (e.g. `30_000` ms), because Aftermath has
   no built-in dead-man switch and orders otherwise never expire.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the gRPC v2 `ExecuteTransaction` call, after encoding and signing. `send_done_ts` stays empty: the call returns only with the execution result |
| `answer_observed_ts` | When the worker received the execution result, the reconciliation outcome, or the finalized checkpoint event with a maker fill (checkpoints come about every 225 ms) |
| `venue_ts` | The transaction's `timestamp_ms` when reported, or the checkpoint's timestamp for a passive fill or an outside cancel. None for a refusal before the chain |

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
`order_ttl_ms` (unset by default, so orders never expire; always set it),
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
  timed (`send_start_ts` before `execute`, default timing for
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
