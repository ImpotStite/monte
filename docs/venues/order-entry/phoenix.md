# Phoenix Eternal Order Entry

Live trading on Phoenix Eternal, an exchange for perpetuals that runs as a program on
the Solana blockchain. Each order is an instruction to that program, inside a
transaction we sign with a Solana wallet and send to a Solana node over JSON-RPC (using
the repo's own Solana stack). Two sources say what happened: the node reports whether
each transaction landed (`getSignatureStatuses`), and Phoenix's API streams our
account's orders, fills and position (the `traderState` WebSocket).

| | |
| --- | --- |
| **Products & IDs** | USDC-settled perpetuals (`PHOENIX.SOLUSDCP`, venue symbol `SOL`) |
| **Transport** | Signed Solana transactions over JSON-RPC (`sendTransaction` to `rpc_url` plus any `send_urls`) · `traderState` WS (`wss://perp-api.phoenix.trade/v1/ws`; `phoenix-oe` worker) · REST (`GET /v1/view/exchange`, `GET /v1/trader/state/{authority}`) |
| **Auth & gas** | Solana wallet key (`STRATEGY_PRIVATE_KEY`, base58 or a JSON byte array, or `keypair_path`) · SOL for transaction fees, plus a priority fee, fixed or [set from recent fees](#transactions-and-fees) |
| **Order types** | Post-only (`PlaceLimitOrder`, or `PlaceMultiLimitOrder` for 2+ at once), limit GTC (`PlaceLimitOrder`), IOC (`PlaceMarketOrder`) |
| **Client order IDs** | No (`client_order_ids: false`). A cancel sent before the ack waits for the order's ID, which only the stream gives |
| **Native modify** | No (`ModifySupport::Unsupported`). A replace request is refused (`InvalidOrder`) and its parent keeps resting |
| **Fills** | `tradeHistory` rows on the stream. A resting order whose size falls has also filled, even without one. See [Fills and Fees](#fills-and-fees) |
| **Fees** | Reported per fill (USD; negative for a rebate), unless the config sets `maker_fee_bps` / `taker_fee_bps`. A fill known only from an order's size uses the configured or market fee (`fills_report_fees: false`) |
| **Position & margin** | Cross-margin only: subaccount `0`. Starting position from the stream's first snapshot; checked against the fills continuously |
| **Startup** | Checks the market and program, then cancels this market's resting orders with one confirmed `CancelAll`. An order in a market this strategy will not itself clean up stops startup |
| **Shutdown** | Repeats `CancelAll` while any new order's outcome is unknown, then confirms a final one (`shutdown_grace_secs`: `20` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Resubscribes, then checks each outstanding order and the position before trading again. See [below](#recovering-from-a-disconnect) |
| **Market data** | [Phoenix Eternal Market Data](../market-data/phoenix.md) |

::: warning Watch out
- **There is no modify.** Monte refuses replaces, so moving an order takes a cancel and a separate new order. Putting both in one transaction would be unsafe: if the old order had just filled, its cancel (`CancelOrdersById`) would only log and succeed, and the new order would still go on the book. In simulation, a venue with modify `Supported` does not do that.
- **An order cannot be canceled until it appears on the stream.** Before that it has no ID. A cancel sent earlier waits for it, then goes out.
- **A failed send may still have worked.** On a transport error, the node may have taken the transaction, so Monte never signs it again and lets its on-chain status decide. A transaction expires if it has not landed in time (see [Landing](#landing)), and its orders are then refused as `NotSent`.
- **Nothing else may trade on the trader account.** An order on the book that this session did not place, or a position change its fills do not explain for 10 s, stops the strategy.
- **Only cross-margin works,** where one pool of collateral backs all positions. Order entry trades subaccount `0`. Config validation refuses any other `subaccount_index`, and startup refuses a market listed `isolatedOnly`, which takes orders only from isolated subaccounts (each with its own collateral).
- **Not everything has been tested live.** Verified on mainnet: post-only submit (batched), `CancelOrdersById`, `traderState` ack/cancel reconciliation, and graceful shutdown `CancelAll`. Live IOC fills and reconnect recovery are covered only by the in-process fake tests.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

These Solana terms come up throughout:

| Term | Meaning |
| --- | --- |
| **Land** | A transaction lands when it is included in the chain. It can land and still fail |
| **Slot**, **block height** | The chain's clock: a slot is a short time window for one block, and the height counts blocks |
| **Blockhash** | A recent block's ID, put in each transaction. It has a last valid block height, after which the transaction can no longer land |
| **`processed`, `confirmed`, `finalized`** | How settled a transaction is, from least to most |
| **Preflight** | The node's trial run of a transaction before it forwards it |
| **Compute units (CU)** | The work a transaction may use. It fails if it goes over its limit |
| **Lamport** | The smallest unit of SOL: 1 SOL is 1,000,000,000 lamports |
| **PDA** | An account address derived from a program and some seeds, such as our Phoenix trader account |

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | Requests that arrive together are packed into as few transactions as fit, cancels first. See [below](#transactions-and-fees) |
| **Post-only** | Refused if it would cross, never moved to a price that would not (`slide: false`). Two or more go out together. See [below](#post-only-orders) |
| **Limit / IOC** | A limit order trades what crosses and rests what does not. An IOC goes through `PlaceMarketOrder` with a limit price, and its unfilled rest expires. Both abort rather than trade with our own orders (`SelfTradeBehavior::Abort`) |
| **Cancellation** | `CancelOrdersById`, with the order's price in ticks and its sequence number (`(price_in_ticks, order_sequence_number)`). Canceling an order that is gone does nothing, and the order's row on the stream decides the outcome |
| **Modify** | Refused before anything is signed (`InvalidOrder`); the parent keeps resting |
| **Cancel-all** | `CancelAll` names the market's orderbook, so it cancels only this instrument. Each order ends with its own `CancelAccepted`, from the stream's closed rows |
| **Local checks** | Instrument, tick grid (`InvalidPrice`), lot grid (`InvalidSize`), and post-only with IOC (`InvalidOrder`), before anything is signed |
| **Landing** | Only a `confirmed` or `finalized` status decides. See [below](#landing) |
| **Reject mapping** | Program error codes map to reasons. See [below](#reject-mapping) |

### Transactions and fees

Every transaction uses Solana's SIMD-0385 v1 format (`0x81`, up to 4,096 bytes). Its
header carries `priority_fee_lamports`, `compute_unit_limit`, and
`loaded_accounts_data_size_limit`, so there are no `ComputeBudget` instructions.

The **priority fee** is extra SOL paid to be included sooner. It is either fixed, or
set in the background from recent fees (`getRecentPrioritizationFees`) and capped at
`max_priority_fee_lamports`.

Requests that arrive together go out in this order:

1. **Cancels.** Two or more share one `CancelOrdersById`, up to 100 IDs. They get transactions of their own, so a refused order cannot undo a cancel.
2. **Each `CancelAll`, alone.** Two cancel-alls under one blockhash, such as a startup and a shutdown sweep, would otherwise be the same transaction with one signature. Each therefore lowers the compute-unit limit by a step of its own.
3. **Post-only orders.** Two or more share one `PlaceMultiLimitOrder`, up to 20 orders.
4. **Limit and IOC orders.** Up to 4 instructions in a transaction, with at most one taking order.

The node does the retries of a send (`maxRetries` unset).

### Post-only orders

- **A single order** uses `PlaceLimitOrder`. If it would cross, it normally fails preflight at once (`PostOnlyWouldCross`, program error 24577).
- **Two or more** use one `PlaceMultiLimitOrder`. The program silently skips an order it cannot rest, without failing the transaction. Monte learns this when the order never appears on `traderState`, once the stream has reported the slot the transaction landed in. The skipped order is then rejected as `PostOnlyWouldCross`.

### Landing

- **What counts:** only a `confirmed` or `finalized` status. A `processed` status, error or not, may be on a fork (a competing version of the chain) that never confirms.
- **When a transaction is lost:** the chain's confirmed block height has passed its blockhash's last valid height, *and* a search of the node's history, at or beyond that confirmed slot, explicitly does not find it.

### Reject mapping

Errors come from preflight or from the chain (`InstructionError`), and map to reasons
in `reconcile.rs`:

| Error | `RejectReason` |
| --- | --- |
| 24577 | `PostOnlyWouldCross` |
| 24579, 24586, 24596 | `NoFreeSlot` |
| Price-band codes | `InvalidPrice` |
| 24592 | `InvalidSize` |
| 24580, 24584, 24588 (reduce-only violations and an invalid order packet) | `InvalidOrder` |
| Margin, state, and trader codes | `VenueError` |
| Any other transaction error | `Reverted` |
| The node does not know the blockhash | `NotSent` |
| JSON-RPC `-32429` | `RateLimited` |

The error's instruction index names the order that failed. The transaction's other
orders are rejected with `BatchRolledBack`, since one failure undoes the whole
transaction.

## Fills and Fees

The stream reports orders and fills in separate rows of one message, a *delta*. On
connecting, and at least every 30 s, it also sends a *snapshot*: what rests now, with
no fills.

- **Taker fills:** `tradeHistory` rows with `liquidity: taker`. The row's transaction signature leads to the one order in that transaction that can take. (`instructionIndex` counts only Phoenix instructions, not the compute budget's.) A taker row for a transaction this session did not send is fatal.
- **Maker fills:** `tradeHistory` rows with `liquidity: maker`. These do not say which order filled, so Monte works it out. See [below](#matching-maker-fills-to-orders).
- **Fill IDs and times:** `fillId` names the fill, and a repeated one is skipped. The fill's time is the row's `timestamp`, in Unix seconds. Quantities are read as `f64`s and rounded to whole lots, since the indexer prints them through `f64`.
- **Liquidation and ADL are fatal** (a `tradeType` of `liquidation` or `adl`). In both, the exchange closed some of our position itself. ADL, auto-deleveraging, does so to cover another trader's loss.
- **Fees:** a `tradeHistory` fill has its own `fee`, which is used unless the config sets `maker_fee_bps` / `taker_fee_bps`. A fill read from a row's size has none, so it uses the config's fee. Without one in the config, it uses the market's: `makerFee` / `takerFee` (fractions) × 10,000 × the trader's `makerFeeOverrideMultiplier` / `takerFeeOverrideMultiplier`.

### Matching maker fills to orders

A maker row gives only a side (whether `baseQtyAfter` rose from `baseQtyBefore`) and a
price. Each delta's maker rows go to our orders at that side and price:

1. **An order still resting** (an `updated` row) takes the amount its `sizeRemainingLots` fell by.
2. **An order that left the book** (a `closed` row) takes what the maker rows say filled. The rest of it is canceled, or expired if no cancel was asked for. The row repeats the order's last values, so its size alone cannot say whether it filled.
3. **Rows left over** go to orders the delta has no row for, such as one placed and filled within it.

**A fall in size without a maker row is still a fill,** recorded without a fee or venue
time. If a maker row at that side and price comes in a later delta, it is the same
fill, not a new one.

**An order missing from a snapshot** is counted as filled by the amount the position
moved, since a snapshot carries no fills.

The strategy stops when Monte cannot tell what filled, including when:

- No order can take a maker row.
- Several pending placements could own a maker fill. The order they were sent in does not prove the order they landed in.
- After a reconnect or a sequence gap, a limit order appears already partly filled, and its execution price is unknown.
- A snapshot has more than one order gone, or one gone while an IOC or another new order is unresolved.

## Position and Margin

- **Starting position:** `basePositionLots` for the subaccount, from the first stream snapshot. The runtime also reads it over REST for the strategy's starting position.
- **Position check:** after every message and poll, the venue's position is compared with what the fills add up to. A difference lasting longer than 10 s is fatal.
- **Wallet telemetry:** collateral (USDC, from the trader state), the wallet's SOL balance (`getBalance`, for fees), and the instrument position.
- **Margin:** cross-margin only, which on Phoenix is subaccount 0. Isolated subaccounts hold collateral of their own, which order entry neither funds nor reads. A nonzero `subaccount_index` therefore fails config validation, and startup refuses a market listed `isolatedOnly`.

## Startup and Shutdown

Startup, before any order:

1. **Finds the market.** Reads `GET /v1/view/exchange` and finds the market whose symbol names `instrument` (pinned by `asset_id` if relisted). It must be `active` or `postOnly`, and not `isolatedOnly`. `subaccount_index` must be `0`.
2. **Checks the market.** `tick_size` must equal the market's tick, and the listed program ID must be the configured `program_id`. The addresses Phoenix lists for the market's spline (a program account of the market) and global config must be the PDAs the program derives.
3. **Checks our account.** Derives the trader PDA (`["trader", authority, [trader_pda_index, subaccount_index]]`) and reads `GET /v1/trader/state/{authority}?traderPdaIndex=N`. A missing subaccount stops startup: the trader account was never registered or funded.
4. **Clears old orders** (`resting_at_startup`). This market's orders are canceled with one `CancelAll`, which is confirmed landed before the state is read again. Another market may have resting orders only if this strategy will sweep it later, on the same trader, program and REST endpoint.
5. **Subscribes to `traderState`.** Takes the sequence and position from the first snapshot, which must be at least as recent as the startup sweep and show no orders for this market.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Refuses orders not yet sent, then cancels everything on the market. Skipped if nothing is open or unresolved. See the steps below |
| **Fatal error** | Stops the venue first, so the other venues can stop. Then runs the same cleanup, even if the tracker shows no open orders |
| **Dead-man switch** | None: orders rest until canceled if the process dies |

The cleanup:

1. Rejects queued placements, and any still awaiting broadcast, as `NotSent`.
2. Tracks placements already sent. While any is unresolved it could still land, so the worker sends `CancelAll` every 1.5 s, and again whenever fewer remain. After 150 s it reports that cleanup failed.
3. In either case, sends a final `CancelAll` and waits for it to confirm, for up to 10 s or `shutdown_grace_secs` if that is shorter.
4. Waits for the earlier cancel-alls to confirm or expire. For shutdown to succeed they must do so within the same 150 s, because one landing later could cancel the next session's orders.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **WS disconnect or silence (>75 s without a `traderState` message; pongs do not count)** | Recoverable | Resubscribes and verifies the surviving orders and position against REST before resuming. See [below](#recovering-from-a-disconnect) |
| **Stream sequence gap** | Recoverable | A message was missed. Resubscribes for a fresh snapshot |
| **Stream behind a landed transaction** | Fatal after 45 s | A landed transaction's orders, IOCs included, settle 1 s after the stream reports its slot. After 45 s without it (past the 30 s snapshot cadence), the stream has lost the account: cancels and stops |
| **`BlockhashNotFound` on send** | Refused | The order is `NotSent`. The cached blockhash is dropped, so the next send fetches a new one |
| **Transport error on send** | Pending | The transaction's status decides. If it [expires without landing](#landing), the order is `NotSent` |
| **`processed` status with an error** | Pending | Waits for confirmation, or for the transaction to expire and be missing from the node's history |
| **Status unknown for 150 s** | Fatal | Cancels and stops |
| **Unknown resting row, unexplained position, or foreign taker fill** | Fatal | Cancels and stops |
| **Liquidation or ADL fill** | Fatal | Cancels and stops |

### Recovering from a disconnect

The shared recovery manager follows each outstanding order through the reconnect. The
worker refuses new commands meanwhile:

1. Resubscribes and applies the new snapshot. Each subscription numbers its messages from 0, so a snapshot older than the last slot applied is refused and the resubscribe retried.
2. Applies the updates that arrived meanwhile.
3. Checks order sequences, remaining quantities and signed position against REST.
4. Resumes trading only once the manager knows what happened to every order, and the command queue is empty.

A GTC limit order that first appears already partly filled may have taken liquidity at
several prices during the gap. Without that trade history the worker cannot know the
prices or fees, so it stops.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the `sendTransaction` call, after the blockhash fetch and signing. `send_done_ts` stays empty: the call returns only with the node's reply. A cancel held until its order appears on the account starts when it is sent, not when it was requested |
| `receipt_poll_start_ts` | The first poll of the transaction's signature status |
| `answer_observed_ts` | When the worker had the answer: a `traderState` row or trade, a confirmed signature status, or the node's refusal |
| `venue_ts` | A fill's `tradeHistory` `timestamp`, in whole seconds. None for an acknowledgment, cancel, expiry, a fill read only from an order row's size, or a local refusal |

## Configuration

```json
{
  "venue": {
    "type": "Phoenix",
    "instrument": "PHOENIX.SOLUSDCP",
    "tick_size": 0.01,
    "rpc_url": "https://<solana-rpc>",
    "max_priority_fee_lamports": 100000,
    "shutdown_grace_secs": 20
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `PHOENIX.<BASE>USDCP` |
| `tick_size` | Yes | — | Checked against the market's tick at startup |
| `rpc_url` | Yes | — | Solana JSON-RPC (`http(s)://`) for reads, status polls, and sends |
| `send_urls` | No | `[]` | Extra JSON-RPC endpoints each transaction is also sent to |
| `asset_id` | No | — | Pins the listing when a symbol was relisted |
| `rest_url` | No | `https://perp-api.phoenix.trade` | Phoenix API |
| `websocket_url` | No | `wss://perp-api.phoenix.trade/v1/ws` | `traderState` stream |
| `program_id` | No | mainnet program | Base58 Phoenix Eternal program ID |
| `trader_pda_index` | No | `0` | The wallet's trader account index |
| `subaccount_index` | No | `0` | Must be `0`, the cross-margin subaccount: isolated subaccounts are refused |
| `compute_unit_limit` | No | `400000` | Per SIMD-0385 v1 transaction, 2048 to 1400000 (measured ~212k CU for a 10-order `PlaceMultiLimitOrder`, ~101k CU for a 10-order `CancelOrdersById`) |
| `priority_fee_lamports` | No | *(polled)* | Fixed v1 priority fee in total lamports; when unset, polls `getRecentPrioritizationFees` in the background (p75 of non-zero recent slots) |
| `max_priority_fee_lamports` | No | `100000` | Hard ceiling in total lamports (`0.0001 SOL`) on dynamically polled priority fees |
| `skip_preflight` | No | `false` | Faster sends, but a failing order is only known once it lands |
| `commitment` | No | `confirmed` | `processed`, `confirmed`, or `finalized`, for blockhashes and preflight; blockhash expiry is always read at `confirmed` block height |
| `maker_fee_bps`, `taker_fee_bps` | No | market fee × override multiplier | Fees charged to each fill |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Wallet secret key, base58 or a JSON byte array |
| `keypair_path` | No | — | A `solana-keygen` keypair file, instead of `private_key_env` |
| `shutdown_grace_secs` | No | `20` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Per-order base quantity cap |
| `max_order_quote_notional` | No | *(none)* | Per-order quote notional cap |

### Secrets

| Environment variable | Required | Notes |
| --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | Yes (or `private_key_env`, or `keypair_path`) | The wallet's 64-byte secret key: base58 (as Phantom exports it) or a JSON byte array (as `solana-keygen` writes it) |

### Operational caveats

- **One writer per wallet:** the runtime locks `solana-<authority>` (the base58 address, case kept) across processes, and a venue shares its key or `keypair_path` only with other Phoenix venues of the same strategy.
- **Fund the wallet with SOL** for transaction and priority fees, and the trader account with USDC collateral, before starting.
- **Compute budget:** if transactions fail with `ComputationalBudgetExceeded`, raise `compute_unit_limit`.

## Supported Instructions

Byte layouts follow the Phoenix SDK (`rise/rust/ix`): an 8-byte discriminant, `sha256("global:<snake_name>")[..8]`, then the Borsh-encoded arguments. Unit tests pin each instruction's discriminant, payload bytes, and account list (order, signer, and writable flags), and the PDAs against Solana CLI vectors. The builders for instructions order entry does not send are public from `monte_venues::phoenix`; `PlaceLimitOrder` and `PlaceMarketOrder` are built from the adapter's own order packets and stay internal.

| Instruction | Program | Sent by order entry | Builder |
| --- | --- | --- | --- |
| `PlaceLimitOrder` | Phoenix | Yes: single post-only and limit GTC orders | Internal (`instructions.rs`) |
| `PlaceMarketOrder` | Phoenix | Yes: IOC orders | Internal (`instructions.rs`) |
| `PlaceMultiLimitOrder` | Phoenix | Yes: batches of 2+ post-only orders | `MarketAccounts::place_multi_limit_order` |
| `PlaceMultiLimitOrderV2` | Phoenix | No | `MarketAccounts::place_multi_limit_order_v2` (per-order slide and reduce-only, scale-order set id) |
| `CancelOrdersById` | Phoenix | Yes: cancels (coalesced up to 100 per tx) | `MarketAccounts::cancel_orders_by_id` |
| `CancelUpTo` | Phoenix | No | `MarketAccounts::cancel_up_to` (one side, an optional count and tick limit) |
| `CancelAll` | Phoenix | Yes: startup and shutdown | `MarketAccounts::cancel_all` |
| `RegisterTrader` | Phoenix | No | `register_trader` |
| `DepositFunds` | Phoenix | No | `CollateralAccounts::deposit_funds` |
| `WithdrawFunds` | Phoenix | No | `CollateralAccounts::withdraw_funds` (names the exchange's withdraw queue) |
| `TransferCollateral` | Phoenix | No | `CollateralAccounts::transfer_collateral` (source, then destination trader account; on-chain allows any destination, so verify the target PDA) |
| `Deposit` (`EmberDeposit`) | Ember | No | `CollateralAccounts::ember_deposit` (USDC to the canonical collateral token) |
| `Withdraw` (`EmberWithdraw`) | Ember | No | `CollateralAccounts::ember_withdraw` (canonical token to USDC; Rise's tx builder prepends an SPL approval of the Ember state PDA, though the program also self-approves when the wallet owner signs) |

**`PlaceMultiLimitOrder` reconciliation.** The packet carries one `client_order_id` for
all its orders, up to 20 per transaction. The program skips an order that would cross,
exceeds a cap, or is outside the price band, without failing the transaction. All of
these are reported as `PostOnlyWouldCross`. See [Post-only orders](#post-only-orders).

## Implementation Notes

| Component | Path |
| --- | --- |
| Market definitions | `crates/venues/src/phoenix/definition.rs` |
| Order instructions & PDAs | `crates/venues/src/phoenix/order_entry/instructions.rs` |
| Multi-limit order instructions | `crates/venues/src/phoenix/order_entry/multi_limit_order.rs` |
| Account & collateral instructions | `crates/venues/src/phoenix/order_entry/account_instructions.rs` |
| Worker (`phoenix-oe`), sends & status polls | `crates/venues/src/phoenix/order_entry/worker.rs` |
| Order state | `crates/venues/src/phoenix/order_entry/adapter.rs` |
| Stream settlement (acks, fills, closes) | `crates/venues/src/phoenix/order_entry/stream.rs` |
| Wire types | `crates/venues/src/phoenix/order_entry/wire.rs` |
| Reject mapping & startup cancels | `crates/venues/src/phoenix/order_entry/reconcile.rs` |
| Solana signing, transactions & RPC | `crates/venues/src/solana/` |
| Runtime & config wiring | `crates/runtime/src/phoenix.rs`, `crates/config/src/phoenix.rs` |
| Tests | `crates/venues/src/phoenix/order_entry/order_entry_tests.rs` (fake Phoenix REST, JSON-RPC, and `traderState` servers; live mainnet submit/cancel/cancel-all verified) |
