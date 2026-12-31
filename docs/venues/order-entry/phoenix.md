# Phoenix Eternal Order Entry

Live trading on Phoenix Eternal perpetuals on Solana. The adapter signs Phoenix program instructions with a Solana wallet, using the repo's own Solana stack. It sends them as transactions over JSON-RPC, and reads what happened from the Phoenix API's `traderState` WebSocket stream, with `getSignatureStatuses` showing whether each transaction landed.

| | |
| --- | --- |
| **Products & IDs** | USDC-settled perpetuals (`PHOENIX.SOLUSDCP`, venue symbol `SOL`) |
| **Transport** | Signed Solana SIMD-0385 v1 transactions (`0x81`, native priority fee & CU limit in header) over JSON-RPC (`sendTransaction` to `rpc_url` plus any `send_urls`) · `traderState` WS (`wss://perp-api.phoenix.trade/v1/ws`; `phoenix-oe` worker) · REST (`GET /v1/view/exchange`, `GET /v1/trader/state/{authority}`) |
| **Auth & gas** | Solana wallet key (`STRATEGY_PRIVATE_KEY`, base58 or a JSON byte array, or `keypair_path`) · SOL for transaction fees, with v1 `priority_fee_lamports` (fixed or background-polled from `getRecentPrioritizationFees`, clamped to `max_priority_fee_lamports`) |
| **Order types** | Post-only (`PlaceLimitOrder` for a single order, `PlaceMultiLimitOrder` for 2+ orders in a round; never slides), limit GTC (`PlaceLimitOrder` limit packet), IOC (`PlaceMarketOrder` immediate-or-cancel packet) |
| **Client order IDs** | No (`client_order_ids: false`): orders are named by `(price_in_ticks, order_sequence_number)`, which only the stream's order row gives |
| **Native modify** | No (`ModifySupport::Unsupported`): a replace request is refused (`InvalidOrder`) and its parent keeps resting. The order manager sends a cancel and a separate submit |
| **Fills** | `tradeHistory` rows. Taker: by the placing transaction's signature. Maker: by side and price, to the orders whose rows show them filling. A fall in `sizeRemainingLots` no maker row covers is still a fill |
| **Fees** | A `tradeHistory` fill's own `fee` (USD; negative for a rebate), unless the config sets `maker_fee_bps` / `taker_fee_bps`. A fill read only from a row's size is charged the configured fee, by default the market's `makerFee` / `takerFee` times the trader's fee override multiplier (`fills_report_fees: false`) |
| **Position & margin** | Cross-margin only: subaccount `0`. Starting position from the stream's first snapshot; checked against the fills continuously |
| **Startup** | Refuses a nonzero `subaccount_index` and an `isolatedOnly` market. Checks the market, program, and PDAs against the exchange view, cancels this market's resting orders with one confirmed `CancelAll`, refuses orders outside the strategy’s remaining startup sweeps |
| **Shutdown** | Repeat market sweeps while placements are unresolved, then confirm the final `CancelAll` |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Resubscribes and verifies outstanding orders and position through the shared recovery manager. Each subscription numbers its messages from 0, so a snapshot older than the last slot applied is refused and the resubscribe retried. A skipped stream sequence forces a resubscribe |
| **Market data** | [Phoenix Eternal Market Data](../market-data/phoenix.md) |

::: warning Watch out
- **No modify.** `CancelOrdersById` of an order that is no longer on the book logs and succeeds, so a cancel and place in one transaction would rest the new order after its parent filled, unlike a `Supported` modify in simulation. Replaces are refused.
- **No cancel before the ack:** an order has no ID until its row appears on the stream. A cancel sent earlier waits for the row, then goes out.
- **A sent transaction is never signed again.** When a send fails with a transport error, the node may have taken it. Its signature's status then decides what happened. If the chain's block height passes the blockhash's last valid height and the signature still has not landed, its orders are refused as `NotSent`.
- **The session must be the only writer on the trader account.** A resting row it did not place, or a position move its fills do not explain for 10 s, stops the venue.
- **Cross-margin only.** Order entry trades subaccount `0`. Config validation refuses any other `subaccount_index`, and startup refuses a market listed `isolatedOnly`, which takes orders only from isolated subaccounts.
- **Live verification scope:** post-only submit (batched), `CancelOrdersById`, `traderState` ack/cancel reconciliation, and graceful shutdown `CancelAll` have been verified on mainnet; live IOC fills and reconnect recovery are covered by the in-process fake tests.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | Every transaction is a SIMD-0385 v1 transaction (`0x81`, up to 4,096 bytes) carrying `priority_fee_lamports`, `compute_unit_limit`, and `loaded_accounts_data_size_limit` in the message header (no `ComputeBudget` instructions). Requests arriving together go out cancels first (2+ coalesced into one `CancelOrdersById` up to 100 IDs, in transactions of their own so a refused order cannot roll a cancel back), then each `CancelAll` alone, then post-only orders (2+ packed into one `PlaceMultiLimitOrder` up to 20 orders), then limit/IOC orders (up to 4 instructions, at most one taking order per tx). Sends leave retries to the node (`maxRetries` unset) |
| **Post-only** | `slide: false`. A single post-only order uses `PlaceLimitOrder` (fails preflight with `PostOnlyWouldCross`, program error 24577). Batches of 2+ post-only orders use `PlaceMultiLimitOrder`, where silently skipped orders settle as `PostOnlyWouldCross` once the landed slot flushes on `traderState` |
| **Limit / IOC** | Limit packets rest what does not cross. IOC packets go through `PlaceMarketOrder` with a limit price, and their unfilled rest expires. Both use `SelfTradeBehavior::Abort` |
| **Cancellation** | `CancelOrdersById` with the order's ticks and sequence number. A cancel of an order that is gone does nothing, and the order's row decides the outcome |
| **Modify** | Refused before anything is signed (`InvalidOrder`); the parent keeps resting |
| **Cancel-all** | `CancelAll` names the market's orderbook, so it cancels only this instrument. Each order ends with its own `CancelAccepted` from the stream's closed rows. Every `CancelAll` lowers the compute-unit limit by a step of its own, so two cancel-alls under one blockhash (a startup and a shutdown sweep) are distinct transactions, not one signature |
| **Local checks** | Instrument, tick grid (`InvalidPrice`), lot grid (`InvalidSize`), and post-only with IOC (`InvalidOrder`), before anything is signed |
| **Send times** | `send_start_ts` just before `sendTransaction`, after the blockhash fetch and signing. `send_done_ts` when a node answers, which a transport error leaves unset. A cancel waiting for its order's row starts when it goes out |
| **Landing** | Only a `confirmed` or `finalized` status decides: a `processed` status, error or not, may be on a fork that never confirms. A transaction is lost once the chain's confirmed block height passes its blockhash's last valid height and a history search at or beyond that confirmed slot returns an explicit miss |
| **Reject mapping** | Preflight or on-chain `InstructionError` codes map to reasons in `reconcile.rs`: 24577 → `PostOnlyWouldCross`; 24579, 24586, 24596 → `NoFreeSlot`; price-band codes → `InvalidPrice`; 24592 → `InvalidSize`; margin, state, and trader codes → `VenueError`; others → `Reverted`. A blockhash the node does not know is `NotSent`; a JSON-RPC `-32429` is `RateLimited`. The error's instruction index names the failing order, and the transaction's other orders are `BatchRolledBack` |

## Fills and Fees

- **Maker fills:** `tradeHistory` rows with `liquidity: maker` carry no order, only a side (whether `baseQtyAfter` rose from `baseQtyBefore`) and a price. Each delta's maker rows go to its orders of that side and price: an `updated` row whose `sizeRemainingLots` fell takes the difference, and a `closed` row takes what the maker rows say filled and ends the rest as cancelled (or expired, if no cancel was asked for). A `closed` row repeats the order's last values, so its size alone cannot say whether it filled. Maker rows left over go to orders the delta has no row for (one placed and filled within it); a maker row no order can take is fatal. If multiple pending placements could own a maker fill, the worker stops. Send order cannot establish landing order.
- **Size without a maker row:** a fall in `sizeRemainingLots` that no maker row covers is still a fill, without a fee or venue time; a maker row at that side and price in a later delta is the same fill, not a new one. An order gone from a snapshot (after a reconnect), which carries no fills, is filled if the position moved by what it had left. After a reconnect or a sequence gap, a newly visible partial limit order stops the worker if its execution price is unknown. A snapshot with more than one order gone, or with an order gone while an IOC is in flight, cannot say which filled, so it is fatal.
- **Taker fills:** `tradeHistory` rows with `liquidity: taker`, matched by the transaction signature to its one order that can take. (`instructionIndex` counts only Phoenix instructions, not the compute budget's.) A taker row for a transaction this session did not send is fatal.
- **Fill IDs and times:** a row's `fillId` names the fill, and a repeated one is skipped. The fill's time is the row's `timestamp` (Unix seconds), and its quantities are read as `f64`s rounded to whole lots, since the indexer prints them through `f64`.
- **Liquidation and ADL:** a `tradeType` of `liquidation` or `adl` is fatal.
- **Fees:** a `tradeHistory` fill's own `fee`, unless the config sets `maker_fee_bps` / `taker_fee_bps`. Otherwise, and for fills read from a row's size, the default is the exchange view's `makerFee` / `takerFee` (fractions) × 10,000 × the trader's `makerFeeOverrideMultiplier` / `takerFeeOverrideMultiplier`.

## Position and Margin

- **Starting position:** the subaccount's `basePositionLots` in the first stream snapshot (the runtime also reads it over REST for the strategy's starting position).
- **Position check:** after every message and poll, the venue position is compared with what the fills add up to. A difference lasting longer than 10 s is fatal.
- **Wallet telemetry:** collateral (USDC, from the trader state), the wallet's SOL balance (`getBalance`, for fees), and the instrument position.
- **Margin:** cross-margin only. Subaccount 0 is the cross-margin subaccount, and the only one order entry trades. Isolated subaccounts hold collateral of their own, which order entry neither funds nor reads, so a nonzero `subaccount_index` fails config validation and startup refuses a market listed `isolatedOnly`.

## Startup and Shutdown

Startup, before any order:

1. Reads `GET /v1/view/exchange`, finds the market whose symbol names `instrument` (pinned by `asset_id` if relisted), and refuses it unless it is `active` or `postOnly`. It refuses a market listed `isolatedOnly`, and a `subaccount_index` other than `0`.
2. Checks `tick_size` against the market's tick. Checks that the listed program ID is the configured `program_id`, and that the program derives the listed spline and global-config PDAs.
3. Derives the trader PDA (`["trader", authority, [trader_pda_index, subaccount_index]]`) and reads `GET /v1/trader/state/{authority}?traderPdaIndex=N`. It refuses if the subaccount is missing (the trader account was never registered or funded).
4. Runs `resting_at_startup`. Another market may have resting orders only if this strategy will sweep it later on the same trader, program and REST endpoint. This market's orders are cancelled with one `CancelAll`, which is confirmed landed before the state is read again.
5. Subscribes to `traderState` and takes the first snapshot's sequence and position. The snapshot must be at least as recent as the startup sweep and show no orders for this market.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Reject queued placements and any still awaiting broadcast as `NotSent`. Track broadcasts already in flight and sweep the market while placements remain unresolved, every 1.5 s and whenever fewer placements remain. After 150 s of unresolved placements, report cleanup failure. In either case attempt a final confirmed `CancelAll` with a confirmation budget of up to 10 s, capped by `shutdown_grace_secs`. Earlier cancel-all transactions must also confirm or expire within the 150 s deadline for shutdown to succeed. |
| **Fatal error** | Stop the venue first so the other venues can stop. Run the same cleanup even if the tracker shows no open orders. |
| **Dead-man switch** | None: orders rest until cancelled if the process dies |

## Failures and Recovery

The shared recovery manager tracks each outstanding order through the
reconnect. The worker refuses new commands while it applies the new
snapshot, drains buffered updates and checks the REST order sequences,
remaining quantities and signed position. Trading resumes only after the
manager verifies each disposition and the command queue is drained.
A newly observed partial GTC limit order may have taken liquidity at
several prices during the gap. Without that trade history the worker
stops because it cannot infer the execution prices or fees.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **WS disconnect or silence (>75 s without a `traderState` message; pongs do not count)** | Recoverable | Resubscribes and verifies the surviving orders and position against REST before resuming |
| **Stream sequence gap** | Recoverable | Resubscribes for a fresh snapshot |
| **Stream behind a landed transaction** | Fatal after 45 s | A landed transaction's orders, IOCs included, settle 1 s after the stream reports its slot. A stream that has not reached the slot in 45 s (past the 30 s snapshot cadence) has lost the account: cancels and stops |
| **`BlockhashNotFound` on send** | Refused | The order is `NotSent`, and the cached blockhash is dropped so the next send fetches a new one |
| **Transport error on send** | Pending | The signature's status decides. Once the blockhash expires at confirmed height unlanded (rechecked through the node's history), the order is `NotSent` |
| **`processed` status with an error** | Pending | Remains unresolved until confirmation or a fresh history miss after expiry |
| **Status unknown for 150 s** | Fatal | Cancels and stops |
| **Unknown resting row, unexplained position, or foreign taker fill** | Fatal | Cancels and stops |
| **Liquidation or ADL fill** | Fatal | Cancels and stops |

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

**`PlaceMultiLimitOrder` reconciliation.** When 2 or more post-only orders are queued in the same round, order entry packs them into one `PlaceMultiLimitOrder` instruction carrying a packet-level `client_order_id` (`slide: false`, up to 20 orders per transaction). Because the program silently skips crossing, cap-exceeding, or out-of-band post-only orders without failing the transaction, any order in the packet that does not appear on `traderState` once its landed slot flushes is settled as rejected (`PostOnlyWouldCross`). Single post-only orders still use `PlaceLimitOrder` so crossing rejections return immediately in preflight.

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
