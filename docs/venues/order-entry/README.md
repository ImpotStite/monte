# Order Entry

How each venue's order entry behaves: how orders reach the venue, what it accepts, where fills come from, and what happens at startup, shutdown, and on failure. Every venue page follows a standard **Order Entry Briefing** layout: an **At a Glance** spec table and **Watch out** callout at the top, **Orders**, **Fills and Fees**, **Position and Margin**, **Startup and Shutdown**, **Failures and Recovery**, and **Configuration** in the middle, and **Implementation Notes** (with collapsible reference details) at the bottom.

- Venue-neutral steps for going live (shadow mode, secrets, wallets, pre-trade checks): [Running Live Strategies](../../operations/live-strategies.md).
- How the live process sends orders and handles order events: [Prod Strategy Architecture](../../architecture/prod-strategy-architecture.md).

| Venue | Matching | Product | Transport | Modify | Cancel-all | Dead-man switch | Market data |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [Kuru (KURU2)](kuru2.md) | Monad | Spot | Relay WS (default) or direct on-chain | Post-only in-place | No | None | [Yes](../market-data/kuru2.md) |
| [HelloTrade](hellotrade.md) | Off-chain (Monad) | Perpetual | EIP-712 signed WS | No | Yes (`cancelAll`) | None | [Yes](../market-data/hellotrade.md) |
| [Crystal](crystal.md) | Monad | Spot | Direct on-chain | In-place `replaceOrder` | No | None | [Yes](../market-data/crystal.md) |
| [Aftermath Perps](aftermath-perps.md) | Sui | Perpetual | Direct on-chain (Sui Move PTBs over gRPC v2) | Atomic PTB `cancel_orders` + `place_limit_order` | No (`try_cancel_orders` batch) | None (`order_ttl_ms` + kill switch) | [Yes](../market-data/aftermath-perps.md) |
| [Arcus](arcus.md) | Off-chain | Perpetual | Signed WS + REST | No | No | `scheduleCancel` (60 s, per market) | [Yes](../market-data/arcus.md) |
| [ATLAS](atlas.md) | Off-chain (Zero) | Perpetual | Signed tx over WS (`/seq/ws`) | No | No | None | [Yes](../market-data/atlas.md) |
| [Based (Atlas)](based.md) | Off-chain (Zero) | Perpetual (spot wired) | Signed REST + `listenKey` WS | Perp only | Yes | `countdownCancelAll` (30 s / 15 s) | [Yes](../market-data/based.md) |
| [Binance](binance.md) | CEX | Spot, perpetual | WS API + User Data Stream | Spot `cancelReplace`; USD-M `modify` | Yes (per symbol) | None | [Yes](../market-data/binance.md) |
| [Bitget](bitget.md) | CEX | Perpetual (USDT-settled, unified account) | Private WS v3 + REST | No | No (`batch-cancel` in chunks of 20) | `countdown-cancel-all` (30 s / 15 s, account-wide) | [Yes](../market-data/bitget.md) |
| [Bybit](bybit.md) | CEX | Spot, perpetual | V5 Trade WS + Private WS | No | Yes (per symbol) | None | [Yes](../market-data/bybit.md) |
| [Coinbase](coinbase.md) | CEX | Spot | REST (CDP JWT) + `user` WS | No | No (`batch_cancel`) | None | [Yes](../market-data/coinbase.md) |
| [EdgeX](edgex.md) | Off-chain | USDC perpetual | Signed REST | No | Yes, per contract | None | [Yes](../market-data/edgex.md) |
| [Extended](extended.md) | Off-chain (Arc) | Spot, perpetual | SNIP-12 signed REST + account WS | `cancelId` replace | Yes (`massCancel`) | `deadmanswitch` (30 s) | [Yes](../market-data/extended.md) |
| [Hyperliquid](hyperliquid.md) | Hyperliquid | Perpetual, prediction market (HIP-4) | Signed L1 actions over WS | `batchModify` (pipelined) | No | `scheduleCancel` (30 s) | [Yes](../market-data/hyperliquid.md) |
| [Kalshi](kalshi.md) | Off-chain | Binary event, perpetual | REST V2/Margin + User WS (Ed25519/RSA-PSS) | Yes (`amend`) | No | None (`cancel_order_on_pause`) | [Yes](../market-data/kalshi.md) |
| [Kraken](kraken.md) | CEX | Spot | Auth WS v2 + REST v0 | No | No (account-wide only) | None | [Yes](../market-data/kraken.md) |
| [Kraken Futures](kraken-futures.md) | CEX | Perps | Unified WS v2 | No | No | None | [Yes](../market-data/kraken-futures.md) |
| [Lighter](lighter.md) | Lighter | Perpetual | Signed tx over WS | No | Yes (`CancelAllOrders`) | None | [Yes](../market-data/lighter.md) |
| [OKX](okx.md) | CEX | Spot, perpetual | Private WS v5 | In-place `batch-amend-orders` | No | `cancel-all-after` (30 s) | [Yes](../market-data/okx.md) |
| [Phoenix Eternal](phoenix.md) | Solana | Perpetual | Signed Solana txs over JSON-RPC + `traderState` WS | No | Yes (`CancelAll`) | None | [Yes](../market-data/phoenix.md) |
| [Polymarket](polymarket.md) | Polygon | Prediction market | EIP-712 REST + User WS | No | Yes (`cancel-market-orders`) | Optional (`/v1/heartbeats`, 5 s) | [Yes](../market-data/polymarket.md) |
| [Ondo Perps](ondo.md) | Off-chain | Perpetual | REST + private WS | No | Market sweep | No | [Yes](../market-data/ondo.md) |
| [QFEX](qfex.md) | Off-chain | Perpetual | Trade WS (HMAC) + REST | Yes (`modify_order`) | No | `cancel_on_disconnect` | [Yes](../market-data/qfex.md) |
| [Travix](travix.md) | Off-chain (Monad) | Perpetual | REST + private WS (JWT) | No | No | None | [Yes](../market-data/travix.md) |
| [Uniswap v3 (UNIV3)](univ3.md) | many | Spot (CLMM) | On-chain (`MonteClmmExecutor`) | Atomic `v3ReplaceLimit` | Yes (`v3CancelAll`) | None | [Yes](../market-data/univ3.md) |
| [Uniswap v4 (UNIV4)](univ4.md) | many | Spot (CLMM) | On-chain (`MonteClmmExecutor`) | Atomic `v4ReplaceLimit` | Yes (`v4CancelAll`) | None | [Yes](../market-data/univ4.md) |

## Reading a venue page

Start with **At a Glance** and **Watch out**. They hold what you need before
running a strategy; the rest is for looking things up. Every page uses these terms:

| Term | Meaning |
| --- | --- |
| **Worker** (`<venue>-oe`) | The thread that sends our orders to this venue and reads its answers |
| **Private stream** | A websocket the venue sends only our own account's order updates and fills on. Market data comes separately |
| **[Ack](../../glossary.md#orders)** | The venue's reply that it accepted an order. A **pre-ack cancel** is one sent before that reply arrives |
| **Client order ID** | An ID we choose and attach to an order before sending it. It lets us recognize the order if the reply is lost. On some venues it also allows a pre-ack cancel; on others, a cancel must wait for the ack |
| **Post-only** | The order must rest on the book. If it would **cross** (trade immediately), the venue refuses it |
| **GTC**, **IOC** | GTC rests until filled or canceled. IOC trades what it can immediately, and the rest expires |
| **Modify**, **parent**, **child** | A modify replaces a resting order (the parent) with a new one (the child) in one request. See [Modifies](../../concepts/order-management.md#modifies) |
| **Local check** | A rule Monte checks before sending, such as minimum size. An order that fails is never sent |
| **Tick**, **lot** | The smallest steps allowed in price and in quantity |
| **Resting orders at startup** | Orders an earlier run left on the book. Startup cancels them before trading |
| **Wallet lock** | Stops a second strategy on the same host from using the same key or account |
| **Sweep** | Canceling everything we have resting in the market, including orders Monte may have lost track of |
| **Grace** | How long shutdown waits for cancels to finish |
| **Dead-man switch** | A timer on the venue's side that cancels our orders if we stop refreshing it, for example after a crash |
| **Recovery** | After a lost connection, asking the venue what happened to each open order, and checking fills and position, before trading again |

In **Failures and Recovery**, **Severity** says what happens to the strategy:

| Severity | Meaning |
| --- | --- |
| **Recoverable** | The worker fixes it, and trading resumes by itself |
| **Backoff** | Sending pauses for a while, then resumes |
| **Fatal** | The strategy cancels its orders and stops. Someone must look before restarting it |

## Comparison

### Reading the comparison

New to trading terms? See the [Trading & Market-Making Primer](../../trading-primer.md), [Order Management](../../concepts/order-management.md), and the [Glossary](../../glossary.md).

- **`post_only` required:** a post-only order rests on the book as a maker and is rejected if it would cross and take liquidity; venues marked `Yes` require every `Quoter` to set `post_only: true` so resting quotes never accidentally pay taker fees or revert.
- **Modify (`keeps parent` vs. cancels parent; `pipelined`):** a native [modify](../../glossary.md#orders) reprices a resting order in one request. If a replacement is rejected (for example, a post-only reprice that would cross), some venues leave the old order resting (`keeps parent`) while others cancel it anyway; `pipelined` means a second modify can be sent before the first answers ([Pipelined modifies](../../concepts/order-management.md#pipelined-modifies)).
- **Dead-man switch:** a venue-side countdown timer refreshed by heartbeats that automatically cancels resting orders if the strategy process crashes or loses connectivity.
- **Spot `target_base_quantity`:** spot venues have no native signed position, so live runs track position as `base balance − target_base_quantity` (the base inventory held when flat; see [Position At Startup](../../operations/live-strategies.md#position-at-startup)).
- **ATLAS vs. Based (Atlas):** both execute on LayerZero's Atlas matching engine; [ATLAS](atlas.md) connects directly to Atlas's native `/seq/ws` with instruction-key signing, while [Based (Atlas)](based.md) goes through Based's Binance-compatible API gateway (adding atomic perp modifies, `countdownCancelAll`, and per-symbol cancel-all).

### Execution, Auth & Orders

| Venue | Worker & transport | Secrets & funds | `post_only` required | Modify behavior | Gas limits |
| --- | --- | --- | --- | --- | --- |
| [Kuru2](kuru2.md) | `kuru2-relay-<n>` (Relay WS, 1/key) or `direct` on-chain | Key + `RPC_URL` + `RECONCILE_RPC_URL`; AccountCore deposit | No | Post-only Quoter only (`replaceBySlotPacked`); refused modify cancels old order | Relay pays; direct: packed 420k + 100k/order, IOC 600k |
| [HelloTrade](hellotrade.md) | `hellotrade-oe`, EIP-712 WS | Key only (no gas); HelloTrade account | No | None (rejected at startup) | None |
| [Crystal](crystal.md) | `crystal-oe` (`evm/live.rs`) | Key + `RPC_URL`; deposits or wallet (`deposited_balances`) | Yes | One `replaceOrder`, same cloid; refused replace keeps parent | Limit/replace 350k, cancel 250k, IOC 600k |
| [Aftermath Perps](aftermath-perps.md) | `aftermath-perps-oe`, Sui Move PTBs over gRPC v2 | `STRATEGY_PRIVATE_KEY` (Ed25519/ML-DSA-65/Hybrid) + `grpc_url`; `Account<USDC>` + SUI `AddressBalanceGas` | No | Atomic PTB `cancel_orders` + `place_limit_order`; refused replace keeps parent | `max_gas_budget_mist` (default 25M MIST); `gas_price_mist` defaults to `epoch_RGP` |
| [Arcus](arcus.md) | `arcus-oe`, signed WS + REST | Ed25519 API key (`STRATEGY_PRIVATE_KEY`, no gas); USDG collateral | No | None (rejected at startup) | None |
| [ATLAS](atlas.md) | `atlas-oe`, trading WS + account WS | Instruction key bound by the owner (no gas); account collateral | No | None (rejected at startup) | None |
| [Based (Atlas)](based.md) | `based-oe`, signed REST + `listenKey` WS | `BASED_API_KEY` + `BASED_API_SECRET` (HMAC or Ed25519 PEM, no gas); Atlas USDT margin balance | No | Perp: `PUT /fapi/v1/order` (refused modify keeps parent); Spot: none (rejected at startup) | None |
| [Binance](binance.md) | `binance-oe`, WS API (+ USD-M listenKey) | `BINANCE_API_KEY` + secret (HMAC or Ed25519, no gas); Spot or USD-M wallet | No | Spot `cancelReplace` (`STOP_ON_FAILURE`); USD-M `order.modify` (same IDs); crossing post-only cancels parent on both | None |
| [Bitget](bitget.md) | `bitget-oe`, Private WS v3 + REST | `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE` (no gas); unified trading account | No | None (rejected at startup) | None |
| [Bybit](bybit.md) | `bybit-oe`, V5 Trade WS + Private WS | `BYBIT_API_KEY` + `BYBIT_API_SECRET` (no gas); UTA balances | No | None (rejected at startup) | None |
| [Coinbase](coinbase.md) | `coinbase-oe`, REST + `user` WS | CDP API key name + private key (no gas); portfolio spot balances | No | None (rejected at startup) | None |
| [EdgeX](edgex.md) | `edgex-oe`, REST | API credentials and trading key, USDC collateral | No | Cancel and submit | None |
| [Extended](extended.md) | `extended-oe`, SNIP-12 REST + account WS | `EXTENDED_API_KEY` + Stark key (`STRATEGY_PRIVATE_KEY`, no gas); USDC collateral / spot balances | No | New signed order with `cancelId`; matching-engine reject cancels parent (local/REST reject keeps parent) | None |
| [Hyperliquid](hyperliquid.md) | `hyperliquid-oe`, signed L1 WS | API wallet key for `account_address` or `vault_address` (no gas); perp balance (perps) / spot USDC + outcome shares (HIP-4) | No | `batchModify` by cloid (same cloid, pipelined); crossing cancels old | None |
| [Kalshi](kalshi.md) | `kalshi-oe`, REST V2/Margin + User WS | Ed25519 or RSA-PSS key (`KALSHI_API_KEY_ID`/`KALSHI_PRIVATE_KEY_PEM`, no gas); USD cash | No | `amend` (non-pipelined, replaces `order_id`) | None (`cancel_order_on_pause`) |
| [Kraken](kraken.md) | `kraken-oe`, Auth WS v2 + REST v0 | `KRAKEN_API_KEY` + base64 secret (no gas); spot balances | No | None (rejected at startup) | None |
| [Kraken Futures](kraken-futures.md) | `kraken-futures-oe`, Unified WS v2 | `KRAKEN_API_KEY` + base64 secret | No | None | None |
| [Lighter](lighter.md) | `lighter-oe`, signed tx over WS (up to 16 in flight per key) | API key private key (no gas); USDC collateral | No | None (rejected at startup) | None |
| [OKX](okx.md) | `okx-oe`, Private WS v5 | `OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE` (no gas); trading account | No | In-place `batch-amend-orders` (`cxlOnFail: false`); refused keeps parent | None |
| [Phoenix Eternal](phoenix.md) | `phoenix-oe`, Solana JSON-RPC sends + `traderState` WS | Solana wallet key (`STRATEGY_PRIVATE_KEY` base58 / JSON bytes, or `keypair_path`) + `rpc_url`; USDC collateral in the trader account, SOL for fees | No | No (a cancel of a filled order only logs, so a cancel + place would still rest the child); replaces refused | `compute_unit_limit` (default 400k); optional `compute_unit_price_micro_lamports` |
| [Polymarket](polymarket.md) | `polymarket-oe`, EIP-712 REST + User WS | EVM key (`STRATEGY_PRIVATE_KEY`) + `POLYMARKET_API_KEY`/`SECRET`/`PASSPHRASE` (no gas); outcome shares + USDC/pUSD | No | None (rejected at startup) | None |
| [Ondo Perps](ondo.md) | `ondo-oe`, REST + WS | HMAC-SHA256 API credentials | No | Unsupported | None |
| [QFEX](qfex.md) | `qfex-oe`, Trade WS + REST | HMAC-SHA256 API key (`QFEX_API_KEY`/`QFEX_API_SECRET`, no gas); USDC collateral | No | `modify_order` (non-pipelined, replaces `order_id`; refused keeps parent) | None |
| [Travix](travix.md) | `travix-oe`, REST + private WS | EVM wallet key (`private_key_env`, no gas); USDC collateral | No | None (rejected at startup) | None |
| [Univ3](univ3.md) / [Univ4](univ4.md) | `univ3-oe` / `univ4-oe` (`evm/live.rs`) | Key + chain RPC env var (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, `ELYSIUM_RPC_URL`); pre-funded `MonteClmmExecutor` (EOA holds chain native gas token `MON`/`ETH`/`HYPE`) | Yes | Atomic `v3ReplaceLimit` / `v4ReplaceLimit`; refused replace keeps parent | Swap 350k, place 450k, cancel 400k, replace 650k, cancelAll 200k + 300k/order |

### Fills, Lifecycle & Safety

| Venue | Maker / taker fills | Startup position | Startup resting orders | Shutdown cancels & grace | Fatal-error sweep |
| --- | --- | --- | --- | --- | --- |
| [Kuru2](kuru2.md) | Maker: `KURU2` live stream; taker: receipt | Config (`target_base_quantity`) | Cancelled (own market only) | Packed cancel per order · 5 s | Relay: sweep after last intent expires; direct: left until next start |
| [HelloTrade](hellotrade.md) | Execution reports | Account | Cancelled | One `cancelAll` · 10 s | `cancelAll` on socket, else new session |
| [Crystal](crystal.md) | Maker: log polling; taker: receipt in chain order | Config (`target_base_quantity`) | Cancelled | Cancel per order · 30 s | Worker sweep from account's own txs |
| [Aftermath Perps](aftermath-perps.md) | Maker: finalized Sui `CheckpointFeed`; taker: tx events (`FilledMakerOrders` + `FilledTakerOrder`) | Account (`/api/perpetuals/accounts/positions`) | Cancelled (other market stops startup) | Batched `try_cancel_orders` by `u128` order ID · 10 s | Worker `try_cancel_orders` sweep (bounded by `order_ttl_ms`) |
| [Arcus](arcus.md) | `userFills` + `GET /v1/fills` | Account | Cancelled (other market stops startup) | Per-order REST cancel + sweep · 10 s | Per-order REST cancel + sweep (dead-man switch stays armed if orders may remain) |
| [ATLAS](atlas.md) | `stream.orders` | Account | Cancelled (this writer's orders only; another writer's order in this market stops startup, and orders in other markets are left) | Cancel per order over HTTP + sweep · 10 s | Per-order cancel + sweep of this writer's orders |
| [Based (Atlas)](based.md) | `ORDER_TRADE_UPDATE` | Balance − `target_base_quantity` (spot) / account (perp) | Cancelled (own symbol only; refuses orders in other symbols) | `DELETE /fapi/v1/allOpenOrders` · 10 s | REST `DELETE /fapi/v1/allOpenOrders` for the symbol |
| [Binance](binance.md) | Spot: `executionReport`; USD-M: `ORDER_TRADE_UPDATE` | Balance − `target_base_quantity` (spot) / account (perp) | Cancelled (other symbol stops startup) | Spot `openOrders.cancelAll`; USD-M `DELETE allOpenOrders` · 10 s | REST cancel-all for the symbol |
| [Bitget](bitget.md) | `order` + `fill` channels (`execId`), REST `fills` on recovery | Account | Cancelled (an order on any other market stops startup) | Batched `batch-cancel` by `clientOid` (chunks of 20) + REST sweep · 10 s | REST `cancel-symbol-order` + `unfilled-orders` sweep (dead-man switch stays armed if orders remain) |
| [Bybit](bybit.md) | `execution.<category>` | Account (linear) / balance − `target_base_quantity` (spot) | Cancelled | One REST `cancel-all` · 10 s | REST `cancel-all` for `(category, symbol)` |
| [Coinbase](coinbase.md) | `user` channel (cumulative deltas) | Balance − `target_base_quantity` | Cancelled | Batched `batch_cancel` by order ID · 10 s | REST `batch_cancel` of open orders on product |
| [EdgeX](edgex.md) | REST fill history | Account | Cancel own and refuse foreign | Contract cancel-all · 10 s | Cancel and recheck |
| [Extended](extended.md) | Account WS `TRADE` | Account (perp) / balance − `target_base_quantity` (spot) | Cancelled (other market stops startup) | One `massCancel` · 10 s | Worker sends `massCancel` (DMS stays armed) |
| [Hyperliquid](hyperliquid.md) | `userFills` | Account (perp) / `+<enc>` share balance − `target_base_quantity` (HIP-4) | Cancelled | Cancel per order (batches of 50) · 10 s | Socket cancels + REST open-orders sweep (`scheduleCancel` fallback) |
| [Kalshi](kalshi.md) | User WS `fill` + `GET .../fills` | Account (events minus `target_base_quantity`) | Cancelled (other ticker stops startup) | Per-order REST `DELETE` · 10 s | Per-order REST `DELETE` |
| [Kraken](kraken.md) | `executions` channel (`trade`) | Config (`target_base_quantity`) | Cancelled | Cancel per order by `cl_ord_id` · 10 s | Socket `cancel_order` + REST `OpenOrders` sweep |
| [Kraken Futures](kraken-futures.md) | `executions` trade | `positions` snapshot | Cancelled | Client UUID · 10 s | Fresh WS sweep |
| [Lighter](lighter.md) | `account_all_trades` | Account | Cancelled | One `CancelAllOrders` · 10 s | Worker sends `CancelAllOrders` |
| [OKX](okx.md) | `orders` channel | Account (perp) / balance − `target_base_quantity` (spot) | Cancelled (other inst stops startup) | Batched by `clOrdId` (chunks of 20) · 10 s | Socket `batch-cancel-orders` + REST sweep (`cancel-all-after` fallback) |
| [Phoenix Eternal](phoenix.md) | `tradeHistory` rows: taker by signature, maker by side and price to the order rows that show them (a row's falling size without one is still a fill) | Account (`traderState` snapshot) | Cancelled with one confirmed `CancelAll` (other market stops startup) | One `CancelAll` · 20 s | Best-effort `CancelAll` (10 s) |
| [Polymarket](polymarket.md) | User WS `trade` (`MATCHED`, deduped) + `/data/trades` | `CONDITIONAL` share balance − `target_base_quantity` | Cancelled (other asset stops startup) | One `DELETE /cancel-market-orders` · 10 s | REST `DELETE /cancel-market-orders` for `(condition_id, token_id)` |
| [Ondo Perps](ondo.md) | `fillsPerps` | Account | Cancelled, other market stops startup | Individual cancels and sweep, 15 s | REST market sweep |
| [QFEX](qfex.md) | `fills` WS (`fill_response`) + `get_user_trades` | Account | Cancelled (other market stops startup) | Per-order WS `cancel_order` · 10 s | Per-order WS `cancel_order` (`cancel_on_disconnect` enabled) |
| [Travix](travix.md) | `v1_orders` + `GET /api/v1/order/trades` | Account | Cancelled (other market stops startup) | Per-order REST `DELETE` + sweep · 10 s | Per-order REST `DELETE` + open-orders sweep |
| [Univ3](univ3.md) / [Univ4](univ4.md) | Maker: auto-burn/collect receipt; taker: `SwapExecuted` | Executor base balance − `target_base_quantity` | Cancelled (`v3CancelAll` / `v4CancelAll`) | One `v3CancelAll` / `v4CancelAll` · 30 s | Worker `sweep_after_fatal` + `v3CancelAll` / `v4CancelAll` |

Every venue takes optional `max_order_quantity` and `max_order_quote_notional` order caps in `venue`. A strategy can trade several venues at once; see [Several Venues](../../operations/live-strategies.md#several-venues).
