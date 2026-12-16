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
| [ATLAS](atlas.md) | Off-chain (Zero) | Perpetual | Signed tx over WS (`/seq/ws`) | No | No | None | [Yes](../market-data/atlas.md) |
| [Based (Atlas)](based.md) | Off-chain (Zero) | Perpetual (spot wired) | Signed REST + `listenKey` WS | Perp only | Yes | `countdownCancelAll` (30 s / 15 s) | [Yes](../market-data/based.md) |
| [Binance](binance.md) | CEX | Spot, perpetual | WS API + User Data Stream | Spot `cancelReplace`; USD-M `modify` | Yes (per symbol) | None | [Yes](../market-data/binance.md) |
| [Bybit](bybit.md) | CEX | Spot, perpetual | V5 Trade WS + Private WS | No | Yes (per symbol) | None | [Yes](../market-data/bybit.md) |
| [Coinbase](coinbase.md) | CEX | Spot | REST (CDP JWT) + `user` WS | No | No (`batch_cancel`) | None | [Yes](../market-data/coinbase.md) |
| [Extended](extended.md) | Off-chain (Arc) | Spot, perpetual | SNIP-12 signed REST + account WS | `cancelId` replace | Yes (`massCancel`) | `deadmanswitch` (30 s) | [Yes](../market-data/extended.md) |
| [Hyperliquid](hyperliquid.md) | Hyperliquid | Perpetual, prediction market (HIP-4) | Signed L1 actions over WS | `batchModify` (pipelined) | No | `scheduleCancel` (30 s) | [Yes](../market-data/hyperliquid.md) |
| [Kraken](kraken.md) | CEX | Spot | Auth WS v2 + REST v0 | No | No (account-wide only) | None | [Yes](../market-data/kraken.md) |
| [Lighter](lighter.md) | Lighter | Perpetual | Signed Schnorr tx over REST + WS | No | Yes (`CancelAllOrders`) | None | [Yes](../market-data/lighter.md) |
| [OKX](okx.md) | CEX | Spot, perpetual | Private WS v5 | In-place `batch-amend-orders` | No | `cancel-all-after` (30 s) | [Yes](../market-data/okx.md) |
| [Polymarket](polymarket.md) | Polygon | Prediction market | EIP-712 REST + User WS | No | Yes (`cancel-market-orders`) | Optional (`/v1/heartbeats`, 5 s) | [Yes](../market-data/polymarket.md) |
| [QFEX](qfex.md) | Off-chain | Perpetual | Trade WS (HMAC) + REST | Yes (`modify_order`) | No | `cancel_on_disconnect` | [Yes](../market-data/qfex.md) |
| [Travix](travix.md) | Off-chain (Monad) | Perpetual | REST + private WS (JWT) | No | No | None | [Yes](../market-data/travix.md) |
| [Uniswap v3 (UNIV3)](univ3.md) | many | Spot (CLMM) | On-chain (`MonteClmmExecutor`) | Atomic `v3ReplaceLimit` | Yes (`v3CancelAll`) | None | [Yes](../market-data/univ3.md) |
| [Uniswap v4 (UNIV4)](univ4.md) | many | Spot (CLMM) | On-chain (`MonteClmmExecutor`) | Atomic `v4ReplaceLimit` | Yes (`v4CancelAll`) | None | [Yes](../market-data/univ4.md) |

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
| [ATLAS](atlas.md) | `atlas-oe`, trading WS + account WS | Instruction key bound by the owner (no gas); account collateral | No | None (rejected at startup) | None |
| [Based (Atlas)](based.md) | `based-oe`, signed REST + `listenKey` WS | `BASED_API_KEY` + `BASED_API_SECRET` (HMAC or Ed25519 PEM, no gas); Atlas USDT margin balance | No | Perp: `PUT /fapi/v1/order` (refused modify keeps parent); Spot: none (rejected at startup) | None |
| [Binance](binance.md) | `binance-oe`, WS API (+ USD-M listenKey) | `BINANCE_API_KEY` + secret (HMAC or Ed25519, no gas); Spot or USD-M wallet | No | Spot `cancelReplace` (`STOP_ON_FAILURE`); USD-M `order.modify` (same IDs); crossing post-only cancels parent on both | None |
| [Bybit](bybit.md) | `bybit-oe`, V5 Trade WS + Private WS | `BYBIT_API_KEY` + `BYBIT_API_SECRET` (no gas); UTA balances | No | None (rejected at startup) | None |
| [Coinbase](coinbase.md) | `coinbase-oe`, REST + `user` WS | CDP API key name + private key (no gas); portfolio spot balances | No | None (rejected at startup) | None |
| [Extended](extended.md) | `extended-oe`, SNIP-12 REST + account WS | `EXTENDED_API_KEY` + Stark key (`STRATEGY_PRIVATE_KEY`, no gas); USDC collateral / spot balances | No | New signed order with `cancelId`; matching-engine reject cancels parent (local/REST reject keeps parent) | None |
| [Hyperliquid](hyperliquid.md) | `hyperliquid-oe`, signed L1 WS | API wallet key for `account_address` (no gas); perp balance (perps) / spot USDC + outcome shares (HIP-4) | No | `batchModify` by cloid (same cloid, pipelined); crossing cancels old | None |
| [Kraken](kraken.md) | `kraken-oe`, Auth WS v2 + REST v0 | `KRAKEN_API_KEY` + base64 secret (no gas); spot balances | No | None (rejected at startup) | None |
| [Lighter](lighter.md) | `lighter-oe`, REST (1 batch in flight) + WS | API key private key (no gas); USDC collateral | No | None (rejected at startup) | None |
| [OKX](okx.md) | `okx-oe`, Private WS v5 | `OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE` (no gas); trading account | No | In-place `batch-amend-orders` (`cxlOnFail: false`); refused keeps parent | None |
| [Polymarket](polymarket.md) | `polymarket-oe`, EIP-712 REST + User WS | EVM key (`STRATEGY_PRIVATE_KEY`) + `POLYMARKET_API_KEY`/`SECRET`/`PASSPHRASE` (no gas); outcome shares + USDC/pUSD | No | None (rejected at startup) | None |
| [QFEX](qfex.md) | `qfex-oe`, Trade WS + REST | HMAC-SHA256 API key (`QFEX_API_KEY`/`QFEX_API_SECRET`, no gas); USDC collateral | No | `modify_order` (non-pipelined, replaces `order_id`; refused keeps parent) | None |
| [Travix](travix.md) | `travix-oe`, REST + private WS | EVM wallet key (`private_key_env`, no gas); USDC collateral | No | None (rejected at startup) | None |
| [Univ3](univ3.md) / [Univ4](univ4.md) | `univ3-oe` / `univ4-oe` (`evm/live.rs`) | Key + chain RPC env var (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, `ELYSIUM_RPC_URL`); pre-funded `MonteClmmExecutor` (EOA holds chain native gas token `MON`/`ETH`/`HYPE`) | Yes | Atomic `v3ReplaceLimit` / `v4ReplaceLimit`; refused replace keeps parent | Swap 350k, place 450k, cancel 400k, replace 650k, cancelAll 200k + 300k/order |

### Fills, Lifecycle & Safety

| Venue | Maker / taker fills | Startup position | Startup resting orders | Shutdown cancels & grace | Fatal-error sweep |
| --- | --- | --- | --- | --- | --- |
| [Kuru2](kuru2.md) | Maker: `KURU2` live stream; taker: receipt | Config (`target_base_quantity`) | Cancelled (own market only) | Packed cancel per order · 5 s | Relay: sweep after last intent expires; direct: left until next start |
| [HelloTrade](hellotrade.md) | Execution reports | Account | Cancelled | One `cancelAll` · 10 s | `cancelAll` on socket, else new session (no reconnect) |
| [Crystal](crystal.md) | Maker: log polling; taker: receipt in chain order | Config (`target_base_quantity`) | Cancelled | Cancel per order · 30 s | Worker sweep from account's own txs |
| [Aftermath Perps](aftermath-perps.md) | Maker: finalized Sui `CheckpointFeed`; taker: tx events (`FilledMakerOrders` + `FilledTakerOrder`) | Account (`/api/perpetuals/accounts/positions`) | Cancelled (other market stops startup) | Batched `try_cancel_orders` by `u128` order ID · 10 s | Worker `try_cancel_orders` sweep (bounded by `order_ttl_ms`) |
| [ATLAS](atlas.md) | `stream.orders` | Account | Cancelled (this writer's orders only; others logged and left) | Cancel per order over HTTP + sweep · 10 s | Per-order cancel + sweep of this writer's orders |
| [Based (Atlas)](based.md) | `ORDER_TRADE_UPDATE` | Balance − `target_base_quantity` (spot) / account (perp) | Cancelled (own symbol only; refuses orders in other symbols) | `DELETE /fapi/v1/allOpenOrders` · 10 s | REST `DELETE /fapi/v1/allOpenOrders` for the symbol |
| [Binance](binance.md) | Spot: `executionReport`; USD-M: `ORDER_TRADE_UPDATE` | Balance − `target_base_quantity` (spot) / account (perp) | Cancelled (other symbol stops startup) | Spot `openOrders.cancelAll`; USD-M `DELETE allOpenOrders` · 10 s | REST cancel-all for the symbol |
| [Bybit](bybit.md) | `execution.<category>` | Account (linear) / balance − `target_base_quantity` (spot) | Cancelled | One REST `cancel-all` · 10 s | REST `cancel-all` for `(category, symbol)` |
| [Coinbase](coinbase.md) | `user` channel (cumulative deltas) | Balance − `target_base_quantity` | Cancelled | Batched `batch_cancel` by order ID · 10 s | REST `batch_cancel` of open orders on product |
| [Extended](extended.md) | Account WS `TRADE` | Account (perp) / balance − `target_base_quantity` (spot) | Cancelled (other market stops startup) | One `massCancel` · 10 s | Worker sends `massCancel` (DMS stays armed) |
| [Hyperliquid](hyperliquid.md) | `userFills` | Account (perp) / `+<enc>` share balance − `target_base_quantity` (HIP-4) | Cancelled | Cancel per order (1 batch) · 10 s | Socket cancels + REST open-orders sweep (`scheduleCancel` fallback) |
| [Kraken](kraken.md) | `executions` channel (`trade`) | Config (`target_base_quantity`) | Cancelled | Cancel per order by `cl_ord_id` · 10 s | Socket `cancel_order` + REST `OpenOrders` sweep |
| [Lighter](lighter.md) | `account_all_trades` | Account | Cancelled | One `CancelAllOrders` · 10 s | Worker sends `CancelAllOrders` |
| [OKX](okx.md) | `orders` channel | Account (perp) / balance − `target_base_quantity` (spot) | Cancelled (other inst stops startup) | Batched by `clOrdId` (chunks of 20) · 10 s | Socket `batch-cancel-orders` + REST sweep (`cancel-all-after` fallback) |
| [Polymarket](polymarket.md) | User WS `trade` (`MATCHED`, deduped) + `/data/trades` | `CONDITIONAL` share balance − `target_base_quantity` | Cancelled (other asset stops startup) | One `DELETE /cancel-market-orders` · 10 s | REST `DELETE /cancel-market-orders` for `(condition_id, token_id)` |
| [QFEX](qfex.md) | `fills` WS (`fill_response`) + `get_user_trades` | Account | Cancelled (other market stops startup) | Per-order WS `cancel_order` · 10 s | Per-order WS `cancel_order` (`cancel_on_disconnect` enabled) |
| [Travix](travix.md) | `v1_orders` + `GET /api/v1/order/trades` | Account | Cancelled (other market stops startup) | Per-order REST `DELETE` + sweep · 10 s | Per-order REST `DELETE` + open-orders sweep |
| [Univ3](univ3.md) / [Univ4](univ4.md) | Maker: auto-burn/collect receipt; taker: `SwapExecuted` | Executor base balance − `target_base_quantity` | Cancelled (`v3CancelAll` / `v4CancelAll`) | One `v3CancelAll` / `v4CancelAll` · 30 s | Worker `sweep_after_fatal` + `v3CancelAll` / `v4CancelAll` |

Every venue takes optional `max_order_quantity` and `max_order_quote_notional` order caps in `venue`. A strategy can trade several venues at once; see [Several Venues](../../operations/live-strategies.md#several-venues).
