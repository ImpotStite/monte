# Uniswap v3 (UNIV3) Order Entry

Live trading on Uniswap v3 CLMM pools across supported EVM chains (Ethereum `1`, Monad `143`, HyperEVM `999`, Base `8453`, Arbitrum One `42161`, and Elysium `99901`) via the owner-only `MonteClmmExecutor` contract for IOC swaps and single-sided LP range limit orders.

| | |
| --- | --- |
| **Products & IDs** | Multi-chain CLMM spot pools (`UNIV3.<chain ID>.<BASE><QUOTE>_<pips>`, e.g. `UNIV3.143.MONUSDC_3000`, `pool_address`) |
| **Transport** | On-chain txs via `MonteClmmExecutor` (`univ3-oe` worker, `evm/live.rs`) |
| **Auth & gas** | EOA private key + per-chain RPC (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, `ELYSIUM_RPC_URL`) · EOA pays native gas (`MON`, `ETH`, or `HYPE`; inventory held in executor) |
| **Order types** | IOC swaps (`v3Swap`) and post-only LP range orders (`v3PlaceLimit`, `post_only: true` required for Quoters) |
| **Client order IDs** | Yes (pre-send `u64` `cloid`, pre-ack cancels supported) |
| **Native modify** | Atomic `v3ReplaceLimit` (refused replace keeps parent) |
| **Fills** | Swaps: `SwapExecuted` receipt · LP limits: auto-burn/collect receipt |
| **Fees** | Swaps: positive `fee_quote` · LP limits: negative `fee_quote` (maker rebate) |
| **Position & margin** | Spot (`target_base_quantity` required); trading tokens pre-funded inside `MonteClmmExecutor` |
| **Startup** | Resolves `chain_id` + factory, sweeps pool via `v3CancelAll`; pending tx stops startup |
| **Shutdown** | One `v3CancelAll` for the pool (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Shared `evm::live` polling (`Swap` logs trigger auto-burn); fatal error runs `sweep_after_fatal` + `v3CancelAll` |
| **Market data** | [Uniswap v3 Market Data](../market-data/univ3.md) |

::: warning Watch out
- **Quotes use the pre-fee pool price grid:** every `Quoter` must set `post_only: true` (enforced atomically on-chain by checking `slot0().tick` inside `MonteClmmExecutor`).
- **Auto-burn race on price reversal:** when any pool `Swap` crosses strictly past a resting range's far edge, the worker submits `v3CancelLimit` to lock in the fill. If price reverses back out before that tx lands, the fill partially or fully unwinds (accrued LP fees are still kept).
- **Pre-funded executor custody:** trading inventory (`token0`, `token1`) must be deposited into `MonteClmmExecutor`, separate from the EOA's native gas balance (`MON`, `ETH`, or `HYPE`).
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### How CLMM limit orders work

- **CLMM, LP, and pips:** a Concentrated Liquidity Market Maker (CLMM) lets liquidity providers (LPs) deposit tokens into a narrow price tick range rather than across all prices; pool fee tiers are expressed in **pips** (`1 pip = 10^-6`, so `_3000` = `0.30%` = `30 bps`).
- **Single-sided LP range = passive limit order:** placing 100% quote below the current tick (buy) or 100% base above it (sell) acts as a passive maker order — as swaps cross the range, the position converts into the other token and earns the pool's swap fee as a maker rebate.
- **Why auto-burn is needed:** unlike an order book, an unburned LP position stays active on the curve, so if price crosses through your range and then reverses back before you burn/collect it, the fill unwinds back into your original token.
- **Prices** use the same pre-fee grid for the book, trades, maker orders, immediate-or-cancel (IOC) limits and fills.
- **Inverted pools:** Uniswap sorts pool tokens by contract address (`token0 < token1`), so when the quote token has the lower address (`token0` = quote, `token1` = base), tick direction and swap flags invert relative to the canonical `<BASE><QUOTE>` pair.

| Order kind | Contract call | Mechanics |
| --- | --- | --- |
| **IOC (`Aggressor`)** | `v3Swap` | `Buy` runs `exactOutput` (`amountSpecified < 0` in v3); `Sell` runs `exactInput` (`amountSpecified > 0` in v3) for `quantity` of the named base, capped at `sqrtPriceLimitX96` (from the pre-fee limit). Inverted pools (`token0` = quote, `token1` = base) flip `zeroForOne` (`Buy` = `true`, `Sell` = `false`) and use reciprocal raw price. |
| **Limit (`Quoter`, `post_only: true`)** | `v3PlaceLimit` | Single-sided LP range of width `range_tick_spacings * tick_spacing` (default `1`) snapped to `tick_spacing`. Straight pools: `Buy` `tickUpper <= price_tick` (`<= currentTick`, 100% `token1` quote), `Sell` `tickLower >= price_tick` (`> currentTick`, 100% `token0` base). Inverted pools reverse tick direction (`Buy` `tickLower > currentTick` depositing `token0` quote, `Sell` `tickUpper <= currentTick` depositing `token1` base, liquidity sized in `token1`, flipped auto-burn far edge). Crossing skips mint and emits `LimitRejected(..., REJECT_POST_ONLY_WOULD_CROSS)` on a confirmed receipt (never reverting) → `PostOnlyWouldCross` |
| **Modify** | `v3ReplaceLimit` | Atomically burns, collects, and mints at the new tick range; if the new range crosses, keeps the parent resting |
| **Cancel** | `v3CancelLimit` | `u64` `cloid` assigned before send enables pre-ack cancels; also submitted automatically on full range crossing (auto-burn) |
| **Cancel-all** | `v3CancelAll` | Removes all active positions on the pool in one transaction |

## Fills and Fees

**Executor upgrade.** Deploy the updated `MonteClmmExecutor` and point
`executor_address` at the funded deployment to enable the on-chain guard.
Monte rejects a sell locally if the known fee would consume the entire input.
If a swap would debit a token without delivering any output, the executor
reverts the transaction. A successful swap with both deltas zero expires.
If an older executor reports a debit without output, Monte stops trading
so the operator can reconcile balances before restarting.

- **Swaps:** `SwapExecuted` reports exact `(amount0, amount1)`; adapter emits pre-fee average execution price and positive `fee_quote`. If an IOC fills only in part, its unfilled remainder is reported `Expired`. If rounding by one raw token unit alone makes a dust fill look worse than its limit, the adapter reports the limit and moves the difference into `fee_quote`.
- **LP limit orders:** fills emit on burn/collect (`LimitCanceled` or `LimitReplaced`) using realized `(amount0, amount1, fee0, fee1)`. Accrued LP fees report as a **negative `fee_quote`** (maker rebate).
- **Simulation** uses the directional input fee carried by the curve, falling back to the instrument's LP fee suffix. The maker rebate approximates LP earnings at the suffix rate. Explicit `fees_bps` overrides replace the corresponding side with a flat rate on pre-fee notional. See [Uniswap pricing and migration](../market-data/univ4.md#using-pre-fee-prices).

## Position and Margin

- **Spot:** `target_base_quantity` is required; starting position = executor named-base balance − `target_base_quantity` (inverted pools return `[named_base, named_quote]` so `venue_starting_positions` always tracks the named base; see [Position At Startup](../../operations/live-strategies.md#position-at-startup)).
- **Executor custody:** `token0` and `token1` live in `MonteClmmExecutor` (read via `balanceOf(executor)` in `wallet_balances`), while the EOA's native gas asset (`MON`, `ETH`, or `HYPE`) is tracked separately via `native_balance`.

## Startup and Shutdown

Startup, before any order:

1. Resolves `chain_id` (from `venue.chain_id` or the second segment of `instrument`, defaulting to `143`), reads the per-chain RPC env var (`RPC_URL`, `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, or `ELYSIUM_RPC_URL`), and validates the pool against the chain's Uniswap v3 factory (or `factory_address` override) via `univ3::definition::fetch_definition`.
2. Refuses accounts with pending transactions.
3. Sweeps any pre-existing active positions on the pool via `v3CancelAll` (`resting_at_startup`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | One `v3CancelAll` for the pool |
| **Shutdown grace** | `shutdown_grace_secs` (default `30` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | `sweep_after_fatal` + `v3CancelAll` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Expected market-move refusals (`PostOnlyWouldCross`, `OrderNotLive`)** | Reject | Emitted as `LimitRejected` on confirmed receipts (never trigger revert escalation) |
| **IOC limit already passed** | None | The executor checks the pool price first and reports a swap of zero, so the order ends `Expired`. An executor deployed without this check reverts, and the order is rejected as `Reverted` |
| **Unexpected on-chain revert** | Reject | Mapped to `RejectReason::Reverted`. The transaction is traced (`debug_traceTransaction`), which delays the reject by up to 2 s, to report `transaction reverted: out of gas`; without a trace, or for another cause, the reason is `transaction reverted` |
| **RPC poll failures** | Retry | Retried by shared [`evm::transport`](../../../crates/venues/src/evm/transport.rs) and [`evm::live`](../../../crates/venues/src/evm/live.rs) worker (off-thread reads, block-cursor polling) |
| **External nonce move or unhealthy state** | Fatal | Runs `sweep_after_fatal` + `v3CancelAll` and stops |

## Configuration

`chain_id` is optional and inferred from `UNIV3.<chain_id>.<PAIR>_<fee>` (defaulting to `143` if omitted); `factory_address` optionally overrides the chain's default factory:

```json
{
  "type": "Univ3",
  "instrument": "UNIV3.143.MONUSDC_3000",
  "chain_id": 143,
  "tick_size": 0.00001,
  "pool_address": "0x...",
  "executor_address": "0x...",
  "range_tick_spacings": 1,
  "target_base_quantity": 1000.0
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `UNIV3.<chain>.<BASE><QUOTE>_<pips>` |
| `chain_id` | No | From `instrument` (`143`) | EVM chain ID (`1`, `143`, `999`, `8453`, `42161`, `99901`) |
| `factory_address` | No | Chain default | Optional Uniswap v3 / compatible factory override |
| `pool_address` | Yes | — | Uniswap v3 pool contract address |
| `executor_address` | Yes | — | Pre-funded `MonteClmmExecutor` contract address |
| `tick_size` | Yes | — | Strategy price step |
| `range_tick_spacings` | No | `1` | Width of LP range orders in `tick_spacing` multiples |
| `gas` | No | [Defaults](#gas) | Gas limits of the transactions, such as `{"place": 700000}` |
| `pending_timeout_secs` | No | Transport default | Timeout waiting on unconfirmed sent txs |
| `target_base_quantity` | Yes | — | Executor named-base balance held when flat |
| `shutdown_grace_secs` | No | `30` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding the EOA signing key |

- **Secrets:** EOA private key (native gas `MON`/`ETH`/`HYPE` only) + per-chain RPC env var (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, `ELYSIUM_RPC_URL`).

### Gas

Every transaction is sent with a fixed gas limit, without asking the node for an
estimate. One that needs more runs out of gas and fails: the order is rejected
with `transaction reverted: out of gas`. Monad charges the whole gas limit, not
the gas used, so a higher limit costs more there on every transaction.

| `venue.gas` field | Default | Covers |
| --- | --- | --- |
| `place` | `650,000` | Placing one post-only order |
| `replace` | `650,000` | Replacing one post-only order |
| `cancel` | `400,000` | Canceling one order, or withdrawing one that has filled |
| `ioc` | `600,000` | One IOC swap, across about 15 initialized ticks |
| `cancel_all_base` | `200,000` | Fixed part of a cancel-all |
| `cancel_all_per_order` | `200,000` | Added for each order the cancel-all burns |

The defaults come from simulated transactions in December 2026. A post-only place needed up to 523k and a replace up to 602k on Monad,
both on ticks where nobody has liquidity yet: the pool must then set up its
storage for the tick, which makes the first order on a tick the dearest. The same
place needed about 445k on Ethereum, Arbitrum, and Base with Uniswap v3. A swap
needs about 28k more for each initialized tick it crosses, so raise `ioc` for
large IOC orders.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Contract | `contracts/MonteClmmExecutor.sol` |
| Shared CLMM core | `crates/venues/src/clmm/{math,abi,venue,live}.rs` |
| UNIV3 adapter & runtime | `crates/venues/src/univ3/oe.rs`, `crates/runtime/src/univ3.rs` |
| Simulator | `QueueModel::Clmm` in `crates/simulator/src/simulator/` |
| Gas limits | Defaults in `ClmmGas` (`crates/venues/src/clmm/venue.rs`); see [Gas](#gas) |
