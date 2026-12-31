# Uniswap v4 (UNIV4) Order Entry

Live trading on Uniswap v4 CLMM pools across supported EVM chains (Ethereum `1`, Monad `143`, HyperEVM `999`, Base `8453`, Arbitrum One `42161`, and Elysium `99901`) via `MonteClmmExecutor` calling the configured chain's `PoolManager` (e.g. Monad's `0x188d586ddcf52439676ca21a244753fa19f9ea8e`) through `unlock` / `unlockCallback`.

| | |
| --- | --- |
| **Products & IDs** | Multi-chain v4 CLMM spot pools (`UNIV4.<chain ID>.<BASE><QUOTE>_<pips>`, e.g. `UNIV4.143.MONUSDC_500`, `PoolKey` fields) · hooked and dynamic-fee pools refused |
| **Transport** | On-chain txs via `MonteClmmExecutor` (`univ4-oe` worker, `evm/live.rs`) |
| **Auth & gas** | EOA private key + per-chain RPC (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, `ELYSIUM_RPC_URL`) · EOA pays native gas (`MON`, `ETH`, or `HYPE`; inventory including native asset held in executor) |
| **Order types** | IOC swaps (`v4Swap`) and post-only LP range orders (`v4PlaceLimit`, `post_only: true` required for Quoters) |
| **Client order IDs** | Yes (pre-send `u64` `cloid` as v4 position `salt`, pre-ack cancels supported) |
| **Native modify** | Flash-accounting atomic `v4ReplaceLimit` (nets deltas in 1 `unlock()`, refused keeps parent) |
| **Fills** | Swaps: `SwapExecuted` receipt · LP limits: auto-burn/collect receipt |
| **Fees** | Swaps: positive `fee_quote` · LP limits: negative `fee_quote` (maker rebate) |
| **Position & margin** | Spot (`target_base_quantity` required); trading tokens (including native `MON`/`ETH`/`HYPE`) pre-funded inside `MonteClmmExecutor` |
| **Startup** | Resolves `chain_id` + `PoolManager`, validates `PoolKey`, sweeps pool via `v4CancelAll`; pending tx stops startup |
| **Shutdown** | One `v4CancelAll` for the pool (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Shared `evm::live` polling (`PoolManager` `Swap` logs trigger auto-burn); fatal error runs `sweep_after_fatal` + `v4CancelAll` |
| **Market data** | [Uniswap v4 Market Data](../market-data/univ4.md) |

::: warning Watch out
- **Quotes use the pre-fee pool price grid:** every `Quoter` must set `post_only: true` (enforced atomically inside `unlockCallback` via `slot0().tick`). Hooked and dynamic-fee pools are refused at startup.
- **Auto-burn race on price reversal:** when any pool `Swap` crosses strictly past a resting range's far edge, the worker submits `v4CancelLimit` to lock in the fill. If price reverses back out before that tx lands, the fill partially or fully unwinds (accrued LP fees are still kept).
- **Pre-funded executor custody isolates the native gas asset:** trading native currency (`MON`, `ETH`, or `HYPE` when `currency0 == address(0)`) lives inside `MonteClmmExecutor` so EOA gas payments never drift `venue_position`.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### How CLMM limit orders work (and what v4 adds)

Uniswap v4 uses the same Concentrated Liquidity Market Maker (CLMM) limit-order model as [Uniswap v3](univ3.md#how-clmm-limit-orders-work): fee tiers are in **pips** (`10^-6`, e.g. `_500` = `5 bps`), a single-sided LP tick range acts as a passive maker limit order earning swap fees as rebates, an unburned fill unwinds if price reverses (motivating auto-burn), the simulator matches directly on the pre-fee pool tick grid, and address-sorted `currency0 < currency1` produces inverted pools when quote sorts first. Two v4-specific mechanics matter here:

- **Hooks are refused:** v4 pools can attach arbitrary smart-contract callbacks ("hooks") that alter swap math or charge dynamic fees, so startup refuses hooked and dynamic-fee pools because `MonteClmmExecutor` and `QueueModel::Clmm` assume standard constant-fee AMM math.
- **Flash accounting:** instead of transferring tokens in and out on every step, `PoolManager` tracks net token deltas inside a single `unlock()` callback — so `v4ReplaceLimit` burns the old LP range and mints the new one, settling only the net token difference in one transfer.

| Order kind | Contract call | Mechanics |
| --- | --- | --- |
| **IOC (`Aggressor`)** | `v4Swap` | `Buy` runs `exactOutput` (`amountSpecified > 0`); `Sell` runs `exactInput` (`amountSpecified < 0`) for named base, capped at `sqrtPriceLimitX96` (from the pre-fee limit). Inverted pools (`currency0` = quote) flip `zeroForOne` (`Buy` = `true`, `Sell` = `false`) and use reciprocal raw price |
| **Limit (`Quoter`, `post_only: true`)** | `v4PlaceLimit` | Single-sided LP range (`salt = bytes32(uint256(cloid))`, width `range_tick_spacings * tick_spacing`, default `1`). Straight pools: `Buy` `tickUpper <= price_tick` (100% `currency1`), `Sell` `tickLower >= price_tick` (100% `currency0`). Inverted pools reverse tick direction (`Buy` `tickLower > currentTick` in `currency0`, `Sell` `tickUpper <= currentTick` in `currency1`, liquidity sized in `currency1`, flipped auto-burn edge). Crossing skips mint and emits `LimitRejected(..., REJECT_POST_ONLY_WOULD_CROSS)` on a confirmed receipt → `PostOnlyWouldCross` |
| **Modify** | `v4ReplaceLimit` | Flash-accounting burn + mint in a single `unlock()`, netting token deltas before settling; refused replace keeps parent resting |
| **Cancel** | `v4CancelLimit` | `u64` `cloid` enables pre-ack cancels; also submitted automatically on full range crossing (auto-burn) |
| **Cancel-all** | `v4CancelAll` | Removes all active positions on the pool in a single `unlock()` |

## Fills and Fees

**Executor upgrade.** Deploy the updated `MonteClmmExecutor` and point
`executor_address` at the funded deployment to enable the on-chain guard.
Monte rejects a sell locally if the known fee would consume the entire input.
If a swap would debit a token without delivering any output, the executor
reverts the transaction. A successful swap with both deltas zero expires.
If an older executor reports a debit without output, Monte stops trading
so the operator can reconcile balances before restarting.

- **Swaps:** `SwapExecuted` reports exact `(amount0, amount1)`; adapter emits pre-fee average execution price and positive `fee_quote`. If an IOC fills only in part, its unfilled remainder is reported `Expired`. If rounding by one raw token unit alone makes a dust fill look worse than its limit, the adapter reports the limit and moves the difference into `fee_quote`. The pool’s `Swap` log supplies the combined LP and protocol fee. If absent, the adapter uses the directional protocol fee read from `slot0` at startup.
- **LP limit orders:** fills emit on burn/collect (`LimitCanceled` or `LimitReplaced`) using realized `(amount0, amount1, fee0, fee1)`. Accrued LP fees report as a **negative `fee_quote`** (maker rebate).
- **Simulation** uses the directional input fee carried by the curve, falling back to the instrument's LP fee suffix. The maker rebate approximates LP earnings at the suffix rate. Explicit `fees_bps` overrides replace the corresponding side with a flat rate on pre-fee notional. See [Uniswap pricing and migration](../market-data/univ4.md#using-pre-fee-prices).

## Position and Margin

- **Spot:** `target_base_quantity` is required; starting position = executor named-base balance − `target_base_quantity` (inverted pools return `[named_base, named_quote]` so `venue_starting_positions` always tracks the named base; see [Position At Startup](../../operations/live-strategies.md#position-at-startup)).
- **Executor custody:** trading balances live in `MonteClmmExecutor` (`eth_getBalance(executor)` for the chain's native asset `MON`/`ETH`/`HYPE` at `address(0)`, `balanceOf(executor)` for ERC-20s), while EOA native gas is reported separately via `native_balance`.

## Startup and Shutdown

Startup, before any order:

1. Resolves `chain_id` (from `venue.chain_id` or the second segment of `instrument`, defaulting to `143`), reads the per-chain RPC env var (`RPC_URL`, `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, or `ELYSIUM_RPC_URL`), and validates `PoolKey` against the chain's `PoolManager` (or `pool_manager_address` override) via `univ4::definition::fetch_definition` (refuses hooked or dynamic-fee pools).
2. Refuses accounts with pending transactions.
3. Sweeps any pre-existing active positions on the pool via `v4CancelAll` (`resting_at_startup`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | One `v4CancelAll` for the pool |
| **Shutdown grace** | `shutdown_grace_secs` (default `30` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | `sweep_after_fatal` + `v4CancelAll` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Expected market-move refusals (`PostOnlyWouldCross`, `OrderNotLive`)** | Reject | Emitted as `LimitRejected` on confirmed receipts (never trigger revert escalation) |
| **IOC limit already passed** | None | The executor checks the pool price first and reports a swap of zero, so the order ends `Expired`. An executor deployed without this check reverts, and the order is rejected as `Reverted` |
| **Unexpected on-chain revert** | Reject | Mapped to `RejectReason::Reverted`. The transaction is traced (`debug_traceTransaction`), which delays the reject by up to 2 s, to report `transaction reverted: out of gas`; without a trace, or for another cause, the reason is `transaction reverted` |
| **RPC poll failures** | Retry | Retried by shared [`evm::transport`](../../../crates/venues/src/evm/transport.rs) and [`evm::live`](../../../crates/venues/src/evm/live.rs) worker polling `PoolManager` `Swap` logs filtered to `pool_id` for auto-burn detection |
| **External nonce move or unhealthy state** | Fatal | Runs `sweep_after_fatal` + `v4CancelAll` and stops |

## Configuration

`chain_id` is optional and inferred from `UNIV4.<chain_id>.<PAIR>_<fee>` (defaulting to `143` if omitted); `pool_manager_address` optionally overrides the chain's default `PoolManager`:

```json
{
  "type": "Univ4",
  "instrument": "UNIV4.143.MONUSDC_500",
  "chain_id": 143,
  "tick_size": 0.00001,
  "currency0": "0x0000000000000000000000000000000000000000",
  "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
  "fee": 500,
  "tick_spacing": 10,
  "executor_address": "0x...",
  "range_tick_spacings": 1,
  "target_base_quantity": 1000.0
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `UNIV4.<chain>.<BASE><QUOTE>_<pips>` |
| `chain_id` | No | From `instrument` (`143`) | EVM chain ID (`1`, `143`, `999`, `8453`, `42161`, `99901`) |
| `pool_manager_address` | No | Chain default | Optional `PoolManager` contract override |
| `currency0` | Yes | — | Token0 address (`0x000...000` for native `MON`/`ETH`/`HYPE`) |
| `currency1` | Yes | — | Token1 address |
| `fee` | Yes | — | Pool fee in pips |
| `tick_spacing` | Yes | — | Pool tick spacing |
| `hooks` | No | `0x000...000` | Must be zero address (hooked pools are refused) |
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

The defaults come from simulated transactions in December 2026. A post-only place needed up to 463k and a replace up to 519k on Monad's MON/USDC 0.05% pool,
both on ticks where nobody has liquidity yet: the pool must then set up its
storage for the tick, which makes the first order on a tick the dearest. The same
place needed about 445k on Ethereum, Arbitrum, and Base with Uniswap v3. A swap
needs about 28k more for each initialized tick it crosses, so raise `ioc` for
large IOC orders.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Contract | `contracts/MonteClmmExecutor.sol` (chain `PoolManager` defaults in `crates/venues/src/clmm/mod.rs`, e.g. Monad `0x188d586ddcf52439676ca21a244753fa19f9ea8e`) |
| Shared CLMM core | `crates/venues/src/clmm/{math,abi,venue,live}.rs` |
| UNIV4 adapter & runtime | `crates/venues/src/univ4/oe.rs`, `crates/runtime/src/univ4.rs` |
| Simulator | `QueueModel::Clmm` in `crates/simulator/src/simulator/` |
| Gas limits | Defaults in `ClmmGas` (`crates/venues/src/clmm/venue.rs`); see [Gas](#gas) |
