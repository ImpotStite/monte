# Uniswap v4 (UNIV4) Order Entry

Live trading on Uniswap v4. Monte sends transactions from its own wallet (EOA) to our
`MonteClmmExecutor` contract. That contract holds the tokens and calls `PoolManager`,
the one Uniswap contract that holds every v4 pool on a chain (e.g. Monad's
`0x188d586ddcf52439676ca21a244753fa19f9ea8e`), through `unlock` / `unlockCallback`.
Answers and fills come from the receipts of those transactions.

Supported chains, by chain ID: Ethereum `1`, Monad `143`, HyperEVM `999`, Base `8453`,
Arbitrum One `42161`, and Elysium `99901`.

| | |
| --- | --- |
| **Products & IDs** | Spot pools on several chains (`UNIV4.<chain ID>.<BASE><QUOTE>_<pips>`, e.g. `UNIV4.143.MONUSDC_500`, `PoolKey` fields) · hooked and dynamic-fee pools refused |
| **Transport** | On-chain transactions via `MonteClmmExecutor` (`univ4-oe` worker, `evm/live.rs`) |
| **Auth & gas** | EOA private key (`STRATEGY_PRIVATE_KEY`) + the chain's node address (`RPC_URL` on Monad, [other names elsewhere](#config-fields)) · EOA pays gas in the chain's own token (`MON`, `ETH`, or `HYPE`) |
| **Order types** | IOC swaps (`v4Swap`) and post-only range orders (`v4PlaceLimit`, `post_only: true` required for Quoters) |
| **Client order IDs** | Yes (`u64` `cloid`, chosen before sending and stored as the v4 position's `salt`; pre-ack cancels supported) |
| **Native modify** | One transaction, all or nothing (`v4ReplaceLimit`, in 1 `unlock()`) · a refused replace keeps the parent |
| **Fills** | Swaps: `SwapExecuted` in the receipt · Range orders: the receipt of the transaction that removes them |
| **Fees** | Swaps: positive `fee_quote` · Range orders: negative `fee_quote` (maker rebate) |
| **Position & margin** | Spot (`target_base_quantity` required) · trading tokens, including native `MON`/`ETH`/`HYPE`, deposited in `MonteClmmExecutor` beforehand |
| **Startup** | Finds the chain (`chain_id`) and `PoolManager`, checks `PoolKey`, then cancels everything in the pool (`v4CancelAll`) · a pending transaction stops startup |
| **Shutdown** | One `v4CancelAll` for the pool (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Polls the chain with the shared `evm::live` worker, whose `PoolManager` `Swap` logs trigger auto-burn · a fatal error runs `sweep_after_fatal` + `v4CancelAll` |
| **Market data** | [Uniswap v4 Market Data](../market-data/univ4.md) |

::: warning Watch out
- **Set `post_only: true` on every `Quoter`.** The contract enforces it on chain, by checking the pool's current price tick (`slot0().tick`) inside `unlockCallback`, in the same transaction that places the order.
- **Do not use a pool with hooks or a dynamic fee.** Startup refuses both. See [what v4 adds](#how-clmm-limit-orders-work-and-what-v4-adds).
- **Prices do not include the pool's fee.** Quotes and limits use the pool's own price grid, before fees.
- **A fill can come undone if the price turns back.** When a swap moves the price completely past an order's range, the worker removes the order to lock in the fill (`v4CancelLimit`, called **auto-burn**). If the price comes back before that transaction lands, part or all of the fill is reversed. The fees earned are kept.
- **Deposit the trading tokens into `MonteClmmExecutor` first, including native `MON`, `ETH`, or `HYPE`** (when `currency0 == address(0)`). The EOA's own balance only pays gas. Keeping them apart means gas payments never move the recorded position (`venue_position`).
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### How CLMM limit orders work (and what v4 adds)

Limit orders work as on [Uniswap v3](univ3.md#how-clmm-limit-orders-work), which explains
the model, a Concentrated Liquidity Market Maker (CLMM). In short:

- **Fees are in pips** (`10^-6`, e.g. `_500` = `5 bps`).
- **A limit order is liquidity in a narrow price range,** holding only one token. It earns the pool's swap fees as a maker rebate.
- **A fill unwinds if the price turns back** before we remove (**burn**) the position, which is why the worker removes it automatically (auto-burn).
- **The simulator** matches directly on the pool's pre-fee tick grid.
- **Inverted pools:** tokens are sorted by address (`currency0 < currency1`), so in some pools the quote token comes first.

Two things are specific to v4:

- **Hooks are refused.** A v4 pool can run extra contract code on each swap ("hooks") that changes the swap math or charges a dynamic fee. `MonteClmmExecutor` and `QueueModel::Clmm` assume the standard math with a constant fee, so startup refuses hooked and dynamic-fee pools.
- **Tokens move once per transaction (flash accounting).** `PoolManager` keeps a running total of what is owed during one `unlock()` callback, instead of moving tokens at every step. So `v4ReplaceLimit` removes the old range, creates the new one, and settles only the net difference in one transfer.

### Contract calls

| Order kind | Contract call | What happens |
| --- | --- | --- |
| **IOC (`Aggressor`)** | `v4Swap` | Swaps for `quantity` of the base token, stopping at the limit price. See [below](#ioc-swaps) |
| **Limit (`Quoter`, `post_only: true`)** | `v4PlaceLimit` | Places a one-token range at the limit price. See [below](#limit-orders) |
| **Modify** | `v4ReplaceLimit` | Burns the old range and creates the new one in a single `unlock()`, settling only the net token difference. A refused replace keeps the parent resting |
| **Cancel** | `v4CancelLimit` | Names the `u64` `cloid`, so it can go out before the ack. Also sent automatically once the price is past the range (auto-burn) |
| **Cancel-all** | `v4CancelAll` | Removes all active positions on the pool in a single `unlock()` |

#### IOC swaps

- A `Buy` asks for an exact amount out (`exactOutput`, `amountSpecified > 0`). A `Sell` gives an exact amount in (`exactInput`, `amountSpecified < 0`). These signs are the opposite of v3's.
- The amount is always in the named base token.
- The swap stops at `sqrtPriceLimitX96`, computed from the pre-fee limit price.
- Inverted pools (`currency0` = quote) flip `zeroForOne` (`Buy` = `true`, `Sell` = `false`) and use the reciprocal of the raw price.

#### Limit orders

The range is `range_tick_spacings * tick_spacing` wide (default `1` spacing). The order's
`cloid` identifies it (`salt = bytes32(uint256(cloid))`). Where it sits depends on the pool:

| Pool | Side | Range | Deposit |
| --- | --- | --- | --- |
| Straight | `Buy` | `tickUpper <= price_tick` | 100% `currency1` (quote) |
| Straight | `Sell` | `tickLower >= price_tick` | 100% `currency0` (base) |
| Inverted | `Buy` | `tickLower > currentTick` | `currency0` (quote) |
| Inverted | `Sell` | `tickUpper <= currentTick` | `currency1` (base) |

- In an inverted pool, liquidity is sized in `currency1`, and the far edge that triggers auto-burn is the opposite one.
- **An order that would cross** is not placed. The transaction still succeeds, and its receipt carries `LimitRejected(..., REJECT_POST_ONLY_WOULD_CROSS)`, which Monte reports as `PostOnlyWouldCross`.

## Fills and Fees

**Upgrade the executor contract.** Deploy the updated `MonteClmmExecutor` and point
`executor_address` at the funded deployment. The updated contract guards against a swap
that takes our tokens and returns nothing:

- Monte rejects a sell before sending if the known fee would consume the entire input.
- If a swap would take a token without delivering any output, the executor cancels the whole transaction (it **reverts**).
- A successful swap that moved nothing (both deltas zero) expires.
- An older executor can report a debit without output. Monte then stops trading, so the operator can reconcile balances before restarting.

**Swaps** (`SwapExecuted` reports exact `(amount0, amount1)`):

- Monte reports the average execution price before fees, and a positive `fee_quote`.
- If an IOC fills only in part, its unfilled remainder is reported `Expired`.
- On a tiny (dust) fill, rounding by one raw token unit alone can make the price look worse than the limit. Monte then reports the limit price and moves the difference into `fee_quote`.
- The pool's `Swap` log supplies the fee, LP and protocol parts combined. If it is absent, Monte uses the protocol fee for that direction, read from `slot0` at startup.

**Limit orders** are reported as filled when the position is removed (`LimitCanceled` or
`LimitReplaced`), using the actual `(amount0, amount1, fee0, fee1)`. LP fees earned are
reported as a **negative `fee_quote`** (maker rebate).

**Simulation:**

- Swap fees are the input fee for that direction carried by the curve, or the LP fee in the instrument's suffix if there is none.
- The maker rebate approximates LP earnings at the suffix rate.
- An explicit `fees_bps` override replaces that side with a flat rate on pre-fee notional.

See [Uniswap pricing and migration](../market-data/univ4.md#using-pre-fee-prices).

## Position and Margin

- **Spot:** `target_base_quantity` is required. The starting position is the executor's balance of the named base − `target_base_quantity`; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Inverted pools** return `[named_base, named_quote]`, so `venue_starting_positions` always tracks the named base.
- **Where the funds are:** in `MonteClmmExecutor`. Monte reads the chain's native token (`MON`/`ETH`/`HYPE`, at `address(0)`) with `eth_getBalance(executor)`, and other (ERC-20) tokens with `balanceOf(executor)`. The EOA's gas balance is reported separately (`native_balance`).

## Startup and Shutdown

Startup, before any order:

1. Finds the chain: `venue.chain_id`, or the second segment of `instrument`, defaulting to `143`.
2. Reads that chain's node address from its environment variable (`RPC_URL`, `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, or `ELYSIUM_RPC_URL`).
3. Locks the wallet address and the executor contract, so that no other strategy can use either.
4. Checks `PoolKey` against the chain's `PoolManager` (or the `pool_manager_address` override), via `univ4::definition::fetch_definition`. Refuses hooked or dynamic-fee pools.
5. Refuses accounts with pending transactions.
6. Removes any active positions already on the pool via `v4CancelAll` (`resting_at_startup`).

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
| **The market moved first (`PostOnlyWouldCross`, `OrderNotLive`)** | Reject | Expected. The transaction succeeds and reports `LimitRejected`, so it is never treated as an unexpected revert |
| **IOC limit already passed** | None | The executor checks the pool price first and reports a swap of zero, so the order ends `Expired`. An executor deployed without this check reverts, and the order is rejected as `Reverted` |
| **Unexpected on-chain revert** | Reject | Reported as `RejectReason::Reverted`. The transaction is traced (`debug_traceTransaction`), which delays the reject by up to 2 s, to report `transaction reverted: out of gas`; without a trace, or for another cause, the reason is `transaction reverted` |
| **A poll of the chain fails** | Retry | Tries again from the same block. 20 failures in a row stop the strategy, with the fatal sweep |
| **Something else used the account's nonce, or the worker is unhealthy** | Fatal | Runs `sweep_after_fatal` + `v4CancelAll` and stops |

Polling is shared with other on-chain venues: [`evm::transport`](../../../crates/venues/src/evm/transport.rs)
and the [`evm::live`](../../../crates/venues/src/evm/live.rs) worker. It reads `PoolManager`
`Swap` logs, filtered to `pool_id`, to detect when auto-burn is needed.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the `eth_sendRawTransactionSync` call. `send_done_ts` stays empty: the call returns only with the receipt (the transaction's result) |
| `answer_observed_ts` | When the receipt of our own transaction arrived: the call's return, or the poll that found it. The strategy gets the result later, once the worker has read the transaction's block and logs. For a fill in another user's transaction, when the poll had read its log. [Older files differ](../../core-workflow/post-trade-analysis.md#older-files) |
| `venue_ts` | The block time of what a receipt or log shows, in whole seconds. None for a refusal before the chain |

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

**Secrets:** the EOA's private key (its wallet holds only gas: `MON`/`ETH`/`HYPE`) and the
chain's node address, which must be `https://`:

| Chain | Variable |
| --- | --- |
| Ethereum (`1`) | `ETHEREUM_RPC_URL` |
| Monad (`143`) | `RPC_URL` |
| HyperEVM (`999`) | `HYPEREVM_RPC_URL` |
| Base (`8453`) | `BASE_RPC_URL` |
| Arbitrum One (`42161`) | `ARBITRUM_RPC_URL` |
| Elysium (`99901`) | `ELYSIUM_RPC_URL` |

Optional: [gas fee limits](../../operations/live-strategies.md#secrets).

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
