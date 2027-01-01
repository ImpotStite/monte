# Uniswap v3 (UNIV3) Order Entry

Live trading on Uniswap v3. Monte sends transactions from its own wallet (EOA) to our
`MonteClmmExecutor` contract, which only its owner can use. The contract holds the
tokens, makes swaps for IOC orders, and places liquidity in a narrow price range to act
as a limit order. Answers and fills come from the receipts of those transactions.

Supported chains, by chain ID: Ethereum `1`, Monad `143`, HyperEVM `999`, Base `8453`,
Arbitrum One `42161`, and Elysium `99901`.

| | |
| --- | --- |
| **Products & IDs** | Spot pools on several chains (`UNIV3.<chain ID>.<BASE><QUOTE>_<pips>`, e.g. `UNIV3.143.MONUSDC_3000`, `pool_address`) |
| **Transport** | On-chain transactions via `MonteClmmExecutor` (`univ3-oe` worker, `evm/live.rs`) |
| **Auth & gas** | EOA private key (`STRATEGY_PRIVATE_KEY`) + the chain's node address (`RPC_URL` on Monad, [other names elsewhere](#config-fields)) · EOA pays gas in the chain's own token (`MON`, `ETH`, or `HYPE`) |
| **Order types** | IOC swaps (`v3Swap`) and post-only range orders (`v3PlaceLimit`, `post_only: true` required for Quoters) |
| **Client order IDs** | Yes (`u64` `cloid`, chosen before sending; pre-ack cancels supported) |
| **Native modify** | One transaction, all or nothing (`v3ReplaceLimit`) · a refused replace keeps the parent |
| **Fills** | Swaps: `SwapExecuted` in the receipt · Range orders: the receipt of the transaction that removes them |
| **Fees** | Swaps: positive `fee_quote` · Range orders: negative `fee_quote` (maker rebate) |
| **Position & margin** | Spot (`target_base_quantity` required) · trading tokens deposited in `MonteClmmExecutor` beforehand |
| **Startup** | Finds the chain (`chain_id`) and checks the pool against its factory, then cancels everything in the pool (`v3CancelAll`) · a pending transaction stops startup |
| **Shutdown** | One `v3CancelAll` for the pool (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Polls the chain with the shared `evm::live` worker, whose `Swap` logs trigger auto-burn · a fatal error runs `sweep_after_fatal` + `v3CancelAll` |
| **Market data** | [Uniswap v3 Market Data](../market-data/univ3.md) |

::: warning Watch out
- **Set `post_only: true` on every `Quoter`.** The contract enforces it on chain, by checking the pool's current price tick (`slot0().tick`) in the same transaction that places the order.
- **Prices do not include the pool's fee.** Quotes and limits use the pool's own price grid, before fees.
- **A fill can come undone if the price turns back.** When a swap moves the price completely past an order's range, the worker removes the order to lock in the fill (`v3CancelLimit`, called **auto-burn**). If the price comes back before that transaction lands, part or all of the fill is reversed. The fees earned are kept.
- **Deposit the trading tokens into `MonteClmmExecutor` first.** Inventory (`token0`, `token1`) is held there, separate from the EOA's gas balance (`MON`, `ETH`, or `HYPE`).
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### How CLMM limit orders work

- **The pool:** Uniswap v3 is a Concentrated Liquidity Market Maker (CLMM). Liquidity providers (LPs) deposit tokens into a chosen range of prices, rather than across all prices. The pool divides prices into steps called ticks.
- **Fees are in pips:** `1 pip = 10^-6`, so `_3000` = `0.30%` = `30 bps`.
- **A range can act as a limit order.** To buy, deposit only the quote token in a range below the current tick. To sell, deposit only the base token above it. As swaps cross the range, the deposit turns into the other token, and earns the pool's swap fee as a maker rebate.
- **Why auto-burn is needed:** on an order book, a fill is final. Here the position stays active until we remove it (**burn** it) and collect the tokens. If the price crosses the range and turns back first, the fill unwinds into the original token.
- **Prices** use the same pre-fee grid for the book, trades, maker orders, immediate-or-cancel (IOC) limits and fills.
- **Inverted pools:** Uniswap sorts a pool's tokens by contract address (`token0 < token1`). When the quote token has the lower address (`token0` = quote, `token1` = base), tick direction and swap flags are the reverse of the usual `<BASE><QUOTE>` pair.

### Contract calls

| Order kind | Contract call | What happens |
| --- | --- | --- |
| **IOC (`Aggressor`)** | `v3Swap` | Swaps for `quantity` of the base token, stopping at the limit price. See [below](#ioc-swaps) |
| **Limit (`Quoter`, `post_only: true`)** | `v3PlaceLimit` | Places a one-token range at the limit price. See [below](#limit-orders) |
| **Modify** | `v3ReplaceLimit` | Burns, collects, and creates the new range in one transaction. If the new range would cross, the parent keeps resting |
| **Cancel** | `v3CancelLimit` | Names the `u64` `cloid`, assigned before sending, so it can go out before the ack. Also sent automatically once the price is past the range (auto-burn) |
| **Cancel-all** | `v3CancelAll` | Removes all active positions on the pool in one transaction |

#### IOC swaps

- A `Buy` asks for an exact amount out (`exactOutput`, `amountSpecified < 0` in v3). A `Sell` gives an exact amount in (`exactInput`, `amountSpecified > 0` in v3).
- The amount is always in the named base token.
- The swap stops at `sqrtPriceLimitX96`, computed from the pre-fee limit price.
- Inverted pools (`token0` = quote) flip `zeroForOne` (`Buy` = `true`, `Sell` = `false`) and use the reciprocal of the raw price.

#### Limit orders

The range is `range_tick_spacings * tick_spacing` wide (default `1` spacing), and its edges
are snapped to `tick_spacing`. Where it sits depends on the pool:

| Pool | Side | Range | Deposit |
| --- | --- | --- | --- |
| Straight | `Buy` | `tickUpper <= price_tick` (`<= currentTick`) | 100% `token1` (quote) |
| Straight | `Sell` | `tickLower >= price_tick` (`> currentTick`) | 100% `token0` (base) |
| Inverted | `Buy` | `tickLower > currentTick` | `token0` (quote) |
| Inverted | `Sell` | `tickUpper <= currentTick` | `token1` (base) |

- In an inverted pool, liquidity is sized in `token1`, and the far edge that triggers auto-burn is the opposite one.
- **An order that would cross** is not placed. The transaction still succeeds, never reverting, and its receipt carries `LimitRejected(..., REJECT_POST_ONLY_WOULD_CROSS)`, which Monte reports as `PostOnlyWouldCross`.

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
- **Where the funds are:** `token0` and `token1` sit in `MonteClmmExecutor` (read with `balanceOf(executor)` in `wallet_balances`). The EOA's gas token (`MON`, `ETH`, or `HYPE`) is tracked separately (`native_balance`).

## Startup and Shutdown

Startup, before any order:

1. Finds the chain: `venue.chain_id`, or the second segment of `instrument`, defaulting to `143`.
2. Reads that chain's node address from its environment variable (`RPC_URL`, `ETHEREUM_RPC_URL`, `HYPEREVM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, or `ELYSIUM_RPC_URL`).
3. Locks the wallet address and the executor contract, so that no other strategy can use either.
4. Checks the pool against the chain's Uniswap v3 factory, the contract that creates pools (or the `factory_address` override), via `univ3::definition::fetch_definition`.
5. Refuses accounts with pending transactions.
6. Removes any active positions already on the pool via `v3CancelAll` (`resting_at_startup`).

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
| **The market moved first (`PostOnlyWouldCross`, `OrderNotLive`)** | Reject | Expected. The transaction succeeds and reports `LimitRejected`, so it is never treated as an unexpected revert |
| **IOC limit already passed** | None | The executor checks the pool price first and reports a swap of zero, so the order ends `Expired`. An executor deployed without this check reverts, and the order is rejected as `Reverted` |
| **Unexpected on-chain revert** | Reject | Reported as `RejectReason::Reverted`. The transaction is traced (`debug_traceTransaction`), which delays the reject by up to 2 s, to report `transaction reverted: out of gas`; without a trace, or for another cause, the reason is `transaction reverted` |
| **A poll of the chain fails** | Retry | Tries again from the same block. 20 failures in a row stop the strategy, with the fatal sweep |
| **Something else used the account's nonce, or the worker is unhealthy** | Fatal | Runs `sweep_after_fatal` + `v3CancelAll` and stops |

Polling is shared with other on-chain venues: [`evm::transport`](../../../crates/venues/src/evm/transport.rs)
and the [`evm::live`](../../../crates/venues/src/evm/live.rs) worker. Reads run off the
worker thread, and a cursor marks the last block read.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the `eth_sendRawTransactionSync` call. `send_done_ts` stays empty: the call returns only with the receipt (the transaction's result) |
| `answer_observed_ts` | When the receipt of our own transaction arrived: the call's return, or the poll that found it. The strategy gets the result later, once the worker has read the transaction's block and logs. For a fill in another user's transaction, when the poll had read its log. [Older files differ](../../core-workflow/post-trade-analysis.md#older-files) |
| `venue_ts` | The block time of what a receipt or log shows, in whole seconds. None for a refusal before the chain |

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
