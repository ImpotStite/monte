# Crystal Order Entry

Live trading on Crystal's on-chain spot Central Limit Order Book (CLOB) on Monad (chain 143), sending each order as the strategy wallet's own transaction through Crystal's router.

| | |
| --- | --- |
| **Products & IDs** | Monad spot pairs (`CRYSTAL.MONUSDC`, `market_address`) |
| **Transport** | On-chain txs via `eth_sendRawTransactionSync` (`crystal-oe` worker, `evm/live.rs`) |
| **Auth & gas** | Wallet private key + `RPC_URL` · wallet pays gas |
| **Order types** | Post-only resting (`post_only: true` required for Quoters) and `IOC` |
| **Client order IDs** | Yes (pre-send `cloid`, pre-ack cancels supported, nonce-ordered) |
| **Native modify** | In-place `replaceOrder` (same `cloid`; reverted replace keeps parent) |
| **Fills** | Chain log polling in block order (250 ms cadence + on send) |
| **Fees** | Reported on chain logs (`fills_report_fees: true`) · default sim fees: `-0.5` / `3.5` bps (stable `0` / `1`) |
| **Position & margin** | Spot (`target_base_quantity` required); `deposited_balances` required (`true` = Crystal deposits, `false` = wallet approval) |
| **Startup** | Cancels own market's cloid orders; other market or pending tx stops startup |
| **Shutdown** | Individual cancel per resting order (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Retries failed polls (20 consecutive stops worker); fatal error triggers worker sweep of cloid orders |
| **Market data** | [Crystal Market Data](../market-data/crystal.md) (not used for fills — polling reads venue logs directly) |

::: warning Watch out
- **No funded order has been placed through the adapter yet.**
- **Every `Quoter` must set `post_only: true`, and prices have ≤ 5 significant figures:** `post_only: true` prevents resting quotes from accidentally crossing the book and taking liquidity inside a placement tx (validation refuses non-post-only Quoters). E.g. MON/USDC near `0.03` uses tick `0.000001` (raise 10× past `0.1`).
- **Dedicated wallet only:** any manual transaction moves the account nonce and stops the run. Startup also refuses accounts with pending transactions or cloid orders in another market.
- **No gas estimation or confirmation delay:** crossing post-only orders revert on chain (and pay gas) before returning as rejections; orders report as soon as their block executes (before block finality, so a rare reorg after reporting is fatal).
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Post-only** | Every `Quoter` must set `post_only: true` (validated at startup) so resting quotes cannot accidentally cross and take liquidity inside a placement tx |
| **Price grid** | At most 5 significant figures; chain-rejected prices return as order rejections |
| **Minimum value** | A resting order must be worth at least the market's `min_size` (5 USDC on MON/USDC). IOC orders can be worth less, so an Aggressor can close a leftover that a Quoter cannot |
| **No gas estimate** | Calls that would revert (e.g. crossing post-only) revert on chain and map to rejections; off-tick / below-min fail before send (both count toward [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects)) |
| **Client order IDs (`cloid`)** | Assigned at submit before sending |
| **Pre-ack cancels** | Cancels can be sent while submit is pending (later nonce lands after submit). If submit reverts, `cancelOrder` succeeds with no event and only the submit reject is reported; cloid stays reserved until cancel receipt |
| **Cancel-all** | None (`batchOrders` takes one cancel action per order) |

### Modify

One `replaceOrder` cancels the old order and rests the new one under the same `cloid`:

- Reported once the replace's block executes (old order cannot be canceled/modified while in flight).
- The new order can be canceled by `cloid`; if the replace reverts, that cancel removes the old order instead (reported as `Expired`).
- Old order owns fills before execution; new order owns fills after.
- A reverted replace rejects the new order and keeps the old order resting. A successful cancel/replace of a locally live order with no matching on-chain event stops the venue fatally (proves missed event).

## Fills and Fees

Fills come from the venue's own log polling filtered to this account (not from live market-data stream trades, which would double-count):

- **Chain order & cadence:** loads blocks sequentially and never past a block an in-flight send could land in; polls immediately on send completion, otherwise every 250 ms. RPC reads run off the worker thread so sends never wait for a poll.
- **Missing-block guard:** empty log response at chain head waits for next block; behind head, verifies `logsBloom` (and own receipts) before trusting `[]`, cross-checking with `eth_getBlockReceipts`.
- **No confirmation delay:** orders report immediately when their block executes, before block finality (a subsequent reorg is fatal).
- **Default simulation fees:** `-0.5` bps maker rebate / `3.5` bps taker on standard pairs (`0` / `1` on stable pairs; `default_fee_bps` in `crates/venues/src/fees.rs`).

## Position and Margin

- **Spot:** `target_base_quantity` is required; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Funding mode (`deposited_balances`):** required with no default (`true` = Crystal deposited balances; `false` = wallet via router approval).

## Startup and Shutdown

Startup, before any order:

1. Reads market parameters (scale factor, tick, minimum size, token decimals) from router; rejects `tick_size` off price grid.
2. Refuses accounts with pending transactions.
3. Lists cloid orders across markets, cancels all cloid orders in this market, and stops startup if any cloid order rests in another market (left untouched).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Individual cancel per resting order |
| **Shutdown grace** | `shutdown_grace_secs` (default `30` s) |
| **Dead-man switch** | None |
| **Fatal sweep** | Once unhealthy, refuses all requests (including shutdown cancels); waits for in-flight txs, reads cloid orders, cancels them, and confirms none remain (`Crystal swept its resting orders after its fatal error`; check by hand if sweep fails) |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Transient poll RPC error** | Retry | Retried; **20 consecutive failures** stop the worker with an execution error |
| **External nonce move** | Fatal | Worker runs fatal sweep of cloid orders and stops |
| **Node send or nonce error** | Fatal | Worker runs fatal sweep of cloid orders and stops |
| **Reorg after reporting** | Fatal | Detected by polling; not undone; worker sweeps and stops |
| **Silent cancel/replace of live order** | Fatal | Proves missed on-chain event; worker sweeps and stops |

## Configuration

```json
{
  "strategy_id": "Strategy:crystal_monusdc",
  "venue": {
    "type": "Crystal",
    "instrument": "CRYSTAL.MONUSDC",
    "tick_size": 0.000001,
    "market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc",
    "deposited_balances": true,
    "target_base_quantity": 2000,
    "max_order_quantity": 500,
    "max_order_quote_notional": 20
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `market_address` | Yes | — | Crystal market contract address |
| `tick_size` | Yes | — | Must land on market's price grid |
| `deposited_balances` | Yes | — | `true` = Crystal deposits; `false` = wallet via router approval |
| `target_base_quantity` | Yes | — | Base balance held when flat |
| `router_address` | No | Crystal mainnet router | Optional contract override; required with `network` `"testnet"` |
| `network` | No | `"mainnet"` | `"mainnet"` (Monad chain `143`) or `"testnet"` (chain `10143`); startup refuses an `RPC_URL` serving another chain |
| `gas` | No | [Defaults](#gas) | Gas limits of the transactions, such as `{"ioc": 1200000}` |
| `pending_timeout_secs` | No | `30` | Must exceed `22` (longest send duration) |
| `shutdown_grace_secs` | No | `30` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields (including legacy `confirmations`, `gas_limit_cap`) rejected |

- **Secrets:** wallet private key + `RPC_URL`.

### Gas

Every transaction is sent with a fixed gas limit. Monad charges the whole limit,
not the gas used. A transaction that needs more fails, and its order is rejected
with `Crystal transaction reverted: out of gas`. Naming that cause takes a trace
(`debug_traceTransaction`), which delays the reject by up to 2 s; without one the reason is
`Crystal transaction reverted`.

| `venue.gas` field | Default | Covers |
| --- | --- | --- |
| `place` | `350,000` | Placing one post-only order |
| `replace` | `350,000` | Replacing one order |
| `cancel` | `250,000` | Canceling one order |
| `ioc` | `900,000` | One IOC order, across about 15 price levels |

The defaults come from simulated transactions in December 2026. An IOC needed
365k to fill one price level and 620k for eight, about 36k a level, so raise
`ioc` for large IOC orders.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/crystal/` (`crystal-oe` thread); shared worker/sweep in `crates/venues/src/evm/live.rs` |
| Send timing | One thread per tx via `eth_sendRawTransactionSync` ([Sending](../../architecture/prod-strategy-architecture.md#sending), [Nonces](../../architecture/prod-strategy-architecture.md#nonces)); `send_start_ts` / `send_done_ts` are call start and receipt times |
| Gas limits | Defaults in `CrystalGas` (`abi.rs`); see [Gas](#gas) |
| Capabilities (`CRYSTAL`) | `client_order_ids: true` (`replaceOrder` keeps cloid), `modify: Supported` (`rejected_modify_keeps_parent: true`), `requires_post_only: true`, `min_notional_covers_ioc: false`, `fills_report_fees: true`, `cancel_all: false` |
| Checked live | No funded order has been placed through the adapter yet |
