# Crystal Order Entry

Live trading on Crystal, a spot exchange whose order book runs in smart contracts on
Monad (chain 143). Each order is a transaction that the strategy's own wallet sends to
Crystal's router contract, and the wallet pays gas. Answers and fills come from the
chain, from transaction receipts and Crystal's event logs.

| | |
| --- | --- |
| **Products & IDs** | Monad spot pairs (`CRYSTAL.MONUSDC`, `market_address`) |
| **Transport** | On-chain transactions via `eth_sendRawTransactionSync` (`crystal-oe` worker, `evm/live.rs`) |
| **Auth & gas** | Wallet private key + `RPC_URL` · wallet pays gas |
| **Order types** | Post-only resting (`post_only: true` required for Quoters) and `IOC` |
| **Client order IDs** | Yes (`cloid`, chosen before sending) · pre-ack cancels supported, since transactions run in nonce order |
| **Native modify** | In-place `replaceOrder` (same `cloid`) · a replace that fails on chain keeps the parent |
| **Fills** | Chain logs, read in block order every 250 ms and after each send |
| **Fees** | Maker: from chain logs · IOC: recorded as 0 (`fills_report_fees: true`) · default simulation fees: `-0.5` / `3.5` bps (stable `0` / `1`) |
| **Position & margin** | Spot (`target_base_quantity` required) · `deposited_balances` required (`true` = Crystal deposits, `false` = wallet approval) |
| **Startup** | Cancels its own market's cloid orders · an order in another market or a pending transaction stops startup |
| **Shutdown** | Individual cancel per resting order (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Retries failed polls; 20 in a row stop the worker · after a fatal error, the worker sweeps its cloid orders |
| **Market data** | [Crystal Market Data](../market-data/crystal.md) (not used for fills: the worker reads the venue's logs directly) |

::: warning Watch out
- **No funded order has been placed through the adapter yet.**
- **Set `post_only: true` on every `Quoter`.** Validation refuses a Quoter without it. Otherwise a quote could trade as a taker when it was meant to rest.
- **Choose a tick that fits the price.** Crystal allows at most 5 significant figures. MON/USDC near `0.03` uses tick `0.000001`; raise it 10× past `0.1`.
- **Use a wallet for this strategy only.** Any manual transaction uses up the wallet's next sequence number (its **nonce**) and stops the run. Startup also refuses a wallet with pending transactions, or with cloid orders in another market.
- **A post-only order that would cross still costs gas.** Monte does not test a transaction first (no gas estimation). The order fails on chain (it **reverts**) and comes back as a rejection.
- **A reported fill can, rarely, be undone.** Monte reports an order as soon as its block executes, before the block is final. If the chain then replaces that block (a **reorg**), the strategy stops.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Post-only** | Every `Quoter` must set `post_only: true` (validated at startup), so a resting quote cannot trade as a taker by accident |
| **Price grid** | At most 5 significant figures. A price the chain refuses comes back as an order rejection |
| **Minimum value** | A resting order must be worth at least the market's `min_size` (5 USDC on MON/USDC). IOC orders can be worth less, so an Aggressor can close a leftover that a Quoter cannot |
| **Local checks** | An order off the tick or below the minimum is refused before sending |
| **Refused on chain** | A transaction that fails, such as a crossing post-only order, becomes a rejection. There is no gas estimate to catch it first |
| **Client order IDs (`cloid`)** | Assigned at submit before sending |
| **Pre-ack cancels** | Supported. See [below](#canceling-before-the-ack) |
| **Cancel-all** | None (`batchOrders` takes one cancel action per order) |

Both kinds of refusal count toward the [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).

### Canceling before the ack

A cancel can go out while its order is still pending. It has a later nonce, so it runs
after the order.

If the order itself failed, `cancelOrder` still succeeds but produces no event, and only
the order's rejection is reported. The `cloid` stays reserved until the cancel's receipt
arrives.

### Modify

One `replaceOrder` cancels the old order and rests the new one under the same `cloid`:

- **When it is reported:** once the replace's block executes. Until then the old order cannot be canceled or modified.
- **Canceling the new order:** works by `cloid`, even before the replace lands. If the replace then fails, that cancel removes the old order instead, which is reported as `Expired`.
- **Fills:** those before the replace executes belong to the old order, and those after to the new one.
- **If the replace fails on chain,** the new order is rejected and the old one keeps resting.
- **If a cancel or replace of a resting order succeeds but no matching event appears,** the strategy stops. It means Monte missed an event.

## Fills and Fees

The worker reads Crystal's logs from the chain itself, filtered to this account. It does
not use trades from the live market data stream, which would count fills twice.

- **Order and timing:** it reads blocks one after another, and never past a block that a send still in flight could land in. It reads as soon as a send completes, and otherwise every 250 ms. These reads run off the worker thread, so sends never wait for them.
- **Missing logs:** a node can return an empty list for a block that does have logs.
  - At the newest block, the worker waits for the next one.
  - Further back, it trusts `[]` only after checking the block's log summary (`logsBloom`) and our own receipts, and cross-checks with `eth_getBlockReceipts`.
- **No confirmation delay:** orders are reported as soon as their block executes, before it is final. A later reorg is fatal.
- **Fees on fills:** a maker fill's fee or rebate comes from the amounts in its log. An IOC fill records a fee of 0, and its price is the quote amount divided by the base amount in the trade log.
- **Default simulation fees:** `-0.5` bps maker (a rebate, so we are paid) / `3.5` bps taker on standard pairs (`0` / `1` on stable pairs; `default_fee_bps` in `crates/venues/src/fees.rs`).

## Position and Margin

- **Spot:** `target_base_quantity` is required; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Where the funds are (`deposited_balances`):** required, with no default. `true` trades from balances deposited in Crystal. `false` trades from the wallet, which must first approve the router to move its tokens.

## Startup and Shutdown

Startup, before any order:

1. Locks the wallet address, so that no other strategy can use it.
2. Reads the market's parameters (scale factor, tick, minimum size, token decimals) from the router. Rejects a `tick_size` off the price grid.
3. Refuses accounts with pending transactions.
4. Lists cloid orders across markets and cancels those in this market. If any rests in another market, leaves it untouched and stops startup.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Individual cancel per resting order |
| **Shutdown grace** | `shutdown_grace_secs` (default `30` s) |
| **Dead-man switch** | None |
| **Fatal sweep** | The worker refuses every request, including shutdown cancels, and cancels the orders itself. See below |

In a fatal sweep, the worker waits for transactions in flight, reads the account's cloid
orders, cancels them, and confirms none remain. The log then reads
`Crystal swept its resting orders after its fatal error`. If the sweep fails, check the account by hand.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **A poll of the chain fails** | Retry | Tries again. **20 consecutive failures** stop the worker with an execution error |
| **Something else used the wallet's nonce** | Fatal | Sweeps its cloid orders and stops |
| **Node send or nonce error** | Fatal | Sweeps its cloid orders and stops |
| **Reorg after reporting** | Fatal | Found by polling. What was reported is not undone; the worker sweeps and stops |
| **Cancel or replace of a live order succeeds with no event** | Fatal | Monte missed an on-chain event. The worker sweeps and stops |

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the `eth_sendRawTransactionSync` call. `send_done_ts` stays empty: the call returns only with the receipt (the transaction's result) |
| `answer_observed_ts` | When the receipt of our own transaction arrived: the call's return, or the poll that found it. The strategy gets the result later, once the worker has read the transaction's block and logs. For a fill in another user's transaction, when the poll had read its log. [Older files differ](../../core-workflow/post-trade-analysis.md#older-files) |
| `venue_ts` | The block time of what a receipt or log shows, in whole seconds. None for a refusal before the chain |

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
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding the wallet key |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields (including legacy `confirmations`, `gas_limit_cap`) rejected |

### Secrets (`secrets.env`)

| Variable | Default | Notes |
| --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | Required | The wallet's private key. Override with `private_key_env` |
| `RPC_URL` | Required | `https://` Monad node address |
| `MAX_FEE_PER_GAS_WEI`, `MAX_PRIORITY_FEE_PER_GAS_WEI` | Follow the network | [Gas fee limits](../../operations/live-strategies.md#secrets) |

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
| Send timing | One thread per transaction via `eth_sendRawTransactionSync` ([Sending](../../architecture/prod-strategy-architecture.md#sending), [Nonces](../../architecture/prod-strategy-architecture.md#nonces)); `send_start_ts` is the call start, and `send_done_ts` stays empty |
| Gas limits | Defaults in `CrystalGas` (`abi.rs`); see [Gas](#gas) |
| Capabilities (`CRYSTAL`) | `client_order_ids: true` (`replaceOrder` keeps cloid), `modify: Supported` (`rejected_modify_keeps_parent: true`), `requires_post_only: true`, `min_notional_covers_ioc: false`, `fills_report_fees: true`, `cancel_all: false` |
| Checked live | No funded order has been placed through the adapter yet |
