# Hyperliquid Order Entry

Live trading on Hyperliquid main-dex perpetuals (cross margin) and HIP-4 outcome (prediction) markets (fully collateralized) using signed L1 actions over WebSocket, with no gas.

| | |
| --- | --- |
| **Products & IDs** | Main-dex perpetuals (`HYPERLIQUID.BTCUSDCP`, `BTC`) and HIP-4 outcomes (`HYPERLIQUID.OUTCOME.71338_YES`, `#713380`) · spot pairs (`@107`) and builder-dex perps (`xyz:TSLA`) refused |
| **Transport** | Signed L1 actions as WS `post`s (`hyperliquid-oe` worker) |
| **Auth & gas** | API wallet ECDSA key (`STRATEGY_PRIVATE_KEY`) for `account_address` · no gas |
| **Order types** | Limit `Gtc`, post-only `Alo`, `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (128-bit `cloid`, pre-ack cancels supported) |
| **Native modify** | `batchModify` by cloid (same cloid, new oid, **pipelined**, crossing cancels parent) |
| **Fills** | `userFills` WS stream |
| **Fees** | Reported per fill (negative for maker rebate on perps; `fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Perps: cross margin (`leverage` required via `updateLeverage`, position from `clearinghouseState`). HIP-4 outcomes: fully collateralized (`leverage` refused, `target_base_quantity` required, share balance from `spotClearinghouseState` under `+<encoding>`) |
| **Startup** | Cancels own coin; resting orders on another coin stop startup |
| **Shutdown** | Per-order `cancelByCloid` in one batch (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | `scheduleCancel` (30 s horizon, refreshed every 15 s) |
| **Reconnect & recovery** | Reconnects, cancels open orders by cloid, settles via `orderStatus`, `historicalOrders` and fill history, verifies position (`clearinghouseState` or `spotClearinghouseState`), re-arms `scheduleCancel` |
| **Market data** | [Hyperliquid Market Data](../market-data/hyperliquid.md) |

::: warning Watch out
- **Never re-approve a replaced API wallet address:** Hyperliquid may prune nonce state for a replaced API wallet, allowing old signed actions to be replayed. Always approve a fresh API wallet per strategy (`STRATEGY_PRIVATE_KEY` + `account_address`).
- **Mind the address request budget:** Hyperliquid allows 10,000 actions + 1 per USDC traded, then 1 every 10 s; every order and cancel counts, batched or not. A `modify` Quoter spends 1 action per reprice vs. 2 for `cancel_and_submit`. Startup logs budget used.
- **No local pacing & strict price/notional checks:** perp orders under 10 USDC or off the 5-significant-figure tick grid (and HIP-4 outcome orders under 1 USDC, outside `(0, 1)`, or with fractional shares) fail fast as local checks (3 in a row stop the strategy). Rate-limit rejections trigger strategy backoff via `rate_limited`.
- **HIP-4 auto-settlement at expiry:** HyperCore automatically settles expired outcome shares into USDC (removing `+<encoding>` from `spotClearinghouseState`). Flatten and shut down strategy processes before expiry so settlement does not surface as an unexplained position change during recovery.
- **Dead-man switch requires 1,000,000 USDC cumulative volume:** below that threshold Hyperliquid refuses `scheduleCancel`; startup logs a warning and continues without it.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | 128-bit `cloid` (run start time + counter) chosen before send; cancels use `cancelByCloid` with `"f": true` (fast-cancel mempool priority, safe because no trigger orders are placed) |
| **Pre-ack cancels** | Cancel before send removes the order locally (`CancelAccepted`). Canceling an unsent modify cancels its parent. For a fresh placement, an early cancel refused as never placed retries once after acknowledgment. |
| **Cancels during modifies** | One cancel covers the shared `cloid`. If another version survives, a queued cancel follows it. An in-flight or accepted cancel waits for the terminal update. A refusal applies to the surviving order even if the original target has ended. |
| **Batching** | Queued requests batch as one action per kind (one cancel action, one order action per TIF, one signature each; address budget still counts every order) |
| **In-flight limit** | Up to **64** posts await replies at once; more wait in the venue |
| **Post-only** | Sends `Alo`; crossing rejects count toward [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | Unmatched IOC expires (Hyperliquid calls it a rejection, not counted toward submit-rejects) |
| **Modify (`batchModify`)** | Reuses the original cloid with a new `oid`. Supports [pipelined modifies](../../concepts/order-management.md#pipelined-modifies) (`ModifyPipelining::Unordered`). An older modify can land last. The Quoter rechecks the surviving order against the latest signal. Crossing post-only child cancels old order and rejects new (`Error placing new order during modify`). Modify of gone order places nothing |
| **Price grid** | Perps: at most `6 - szDecimals` decimals and ≤ 5 significant figures unless whole (e.g. BTC `szDecimals=5` quotes whole dollars). HIP-4 outcomes: strictly in `(0, 1)`, at most 5 decimals and ≤ 5 significant figures; never rounded |
| **Size & notional limits** | Perps: min notional **10 USDC**, lots of `10^-szDecimals`. HIP-4 outcomes: min notional **1 USDC**, whole shares (`szDecimals=0`), `asset = 100_000_000 + encoding`. Off-grid or under-min fails fast (local check; 3 in a row stop strategy; simulation uses same rules) |
| **Rate limits** | No local pacing; budget/congestion rejections (text-matched via `is_rate_limited`) map to `rate_limited` → strategy [rate-limit backoff](../../architecture/prod-strategy-architecture.md#rate-limits) |

## Fills and Fees

- **Acceptance** comes from the placement reply or first order update. For modifies sharing a `cloid`, the reply or recovery history identifies the version by `oid`. A buffered `open` update supplies the venue acceptance time before buffered fills are applied.
- **Fills:** from `userFills`, deduplicated by trade ID. Fills name only `oid`, so a fill arriving before its order's ack waits for it.
- **Order end:** terminal order update reports total filled quantity; order ends once fills sum to that total. Unrequested cancels (e.g. STP, margin) map to `Expired`.
- **Fees:** from each fill's `fee` (negative for maker rebate on perps; HIP-4 outcomes pay 0 on opening/minting and spot-tier × `(1 + deployerFeeScale)` on closing/settling, charged in USDC). `maker_fee_bps` and `taker_fee_bps` are refused.

## Position and Margin

- **Perps (cross margin):** `leverage` (whole number, e.g. `5` for 5x) is set via signed `updateLeverage` before session open; exceeding `maxLeverage` stops startup. Starting position is read from `clearinghouseState`.
- **HIP-4 outcomes (fully collateralized):** `leverage` is refused and `updateLeverage` is skipped. Requires `target_base_quantity`; starting position is the `+<encoding>` share balance in `spotClearinghouseState` minus `target_base_quantity`.
- **No subaccounts or vaults:** actions are signed for the account itself (`account_address`).

## Startup and Shutdown

Startup, before any order:

1. Reads coin from `meta` (perps) or `outcomeMeta` (HIP-4 outcomes), checks instrument ID, USDC quote (outcomes), leverage (perps), and `tick_size` (for perps, checked against `allMids`; for outcomes, any tick in `(0, 1)` with ≤ 5 decimals is valid without requiring a mid).
2. Lists `openOrders`; any order on another coin stops startup.
3. Cancels resting orders on this coin by `oid` and re-reads the account.
4. Sets cross-margin leverage (perps only; skipped for HIP-4 outcomes), reads starting position (`clearinghouseState` for perps, `spotClearinghouseState` under `+<encoding>` for outcomes), and logs request budget used.
5. Opens WebSocket and subscribes to `orderUpdates` and `userFills`.
6. Arms `scheduleCancel` dead-man switch (30 s horizon; warns and continues disabled if below 1,000,000 USDC cumulative volume).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Per-order `cancelByCloid` in one batch (Hyperliquid has no immediate cancel-all) |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | `scheduleCancel` (30 s horizon), refreshed every 15 s (5 s timeout); disarmed (omitting `time`) only after a clean shutdown or successful fatal REST sweep |
| **Fatal / drop sweep** | `cancelByCloid` over socket (if connected), then REST sweep of open orders on the coin; switch stays armed if REST sweep fails |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (budget / L1 congestion) | Backoff | Text-matched (`is_rate_limited`) → `rate_limited` backoff; other refusals map to `venue_error` |
| **Missing post reply** | Recoverable | After 15 seconds, reconnect and settle outstanding orders even if other WebSocket traffic continues. |
| **Ambiguous modify history** | Fatal | If multiple unanswered requests match the same venue order after reconnect, cancel and stop to avoid misattributing fills. |
| **Lost or silent WS** | Recoverable | Routine (Hyperliquid drops sockets without notice): rejects submits meanwhile, reconnects, cancels open orders by cloid, settles via `orderStatus`, `historicalOrders` and fill history, verifies position, and re-arms `scheduleCancel` |
| **Failed `scheduleCancel` refresh** | Recoverable | Treated as health failure: triggers reconnect recovery; fatal if `scheduleCancel` cannot be re-armed |
| **Unknown fill or unexplained state** | Fatal | Socket cancels + REST open-orders sweep (disarming switch only if sweep succeeds) and stop |
| **Account liquidation** | Fatal | Socket cancels + REST sweep and stop (fills against another user's liquidation are normal) |
| **Unsettled acknowledged order** | Fatal | Socket cancels + REST sweep and stop |
| **Position mismatch after recovery** | Fatal | Socket cancels + REST sweep and stop |
| **Reused ECDSA `r`** | Fatal | Never sent; stops the venue (see [Nonces](#implementation-notes)) |

## Timestamps

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Around writing the `post` to the WebSocket ([Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)) |
| `answer_observed_ts` | When the worker received the post reply, order update, or fill |
| `venue_ts` | Hyperliquid milliseconds (same clock as market data): fill `time`, and `statusTimestamp` of order updates (`open`, terminal, rejected). Post replies carry no time; `accepted` records wait up to 200 ms for the `open` update to attach `venue_ts` (omitted if later or after fill/end) |

- Plain cancels reach the venue later than modifies; the cause is not yet known.

## Configuration

Main-dex perp:

```json
{
  "strategy_id": "Strategy:hyperliquid_btc",
  "venue": {
    "type": "Hyperliquid",
    "instrument": "HYPERLIQUID.BTCUSDCP",
    "tick_size": 1,
    "native_id": "BTC",
    "leverage": 5,
    "account_address": "0x...",
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

HIP-4 outcome market (`encoding = 10 * outcome + side` with `side ∈ {0, 1}`; e.g. outcome `71338`, side `0` → `instrument: "HYPERLIQUID.OUTCOME.71338_YES"`, `native_id: "#713380"`, spot balance coin `"+713380"`, L1 asset ID `100713380`; see [Instruments](../../reference/instruments.md#canonical-ids) and [Hyperliquid Market Data](../market-data/hyperliquid.md#instruments)):

```json
{
  "strategy_id": "Strategy:hyperliquid_hip4_btc",
  "venue": {
    "type": "Hyperliquid",
    "instrument": "HYPERLIQUID.OUTCOME.71338_YES",
    "tick_size": 0.001,
    "native_id": "#713380",
    "target_base_quantity": 0.0,
    "account_address": "0x...",
    "max_order_quantity": 100,
    "max_order_quote_notional": 100
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `native_id` | Yes | — | Main-dex perp coin (`BTC` for `HYPERLIQUID.BTCUSDCP`) or canonical HIP-4 outcome coin (`#713380` for `HYPERLIQUID.OUTCOME.71338_YES`); spot and builder-dex refused |
| `tick_size` | Yes | — | Perps: must fit Hyperliquid's 5-sig-fig price grid around mid. HIP-4 outcomes: strictly in `(0, 1)` with ≤ 5 decimals |
| `leverage` | Perps only | — | Whole number ≤ `maxLeverage` for main-dex perps; refused for fully-collateralized HIP-4 outcomes |
| `target_base_quantity` | HIP-4 outcomes only | — | Neutral outcome-share balance held when flat (`>= 0`); refused for perps |
| `account_address` | When using API wallet | Signer address | Account traded; wallet lock claims both key and account |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys refused |

### Account & funding

- For main-dex perps, fund the account's perp balance with USDC before running. For HIP-4 outcomes, fund the account's spot balance (`spotClearinghouseState`) with USDC (and any initial `+<encoding>` outcome shares reflected in `target_base_quantity`).
- Approve one dedicated API wallet per strategy on Hyperliquid's API page (can trade, cannot withdraw) and store its key in `STRATEGY_PRIVATE_KEY` in `--secrets-env`.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/hyperliquid/`: `live.rs`, `live/recovery.rs`, `orders.rs` (`modify.rs`, `replies.rs`, `settle.rs`), `signing.rs`, `wire.rs`, `units.rs`, `mod.rs`, `order_entry_tests.rs` |
| Capabilities (`HYPERLIQUID`) | `client_order_ids: true`, `modify: Supported` (`ModifyPipelining::Unordered`, `rejected_modify_keeps_parent: false`), `fills_report_fees: true`, `cancel_all: false` |
| Testnet / live checks | Perps: `hyperliquid_testnet_takes_our_signed_orders_and_cancels`, `hyperliquid_testnet_takes_our_modifies`, `hyperliquid_testnet_recovers_our_signer_from_our_signature` (`#[ignore]`; real perp orders have also traded live). HIP-4 outcomes: `hyperliquid_live_hip4_outcome_orders_modifies_and_cancels` (`#[ignore]`; verified live on mainnet with GTC post-only submit, `batchModify`, `cancelByCloid`, 1 USDC minimum notional, IOC Buy/Sell fills, and `spotClearinghouseState` balance reconciliation) plus in-process fake-venue lifecycle/recovery tests in `order_entry_tests.rs`. |

::: details Nonces
Two nonces must never repeat, and neither does:

- **Action nonce (ms):** Hyperliquid's replay guard comes from one strictly increasing counter per signer. The wallet lock keeps a second process off the same key.
- **ECDSA nonce `k`:** derived deterministically via RFC 6979 (never random), matching `eth_account` byte for byte. Every signature is checked against recent ones; any signature reusing an earlier `r` over a different digest is never sent and stops the venue.
:::
