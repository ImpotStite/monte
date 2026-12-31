# Hyperliquid Order Entry

Live trading on Hyperliquid main-dex perpetuals (cross margin) and HIP-4 outcome (prediction) markets (fully collateralized) using signed L1 actions over WebSocket, with no gas.

| | |
| --- | --- |
| **Products & IDs** | Main-dex perpetuals (`HYPERLIQUID.BTCUSDCP`, `BTC`) and HIP-4 outcomes (`HYPERLIQUID.OUTCOME.71338_YES`, `#713380`) · spot pairs (`@107`) and builder-dex perps (`xyz:TSLA`) refused |
| **Transport** | Signed L1 actions as WS `post`s (`hyperliquid-oe` worker) |
| **Auth & gas** | API wallet ECDSA key (`STRATEGY_PRIVATE_KEY`) for `account_address` or `vault_address` · no gas |
| **Order types** | Limit `Gtc`, post-only `Alo`, `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (128-bit `cloid`, pre-ack cancels supported) |
| **Native modify** | `batchModify` by cloid (same cloid, new oid, **pipelined**, crossing cancels parent) |
| **Fills** | `userFills` WS stream |
| **Fees** | Reported per fill (negative for maker rebate on perps; `fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Perps: cross margin (`leverage` required via `updateLeverage`, position from `clearinghouseState`). HIP-4 outcomes: fully collateralized (`leverage` refused, `target_base_quantity` required, share balance from `spotClearinghouseState` under `+<encoding>`) |
| **Startup** | Cancels own coin; resting orders on another coin stop startup |
| **Shutdown** | Per-order `cancelByCloid` in one batch (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | `scheduleCancel` (30 s horizon, refreshed every 15 s) |
| **Reconnect & recovery** | Reconnects, cancels open orders by cloid, checks `openOrders`, settles via WebSocket updates, `orderStatus`, `historicalOrders` and fill history, verifies position (`clearinghouseState` or `spotClearinghouseState`), re-arms `scheduleCancel` if enabled |
| **Market data** | [Hyperliquid Market Data](../market-data/hyperliquid.md) |

::: warning Watch out
- **Never re-approve a replaced API wallet address:** Hyperliquid may prune nonce state for a replaced API wallet, allowing old signed actions to be replayed. Always approve a fresh API wallet per strategy.
- **Mind the address request budget:** Hyperliquid allows 10,000 actions + 1 per USDC traded, then 1 every 10 s; every order and cancel counts, batched or not. A `modify` Quoter spends 1 action per reprice vs. 2 for `cancel_and_submit`. Startup logs budget used.
- **No local pacing & strict price/notional checks:** perp orders under 10 USDC or off the 5-significant-figure tick grid (and HIP-4 outcome orders under 1 USDC, outside `(0, 1)`, or with fractional shares) fail fast as local checks (3 in a row stop the strategy). Rate-limit rejections trigger strategy backoff via `rate_limited`.
- **HIP-4 auto-settlement at expiry:** HyperCore automatically settles expired outcome shares into USDC (removing `+<encoding>` from `spotClearinghouseState`). Flatten and shut down strategy processes before expiry so settlement does not surface as an unexplained position change during recovery.
- **Dead-man switch** defaults to `warn`. Startup can continue without venue-side cancellation protection after a volume or request budget refusal. Set `MONTE_HL_DMS_REFUSAL_POLICY=strict` to require the switch or `off` to skip it entirely.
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
- **Subaccounts and vaults:** set `vault_address` to trade a sub-account or vault (hashed into and sent with every signed action as `vaultAddress`, signed by the master account's key or API wallet). Without it, actions are signed for the account itself (`account_address`).

## Startup and Shutdown

Every startup reconciles the account before allowing new orders.

1. Reads coin from `meta` (perps) or `outcomeMeta` (HIP-4 outcomes), checks instrument ID, USDC quote (outcomes), leverage (perps), and `tick_size` (for perps, checked against `allMids`; for outcomes, any tick in `(0, 1)` with ≤ 5 decimals is valid without requiring a mid).
2. Lists `openOrders`, cancels orders on this coin by `oid`, and confirms they are gone. Orders on other coins stop startup.
3. Sets cross-margin leverage for perps, logs the request budget, and warns if the [account mode](#account--funding) makes orders slower.
4. Opens the WebSocket and subscribes to `orderUpdates` and `userFills`.
5. Repeats the open-order check and cancellation to catch orders that became visible during setup.
6. Reads the current position as the new session's starting position (`clearinghouseState` for perps, `spotClearinghouseState` under `+<encoding>` for outcomes). A failed position read stops startup.
7. Applies the dead-man switch policy from `MONTE_HL_DMS_REFUSAL_POLICY`.

| Policy | Startup behavior |
| --- | --- |
| `warn` (default) | Attempts to arm. If Hyperliquid refuses because cumulative volume is below 1,000,000 USDC or the cumulative request budget is exhausted, logs a warning and continues without the switch. Other arm errors stop startup. |
| `strict` | Requires a successful arm, even after a previous refusal. Unrecognized values also select this policy. |
| `off` | Sends no `scheduleCancel` requests. Saves the startup request and 5,760 refresh attempts per full day, but leaves orders without this protection if the process crashes or disconnects. |

After a tolerated refusal, later `warn` sessions skip arming for that account and network until the process restarts. Disabled sessions skip refresh, recovery re-arm and shutdown disarm. Once armed, a refresh failure triggers recovery and a failed re-arm stops the session under both `warn` and `strict`.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Per-order `cancelByCloid` in batches (Hyperliquid has no immediate cancel-all) |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | `scheduleCancel` (30 s horizon), refreshed every 15 s (5 s timeout); disarmed (omitting `time`) only when `openOrders` confirms an empty account and no reconciliation is pending |
| **Fatal / drop sweep** | `cancelByCloid` over socket (if connected), then a REST sweep even when no local orders remain. If it finds resting orders, shutdown requires a fresh empty read after canceling them. A failed read or remaining order prevents disarm. |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (budget / L1 congestion) | Backoff | Text-matched (`is_rate_limited`) → `rate_limited` backoff; other refusals map to `venue_error` |
| **Missing post reply** | Recoverable | After 15 seconds, reconnect and settle outstanding orders even if other WebSocket traffic continues. |
| **Ambiguous modify history** | Conditional | Recover identical unanswered modifies together when all versions were canceled or filled and trades explain each venue order’s filled size. A modify missing from history is ruled out by [invalidating its nonce](#recovering-lost-placement-and-modify-replies). Stop on conflicting evidence or timeout. |
| **Lost or silent WS** | Recoverable | Routine (Hyperliquid drops sockets without notice): rejects submits meanwhile, reconnects, cancels open orders by cloid, checks `openOrders`, settles via WebSocket updates, `orderStatus`, `historicalOrders` and fill history, verifies position, and re-arms `scheduleCancel` if enabled |
| **Failed `scheduleCancel` refresh** | Recoverable | Treated as health failure: triggers reconnect recovery; fatal if `scheduleCancel` cannot be re-armed |
| **Unexpected open order on this coin** | Recoverable | Block new orders, cancel by venue order ID, and reconcile. An unresolved order or unexpected fill stops the worker. |
| **Unknown fill or unexplained state** | Fatal | Socket cancels + REST open-orders sweep and stop |
| **Account liquidation** | Fatal | Socket cancels + REST sweep and stop (fills against another user's liquidation are normal) |
| **Unsettled sent order** | Fatal | Keep the remaining quantity reserved, report unresolved IDs, attempt socket cancels and a REST sweep, and stop |
| **Position mismatch after recovery** | Fatal | Socket cancels + REST sweep and stop |
| **Reused ECDSA `r`** | Fatal | Never sent; stops the venue (see [Nonces](#implementation-notes)) |

### Reconnect and restart

Orders whose socket write never started are rejected as unsent on disconnect,
including later batches after a failed write. The failed write itself has an
unknown outcome. A `MissingOrder` cancel reply, `unknownOid` lookup, failed read, empty book or
flat position cannot establish the outcome of a sent placement or modify.
During recovery the worker retries cancels by venue order ID for resting
orders on the coin. Trading resumes only after terminal outcomes and fills
agree, the position matches and a fresh read shows no orders resting on the coin.
Even when the worker has no local orders, it checks `openOrders` after
reading the position. It requests cancellation of any resting orders on
the coin and retains their venue IDs. A newly discovered ID invalidates
the position check. Recovery must account for it through local order
history or verify its terminal status and check fill history before
repeating both account checks. An untracked fill stops trading even if
another fill offsets it.

If several unanswered requests under one `cloid` share a price and size,
recovery waits for one distinct canceled or filled venue order per request. Each
`oid` must have exactly its filled quantity (`origSz - sz`) accounted for
by distinct trades. A repeated trade ID counts once. Missing trades keep
the group pending. Contradictory quantities, sides, fees or trade IDs stop
recovery, even if the net position agrees. Recovery compares buffered socket
trades with REST fill history in the same poll. It books the group only
after the account position matches the projected inventory and the venue
reports no resting orders. An unmatched socket open needs its own terminal
confirmation.

The order manager books these trades on a closed accounting record per
venue order. It releases the original requests without guessing which
one traded. Each fill still affects inventory, fees and PnL. In response
CSV, filter `response_detail=ambiguous_modify` out of analyses that join
fills to individual submissions. The `venue_order_id` and `fill_id` remain
the exchange IDs. JSONL records include `group_members` (candidate request
IDs) and `group_venue_order_id`. The accounting ID ends in `|group-<oid>`.

Order settlement and position confirmation each have a 30-second retry
budget. Losing the replacement socket keeps the remaining budget for the
current phase. Each phase reads immediately and then waits 1, 2, 4 and up to 8
seconds between passes, shortening the final wait at the deadline. Fill
history starts five seconds before the oldest unresolved order. A failed
read or an untracked venue order ID restores the original recovery window.
The worker must resolve a failed fill read even if net inventory matches.
Closing the last tracked order keeps the worker listening for queued updates
through the rest of the wait.
When recovering orders, the worker keeps checking for resting orders at
one-second intervals during both phases, even if the first position read fails. A new open order during
position verification interrupts the wait and triggers recovery again.
The worker pings the socket during recovery waits without refreshing
`scheduleCancel`. A persistent rate limit or position mismatch still stops recovery.

A new process runs the startup checks automatically. It has no record of the
previous process's unresolved client order IDs. The checks cover orders visible
at the exchange and the current position. An earlier request could still
arrive after the final check. If the WebSocket reports an unexpected open
order, the worker can cancel it by venue order ID even when the client ID
is missing or `openOrders` has yet to list it. Trading stays blocked until
the venue confirms cancellation, the position matches and the account has
no resting orders. If recovery stopped with unresolved orders, use
the IDs in the shutdown log to check order history and fills before restarting.

### Recovering lost placement and modify replies

A connection can drop after Monte writes a batch of orders but before it
receives a reply. For example, if neither quote in a two-sided batch, or a
modify that would have repriced one, appears in the exchange history, Monte
still has to rule out delayed execution.
On both mainnet and testnet, Monte automatically attempts
[nonce invalidation](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#invalidate-pending-nonce-noop)
for eligible batches. If the outcome remains unknown at the settlement
deadline, the worker stops.

Each fresh placement batch gets a 10-second
`expiresAfter` deadline. Expiration limits how late the action can execute.
It cannot tell us whether it already executed. A stale action costs five
times the usual address rate limit.

A nonce is a number the exchange accepts once per signer. When every client
order ID in an unanswered batch returns `unknownOid` in one pass and there
is no conflicting evidence, recovery tries one `noop` using that batch's
nonce. This action consumes the nonce without placing an order. Monte
requires an explicit success and a subsequent successful fill read.

Modifies keep the client order ID of the order they replace, so `orderStatus`
cannot look up one version. A modify counts as missing when a successful
`historicalOrders` read has no order that matches it. Recovery then tries the
same one-time `noop` with the modify batch's nonce. Success proves that the
modify never ran. The order it would have replaced still has to be settled
separately. An order update or fill that is not yet matched to a request blocks
this step.

Monte keeps pending batches and successful `noop` replies while it reconciles
other orders. If a resting order appears only in a REST snapshot, Monte
queries its venue order ID even while the batch is unresolved. When several
identical modifies share a client ID, their history can account for a fill
as a group. The group must match the fill history before that fill stops
blocking invalidation. Monte still waits for account confirmation before
booking the group’s trades. It never sends a second `noop` for the same batch.

Confirmed invalidations produce `Reconnecting` rejections. They apply retry
cooldowns without counting toward a strategy stop. A missing or ambiguous
reply, including a duplicate nonce error, leaves the normal settlement rules
in force. Cancels stay on their usual path. Trading still requires
a matching position and a fresh check for resting orders.

The ignored test `hyperliquid_testnet_placement_invalidation_race` sends
immediate-or-cancel buys to testnet in both arrival orders. Use an isolated,
funded testnet signer in `HYPERLIQUID_TESTNET_KEY`. These orders can fill.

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
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding the API wallet's private key |
| `account_address` | When an API wallet trades the master account directly | Signer address | Account traded; wallet lock claims both key and account |
| `vault_address` | When trading sub-account/vault | *(none)* | Sub-account or vault address (`vaultAddress` on every signed action); signed by master key/API wallet; mutually exclusive with `account_address` |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys refused |

### Account & funding

- For main-dex perps, fund the account's perp balance with USDC before running. For HIP-4 outcomes, fund the account's spot balance (`spotClearinghouseState`) with USDC (and any initial `+<encoding>` outcome shares reflected in `target_base_quantity`).
- Approve one dedicated API wallet per strategy on Hyperliquid's API page (can trade, cannot withdraw) and store its key in `STRATEGY_PRIVATE_KEY` in `--secrets-env`.
- Keep the account in **Manual (Standard)** mode, set under **Account Type** on Hyperliquid's portfolio page. The [account mode](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/account-abstraction-modes) decides whether spot and perp balances are shared. In **Unified** or **Portfolio margin** mode, cancels and post-only orders [lose the priority](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/optimizing-latency) that normally puts them ahead of other orders, so stale quotes stay exposed for longer. Startup warns about these modes but still trades. It does not notice a later change, and Hyperliquid's website can offer to switch an account to Unified.
- With an API wallet, set `account_address` only when trading the master account directly. To trade a sub-account or vault, replace `account_address` in the examples with `vault_address` and supply the sub-account or vault address.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/hyperliquid/`: `live.rs`, `live/recovery.rs`, `orders.rs` (`modify.rs`, `replies.rs`, `settle.rs`), `signing.rs`, `wire.rs`, `units.rs`, `mod.rs`, `order_entry_tests.rs` |
| Capabilities (`HYPERLIQUID`) | `client_order_ids: true`, `modify: Supported` (`ModifyPipelining::Unordered`, `rejected_modify_keeps_parent: false`), `fills_report_fees: true`, `cancel_all: false` |
| Testnet / live checks | Perps: `hyperliquid_testnet_takes_our_signed_orders_and_cancels`, `hyperliquid_testnet_takes_our_modifies`, `hyperliquid_testnet_recovers_our_signer_from_our_signature` (`#[ignore]`; real perp orders have also traded live). HIP-4 outcomes: `hyperliquid_live_hip4_outcome_orders_modifies_and_cancels` (`#[ignore]`; verified live on mainnet with GTC post-only submit, `batchModify`, `cancelByCloid`, 1 USDC minimum notional, IOC Buy/Sell fills, and `spotClearinghouseState` balance reconciliation) plus in-process fake-venue lifecycle/recovery tests in `order_entry_tests.rs`. |

::: details Nonces
The signer uses two kinds of nonce.

- **Action nonce (ms):** Hyperliquid's replay guard comes from one strictly increasing counter per signer. The recovery `noop` competes for an existing placement nonce without changing the counter. The wallet lock keeps a second process off the same key.
- **ECDSA nonce `k`:** derived deterministically via RFC 6979 (never random), matching `eth_account` byte for byte. Every signature is checked against recent ones; any signature reusing an earlier `r` over a different digest is never sent and stops the venue.
:::
