# Hyperliquid Order Entry

Live trading on Hyperliquid, an exchange that runs its order book on its own blockchain
(its "L1"). Two products are supported: perpetuals, and outcome markets, whose shares
pay out on a yes-or-no question. Hyperliquid calls outcome markets HIP-4, after the
proposal that added them. Orders, cancels and modifies are signed messages ("L1
actions") sent over a WebSocket, with no gas. Replies, order updates and fills come back
on the same WebSocket.

| | |
| --- | --- |
| **Products & IDs** | Main-dex perpetuals (`HYPERLIQUID.BTCUSDCP`, `BTC`) and HIP-4 outcomes (`HYPERLIQUID.OUTCOME.71338_YES`, `#713380`) · spot pairs (`@107`) and builder-dex perps (`xyz:TSLA`, listed by third parties) refused |
| **Transport** | Signed L1 actions as WebSocket `post` requests (`hyperliquid-oe` worker) |
| **Auth & gas** | API wallet ECDSA key (`STRATEGY_PRIVATE_KEY`) for `account_address` or `vault_address` · no gas |
| **Order types** | Limit `Gtc`, post-only `Alo`, `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (128-bit `cloid`, pre-ack cancels supported) |
| **Native modify** | `batchModify` by `cloid`: same `cloid`, new venue order ID (`oid`), [pipelined](#modifies) · a post-only modify that would cross leaves nothing resting |
| **Fills** | `userFills` WebSocket stream |
| **Fees** | Reported per fill (negative for maker rebate on perps; `fills_report_fees: true`; fee config keys refused) |
| **Funding** | Perps: `userFundings` WebSocket stream, counted in the strategy's PnL. See [Fills and Fees](#fills-and-fees) |
| **Position & margin** | Perps: cross margin, `leverage` required. HIP-4 outcomes: fully collateralized, `target_base_quantity` required. See [Position and Margin](#position-and-margin) |
| **Startup** | Cancels own coin; resting orders on another coin stop startup |
| **Shutdown** | Cancels each order by `cloid`, in batches of up to 50 (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | `scheduleCancel` (30 s horizon, refreshed every 15 s). Startup can continue [without it](#dead-man-switch-policy) |
| **Reconnect & recovery** | Reconnects and cancels our open orders. Checks what happened to each, then fills and position, before trading again |
| **Market data** | [Hyperliquid Market Data](../market-data/hyperliquid.md) |

::: warning Watch out
- **Never re-approve an API wallet address you have replaced.** Someone could resend your old signed orders and Hyperliquid would accept them, because it may forget which request numbers (nonces) a replaced wallet has used. Always approve a fresh API wallet per strategy.
- **You can run out of requests.** Hyperliquid gives each address 10,000 actions, plus 1 per USDC traded. After that it allows 1 every 10 s. Every order and cancel counts, batched or not. A Quoter in `modify` mode spends 1 action per reprice, and one in `cancel_and_submit` mode spends 2. Startup logs the budget used. You can reserve more at [0.0005 USDC per action](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#reserve-additional-actions). To see that cost in a backtest, set [`order_quota`](../../reference/config-schema.md#order-quota) to `{"HYPERLIQUID": {"earned_per_quote": 1, "price_quote": 0.0005, "count_cancels": true}}`.
- **Three badly priced or sized orders in a row stop the strategy.** A price off the grid (perps allow 5 significant figures; outcomes must be inside `(0, 1)`), a fractional number of outcome shares, or a value under 10 USDC (perps) or 1 USDC (outcomes) counts as a failed local check. See [Price and size limits](#price-and-size-limits).
- **Monte does not slow down to stay within rate limits.** When Hyperliquid refuses a request for going over one (`rate_limited`), the strategy backs off.
- **Stop an outcome strategy before its market expires.** Flatten the position and shut down first. At expiry Hyperliquid turns the shares into USDC by itself (removing `+<encoding>` from `spotClearinghouseState`), which recovery would see as an unexplained position change.
- **Orders may be left resting after a crash.** By default (`warn`), startup continues without the dead-man switch if Hyperliquid refuses it for low volume or a spent request budget. Set `MONTE_HL_DMS_REFUSAL_POLICY=strict` to require the switch, or `off` to skip it entirely.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | Chosen before sending: a 128-bit `cloid` made of the run's start time and a counter. Cancels name it (`cancelByCloid`) |
| **Cancel priority** | Cancels ask for faster handling (`"f": true`, priority in Hyperliquid's queue of pending actions). This is safe because Monte places no trigger orders |
| **Pre-ack cancels** | Supported. See [Cancels](#cancels) |
| **Cancels during modifies** | One cancel covers every version of the order. See [Cancels](#cancels) |
| **Batching** | Queued requests go out as one signed action per kind: one for cancels, and one for orders of each time in force. The address budget still counts every order |
| **In-flight limit** | Up to **64** `post` requests await replies at once. More wait in the worker |
| **Post-only** | Sent as `Alo`. An order that would cross is rejected, and counts toward the [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | One that matches nothing expires. Hyperliquid calls that a rejection, but Monte does not count it toward submit rejects |
| **Modify (`batchModify`)** | Replaces the order under the same `cloid`, with a new `oid`. See [Modifies](#modifies) |
| **Price grid** | At most 5 significant figures, with a limit on decimals. See [Price and size limits](#price-and-size-limits) |
| **Size & notional limits** | Minimum value **10 USDC** for perps and **1 USDC** for outcomes. See [Price and size limits](#price-and-size-limits) |
| **Rate limits** | Monte does not pace requests. A refusal over the request budget or a congested chain (recognized by its text, `is_rate_limited`) becomes `rate_limited`, and the strategy [backs off](../../architecture/prod-strategy-architecture.md#rate-limits) |

### Cancels

- **Order not sent yet:** the order is removed locally and the cancel succeeds
  (`CancelAccepted`). If it was a modify, the order it would have replaced is
  canceled too.
- **New order sent but not acknowledged:** the cancel goes out at once. If
  Hyperliquid refuses it because the order was never placed, Monte sends it once
  more after the acknowledgment.
- **Order with modifies in progress:** all versions share one `cloid`, so one
  cancel covers them. If another version survives, a queued cancel follows it. A
  cancel that is in flight or accepted waits for the update that ends the order. A
  refused cancel applies to the surviving order, even if the version it was aimed at
  has ended.

### Modifies

- **Several at once:** a second modify can be sent before the first is answered
  ([pipelined modifies](../../concepts/order-management.md#pipelined-modifies),
  `ModifyPipelining::Unordered`). They can take effect out of order, so an older
  modify can land last. The Quoter then checks the surviving order against the
  latest signal.
- **A post-only modify that would cross:** Hyperliquid cancels the old order and
  rejects the new one (`Error placing new order during modify`).
- **A modify of an order that is gone** places nothing.

### Price and size limits

| Limit | Perps | HIP-4 outcomes |
| --- | --- | --- |
| **Price** | At most `6 - szDecimals` decimals, and at most 5 significant figures unless whole. BTC has `szDecimals=5`, so in practice it is quoted in whole dollars | Strictly inside `(0, 1)`, at most 5 decimals and at most 5 significant figures |
| **Size** | Steps of `10^-szDecimals` | Whole shares (`szDecimals=0`) |
| **Minimum value** | **10 USDC** | **1 USDC** |
| **Asset ID in signed orders** | The coin's place in Hyperliquid's list | `100_000_000 + encoding` |

- **Prices are never rounded.** The worker refuses a price or size off the grid
  without sending it.
- **Orders under the minimum value:** Actors do not send them. The worker itself does
  not check. If one goes out, Hyperliquid refuses it (`BelowMinimumValue`).
- **All of these count as failed local checks,** including a refusal by Hyperliquid
  itself. Three in a row stop the strategy.
- Simulation uses the same rules.

## Fills and Fees

- **When an order counts as accepted:** on the reply to the placement or on the first order update, whichever comes first. Modified orders share a `cloid`, so for them the reply or the recovery history shows which version it was, by `oid`. If an `open` update has already arrived, its time is recorded as the acceptance time before any waiting fills are applied.
- **Fills** come from `userFills`, and each trade ID counts once. A fill names only the `oid`, so one that arrives before its order's ack waits for it.
- **When an order ends:** the last order update gives the total quantity filled. The order ends once its fills add up to that. If Hyperliquid cancels an order we did not ask it to, it is reported as `Expired`. Examples are self-trade prevention (STP, which stops us trading with ourselves) and too little margin.
- **Fees** come with each fill (`fee`), so `maker_fee_bps` and `taker_fee_bps` are refused:
  - Perps: a negative fee is a maker rebate.
  - HIP-4 outcomes, charged in USDC: 0 to open (mint) shares. To close or settle, the account's spot fee rate × `(1 + deployerFeeScale)`.
- **Funding (perps):** each payment in `userFundings` counts once, by its `time`, and only for the traded coin. `usdc` is positive when we receive it. Every subscription starts with the account's last 100 payments across all coins (measured 2026-12-29). Those from before startup don't count. After a reconnect, the ones not seen before do.

## Position and Margin

- **Perps** use cross margin: the whole perp balance backs every position. Startup sets `leverage` (a whole number, such as `5` for 5x) with a signed `updateLeverage`, before the session opens. A value above `maxLeverage` stops startup. The starting position comes from `clearinghouseState`.
- **HIP-4 outcomes** are fully collateralized: you pay for shares in full, so there is no leverage. `leverage` is refused and `updateLeverage` is skipped. `target_base_quantity` is required. The starting position is the share balance (`+<encoding>` in `spotClearinghouseState`) minus `target_base_quantity`.
- **Sub-accounts and vaults:** set `vault_address` to trade one. The master account's key or API wallet signs, and every signed action includes the address (`vaultAddress`). Without it, actions are signed for the account itself (`account_address`).

## Startup and Shutdown

Startup claims the wallet lock on both the signing key and the account traded. It then
runs these checks every time, before allowing new orders:

1. Reads the coin from `meta` (perps) or `outcomeMeta` (HIP-4 outcomes). Checks the instrument ID, the USDC quote (outcomes), leverage (perps), and `tick_size`. A perp's tick is checked against its current mid price (`allMids`). An outcome's can be any tick in `(0, 1)` with at most 5 decimals, and needs no mid price.
2. Lists `openOrders`, cancels orders on this coin by `oid`, and confirms they are gone. Orders on other coins stop startup.
3. Sets cross-margin leverage for perps, logs the request budget, and warns if the [account mode](#account--funding) makes orders slower.
4. Opens the WebSocket and subscribes to `orderUpdates` and `userFills`, plus `userFundings` for perps.
5. Repeats the open-order check and cancellation, to catch orders that became visible during setup.
6. Reads the current position as the new session's starting position (`clearinghouseState` for perps, `spotClearinghouseState` under `+<encoding>` for outcomes). A failed position read stops startup.
7. Applies the dead-man switch policy from `MONTE_HL_DMS_REFUSAL_POLICY`.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels each order by `cloid` (`cancelByCloid`), in batches. Hyperliquid has no immediate cancel-all |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | `scheduleCancel` (30 s horizon), refreshed every 15 s (5 s timeout). See below for when it is turned off |
| **Fatal / drop sweep** | Cancels by `cloid` over the socket if connected, then sweeps over REST even when no local orders remain |

- **After a sweep that finds resting orders,** shutdown reads the open orders again
  and requires an empty list.
- **The switch is turned off** (`scheduleCancel` with no `time`) only when `openOrders`
  confirms an empty account and no order is still being reconciled. A failed read or
  a remaining order leaves it on.

### Dead-man switch policy

Hyperliquid can refuse to start the switch. The policy decides what happens then:

| Policy | Startup behavior |
| --- | --- |
| `warn` (default) | Tries to start the switch. Continues without it, with a warning, in the two cases below. Any other error stops startup |
| `strict` | Requires the switch to start, even after a previous refusal. Unrecognized values also select this policy |
| `off` | Sends no `scheduleCancel` requests. Orders have no protection if the process crashes or disconnects |

- **Refusals `warn` tolerates:** the account's cumulative volume is below 1,000,000
  USDC, or its cumulative request budget is exhausted.
- **After a tolerated refusal,** later `warn` sessions do not try again for that
  account and network until the process restarts.
- **What `off` saves:** the startup request and 5,760 refresh attempts per full day.
- **A session without the switch** skips refreshing it, restarting it in recovery
  and turning it off at shutdown.
- **Once the switch is running,** a failed refresh triggers recovery, and failing to
  restart it then stops the session. This holds under both `warn` and `strict`.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (request budget or L1 congestion) | Backoff | Recognized by their text (`is_rate_limited`) and reported as `rate_limited`. Other refusals become `venue_error` |
| **Missing post reply** | Recoverable | After 15 seconds, reconnects and settles outstanding orders, even if other WebSocket traffic continues |
| **Ambiguous modify history** | Conditional | Several identical modifies went unanswered. Recovers them [as a group](#identical-unanswered-modifies), and stops on conflicting evidence or timeout |
| **Lost or silent WebSocket** | Recoverable | Routine: Hyperliquid drops sockets without notice. Rejects new orders meanwhile, and [recovers](#reconnect-and-restart) |
| **Failed `scheduleCancel` refresh** | Recoverable | Treated as a lost connection and recovers. Fatal if the switch cannot be restarted |
| **Unexpected open order on this coin** | Recoverable | Blocks new orders, cancels it by venue order ID, and reconciles. An unresolved order or unexpected fill stops the worker |
| **Unknown fill or unexplained state** | Fatal | Cancels over the socket, sweeps open orders over REST, and stops |
| **Account liquidation** (Hyperliquid closes our position for lack of margin) | Fatal | Same. Fills against another user's liquidation are normal |
| **Unsettled sent order** | Fatal | Same. Also keeps the order's remaining quantity reserved and logs the unresolved IDs |
| **Position mismatch after recovery** | Fatal | Same |
| **Reused ECDSA `r`** (a repeated signing number, which could reveal the key) | Fatal | The signature is never sent, and the venue stops (see [Nonces](#implementation-notes)) |

### Reconnect and restart

After a lost connection, the worker:

1. Rejects as unsent every order whose socket write never started, including later
   batches after a failed write. The failed write itself has an unknown outcome.
2. Reconnects and cancels our open orders by `cloid`. It retries by venue order ID for
   any still resting on the coin (`openOrders`).
3. Settles each order from WebSocket updates, `orderStatus`, `historicalOrders` and
   fill history.
4. Checks the position (`clearinghouseState` or `spotClearinghouseState`), then reads
   the open orders again.
5. Restarts `scheduleCancel` if enabled, and resumes trading.

Trading resumes only when all of these hold: every order has a final outcome, the
fills agree with those outcomes, the position matches, and a fresh read shows no
orders resting on the coin.

**What does not prove an outcome.** For a placement or modify that was sent, none of
these settles what happened: a `MissingOrder` reply to a cancel, an `unknownOid`
lookup, a failed read, an empty book or a flat position.

**Orders found late:**

- The worker checks `openOrders` after reading the position, even when it has no local
  orders. It asks to cancel any order resting on the coin and keeps its venue ID.
- A newly found ID invalidates the position check. Recovery must account for it
  through local order history, or verify that it has ended and check fill history.
  It then repeats both account checks.
- An untracked fill stops trading, even if another fill offsets it.

**Time limits:**

- Settling orders and confirming the position each have a 30-second retry budget.
  Losing the replacement socket keeps the budget left for the current phase.
- Each phase reads immediately, then waits 1, 2, 4 and up to 8 seconds between
  passes. The final wait is shortened to end at the deadline.
- Fill history starts five seconds before the oldest unresolved order. A failed read
  or an untracked venue order ID restores the original recovery window. The worker
  must resolve a failed fill read even if the net position matches.

**While waiting:**

- After the last tracked order closes, the worker keeps listening for queued updates
  through the rest of the wait.
- When recovering orders, it checks for resting orders every second in both phases,
  even if the first position read fails. A new open order during the position check
  interrupts the wait and triggers recovery again.
- It pings the socket but does not refresh `scheduleCancel`.
- A persistent rate limit or position mismatch still stops recovery.

#### Identical unanswered modifies

If several unanswered requests under one `cloid` share a price and size, nothing says
which one traded. Recovery settles them as a group:

- It waits for one distinct canceled or filled venue order per request.
- Each `oid` must have exactly its filled quantity (`origSz - sz`) accounted for by
  distinct trades. A repeated trade ID counts once. Missing trades keep the group
  pending.
- Contradictory quantities, sides, fees or trade IDs stop recovery, even if the net
  position agrees.
- Trades received on the socket are compared with REST fill history in the same pass.
- The group is booked only after the account position matches the expected one and
  Hyperliquid reports no resting orders. An `open` update on the socket that matches
  no request needs its own confirmation that the order ended.
- A modify missing from the history is ruled out by
  [invalidating its nonce](#recovering-lost-placement-and-modify-replies).

The order manager books these trades on a closed accounting record per venue order.
It releases the original requests without guessing which one traded. Each fill still
affects inventory, fees and PnL. In the output files:

- In response CSV, filter `response_detail=ambiguous_modify` out of analyses that join
  fills to individual submissions.
- `venue_order_id` and `fill_id` remain the exchange IDs.
- JSONL records include `group_members` (candidate request IDs) and
  `group_venue_order_id`. The accounting ID ends in `|group-<oid>`.

#### Restarting the process

A new process runs the startup checks automatically. They cover orders visible at the
exchange and the current position. The process has no record of the previous one's
unresolved client order IDs, so an earlier request could still arrive after the final
check.

If the WebSocket reports an unexpected open order, the worker can cancel it by venue
order ID, even when the client ID is missing or `openOrders` has yet to list it.
Trading stays blocked until Hyperliquid confirms the cancellation, the position matches
and the account has no resting orders.

If recovery stopped with unresolved orders, use the IDs in the shutdown log to check
order history and fills before restarting.

### Recovering lost placement and modify replies

A connection can drop after Monte writes a batch of orders but before it receives a
reply. Suppose neither quote of a two-sided batch appears in the exchange history, or
a modify that would have repriced one does not. Monte still has to rule out that the
request executes late.

Its tool is the nonce, a number the exchange accepts once per signer. If Monte uses up
the batch's nonce with an action that does nothing (`noop`), the batch can never run.
Hyperliquid calls this
[nonce invalidation](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#invalidate-pending-nonce-noop).
Monte attempts it automatically for eligible batches, on both mainnet and testnet. If
the outcome remains unknown at the settlement deadline, the worker stops.

**New orders.** Recovery tries one `noop` with the batch's nonce when every client order
ID in an unanswered batch returns `unknownOid` in one pass and no evidence conflicts.
Monte requires an explicit success and a subsequent successful fill read.

**Modifies.** These keep the client order ID of the order they replace, so `orderStatus`
cannot look up one version. A modify counts as missing when a successful
`historicalOrders` read has no order that matches it. Recovery then tries the same
one-time `noop` with the modify batch's nonce. Success proves that the modify never
ran. The order it would have replaced still has to be settled separately. An order
update or fill that is not yet matched to a request blocks this step.

**Rules for both:**

- Monte never sends a second `noop` for the same batch.
- Pending batches and successful `noop` replies are kept while other orders are
  reconciled.
- If a resting order appears only in a REST snapshot, Monte queries its venue order ID,
  even while the batch is unresolved.
- When several identical modifies share a client ID, their history can account for a
  fill as a group. The group must match the fill history before that fill stops
  blocking invalidation. Monte still waits for account confirmation before booking the
  group's trades.
- A confirmed invalidation produces `Reconnecting` rejections. They apply retry
  cooldowns without counting toward a strategy stop.
- A missing or ambiguous reply, including a duplicate nonce error, leaves the normal
  settlement rules in force.
- Cancels stay on their usual path. Trading still requires a matching position and a
  fresh check for resting orders.

**Deadline on new orders.** Each fresh placement batch also carries a 10-second
`expiresAfter`, which limits how late it can execute. It cannot tell us whether the
batch already executed. A stale action costs five times the usual address rate limit.

The ignored test `hyperliquid_testnet_placement_invalidation_race` sends
immediate-or-cancel buys to testnet in both arrival orders. Use an isolated,
funded testnet signer in `HYPERLIQUID_TESTNET_KEY`. These orders can fill.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the signed `post` to the WebSocket |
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
