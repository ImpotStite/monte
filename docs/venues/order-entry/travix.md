# Travix Order Entry

Live trading on Travix perpetuals using EIP-191 wallet-login Bearer JWT over REST for orders/cancels and an authenticated WebSocket (`v1_orders`, `v1_positions`) for updates.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`TRAVIX.MONUSDCP`, `MON-USDC`) |
| **Transport** | REST (`/api/v1/order`) + private WS (`v1_orders`, `v1_positions`; `travix-oe` worker) |
| **Auth & gas** | EIP-191 `personal_sign` (`private_key_env`) → Bearer JWT · no gas |
| **Order types** | Limit `GTC` (`1`), `IOC` (`2`), `Post-Only` (`4`) (`post_only` not required) |
| **Client order IDs** | No for cancels (`client_order_ids: false`; cancels require venue `order_id`, no pre-ack cancels) |
| **Native modify** | No (`price_change_mode: modify` refused at startup) |
| **Fills** | `v1_orders` WS triggers `GET /api/v1/order/trades` |
| **Fees** | Reported per trade (`fills_report_fees: true`; fee config keys refused; simulation requires explicit `fees_bps`) |
| **Position & margin** | `cross` (`2`, default) or `isolated` (`1`), optional `leverage`; starting position from `GET /api/v1/position` |
| **Startup** | Cancels own market; resting orders on another market stop startup |
| **Shutdown** | Per-order REST `DELETE` + open-orders sweep (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Re-authenticates JWT, reconnects WS, uses RecoveryManager to reconcile `order`, `order/history`, `order/trades`, and `position` |
| **Market data** | [Travix Market Data](../market-data/travix.md) |

::: warning Watch out
- **Live funded-account order entry has not yet been run:** tested against an in-process fake Travix REST + WS server only.
- **Fills incur an extra REST round trip:** the `v1_orders` WebSocket does not carry per-trade fees or fill details, so each fill update triggers a `GET /api/v1/order/trades` REST lookup before `monte` emits the fill and updates inventory. Orders keep going out during the lookup, so a strategy can briefly quote on its old position.
- **Unconfirmed default fees:** Travix has not published a public fee schedule, so `default_fee_bps` is `None`. Live fills read exact fees from `GET /api/v1/order/trades`; simulations must specify explicit `fees_bps`.
- **No pre-ack cancels and no modify:** `client_order_ids: false` means `OrderManager` holds cancels until `Accepted` supplies `venue_order_id`. `price_change_mode: modify` is refused.
- **One wallet, one strategy:** wallet lock claims the derived EVM address; open orders on another contract pair stop startup.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | `POST /api/v1/order` with `pair_name`, `side` (`1` buy, `2` sell), `is_market: false`, decimal `price`/`quantity`, `lever`, `margin_type` (`1` isolated, `2` cross), `time_in_force`, `idempotency_key`, and `client_order_id` |
| **GTC** | `time_in_force: 1` |
| **IOC** | `time_in_force: 2` |
| **Post-only** | `time_in_force: 4`; crossing maps to `PostOnlyWouldCross` |
| **Cancellation** | `DELETE /api/v1/order/{order_id}?contract_pair_id={pair_id}`. `OrderManager` waits for `venue_order_id` (`client_order_ids: false`); direct cancel of an unacked order fails locally with `InvalidOrder` |
| **Concurrency** | Up to `max_requests_in_flight` submits (default 16) and, separately, as many cancels await a reply at once. The rest wait their turn, and a stuck submit never delays a cancel. This is not a rate limit: with fast replies the adapter can still send many requests per second. A cancel and a submit sent together can arrive in either order, so with `cancel_and_submit` both orders can briefly rest |
| **Modify** | Refused at startup (`price_change_mode: modify`) |
| **Local checks** | `tick_size` must be an integer multiple of `price_tick`. Off-tick (`InvalidPrice`), off `quantity_step` or outside `[min_quantity, max_quantity]` (`InvalidSize`), and `< min_notional` (`BelowMinimumValue`) fail fast locally before HTTP send |
| **Send times** | `send_start_ts` and `send_done_ts` recorded around each REST call (`sent: false` on local reject) |
| **Reject mapping** | HTTP 429 / rate-limit → `RateLimited`; post-only cross → `PostOnlyWouldCross`; already-filled / not-live cancel → `OrderAlreadyFilled` / `OrderNotLive`; price/size/notional → local codes; insufficient margin / other → `VenueError` |

## Fills and Fees

- **Acceptance:** `POST /api/v1/order` ack (or earlier `v1_orders` WS update) accepts the order.
- **Fills & exact fees:** `v1_orders` partial/full fill updates trigger `GET /api/v1/order/trades` reconciliation, emitting each fill with its trade ID, price/quantity, venue timestamp, and exact net fee (`actual_fee - actual_rebate`, or `fee_balance_delta`).
- **Late trades:** the trade list can lag behind `v1_orders`. The worker reads it again after 50 ms, then less often, and keeps trading meanwhile. If reported fills are still missing after 2 seconds, or one read takes that long, it reconnects and recovers.
- **Fills before the ack:** a trade can be listed before the submit that caused it is answered. The worker holds such a trade until every submit that could have caused it is answered, without reconnecting. If none did, the trade is on an unknown order and the strategy stops.
- **Trade IDs:** Travix names each trade by `match_id`, which becomes the fill's `fill_id`. The adapter also accepts `trade_id`, `tradeId`, and `id`. It recognizes a trade it has already handled by order ID and trade ID together, because two of our own orders that trade with each other could share one `match_id`. A trade with no usable ID stops the strategy, or refuses startup, since it could be counted twice or missed.
- **Linking a trade to its order:** trades carry `order_id` but no client order ID, so `order_id` is the only link. Open orders, history, and `v1_orders` updates carry both IDs, so they can identify an order whose submit response was lost.
- **Order end:** During recovery, a complete fill or a terminal report with the final cumulative quantity settles the order once all its fills are accounted for. Unsolicited venue cancels map to `Expired`.
- **No fee overrides:** `maker_fee_bps` and `taker_fee_bps` are refused live (`fills_report_fees: true`).

## Position and Margin

- **Margin & leverage:** `margin_type` (`2` cross default, or `1` isolated) and optional `leverage` (defaults to contract `default_leverage`, validated ≤ `max_leverage`). In `cross` margin, the entire account collateral backs the position against liquidation; in `isolated` margin, only the margin allocated to that position is at risk (limiting downside per position at the cost of a tighter liquidation price).
- **Starting position:** read from `GET /api/v1/position` (long positive, short negative); see [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Wallet telemetry:** polls collateral (`GET /api/v1/account/balance`) and open position (`GET /api/v1/position`).

## Startup and Shutdown

Startup, before any order:

1. Resolves contract pair via `GET /api/v1/contract/pairs` and `GET /api/v1/contract/pairs/{id}`, checking `instrument`, `tick_size`, and `leverage <= max_leverage`.
2. Authenticates EVM wallet via `POST /api/v1/auth/nonce` + EIP-191 `personal_sign` + `POST /api/v1/auth/connect`.
3. Queries `GET /api/v1/order`: refuses startup if any order rests on another pair; cancels all resting orders on the configured market.
4. Snapshots existing trades (`GET /api/v1/order/trades`), so they are not reported as new fills, and starting position (`GET /api/v1/position`), then connects and authenticates the private WS (`{"type":"auth","token":"<jwt>"}`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels all active orders by `order_id` over REST, then runs a final `GET /api/v1/order` sweep |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Same per-order REST cancel + open-orders sweep before exiting |

## Failures and Recovery

Before recovering or stopping, the worker waits for the answer to each request
already sent, which can take up to the 15-second HTTP timeout. Otherwise an
order could reach the book after the worker had checked for open orders. It
refuses requests that are still queued with `Reconnecting`. When stopping, it
cancels the orders it knows of first, then sweeps again after the wait.

RecoveryManager keeps confirmed resting orders. It checks open orders,
recent trades, and queued private updates before verifying position. When
an order disappears, the worker queries `GET /api/v1/order/history` if it
still needs the order’s identity or terminal status.
A live cancellation without a final cumulative quantity starts recovery
immediately. The worker waits for outstanding fills before publishing that
cancellation. The worker reconciles attributable trades and private updates
before waiting for history. A full fill can settle an order on its own.
History also lists orders that are still open, so a history row ends an order
only if its status is filled or canceled.
If another trade on the same page needs an order ID lookup, the worker
retains that trade across reconnects and blocks resumption until it can
attribute the execution. The ledger also keeps terminal reports without
client IDs until it can match the venue order ID. A deferred cancellation
keeps the original private update’s venue timestamp when history supplies
the missing quantity.

An empty book and a matching position cannot rule out offsetting fills.
A lost cancel stays unresolved until the venue confirms a terminal outcome
or a fresh read shows the order still resting.

Each pass requests at most 100 recent trades and 100 recent history records.
If required evidence has already rolled off those pages and the private
stream cannot supply it, settlement can time out. The worker then attempts
to cancel outstanding orders and stops.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **HTTP 429 / rate limit** | Backoff | `RejectReason::RateLimited` → strategy backoff |
| **Uncertain submission, including HTTP 5xx** | Recoverable until the settlement deadline | Retains the client order ID across empty snapshots. Polls open orders and trades and replays queued private WebSocket updates. Live trades carry no client order ID, so a fill waits until an open order, history record, or private update links its venue order ID to the submission. A partial fill leaves the remainder unresolved until confirmed open, fully filled or canceled. The 30-second settlement deadline starts when the private WebSocket reconnects and covers polls, in-flight reads, retries and position confirmation. On timeout, sweeps open orders and stops. |
| **WS disconnect or auth expiry** | Recoverable | Rejects a submit refused with HTTP 401 or an explicit authentication error as `Reconnecting`. Re-authenticates via wallet login, reconnects private WS, fetches `GET /api/v1/order`, `GET /api/v1/order/trades`, and `GET /api/v1/position`, reconciles fills/closures, and verifies position matches expected fills. If a settled order still appears open, recovery waits for the snapshot to catch up within the settlement deadline. Unknown open orders still stop recovery. Replays queued cancel confirmations before releasing pending cancels for orders still open. If a WebSocket update reports fills ahead of the trade feed, recovery waits for those trades even after cancellation and even when the net position matches. |
| **Unknown order or fill** | Fatal | Per-order REST cancel + open-orders sweep and stop |
| **Reversed trade** (any `channel_data` message on `v1_trade_reverted`) | Fatal | The message format is not known, so the adapter cannot correct the position. Per-order REST cancel + open-orders sweep and stop. Check the position on Travix before restarting |
| **Liquidation** (`position_liquidated` on `v1_positions`) | Fatal | Per-order REST cancel + open-orders sweep and stop |
| **Post-reconnect position drift** | Recoverable until the settlement deadline | Repeat reconciliation. If the mismatch persists, attempt cancellation and stop |

## Configuration

```json
{
  "venue": {
    "type": "Travix",
    "network": "mainnet",
    "pair_name": "MON-USDC",
    "instrument": "TRAVIX.MONUSDCP",
    "tick_size": 0.00001,
    "private_key_env": "TRAVIX_PRIVATE_KEY",
    "leverage": 5,
    "margin_type": 2,
    "shutdown_grace_secs": 10
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `pair_name` | Yes | — | Travix contract pair symbol (e.g. `"MON-USDC"`, `"BTC-USDC"`) |
| `tick_size` | Yes | — | Integer multiple of market `price_tick` |
| `network` | No | `"mainnet"` | `"mainnet"` (`beta.perp.travix.finance`) or `"staging"` (`perp.travix.so`) |
| `rest_url` | No | By `network` | Optional REST base URL override |
| `websocket_url` | No | By `network` | Optional WebSocket URL override |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding hex EVM private key |
| `leverage` | No | Market `default_leverage` | Positive integer ≤ `max_leverage` |
| `margin_type` | No | `2` | `2` (cross) or `1` (isolated) |
| `max_requests_in_flight` | No | `16` | Most submits, and separately cancels, awaiting a reply at once. Set it to at least the number of orders a full reprice sends, or part of the reprice waits |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; `maker_fee_bps` / `taker_fee_bps` refused |

## Implementation Notes

| Component | Path |
| --- | --- |
| Worker (`travix-oe`) | `crates/venues/src/travix/live.rs` |
| EIP-191 login signing | `crates/venues/src/travix/signing.rs` |
| Order state | `crates/venues/src/travix/orders.rs` |
| Recovery adapter | `crates/venues/src/travix/orders/recovery.rs` |
| Requests in flight | `crates/venues/src/travix/requests.rs` |
| REST client & reject mapping | `crates/venues/src/travix/rest.rs` |
| Unit validation & formatting | `crates/venues/src/travix/units.rs` |
| Runtime wiring | `crates/runtime/src/travix.rs` |
| Tests | `crates/venues/src/travix/order_entry_tests.rs` (in-process fake REST + WS server; live funded-account order entry not yet run) |
