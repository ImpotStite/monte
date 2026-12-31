# QFEX Order Entry

Live trading on QFEX, an exchange for perpetuals on stocks, indices and commodities.
Orders, cancels and modifies go over a private connection, the Trade WebSocket
(`wss://trade.qfex.com`), signed in with an API key (HMAC-SHA256). Order updates and
fills come back on the same connection. The position is read over REST (`GET
/user/positions`).

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`QFEX.AAPLUSDP`, `AAPL-USD`; `QFEX.US100USDP`, `US100-USD`) |
| **Transport** | Authenticated Trade WS (`wss://trade.qfex.com`; `qfex-oe` worker) + REST (`GET /refdata`, `GET /user/positions`) |
| **Auth & gas** | HMAC-SHA256 (`QFEX_API_KEY` + `QFEX_API_SECRET`, optional `account_id` / `builder_code`) · no gas |
| **Order types** | Post-only `GTC` (`ALO`, Add Liquidity Only), `LIMIT GTC`, `LIMIT IOC`. QFEX delays both `LIMIT` types by **500 ms**, but **not `ALO`** |
| **Client order IDs** | Yes (`client_order_ids: true`): a unique `client_order_id` on every `add_order`. Pre-ack cancels supported (`cancel_order_id_type: "client_order_id"`) |
| **Native modify** | Only for an order with no fills (`ModifySupport::UnfilledOnly`), one at a time. A refused modify leaves the parent resting (`rejected_modify_keeps_parent: true`) |
| **Fills** | `fill_response` on the `fills` WS channel; `get_user_trades` in recovery |
| **Fees** | Reported per fill (`fills_report_fees: true`). Simulation default: `5.0 / 10.0` bps maker / taker |
| **Position & margin** | `GET /user/positions`, at startup and in recovery |
| **Startup** | Validates instrument & tick against `/refdata`, cancels own market, refuses if orders rest on another symbol |
| **Shutdown** | One `cancel_order` per order (`shutdown_grace_secs`: `10` s). QFEX's `cancel_all_orders` covers the whole account, so Monte does not use it (`cancel_all: false`) |
| **Dead-man switch** | `cancel_on_disconnect: true` by default (configurable): QFEX cancels our orders when the Trade WS drops |
| **Reconnect & recovery** | Signs in again, then checks `get_user_trades`, `get_user_orders` and `GET /user/positions` before trading again |
| **Market data** | [QFEX Market Data](../market-data/qfex.md) |

::: warning Watch out
- **Orders that can take liquidity arrive 500 ms late.** QFEX holds new and modified `LIMIT` and `MARKET` orders for 500 ms before they reach the matching engine. This speed bump gives resting orders time to move before a faster trader hits a stale price. Post-only (`ALO`, `post_only: true`) orders and cancels skip it.
- **Add the 500 ms to simulations yourself.** Monte does not do it for you. With `ConstantVenue` and 12 ms to reach the venue, set `alo_submit_ms` to 12, `non_alo_submit_ms` to 512 and `cancel_ms` to 12. An ALO modify then takes 12 ms and a non-ALO modify takes 512 ms. With `ConstantReceive`, also add the delay from the venue to the recorder to all three. See [simulator latency parameters](../../concepts/execution-and-simulator-semantics.md#latency-parameters).
- **A partially filled order cannot be modified** (`CANNOT_MODIFY_PARTIAL_FILL`). It stays at its old price until it is canceled or filled. See [Operational caveats](#operational-caveats).
- **Set `account_id` if your login has several API keys.** Without it, Monte locks only the key, so two strategies with different keys could trade one account. See [Operational caveats](#operational-caveats).
- **When margin gets tight, QFEX can restrict your orders.** Before it liquidates a position, it may switch resting orders to `reduce_only: true`, so that fills can only shrink the position. It sends an unrequested `MODIFIED` with `order_origin: "SET_REDUCE_ONLY_ALL"`. Monte records the change, and later modifies pass the current `reduce_only` flag.
- **Live order entry has not been run with a funded account.** Tests use a fake QFEX Trade WS and REST server. They cover an HMAC reference vector, native modify, soft liquidation (the `reduce_only` switch above), reconnect recovery, and startup and shutdown cancels.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | WS `add_order`. See [Submit fields](#submit-fields) |
| **Post-only (`ALO`)** | `order_type: "ALO"` (Add Liquidity Only), `order_time_in_force: "GTC"`. Skips the 500 ms speed bump. An order that would cross is canceled without resting (`PostOnlyWouldCross`) |
| **GTC / IOC (`LIMIT`)** | `order_type: "LIMIT"` with `GTC` or `IOC`. QFEX's 500 ms speed bump applies |
| **Cancellation** | WS `cancel_order`, by QFEX's `order_id` (`cancel_order_id_type: "order_id"`) once the order is acknowledged, or by our `client_order_id` before that. See [below](#canceling-during-a-modify) for cancels during a modify |
| **Modify** | WS `modify_order`. The order gets a new `order_id`; if QFEX refuses, the parent stays on the book. See [Modifies](#modifies) |
| **Local checks** | Before sending: `instrument`; `tick_size` (`InvalidPrice`); `quantity_step` / `[min_quantity, max_quantity]` (`InvalidSize`); and `ALO` requires `GTC` (`InvalidOrder`) |
| **Reject mapping** | QFEX's statuses become Monte reject reasons. See [Rejects](#rejects) |

#### Submit fields

| Field | Value |
| --- | --- |
| `symbol` | QFEX's name for the market |
| `side` | `BUY` / `SELL` |
| `order_type` | `ALO` when `post_only: true`, else `LIMIT` |
| `order_time_in_force` | `GTC` / `IOC` |
| `price`, `quantity` | Numbers, exactly on the market's grid |
| `reduce_only` | `false` |
| `client_order_id` | Unique per order |
| `dark` | Optional. `true` hides the order from the public order book |

#### Modifies

A modify names the parent by QFEX's `order_id` (not by `client_order_id`), so the parent
must be acknowledged first. It sends `side`, `order_type`, `price`, `quantity` and the
current `reduce_only`. When QFEX accepts (`MODIFIED`), the order gets a new `order_id`, a
UUID. Only one modify of an order can wait for an answer at a time
(`ModifyPipelining::None`).

#### Canceling during a modify

The parent and the child share one client ID. While a modify is unanswered, a cancel for
the child uses that client ID (`cancel_order_id_type: "client_order_id"`) instead of an
`order_id`:

- If the cancel arrives first, it cancels the parent, and QFEX rejects the modify.
- If the modify arrives first, the cancel hits the child.

Shutdown cleanup also uses the shared client ID while a modify is pending. After a
disconnect, seeing only the parent does not settle the modify. If recovery confirms that
the child is still resting, the strategy can retry its cancel after the position check.

#### Rejects

| QFEX's status | Reported as |
| --- | --- |
| Price or price-band statuses | `InvalidPrice` |
| Quantity or lot statuses | `InvalidSize` |
| `REJECTED_LESS_THAN_MIN_NOTIONAL` | `BelowMinimumValue` |
| `CANNOT_MODIFY_ALO_WOULD_CROSS` | `PostOnlyWouldCross` |
| `NO_SUCH_ORDER`/`NOT_FOUND`/`CANNOT_MODIFY_NO_SUCH_ORDER` | `OrderNotLive` |
| `RATE_LIMITED`/`RateLimited` | `RateLimited` |
| Malformed or unsupported requests, such as `INVALID_ORDER_TYPE`, and modifies that change nothing (`NO_CHANGE_NO_UPDATE`) | `InvalidOrder` |
| Margin, or anything else | `VenueError` |

## Fills and Fees

- **Fills:** arrive on the `fills` WS channel (`fill_response`). Each counts once, matched by `trade_id`. If `aggressor_side` equals our `side`, we took liquidity (`Aggressive`); otherwise we were the maker (`Passive`).
- **Fees:** `fill_response` and `get_user_trades` report the `fee` on each fill (`fills_report_fees: true`).
- **Simulation fees:** the default (`crates/venues/src/fees.rs`) is QFEX's Tier 5 rate for single stocks, `5.0 / 10.0` bps maker / taker. Commodities and indices pay `2.0 / 5.0` bps, so set that in the simulation spec for them.

## Position and Margin

- **Starting position:** read from `GET /user/positions` (long positive, short negative).
- **Wallet telemetry:** polls `GET /user/positions` for `available` balance, `equity`, `margin_used`, and instrument `position`.

## Startup and Shutdown

Startup, before any order:

1. Looks up `symbol` in `GET /refdata` and verifies `instrument` and `tick_size`.
2. Connects to `wss://trade.qfex.com/?api_key=<public_key>` and signs in with HMAC-SHA256 (`nonce:unix_ts`). Turns on `cancel_on_disconnect` unless config disables it, and subscribes to `order_responses` and `fills`.
3. Reads resting orders (`resting_at_startup`, `get_user_orders`). Refuses to start if any rests on another symbol, cancels all on this symbol, and confirms none remain.
4. Reads starting position from `GET /user/positions`.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels all open orders on this instrument via `cancel_order` (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | `cancel_on_disconnect: true` (enabled by default on Trade WS auth) |
| **Fatal / drop sweep** | Cancels open orders on this instrument if still connected before exiting |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **`RATE_LIMITED` / `RateLimited`** | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **WS disconnect or silence (>60 s)** | Recoverable | Reconnects, then checks orders, trades and position. See [below](#recovering-from-a-disconnect) |
| **Unknown order fill or other-symbol fill** | Fatal | Cancels open orders and stops |
| **Liquidation (`execution_type: "LIQUIDATION"` or `USER_IN_LIQUIDATION`)** | Fatal | Cancels open orders and stops |
| **Unresolved placement, modify, missing executions or position mismatch** | Fatal at the deadline | Tries to cancel each order if a socket is available, then stops |

### Recovering from a disconnect

1. The worker reconnects and checks active orders, trades, and account updates that arrived
   in the meantime. If the connection drops again, it keeps what it has learned, and the
   settlement deadline does not move.
2. It then needs a fresh book and a matching position. Only after that can the strategy
   retry cancels that were pending on orders confirmed to be resting.

QFEX can cancel our orders on disconnect while the worker is offline. An empty list of
active orders does not say how much of them traded first. If no final report or complete
set of fills settles an order, recovery times out and the strategy stops, even when the
position matches.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the message to the Trade WS |
| `answer_observed_ts` | When the worker received the `order_response`, `fill_response`, or `err` frame |
| `venue_ts` | `update_time` on an `order_response`, `timestamp` on a `fill_response`. None for a local refusal or `err` frame |

## Configuration

```json
{
  "venue": {
    "type": "Qfex",
    "instrument": "QFEX.AAPLUSDP",
    "symbol": "AAPL-USD",
    "tick_size": 0.01,
    "dark": false,
    "cancel_on_disconnect": true,
    "shutdown_grace_secs": 10
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | Canonical ID (`QFEX.<BASE><QUOTE>P`, e.g. `"QFEX.AAPLUSDP"`) |
| `symbol` | Yes | — | Native QFEX symbol (e.g. `"AAPL-USD"`, `"US100-USD"`) |
| `tick_size` | Yes | — | Verified against QFEX `/refdata` `tick_size` at startup |
| `rest_url` | No | `https://api.qfex.com` | Optional REST base URL override |
| `websocket_url` | No | `wss://trade.qfex.com` | Optional Trade WS URL override |
| `account_id` | No | *(primary)* | Optional QFEX subaccount UUID |
| `builder_code` | No | *(none)* | Optional builder code UUID attached at WS auth |
| `dark` | No | `false` | When `true`, sends `dark: true` on `add_order` |
| `cancel_on_disconnect` | No | `true` | Sends `cancel_on_disconnect: true` upon Trade WS auth |
| `api_key_env` | No | `QFEX_API_KEY` | Env var holding the QFEX public API key |
| `api_secret_env` | No | `QFEX_API_SECRET` | Env var holding the QFEX secret API key |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base quantity cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap |

### Secrets

| Environment variable | Required | Notes |
| --- | --- | --- |
| `QFEX_API_KEY` | Yes (or `api_key_env`) | Public API key (`public_key`), also passed on `wss://trade.qfex.com/?api_key=...` |
| `QFEX_API_SECRET` | Yes (or `api_secret_env`) | Secret key used for HMAC-SHA256 signing (`hex(HMAC-SHA256(secret, "{nonce}:{unix_ts}"))`) |

### Operational caveats

- **Partially filled orders in `modify` mode:** QFEX refuses `modify_order` on a partially filled order (`CANNOT_MODIFY_PARTIAL_FILL`). Monte refuses such a modify locally, and the order stays on the book.
  - A `Quoter` with `price_change_mode: "modify"` therefore cannot reprice an order once part of it fills. Its modifies are rejected until that order is canceled or filled.
  - If you expect frequent partial fills, use `cancel_and_submit` or `cancel_then_submit` (see [Price change modes](../../concepts/actors/quoter.md#price-change-modes)).
  - Strategy simulation rejects these modifies too.
- **Which strategies the wallet lock stops:** with `account_id` set, Monte locks both the API key (by fingerprint) and the `account_id` UUID across processes. Without it (the primary account), only the API key is locked. If one login has several API keys, use dedicated subaccounts (`account_id`).

## Implementation Notes

| Component | Path |
| --- | --- |
| Market definitions & `/refdata` | `crates/venues/src/qfex.rs` |
| Worker (`qfex-oe`) | `crates/venues/src/qfex/live.rs` |
| HMAC-SHA256 signing | `crates/venues/src/qfex/signing.rs` |
| Wire types, rules & reject classification | `crates/venues/src/qfex/wire.rs` |
| Order state & native modify tracking | `crates/venues/src/qfex/orders.rs` |
| Fill handling and `err` frames | `crates/venues/src/qfex/reconcile.rs` |
| Reconnect settlement | `crates/venues/src/qfex/recovery.rs` and `crates/venues/src/qfex/live/recovery.rs` |
| Authenticated REST (`/user/positions`) | `crates/venues/src/qfex/rest.rs` |
| Runtime & config wiring | `crates/runtime/src/qfex.rs`, `crates/config/src/venues/qfex.rs` |
| Tests | `crates/venues/src/qfex/order_entry_tests.rs` (fake QFEX Trade WS + REST server; live funded-account trading not yet run) |
