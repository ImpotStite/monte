# QFEX Order Entry

Live trading on QFEX perpetuals over the authenticated Trade WebSocket (`wss://trade.qfex.com`) with HMAC-SHA256 authentication, native non-pipelined modifies, optional private (`dark`, hidden from the public order book) orders, and REST position reconciliation (`GET /user/positions`).

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`QFEX.AAPLUSDP`, `AAPL-USD`; `QFEX.US100USDP`, `US100-USD`) |
| **Transport** | Authenticated Trade WS (`wss://trade.qfex.com`; `qfex-oe` worker) + REST (`GET /refdata`, `GET /user/positions`) |
| **Auth & gas** | HMAC-SHA256 (`QFEX_API_KEY` + `QFEX_API_SECRET`, optional `account_id` / `builder_code`) · no gas |
| **Order types** | `ALO` (Add Liquidity Only, `post_only: true`, `GTC` — **bypasses 500 ms speed bump**), `LIMIT GTC`, `LIMIT IOC` (**500 ms speed bump**) |
| **Client order IDs** | Yes (`client_order_ids: true`; unique `client_order_id` on every `add_order`, pre-ack cancel via `cancel_order_id_type: "client_order_id"`) |
| **Native modify** | Only for an order with no fills (`ModifySupport::UnfilledOnly`, `ModifyPipelining::None`, `rejected_modify_keeps_parent: true`; uses venue `order_id`, replaces `order_id` on success) |
| **Fills** | Real-time `fill_response` on `fills` WS channel; recovery via `get_user_trades` |
| **Fees** | Reported per fill (`fills_report_fees: true`); default Tier 5 single-stock rates `5.0 / 10.0` bps (commodities/indices `2.0 / 5.0` bps) |
| **Position & margin** | Starting position & recovery check via `GET /user/positions` |
| **Startup** | Validates instrument & tick against `/refdata`, cancels own market via `resting_at_startup`, refuses if orders rest on another symbol |
| **Shutdown** | Per-order `cancel_order` (`shutdown_grace_secs`: `10` s); `cancel_all` is `false` because QFEX `cancel_all_orders` is account-wide |
| **Dead-man switch** | `cancel_on_disconnect` enabled by default on Trade WS auth (`cancel_on_disconnect: true`, configurable) |
| **Reconnect & recovery** | Re-authenticates WS, reconciles `get_user_trades` + `get_user_orders`, confirms position via `GET /user/positions` |
| **Market data** | [QFEX Market Data](../market-data/qfex.md) |

::: warning Watch out
- **500 ms speed bump on non-ALO orders:** QFEX delays new and modified `LIMIT` and `MARKET` orders by 500 ms before reaching the matching engine to protect resting makers from latency-arbitrage takers. Only `ALO` (Add Liquidity Only, `post_only: true`) orders and cancels bypass the speed bump.
- **Simulation** — Monte does not add QFEX’s 500 ms speed bump automatically. With `ConstantVenue` and 12 ms to reach the venue, set `alo_submit_ms` to 12, `non_alo_submit_ms` to 512 and `cancel_ms` to 12. An ALO modify then takes 12 ms and a non-ALO modify takes 512 ms. With `ConstantReceive`, also add the delay from the venue to the recorder to all three. See [simulator latency parameters](../../concepts/execution-and-simulator-semantics.md#latency-parameters).
- **Modify constraints:** QFEX `modify_order` requires the venue-assigned `order_id` (not `client_order_id`), replaces `order_id` with a new UUID on success, and rejects partially filled orders (`CANNOT_MODIFY_PARTIAL_FILL`).
- **Soft-liquidation `reduce_only` conversion:** when margin gets tight (before hard liquidation), QFEX may send an unsolicited `MODIFIED` with `order_origin: "SET_REDUCE_ONLY_ALL"` converting resting orders to `reduce_only: true` (so fills can only shrink the open position, never grow it); the adapter updates local state so subsequent modifies pass the current `reduce_only` flag.
- **Live funded-account order entry has not yet been run:** verified against an in-process fake QFEX Trade WS + REST server (including HMAC reference vector, native modify, soft-liquidation, reconnect recovery, and startup/shutdown cancels).
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | WS `add_order` with `symbol`, `side` (`BUY`/`SELL`), `order_type` (`ALO` when `post_only: true`, else `LIMIT`), `order_time_in_force` (`GTC`/`IOC`), exact grid-aligned numeric `price` & `quantity`, `reduce_only: false`, unique `client_order_id`, and optional `dark: true` (hidden from the public order book) |
| **Post-only (`ALO`)** | `order_type: "ALO"` (Add Liquidity Only), `order_time_in_force: "GTC"` — bypasses the 500 ms speed bump; crossing on entry cancels without resting (`PostOnlyWouldCross`) |
| **GTC / IOC (`LIMIT`)** | `order_type: "LIMIT"` with `GTC` or `IOC` — subject to QFEX's 500 ms speed bump |
| **Cancellation** | WS `cancel_order` using `order_id` (`cancel_order_id_type: "order_id"`) after ACK, or `client_order_id` (`cancel_order_id_type: "client_order_id"`) before ACK or when canceling the child of an unanswered modify |
| **Modify** | WS `modify_order` using parent's venue `order_id`, `side`, `order_type`, `price`, `quantity`, and current `reduce_only`. Replaces `order_id` on `MODIFIED`; rejected modifies leave the parent resting |
| **Local checks** | Validates `instrument`, `tick_size` (`InvalidPrice`), `quantity_step` / `[min_quantity, max_quantity]` (`InvalidSize`), and `ALO` requires `GTC` (`InvalidOrder`) before WS send |
| **Send times** | `send_start_ts` and `send_done_ts` recorded around each WS send (`sent: false` on local reject or recovery drop) |
| **Reject mapping** | Price/band statuses → `InvalidPrice`; quantity/lot statuses → `InvalidSize`; `REJECTED_LESS_THAN_MIN_NOTIONAL` → `BelowMinimumValue`; `CANNOT_MODIFY_ALO_WOULD_CROSS` → `PostOnlyWouldCross`; `NO_SUCH_ORDER`/`NOT_FOUND`/`CANNOT_MODIFY_NO_SUCH_ORDER` → `OrderNotLive`; `RATE_LIMITED`/`RateLimited` → `RateLimited`; margin/other → `VenueError` |

## Fills and Fees

- **Fills:** delivered on the `fills` WS channel (`fill_response`), deduplicated by `trade_id`. Liquidity is derived from `aggressor_side` (`Aggressive` when `aggressor_side == side`, `Passive` otherwise).
- **Fees:** `fill_response` and `get_user_trades` report per-fill `fee` (`fills_report_fees: true`). Default simulation fees in `crates/venues/src/fees.rs` are Tier 5 single-stock rates (`5.0 / 10.0` bps); commodities and indices pay `2.0 / 5.0` bps (specify in simulation spec).

## Position and Margin

- **Starting position:** read from `GET /user/positions` (long positive, short negative).
- **Wallet telemetry:** polls `GET /user/positions` for `available` balance, `equity`, `margin_used`, and instrument `position`.

## Startup and Shutdown

Startup, before any order:

1. Resolves `symbol` from `GET /refdata` and verifies `instrument` and `tick_size`.
2. Connects to `wss://trade.qfex.com/?api_key=<public_key>`, authenticates with HMAC-SHA256 (`nonce:unix_ts`), optionally enables `cancel_on_disconnect`, and subscribes to `order_responses` and `fills`.
3. Runs `resting_at_startup` via `get_user_orders`: refuses startup if any order rests on another symbol, cancels all resting orders on this symbol, and confirms empty.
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
| **`RATE_LIMITED` / `RateLimited`** | Backoff | `RejectReason::RateLimited` → strategy rate-limit backoff |
| **WS disconnect or silence (>60 s)** | Recoverable | RecoveryManager reconciles active orders, trades and buffered account updates. Another disconnect retains the evidence and the settlement deadline. Only after a fresh book and matching position does the worker release pending cancels on confirmed resting orders for retry. |
| **Unknown order fill or other-symbol fill** | Fatal | Cancels open orders and stops |
| **Liquidation (`execution_type: "LIQUIDATION"` or `USER_IN_LIQUIDATION`)** | Fatal | Cancels open orders and stops |
| **Unresolved placement, modify, missing executions or position mismatch** | Fatal at the deadline | Attempts per-order cancellation on the available socket and stops |

The exchange can cancel orders on disconnect while the worker is offline.
An empty active list cannot tell the worker how much traded first. If no
terminal report or complete set of fills resolves the order, recovery
times out even when the position matches.

A cancel for the child of an unanswered modify uses the client ID shared
by the parent and child. If the cancel overtakes the modify, it cancels
the parent and QFEX rejects the modify. If the modify lands first, the
cancel targets the child. After a disconnect, seeing the parent alone
leaves the modify unresolved. If recovery confirms the child is still
resting, the strategy can retry its cancel after the position check.
Shutdown cleanup also uses the shared client ID while the modify is pending.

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

- **Partially filled orders in `modify` mode:** QFEX rejects `modify_order` on partially filled orders (`CANNOT_MODIFY_PARTIAL_FILL`). The adapter rejects such modifies locally while keeping the parent resting; strategies running `Quoter` in `price_change_mode: "modify"` on partially fillable sizes should be aware that repricing a partially filled order will be rejected until it is cancelled or filled (use `cancel_and_submit` or `cancel_then_submit` if frequent partial fills are expected; see [Price change modes](../../concepts/actors/quoter.md#price-change-modes)). Strategy simulation rejects these modifies too.
- **Cross-process account locking:** when `account_id` is set, the runtime locks both the API key fingerprint and the `account_id` UUID across processes. When `account_id` is omitted (primary account), only the API key fingerprint is locked; use dedicated subaccounts (`account_id`) if multiple API keys exist under one login.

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
