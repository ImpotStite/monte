# Kalshi Order Entry

Live trading on Kalshi binary Event markets (`trade-api/v2/portfolio/events/orders`) and Perp / Margin markets (`trade-api/v2/margin/orders`) over authenticated REST + low-latency User WebSocket (`fill` and `user_orders`) with Ed25519 or RSA-PSS SHA-256 request signing, native non-pipelined amends, and REST position reconciliation.

| | |
| --- | --- |
| **Products & IDs** | Binary events (`KALSHI.<TICKER>`, e.g. `KALSHI.KXBTC-26DEC31-T100000`) and perpetuals (`KALSHI.PERP.<BASE><QUOTE>P`, e.g. `KALSHI.PERP.BTCUSDP`, `KALSHI.PERP.EURUSDP`, `KALSHI.PERP.BRENTUSDP`) |
| **Transport** | Authenticated REST V2/Margin for order writes + low-latency User WS (`wss://user-ws.kalshi.com/trade-api/ws/v2`, `wss://margin-user-ws.kalshi.com/trade-api/ws/v2/margin`; `kalshi-oe` worker) |
| **Auth & gas** | Ed25519 (PKCS#8) or RSA-PSS SHA-256 (PKCS#1 / PKCS#8) via `KALSHI_API_KEY_ID` + `KALSHI_PRIVATE_KEY_PEM`, optional `subaccount` · no gas |
| **Order types** | `LIMIT GTC` (`good_till_canceled`), `LIMIT IOC` (`immediate_or_cancel`), `post_only: true` (`GTC` only). Perp orders always send `reduce_only: false` |
| **Client order IDs** | No (`client_order_ids: false` — Kalshi cancels and amends take the venue `order_id`; `client_order_id` is still sent on create/amend for idempotency and reconciliation) |
| **Native modify** | Yes (`ModifySupport::Supported`, `ModifyPipelining::None`, `rejected_modify_keeps_parent: true`; `POST .../orders/{id}/amend` updates `order_id` and `client_order_id`) |
| **Fills** | Real-time `fill` channel on User WS, deduplicated by `trade_id`; reconnect recovery via `GET .../fills` |
| **Fees** | Reported per fill (`fills_report_fees: true` via `fee_cost` or Perp REST `fees`); no flat default simulation fee in `crates/venues/src/fees.rs` (`None` — event fees are nonlinear in price and perp fees vary by asset class/tier) |
| **Position & margin** | Starting position & post-reconnect check via `GET /portfolio/positions` (event) or `GET /margin/positions` (perp); USD cash balance via `GET .../balance` |
| **Startup** | Validates instrument, status, and tick grid against market REST endpoint; cancels own ticker via `resting_at_startup`; refuses if orders rest on another ticker |
| **Shutdown** | Per-order `DELETE .../orders/{id}` (`shutdown_grace_secs`: `10` s); `cancel_all` is `false` because Kalshi batch cancel has no ticker filter |
| **Dead-man switch** | None natively; `cancel_order_on_pause: true` (default) cancels resting orders if the market pauses |
| **Reconnect & recovery** | Reconnects User WS, reconciles `GET .../fills` and `GET .../orders`, confirms position against `GET .../positions` |
| **Market data** | [Kalshi Market Data](../market-data/kalshi.md) |

::: warning Watch out
- **Legacy `/portfolio/orders` write endpoints are gone (`410 Gone`):** event order writes use `/trade-api/v2/portfolio/events/orders` with single-book `side: "bid" | "ask"` on the YES book and fixed-point dollar strings (`price` up to 4 decimals, `count` up to 2 decimals). Perp writes use `/trade-api/v2/margin/orders`.
- **Single-book YES convention for events:** strategies quote and receive fills on the YES book (`Buy` = `bid` YES, `Sell` = `ask` YES). Event positions are signed YES contracts (long YES positive, short YES / long NO negative), offset by `target_base_quantity`.
- **No ticker-scoped cancel-all:** both `DELETE /portfolio/events/orders` and `DELETE /margin/orders` cancel across the entire account/subaccount, so `cancel_all` is `false` and shutdown cancels resting orders individually by `order_id`.
- **One strategy per account or subaccount:** the wallet lock covers only the API key, so it cannot stop two strategies that use different keys for one account.
- **Live validation** covered Event order submission, amendment, cancellation, and six one-contract round trips. In five round trips through the Rust order tracker, all ten fills matched REST with no duplicates. Perp order entry and disconnect recovery have only been tested against a simulated exchange.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | `POST /trade-api/v2/portfolio/events/orders` (event) or `POST /trade-api/v2/margin/orders` (perp) with `ticker`, `side` (`"bid"` / `"ask"`), fixed-point `price` and `count`, `time_in_force`, `post_only`, `self_trade_prevention_type`, `cancel_order_on_pause`, optional `subaccount`, and unique `client_order_id` |
| **Post-only** | `post_only: true` with `good_till_canceled`; crossing on entry returns a post-only rejection (`PostOnlyWouldCross`) |
| **GTC / IOC** | `good_till_canceled` or `immediate_or_cancel` |
| **Cancellation** | `DELETE /trade-api/v2/portfolio/events/orders/{order_id}` (event) or `DELETE /trade-api/v2/margin/orders/{order_id}` (perp) |
| **Modify (Amend)** | `POST .../orders/{order_id}/amend` with new `price`, total `count` (including already-filled quantity), `client_order_id`, and `updated_client_order_id`. Updates the tracked venue `order_id` on acceptance; rejected amends leave the parent resting |
| **Local checks** | GTC requires `OrderType::Limit`. IOC accepts `OrderType::Limit` or `OrderType::Ioc`. `post_only` requires GTC. Invalid combinations return `InvalidOrder`. Before sending, the adapter checks tapered `price_ranges` (events) or uniform `tick_size` (perps) (`InvalidPrice`), and whole vs fractional `count` and `min_order_size` (`InvalidSize`) |
| **Send times** | `send_start_ts` (after signing) and `send_done_ts` recorded around every REST call via `UntimedRequests` (`sent: false` on local reject or signing failure) |
| **Reject mapping** | `429` / `too_many_requests` → `RateLimited`; `pre_open_cross` / `invalid_order` (post-only or cross) → `PostOnlyWouldCross`; `invalid_price` (or `invalid_order` price details) → `InvalidPrice`; `invalid_order_size` / `invalid_amend_quantity_for_order` (or `invalid_order` count/size details) → `InvalidSize`; `not_found` / other `404` → `OrderNotLive`; `too_many_open_orders` → `NoFreeSlot`; `invalid_parameters` / `pre_open_order_type_not_allowed` / `order_already_exists` / other `invalid_order` → `InvalidOrder`; other non-ambiguous errors (including insufficient balance/margin and `404` `insufficient_shard_balance` / `market_not_found`) → `VenueError`; `408` / `5xx` / transport errors are ambiguous and trigger reconnect reconciliation |

## Fills and Fees

- **Fills:** delivered in real time on the User WS `fill` channel and reconciled via `GET /portfolio/fills` (event) or `GET /margin/fills` (perp), deduplicated by `trade_id`.
- A delayed fill on a replaced order reduces the remaining quantity of each accepted successor. Only the original order receives the fill and fee.
- The worker keeps terminal orders for five minutes to handle delayed fills. It retains trade IDs through the inclusive REST recovery window, even when that window stays open longer.
- Perp recovery reads `fees` and `created_time` from REST fills. A Perp cancellation with zero remaining quantity waits for any reported fills still in transit before closing the order.
- **Liquidity & fees:** each fill carries `is_taker` (`Aggressive` vs `Passive`) and the reported fee (`fills_report_fees: true`). `crates/venues/src/fees.rs` returns `None` for Kalshi so simulations must supply an explicit fee schedule appropriate to the contract and price regime.

## Position and Margin

- **Starting position:** read at startup from `GET /portfolio/positions` (event) or `GET /margin/positions` (perp). For event markets, the runtime subtracts `target_base_quantity`.
- **Wallet telemetry:** polls `GET .../balance` and `GET .../positions` for USD `available` balance and instrument `position`. Perp telemetry requests `compute_available_balance=true` and reads `available_balance` for the selected subaccount. Kalshi returns HTTP 403 for accounts without margin access.

## Startup and Shutdown

Startup, before any order:

1. Fetches market metadata (`GET /trade-api/v2/markets/{ticker}` or `/margin/markets/{ticker}`) and verifies `instrument`, tradable status (`active`/`open`/`initialized`), and `tick_size`.
2. Runs `resting_at_startup` via `GET .../orders`: refuses to start if any order rests on another ticker, cancels all resting orders on this ticker, and confirms empty.
3. Seeds `trade_id` deduplication from recent fills (`GET .../fills`) and reads starting position (`GET .../positions`).
4. Opens the authenticated User WS (`wss://user-ws.kalshi.com/trade-api/ws/v2` or `wss://margin-user-ws.kalshi.com/trade-api/ws/v2/margin`) and subscribes to `["fill", "user_orders"]`.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels all open orders on this ticker individually via `DELETE .../orders/{id}` (`shutdown_grace_secs`: `10` s) |
| **Market pause** | `cancel_order_on_pause: true` (default) asks Kalshi to cancel resting orders if the market pauses |
| **Fatal / drop sweep** | Cancels tracked orders individually, matches ambiguous creates and amends by client ID, and verifies that no tracked orders remain resting |

## Failures and Recovery

After the User WebSocket resubscribes, the worker waits 500 ms before reading REST state. Fills, positions, and resting orders can briefly agree on the state before a missed fill. The delay reduces this risk but cannot guarantee that REST has caught up. The worker rejects new requests during recovery and retries failed or inconsistent reads at 150 ms intervals.

The worker makes up to five attempts within 10 seconds of resubscribing. This includes the initial wait, retry delays, and all reads, even those already in progress. If time runs out or the worker detects another disconnect during reconciliation, it tries to cancel open orders and stops. Cancellation can take additional time.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **HTTP `429` / `too_many_requests`** | Backoff | `RejectReason::RateLimited` → strategy rate-limit backoff |
| **Ambiguous REST reply (`408`/`5xx`/transport) or User WS disconnect/silence (>45 s)** | Recoverable | Reconnects User WS, reconciles `GET .../fills` and `GET .../orders`, settles any filled/canceled orders, and verifies position against `GET .../positions`. If an order still rests after an ambiguous cancel, the worker emits `CancelRejected` so the caller can retry |
| **Unconfirmed create or amend after reconnect** | Fatal after retries | Rechecks fills and resting orders until the specific client order ID is resting or terminal. A partial fill alone leaves the remainder unconfirmed. The worker checks order details for missing client IDs, including when an amend reuses a venue ID. If the outcome stays unknown, the worker stops and attempts cleanup |
| **Post-reconnect position mismatch** | Fatal | Cancels open orders and stops |

## Configuration

### Event market example

```json
{
  "venue": {
    "type": "Kalshi",
    "instrument": "KALSHI.KXBTC-26DEC31-T100000",
    "category": "event",
    "ticker": "KXBTC-26DEC31-T100000",
    "tick_size": 0.01,
    "target_base_quantity": 0.0,
    "environment": "prod",
    "subaccount": 0,
    "shutdown_grace_secs": 10
  }
}
```

### Perp / margin market example

```json
{
  "venue": {
    "type": "Kalshi",
    "instrument": "KALSHI.PERP.BTCUSDP",
    "category": "perp",
    "ticker": "KXBTCPERP",
    "tick_size": 1.0,
    "environment": "prod",
    "shutdown_grace_secs": 10
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `KALSHI.<TICKER>` (event) or `KALSHI.PERP.<BASE><QUOTE>P` (perp, e.g. `KALSHI.PERP.BTCUSDP`) |
| `category` | No | `"event"` | `"event"` or `"perp"` |
| `ticker` | Yes | — | Native Kalshi market ticker |
| `tick_size` | Yes | — | Base-unit tick size (`wire_tick / contract_size`, e.g. `1.0` for `KXBTCPERP` with wire tick `0.0001` and `contract_size = 0.0001`), verified against Kalshi market metadata at startup |
| `target_base_quantity` | Event only | — | Target YES contract inventory offset (forbidden on `perp`) |
| `environment` | No | `"prod"` | `"prod"` or `"demo"` |
| `subaccount` | No | *(primary)* | Subaccount index (0–63). Omission selects primary (0) for REST and private WebSocket updates. Set the index explicitly for a key restricted to a numbered subaccount. |
| `self_trade_prevention` | No | `"taker_at_cross"` | `"taker_at_cross"` or `"maker"` |
| `cancel_order_on_pause` | No | `true` | Cancel resting orders if Kalshi pauses the market |
| `rest_url` | No | *(per env)* | Optional REST base URL override |
| `websocket_url` | No | *(per env/category)* | Optional User WS URL override |
| `api_key_env` | No | `KALSHI_API_KEY_ID` | Env var holding the Kalshi API key ID |
| `private_key_env` | No | `KALSHI_PRIVATE_KEY_PEM` | Env var holding the PEM private key |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base-unit quantity cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order USD notional cap |

### Secrets

| Environment variable | Required | Notes |
| --- | --- | --- |
| `KALSHI_API_KEY_ID` | Yes (or `api_key_env`) | Kalshi API key ID sent in `KALSHI-ACCESS-KEY` |
| `KALSHI_PRIVATE_KEY_PEM` | Yes (or `private_key_env`) | PEM-encoded Ed25519 (PKCS#8) or RSA (PKCS#1/PKCS#8) private key; literal `\n` sequences are accepted |

## Implementation Notes

| Component | Path |
| --- | --- |
| Market definitions & naming | `crates/venues/src/kalshi/mod.rs` |
| Ed25519 & RSA-PSS SHA-256 signing | `crates/venues/src/kalshi/signing.rs` |
| Fixed-point price/qty grid & formatting | `crates/venues/src/kalshi/units.rs` |
| REST V2 / Margin client & error mapping | `crates/venues/src/kalshi/rest.rs` |
| Pure order state machine & WS types | `crates/venues/src/kalshi/orders.rs` |
| Worker (`kalshi-oe`) & User WS loop | `crates/venues/src/kalshi/live.rs` |
| Runtime & config wiring | `crates/runtime/src/kalshi.rs`, `crates/config/src/venues/kalshi.rs` |
| Tests | `crates/venues/src/kalshi/order_entry_tests.rs` (in-process Kalshi REST and User WS server) |
