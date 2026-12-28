# Coinbase Order Entry

Live trading on Coinbase Advanced Trade spot products over REST (CDP JWT) with real-time order updates and fills on the authenticated `user` WebSocket channel.

| | |
| --- | --- |
| **Products & IDs** | Spot (`COINBASE.MONUSD`, `COINBASE.BTCUSD`) |
| **Transport** | REST (`orders`, `batch_cancel`) + `user` WS (`coinbase-oe` worker) |
| **Auth & gas** | CDP JWT (`EdDSA` Ed25519 or `ES256` P-256) · no gas |
| **Order types** | Limit `GTC` (`limit_limit_gtc`, optional `post_only`) and `IOC` (`sor_limit_ioc`) (`post_only` not required) |
| **Client order IDs** | No for cancels (`client_order_ids: false`; `batch_cancel` requires exchange `order_id`, no pre-ack cancels) |
| **Native modify** | No (`price_change_mode: modify` refused live and in simulation) |
| **Fills** | `user` WS channel (cumulative order deltas) |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Spot only, no margin; starting position = portfolio base balance − `target_base_quantity` |
| **Startup** | Cancels own product; resting orders on another product stop startup |
| **Shutdown** | Batched `batch_cancel` by order ID (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Reconnects WS, cancels open orders on product, settles via `orders/historical`, verifies base balance |
| **Market data** | [Coinbase Market Data](../market-data/coinbase.md) |

::: warning Watch out
- **Not yet checked live:** real-money placement, post-only crossing reject text, `user` WS cumulative fill/fee payloads, startup/shutdown cancels, and recovery have not been run against production Coinbase Advanced Trade (Coinbase offers no live-behavior trading testnet).
- **No pre-ack cancels and no modify:** `batch_cancel` requires exchange-assigned `order_id`, so an order cannot be cancelled until acknowledged. `price_change_mode: modify` is refused; use `cancel_then_submit` or `submit_then_cancel`.
- **Dedicated CDP API key and portfolio required:** startup, recovery, and shutdown/fatal sweeps cancel **every** open order on `product_id`. Never share the portfolio with another trader or process.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Endpoints** | `POST /api/v3/brokerage/orders`, `POST /api/v3/brokerage/orders/batch_cancel`, WS `wss://advanced-trade-ws-user.coinbase.com` |
| **Order IDs** | Unique `client_order_id` (`cb-<run_ms>-<seq>`) sent for idempotency and WS correlation; cancels require exchange `order_id` (`client_order_ids: false`) |
| **GTC** | `OrderType::Limit`, `TimeInForce::Gtc` → `limit_limit_gtc` with `post_only` as configured |
| **Post-only** | Crossing post-only refused with `INVALID_LIMIT_PRICE_POST_ONLY` → `PostOnlyWouldCross` (counts toward [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects)) |
| **IOC** | `TimeInForce::Ioc` → `sor_limit_ioc` (`Ioc` + `post_only` rejected locally); unfilled remainder maps to `Expired`, as does an IOC refused with `INVALID_NO_LIQUIDITY` or `PREVIEW_INVALID_NO_LIQUIDITY`; neither is counted as a submit rejection |
| **Cancel batching** | Queued cancels go in one `POST /api/v3/brokerage/orders/batch_cancel` (up to **50** order IDs per call) |
| **Modify** | Refused by strategy validation (`price_change_mode: modify`), live and in simulation |
| **Price & size checks** | Startup reads `quote_increment`, `base_increment`, `base_min_size`, `base_max_size`, `quote_min_size`, `quote_max_size` from `GET /api/v3/brokerage/products/{product_id}`; `tick_size` must be a multiple of `quote_increment`. Off-grid/under-minimum orders fail fast (`InvalidPrice`, `InvalidSize`, `BelowMinimumValue`) |
| **Send times** | `send_start_ts` after JWT signing (before HTTP send); `send_done_ts` on HTTP response |
| **Rate limits** | HTTP `429` maps to `rate_limited` → strategy [rate-limit backoff](../../architecture/prod-strategy-architecture.md#rate-limits) |

## Fills and Fees

- **Acceptance:** `POST /api/v3/brokerage/orders` `success_response.order_id` accepts the order (or an earlier `user` WS update matching `client_order_id`).
- **Fills:** `user` WS delivers cumulative order state (`cumulative_quantity`, `avg_price`, `filled_value`, `total_fees`). Each positive delta in `cumulative_quantity` emits an `OrderEvent::Filled` with incremental fill price and fee delta.
- **Order end:** `FILLED` ends the order once its cumulative quantity is applied; `CANCELLED` emits `CancelAccepted` if requested, `PostOnlyWouldCross` if rejected immediately as post-only, or `Expired` otherwise (e.g. IOC unfilled remainder or self-trade prevention).
- **Fees:** reported per fill from `total_fees` delta in quote currency. `maker_fee_bps` and `taker_fee_bps` are refused in live config.

## Position and Margin

- **Spot only, no margin:** settles against portfolio base and quote balances (`available_balance + hold` from `GET /api/v3/brokerage/accounts`).
- **One portfolio, one strategy:** wallet lock claims both the API key and `retail_portfolio_id`.
- **Starting position:** total base balance − `target_base_quantity`; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

Startup, before any order:

1. Reads `GET /api/v3/brokerage/products/{product_id}`, checks `product_type == SPOT`, online/tradable status, derived instrument ID match, and `tick_size` as a multiple of `quote_increment`.
2. Lists `OPEN`, `PENDING`, `QUEUED`, and `CANCEL_QUEUED` orders via `GET /api/v3/brokerage/orders/historical/batch` (`OPEN` queried separately per Coinbase API rules). Any order on another product stops startup; cancels resting orders on `product_id` via `batch_cancel` and confirms none remain.
3. Reads starting base balance via `GET /api/v3/brokerage/accounts`.
4. Opens `wss://advanced-trade-ws-user.coinbase.com` and subscribes to `user` and `heartbeats` for `product_id` with freshly signed CDP JWTs.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels every open order via `batch_cancel` and waits for `CANCELLED` updates |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Lists open orders on `product_id` and cancels via `batch_cancel` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **HTTP 429** | Backoff | `RejectReason::RateLimited` → strategy rate-limit backoff |
| **Dropped/silent `user` WS (60 s) or `sequence_num` gap** | Recoverable | Reconnects WS, cancels open orders on `product_id`, settles acknowledged orders via `orders/historical/{id}` and unacknowledged via `orders/historical/batch` (stop if still unresolved at the deadline), checks the product has no open orders, and verifies base balance matches `initial_base + net_filled` |
| **REST 5xx, timeout, or network error** | Recoverable | Triggers the same reconnect and order/balance reconciliation flow |
| **HTTP 401/403 or `user` WS error frame** | Fatal | REST `batch_cancel` sweep on `product_id` and stop |
| **Unknown order or fill on `product_id`** | Fatal | REST `batch_cancel` sweep on `product_id` and stop |
| **Unsettled acknowledged order** | Fatal | REST `batch_cancel` sweep on `product_id` and stop |
| **Base balance mismatch** | Fatal | REST `batch_cancel` sweep on `product_id` and stop |

## Configuration

```json
{
  "strategy_id": "Strategy:coinbase_mon",
  "venue": {
    "type": "Coinbase",
    "instrument": "COINBASE.MONUSD",
    "tick_size": 0.000001,
    "product_id": "MON-USD",
    "target_base_quantity": 1000,
    "max_order_quantity": 5000,
    "max_order_quote_notional": 100
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `product_id` | Yes | — | Coinbase spot product ID (e.g. `MON-USD`, `BTC-USD`); must map to `instrument` |
| `tick_size` | Yes | — | Positive whole multiple of `quote_increment` |
| `target_base_quantity` | Yes (live) | — | Base balance held when flat |
| `api_key_name_env` | No | `COINBASE_API_KEY_NAME` | Env var holding the CDP API key name |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding Ed25519 (PKCS#8 PEM or raw 32/64-byte base64, recommended) or ECDSA P-256 (SEC1 or PKCS#8 PEM; `\n` escapes normalized), auto-detected |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys refused |

### Account & API key setup

- Create a Coinbase Developer Platform (CDP) API key with `view` and `trade` permissions on the strategy's dedicated portfolio.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/coinbase/`: `signing.rs` (CDP JWT `EdDSA` / `ES256`, matching `coinbase/coinbase-advanced-py`), `units.rs`, `orders.rs`, `live.rs`, `live/rest.rs`, `live/recovery.rs` · shared market def: `crates/venues/src/coinbase.rs` · runtime: `crates/runtime/src/coinbase.rs` |
| Capabilities (`COINBASE`) | `client_order_ids: false`, `modify: Unsupported`, `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: false` |
| Tests | `crates/venues/src/coinbase/order_entry_tests.rs` (fake REST + WS server covering signing, startup, lifecycle, cumulative fees, rejects, 429s, recovery, unknown fills, balance mismatch, and timing) |

::: details Checked live status
Not yet checked live against production Coinbase Advanced Trade: real-money order placement, post-only crossing reject text, `user` WebSocket cumulative fill/fee payloads, startup/shutdown cancels, and reconnect recovery (Coinbase offers no live-behavior trading testnet for Advanced Trade).
:::
