# Coinbase Order Entry

Live trading on Coinbase, in the spot products of its Advanced Trade API. Orders and
cancels are REST calls, each signed with a short-lived token (a JWT) made from a
Coinbase Developer Platform (CDP) API key. Order updates and fills come back in real
time on a private websocket channel called `user`.

| | |
| --- | --- |
| **Products & IDs** | Spot (`COINBASE.MONUSD`, `COINBASE.BTCUSD`) |
| **Transport** | REST (`orders`, `batch_cancel`) + `user` WS (`coinbase-oe` worker) |
| **Auth & gas** | CDP JWT (`EdDSA` Ed25519 or `ES256` P-256) · no gas |
| **Order types** | Limit `GTC` (`limit_limit_gtc`, optional `post_only`) and `IOC` (`sor_limit_ioc`) (`post_only` not required) |
| **Client order IDs** | Not for cancels (`client_order_ids: false`): `batch_cancel` requires Coinbase's own `order_id`, so there are no pre-ack cancels |
| **Native modify** | No (`price_change_mode: modify` refused live and in simulation) |
| **Fills** | `user` WS channel (cumulative order deltas) |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Spot only, no margin; starting position = portfolio base balance − `target_base_quantity` |
| **Startup** | Cancels own product; resting orders on another product stop startup |
| **Shutdown** | Batched `batch_cancel` by order ID (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Reconnects WS, cancels open orders on product, then checks orders, fills and base balance before trading again. See [below](#recovering-from-a-disconnect) |
| **Market data** | [Coinbase Market Data](../market-data/coinbase.md) |

::: warning Watch out
- **Not yet checked live.** None of these has been run against production Coinbase Advanced Trade: placing orders with real money, the text of a post-only rejection, the cumulative fill and fee fields on the `user` WS, cancels at startup and shutdown, and recovery. Coinbase offers no trading testnet that behaves like the live one.
- **Give each strategy its own portfolio and CDP API key.** Startup, recovery, and shutdown/fatal sweeps cancel **every** open order on `product_id`, whoever placed it. Never share the portfolio with another trader or process.
- **An order cannot be canceled until Coinbase acknowledges it.** `batch_cancel` requires the `order_id` that Coinbase assigns.
- **Quoters cannot modify orders in place.** `price_change_mode: modify` is refused. Use `cancel_then_submit` or `submit_then_cancel`.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Endpoints** | `POST /api/v3/brokerage/orders`, `POST /api/v3/brokerage/orders/batch_cancel`, WS `wss://advanced-trade-ws-user.coinbase.com` |
| **Order IDs** | Monte sends a unique `client_order_id` (`cb-<run_ms>-<seq>`), so a repeated request is not a second order and WS updates can be matched. Cancels need Coinbase's `order_id` (`client_order_ids: false`) |
| **In-flight limit** | None. Each order is its own REST call, sent without waiting for earlier replies |
| **GTC** | `OrderType::Limit`, `TimeInForce::Gtc` → `limit_limit_gtc` with `post_only` as configured |
| **Post-only** | One that would cross is refused (`INVALID_LIMIT_PRICE_POST_ONLY` → `PostOnlyWouldCross`). This counts toward the [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | `TimeInForce::Ioc` → `sor_limit_ioc` (`Ioc` + `post_only` rejected locally). What does not fill is `Expired`. See [below](#ioc-orders-that-do-not-fill) |
| **Cancel batching** | Queued cancels go in one `POST /api/v3/brokerage/orders/batch_cancel` (up to **50** order IDs per call) |
| **Modify** | Refused by strategy validation (`price_change_mode: modify`), live and in simulation |
| **Price & size checks** | Checked before sending, against limits read at startup. See [below](#price-and-size-checks) |
| **Rate limits** | HTTP `429` is reported as `rate_limited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |

### IOC orders that do not fill

The unfilled part of an IOC order is reported as `Expired`. So is an IOC that Coinbase
refuses because there is nothing to trade with (`INVALID_NO_LIQUIDITY` or
`PREVIEW_INVALID_NO_LIQUIDITY`). Neither counts as a submit rejection.

### Price and size checks

- Startup reads the product's limits from `GET /api/v3/brokerage/products/{product_id}`: `quote_increment`, `base_increment`, `base_min_size`, `base_max_size`, `quote_min_size` and `quote_max_size`.
- `tick_size` must be a multiple of `quote_increment`.
- An order off these steps or under a minimum is refused before it is sent (`InvalidPrice`, `InvalidSize`, `BelowMinimumValue`).

## Fills and Fees

- **Acceptance:** the order is accepted on the reply to `POST /api/v3/brokerage/orders` (`success_response.order_id`), or on a `user` WS update with the same `client_order_id` if that comes first.
- **Fills:** the `user` WS sends running totals for each order, not single fills (`cumulative_quantity`, `avg_price`, `filled_value`, `total_fees`). When `cumulative_quantity` grows, Monte records the increase as one fill (`OrderEvent::Filled`), and works out its price and fee from the change in the totals.
- **Order end:**
  - `FILLED` ends the order once its total quantity is recorded.
  - `CANCELLED` is reported as `CancelAccepted` if we asked for it, `PostOnlyWouldCross` if the order was refused at once as post-only, or `Expired` otherwise. Examples of the last are the unfilled part of an IOC, and self-trade prevention, which stops an account trading with itself.
- **Fees:** the increase in `total_fees`, in quote currency, is recorded with each fill. `maker_fee_bps` and `taker_fee_bps` are refused in live config.

## Position and Margin

- **Spot only, no margin:** trades settle against the portfolio's base and quote balances (`available_balance + hold` from `GET /api/v3/brokerage/accounts`). A hold is the part of a balance set aside for open orders.
- **One portfolio, one strategy:** the wallet lock covers both the API key and the portfolio (`retail_portfolio_id`). If Coinbase returns no portfolio ID, it covers only the key.
- **Starting position:** total base balance − `target_base_quantity`; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

Startup, before any order:

1. Locks the API key and the portfolio, so that no other strategy can use them.
2. Reads the product (`GET /api/v3/brokerage/products/{product_id}`). Checks that it is spot (`product_type == SPOT`), online and tradable, that it matches the instrument ID, and that `tick_size` is a multiple of `quote_increment`.
3. Lists `OPEN`, `PENDING`, `QUEUED`, and `CANCEL_QUEUED` orders (`GET /api/v3/brokerage/orders/historical/batch`; Coinbase's API requires a separate query for `OPEN`). Any order on another product stops startup. Cancels resting orders on `product_id` via `batch_cancel` and confirms none remain.
4. Reads starting base balance via `GET /api/v3/brokerage/accounts`.
5. Opens `wss://advanced-trade-ws-user.coinbase.com` and subscribes to `user` and `heartbeats` for `product_id` with freshly signed CDP JWTs.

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
| **HTTP 429** | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **Dropped `user` WS, 60 s of silence, or a missed message** (`sequence_num` gap) | Recoverable | Reconnects, cancels open orders on `product_id`, and checks orders and balance. See [below](#recovering-from-a-disconnect) |
| **REST 5xx, timeout, or network error** | Recoverable | Recovers the same way, because the request may or may not have run |
| **HTTP 401/403 or `user` WS error frame** | Fatal | Cancels everything on `product_id` (REST `batch_cancel`), then stops |
| **Unknown order or fill on `product_id`** | Fatal | Cancels everything on `product_id` (REST `batch_cancel`), then stops |
| **Acknowledged order that recovery cannot settle** | Fatal | Cancels everything on `product_id` (REST `batch_cancel`), then stops |
| **Base balance mismatch** | Fatal | Cancels everything on `product_id` (REST `batch_cancel`), then stops |

### Recovering from a disconnect

1. Reconnects the WS.
2. Cancels open orders on `product_id`.
3. Settles acknowledged orders by ID (`orders/historical/{id}`) and unacknowledged ones from the order list (`orders/historical/batch`). If one is still unresolved at the deadline, the strategy stops.
4. Checks that the product has no open orders.
5. Checks that the base balance matches the starting balance plus fills (`initial_base + net_filled`).

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the REST request, after JWT signing. `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the REST reply or `user` WebSocket update |
| `venue_ts` | The `user` message's `timestamp`, or `last_fill_time` when recovery settles a filled order over REST. None for a REST submit or cancel reply, or an unfilled order settled in recovery |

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
