# Kraken Order Entry

Live trading on Kraken Spot pairs over authenticated WebSocket v2 (`wss://ws-auth.kraken.com/v2`) with REST v0 (HMAC-SHA512) for token refresh and recovery.

| | |
| --- | --- |
| **Products & IDs** | Spot pairs (`KRAKEN.BTCUSD`) · no margin or derivatives |
| **Transport** | Auth WS v2 + REST v0 (`kraken-oe` worker) |
| **Auth & gas** | `KRAKEN_API_KEY` + base64 `STRATEGY_PRIVATE_KEY` (HMAC-SHA512; WS token refreshed every 10 min) · no gas |
| **Order types** | Limit `GTC` (optional `post_only`) and `IOC` (`post_only` not required) |
| **Client order IDs** | Yes (`cl_ord_id`, 32-char Short UUID; pre-ack cancels supported) |
| **Native modify** | No (`price_change_mode: modify` refused live and in simulation) |
| **Fills** | `executions` channel (`exec_type: "trade"`) |
| **Fees** | Reported per fill in quote currency (`fee_preference: "quote"`, `fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Spot only (`margin: false`); starting position = `Balance` − `target_base_quantity` |
| **Startup** | Cancels own pair; resting orders on another pair stop startup |
| **Shutdown** | Per-order `cancel_order` by `cl_ord_id` (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Fresh WS token, reconnect, REST cancels, settles via `QueryOrders` (`OpenOrders` / `ClosedOrders` for an unanswered placement) + `TradesHistory`, verifies `Balance` |
| **Market data** | [Kraken Market Data](../market-data/kraken.md) |

::: warning Watch out
- **One Kraken account per strategy:** Kraken Spot REST v0 exposes no stable account ID, so the local wallet lock only claims the API key's fingerprint. Never run two strategies with different API keys on the same Kraken account.
- **Set a small nonce window (e.g. 5000 ms) on the API key:** wallet telemetry polls `Balance` every 30 s while the worker calls private REST endpoints; a nonce window prevents occasional out-of-order HTTP arrival races.
- **No native modify:** `price_change_mode: modify` is refused; use `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel`.
- **Non-quote fees are fatal:** every order sends `fee_preference: "quote"` (overriding Kraken's default of base fees on sells); any fill reporting a fee in another currency stops the venue.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | 128-bit `cl_ord_id` (high 64 bits run start time, low 64 bits counter) formatted as 32 lowercase hex chars (Short UUID); cancels name `cl_ord_id` |
| **Pre-ack cancels** | Cancel before send removes locally (`CancelAccepted`, nothing sent). Early cancel refused as `Unknown order` while placement is in flight is deferred and resent once on ack |
| **GTC** | `Limit` with `Gtc` |
| **Post-only** | `post_only: true` on `Gtc` only. Observed live: WS v2 may reply `add_order` `success: true` (`Accepted`) then cancel on `executions` ~50–100 µs later (`Expired`), or emit `executions` first (`Rejected(PostOnlyWouldCross)`); both are handled |
| **IOC** | `time_in_force: "ioc"` (`Ioc` + `post_only` refused locally) |
| **Batching** | Live requests send single-order `add_order` and `cancel_order` (1 `cl_ord_id` per request so `req_id` unambiguously identifies errors). Shutdown/fatal sweeps batch up to **50** `cl_ord_id`s per `cancel_order` |
| **In-flight limit** | Up to **64** requests may await replies at once |
| **Modify** | Refused live and in simulation (`amend_order` keeps order ID/total qty; `edit_order` requires Kraken's `order_id`) |
| **Local checks** | Off `tick_size` (`InvalidPrice`), off `10^-lot_decimals` or `< ordermin` (`InvalidSize`), or `< costmin` (`BelowMinimumValue`) refused locally; reducing orders sized by the same limits (`order_rules` live, `recorded_size_rules` in simulation) |

## Fills and Fees

- **Acceptance:** `add_order` reply (`success: true`) or `executions` channel `new` update accepts the order with Kraken's `order_id`.
- **Fills:** from `executions` (`exec_type: "trade"`), deduplicated by `exec_id`. `liquidity_ind` `m` → `Maker`, `t` → `Taker`.
- **Fees:** read from each trade's `fees` array in quote currency (`fee_preference: "quote"` on every order so base balance moves by exact fill quantity). Any non-quote fee is fatal. `maker_fee_bps` and `taker_fee_bps` are refused.

## Position and Margin

- **Spot only (`margin: false`):** fund the account with both base and quote assets before trading.
- **Starting position:** `target_base_quantity` is required live; startup cancels resting orders, reads `Balance` (`assetVersion: 1`), and starts at `base_balance - target_base_quantity`.
- **Reconciliation:** tracks `startup_base_balance + net_filled_lots` and verifies against `Balance` after every reconnect.

## Startup and Shutdown

Startup, before any order:

1. Reads the pair from public `AssetPairs`, checks `status == "online"`, instrument match, and `tick_size` as a multiple of Kraken's `tick_size`.
2. Lists open orders via private `OpenOrders`; any order on another pair stops startup.
3. Cancels resting orders on the configured pair via `CancelOrder` and confirms none remain (`resting_at_startup`).
4. Reads starting base balance via `Balance` (`assetVersion: 1`).
5. Fetches WS token via `GetWebSocketsToken` (expires in 15 min, refreshed every 10 min), connects to `wss://ws-auth.kraken.com/v2`, and subscribes to `executions` (`snap_orders: false`, `snap_trades: false`, `order_status: true`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Per-order `cancel_order` by `cl_ord_id` (Kraken's `cancel_all` is account-wide, not pair-scoped) |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Batched `cancel_order` over socket (up to 50 IDs each) + REST `OpenOrders` sweep |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **REST nonce races** | Mitigated | Shared monotonic microsecond nonce counter across worker and 30 s telemetry thread; set a ~5000 ms nonce window on the Kraken API key |
| **Lost or silent WS connection** | Recoverable | Rejects queued orders as `NotSent` and incoming requests during recovery as `Reconnecting`, fetches a fresh WS token, reconnects and resubscribes to `executions`, cancels tracked/resting orders over REST, settles tracked orders from `QueryOrders` + `TradesHistory` (`consolidate_taker: false`, cursor paginated), finds a placement Kraken never answered by `cl_ord_id` in `OpenOrders`, then `ClosedOrders`, and verifies base balance via `Balance` |
| **Unknown order or fill** | Fatal | Socket `cancel_order` sweep (if connected) + REST `OpenOrders` sweep and stop |
| **Liquidation event** | Fatal | Socket `cancel_order` sweep + REST `OpenOrders` sweep and stop |
| **Non-quote fee** | Fatal | Socket `cancel_order` sweep + REST `OpenOrders` sweep and stop |
| **Unsettled order past deadline** | Fatal | Socket `cancel_order` sweep + REST `OpenOrders` sweep and stop |
| **Base balance mismatch** | Fatal | Socket `cancel_order` sweep + REST `OpenOrders` sweep and stop |

## Timestamps

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Around WS frame write ([Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)) |
| `venue_ts` | `time_in` on WS `add_order` / `cancel_order` replies; `timestamp` on `executions` (`new`, `trade`, `canceled`, `expired`); `time` / `closetm` on REST recovery (`TradesHistory` / `QueryOrders` / `ClosedOrders`). Local refusals and untimed recovery entries carry none |

## Configuration

```json
{
  "strategy_id": "Strategy:kraken_btc",
  "venue": {
    "type": "Kraken",
    "instrument": "KRAKEN.BTCUSD",
    "tick_size": 0.1,
    "native_id": "BTC/USD",
    "target_base_quantity": 0.05,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `native_id` | Yes | — | WS v2 pair (`BTC/USD` for `KRAKEN.BTCUSD`), matching recorded instruments |
| `tick_size` | Yes | — | Whole multiple of Kraken's `tick_size` |
| `target_base_quantity` | Yes (live) | — | Base balance held when flat |
| `api_key_env` | No | `KRAKEN_API_KEY` | Env var holding the Kraken API key |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding Kraken's base64-encoded API secret |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys refused |

### API key permissions

Grant *Query Funds*, *Query Open Orders & Trades*, *Query Closed Orders & Trades*, *Create & Modify Orders* / *Cancel & Close Orders*, and *Access WebSocket API* (for `GetWebSocketsToken`).

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/kraken.rs` (market defs, schema v2) · `crates/venues/src/kraken/`: `signing.rs` (HMAC-SHA512 + monotonic nonce), `units.rs`, `rest.rs`, `orders.rs`, `live.rs`, `live/recovery.rs`, `order_entry_tests.rs` · runtime: `crates/runtime/src/kraken.rs` |
| Capabilities (`KRAKEN`) | `client_order_ids: true`, `modify: Unsupported`, `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: false` |

::: details Transport choice & latency benchmark
Kraken Spot offers WS v2 (`add_order` / `cancel_order`, plus `batch_add` requiring ≥ 2 orders) and REST (`/0/private/AddOrder`, `/0/private/CancelOrder`). Measured on `BTC/USD` from `fal1` (10 far-from-mid cycles each, paced within the Starter-tier rate counter):

| Transport | p50 | p90 | p99 | min | max |
| :--- | ---: | ---: | ---: | ---: | ---: |
| WS v2 `add_order` | 25.31 ms | 26.10 ms | 32.39 ms | 24.42 ms | 32.39 ms |
| WS v2 `cancel_order` | 24.83 ms | 25.09 ms | 25.63 ms | 24.03 ms | 25.63 ms |
| WS v2 `batch_add(2)` | 25.52 ms | 25.69 ms | 25.82 ms | 24.64 ms | 25.82 ms |
| REST `AddOrder` | 33.06 ms | 35.15 ms | 40.89 ms | 30.35 ms | 40.89 ms |
| REST `CancelOrder` | 33.25 ms | 36.06 ms | 38.25 ms | 31.32 ms | 38.25 ms |

The adapter uses persistent WS v2 single-order `add_order` and `cancel_order` (~8 ms faster than REST, tighter tails, and `req_id` unambiguously identifies each order on error replies without a `result` object). Live `#[ignore]` verification and benchmark tests live in `crates/venues/src/kraken/order_entry_tests.rs` (`kraken_live_*`).
:::
