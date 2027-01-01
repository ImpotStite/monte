# Kraken Order Entry

Live trading on Kraken, in its Spot pairs. Orders go over Kraken's authenticated
WebSocket v2 (`wss://ws-auth.kraken.com/v2`), and order updates and fills come back on
it, on a channel called `executions`. REST v0, signed with HMAC-SHA512, supplies the
token that opens the WebSocket and handles startup checks and recovery. For perpetuals,
see [Kraken Futures](kraken-futures.md).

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
| **Reconnect & recovery** | Reconnects with a fresh WS token, cancels our orders, then checks orders, fills and base balance before trading again. See [below](#recovering-from-a-disconnect) |
| **Market data** | [Kraken Market Data](../market-data/kraken.md) |

::: warning Watch out
- **Never run two strategies on one Kraken account, even with different API keys.** Monte cannot detect this: Kraken Spot REST v0 gives no stable account ID, so the wallet lock covers only the API key (by its fingerprint).
- **Set a small nonce window (e.g. 5000 ms) on the API key,** or Kraken may occasionally refuse a request. Each REST call carries a nonce, a number that must keep rising. The worker makes REST calls while wallet telemetry reads `Balance` every 30 s, so two calls can arrive out of order. The window allows for that.
- **Quoters cannot modify orders in place.** `price_change_mode: modify` is refused. Use `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel`.
- **A fee in any currency but the quote stops the strategy.** Every order asks for quote fees (`fee_preference: "quote"`), overriding Kraken's default of base fees on sells.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | Chosen before sending: a 128-bit `cl_ord_id` (high 64 bits run start time, low 64 bits counter), written as 32 lowercase hex characters (Kraken's Short UUID format). Cancels name it |
| **Pre-ack cancels** | A cancel made before the order is sent drops it locally (`CancelAccepted`, nothing sent). One that reaches Kraken before its order is refused (`Unknown order`), and is sent again once when the order is acknowledged |
| **GTC** | `Limit` with `Gtc` |
| **Post-only** | `post_only: true` on `Gtc` only. One that would cross ends as `Expired` or `Rejected`. See [below](#post-only) |
| **IOC** | `time_in_force: "ioc"` (`Ioc` + `post_only` refused locally) |
| **Batching** | One order per request while trading (`add_order`, `cancel_order`), so that an error reply always identifies its order (`req_id`). Shutdown/fatal sweeps cancel up to **50** `cl_ord_id`s per `cancel_order` |
| **In-flight limit** | Up to **64** requests may await replies at once |
| **Modify** | Refused live and in simulation. Kraken has two requests for it, which Monte does not use: `amend_order` keeps the order ID and total quantity, and `edit_order` requires Kraken's `order_id` |
| **Local checks** | Price, size and value are checked before sending. See [below](#local-checks) |

### Post-only

When a post-only order would cross, Kraken's two messages can come in either order.
Observed live:

- **Reply first:** the `add_order` reply says `success: true`, so the order is `Accepted`. A cancel follows on `executions` ~50–100 µs later, and the order is `Expired`.
- **`executions` first:** the order is rejected (`Rejected(PostOnlyWouldCross)`).

### Local checks

An order that breaks one of the pair's limits is refused before it is sent:

| Limit | Kraken field | Reject |
| --- | --- | --- |
| Price step | `tick_size` | `InvalidPrice` |
| Quantity step | `10^-lot_decimals` | `InvalidSize` |
| Minimum quantity | `ordermin` | `InvalidSize` |
| Minimum value (price × quantity) | `costmin` | `BelowMinimumValue` |

Orders that reduce the position are sized by the same limits (`order_rules` live,
`recorded_size_rules` in simulation).

## Fills and Fees

- **Acceptance:** the `add_order` reply (`success: true`) or a `new` update on the `executions` channel accepts the order and gives Kraken's `order_id`.
- **Fills:** from `executions` (`exec_type: "trade"`). Each counts once, matched by `exec_id`. `liquidity_ind` `m` means our order was resting (`Passive`); `t` means it took liquidity (`Aggressive`).
- **Fees:** read from each trade's `fees` array, in quote currency. Because every order sends `fee_preference: "quote"`, the base balance moves by exactly the filled quantity. Any non-quote fee is fatal. `maker_fee_bps` and `taker_fee_bps` are refused.

## Position and Margin

- **Spot only (`margin: false`):** fund the account with both base and quote assets before trading.
- **Starting position:** `target_base_quantity` is required live. Startup cancels resting orders, reads `Balance` (`assetVersion: 1`), and starts at `base_balance - target_base_quantity`.
- **Reconciliation:** the worker tracks the starting balance plus fills (`startup_base_balance + net_filled_lots`), and checks it against `Balance` after every reconnect.

## Startup and Shutdown

Startup, before any order:

1. Reads the pair from public `AssetPairs`. Checks that it is open for trading (`status == "online"`), that it matches the instrument, and that `tick_size` is a multiple of Kraken's `tick_size`.
2. Lists open orders via private `OpenOrders`. Any order on another pair stops startup.
3. Cancels resting orders on the configured pair via `CancelOrder` and confirms none remain (`resting_at_startup`).
4. Reads starting base balance via `Balance` (`assetVersion: 1`).
5. Fetches a WS token via `GetWebSocketsToken` (expires in 15 min, refreshed every 10 min), connects to `wss://ws-auth.kraken.com/v2`, and subscribes to `executions` (`snap_orders: false`, `snap_trades: false`, `order_status: true`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels each order by `cl_ord_id` (`cancel_order`). Kraken's `cancel_all` is not used, because it covers the whole account, not one pair |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Batched `cancel_order` over socket (up to 50 IDs each) + REST `OpenOrders` sweep |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (an error containing `rate limit`) | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **REST nonce races** | Mitigated | The worker and the 30 s telemetry thread share one nonce counter, in microseconds, that only rises. Requests can still arrive out of order, so set a ~5000 ms nonce window on the Kraken API key |
| **Lost or silent WS connection** | Recoverable | Reconnects, cancels our orders, and checks orders, fills and balance. See [below](#recovering-from-a-disconnect) |
| **Unknown order or fill** | Fatal | Cancels over the socket (`cancel_order`, if connected) and sweeps over REST (`OpenOrders`), then stops |
| **Liquidation event** (Kraken closed a position itself) | Fatal | Cancels over the socket and sweeps over REST, then stops |
| **Non-quote fee** | Fatal | Cancels over the socket and sweeps over REST, then stops |
| **Order still unsettled at the recovery deadline** | Fatal | Cancels over the socket and sweeps over REST, then stops |
| **Base balance mismatch** | Fatal | Cancels over the socket and sweeps over REST, then stops |

### Recovering from a disconnect

1. Rejects queued orders that were never sent (`NotSent`). Refuses requests that arrive during recovery (`Reconnecting`).
2. Fetches a fresh WS token, reconnects, and resubscribes to `executions`.
3. Cancels tracked and resting orders over REST.
4. Settles tracked orders from `QueryOrders` and `TradesHistory` (`consolidate_taker: false`, cursor paginated). If Kraken never answered a placement, looks for it by `cl_ord_id` in `OpenOrders`, then `ClosedOrders`.
5. Checks the base balance via `Balance`.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the `add_order` or `cancel_order` message to the WebSocket |
| `answer_observed_ts` | When the worker had the reply, `executions` update, or REST recovery result |
| `venue_ts` | `time_in` on a WS reply, `timestamp` on `executions` (`new`, `trade`, `canceled`, `expired`), and `time` / `closetm` on REST recovery (`TradesHistory` / `QueryOrders` / `ClosedOrders`). None for a local refusal or an untimed recovery entry |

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
