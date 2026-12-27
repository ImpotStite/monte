# Bybit Order Entry

Live trading on Bybit Spot (`category: "spot"`) and linear perpetuals (`category: "linear"`) over Bybit V5 Trade and Private WebSockets with REST lifecycle operations.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BYBIT.BTCUSDT`) and linear perpetuals (`BYBIT.BTCUSDTP`) |
| **Transport** | V5 Trade WS + Private WS + REST (`bybit-oe` worker) |
| **Auth & gas** | `BYBIT_API_KEY` + `BYBIT_API_SECRET` (HMAC-SHA256) · no gas |
| **Order types** | Limit `GTC`, `PostOnly`, `IOC` (market orders refused locally; `post_only` not required) |
| **Client order IDs** | Yes (`orderLinkId`, pre-ack cancels supported) |
| **Native modify** | No (`price_change_mode: modify` refused at startup) |
| **Fills** | `execution.<category>` Private WS stream |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Unified Trading Account (UTA) one-way mode (`positionIdx = 0`); linear requires `leverage`; spot uses `isLeverage = 0` and `target_base_quantity` |
| **Startup** | Cancels own symbol; resting orders in another category/symbol stop startup |
| **Shutdown** | REST `cancel-all` per `(category, symbol)` (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Reconnects both sockets, REST `cancel-all`, settles from execution/order history, verifies balance/position |
| **Market data** | [Bybit Market Data](../market-data/bybit.md) |

::: warning Watch out
- **No native modify:** `price_change_mode: modify` is refused at startup; use `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel` (see [Price change modes](../../concepts/actors/quoter.md#price-change-modes)).
- **Asynchronous acceptance:** Trade WS `order.create` `retCode: 0` only confirms gateway receipt—a crossing `PostOnly` order still returns `retCode: 0` there before rejecting on the private `order` stream with `EC_PostOnlyWillTakeLiquidity`. The adapter waits for the private stream to emit `Accepted`.
- **One subaccount and API key per strategy:** startup locks both the API key and Bybit UID (`userID`), and refuses to start if any order rests on another category or symbol.
- **Linear requires one-way mode:** One-way holds a single net signed position per symbol, whereas hedge mode (`positionIdx != 0`) holds separate simultaneous long and short legs; hedge mode aborts startup.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Endpoints** | Trade WS `wss://stream.bybit.com/v5/trade` · Private WS `wss://stream.bybit.com/v5/private` · REST `https://api.bybit.com` |
| **Client order IDs** | `orderLinkId` (`b<run_hex>-<seq>`, ≤ 24 chars) assigned before send; cancels name `orderLinkId` (or `orderId` once known) |
| **Pre-ack cancels** | Cancel before send removes locally (`CancelAccepted`, nothing sent); cancel refused as unknown (`110001` / `170213`) before ack retries once on ack |
| **Batching** | `order.create-batch` and `order.cancel-batch` (up to **10** orders/batch on spot, **20** on linear) |
| **GTC** | `Limit` with `GTC` (market orders refused locally) |
| **Post-only** | `Limit` with `PostOnly`; crossing rejects asynchronously on the private `order` stream (`EC_PostOnlyWillTakeLiquidity`) |
| **IOC** | `Limit` with `IOC`; unmatched IOC (`EC_NoImmediateQtyToFill` / `EC_NoEnoughQtyToFill` or unrequested `Cancelled`) maps to `Expired`, not `Rejected` |
| **Modify** | Refused at startup (`price_change_mode: modify`) |
| **Price grid** | Positive multiples of `priceFilter.tickSize` (off-tick fails fast as local check) |
| **Size & notional limits** | Positive multiples of `qty_step` (`basePrecision` spot / `qtyStep` linear), ≥ `minOrderQty`, and notional ≥ `minOrderAmt` (spot) / `minNotionalValue` (linear). Three consecutive local failures stop strategy; simulation reads the same limits via `recorded_size_rules` |
| **Rate limits** | No local pacing; `10006`, `10018`, `10403`, `10429` map to `RejectReason::RateLimited` (triggers strategy backoff) |

## Fills and Fees

- **Fills:** from private `execution.<category>` (and `/v5/execution/list` on recovery), deduplicated by `execId`. `isMaker: true` maps to `Passive`, `false` to `Aggressive`.
- **Fees:**
  - **Linear:** `execFee` in settlement/quote currency (negative for maker rebates), recorded directly as `fee_quote`.
  - **Spot:** Buy fees are charged in base currency, Sell fees in quote. Base-coin fees convert via `fee_quote = execFee * execPrice` and are accounted for in recovery balance reconciliation.
- **Funding (linear):** an `execType: Funding` execution counts in the strategy's PnL (`execFee`, positive when we pay) and is logged. One that settles while disconnected is read from `/v5/execution/list` on recovery.
- **No fee overrides:** `maker_fee_bps` and `taker_fee_bps` are refused (`fills_report_fees: true`).

## Position and Margin

| | Spot (`category: "spot"`) | Linear perpetual (`category: "linear"`) |
| --- | --- | --- |
| **Margin mode** | Cash without borrowing (`isLeverage = 0`) | UTA (Unified Trading Account) cross margin, one-way mode (`positionIdx = 0`; hedge aborts startup) |
| **Leverage** | Refused in config | Required in config; validated against `leverageFilter`, set via `POST /v5/position/set-leverage` (tolerating `110043`) |
| **Starting position** | Base `walletBalance` − `target_base_quantity` (`target_base_quantity` required live; see [Position At Startup](../../operations/live-strategies.md#position-at-startup)) | Read from `GET /v5/position/list` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) |

## Startup and Shutdown

Startup, before any order:

1. Validates credentials and reads account UID via `GET /v5/user/query-api`, claiming exclusive host locks on both API key and UID.
2. Fetches `/v5/market/instruments-info` for `(category, symbol)`, checks `status == "Trading"`, confirms resolved instrument matches `venue.instrument`, and verifies `tick_size` is a multiple of `priceFilter.tickSize`.
3. Lists regular open orders across spot and linear (USDT/USDC) via `/v5/order/realtime`; any order on another category or symbol aborts startup. Cancels resting orders on our symbol via `POST /v5/order/cancel-all` and confirms empty (`resting_at_startup`).
4. Linear: sets leverage and reads starting position. Spot: reads starting base `walletBalance`.
5. Opens and authenticates Private WS (`order.<category>`, `execution.<category>`) and Trade WS.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | `POST /v5/order/cancel-all` scoped to `(category, symbol)` (clears even untracked orders; private `order` stream reports each as `CancelAccepted`) |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Final REST `cancel-all` sweep for `(category, symbol)` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`10006`, `10018`, `10403`, `10429`) | Backoff | `RejectReason::RateLimited` → strategy rate-limit backoff |
| **Lost/silent WS or Trade WS `10019` restart** | Recoverable | Rejects unsent queued requests as `NotSent`, reconnects Private WS and Trade WS with backoff, sends REST `POST /v5/order/cancel-all`, settles open orders from `/v5/execution/list` + `/v5/order/realtime` + `/v5/order/history` (asked a second time for `Cancelled`, `Rejected` and `Deactivated`, which Bybit [leaves out by default](https://bybit-exchange.github.io/docs/v5/order/order-list) since 2026-12-03), and confirms linear position or spot base balance matches `initial + fills` |
| **Unknown order or fill** | Fatal | REST `cancel-all` sweep and stop |
| **Liquidation, ADL, or delivery** (Auto-Deleveraging forced unwind or contract expiry settlement: `BustTrade`, `AdlTrade`, `Delivery`, `CancelAllBeforeLiq`, `CancelAllBeforeAdl`) | Fatal | REST `cancel-all` sweep and stop |
| **Unsettled acknowledged order** | Fatal | REST `cancel-all` sweep and stop |
| **Balance or position mismatch** | Fatal | REST `cancel-all` sweep and stop |

## Timestamps

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Around Trade WS frame write (or REST `cancel-all` on graceful shutdown) |
| `answer_observed_ts` | When `bybit-oe` received the Trade WS reply or Private WS message |
| `venue_ts` | `updatedTime` (or `createdTime`) on `order` updates and `execTime` on `execution` messages (ms); Trade WS error replies carry no `venue_ts` |

## Configuration

Linear perpetual (`runtime.json`):

```json
{
  "strategy_id": "Strategy:bybit_btc_perp",
  "venue": {
    "type": "Bybit",
    "instrument": "BYBIT.BTCUSDTP",
    "tick_size": 0.1,
    "category": "linear",
    "symbol": "BTCUSDT",
    "leverage": 5,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

Spot (`runtime.json`):

```json
{
  "strategy_id": "Strategy:bybit_btc_spot",
  "venue": {
    "type": "Bybit",
    "instrument": "BYBIT.BTCUSDT",
    "tick_size": 0.1,
    "category": "spot",
    "symbol": "BTCUSDT",
    "target_base_quantity": 0.5,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `category` | Yes | — | `"spot"` or `"linear"` |
| `symbol` | Yes | — | Uppercase symbol (e.g. `BTCUSDT`); must match `instrument` (`BYBIT.<symbol>` spot / `BYBIT.<symbol>P` linear) |
| `tick_size` | Yes | — | Whole multiple of `priceFilter.tickSize` |
| `leverage` | Linear | — | Required for `linear`, refused for `spot` |
| `target_base_quantity` | Spot live | — | Required for live `spot`, refused for `linear` |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` |
| `api_key_env` | No | `BYBIT_API_KEY` | Env var override in `--secrets-env` |
| `api_secret_env` | No | `BYBIT_API_SECRET` | Env var override in `--secrets-env` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys rejected |

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/bybit/`: `mod.rs` (market defs, URLs), `signing.rs` (HMAC-SHA256), `units.rs`, `orders.rs`, `orders/updates.rs`, `live.rs`, `live/recovery.rs`, `order_entry_tests.rs` · runtime: `crates/runtime/src/bybit.rs` |
| Capabilities (`BYBIT`) | `client_order_ids: true`, `modify: Unsupported`, `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: true` |
