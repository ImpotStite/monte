# Bybit Order Entry

Live trading on Bybit, in two markets: Spot (`category: "spot"`) and linear perpetuals
(`category: "linear"`), settled in the quote currency. Orders go over one websocket (the
V5 Trade WS). Order updates and fills come back on another (the Private WS). REST
handles startup, shutdown and recovery.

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
| **Reconnect & recovery** | Reconnects both sockets, cancels our orders on the symbol, then checks orders, fills and position or balance before trading again. See [below](#recovering-from-a-disconnect) |
| **Market data** | [Bybit Market Data](../market-data/bybit.md) |

::: warning Watch out
- **Give each strategy its own subaccount and API key.** Startup locks both the API key and the account (Bybit UID, `userID`), and refuses to start if any order rests on another category or symbol.
- **Linear accounts must be in one-way mode,** where each symbol has a single position. Hedge mode (`positionIdx != 0`), which holds a long and a short at once, stops startup.
- **Quoters cannot modify orders in place.** `price_change_mode: modify` is refused at startup. Use `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel` (see [Price change modes](../../concepts/actors/quoter.md#price-change-modes)).
- **A success reply does not mean the order is on the book.** The Trade WS reply (`order.create`, `retCode: 0`) only says that Bybit received it. A `PostOnly` order that would cross gets the same reply, then a rejection on the private `order` stream (`EC_PostOnlyWillTakeLiquidity`). Monte waits for the private stream before reporting `Accepted`.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Endpoints** | Trade WS `wss://stream.bybit.com/v5/trade` · Private WS `wss://stream.bybit.com/v5/private` · REST `https://api.bybit.com` |
| **Client order IDs** | Chosen before sending (`orderLinkId`, `b<run_hex>-<seq>`, ≤ 24 chars). Cancels name it, or Bybit's own `orderId` once known |
| **Pre-ack cancels** | A cancel made before the order is sent drops it locally (`CancelAccepted`, nothing sent). One that reaches Bybit before its order is refused (`110001` / `170213`), and is sent again once when the order is acknowledged |
| **Batching** | `order.create-batch` and `order.cancel-batch` (up to **10** orders/batch on spot, **20** on linear) |
| **In-flight limit** | Up to **64** requests await replies at once; a batch counts as one |
| **GTC** | `Limit` with `GTC` (market orders refused locally) |
| **Post-only** | `Limit` with `PostOnly`. One that would cross is rejected later, on the private `order` stream (`EC_PostOnlyWillTakeLiquidity`) |
| **IOC** | `Limit` with `IOC`. One that finds nothing to trade with is `Expired`, not `Rejected` (`EC_NoImmediateQtyToFill` / `EC_NoEnoughQtyToFill`, or a `Cancelled` we did not ask for) |
| **Modify** | Refused at startup (`price_change_mode: modify`) |
| **Price grid** | Positive multiples of `priceFilter.tickSize`. Any other price is refused before sending |
| **Size & notional limits** | Checked before sending. See [below](#size-and-notional-limits) |
| **Rate limits** | Monte does not pace requests itself. When Bybit refuses one (`10006`, `10018`, `10403`, `10429`), it is reported as `RateLimited` and the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |

### Size and notional limits

An order that breaks one of these is refused before it is sent:

| Limit | Spot | Linear |
| --- | --- | --- |
| Size is a positive multiple of `qty_step` | `basePrecision` | `qtyStep` |
| Minimum size | `minOrderQty` | `minOrderQty` |
| Minimum notional (price × size) | `minOrderAmt` | `minNotionalValue` |

Three local refusals in a row [stop the strategy](../../architecture/prod-strategy-architecture.md#submit-rejects).
Simulation reads the same limits (`recorded_size_rules`).

## Fills and Fees

- **Fills:** from private `execution.<category>`, and also `/v5/execution/list` on recovery. A fill seen in both counts once, matched by `execId`. `isMaker: true` means our order was resting (`Passive`); `false` means it took liquidity (`Aggressive`).
- **Fees:**
  - **Linear:** `execFee` is in the settlement/quote currency (negative for maker rebates, which are paid to us) and is recorded as is (`fee_quote`).
  - **Spot:** buy fees are charged in the base currency and sell fees in the quote currency. A maker rebate is paid the other way round: in quote on a buy, in base on a sell. A fee in base is converted at the fill price (`fee_quote = execFee * execPrice`). Recovery allows for the base it took when it checks the balance.
- **Funding (linear):** perpetual traders regularly pay each other funding, which keeps the price near spot. Bybit reports each payment as an `execType: Funding` execution (`execFee`, positive when we pay). Monte logs it and counts it in the strategy's PnL. A payment made while disconnected is read from `/v5/execution/list` on recovery.
- **Fees cannot be configured.** `maker_fee_bps` and `taker_fee_bps` are refused, because Bybit reports the real ones (`fills_report_fees: true`).

## Position and Margin

| | Spot (`category: "spot"`) | Linear perpetual (`category: "linear"`) |
| --- | --- | --- |
| **Margin mode** | Cash without borrowing (`isLeverage = 0`) | UTA (Unified Trading Account) cross margin: positions share the account's balance. One-way mode (`positionIdx = 0`; hedge aborts startup) |
| **Leverage** | Refused in config | Required in config; checked against `leverageFilter`, then set via `POST /v5/position/set-leverage` (`110043`, already set, is fine) |
| **Starting position** | Base `walletBalance` − `target_base_quantity` (`target_base_quantity` required live; see [Position At Startup](../../operations/live-strategies.md#position-at-startup)) | Read from `GET /v5/position/list` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) |

## Startup and Shutdown

Startup, before any order:

1. Checks the credentials and reads the account's UID (`GET /v5/user/query-api`). Locks both the API key and the UID on this host, so that no other strategy can use them.
2. Reads the symbol's rules (`/v5/market/instruments-info`). Checks that it is open for trading (`status == "Trading"`), that it matches `venue.instrument`, and that `tick_size` is a multiple of `priceFilter.tickSize`.
3. Lists regular open orders across spot and linear (USDT/USDC) via `/v5/order/realtime`. Any order on another category or symbol aborts startup. Cancels resting orders on our symbol via `POST /v5/order/cancel-all` and confirms none remain (`resting_at_startup`).
4. Linear: sets leverage and reads starting position. Spot: reads starting base `walletBalance`.
5. Opens and authenticates Private WS (`order.<category>`, `execution.<category>`) and Trade WS.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels everything on `(category, symbol)` with `POST /v5/order/cancel-all`, including orders Monte lost track of. The private `order` stream reports each as `CancelAccepted` |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Final REST `cancel-all` sweep for `(category, symbol)` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`10006`, `10018`, `10403`, `10429`) | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **Lost or silent WS** | Recoverable | Reconnects, cancels our orders on the symbol, and checks orders, fills and position. See [below](#recovering-from-a-disconnect) |
| **Unclear Trade WS reply** (`10019`, service restarting; also `10000`, `10016`, or no code) | Recoverable | The order may or may not have been placed, so Monte recovers as if the connection was lost |
| **Unknown order or fill** | Fatal | Cancels everything on the symbol over REST (`cancel-all`), then stops |
| **Forced close or delivery.** See [below](#forced-closes) | Fatal | Cancels everything on the symbol over REST (`cancel-all`), then stops |
| **Acknowledged order that recovery cannot settle** | Fatal | Cancels everything on the symbol over REST (`cancel-all`), then stops |
| **Balance or position mismatch** | Fatal | Cancels everything on the symbol over REST (`cancel-all`), then stops |

### Recovering from a disconnect

1. Rejects requests that were never sent (`NotSent`).
2. Reconnects the Private WS and Trade WS, waiting longer between tries.
3. Cancels everything on the symbol (REST `POST /v5/order/cancel-all`).
4. Settles open orders from `/v5/execution/list`, `/v5/order/realtime` and `/v5/order/history`. It asks for the history a second time for `Cancelled`, `Rejected` and `Deactivated` orders, which Bybit [leaves out by default](https://bybit-exchange.github.io/docs/v5/order/order-list) since 2026-12-03.
5. Confirms that the linear position or spot base balance matches the starting one plus fills (`initial + fills`).

### Forced closes

Bybit can close a position, or cancel orders, without us asking. Any of these stops the
strategy:

- **Liquidation:** we ran out of margin (`BustTrade`, `CancelAllBeforeLiq`, `CancelByPrepareLiq`).
- **Auto-deleveraging (ADL):** another trader ran out of margin, and Bybit used our position to cover it (`AdlTrade`, `CancelAllBeforeAdl`, `CancelByPrepareAdl`).
- **Delivery:** a contract expired and was settled (`Delivery`, `Settle`).

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the message to the Trade WS. The REST `cancel-all` call on graceful shutdown has only `send_start_ts`: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the Trade WS reply or Private WS message |
| `venue_ts` | `updatedTime` (or `createdTime`) on an `order` update, `execTime` on an `execution`, and `header.Timenow` on a Trade WS error reply |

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
