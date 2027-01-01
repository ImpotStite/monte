# Binance Order Entry

Live trading on Binance, in two markets: Spot, and USD-M perpetuals (margined in USDT or
USDC). Orders go over Binance's WebSocket API. Fills and order updates come back on a
private stream that Binance calls the User Data Stream. Spot and USD-M are separate APIs
and behave differently in places, so many tables here have a column for each.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BINANCE.BTCUSDT`) and USD-M perpetuals (`BINANCE.BTCUSDTP`) |
| **Transport** | WS API + User Data Stream (`binance-oe` worker) |
| **Auth & gas** | `BINANCE_API_KEY` + `BINANCE_API_SECRET` (HMAC-SHA256 or Ed25519 PEM) · no gas |
| **Order types** | Limit `GTC`, post-only (`LIMIT_MAKER` spot / `GTX` USD-M), `IOC` (`post_only` not required) |
| **Client order IDs** | Yes (`newClientOrderId`, pre-ack cancels supported) |
| **Native modify** | Spot: `order.cancelReplace` (`STOP_ON_FAILURE`) · USD-M: in-place `order.modify` (same IDs) · on both, a post-only modify that would cross leaves nothing resting |
| **Fills** | Spot: `executionReport` · USD-M: `ORDER_TRADE_UPDATE` |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Spot: base balance − `target_base_quantity` · USD-M: One-way mode (`positionSide=BOTH`), `leverage` required |
| **Startup** | Cancels own symbol; resting orders in another symbol stop startup |
| **Shutdown** | Cancel-all per symbol (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Reconnects every 23 hours as planned. After a disconnect, cancels our orders on the symbol, then checks fills and position before trading again. If an order's outcome is still unknown at the deadline, the strategy stops |
| **Market data** | [Binance Market Data](../market-data/binance.md) |

::: warning Watch out
- **A refused modify can leave you with no quote.** If a post-only modify would cross, Binance cancels the old order and refuses the new one (`PostOnlyWouldCross`). Some other venues keep the old order.
- **Turn off BNB fee discounts on strategy accounts.** Monte needs fees in the base or quote asset. If a fill's fee is in another asset, such as BNB, Monte logs a warning and records the default fee instead, so recorded fees no longer match what you paid.
- **On Spot, the recorded position slowly drifts above the real balance.** Binance takes Spot buy fees out of the asset you bought: buy 1 BTC and you receive slightly less. Monte records the full 1 BTC and counts the fee in the quote currency. Restarting reads the real balance again.
- **USD-M accounts must be in One-way mode,** where each symbol has a single position. Hedge mode, which holds a long and a short at once, stops startup.
- **With a futures-only key, do not run two strategies on one account.** Monte normally locks the account so that a second strategy is refused. Only the Spot API reveals the account's ID (`uid`), so a key without Spot access locks only itself and logs a warning.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### Endpoints & wire mapping

| | Spot | USD-M perpetuals |
| --- | --- | --- |
| **Order WS API** | `wss://ws-api.binance.com:443/ws-api/v3` | `wss://ws-fapi.binance.com/ws-fapi/v1` |
| **User Data Stream** | Same WS API (`userDataStream.subscribe.signature`; Spot `listenKey` retired) | `wss://fstream.binance.com/private/ws/<listenKey>` (extended every 30 min) |
| **GTC limit** | `type=LIMIT, timeInForce=GTC` | `type=LIMIT, timeInForce=GTC` |
| **Post-only** | `type=LIMIT_MAKER` (no `timeInForce`) | `type=LIMIT, timeInForce=GTX` |
| **IOC** | `type=LIMIT, timeInForce=IOC` | `type=LIMIT, timeInForce=IOC` |
| **Native modify** | `order.cancelReplace` (`cancelReplaceMode=STOP_ON_FAILURE`) | `order.modify` (in-place, same `orderId` and `clientOrderId`) |
| **Cancel-all** | `openOrders.cancelAll` (WS API, per symbol) | `DELETE /fapi/v1/allOpenOrders` (REST, per symbol) |

### Order mechanics

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | Chosen before sending, and different on every run (`newClientOrderId`, `monte_<run_hex>_<seq>`, at most 27 ASCII characters). Cancels and modifies name it (`origClientOrderId`) |
| **Pre-ack cancels** | Supported. A cancel that reaches Binance before its order is refused (`-2011 Unknown order sent`). Monte then sends it again once the order is acknowledged |
| **Spot modify** | Cancels the old order, then places the new one under a new ID (`order.cancelReplace`, `STOP_ON_FAILURE`). See [below](#modifies) |
| **USD-M modify** | Changes the order in place, keeping both its IDs (`order.modify`). See [below](#modifies) |
| **Local checks** | Price, size and value are checked against Binance's limits before signing. See [below](#local-checks) |

#### Modifies

On **Spot**, the cancel runs first. If the new order is post-only and would cross,
Binance refuses it (`-2010`), but the old order is already gone.

On **USD-M**:

- **Quantity:** Binance expects the order's *total* size, including what has already
  filled. To leave 3 resting on an order that has filled 2, Monte sends 5. If the
  total is no more than what has already filled, the order is canceled
  (`InvalidSize`).
- **A post-only modify that would cross** comes back as `status: CANCELED`. The old
  order is gone and the new one is rejected.
- **A modify that changes nothing** returns `-5027`, and counts as accepted.
- **When the new order takes over:** usually on Binance's reply. The private stream
  can be faster: an amendment (`x: AMENDMENT`), or a fill showing the new total,
  also counts. During recovery, so does an order query showing the new price or
  total.
- **Fills missed while disconnected** can belong to the old order or the new one. If
  the modify lowered a buy or raised a sell, a fill at a price worse than the new
  limit must be the old order's. Missed fills up to the last such one are recorded
  on the old order.

#### Local checks

Binance publishes each symbol's limits in `exchangeInfo`. An order that breaks one
is refused before it is sent:

| Limit | Binance filter | Reject |
| --- | --- | --- |
| Price step and range | `PRICE_FILTER` | `InvalidPrice` |
| Quantity step and range | `LOT_SIZE` | `InvalidSize` |
| Minimum value (price × quantity) | `NOTIONAL` / `MIN_NOTIONAL` | `BelowMinimumValue` |

## Fills and Fees

- **Where fills come from:** the User Data Stream (`executionReport` on Spot, `ORDER_TRADE_UPDATE` on USD-M). During recovery, Monte also reads trade history over REST (`/api/v3/myTrades` or `/fapi/v1/userTrades`). A fill seen in both counts once, matched by trade ID (`t` / `id`).
- **Fees:** each fill gives its exact fee (`n`) and the asset it was paid in (`N`):
  - in the quote asset: recorded as is;
  - in the base asset, as on most Spot buys: converted to quote at the fill price;
  - in any other asset, such as BNB: Monte logs a warning and uses the default fee schedule.
- **Fees cannot be configured.** Because Binance reports them (`fills_report_fees: true`), `runtime.json` refuses `maker_fee_bps` and `taker_fee_bps`.

## Position and Margin

| | Spot | USD-M perpetuals |
| --- | --- | --- |
| **Account endpoint** | `GET /api/v3/account` | `GET /fapi/v2/account` |
| **Starting position** | Total (`free + locked`) base balance − `target_base_quantity` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) | `positions[].positionAmt` for `positionSide=BOTH` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) |
| **Margin mode** | Spot wallet (no margin) | One-way mode verified (`GET /fapi/v1/positionSide/dual`; Hedge mode refused) |
| **Leverage** | Refused | Required; set via `POST /fapi/v1/leverage` |
| **Wallet telemetry (30 s)** | `[base, quote]` (`deposited`) | `[collateral, position]` (`totalWalletBalance` / `position`) |

## Startup and Shutdown

Startup, before any order:

1. Locks the API key (by its SHA-256 fingerprint) and the account (by its `uid`, read from Spot's `/api/v3/account`), so that no other strategy can use them. Spot and USD-M have separate account locks.
2. Reads the symbol's rules (`exchangeInfo`). Checks that it is open for trading (`status == "TRADING"`), confirms `instrument` matches Binance's naming rule, and confirms `tick_size` is a whole multiple of `PRICE_FILTER.tickSize`.
3. On USD-M, verifies One-way position mode and sets `leverage`.
4. Reads all open orders across the account (`GET /api/v3/openOrders` or `GET /fapi/v1/openOrders`). Refuses to start if any order rests in another symbol; cancels resting orders on the configured symbol and confirms none remain (`resting_at_startup`).
5. Reads starting position / base balance and opens the WebSocket session(s).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Sends cancel-all for the symbol and waits for every open order to end |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Final REST cancel-all for the symbol if orders remain open |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`-1003`, `-1015`, HTTP `429` / `418`) | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **Clock drift** | Prevented | Binance refuses requests whose timestamp is too far off (`-1021`). Monte reads its clock (`/api/v3/time` or `/fapi/v1/time`) at startup, recovery and rotation, and allows 5 s (`recvWindow=5000`) on signed REST calls |
| **Planned 24 h rotation** | Seamless | Binance closes connections after 24 h. At 23 h, once no request is waiting for a reply, Monte opens new ones before closing the old, so orders stay on the book. It reads the old ones for up to 5 s more, counting each event once |
| **Disconnect or silence** | Recoverable | Reconnects, cancels our orders on the symbol, and checks orders, fills and position. See [below](#recovering-from-a-disconnect) |
| **Unknown order or fill** (or foreign-symbol fill) | Fatal | Cancels everything on the symbol over REST, then stops |
| **USD-M liquidation or ADL** (`x=CALCULATED`, `autoclose-*`, `adl_autoclose`). Binance closed some of our position itself: we ran out of margin, or in auto-deleveraging (ADL) another trader did and Binance used our position to cover it | Fatal | Cancels everything on the symbol over REST, then stops |
| **Balance or position mismatch** | Fatal | Cancels everything on the symbol over REST, then stops |
| **Failed recovery** | Fatal | Cancels everything on the symbol over REST, then stops |

### Recovering from a disconnect

The worker pings every 20 s. It treats the connection as lost after 60 s of silence,
a failed keepalive, or a notice from Binance that the stream is ending
(`listenKeyExpired`, `eventStreamTerminated`, `serverShutdown`). It then:

1. Reconnects the WebSocket API and the User Data Stream.
2. Cancels all our open orders on the symbol over REST.
3. Asks Binance what happened to each order it was tracking (`/api/v3/order` or
   `/fapi/v1/order`). A modify whose order had already filled is rejected.
4. Reads the trades it missed, a page at a time (`fromId`, `limit=1000`).
5. Checks that the position or balance matches those fills.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the signed request to the WebSocket API. The USD-M cancel-all is a REST call, so its `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the WebSocket API reply, Spot `executionReport`, or USD-M `ORDER_TRADE_UPDATE` |
| `venue_ts` | `transactTime`, `updateTime`, or `T` / `E`. A rejection reported on the User Data Stream carries its time too. None for a local refusal or an error reply |

## Configuration

Spot example (`runtime.json`):

```json
{
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDT",
    "tick_size": 0.01,
    "symbol": "BTCUSDT",
    "target_base_quantity": 0.5,
    "network": "mainnet",
    "max_order_quantity": 0.05,
    "max_order_quote_notional": 5000
  }
}
```

USD-M perpetual example (`runtime.json`):

```json
{
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDTP",
    "tick_size": 0.1,
    "symbol": "BTCUSDT",
    "leverage": 5,
    "network": "mainnet",
    "max_order_quantity": 0.05,
    "max_order_quote_notional": 5000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | Must match Binance's naming rule (`BINANCE.<SYMBOL>` spot, `BINANCE.<SYMBOL>P` USD-M) |
| `symbol` | Yes | — | Binance symbol (e.g. `BTCUSDT`) |
| `tick_size` | Yes | — | Whole multiple of `PRICE_FILTER.tickSize` |
| `category` | No | Inferred from `instrument` | `"spot"` or `"perp"` |
| `target_base_quantity` | Spot live | — | Base balance held when flat |
| `leverage` | USD-M | — | Set at startup via `/fapi/v1/leverage` |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `api_key_env` | No | `BINANCE_API_KEY` | Env var holding the API key |
| `api_secret_env` | No | `BINANCE_API_SECRET` | Env var holding HMAC secret or Ed25519 PEM |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap |

### Secrets (`secrets.env`)

| Variable | Default | Notes |
| --- | --- | --- |
| `BINANCE_API_KEY` | Required | Override via `api_key_env` |
| `BINANCE_API_SECRET` | Required | Override via `api_secret_env`; HMAC-SHA256 secret string or Ed25519 PKCS#8 PEM (`-----BEGIN PRIVATE KEY-----`) |

## Implementation Notes

| Component | Path |
| --- | --- |
| Worker (`binance-oe`) | `crates/venues/src/binance/live.rs` (shares `live_session`, `WorkerVenue`) |
| Order state machine | `crates/venues/src/binance/orders.rs` (`replies.rs`, `events.rs`, `settle.rs`) |
| Signing | `crates/venues/src/binance/signing.rs` (RFC 2104 HMAC-SHA256 + `ed25519-dalek`) |
| Filters & grid formatting | `crates/venues/src/binance/units.rs` (`recorded_size_rules` in `crates/market_data/src/replay/size_rules.rs`, schema v2) |
| Runtime wiring | `crates/runtime/src/binance.rs`, `worker_venue.rs`, `venue_position.rs`, `wallet_lock.rs`, `wallet_telemetry.rs`, `crates/venues/src/wallet_balances/binance.rs` |
