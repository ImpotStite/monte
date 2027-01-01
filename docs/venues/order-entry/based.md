# Based (Atlas) Order Entry

Live trading on **Based**, a gateway to **Atlas**, the exchange on LayerZero's Zero
chain. Based copies Binance's API, so the names here match Binance's. Orders go out as
signed REST requests. Fills and order updates come back on a private stream, the User
Data Stream, opened with a temporary key called a `listenKey`. One worker thread,
`based-oe`, handles both.

[ATLAS](atlas.md) order entry reaches the same matching engine directly, with orders
signed by an instruction key (`/seq/ws`). Based uses an API key instead, and adds
atomic perpetual modifies, a dead-man switch, and per-symbol cancel-all.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`BASED.BTCUSDTP`, `symbol: "BTCUSDT"`, live) · spot (`BASED.BTCUSDT`, `/api/v3/*`) wired for future launch |
| **Transport** | Concurrent signed HTTPS REST (`POST/DELETE/PUT /fapi/v1/order`, `DELETE /fapi/v1/allOpenOrders`) + `listenKey` WS (`wss://api.based.trade/ws/<listenKey>`) on `based-oe` |
| **Auth & gas** | `BASED_API_KEY` + `BASED_API_SECRET` (HMAC-SHA256 or Ed25519 PKCS#8 PEM); no gas |
| **Order types** | Limit `Gtc`, `Ioc`, and post-only `GTX` (`post_only` not required) |
| **Client order IDs** | Yes (`monte_<run_hex>_<seq>`, pre-ack cancels supported) |
| **Native modify** | **Perp:** Yes, in place (`PUT /fapi/v1/order`); a refused modify keeps the parent; not pipelined · **Spot:** No (`price_change_mode: modify` rejected at config validation) |
| **Fills** | `ORDER_TRADE_UPDATE` WS events; after a reconnect, also trade history (`GET /fapi/v1/userTrades`, 500/page) |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused). Default U0 perp fees: `1.5` bps maker / `4.5` bps taker |
| **Position & margin** | Perp: position from `GET /fapi/v2/account`; one-way (`BOTH`) mode and `leverage` required · Spot: base balance minus `target_base_quantity` (`GET /api/v3/account`) |
| **Startup** | Cancels own symbol's resting orders; refuses to start if orders rest on another symbol |
| **Shutdown** | Cancel-all for the symbol (`DELETE /fapi/v1/allOpenOrders`), then turns off the dead-man switch if that worked (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | Perp: `POST /fapi/v1/countdownCancelAll` (expires after 30 s, refreshed every 15 s) · Spot: none |
| **Reconnect & recovery** | Reconnects every 23 hours as planned. After a disconnect, cancels our orders on the symbol, then checks fills and position before trading again. See [below](#recovery-steps). If an order's outcome is still unknown at the deadline, the strategy stops |
| **Market data** | [Based (Atlas) Market Data](../market-data/based.md) |

::: warning Watch out
- **Trade one market per Based account and API key.** The private stream covers the whole account (`KeyUse::Unshared`), so a fill on another symbol, or for an order Monte does not know, is **fatal**. Config validation refuses two Based venues sharing an API key, and startup refuses orders resting on another symbol.
- **Never give two strategies different keys for one account.** The wallet lock covers only the API key, so Monte cannot see that they share an account.
- **Spot is wired, not yet live-tested.** Only perpetual markets have been exercised against live `api.based.trade`.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

- **Transport:** Based has no equivalent of Binance's WebSocket order API (`ws-fapi`), so every order action is a signed HTTPS request. Requests run at the same time (on a `JoinSet` inside `based-oe`), so a slow one does not hold up the private stream.
- **Order types:** limit orders with `GTC`, `IOC`, and post-only `GTX` (`newOrderRespType=RESULT`).
- **Self-trades:** if an incoming order would match our own resting order, the resting order is canceled and the incoming one proceeds (`selfTradePreventionMode=EXPIRE_MAKER`).
- **Client order IDs:** every order gets one before it is sent (`monte_<run_hex>_<seq>`).
- **Pre-ack cancels:** a cancel that reaches Based before its order is refused (`-2011`). Monte then sends it again once the order is placed.
- **Local checks:** price tick (`InvalidPrice`), quantity step and minimum quantity (`InvalidSize`), and minimum value (`BelowMinimumValue`). The step can be larger than 1 on some Atlas markets (`step_size > 1`). The code is shared with Binance (`OrderUnits`, built on `DecimalStep`).
- **Cancel-all:** covers only the configured `symbol` (`DELETE /fapi/v1/allOpenOrders`, or `DELETE /api/v3/openOrders` on spot). Each order removed is reported as `CANCELED` on `ORDER_TRADE_UPDATE`.

### Modifies

Perpetuals only. `PUT /fapi/v1/order` replaces the order in one atomic step on Atlas,
keeping its `orderId` and `clientOrderId`.

- **Quantity:** Based expects the order's *total* size, including what has already filled. A total at or below that amount cancels the order.
- **What cannot change:** the side, `post_only`, and `time_in_force` (`GTC`/`GTX`).
- **A refused modify leaves the old order resting, untouched** (`rejected_modify_keeps_parent: true`), for example when a post-only order would cross (`-5022`). Monte reports `CancelRejected(BatchRolledBack)` for the parent and `Rejected` for the child.
- **One at a time:** the two orders share a `clientOrderId`, so modifies are not [pipelined](../../concepts/order-management.md#pipelined-modifies).
- **Spot** has no modify. Config validation rejects `price_change_mode: "modify"`.

## Fills and Fees

- **Where fills come from:** `ORDER_TRADE_UPDATE` (`x == "TRADE"`). After a reconnect, Monte also reads trade history (`GET /fapi/v1/userTrades`), 500 rows at a time, which is Based's limit (`fromId`).
- **Fees:** each fill gives its fee (`n`) and the asset (`N`), which is the quote asset, `USDT`.
- **Fees cannot be configured.** Because Based reports them (`fills_report_fees: true`), live configs refuse `maker_fee_bps` and `taker_fee_bps`.
- **Default perpetual fees,** at the base tier (U0), are `1.5` bps maker / `4.5` bps taker in `crates/venues/src/fees.rs` (from `docs.based.trade/concepts/fees`, 2026-12).

## Position and Margin

- **Perpetual:** the account must be in one-way (`BOTH`) mode, where each symbol has a single net position. Hedge mode, which holds a long and a short at once, stops startup (`GET /fapi/v1/positionSide/dual`). Startup sets `leverage` (`POST /fapi/v1/leverage`) and reads the starting position (`GET /fapi/v2/account`).
- **Spot:** the starting position is the **account's base balance minus `target_base_quantity`** (`GET /api/v3/account`), as on Binance, Bybit and Coinbase spot. See [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

The paths below are for perpetuals. Spot uses the matching `/api/v3/*` paths, with
`/api/v3/openOrders` for cancel-all and `/api/v3/userDataStream` for the `listenKey`.

Startup, before any order:

1. Reads Based's clock (`GET /fapi/v1/time`) and the symbol's rules (`GET /fapi/v1/exchangeInfo`). Checks that the configured `instrument` and `tick_size` match.
2. On perpetuals, checks one-way mode (`dualSidePosition == false`) and sets `leverage`.
3. Cancels orders resting on the configured symbol (`resting_at_startup`: `GET /fapi/v1/openOrders`, `DELETE /fapi/v1/allOpenOrders`). An order resting on another symbol stops startup.
4. Reads the starting position (`GET /fapi/v2/account` for perp; `GET /api/v3/account` less `target_base_quantity` for spot).
5. Creates a `listenKey` (`POST /fapi/v1/listenKey`) and connects the private stream.
6. On perpetuals, starts the dead-man switch (`POST /fapi/v1/countdownCancelAll`). It expires after 30 s and is refreshed every 15 s.

Shutdown, whether graceful or after a fatal error:

1. Cancels all open orders on the symbol (`DELETE /fapi/v1/allOpenOrders`). A graceful shutdown with no open orders skips this.
2. On perpetuals, turns off the dead-man switch (`countdownCancelAll(0)`), but only after a clean sweep. If the sweep failed, the switch stays on to cancel what is left.
3. Deletes the `listenKey` (`DELETE /fapi/v1/listenKey`; spot passes `?listenKey=...`).

## Failures and Recovery

| Failure | Handling |
| --- | --- |
| Private stream disconnected, silent for >60 s, or its key lost (`listenKeyExpired`, or 3 failed keepalives in a row) | Recovery |
| Based reports a gap in the stream (`userStreamGap`) that lasts >15 s, or a resync that is incomplete (`userStreamResync` with `c: false`) | Recovery, reading trades again from the start of the session (`session_start_ms`) |
| Dead-man switch refresh failure | Recovery |
| A REST request whose outcome is unknown (`-1006`, `-1007`, transport error on unconfirmed order, or any 5xx other than `-1008`) | Recovery |
| 23 h session age (before Based's 24 h WS limit) | Planned rotation. See [below](#planned-rotation) |
| Fill for an unknown order, or on another symbol | Fatal (sweeps open orders and stops) |
| Liquidation or ADL (`CALCULATED` / `autoclose-*` / `adl_autoclose`). The exchange closed some of our position itself: we ran out of margin, or in auto-deleveraging (ADL) a liquidated trader left a loss and our position was used to cover it | Fatal (sweeps open orders and stops) |
| Auth error (`-2014` / `-2015` / `-1022`) | Fatal (sweeps open orders and stops) |
| Unexplained position or balance mismatch | Fatal (sweeps open orders and stops) |

### Recovery steps

1. Aborts REST requests in flight, records their timings, and rejects queued commands.
2. Reads Based's clock again and opens a new private stream. On perpetuals, restarts the dead-man switch.
3. Cancels all open orders on the symbol (`DELETE /fapi/v1/allOpenOrders`).
4. Settles modifies that were in flight, then asks what happened to each order (`GET /fapi/v1/order`) and reads missed trades (`GET /fapi/v1/userTrades`, a page at a time). No order is final until the trades have been read.
5. Checks that no order is left on the symbol, and that the position or balance matches the fills.
6. On perpetuals, refreshes the dead-man switch once more.

A trade missed during a modify can belong to the old order or the new one. If the
modify lowered a buy or raised a sell, a fill at a price worse than the new limit must
be the old order's. Missed fills up to the last such one are recorded on the old order.

### Planned rotation

Based closes a connection after 24 h, so the worker replaces it at 23 h:

1. Refreshes the dead-man switch (perpetuals), then reads Based's clock again.
2. Opens a private stream with a new `listenKey`, and refreshes the switch again.
3. Closes the old stream, and reads any updates still in it.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the signed REST request. `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the REST reply or `ORDER_TRADE_UPDATE` |
| `venue_ts` | `updateTime` or `transactTime` on a REST reply, `T` or `E` on `ORDER_TRADE_UPDATE`, rejections included. None for a local refusal or an error reply |

## Configuration

```json
{
  "venue": {
    "type": "Based",
    "instrument": "BASED.BTCUSDTP",
    "category": "perp",
    "symbol": "BTCUSDT",
    "tick_size": 1.0,
    "leverage": 10,
    "network": "mainnet"
  }
}
```

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `BASED.<SYMBOL>P` (perp) or `BASED.<SYMBOL>` (spot) |
| `symbol` | Yes | — | Uppercase Based symbol matching `exchangeInfo` (e.g. `BTCUSDT`) |
| `tick_size` | Yes | — | Price tick size; verified against `PRICE_FILTER.tickSize` at startup |
| `category` | No | Inferred from `instrument` | `"perp"` or `"spot"` |
| `leverage` | Perp only | — | Whole-number leverage cap set via `POST /fapi/v1/leverage` (forbidden on spot) |
| `target_base_quantity` | Spot live only | — | Flat base-asset balance subtracted from spot account balance (forbidden on perp) |
| `network` | No | `"mainnet"` | `"mainnet"` (`api.based.trade`) or `"testnet"` (`api-testnet.based.trade`) |
| `api_key_env` / `api_secret_env` | No | `BASED_API_KEY` / `BASED_API_SECRET` | Env var names in `--secrets-env` (HMAC-SHA256 secret or Ed25519 PKCS#8 PEM) |
| `shutdown_grace_secs` | No | `10` | Graceful shutdown cancel window in seconds |
| `max_order_quantity` / `max_order_quote_notional` | No | — | Optional per-order guardrails |

## Implementation Notes

- Order entry crate: `crates/venues/src/based/` (`live.rs`, `live/rest.rs`, `live/recovery.rs`, `orders.rs`, `orders/{events,replies,settle}.rs`, `signing.rs`, `units.rs`).
- Reuses `binance::signing::BinanceSigner`, `binance::units::OrderUnits` (`DecimalStep`), `wallet_balances::binance::read_binance_dialect_balances`, and `live_session` recovery helpers.
- Runtime wiring: `crates/runtime/src/based.rs`, `crates/config/src/based.rs`.
