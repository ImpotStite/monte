# Based (Atlas) Order Entry

Live trading on **Based** (**Atlas** on LayerZero's Zero chain) over Based's Binance-compatible signed REST API and `listenKey` User Data Stream, on a dedicated `based-oe` worker thread. Unlike direct [ATLAS](atlas.md) order entry (instruction-key-signed `/seq/ws`), Based routes to the same Atlas matching engine through an API-key gateway that adds atomic perp modifies, a dead-man switch, and per-symbol cancel-all.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`BASED.BTCUSDTP`, `symbol: "BTCUSDT"`, live) · spot (`BASED.BTCUSDT`, `/api/v3/*`) wired for future launch |
| **Transport** | Concurrent signed HTTPS REST (`POST/DELETE/PUT /fapi/v1/order`, `DELETE /fapi/v1/allOpenOrders`) + `listenKey` WS (`wss://api.based.trade/ws/<listenKey>`) on `based-oe` |
| **Auth & gas** | `BASED_API_KEY` + `BASED_API_SECRET` (HMAC-SHA256 or Ed25519 PKCS#8 PEM); no gas |
| **Order types** | Limit `Gtc`, `Ioc`, and post-only `GTX` (`post_only` not required) |
| **Client order IDs** | Yes (`monte_<run_hex>_<seq>`, pre-ack cancels supported) |
| **Native modify** | **Perp:** Yes (`PUT /fapi/v1/order`, atomic in-place replace; refused modify keeps parent, not pipelined) · **Spot:** No (`price_change_mode: modify` rejected at config validation) |
| **Fills** | `ORDER_TRADE_UPDATE` WS events; reconciled on reconnect via paginated `GET /fapi/v1/userTrades` (500/page) |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused). Default U0 perp fees: `1.5` bps maker / `4.5` bps taker |
| **Position & margin** | Perp: one-way (`BOTH`) mode verified + `leverage` set at startup, position from `GET /fapi/v2/account` · Spot: account base balance minus `target_base_quantity` (`GET /api/v3/account`) |
| **Startup** | Cancels own symbol's resting orders; refuses to start if orders rest on another symbol |
| **Shutdown** | `DELETE /fapi/v1/allOpenOrders` for the symbol, disarm `countdownCancelAll(0)` only after a clean sweep, `DELETE /fapi/v1/listenKey` (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | Perp: `POST /fapi/v1/countdownCancelAll` (30 s horizon, refreshed every 15 s, before/after 23 h rotation, and at end of recovery) |
| **Reconnect & recovery** | Refresh the listen key. On disconnect, RecoveryManager cancels orders on the symbol and checks fills, an empty book and the position or spot balance. Perpetuals also require a final dead-man switch refresh. Unresolved orders at the deadline stop the worker. |
| **Market data** | [Based (Atlas) Market Data](../market-data/based.md) |

::: warning Watch out
- **One market per Based account and API key:** the `listenKey` stream is account-wide (`KeyUse::Unshared`). Config validation refuses two Based venues sharing an API key, startup refuses orders resting on another symbol, and any fill on another symbol or unknown order is **fatal**. The wallet lock covers only the API key, so never give two strategies different keys for one account.
- **Spot is wired, not yet live-tested:** only perpetual markets have been exercised against live `api.based.trade`.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

- **Transport:** Because Based API does not expose Binance's `ws-fapi` WebSocket order API, order actions run concurrently over signed HTTPS REST on a `JoinSet` inside `based-oe`, keeping the `listenKey` User Data Stream loop unblocked.
- **Order types and time in force:** Limit orders with `GTC`, `IOC`, and post-only `GTX` (`newOrderRespType=RESULT`), with `selfTradePreventionMode=EXPIRE_MAKER` (self-trade prevention: if an incoming order would match your own resting quote, the resting maker order is cancelled while the incoming order proceeds). Every order carries a client order ID (`monte_<run_hex>_<seq>`) before sending; an early cancel that races ahead of placement (`-2011`) is deferred and retried automatically once placement completes.
- **Local validation:** Tick grid, lot step (including Atlas markets with `step_size > 1`), minimum quantity, and minimum notional are checked locally via the shared `DecimalStep`-backed `OrderUnits` (`InvalidPrice`, `InvalidSize`, `BelowMinimumValue`).
- **Modifies (`PUT /fapi/v1/order`, perpetual only):** Runs Atlas's atomic one-step replace under the same `orderId` and `clientOrderId`, sending the new total quantity including fills already executed. A total at or below what has already filled cancels the order. Modifies cannot change side, `post_only`, or `time_in_force` (`GTC`/`GTX`). If Atlas refuses a modify (e.g. `-5022` post-only would cross), **the parent remains resting untouched** (`rejected_modify_keeps_parent: true`) and the adapter emits `CancelRejected(BatchRolledBack)` for the parent and `Rejected` for the child. Because `clientOrderId` is shared, modifies are not [pipelined](../../concepts/order-management.md#pipelined-modifies). Spot rejects `price_change_mode: "modify"` at config validation.
- **Cancel-all:** `DELETE /fapi/v1/allOpenOrders` scoped to the configured `symbol`. Each removed order reports `CANCELED` on `ORDER_TRADE_UPDATE`.

## Fills and Fees

- Every fill arrives via `ORDER_TRADE_UPDATE` (`x == "TRADE"`, with `n`/`N` fee in quote asset `USDT`) and is reconciled on reconnect via `GET /fapi/v1/userTrades` (paginated at Based's 500-row page limit using `fromId`).
- Because fills report their actual fee (`fills_report_fees: true`), live venue configs forbid `maker_fee_bps` / `taker_fee_bps` overrides.
- Default base-tier (U0) perpetual fees in `crates/venues/src/fees.rs` are `1.5` bps maker / `4.5` bps taker (`docs.based.trade/concepts/fees`, 2026-12).

## Position and Margin

- **Perpetual:** One-way (`BOTH`) position mode only — a single net signed position per symbol rather than separate simultaneous long and short legs (hedge mode) — verified at startup via `GET /fapi/v1/positionSide/dual`. Startup sets `leverage` (`POST /fapi/v1/leverage`) and reads starting position from `GET /fapi/v2/account`.
- **Spot:** Starting position is initialized to **account base balance minus `target_base_quantity`** (read from `GET /api/v3/account`), matching Binance/Bybit/Coinbase spot; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

1. Sync server time (`GET /fapi/v1/time`) and resolve `exchangeInfo` (`GET /fapi/v1/exchangeInfo`); verify the configured `instrument` and `tick_size` match.
2. On perpetuals: verify one-way mode (`dualSidePosition == false`) and set `leverage`.
3. Sweep resting orders on the configured symbol via `resting_at_startup` (`GET /fapi/v1/openOrders`, `DELETE /fapi/v1/allOpenOrders`), refusing startup if any order rests on another symbol.
4. Read starting position (`GET /fapi/v2/account` for perp; `GET /fapi/v3/account` less `target_base_quantity` for spot).
5. Mint a `listenKey` (`POST /fapi/v1/listenKey`), connect the User Data Stream WebSocket, and arm `POST /fapi/v1/countdownCancelAll` (30 s horizon, refreshed every 15 s on perps).
6. On graceful shutdown or fatal error: sweep open orders with `DELETE /fapi/v1/allOpenOrders`, disarm `countdownCancelAll(0)` only after a clean sweep, and call `DELETE /fapi/v1/listenKey` (passing `?listenKey=...` on spot).

## Failures and Recovery

| Failure | Handling |
| --- | --- |
| User Data Stream disconnect, silence (>60 s), `listenKeyExpired`, or 3 consecutive keepalive failures | Recovery |
| `userStreamGap` unresolved for >15 s, or incomplete `userStreamResync` (`c: false`) | Recovery (full trade backfill from `session_start_ms`) |
| Dead-man switch refresh failure | Recovery |
| Ambiguous REST outcome (`-1006`, `-1007`, transport error on unconfirmed order, or any 5xx other than `-1008`) | Recovery |
| 23 h session age (before Based's 24 h WS limit) | Proactive rotation: refresh dead-man switch, re-sync time, open new `listenKey` WS, close & drain old WS |
| Fill for an unknown order, fill on another symbol, liquidation or ADL (Auto-Deleveraging, forced position reduction when a liquidated counterparty leaves a deficit; `CALCULATED` / `autoclose-*` / `adl_autoclose`), auth error (`-2014` / `-2015` / `-1022`), or unexplained position/balance mismatch | Fatal (sweeps open orders and stops) |

- Recovery aborts in-flight REST tasks, drains untimed records, rejects queued commands, re-syncs server time, opens a fresh `listenKey` stream, sweeps open orders (`DELETE /fapi/v1/allOpenOrders`), settles orphaned in-flight modify children, polls `GET /fapi/v1/order` + paginated `GET /fapi/v1/userTrades` (waiting for `userTrades` to succeed before finalizing orders; if a missed modify lowered a buy or raised a sell, fills up to the last one worse than the new limit stay with the parent), confirms position/balance, and re-arms `countdownCancelAll`.

## Timestamps

See [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) for stage definitions:

- **Send (#7, #8):** `send_start_ts` and `send_done_ts` bracket the signed HTTPS REST request; locally refused or recovery-dropped requests get default timing so every action record is closed.
- **Answer (#10) & Venue time (#11):** `answer_observed_ts` is set when the worker receives the REST reply or WS frame; `venue_ts` maps `updateTime` / `transactTime` (REST) and `T` / `E` (`ORDER_TRADE_UPDATE`).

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
