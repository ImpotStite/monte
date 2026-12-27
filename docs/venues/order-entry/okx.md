# OKX Order Entry

Live trading on OKX Spot (`cash` mode) and linear perpetual swaps (`cross` margin, `net_mode`) over OKX's v5 private WebSocket.

| | |
| --- | --- |
| **Products & IDs** | Spot (`OKX.BTCUSDT`, `BTC-USDT`) and linear perpetual swaps (`OKX.BTCUSDTP`, `BTC-USDT-SWAP`) |
| **Transport** | Private WS v5 (`wss://ws.okx.com/ws/v5/private`, Demo `wspap.okx.com`; `okx-oe` worker) |
| **Auth & gas** | `OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE` (HMAC-SHA256) · no gas |
| **Order types** | `limit` (`Gtc`), `post_only`, `ioc` (market orders and `Ioc` + `post_only` refused locally; `post_only` not required) |
| **Client order IDs** | Yes (`clOrdId`, 29-char alphanumeric; pre-ack cancels supported) |
| **Native modify** | In-place `batch-amend-orders` (`cxlOnFail: false`; refused amend keeps parent; not pipelined) |
| **Fills** | `orders` WS channel |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Perps: `cross` margin, `net_mode`, `leverage` required, contract conversion via `ctVal` · Spot: `cash` mode, `target_base_quantity` required |
| **Startup** | Cancels own instrument; resting orders on another instrument stop startup |
| **Shutdown** | Batched `batch-cancel-orders` in chunks of 20 (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | `cancel-all-after` (30 s, refreshed every 15 s) |
| **Reconnect & recovery** | Reconnects, REST `cancel-batch-orders`, settles via `trade/order` + `trade/fills`, verifies position/balance, re-arms dead-man switch |
| **Market data** | [OKX Market Data](../market-data/okx.md) |

::: warning Watch out
- **Swap sizes convert between base units and contracts:** strategies work in base units (matching OKX market data); the adapter divides by `ctVal` on the wire and multiplies back on fills and positions (e.g. with `ctVal = 0.01 BTC/contract`, a `0.05 BTC` order sends `5` contracts).
- **Perps require `net_mode`:** `net_mode` holds one net signed position per instrument, whereas hedge (`long_short_mode`) holds separate simultaneous long and short legs; `long_short_mode` aborts startup.
- **Dead-man switch failures trigger recovery:** a failed `cancel-all-after` refresh is treated as a health failure (cancelling open orders and reconciling); failure to re-arm after recovery is fatal.
- **One sub-account and API key per strategy:** startup locks both the hashed API key and OKX `uid`, and refuses to start if any order rests on another instrument.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | 29-char alphanumeric `clOrdId` (`o` + 16 hex session-start + 12 hex seq); cancels and amends name it directly |
| **Pre-ack cancels** | Cancel before send removes locally with nothing on the wire; early cancel refused as not-found (`51400`) retries once on placement ack |
| **Batching** | Flushed in chunks of up to **20** per WS frame (`batch-cancel-orders`, `batch-amend-orders`, `batch-orders`), cancels first, then amends, then placements |
| **In-flight limit** | Up to **64** frames await replies at once |
| **GTC** | `Gtc` + `post_only: false` → `limit` (market orders refused locally) |
| **Post-only** | `Gtc` + `post_only: true` → `post_only`. Crossing pushes `state: "canceled"` with `cancelSource: "31"` (no `live`) and crossing amends return `51511` → `PostOnlyWouldCross`. Other immediate cancels (e.g. STP — self-trade prevention, `cancelSource: "32"`) map to `Expired` |
| **IOC** | `Ioc` → `ioc` (`Ioc` + `post_only` refused locally); unmatched IOC maps to `Expired`, not counted as submit rejection |
| **Modify** | In-place `batch-amend-orders` (`cxlOnFail: false`, `newPx`, `newSz` = total size incl. filled; at or below the filled size, the order ends as filled). Gateway `sCode: "0"` is not final; resolves on `orders` push by `reqId`: `amendResult: "0"` transitions parent → child, while `amendResult: "-1"` or non-zero `sCode` keeps parent resting (`BatchRolledBack`). Cancels targeting the child while in flight wait until resolution. Not [pipelined](../../concepts/order-management.md#pipelined-modifies) (`ModifyPipelining::None`) |
| **Price grid** | Multiples of `tickSz` (`InvalidPrice`, never rounded) |
| **Size grid** | Multiples of `lotSz * ctVal` and ≥ `minSz * ctVal` (`InvalidSize`); simulation reads the same limits via `recorded_size_rules` |

## Fills and Fees

- **Acceptance:** plain `limit` accepts on `batch-orders` reply (`sCode: "0"`) or first `orders` push (recording `ordId`). `post_only` and `ioc` wait for the `orders` push so crossing `post_only` orders reject cleanly without a spurious `Accepted`.
- **Fills:** from `orders` WS channel (and `GET /api/v5/trade/fills` on recovery), deduplicated by `tradeId`. While an amend is in flight, a fill reported at the old price is the parent's. `execType` `"M"` → `Passive`, `"T"` → `Aggressive`.
- **Fees:** negated from `fillFee` / `fee` (OKX reports paid fees as negative, rebates as positive). Spot buy fees charged in base currency (`fillFeeCcy == base`) convert via `-raw_fee * fill_price`. `maker_fee_bps` and `taker_fee_bps` are refused.

## Position and Margin

| | Spot (`BTC-USDT`) | Perpetual swap (`BTC-USDT-SWAP`) |
| --- | --- | --- |
| **Margin mode** | `cash` (`tdMode: "cash"`) | `cross` (`tdMode: "cross"`), `net_mode` only (`long_short_mode` hedge refused) |
| **Leverage** | Refused in config | Required (whole number ≥ 1, ≤ `lever`); set via `POST /api/v5/account/set-leverage` |
| **Starting position** | `GET /api/v5/account/balance` (`cashBal` of base) − `target_base_quantity` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) | `GET /api/v5/account/positions` (`pos * ctVal`; [Position At Startup](../../operations/live-strategies.md#position-at-startup)) |

## Startup and Shutdown

Startup, before any order:

1. Claims exclusive locks on hashed API key and OKX `uid` (`GET /api/v5/account/config`, refusing if `uid` is missing) before any account mutation.
2. Resolves `native_id` from `GET /api/v5/public/instruments`, checking `instrument` mapping and `tick_size` as a multiple of `tickSz`, and reads the `instIdCode` that WS order requests carry instead of `instId`.
3. Perps: verifies `leverage <= lever` and `posMode == "net_mode"`.
4. Lists all open orders (`GET /api/v5/trade/orders-pending`); any order on another instrument stops startup. Cancels own instrument in batches of 20 (`resting_at_startup`).
5. Perps: sets cross-margin leverage and reads starting position. Spot: reads starting base balance.
6. Opens private WS, sends `login`, subscribes to `orders` for the instrument.
7. Arms `POST /api/v5/trade/cancel-all-after` dead-man switch (`timeOut: "30"`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Batched `batch-cancel-orders` in chunks of 20 (OKX's `mass-cancel` is options-only) |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | `cancel-all-after` (`timeOut: "30"`), refreshed every 15 s (5 s timeout); disarmed (`timeOut: "0"`) only after a clean shutdown or successful fatal REST sweep |
| **Fatal / drop sweep** | Socket `batch-cancel-orders` (if connected) + REST `orders-pending` sweep; switch stays armed if REST sweep fails |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`50011`, `50013`, `51513`) | Backoff | `RejectReason::RateLimited` → strategy rate-limit backoff |
| **Lost or silent WS** | Recoverable | Rejects unsent queued commands as `NotSent`, reconnects with backoff, logs in and resubscribes, cancels via REST `cancel-batch-orders`, settles from `trade/order` + `trade/fills`, verifies position/balance, and re-arms `cancel-all-after` |
| **Ambiguous timeouts** (`50004`, `51149`) | Recoverable | Triggers reconnect recovery to reconcile order state over REST |
| **Failed dead-man switch refresh** | Recoverable | Treated as health failure: triggers reconnect recovery; fatal if `cancel-all-after` cannot be re-armed |
| **Liquidation, ADL, or delivery** (Auto-Deleveraging forced unwind or contract expiry settlement: `full_liquidation`, `partial_liquidation`, `adl`, `delivery`) | Fatal | Socket cancels + REST sweep (disarming switch only if sweep succeeds) and stop |
| **`orders` subscription ended by the connection limit** (`channel-conn-count-error`, 30 connections per sub-account) | Fatal | Socket cancels + REST sweep and stop |
| **Foreign instrument or unknown `clOrdId`** | Fatal | Socket cancels + REST sweep and stop |
| **Vanished acknowledged order or recovery timeout** | Fatal | Socket cancels + REST sweep and stop |
| **Balance or position mismatch** | Fatal | Socket cancels + REST sweep and stop |

## Timestamps

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Around WS text frame write (local/unsent requests timed via `UntimedRequests`) |
| `venue_ts` | OKX millisecond timestamps: `ts` on order/amend replies, `fillTime` on fills, `cTime` / `uTime` on `orders` updates; local refusals and untimed replies carry none |

## Configuration

Perpetual swap (`runtime.json`):

```json
{
  "strategy_id": "Strategy:okx_btc_perp",
  "venue": {
    "type": "Okx",
    "instrument": "OKX.BTCUSDTP",
    "native_id": "BTC-USDT-SWAP",
    "tick_size": 0.1,
    "leverage": 5,
    "network": "mainnet",
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

Spot (`runtime.json`):

```json
{
  "strategy_id": "Strategy:okx_btc_spot",
  "venue": {
    "type": "Okx",
    "instrument": "OKX.BTCUSDT",
    "native_id": "BTC-USDT",
    "tick_size": 0.1,
    "target_base_quantity": 0.05,
    "network": "mainnet",
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `native_id` | Yes | — | OKX `instId` (`BTC-USDT` spot, `BTC-USDT-SWAP` perp); must match `instrument` kind |
| `tick_size` | Yes | — | Whole multiple of `tickSz` |
| `leverage` | Perps | — | Whole number ≥ 1; refused on spot |
| `target_base_quantity` | Spot live | — | Base balance held when flat; refused on perps |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` (Demo Trading: `wspap.okx.com` + `x-simulated-trading: 1`) |
| `api_key_env` | No | `OKX_API_KEY` | Env var override in `--secrets-env` |
| `api_secret_env` | No | `OKX_API_SECRET` | Env var override in `--secrets-env` |
| `api_passphrase_env` | No | `OKX_API_PASSPHRASE` | Env var override in `--secrets-env` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; fee keys refused |

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/okx/`: `mod.rs` (market defs, URLs), `signing.rs` (RFC 2104 HMAC-SHA256 + Base64), `units.rs`, `orders.rs` (`replies.rs`, `settle.rs`), `live.rs` (`recovery.rs`), `order_entry_tests.rs` · runtime: `crates/runtime/src/okx.rs` |
| Capabilities (`OKX`) | `client_order_ids: true`, `modify: Supported`, `rejected_modify_keeps_parent: true`, `modify_pipelining: None`, `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: false` |
