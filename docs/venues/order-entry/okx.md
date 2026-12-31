# OKX Order Entry

Live trading on OKX, in two markets: Spot, and linear perpetual swaps (OKX's name for
perpetuals), settled in the quote currency. Spot trades with cash only (`cash` mode).
Swaps use `cross` margin, where positions share the account's balance. Orders go over
OKX's v5 private WebSocket. Order updates and fills come back on it, on a channel called
`orders`.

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
| **Reconnect & recovery** | Reconnects, cancels our orders, checks orders, fills and position or balance, and re-arms the dead-man switch before trading again. See [below](#recovering-from-a-disconnect) |
| **Market data** | [OKX Market Data](../market-data/okx.md) |

::: warning Watch out
- **Set swap sizes in base units, not contracts.** OKX counts swap sizes in contracts, each worth a fixed amount of the base asset (`ctVal`). Monte converts both ways, so configs, fills and positions are all in base units, as in OKX market data. For example, with `ctVal = 0.01 BTC/contract`, a `0.05 BTC` order is sent as `5` contracts.
- **Perps accounts must be in `net_mode`,** where each instrument has a single position. Hedge mode (`long_short_mode`), which holds a long and a short at once, stops startup.
- **If the dead-man switch cannot be refreshed, trading pauses.** A failed `cancel-all-after` refresh cancels open orders and starts recovery. If the switch cannot be armed again after recovery, the strategy stops.
- **Give each strategy its own sub-account and API key.** Startup locks both the API key (by its hash) and the account (OKX `uid`), and refuses to start if any order rests on another instrument.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | Chosen before sending (`clOrdId`, 29 alphanumeric characters: `o` + 16 hex session-start + 12 hex seq). Cancels and amends name it |
| **Pre-ack cancels** | A cancel made before the order is sent drops it locally, and nothing is sent. One that reaches OKX before its order is refused as not found (`51400`), and is sent again once when the order is acknowledged |
| **Batching** | Up to **20** orders per WS message, cancels first, then amends, then new orders (`batch-cancel-orders`, `batch-amend-orders`, `batch-orders`) |
| **In-flight limit** | Up to **64** messages await replies at once |
| **GTC** | `Gtc` + `post_only: false` → `limit` (market orders refused locally) |
| **Post-only** | `Gtc` + `post_only: true` → `post_only`. One that would cross is rejected (`PostOnlyWouldCross`). See [below](#post-only) |
| **IOC** | `Ioc` → `ioc` (`Ioc` + `post_only` refused locally). One that finds nothing to trade with is `Expired`, and does not count as a submit rejection |
| **Modify** | Changes the order in place (`batch-amend-orders`). If OKX refuses, the old order keeps resting. See [below](#modifies) |
| **Price grid** | Multiples of `tickSz`. Any other price is refused before sending, never rounded (`InvalidPrice`) |
| **Size grid** | Multiples of `lotSz * ctVal` and ≥ `minSz * ctVal`, else refused before sending (`InvalidSize`). Simulation reads the same limits (`recorded_size_rules`) |

### Post-only

- **A new order that would cross:** OKX reports it canceled on the `orders` channel (`state: "canceled"`, `cancelSource: "31"`), without ever reporting it `live`.
- **An amend that would cross:** OKX refuses it (`51511`).
- **An order canceled at once for another reason** is `Expired`, not rejected. One example is self-trade prevention (STP, `cancelSource: "32"`), which stops an account trading with itself.

### Modifies

OKX calls a modify an amend. Monte asks it to keep the old order if the amend fails
(`cxlOnFail: false`).

- **Size:** OKX expects the order's *total* size, including what has already filled (`newSz`). If the new total is at or below the filled size, the order ends as filled.
- **OKX's first reply is not final.** `sCode: "0"` only says that it received the request. The outcome comes on the `orders` channel, matched by `reqId`:
  - `amendResult: "0"`: the new order (`newPx`, `newSz`) takes over from the old one.
  - `amendResult: "-1"`, or a reply with a non-zero `sCode`: the old order keeps resting (`BatchRolledBack`).
- **A cancel of the new order** waits until the outcome is known.
- **One at a time:** a second amend cannot be sent before the first is answered. It is not [pipelined](../../concepts/order-management.md#pipelined-modifies) (`ModifyPipelining::None`).

## Fills and Fees

- **Acceptance:** a plain `limit` order is accepted on the `batch-orders` reply (`sCode: "0"`) or the first `orders` push, whichever comes first, which also gives OKX's ID (`ordId`). `post_only` and `ioc` orders wait for the `orders` push. A `post_only` order that would cross is then rejected without first being reported as `Accepted`.
- **Fills:** from the `orders` WS channel, and also `GET /api/v5/trade/fills` on recovery. A fill seen in both counts once, matched by `tradeId`. `execType` `"M"` means our order was resting (`Passive`); `"T"` means it took liquidity (`Aggressive`).
- **Fills during an amend:** a fill whose report still shows the old order's price and size belongs to the old order.
- **Fees:** OKX reports a paid fee as negative and a rebate as positive (`fillFee` / `fee`), so Monte flips the sign.
  - Spot buy fees are charged in the base currency (`fillFeeCcy == base`) and converted at the fill price (`-raw_fee * fill_price`).
  - A fee in any currency other than base or quote stops the strategy.
  - `maker_fee_bps` and `taker_fee_bps` are refused.

## Position and Margin

| | Spot (`BTC-USDT`) | Perpetual swap (`BTC-USDT-SWAP`) |
| --- | --- | --- |
| **Margin mode** | `cash` (`tdMode: "cash"`) | `cross` (`tdMode: "cross"`), `net_mode` only (`long_short_mode` hedge refused) |
| **Leverage** | Refused in config | Required (whole number ≥ 1, ≤ OKX's maximum, `lever`); set via `POST /api/v5/account/set-leverage` |
| **Starting position** | `GET /api/v5/account/balance` (`cashBal` of base) − `target_base_quantity` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) | `GET /api/v5/account/positions` (`pos * ctVal`; [Position At Startup](../../operations/live-strategies.md#position-at-startup)) |

## Startup and Shutdown

Startup, before any order:

1. Locks the API key (by its hash) and the account (OKX `uid`, from `GET /api/v5/account/config`), before changing anything on the account. Refuses to start if `uid` is missing.
2. Looks up `native_id` (`GET /api/v5/public/instruments`). Checks that it matches `instrument` and that `tick_size` is a multiple of `tickSz`. Reads the `instIdCode` that WS order requests carry instead of `instId`.
3. Perps: verifies `leverage <= lever` and `posMode == "net_mode"`.
4. Lists all open orders (`GET /api/v5/trade/orders-pending`). Any order on another instrument stops startup. Cancels own instrument in batches of 20 (`resting_at_startup`).
5. Perps: sets cross-margin leverage and reads starting position. Spot: reads starting base balance.
6. Opens private WS, sends `login`, subscribes to `orders` for the instrument.
7. Arms the dead-man switch (`POST /api/v5/trade/cancel-all-after`, `timeOut: "30"`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels in chunks of 20 (`batch-cancel-orders`). OKX's cancel-all (`mass-cancel`) is for options only |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | `cancel-all-after` (`timeOut: "30"`), refreshed every 15 s (5 s timeout). Disarmed (`timeOut: "0"`) only after a clean shutdown or successful fatal REST sweep |
| **Fatal / drop sweep** | Cancels over the socket if connected (`batch-cancel-orders`), then sweeps over REST (`orders-pending`). The switch stays armed if the REST sweep fails |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`50011`, `50013`, `51513`) | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **Lost or silent WS** | Recoverable | Reconnects, cancels our orders, and checks orders, fills and position. See [below](#recovering-from-a-disconnect) |
| **Timeout with an unknown outcome** (`50004`, `51149`) on a new order or amend | Recoverable | The request may or may not have run, so Monte reconnects and recovers. On a cancel, the cancel is rejected (`NotSent`) instead |
| **Failed dead-man switch refresh** | Recoverable | Reconnects and recovers. Fatal if `cancel-all-after` cannot be re-armed |
| **Forced close or delivery.** See [below](#forced-closes) | Fatal | Cancels over the socket and sweeps over REST, then stops. The switch is disarmed only if the sweep succeeds |
| **`orders` subscription ended by the connection limit** (`channel-conn-count-error`, 30 connections per sub-account) | Fatal | Cancels over the socket and sweeps over REST, then stops |
| **Foreign instrument or unknown `clOrdId`** | Fatal | Cancels over the socket and sweeps over REST, then stops |
| **Vanished acknowledged order or recovery timeout** | Fatal | Cancels over the socket and sweeps over REST, then stops |
| **Balance or position mismatch** | Fatal | Cancels over the socket and sweeps over REST, then stops |

### Recovering from a disconnect

1. Rejects requests that were never sent (`NotSent`).
2. Reconnects, waiting longer between tries, then logs in and resubscribes.
3. Cancels our orders over REST (`cancel-batch-orders`).
4. Settles each order from `trade/order` and `trade/fills`.
5. Checks that the position or balance matches the fills.
6. Re-arms the dead-man switch (`cancel-all-after`).

### Forced closes

OKX can close a position without us asking. Any of these stops the strategy:

- **Liquidation:** we ran out of margin (`full_liquidation`, `partial_liquidation`).
- **Auto-deleveraging (ADL):** another trader ran out of margin, and OKX used our position to cover it (`adl`).
- **Delivery:** a contract expired and was settled (`delivery`).

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the batch to the private WebSocket |
| `answer_observed_ts` | When the worker had the reply or `orders` push |
| `venue_ts` | OKX milliseconds: `ts` on order and amend replies, `fillTime` on fills, `cTime` / `uTime` on `orders` updates. A reply without a per-order `ts` uses its `outTime` or `inTime`, which are in microseconds. None for a local refusal or untimed reply |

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
