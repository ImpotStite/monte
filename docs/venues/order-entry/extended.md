# Extended Order Entry

Live trading on Extended, an exchange that matches orders off-chain and settles trades
on Starknet. Monte trades its perpetuals and its spot markets. Orders go over REST, each
signed with the account's Starknet ("Stark") key in the format Extended requires
(SNIP-12). Placing or canceling an order costs no gas. Order updates and fills come back
on a private stream, Extended's account WebSocket.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`EXTENDED.BTCUSDCP`, `market_name: "BTC-USD"`) and spot (`EXTENDED.BTCUSDC`, `market_name: "BTCSPOT-USD"`) · RFQ (Request-for-Quote) markets refused |
| **Transport** | REST (`POST /api/v1/user/order`, `DELETE /api/v1/user/order`, `POST /api/v1/user/order/massCancel`) + account WS (`/stream.extended.exchange/v1/account`; `extended-oe` worker) |
| **Auth & gas** | `X-Api-Key` (`api_key_env`) + Stark private key (`private_key_env`, SNIP-12 Stark ECDSA) · no gas |
| **Order types** | Limit `Gtc` (sent as `GTT`, Good-Til-Time, with 1 h expiry), post-only (`postOnly: true`), `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (`externalId`, `monte-<start_ms>-<seq>`). Cancels and modifies name it |
| **Native modify** | Yes (`price_change_mode: modify`, sent as a new order with `cancelId`), one at a time. If the matching engine refuses it, the parent is canceled too |
| **Fills** | Account WS `TRADE` events (and REST `/api/v1/user/trades` during recovery) |
| **Fees** | Reported per trade (`fills_report_fees: true`; fee config keys refused). Each order also signs a maximum fee, from `GET /api/v1/user/fees` |
| **Position & margin** | Perps: `GET /api/v1/user/positions`, optional `leverage` set at startup · Spot: `spot/balances` − `target_base_quantity` |
| **Startup** | Verifies market, `tick_size`, `l2Key`/`l2Vault`; cancels own market via `massCancel`; resting orders on another market stop startup |
| **Shutdown** | One `massCancel` for the market if orders remain (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | Yes (`POST /api/v1/user/deadmanswitch`): `30` s countdown, refreshed every `10` s, and failed refreshes are retried. Cleared on graceful shutdown, left armed on fatal ([details](#dead-man-switch)) |
| **Reconnect & recovery** | Refuses new orders while reconnecting, then checks orders, missed trades and the perp position before trading again |
| **Market data** | [Extended Market Data](../market-data/extended.md) |

::: warning Watch out
- **A refused modify can leave you with no quote.** If Extended's matching engine refuses the new order, for example because a post-only order would cross (`POST_ONLY_FAILED`), it cancels the old order as well (`rejected_modify_keeps_parent: false`). A modify refused earlier, by a local check or in the REST reply, usually keeps the old order. See [Modifies](#modifies).
- **Give each strategy its own Extended sub-account.** Startup refuses to run if orders are open on any other market, and the wallet lock refuses a second strategy on the same API key, Stark key or vault (`l2Vault`, the account's ID on Starknet).
- **Trouble in any market stops the strategy.** A forced close or negative equity anywhere on the account cancels our orders in this market (`massCancel`) and stops trading, even if this market is fine. The events are `LIQUIDATION`, `DELEVERAGE`, `FORCE_CLOSE`, `ACCOUNT_LIQUIDATION` and `NEGATIVE_EQUITY`.
- **Quotes expire after 1 hour if nothing touches them.** Extended requires an expiry time on limit orders, at most 90 days ahead on mainnet and 28 days on the Sepolia testnet. Monte sends `Gtc` orders with a 1-hour expiry (`GTT`, Good-Til-Time).
- **Orders without post-only take about 100 ms longer:** in a live test, Extended took about 100 ms longer to book them than post-only orders, even when they could not fill. See [Request Order and Timing](#request-order-and-timing).
- **The request limit is per IP address:** all processes on a host share it. If you run several, set [`max_requests_per_minute`](#config-fields) on each so that they add up to no more than your limit.
- **Only part of live order entry has been tested live:** reconnects, the switch firing, post-only rejections, passive fills, and concurrent requests have not. See [Checked live](#implementation-notes).
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | Chosen before sending, and different on every run (`externalId`, `monte-<start_ms>-<seq>`, safe to put in a URL). Cancels name it: `DELETE /api/v1/user/order?externalId=<id>` |
| **Order types & TIF** | Limit `Gtc` -> `GTT` (Good-Til-Time, 1 h expiry) and `Ioc` -> `IOC`. `post_only` sets `postOnly: true`, and resting orders need not be post-only |
| **Post-only** | An order that would cross is refused (`POST_ONLY_FAILED`, reported as `PostOnlyWouldCross`). It counts toward the [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | Whatever does not fill is reported as `Expired`. That includes an IOC that finds nothing to trade with (`REJECTED` with `NO_LIQUIDITY`), which does not count as a rejected order |
| **Modify** | Sends a new signed order that names the old one (`POST /api/v1/user/order` with `cancelId: <parent_external_id>`). See [below](#modifies) |
| **Price grid** | Startup checks that `tick_size` is a positive integer multiple of `minPriceChange` (`price_tick`). An off-tick order is refused locally and never sent |
| **Size & notional limits** | Whole steps of `minOrderSizeChange` (`size_step`), at least `minOrderSize`, and worth at most `maxLimitOrderValue` when set. Checked before signing (`order_rules.rs` uses `units_per_step`, matching simulation) |
| **In-flight limit** | Up to 8 new orders and modifies, and 12 requests in total, can await a reply at once. Some requests wait for earlier ones. See [Request Order and Timing](#request-order-and-timing) |
| **Rate limits** | The worker refuses new orders and modifies before they reach Extended's limit ([Rate Limit](#rate-limit)). HTTP `429` (even with an empty body) and rate-limit error codes are also reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |

#### Modifies

A modify is a new signed order with its own `externalId`. Its `cancelId` tells
Extended which order to replace. Only one modify of an order can wait for an answer at a
time (`modify_pipelining: None`).

What a refusal does to the old order depends on where it happens:

| Refused by | Old order (parent) | New order (child) |
| --- | --- | --- |
| A local check, or the REST reply. The request never reached the matching engine | Stays on the book (`CancelRejected(BatchRolledBack)`) | `Rejected` |
| The same, but because the old order is already gone (`ReplacedOrderGone`) | Not on the book | `Rejected` |
| The matching engine, after REST answered `200 OK`. The refusal arrives on the account WS, for example `POST_ONLY_FAILED` | **Canceled** | Canceled |

#### Request Order and Timing

The worker sends requests that do not affect each other at the same time, instead of waiting for each reply. For example, moving a bid and an ask takes one round trip, not two. It keeps reading fills and order updates meanwhile.

Requests sent at the same time use separate connections, so they can arrive in any order. The worker therefore holds a request back until the reply to an earlier one when their order matters:

| Request | Waits for |
| --- | --- |
| Any request | Earlier requests for the same order. A modify counts for both the order it replaces and the new one |
| New order or modify | An earlier cancel or modify of our own order on the other side, if the new price would cross it. For example, with our ask at 102 moving to 105, a bid at 103 waits, but a bid at 101 does not |
| New order | All earlier cancels, so that cancelling an order and then placing another does not briefly leave both resting |
| Cancel-all | Every earlier request. Later requests wait for the cancel-all |

At most 8 new orders and modifies are in flight at once, and 12 requests in total, so cancels always have room. A cancel also goes ahead of orders still waiting to be sent, unless one of the rules above holds it back.

An account update can arrive before the reply to the request that caused it. Whichever comes first reports the outcome, and the other adds nothing. A fill can name only Extended's order ID, which the worker may first learn from the reply. It keeps such a fill until every order sent before it arrived has been answered, and stops the strategy if none owns it.

**Timing seen live (2026-12-30, BTC perp, from Tokyo).** Medians, from the start of the send:

| | Time |
| --- | --- |
| Reply to a request | about 9.5 ms |
| Extended's own time on a post-only order | 6.5 ms |
| Extended's own time on any other order | 106.5 ms |

Extended held every order without post-only for about 100 ms, including orders that could not fill. The test covered 100 orders over 22 seconds on one market, so other markets or times may differ. Extended's docs did not mention the delay. The reply comes back before the hold ends, so it does not show that such an order is on the book yet. We have not tested whether the old order keeps resting while a modify without post-only is held. If it does, a request that waited for the reply can still cross it.

#### Rate Limit

By default, Extended allows 1,000 requests per minute from one IP address. The worker counts the requests it sent in the last 60 s. Once 90% of the limit is used, it refuses new orders and modifies as `RateLimited`, without sending them, and the strategy backs off for 1, 2, 4, 8, then 16 s. If orders are still refused after that, the strategy stops, as it does when Extended itself keeps refusing. Going slightly over the budget only slows the strategy down, but using it all up in under about 30 s can stop it. A refused modify leaves the original order resting. The last 10% (at least 20 requests) is kept for cancels and dead-man switch refreshes, which the worker never refuses.

- **Set your limit:** it depends on the account's tier. Set `max_requests_per_minute` if yours is not 1,000.
- **Divide it between processes:** a process counts only its own requests, not those of other strategies, recorders, or tools on the same IP address. For example, for two strategies on one host with a limit of 1,000, set `500` on each.
- **What counts:** order requests, switch refreshes, and the reads at startup and during [recovery](#failures-and-recovery). Recovery polls quickly, so new orders can be refused for up to a minute after a long one. The count starts at zero after a restart. Periodic wallet balance reads are not counted.

## Fills and Fees

- **Account WebSocket (`/stream.extended.exchange/v1/account`):** delivers `ORDER` and `TRADE` events. It signs in with `X-Api-Key`, pings every 15 s, and counts as lost after 30 s of silence.
- **Acceptance:** a REST `200 OK` gives Extended's own number for the order (`orderId`). After that, `ORDER` updates (`NEW`, `PARTIALLY_FILLED`, `FILLED`, `CANCELLED`, `EXPIRED`, `REJECTED`) and `TRADE` fills say what happens to it.
- **Fills:** come from `TRADE` events, and from REST `/api/v1/user/trades` during recovery. A fill seen in both counts once, matched by trade ID. Each gives the price, the quantity (checked to be finite and positive), whether we took liquidity (`isTaker`: `Aggressive` or `Passive`), and the `fee` in quote units.
- **Order end:** what Monte reports for a `CANCELLED` order depends on why it ended:
  - `PostOnlyWouldCross` if it was never accepted and the reason is `POST_ONLY_FAILED`;
  - `CancelAccepted` only if we asked for the cancel (`cancel_requested`);
  - `Expired` otherwise.
- **Fees:** every fill reports its fee (`fills_report_fees: true`), so config refuses `maker_fee_bps` and `taker_fee_bps`.
- **Signed maximum fee:** settlement on Starknet needs each order to state the most it may be charged, which cannot be negative. Startup reads `GET /api/v1/user/fees` and signs orders with `max(maker, taker, 0)`, so a maker rebate (a negative fee) is signed as `0`.
- **Simulation default fees (Extended Tier 1):**

  | Market type | Maker / Taker bps | Notes |
  | --- | --- | --- |
  | Perpetual | `0.0` / `3.5` | RWA (Real-World Asset) perps are `1.5` bps taker on Extended (override via `fees_bps` if needed) |
  | Spot | `0.0` / `5.5` | Override via `fees_bps` in simulation spec for other fee tiers |

## Position and Margin

- **Perpetuals:** startup reads the account's position directly from `GET /api/v1/user/positions`. Optional `leverage` in config updates market leverage at startup via `PATCH /api/v1/user/leverage`.
- **Spot:** requires `target_base_quantity` in `runtime.json`, the amount of the base asset you hold when flat. The starting position is the spot base balance (`GET /api/v1/user/spot/balances`) minus that amount (see [Position At Startup](../../operations/live-strategies.md#position-at-startup)). Spot always trades at 1x.
- **Wallet balance telemetry:** perp reports `["USDC" ("deposited collateral"), instrument ("position")]`; spot reports `[base ("deposited"), "USDC" ("deposited")]`.
- **One account, one strategy:** the wallet lock covers the API key (by fingerprint) and the Stark public key before startup cancels anything, and the `l2Vault` ID once startup has finished. A strategy trading several venues cannot reuse one of these keys on another venue (`KeyUse::Unshared`).

## Startup and Shutdown

Startup, before any order:

1. Locks the API key and the Stark public key, so that no other strategy can use them.
2. Reads the market's rules (`GET /api/v1/info/markets`). Refuses RFQ markets, and checks that `tick_size` is a positive integer multiple of `price_tick`.
3. Reads the account (`GET /api/v1/user/account/info`) and checks that our Stark key belongs to it: the public key derived from the private key must match `l2Key`. Also reads `l2Vault`.
4. Reads the account's fee rates (`GET /api/v1/user/fees`) for the maximum fee signed into each order, `max(maker, taker, 0)`.
5. For perpetuals with `leverage` configured, calls `PATCH /api/v1/user/leverage`.
6. Lists open orders (`GET /api/v1/user/orders`). Any open order on another market stops startup. Cancels resting orders on this market (`POST /api/v1/user/order/massCancel`) and confirms they are gone.
7. Reads past trades (`GET /api/v1/user/trades`) and remembers their IDs (`seen_trade_ids`), so that a later reconnect does not mistake them for new fills. Then reads the starting [account position](../../operations/live-strategies.md#position-at-startup).
8. Opens the account WebSocket and arms the dead-man switch (`30` s countdown, refreshed every `10` s).
9. Locks the `l2Vault` ID.

If it cannot arm the switch, the strategy does not start. If a submit gets an answer that
does not say whether the order was placed, such as a server error, the worker
[finds out](#recovering-an-uncertain-order) before trading again.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Finishes the requests already queued or in flight, then cancels the market's orders if any remain (`POST /api/v1/user/order/massCancel`) and waits for them to end. Clears the dead-man switch only after confirming the account has no open orders |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | Cleared on graceful shutdown, left armed on fatal |
| **Fatal / drop sweep** | Tries to cancel the market's orders (`massCancel`). Leaves the dead-man switch armed as a backstop. If an order was in flight or had just been answered, sends a second `massCancel` 250 ms after the last reply, even if the first has not finished, because the order may reach the book after the first |

### Dead-man switch

The dead-man switch protects you if Monte or its connection dies: Extended cancels every order on the account when `30` s pass without a refresh.

- **Refresh:** every `10` s, alongside orders and account updates.
- **One failure is not fatal:** each attempt gets up to `4` s, and the next starts `1` s after a failure.
- **Stopping:** if no refresh sent in the last `25` s has succeeded, the worker cancels the market's orders and stops the strategy, `5` s before the switch could fire.
- **Startup and recovery are stricter:** the strategy does not start without a working switch. A failed refresh or re-arm while [recovering a connection](#recovering-from-a-disconnect) stops it at once, because its open orders are not yet known.

## Failures and Recovery

**Reject** in this table means that only that one request is refused. In every **Fatal**
row the worker tries to cancel the market's orders (best-effort `massCancel`), leaves the
dead-man switch armed, and stops.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Local tick / size / notional check failure** | Reject | Refused immediately, nothing sent (`InvalidPrice`, `InvalidSize`, `InvalidOrder`) |
| **Request budget used up** | Backoff | New orders and modifies are refused locally as `RateLimited`; cancels and switch refreshes still go out ([Rate Limit](#rate-limit)) |
| **Failed switch refresh while trading** | Retry, then fatal | Retried until `25` s after the last successful one was sent, then cancels and stops ([Dead-man switch](#dead-man-switch)) |
| **Definitive REST reject** (e.g. `POST_ONLY_FAILED`, `OrderNotLive`, `429`) | Reject / Backoff | Reported with its `RejectReason`; `429` makes the strategy back off. After a refused cancel, or a refused modify (`CancelRejected(BatchRolledBack)`), the order counts as resting again |
| **Uncertain submit or replacement** | Recoverable until the reconnect deadline | Looks for the order until its outcome is known, for at most 60 seconds. See [below](#recovering-an-uncertain-order) |
| **WS disconnect, 30 s silence, or ambiguous cancel transport error** | Recoverable | Refuses new orders while it reconnects and checks orders, trades and position. See [below](#recovering-from-a-disconnect) |
| **Reconnect or its REST reads still failing after `60` s** | Fatal | Cancels and stops |
| **Malformed `ORDER`/`TRADE` WS JSON or non-finite/non-positive trade values** | Fatal | Cancels and stops |
| **Unknown fill on strategy market** | Fatal | Cancels and stops |
| **Account liquidation, ADL, force-close, or negative equity (any market)**. In auto-deleveraging (ADL), the exchange closes some of our position to cover another trader's loss | Fatal | Cancels and stops. Checked before events from other markets are filtered out |
| **Post-reconnect perp position mismatch** | Fatal | Cancels and stops |

### Requests still in flight

Before either recovery below, the worker refuses requests it has not sent yet
(`Reconnecting`) and waits up to `10` s for the replies to those it has. One recovery can
then settle every uncertain order.

### Recovering from a disconnect

The worker refuses new orders until all of this is done. It retries failed reads.

1. Checks events already queued on the old account WebSocket, then opens a new one. It
   keeps watching the new one until recovery ends, including during the last
   dead-man switch refresh.
2. Reads open orders and order history (`open` + `history`) to learn Extended's IDs for
   our orders. It checks each of these for liquidation or negative equity before
   requesting more data.
3. Replays the trades it missed.
4. Settles each order. If one with a pending cancel (`PendingCancel`) is still open, the
   cancel is reported as refused (`CancelRejected`). One that is gone is reported as
   `CancelAccepted`, `Rejected` or `Expired`.
5. On perps, checks that the position matches the fills.

### Recovering an uncertain order

Sometimes a submit or modify gets no clear answer, so the order may or may not be on the
book. If an account update has already given the outcome, no recovery is needed. Otherwise
the worker polls until it knows:

- **What it reads:** each poll combines trades that arrived on the WebSocket with the
  latest REST page, counting each trade ID once. It looks for the order's external ID in
  open orders and history. A final report on the WebSocket can settle an order that REST
  does not show. History reports for our orders are kept even if they leave the REST page
  before their trades arrive.
- **When an order is settled:** the trades must add up to the highest `filledQty` that
  either source reported, including partial fills before a cancel. A `FILLED` order needs
  its full quantity. Differences smaller than half a size step count as rounding.
- **Dead-man switch:** refreshed throughout, because the order could still land after the
  original countdown.
- **Deadline:** 60 seconds, including REST reads, switch refreshes and the final re-arm.
  On timeout, the worker tries to cancel everything in the market and stops with the
  switch armed.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the signed REST request. `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the REST reply or account WebSocket `ORDER` / `TRADE` |
| `venue_ts` | An `ORDER` update's `updatedTime` or a `TRADE`'s `createdTime`. None for a REST refusal or local check |

## Configuration

```json
{
  "strategy_id": "Strategy:extended_btc",
  "venue": {
    "type": "Extended",
    "instrument": "EXTENDED.BTCUSDCP",
    "market_name": "BTC-USD",
    "tick_size": 1.0,
    "max_order_quantity": 0.5,
    "max_order_quote_notional": 50000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `EXTENDED.<ASSET>USDCP` for perps, `EXTENDED.<BASE>USDC` for spot |
| `market_name` | Yes | — | Extended native market name (`BTC-USD`, `BTCSPOT-USD`) |
| `tick_size` | Yes | — | Positive integer multiple of `minPriceChange` (`price_tick`) |
| `api_key_env` | No | `"EXTENDED_API_KEY"` | Env var holding the Extended `X-Api-Key` in `--secrets-env` |
| `private_key_env` | No | `"STRATEGY_PRIVATE_KEY"` | Env var holding the Stark private key hex in `--secrets-env` |
| `target_base_quantity` | Spot only | — | Required for spot live (`>= 0`); ignored on perps |
| `leverage` | No | *(account default)* | Positive integer (`>= 1`) for perps; spot always trades at 1x |
| `max_requests_per_minute` | No | `1000` | Extended's request limit for this process, at least `100`. The limit is per IP address, so divide it between processes on one host ([Rate Limit](#rate-limit)) |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` (Sepolia) |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys (`maker_fee_bps`, `taker_fee_bps`) refused |

### Secrets & environment

| Variable | Default env name | Purpose |
| --- | --- | --- |
| Extended API key | `EXTENDED_API_KEY` | `X-Api-Key` header for private REST and account WebSocket (override via `api_key_env`) |
| Stark private key | `STRATEGY_PRIVATE_KEY` | Hex Stark private key for SNIP-12 order signing; derived public key must match `l2Key` (override via `private_key_env`) |

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/extended/`: `mod.rs` (market defs), `signing.rs` (SNIP-12 Poseidon + RFC 6979 Stark ECDSA), `units.rs`, `orders.rs`, `rest.rs`, `live.rs`, `requests.rs` (which requests can go out together), `switch.rs`, `budget.rs`, `order_entry_tests.rs` · runtime wiring: `crates/runtime/src/extended.rs`, `order_rules.rs` |
| Capabilities (`EXTENDED`) | `client_order_ids: true`, `modify: Supported { rejected_modify_keeps_parent: false, modify_pipelining: None }`, `fills_report_fees: true`, `cancel_all: true` (`massCancel` scoped to market) |
| Tests | SNIP-12 BUY/SELL SDK vectors in `signing.rs`; fake HTTP+WS server lifecycle, reject, replace rollback, reconnect, fatal, and balance tests in `order_entry_tests.rs` |

::: details SNIP-12 signing and nonces
- **Domain:** `StarknetDomain { name: "Perpetuals", version: "v0", chain_id: "SN_MAIN" | "SN_SEPOLIA", revision: 1 }`.
- **Order hash:** SNIP-12 Poseidon hash over `l2Vault`, synthetic/collateral Stark asset IDs and resolutions, BUY and fee amounts rounded up (`ROUND_UP`), SELL amounts rounded down (`ROUND_DOWN`), and `settlement_expiration = ceil(expiry_ms / 1000) + 14 days`.
- **Signature:** deterministic RFC 6979 Stark ECDSA over `starknet-curve` (`=0.6.0`) and `starknet-types-core` (`=0.2.4`), verified byte-for-byte against `x10xchange/python_sdk` BUY and SELL test vectors.
- **Order nonces:** monotonically incremented per order from a millisecond-seeded counter.
:::

::: details Checked live (as of 2026-12-30)
**Market data (2026-12-11):** public market lookup (`GET /api/v1/info/markets`) and WebSocket streams (`orderbooks`, `orderbooks?depth=1`, `publicTrades`) on `BTC-USD` and `BTCSPOT-USD`.

**Order entry (2026-12-30):** a supervised test on the BTC perpetual at minimum size, sending one order at a time. These worked: signing, post-only submit, modify, cancel, IOC (immediate-or-cancel) fills, fees, and shutdown.

**Not yet tested live:**
- Reconnecting and recovering orders
- The dead-man switch firing
- A post-only order rejected because it would cross
- Passive fills
- Sending requests at the same time, and the ordering rules, request budget, and switch retries that came with it

These are covered by tests against a fake server (`crates/venues/src/extended/order_entry_tests.rs`). Signatures are also checked against `x10xchange/python_sdk` test vectors.
:::
