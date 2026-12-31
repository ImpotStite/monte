# Travix Order Entry

Live trading on Travix, an exchange for perpetuals that matches orders off-chain. Monte
signs in by signing a message with an EVM wallet (EIP-191) and gets back a temporary
login token (a JWT). It sends that token with every order and cancel, over REST. Order
and position updates come back on a private WebSocket (`v1_orders`, `v1_positions`), but
the details of each fill have to be read over REST.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`TRAVIX.MONUSDCP`, `MON-USDC`) |
| **Transport** | REST (`/api/v1/order`) + private WS (`v1_orders`, `v1_positions`; `travix-oe` worker) |
| **Auth & gas** | EIP-191 `personal_sign` (`private_key_env`) → Bearer JWT · no gas |
| **Order types** | Limit `GTC` (`1`), `IOC` (`2`), `Post-Only` (`4`) (`post_only` not required) |
| **Client order IDs** | Not for cancels (`client_order_ids: false`): they need Travix's `order_id`, so there are no pre-ack cancels |
| **Native modify** | No (`price_change_mode: modify` refused at startup) |
| **Fills** | A `v1_orders` WS update prompts a read of `GET /api/v1/order/trades` |
| **Fees** | Reported per trade (`fills_report_fees: true`; fee config keys refused; simulation requires explicit `fees_bps`) |
| **Position & margin** | `cross` (`2`, default) or `isolated` (`1`), optional `leverage`; starting position from `GET /api/v1/position` |
| **Startup** | Cancels own market; resting orders on another market stop startup |
| **Shutdown** | Per-order REST `DELETE` + open-orders sweep (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Signs in again, reconnects the WS, then checks `order`, `order/history`, `order/trades`, and `position` before trading again |
| **Market data** | [Travix Market Data](../market-data/travix.md) |

::: warning Watch out
- **Live order entry has not been run with a funded account.** It has only been tested against a fake Travix REST and WS server.
- **Fills reach the strategy late, by one REST round trip.** The `v1_orders` WebSocket does not carry fees or fill details. Each fill update makes Monte read `GET /api/v1/order/trades` before it reports the fill and updates the position. Orders keep going out during that read, so a strategy can briefly quote on its old position.
- **Set fees yourself in simulation.** Travix has not published a fee schedule, so there is no default (`default_fee_bps` is `None`) and you must give explicit `fees_bps`. Live fills read exact fees from `GET /api/v1/order/trades`.
- **A new order cannot be canceled until Travix acknowledges it, and orders cannot be modified.** Monte holds a cancel until `Accepted` brings the `venue_order_id` (`client_order_ids: false`). `price_change_mode: modify` is refused.
- **Use one wallet per strategy.** The wallet lock covers the wallet address, and open orders on another contract pair stop startup.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | `POST /api/v1/order`. See [Submit fields](#submit-fields) |
| **GTC** | `time_in_force: 1` |
| **IOC** | `time_in_force: 2` |
| **Post-only** | `time_in_force: 4`. An order that would cross is refused (`PostOnlyWouldCross`) |
| **Cancellation** | `DELETE /api/v1/order/{order_id}?contract_pair_id={pair_id}`. Monte waits for the `venue_order_id` first (`client_order_ids: false`); a direct cancel of an unacked order fails locally with `InvalidOrder` |
| **In-flight limit** | Up to `max_requests_in_flight` submits (default 16) and, separately, as many cancels can await a reply at once. See [Requests in flight](#requests-in-flight) |
| **Modify** | Refused at startup (`price_change_mode: modify`) |
| **Local checks** | Price, size and value are checked before sending. See [Local checks](#local-checks) |
| **Reject mapping** | Travix's errors become Monte reject reasons. See [Rejects](#rejects) |

#### Requests in flight

The worker sends the next request without waiting for the last reply:

- **Separate limits:** submits and cancels each have their own limit, so a stuck submit
  never delays a cancel. Requests over the limit wait their turn.
- **Not a rate limit:** when replies are fast, Monte can still send many requests per second.
- **No fixed order:** a cancel and a submit sent together can arrive in either order. With
  `cancel_and_submit`, the old and new orders can briefly rest at the same time.

#### Submit fields

| Field | Value |
| --- | --- |
| `pair_name` | The contract pair |
| `side` | `1` buy, `2` sell |
| `is_market` | `false` |
| `price` / `quantity` | Decimals |
| `lever` | Leverage |
| `margin_type` | `1` isolated, `2` cross |
| `time_in_force` | `1`, `2` or `4`, as above |
| `idempotency_key`, `client_order_id` | Our ID for the order |

#### Local checks

Startup checks that `tick_size` is an integer multiple of `price_tick`. After that, an
order that breaks a limit is refused before it is sent:

| Limit | Reject |
| --- | --- |
| Price on the tick | `InvalidPrice` |
| Quantity on `quantity_step` and within `[min_quantity, max_quantity]` | `InvalidSize` |
| Value (price × quantity) not `< min_notional` | `BelowMinimumValue` |

#### Rejects

| Travix's answer | Reported as |
| --- | --- |
| HTTP 429 / rate-limit | `RateLimited` |
| Post-only order would cross | `PostOnlyWouldCross` |
| Cancel of an order that already filled / is not live | `OrderAlreadyFilled` / `OrderNotLive` |
| Price, size or notional | The same reasons as the local checks |
| Insufficient margin, or anything else | `VenueError` |

## Fills and Fees

- **Acceptance:** an order counts as accepted when `POST /api/v1/order` is answered, or earlier if a `v1_orders` WS update arrives first.
- **Fills & exact fees:** when `v1_orders` shows a partial or full fill, Monte reads `GET /api/v1/order/trades`. It reports each fill with its trade ID, price, quantity, Travix's timestamp, and the exact net fee (`actual_fee - actual_rebate`, or `fee_balance_delta`).
- **Late trades:** the trade list can lag behind `v1_orders`. The worker reads it again after 50 ms, then less often, and keeps trading meanwhile. If reported fills are still missing after 2 seconds, or one read takes that long, it reconnects and recovers.
- **Fills before the ack:** a trade can be listed before Travix answers the submit that caused it. The worker holds the trade, without reconnecting, until every submit that could have caused it is answered. If none did, the trade is on an unknown order and the strategy stops.
- **Trade IDs:** Travix names each trade by `match_id`, which becomes the fill's `fill_id`. Monte also accepts `trade_id`, `tradeId`, and `id`.
  - It recognizes a trade it has already handled by order ID and trade ID together, because two of our own orders that trade with each other could share one `match_id`.
  - A trade with no usable ID stops the strategy, or refuses startup, since it could be counted twice or missed.
- **Linking a trade to its order:** trades carry `order_id` but no client order ID, so `order_id` is the only link. Open orders, history, and `v1_orders` updates carry both IDs, so they can identify an order whose submit response was lost.
- **Order end:** during recovery, an order is settled by a complete fill, or by a final report that gives the total quantity filled, once all its fills are accounted for. A cancel we did not ask for is reported as `Expired`.
- **No fee overrides:** `maker_fee_bps` and `taker_fee_bps` are refused live (`fills_report_fees: true`).

## Position and Margin

- **Margin mode (`margin_type`):** what you can lose if the position is liquidated (closed by the exchange because it ran short of margin).
  - Cross (`2`, the default): the entire account collateral backs the position.
  - Isolated (`1`): only the margin set aside for that position is at risk. In return, the position is liquidated after a smaller price move.
- **Leverage:** optional `leverage`, at most `max_leverage`. It defaults to the contract's `default_leverage`.
- **Starting position:** read from `GET /api/v1/position` (long positive, short negative); see [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Wallet telemetry:** polls collateral (`GET /api/v1/account/balance`) and open position (`GET /api/v1/position`).

## Startup and Shutdown

Startup, before any order:

1. Looks up the contract pair (`GET /api/v1/contract/pairs` and `GET /api/v1/contract/pairs/{id}`). Checks `instrument`, `tick_size`, and `leverage <= max_leverage`.
2. Signs in with the wallet: asks for a one-time value (`POST /api/v1/auth/nonce`), signs it (EIP-191 `personal_sign`), and exchanges it for a token (`POST /api/v1/auth/connect`).
3. Reads open orders (`GET /api/v1/order`). Refuses to start if any rests on another pair, and cancels all resting orders on the configured market.
4. Reads the starting position (`GET /api/v1/position`). Then reads existing trades (`GET /api/v1/order/trades`), so they are not reported as new fills.
5. Connects the private WS and signs in (`{"type":"auth","token":"<jwt>"}`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels all active orders by `order_id` over REST, then runs a final `GET /api/v1/order` sweep |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Same per-order REST cancel + open-orders sweep before exiting |

## Failures and Recovery

In every **Fatal** row, the worker cancels each order over REST, sweeps any still open, and
stops.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **HTTP 429 / rate limit** | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **Uncertain submission, including HTTP 5xx** | Recoverable until the settlement deadline | Reconnects and looks for the order for up to 30 seconds. If it stays unresolved, sweeps open orders and stops. See [below](#a-submission-with-no-clear-answer) |
| **WS disconnect or auth expiry** | Recoverable | Signs in again, reconnects, and checks orders, fills and position. See [below](#recovering-from-a-disconnect) |
| **Unknown order or fill** | Fatal | Cancels and stops |
| **Reversed trade** (any `channel_data` message on `v1_trade_reverted`) | Fatal | Cancels and stops. The message format is not known, so Monte cannot correct the position. Check the position on Travix before restarting |
| **Liquidation** (`position_liquidated` on `v1_positions`) | Fatal | Cancels and stops |
| **Post-reconnect position drift** | Recoverable until the settlement deadline | Repeats the checks. If the mismatch persists, attempts cancellation and stops |

### Requests still in flight

Before recovering or stopping, the worker waits for the answer to each request already
sent, which can take up to the 15-second HTTP timeout. Otherwise an order could reach the
book after the worker had checked for open orders. Requests that are queued but not sent
are refused with `Reconnecting`.

When stopping, the worker cancels the orders it knows of first, waits, then sweeps again.

### Recovering from a disconnect

Recovery also starts when a submit is refused with HTTP 401 or an explicit authentication
error. That submit is rejected as `Reconnecting`. The worker keeps orders that it confirms
are still resting. It:

1. Signs in with the wallet again and reconnects the private WS.
2. Reads open orders (`GET /api/v1/order`) and recent trades (`GET /api/v1/order/trades`),
   and applies private updates that queued up, including confirmed cancels.
3. Reads order history (`GET /api/v1/order/history`) if an order has disappeared and its
   identity or final status is still needed. Trades and updates that it can already match
   to an order are applied before it waits for history.
4. Checks that the position (`GET /api/v1/position`) matches the expected fills.
5. Lets the strategy retry cancels that were pending on orders still open.

Steps 2 to 5 must finish within 30 seconds of the private WebSocket reconnecting.

What can hold recovery up:

- **A settled order still appears open:** the worker waits for the snapshot to catch up,
  within the deadline. An unknown open order still stops recovery.
- **The WebSocket reports fills that are not in the trade feed yet:** the worker waits for
  those trades, even after a cancel and even when the net position matches.
- **An empty book and a matching position are not enough.** A missed buy and a missed sell
  could cancel out.
- **A cancel whose reply was lost** stays unresolved until Travix confirms how the order
  ended, or a fresh read shows it still resting.
- **A trade whose order ID is not known yet** is kept across reconnects. Trading does not
  resume until it is matched to an order. Final reports without a client ID are also kept
  until their venue order ID can be matched.
- **Missing evidence:** each pass requests at most 100 recent trades and 100 recent history
  records. If what the worker needs is older than that, and the private stream cannot supply
  it, settlement can time out. The worker then tries to cancel outstanding orders and stops.

What ends an order:

- A full fill can settle an order on its own.
- History also lists orders that are still open. A history row ends an order only if its
  status is filled or canceled.
- During live trading, a cancel that arrives without the final filled quantity starts
  recovery immediately. The worker waits for outstanding fills before reporting that
  cancel. If history supplies the missing quantity, the cancel keeps the venue timestamp of
  the original private update.

### A submission with no clear answer

If a submit times out or returns HTTP 5xx, the order may or may not be on the book:

- **What the worker does:** it keeps the client order ID, even if a snapshot shows no
  orders. It polls open orders and trades, and replays queued private WebSocket updates.
- **Fills wait for a link.** Live trades carry no client order ID. A fill is held until an
  open order, history record, or private update links its venue order ID to the submission.
- **A partial fill does not settle it.** The remainder stays unresolved until confirmed
  open, fully filled or canceled.
- **Deadline:** 30 seconds from when the private WebSocket reconnects, covering polls, reads
  in progress, retries and the position check. On timeout, the worker sweeps open orders and
  stops.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the REST request. `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the REST reply, `v1_orders` update, or `GET /api/v1/order/trades` result |
| `venue_ts` | A trade's `created_at` or an order's `updated_at`. None for a local refusal or REST error reply |

## Configuration

```json
{
  "venue": {
    "type": "Travix",
    "network": "mainnet",
    "pair_name": "MON-USDC",
    "instrument": "TRAVIX.MONUSDCP",
    "tick_size": 0.00001,
    "private_key_env": "TRAVIX_PRIVATE_KEY",
    "leverage": 5,
    "margin_type": 2,
    "shutdown_grace_secs": 10
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `pair_name` | Yes | — | Travix contract pair symbol (e.g. `"MON-USDC"`, `"BTC-USDC"`) |
| `tick_size` | Yes | — | Integer multiple of market `price_tick` |
| `network` | No | `"mainnet"` | `"mainnet"` (`beta.perp.travix.finance`) or `"staging"` (`perp.travix.so`) |
| `rest_url` | No | By `network` | Optional REST base URL override |
| `websocket_url` | No | By `network` | Optional WebSocket URL override |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding hex EVM private key |
| `leverage` | No | Market `default_leverage`, or `5` if it has none | Positive integer ≤ `max_leverage` |
| `margin_type` | No | `2` | `2` (cross) or `1` (isolated) |
| `max_requests_in_flight` | No | `16` | Most submits, and separately cancels, awaiting a reply at once. Set it to at least the number of orders a full reprice sends, or part of the reprice waits |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; `maker_fee_bps` / `taker_fee_bps` refused |

## Implementation Notes

| Component | Path |
| --- | --- |
| Worker (`travix-oe`) | `crates/venues/src/travix/live.rs` |
| EIP-191 login signing | `crates/venues/src/travix/signing.rs` |
| Order state | `crates/venues/src/travix/orders.rs` |
| Recovery adapter | `crates/venues/src/travix/orders/recovery.rs` |
| Requests in flight | `crates/venues/src/travix/requests.rs` |
| REST client & reject mapping | `crates/venues/src/travix/rest.rs` |
| Unit validation & formatting | `crates/venues/src/travix/units.rs` |
| Runtime wiring | `crates/runtime/src/travix.rs` |
| Tests | `crates/venues/src/travix/order_entry_tests.rs` (in-process fake REST + WS server; live funded-account order entry not yet run) |
