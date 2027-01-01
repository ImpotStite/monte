# Kalshi Order Entry

Live trading on Kalshi, an exchange with two kinds of market. An event market trades
contracts on a yes-or-no question, and a YES contract pays $1 if the answer is yes and
$0 if not. Kalshi also lists perpetuals, which it calls Margin markets. Orders go over
REST, each request signed with an Ed25519 or RSA key. Fills and order updates come back
on a private stream, the User WebSocket (`fill` and `user_orders`). The two kinds of
market use separate endpoints.

| | |
| --- | --- |
| **Products & IDs** | Binary events (`KALSHI.<TICKER>`, e.g. `KALSHI.KXBTC-26DEC31-T100000`) and perpetuals (`KALSHI.PERP.<BASE><QUOTE>P`, e.g. `KALSHI.PERP.BTCUSDP`, `KALSHI.PERP.EURUSDP`, `KALSHI.PERP.BRENTUSDP`) |
| **Transport** | REST V2/Margin for orders + User WS (`wss://user-ws.kalshi.com/trade-api/ws/v2`, `wss://margin-user-ws.kalshi.com/trade-api/ws/v2/margin`; `kalshi-oe` worker) |
| **Auth & gas** | Ed25519 (PKCS#8) or RSA-PSS SHA-256 (PKCS#1 / PKCS#8) via `KALSHI_API_KEY_ID` + `KALSHI_PRIVATE_KEY_PEM`, optional `subaccount` · no gas |
| **Order types** | `LIMIT GTC` (`good_till_canceled`), `LIMIT IOC` (`immediate_or_cancel`), `post_only: true` (`GTC` only). Perp orders always send `reduce_only: false` |
| **Client order IDs** | Not for cancels (`client_order_ids: false`): cancels and amends need Kalshi's own `order_id`, so there are no pre-ack cancels. Monte still sends a `client_order_id`, to avoid duplicates and to find orders in recovery |
| **Native modify** | Yes (`POST .../orders/{id}/amend`), one at a time. A refused modify leaves the parent resting (`rejected_modify_keeps_parent: true`) |
| **Fills** | `fill` channel on the User WS, plus `GET .../fills` in recovery; matched by `trade_id` |
| **Fees** | Reported per fill (`fills_report_fees: true`, from `fee_cost` or Perp REST `fees`). Simulation has no default fee |
| **Position & margin** | Position: `GET /portfolio/positions` (event) or `GET /margin/positions` (perp), at startup and after a reconnect · USD cash: `GET .../balance` |
| **Startup** | Checks instrument, status and tick grid; cancels resting orders on its own ticker. Orders on another ticker stop startup |
| **Shutdown** | One `DELETE .../orders/{id}` per order (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None. `cancel_order_on_pause: true` (default) cancels resting orders if the market pauses, not if Monte crashes |
| **Reconnect & recovery** | Reconnects the User WS, then checks `GET .../fills`, `GET .../orders` and `GET .../positions` before trading again |
| **Market data** | [Kalshi Market Data](../market-data/kalshi.md) |

::: warning Watch out
- **Run one strategy per account or subaccount.** The wallet lock covers only the API key, so it cannot stop two strategies that use different keys for one account.
- **On events, everything is in terms of YES.** `Buy` bids for YES contracts and `Sell` offers them. A negative position means short YES, which is the same as long NO. The position Monte shows is the signed YES holding minus `target_base_quantity`.
- **Shutdown cancels orders one by one.** Kalshi's cancel-all requests (`DELETE /portfolio/events/orders` and `DELETE /margin/orders`) cannot be limited to one ticker. They would cancel orders across the whole account or subaccount, so Monte never uses them (`cancel_all: false`).
- **Do not use Kalshi's old order endpoints.** Writes to `/portfolio/orders` now fail with `410 Gone`:
  - event orders go to `/trade-api/v2/portfolio/events/orders`, with `side: "bid" | "ask"` on a single YES book. Amounts are dollar strings: `price` has up to 4 decimals and `count` up to 2;
  - perp orders go to `/trade-api/v2/margin/orders`.
- **Perp order entry and disconnect recovery have only been tested against a simulated exchange.** Live tests covered placing, amending and canceling event orders, and six one-contract round trips. In five round trips through the Rust order tracker, all ten fills matched REST with no duplicates.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Submission** | `POST /trade-api/v2/portfolio/events/orders` (event) or `POST /trade-api/v2/margin/orders` (perp). See [Submit fields](#submit-fields) |
| **Post-only** | `post_only: true` with `good_till_canceled`. An order that would cross is refused (`PostOnlyWouldCross`) |
| **GTC / IOC** | `good_till_canceled` or `immediate_or_cancel` |
| **Cancellation** | `DELETE /trade-api/v2/portfolio/events/orders/{order_id}` (event) or `DELETE /trade-api/v2/margin/orders/{order_id}` (perp) |
| **Modify (Amend)** | `POST .../orders/{order_id}/amend`. The `order_id` can change. If Kalshi refuses, the parent stays on the book. See [Amends](#amends) |
| **Local checks** | Order type, price and size are checked before sending. See [Local checks](#local-checks) |
| **Reject mapping** | Kalshi's error codes become Monte reject reasons. See [Rejects](#rejects) |

#### Submit fields

Each new order sends `ticker`, `side` (`"bid"` / `"ask"`), `price` and `count` as
fixed-point strings, `time_in_force`, `post_only`, `self_trade_prevention_type` (what
happens if our order would trade with another of ours), `cancel_order_on_pause`, an
optional `subaccount`, and a unique `client_order_id`.

#### Amends

An amend sends the new `price`, the new total `count`, the old `client_order_id` and the
new one (`updated_client_order_id`). The total includes what has already filled: to leave
3 resting on an order that has filled 2, Monte sends 5. When Kalshi accepts, the order's
`order_id` can change, and Monte tracks the one in the reply.

#### Local checks

An order that breaks one of these is refused before it is sent:

| Check | Reject |
| --- | --- |
| GTC requires `OrderType::Limit`. IOC accepts `OrderType::Limit` or `OrderType::Ioc`. `post_only` requires GTC | `InvalidOrder` |
| Price is on the grid. Events have tick sizes that vary by price range (`price_ranges`); perps have one `tick_size` | `InvalidPrice` |
| Size is a whole number of contracts, unless the market allows fractions, and at least `min_order_size` | `InvalidSize` |

#### Rejects

| Kalshi's answer | Reported as |
| --- | --- |
| `429` / `too_many_requests` | `RateLimited` |
| `pre_open_cross`, or `invalid_order` that mentions post-only or a cross | `PostOnlyWouldCross` |
| `invalid_price`, or `invalid_order` with price details | `InvalidPrice` |
| `invalid_order_size` / `invalid_amend_quantity_for_order`, or `invalid_order` with count or size details | `InvalidSize` |
| `not_found`, or another `404` not listed here | `OrderNotLive` |
| `too_many_open_orders` | `NoFreeSlot` |
| `invalid_parameters` / `pre_open_order_type_not_allowed` / `order_already_exists` / other `invalid_order` | `InvalidOrder` |
| Any other clear refusal, including insufficient balance or margin, and `404` with `insufficient_shard_balance` or `market_not_found` | `VenueError` |
| `408` / `5xx` / transport errors | Nothing yet: the request may have worked, so the worker reconnects and [finds out](#failures-and-recovery) |

## Fills and Fees

- **Fills:** arrive on the User WS `fill` channel. Recovery also reads `GET /portfolio/fills` (event) or `GET /margin/fills` (perp). A fill seen in both counts once, matched by `trade_id`.
- **Late fills on an amended order:** the original order gets the fill and its fee. Each accepted order that replaced it has that much less left to fill.
- **How long orders are remembered:** the worker keeps finished orders for five minutes to handle delayed fills. It keeps trade IDs for as long as the REST recovery window (inclusive) covers them, even when that window stays open longer.
- **Perps:** recovery reads `fees` and `created_time` from REST fills. If a canceled order has nothing left but some reported fills have not arrived, the worker waits for them before closing the order.
- **Liquidity & fees:** each fill says whether we took liquidity (`is_taker`: `Aggressive` or `Passive`) and what fee we paid (`fills_report_fees: true`).
- **Simulation fees must be set by hand.** Event fees do not scale in a straight line with price, and perp fees vary by asset class and tier, so there is no default (`crates/venues/src/fees.rs` returns `None`). Give the simulation a fee schedule that fits the contract and price range.

## Position and Margin

- **Starting position:** read at startup from `GET /portfolio/positions` (event) or `GET /margin/positions` (perp). For event markets, the runtime subtracts `target_base_quantity`, the number of YES contracts you hold when flat.
- **Wallet telemetry:** polls `GET .../balance` and `GET .../positions` for USD `available` balance and instrument `position`. On perps it asks for `compute_available_balance=true` and reads `available_balance` for the selected subaccount. Kalshi returns HTTP 403 for accounts without margin access.

## Startup and Shutdown

Startup, before any order:

1. Reads the market's rules (`GET /trade-api/v2/markets/{ticker}` or `/margin/markets/{ticker}`). Checks `instrument`, `tick_size`, and that the market can be traded (`active`/`open`/`initialized`).
2. Reads resting orders (`resting_at_startup`, `GET .../orders`). Refuses to start if any rests on another ticker, cancels all on this ticker, and confirms none remain.
3. Reads recent fills (`GET .../fills`) and remembers each `trade_id`, so that old fills are not counted as new. Reads the starting position (`GET .../positions`).
4. Opens the User WS (`wss://user-ws.kalshi.com/trade-api/ws/v2` or `wss://margin-user-ws.kalshi.com/trade-api/ws/v2/margin`) and subscribes to `["fill", "user_orders"]`.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Cancels all open orders on this ticker individually via `DELETE .../orders/{id}` (`shutdown_grace_secs`: `10` s) |
| **Market pause** | `cancel_order_on_pause: true` (default) asks Kalshi to cancel resting orders if the market pauses |
| **Fatal / drop sweep** | Cancels the orders it tracks one by one. Finds creates and amends with an unknown outcome by client ID, and verifies that no tracked orders remain resting |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **HTTP `429` / `too_many_requests`** | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |
| **Ambiguous REST reply (`408`/`5xx`/transport) or User WS disconnect/silence (>45 s)** | Recoverable | Reconnects the User WS and checks fills, orders and position. See [below](#recovering-from-a-disconnect) |
| **Unconfirmed create or amend after reconnect** | Fatal after retries | Keeps checking until the order is found. If its outcome stays unknown, the worker stops and attempts cleanup. See [below](#an-order-whose-outcome-is-unknown) |
| **Post-reconnect position mismatch** | Fatal | If it remains after the retries, cancels open orders and stops |

### Recovering from a disconnect

The worker refuses new requests until recovery ends:

1. Reconnects the User WS and subscribes again.
2. Waits 500 ms before reading REST. For a moment, fills, positions and resting orders can
   all agree with each other and still miss a fill. The wait makes this less likely, but
   cannot guarantee that REST has caught up.
3. Reads `GET .../fills` and checks the position (`GET .../positions`), then reads
   `GET .../orders` and settles any filled or canceled orders. If an order still rests
   after a cancel with an unclear reply, the cancel is reported as refused
   (`CancelRejected`), so the strategy can retry.
4. If a read fails or the answers disagree, tries again after 150 ms.

The worker makes up to five attempts within 10 seconds of resubscribing. That includes the
first wait, the retry delays, and all reads, even those already in progress. If time runs
out, or the connection drops again during these checks, it tries to cancel open
orders and stops. Canceling can take additional time.

### An order whose outcome is unknown

If a create or amend got no clear answer, the worker rechecks fills and resting orders
until that client order ID is either resting or finished. A partial fill alone is not
enough, because the rest of the order is still unconfirmed. If a record has no client ID,
the worker reads the order's details. This includes an amend that kept the same venue ID.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the signed REST request. `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the REST response or User WS `fill` / `user_orders` frame |
| `venue_ts` | `ts_ms` on a REST reply, `ts_ms` or `ts` on a fill, and `last_updated_ts_ms` or `created_ts_ms` on a `user_orders` update, when reported. None for a local refusal or an error reply |

## Configuration

### Event market example

```json
{
  "venue": {
    "type": "Kalshi",
    "instrument": "KALSHI.KXBTC-26DEC31-T100000",
    "category": "event",
    "ticker": "KXBTC-26DEC31-T100000",
    "tick_size": 0.01,
    "target_base_quantity": 0.0,
    "environment": "prod",
    "subaccount": 0,
    "shutdown_grace_secs": 10
  }
}
```

### Perp / margin market example

```json
{
  "venue": {
    "type": "Kalshi",
    "instrument": "KALSHI.PERP.BTCUSDP",
    "category": "perp",
    "ticker": "KXBTCPERP",
    "tick_size": 1.0,
    "environment": "prod",
    "shutdown_grace_secs": 10
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `KALSHI.<TICKER>` (event) or `KALSHI.PERP.<BASE><QUOTE>P` (perp, e.g. `KALSHI.PERP.BTCUSDP`) |
| `category` | No | `"event"` | `"event"` or `"perp"` |
| `ticker` | Yes | — | Native Kalshi market ticker |
| `tick_size` | Yes | — | Base-unit tick size (`wire_tick / contract_size`, e.g. `1.0` for `KXBTCPERP` with wire tick `0.0001` and `contract_size = 0.0001`), verified against Kalshi market metadata at startup |
| `target_base_quantity` | Event only | — | Target YES contract inventory offset (forbidden on `perp`) |
| `environment` | No | `"prod"` | `"prod"` or `"demo"` |
| `subaccount` | No | *(primary)* | Subaccount index (0–63). Omission selects primary (0) for REST and private WebSocket updates. Set the index explicitly for a key restricted to a numbered subaccount. |
| `self_trade_prevention` | No | `"taker_at_cross"` | `"taker_at_cross"` or `"maker"` |
| `cancel_order_on_pause` | No | `true` | Cancel resting orders if Kalshi pauses the market |
| `rest_url` | No | *(per env)* | Optional REST base URL override |
| `websocket_url` | No | *(per env/category)* | Optional User WS URL override |
| `api_key_env` | No | `KALSHI_API_KEY_ID` | Env var holding the Kalshi API key ID |
| `private_key_env` | No | `KALSHI_PRIVATE_KEY_PEM` | Env var holding the PEM private key |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base-unit quantity cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order USD notional cap |

### Secrets

| Environment variable | Required | Notes |
| --- | --- | --- |
| `KALSHI_API_KEY_ID` | Yes (or `api_key_env`) | Kalshi API key ID sent in `KALSHI-ACCESS-KEY` |
| `KALSHI_PRIVATE_KEY_PEM` | Yes (or `private_key_env`) | PEM-encoded Ed25519 (PKCS#8) or RSA (PKCS#1/PKCS#8) private key; literal `\n` sequences are accepted |

## Implementation Notes

| Component | Path |
| --- | --- |
| Market definitions & naming | `crates/venues/src/kalshi/mod.rs` |
| Ed25519 & RSA-PSS SHA-256 signing | `crates/venues/src/kalshi/signing.rs` |
| Fixed-point price/qty grid & formatting | `crates/venues/src/kalshi/units.rs` |
| REST V2 / Margin client & error mapping | `crates/venues/src/kalshi/rest.rs` |
| Pure order state machine & WS types | `crates/venues/src/kalshi/orders.rs` |
| Worker (`kalshi-oe`) & User WS loop | `crates/venues/src/kalshi/live.rs` |
| Runtime & config wiring | `crates/runtime/src/kalshi.rs`, `crates/config/src/venues/kalshi.rs` |
| Tests | `crates/venues/src/kalshi/order_entry_tests.rs` (in-process Kalshi REST and User WS server) |
