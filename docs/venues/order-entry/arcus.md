# Arcus Order Entry

Live trading on Arcus, an exchange that matches orders off chain. Monte trades its
perpetuals on crypto, equities, commodities and indices. Signed orders go out over one
WebSocket, and order updates and fills come back on it. REST is used to read the account
and for safety controls. Collateral is USDG.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals: `ARCUS.BTCUSDGP` (`market: "BTC-USD"`), `ARCUS.NVDAUSDGP` (`market: "NVDA-USD"`) |
| **Transport** | WebSocket for orders, cancels and account reports. REST for account reads, the dead-man switch and shutdown cancels (`arcus-oe` worker) |
| **Auth & gas** | Ed25519 key of an Arcus API key (`private_key_env`) · no gas |
| **Order types** | Limit, post-only and IOC (`post_only` not required) |
| **Client order IDs** | Sent with each order, but cancels use Arcus's order ID, so a cancel waits for the order's acceptance |
| **Native modify** | Not used. Arcus has one, but the worker doesn't support it yet, so use `price_change_mode: cancel_and_submit` |
| **Fills** | `userFills` reports, and `GET /v1/fills` during recovery |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Account position in the market. Leverage stays as set on Arcus |
| **Startup** | Cancels resting orders in its own market. Orders in another market stop startup |
| **Shutdown** | Cancels each order over REST until none is left (up to 10 s). Then reports how each ended, including last-moment fills (up to 5 s) |
| **Dead-man switch** | Always on: cancels the market's orders after 60 s, postponed every 20 s |
| **Reconnect & recovery** | Resting orders stay. Order history, fills and the position must agree before trading resumes, within 60 s |
| **Market data** | [Arcus Market Data](../market-data/arcus.md#simulation) |

::: warning Watch out
- **One subaccount and one API key per strategy.** Position and collateral belong to a wallet's subaccount (`account_index`), so two strategies on one subaccount would each see the other's fills. Create a subaccount and its own API key for each. The worker locks both.
- **An order with no known outcome stops the strategy.** If the connection drops while an order is on its way and Arcus never lists that order, the worker can't prove it won't appear later. It waits up to 60 s, then stops instead of guessing that the order failed. It never resends an order.
- **The API key expires.** Arcus keys have an end date. The worker won't start within 10 minutes of it, and stops with 10 minutes left so that it can still cancel. Renew the key before then.
- **Set leverage on Arcus first.** There is no `leverage` field. The worker uses the account's setting for the market.
- **Don't trade through a stock split.** Arcus cancels orders, multiplies the position and divides the price. The strategy's position and prices would then be wrong. Stop it before a split listed in `upcomingCorporateActions` on `GET /v1/markets`, and restart afterwards.
- **A cancel can lose to a later taker.** From Arcus's v1.23.0 release (2026-12-28), a taker order can fill yours after Arcus has received your cancel. Expect more cancels to end in a fill.
- **Fills haven't been tested on Arcus itself yet.** See [what was checked live](#implementation-notes).
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### Endpoints & wire mapping

| Action | Request |
| --- | --- |
| **Connect** | `wss://api.arcus.xyz/v1/ws?session=1` · testnet `wss://api.testnet.arcus.xyz/v1/ws?session=1` |
| **Limit order** | `placeOrder`, `timeInForce: "GTT"`, expiring after 40 days. Arcus requires an expiry of at least a month |
| **Post-only** | `placeOrder`, `timeInForce: "ALO"` ("add liquidity only"), same expiry |
| **IOC** | `placeOrder`, `timeInForce: "IOC"` |
| **Cancel** | `cancelOrder` with `orderId` |
| **Reports** | Channels `orders`, `userFills` and `funding` on the same WebSocket |

### Order mechanics

| Aspect | Behavior |
| --- | --- |
| **Acknowledgement** | Arcus's reply (202) only says the order was passed on. The worker reports `Accepted` when the matching engine, which pairs buyers with sellers, sends its own report |
| **Pre-ack cancels** | Not supported. The strategy holds a cancel until its order is accepted |
| **Post-only that would cross** | `Rejected` with `PostOnlyWouldCross`, counted by the [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | `Accepted`, then any fills, then `Expired` for the rest |
| **Order ended by Arcus** | `Expired`, for example when margin runs short or the switch fires |
| **Cancel-all** | Not used: the worker cancels orders one by one. Arcus's docs disagree on what its cancel-all costs against the rate limit: 1,000 cancels on the rate limit page, one on the endpoint's page |
| **Price grid** | `tick_size` must be a whole multiple of the market's `tickSize`, and higher prices need coarser steps. A price off its step is refused before sending (`InvalidPrice`) |
| **Size limits** | Whole steps of `stepSize`, from `minOrderSize` to `maxOrderSize`, and worth at least `minOrderNotional` ($5). Checked before sending |

**Live and simulated behavior differ** on price steps at high prices and on the v1.23.0 cancel rule. See [Simulation](../market-data/arcus.md#simulation).

## Fills and Fees

- **Identification.** Each fill has a `tradeId`. The worker counts each ID once, whether it arrives in a report or from history.
- **A fill and its order's report come separately,** in either order. If a report says 0.3 has filled and only 0.2 has arrived, the worker waits for the missing 0.1 before it reports the order finished.
- **Fees** come with each fill in USDG. A negative fee is a rebate. New accounts pay 1.5 bps as maker and 4.5 bps as taker on crypto, and 0 and 2.25 bps on equities, commodities and indices.
- **Funding.** Payments for the market arrive on `funding` and are reported once each.

## Position and Margin

- **Starting position** is the signed size from `GET /v1/positions` for the market. See [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Collateral** is USDG in the subaccount, shared by all its positions. Wallet telemetry reports the subaccount's equity as deposited collateral, which includes unrealized PnL.
- **Leverage and margin mode** are neither read nor changed.
- **Liquidation or auto-deleveraging** (a forced reduction that covers another trader's loss) stops the strategy.

## Startup and Shutdown

Startup, before any order:

1. Locks the API key and the subaccount on this host.
2. Compares clocks. Arcus refuses requests more than 30 s off, so a difference over 5 s stops startup.
3. Checks the market, `instrument` and `tick_size`.
4. Checks that the key is active, belongs to `account_index` and isn't about to expire.
5. Cancels resting orders in the market and confirms they are gone. An order in another market stops startup, since it shows that something else uses the subaccount.
6. Arms the dead-man switch.
7. Subscribes to reports, then reads recent fills and the position. Reading second means no fill can fall between the two.

Shutdown, and any fatal error:

1. On shutdown only, waits up to 2 s for an outcome on orders just sent, so they can be canceled by ID.
2. Cancels every order it knows of and every order Arcus lists in the market, and repeats until every cancel is acknowledged and none is listed. The list can lag, so an empty one doesn't make up for a failed cancel.
3. Reads order history, fills and the position, and reports how each of those orders ended. An order can trade just before its cancel arrives, so this catches fills that would otherwise be missing from the strategy's trades and position.
4. Disarms the switch only if all of that succeeded.

If orders may remain after 10 s, the worker reports a failed shutdown and leaves the switch armed, which cancels them within 60 s. If the records don't agree with the position within a further 5 s, it does the same, since fills may be missing. Compare the account's fills with the strategy's before restarting.

### Dead-man switch

Arcus doesn't cancel orders when a connection closes. The switch (`scheduleCancel`) covers a crash or a lost network: if it isn't postponed for 60 s, Arcus cancels every order in the market. It covers only this market.

If the switch can't be postponed, the worker retries every 5 s and stops 15 s before it would fire. Arcus lets a switch fire at most 10 times a day (UTC), so repeated crashes could use it up.

## Failures and Recovery

A lost connection can leave three questions open: whether an order arrived, whether a cancel worked, and what traded in between. The worker answers them from Arcus's records:

1. It opens a new connection and subscribes, so nothing new is missed.
2. It reads open orders, then order history, then fills, starting 60 s before the last message.
3. It reports missed fills first, then orders that ended, then orders still resting.
4. It compares the position with the fills. If they disagree, it reads again.
5. It postpones the switch and resumes. Orders sent meanwhile are rejected.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Refused before sending** (price, size, minimum value) | Reject | `InvalidPrice`, `InvalidSize` or `BelowMinimumValue` |
| **Refused by Arcus** | Reject | `Rejected` or `CancelRejected` with Arcus's reason |
| **Rate limit** (429) | Reject and back off | Requests are rejected with `RateLimited`, not queued, until Arcus's wait is over. See [below](#rate-limits) |
| **No report on an order or cancel for 5 s** | Recoverable | Reconnects and recovers |
| **Disconnect, 3 s of silence, or a 5xx reply** | Recoverable | Reconnects and recovers. A `Transmission` error (502) is a plain reject, since Arcus says the request never reached the matching engine |
| **Cancel after Arcus reported the order filled** | Reject | `OrderAlreadyFilled`. The strategy waits for the fill, which can arrive after the report |
| **Cancel lost with the connection** | Recoverable | `CancelAccepted` if the order is gone, otherwise `CancelRejected` so the strategy can cancel again |
| **Connection age** | Recoverable | Arcus closes connections after 24 h. The worker reconnects after 12 h once nothing is pending, or after 23 h regardless |
| **Order never listed, position mismatch, or missing fill for 60 s** | Fatal | Cancels everything in the market and stops |
| **Dead-man switch can't be postponed** | Fatal | Same |
| **Fill or order the worker didn't send** | Fatal | Same |
| **Liquidation, auto-deleveraging or an unknown order status** | Fatal | Same |

### Rate limits

- **Orders and cancels have separate allowances,** so running out of one doesn't block
  the other.
- **An IP limit blocks both,** and REST calls.
- **The wait** is at most 60 s at a time, and survives a reconnect.
- **Shutdown cancels** go over REST.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the signed message to the WebSocket |
| `answer_observed_ts` | When the worker had the answer: a refusal, an `orders` or `userFills` report, or a REST read in recovery |
| `venue_ts` | The matching engine's time in microseconds: a report's `updatedAt` or a fill's `createdAt`. None for a refusal before the matching engine, or a cancel rejected in recovery |

## Configuration

```json
{
  "strategy_id": "Strategy:arcus_btc",
  "venue": {
    "type": "Arcus",
    "instrument": "ARCUS.BTCUSDGP",
    "market": "BTC-USD",
    "tick_size": 0.1,
    "account_address": "0x0000000000000000000000000000000000000000",
    "account_index": 0,
    "max_order_quantity": 0.5,
    "max_order_quote_notional": 50000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `ARCUS.<BASE>USDGP`. Must match `market` |
| `market` | Yes | — | Arcus's name, e.g. `BTC-USD` |
| `tick_size` | Yes | — | Whole multiple of the market's `tickSize` |
| `account_address` | Yes | — | Wallet address that owns the account. Its own key is never needed |
| `account_index` | No | `0` | Subaccount, 0 to 9 |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Env var holding the API key's private key |
| `shutdown_grace_secs` | No | `10` | Seconds the strategy waits for its shutdown cancels |
| `max_order_quantity` | No | *(none)* | Per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Per-order value cap |

### Secrets (`secrets.env`)

| Variable | Default | Notes |
| --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | Required | The Arcus API key's Ed25519 private key: 64 hex characters. Not a wallet key. Its public half is the API key's ID, so nothing else is needed. Override with `private_key_env` |

## Implementation Notes

| Component | Path |
| --- | --- |
| Worker (`arcus-oe`) | `crates/venues/src/arcus/live.rs`, `switch.rs` |
| Order state and recovery | `orders.rs`, `recovery.rs`, with the shared [recovery driver](../../../crates/venues/src/recovery/README.md) under the `Keep` policy with re-arm |
| Signing and messages | `signing.rs`, `wire.rs`, `rest.rs`, `rules.rs` |
| Runtime wiring | `crates/runtime/src/arcus.rs` |
| Tests | `order_entry_tests.rs` against `fake_venue.rs`, which checks every signature, plus the shared recovery conformance suite |

- **Why the WebSocket for orders.** It avoids a connection and headers per request, and reports arrive on it anyway.
- **Why a cancel names the order ID.** When a cancel finds no order, Arcus's report doesn't say which client ID it was for.

::: details Request signing
Each order or cancel is signed as compact JSON with sorted keys, including the connection's session ID, so a captured message can't be replayed elsewhere. Prices and sizes are signed as whole numbers of steps. Other requests sign the timestamp, action name and body. Timestamps are in nanoseconds and never repeat.
:::

::: details Speed (2026-12-28)
Measured with a release build on a 4-core x86-64 test host.

| Work | Median | p99 | Instructions |
| --- | ---: | ---: | ---: |
| Check, encode and sign an order | 21 µs | 32 µs | 267,000 |
| Encode and sign a cancel | 20 µs | 36 µs | 250,000 |
| Parse an order report | 2.8 µs | 3.4 µs | 22,000 |
| Parse a fill | 2.8 µs | 4.0 µs | 25,000 |

Most of the first two is the Ed25519 signature. On testnet, 150 post-only orders and 150 cancels took:

| Hop | Order p50 / p99 | Cancel p50 / p99 |
| --- | --- | --- |
| `decision_ts` to `send_start_ts` | 0.13 / 0.17 ms | 0.12 / 0.17 ms |
| `send_start_ts` to `send_done_ts` | 0.05 / 0.09 ms | 0.05 / 0.08 ms |
| `send_done_ts` to `answer_observed_ts` | 167 / 170 ms | 168 / 172 ms |

The last hop is the network and Arcus itself. Expect it to shrink on a host near the venue.
:::

::: details Checked live (2026-12-28)
**On Arcus testnet,** with an account that had no collateral:

- Startup checks, resting an order, canceling it, a post-only order that would cross, an IOC that found nothing, and an order refused for lack of collateral.
- A connection cut just after an order was sent: recovery found it resting and nothing was sent twice.
- A connection cut just after a cancel was sent (`CancelAccepted`), and just before one was (`CancelRejected`, order still open).
- Shutdown with orders resting: all canceled, each order's end read back from history and reported, and the switch disarmed.

**Only against the fake venue:** fills, partial fills, fees, funding, positions, missed fills during a disconnect, rate limits, and Arcus's 24-hour disconnect. The exact form of a rate limit reply on the WebSocket is taken from the docs. Run a small position on testnet or mainnet and check its fills, fees and position before trading size.
:::
