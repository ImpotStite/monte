# Bitget Order Entry

Live trading on Bitget, in its USDT-settled linear perpetuals: margin, profit and loss
are all in USDT. Orders and cancels go over Bitget's v3 private websocket, and order
updates and fills come back on it. Signed REST calls handle startup checks, looking up
orders that went unanswered, recovery, and sweeps. The account must be a unified trading
account (UTA), Bitget's account type that keeps one balance for all its markets.

## At a Glance

| | |
| --- | --- |
| **Products & IDs** | USDT-settled linear perpetuals only (`BITGET.ETHUSDTP`, Bitget symbol `ETHUSDT`, category `USDT-FUTURES`); spot is refused |
| **Transport** | Private WS v3 (`wss://ws.bitget.com/v3/ws/private`, `bitget-oe` worker) + signed REST v3 (`https://api.bitget.com`) |
| **Auth & gas** | `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE` (HMAC-SHA256 + Base64) · no gas |
| **Order types** | `gtc`, `post_only`, `ioc` (market orders and `Ioc` + `post_only` refused locally; `post_only` not required) |
| **Client order IDs** | Yes (`clientOid`, at most 29 ASCII characters; pre-ack cancels supported) |
| **Native modify** | No (Quoters use `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel`) |
| **Fills & fees** | `order` and `fill` WS channels, deduplicated by `execId`; fees reported per fill (fee config keys refused) |
| **Position & margin** | Unified account, `one_way_mode`, `crossed` margin, `leverage` required |
| **Startup** | Cancels own contract over REST; an order resting on any other market stops startup before anything changes |
| **Shutdown** | WS `batch-cancel` by `clientOid` in chunks of 20, then a REST sweep (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | Account-wide `countdown-cancel-all` (30 s, refreshed every 15 s); `required` by default |
| **Reconnect & recovery** | Reconnects, cancels everything on the contract, checks orders, fills and position, and re-arms the dead-man switch before trading again. See [below](#recovering-from-a-disconnect) |
| **Market data** | [Bitget Market Data](../market-data/bitget.md) |

::: warning Watch out
- **Ask Bitget to enable the dead-man switch before trading live.** Bitget turns it on per account, and startup fails if it cannot be armed. Setting `dead_man_switch: "off"` skips it with a warning.
- **When the dead-man switch expires, every open order on the account is canceled,** on every symbol, not only this strategy's (`countdown-cancel-all`).
- **Give each strategy its own account.** Startup locks both the API key (by its hash) and the account (`uid`), so a second strategy on either is refused. If two venues of one strategy have keys for the same account, both are refused before either is built.
- **Startup refuses an account in the wrong mode.** It must be unified, in one-way mode (a single position per contract, not `hedge_mode`, which holds a long and a short at once), and on crossed margin (positions share the account's balance), not isolated margin.
- **An order resting on another market stops startup.** Cancel it first.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Order of requests** | Cancels first, then orders that reduce the position, then the rest |
| **In-flight limit** | At most **64** requests await answers at once; a batch counts as one. More wait in the queue |
| **Pre-ack cancels** | Supported. See [below](#cancels) |
| **Batching** | Each order goes in its own message. Cancels share messages of up to **20** (`batch-cancel`). See [below](#cancels) |
| **Rate cap** | Optional (`orders_per_second`), over any rolling second. 30% of it is kept for cancels and orders that reduce the position |
| **Acceptance** | A `gtc` order is accepted on Bitget's reply. `post_only` and `ioc` orders wait for the private stream. See [below](#acceptance) |
| **Grids** | Price, size and value are checked before sending. An order that breaks a limit is refused, never rounded. See [below](#local-checks) |

### Acceptance

Bitget replies to an order (`trade`), then reports it on the private stream (an `order`
push). For `post_only` and `ioc` orders, the reply comes before Bitget has tried to match
the order, so Monte waits for the push. A `post_only` order that would cross is then
rejected (`PostOnlyWouldCross`), without first being reported as `Accepted`.

### Cancels

- **Before the order is sent:** Monte drops the order locally and sends nothing.
- **Cancel arrives before its order:** Bitget refuses it (`25204`, "Order does not exist"). Monte sends it again once, after the order's own answer.
- **Batches:** cancels share a message (`batch-cancel`) while the `batch_cancel_per_sec` cap allows. Past that cap, each goes in its own message (`cancel-order`).
- **Batch answers:** normally one line per order: `0` for success, or a code such as `25204` for an order already gone.
- **A whole batch refused:** Bitget can answer with a single `error` message instead, as mainnet does when every order in the batch is already gone. Monte then cancels each of those orders again on its own.

### Local checks

| What | Must be |
| --- | --- |
| Price | A multiple of the contract's tick |
| Size | A multiple of `qty_step`, and at least `min_size` |
| Value (price × size) | At least `min_notional` |

## Fills and Fees

- **When an order ends:** two channels must agree, in either order. The `order` channel must report it `filled` or `cancelled`, **and** the fills counted on the `fill` channel must add up exactly to the filled size it reports (`cumExecQty`). More fills than that are fatal.
- **Fees:** taken from each fill (`feeDetail[].fee`), in the quote coin. A paid fee is positive and a maker rebate (a payment to us) is negative, the same signs as Monte's `fee_quote`. A fee in another coin is fatal.
- **A fill without its fee** (`feeDetail`) is never recorded with a fee of zero. Its order stays open while Monte reads the fills again over REST (`fills`), for up to 15 s. If REST returns the fill without its fee too, that is fatal.

## Position and Margin

The starting position comes from `GET /api/v3/position/current-position`. The worker counts `long` as positive and `short` as negative, in base units. After a reconnect it checks the account position against the starting position plus signed fills.

The unified account must use one-way position mode and crossed margin. Startup checks the configured leverage for this contract, and refuses to start if the account has another. Only `set_leverage_at_startup: true` allows the worker to change it.

## Startup and Shutdown

Startup, before any order:

1. Locks the API key (by its hash) and the account (`uid`), so that no other strategy can use them.
2. Checks, changing nothing:
   - the account's modes (`GET /api/v3/account/settings`);
   - the contract and tick (`GET /api/v3/market/instruments`);
   - every open order across `USDT-FUTURES`, `COIN-FUTURES`, `USDC-FUTURES`, `SPOT`, and `MARGIN`, page by page (`GET /api/v3/trade/unfilled-orders`).
3. Sets the contract's leverage if asked to and it differs, and reads it back.
4. Cancels the contract's own resting orders over REST (`cancel-batch`, then `cancel-order` for any a batch refused) and lists them again until none remain. Each round has 30 s.
5. Reads the starting position. A row missing its `symbol`, `total`, or a `posSide` of `long`/`short` is an error, never treated as flat.
6. Opens the private WS, logs in, subscribes to `order` and `fill` (`instType: "UTA"`), and arms the dead-man switch.

**Quoting can start up to 60 s late.** This happens when the Bitget recorder was already
running before the strategy. The strategy first receives changes to the book, but it needs a full copy
to start from, and the recorder writes one each minute. Until then its status line ends
`waiting_for_feeds=[BITGET.ETHUSDTP]`.

Shutdown:

- **Graceful:** cancels over the WS, waits up to 2 s for the answers, then sweeps over REST.
- **Fatal error:** sweeps over REST at once.
- **Sweep:** cancels everything on the contract (`cancel-symbol-order`), then lists `unfilled-orders` and cancels what is left until none remain.
- **Dead-man switch:** disarmed only after a sweep that finds nothing left, and only if no order is still unconfirmed. Otherwise it stays armed.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`429`, `25004`, `40500`, `30006`, `30007`) | Backoff | Reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits). REST sweeps also wait and retry, within their deadline |
| **Unknown outcome** (`40010`, `40725`, `45001`, `25000`, `25001`, `40910`, `40015`, `25212`, `50060`) | Recoverable | The request may or may not have run, so Monte reads the order back |
| **Lost WS, or no `"pong"` 10 s after a `"ping"`** | Recoverable | Reconnects, cancels everything on the contract, and checks orders, fills and position. See [below](#recovering-from-a-disconnect) |
| **Unanswered request or missing push** (5 s for an answer, 2 s for a push) | Recoverable | Reads the order over REST, waiting 250 ms to 2 s between tries. Still unresolved after 15 s, recovery starts |
| **`25204` for an order just sent** | Recoverable | Retries for 5 s after sending, then starts recovery. Stops if the order is still unresolved at the recovery deadline, or if an order Bitget had acknowledged disappears |
| **Failed dead-man switch refresh** | Recoverable | Starts recovery. Fatal if the switch cannot be armed again |
| **Forced close, a foreign market, or an unknown `clientOid`** | Fatal | Sweeps and stops. A forced close is a liquidation (we ran out of margin) or auto-deleveraging (ADL: Bitget used our position to cover another trader's loss) |
| **Overfill, position mismatch, or recovery timeout** | Fatal | Sweeps and stops |

### Recovering from a disconnect

1. Rejects requests that were never sent (`NotSent`), and refuses new ones until recovery ends.
2. Reconnects.
3. Cancels everything on the contract over REST (`cancel-symbol-order`, then `unfilled-orders` until none remain).
4. Settles every order from `order-info` and `fills`.
5. Checks that the position matches the fills.
6. Re-arms the dead-man switch.

### Planned reconnect

Bitget closes a connection after 24 h, so every 23 h Monte replaces the private WS:

1. The new connection logs in and subscribes while the old one keeps trading. Monte reads both.
2. Orders move to the new connection once no request is outstanding.
3. If that has not happened after 23 h 30 min, Monte moves them through recovery instead.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the message to the private WebSocket |
| `answer_observed_ts` | When the worker had the answer: a `trade` or `error` reply, an `order` or `fill` push, or a watchdog or recovery REST read |
| `venue_ts` | A reply's `ts` (`cTime` when a `gtc` order is accepted), an `order` push's `updatedTime` or `createdTime`, or a fill's `execTime`. None for a local refusal |

## Configuration

Example `runtime.json` for an ETH perpetual

```json
{
  "strategy_id": "Strategy:bitget_eth_perp",
  "venue": {"type": "Bitget", "instrument": "BITGET.ETHUSDTP", "symbol": "ETHUSDT", "tick_size": 0.01, "leverage": 5}
}
```

### Config fields

| Field | Default | Notes |
| --- | --- | --- |
| `instrument`, `symbol`, `tick_size`, `leverage` | required | `tick_size` is a whole multiple of the contract's tick, `leverage` a whole number ≥ 1 |
| `set_leverage_at_startup` | `false` | Set `leverage` at startup when the account has another (needs the key's account-management permission), instead of refusing to start |
| `dead_man_switch` | `"required"` | `"required"` or `"off"` |
| `batch_cancel_per_sec` | `5` | `batch-cancel` frames a second at most; mainnet reported a `rateLimit.limit` of `30` on their answers |
| `orders_per_second` | *(none)* | `2..=600`; set it to the account's real limit, never lower as a throttle |
| `rest_url`, `websocket_url` | mainnet | HTTPS and WSS (plain only to a loopback host), never with user info |
| `api_key_env`, `api_secret_env`, `api_passphrase_env` | `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE` | Env vars in `--secrets-env`; the key needs trade permission |
| `shutdown_grace_secs` | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity`, `max_order_quote_notional` | *(none)* | Per-order caps |

### Secrets (`secrets.env`)

| Required variable | Purpose | Config override |
| --- | --- | --- |
| `BITGET_API_KEY` | Identifies the trading key | `api_key_env` |
| `BITGET_API_SECRET` | Signs REST requests and WebSocket login | `api_secret_env` |
| `BITGET_API_PASSPHRASE` | Authenticates the key | `api_passphrase_env` |

## Implementation Notes

The worker signs the private WebSocket login once per connection. It sends individual placements and groups eligible cancels to reduce frame overhead. Signed REST handles account checks, reconciliation and sweeps. The GET, POST and login signature tests match the [Bitget Python SDK](https://github.com/BitgetLimited/v3-bitget-api-sdk/blob/9e6ee012ded8f4430ad44243e33829f571b1adb5/bitget-python-sdk-api/bitget/utils.py).

::: details Local request preparation

| Operation | Median µs per order | Callgrind Ir per order |
| --- | ---: | ---: |
| Post-only placement | 3.9 | 12,265 |
| Single cancel | 0.75 | 5,379 |
| Cancel in a batch of 20 | 0.33 | 2,173 |

An x86-64 Linux harness compiled the adapter with `rustc -O` and linked workspace dev dependencies. Each sample prepared 60 prebuilt requests, including order tracking and frame encoding. Wall times use 200 samples per cancel mode. Callgrind measured 1,200 orders per mode. These measurements exclude thread handoff, socket I/O and exchange latency.
:::

::: details Bitget v3 demo latency

The demo ran from an x86-64 Linux cloud VM on 2026-12-18. Orders were 0.01 ETHUSDT post-only buys priced 2.5% below the bid. All percentiles use nearest rank. These measurements include the network path to the demo exchange and can vary by host and session.

**Transport comparison.** A Python harness alternated which transport went first in each of 100 paired rounds after three warm-ups. Each path placed one order, waited for both the acknowledgment and the private order update, then canceled it. The table measures elapsed milliseconds from starting the request to receiving the acknowledgment over an established connection. It excludes signing and connection setup.

| Request | p50 | p90 | p99 | Max |
| --- | ---: | ---: | ---: | ---: |
| WebSocket placement | 161.1 | 186.6 | 456.6 | 766.0 |
| REST placement | 181.5 | 206.4 | 228.7 | 233.0 |
| WebSocket cancel | 163.1 | 180.9 | 467.5 | 600.4 |
| REST cancel | 182.4 | 212.1 | 319.5 | 393.3 |

WebSocket was faster in 85 placement pairs and 84 cancel pairs. The lower median supports using WebSocket for order entry. REST had lower p99 in this run. The slowest WebSocket acknowledgments clustered in rounds 61–65, so a single run gives limited evidence about long-term tail latency.

**Rust worker.** A separate harness used the dev build and connected directly to the demo WebSocket. A local REST proxy set `paptrading: 1` and substituted `unified` for the demo account's `hybrid` label during startup. The account used one-way mode and crossed margin. The dead-man switch was off. The proxy was outside the measured order path.

After six warm-up rounds, 200 rounds alternated between two pipelined single cancels and one two-order batch. Each round placed two orders sequentially before canceling them. Single cancels waited for the first write to finish before sending the second, with both replies outstanding. The harness timestamped enqueue immediately before calling the worker and used its send and response timestamps. For a batch, completion means both orders have reported cancellation.

| Operation and hop | Samples | p50 | p90 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| Place · enqueue to send (µs) | 400 | 110.5 | 153.3 | 722.2 | 19,960.3 |
| Place · write (µs) | 400 | 46.7 | 55.9 | 193.6 | 3,094.8 |
| Place · write done to acceptance (ms) | 400 | 154.5 | 162.8 | 187.9 | 586.0 |
| Single cancel · enqueue to send (µs) | 200 | 60.2 | 113.8 | 203.3 | 3,772.4 |
| Single cancel · write (µs) | 200 | 39.1 | 51.8 | 195.9 | 6,282.9 |
| Single cancel · write done to cancellation (ms) | 200 | 155.1 | 165.8 | 176.5 | 185.1 |
| Batch · enqueue to send (µs) | 100 | 83.5 | 163.4 | 288.2 | 2,096.6 |
| Batch · write (µs) | 100 | 46.8 | 58.8 | 101.4 | 114.6 |
| Batch · write done to both cancellations (ms) | 100 | 155.0 | 164.5 | 181.4 | 370.6 |

From the first enqueue to both cancellation events, two singles took 155.7 ms at p50 and 176.7 ms at p99. One batch took 155.1 ms and 181.5 ms respectively. Batching halves the frame count here, with little difference in median completion time. These trials cover resting orders only and exclude fills and strategy processing.
:::

::: details Live checks
- **Checked live on a test sub-account** (far-from-market orders, and 0.01 ETHUSDT taker and maker fills): the answer shapes of every request; `25204` for what does not exist, and for a cancel sent right after its placement; the `order` push before the `fill` push; the signs of taker and maker fees; a position row; a crossing `post_only` order; the dead-man switch cancelling on two contracts, and disarming.
- **From documentation only:** liquidation markers.
:::
