# EdgeX Order Entry

Live trading on EdgeX V2, an exchange that matches orders off-chain, in perpetuals
margined in USDC. Orders go as signed REST requests. There is no private stream: Monte
learns about fills and order status by asking for them over REST (polling).

| | |
| --- | --- |
| **Products & IDs** | USDC perpetuals, e.g. `EDGEX.BTCUSDCP` for `contract_id: 30000001` |
| **Transport** | REST on the `edgex-oe` worker · one write at a time, with account polling alongside |
| **Auth & gas** | API key, passphrase and HMAC-SHA256 secret on private requests · a trading key signs new orders (EIP-712) · no gas |
| **Order types** | Limit `Gtc`, post-only `Gtc` and `Ioc` |
| **Client order IDs** | Yes, assigned before sending and used for cancels. No pre-ack cancels, live or in simulation: a cancel waits for the order's ack |
| **Native modify** | No. Use `cancel_and_submit` or `cancel_then_submit` |
| **Fills** | REST fill history, polled every 500 ms when requests allow |
| **Fees** | Reported per fill in USDC (`fills_report_fees: true`) |
| **Position & margin** | Signed contract position and USDC collateral, read from the account. Set leverage and margin at EdgeX |
| **Startup** | Checks contract and tick, cancels its own market · resting orders in other markets stop startup |
| **Shutdown** | Cancel-all for the contract, then a check. 10 s strategy grace by default, then up to 10 s more for the sweep |
| **Dead-man switch** | None configured by the adapter |
| **Reconnect & recovery** | None: a failed request stops the strategy. The worker then sweeps the contract and checks any order with an unknown outcome |
| **Market data** | [EdgeX Market Data](../market-data/edgex.md) |

::: warning Watch out
- **This has never run against EdgeX's live private API.** It has only been tested against a fake venue, though signing matches a test case from a reference SDK. Rejection codes, rate limits, fill delivery and cleanup still need a check with real credentials.
- **Use a dedicated account.** Startup cancels all resting orders in the configured contract, including orders placed outside Monte.
- **A timeout can leave a live order.** Monte never resends an order when it cannot tell whether EdgeX received it. If cleanup is unverified, check resting orders, late fills and position at the venue before restarting.
- **A slow request delays everything behind it, including cancels.** Only one order or cancel request is in flight at a time, and each can take up to five seconds to time out.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### Endpoints & wire mapping

The worker reuses an HTTP client with a five-second timeout per request. Paths below are relative to `/api/v2/private/`.

| Action | Endpoint | Behavior |
| --- | --- | --- |
| Submit | `POST order/createOrder` | Sends a signed `LIMIT` with a `clientOrderId` unique within the session. A successful reply gives the venue order ID |
| Cancel | `POST order/cancelOrderByClientOrderId` | Names one order in `clientOrderIdList`. The cancel is confirmed only when the order's status shows it has ended |
| Cancel all | `POST order/cancelAllOrder` | Limits `filterContractIdList` to the configured contract |
| Check status | `GET order/getOrderById` | Reads up to 20 tracked IDs per request |
| Settle an order with an unknown outcome | `GET order/getOrderByClientOrderId` | Checks the original client ID during shutdown |

### Order mechanics

| Aspect | Behavior |
| --- | --- |
| **Time in force** | `Gtc` maps to `GOOD_TIL_CANCEL`, post-only `Gtc` to `POST_ONLY`, and `Ioc` to `IMMEDIATE_OR_CANCEL`. Post-only IOC is rejected locally |
| **Price and size** | Price must align to `tickSize`. Base quantity must align to `stepSize` and fall between `minOrderSize` and `maxOrderSize` |
| **Cancel timing** | One write at a time, so a slow new order delays the next request, even a cancel. That is why pre-ack cancels are off (`client_order_ids: false` in the capability table) |
| **Modify** | A Quoter must cancel and submit a new order. The replacement has a new client ID |

## Fills and Fees

### Reading fills

Each poll reads three things in order: order status, the latest 100 fills
(`order/getHistoryOrderFillTransactionPage`), then account assets. Polling continues while
a write is in flight, so a new order's fill can arrive before its ack.

The worker checks each poll before trusting it:

- **No gaps:** the new page of fills must overlap the previous one, in the same order. New fills are applied oldest first.
- **Every order's fills add up.** The fill history can be ahead of an open order's status, which was read earlier. It must cover the filled size that status reports, and match exactly once the order has ended.
- **Why each order is checked:** a missing buy and a missing sell can cancel out, so the net position alone would not show the loss.

### Fees and order endings

- **Maker or taker:** `MAKER` maps to passive and `TAKER` to aggressive.
- **Fees:** live fills use `fillFee` in USDC. The default simulation rates are 4 bps maker and 4.5 bps taker, from contract metadata on 2026-12-21.
- **A cancel we asked for** is reported as `CancelAccepted` once it settles.
- **A cancel we did not ask for,** or an expired remainder, is reported as `Expired`.
- **A fully filled order** must have fills that add up to its entire size.

## Position and Margin

`GET account/getAccountAsset` gives the signed base position for the configured contract and
the USDC collateral. A missing position row means flat. The worker starts from this
position, updates it on fills, and checks it against each later account read. The wallet
monitor uses a separate REST client.

Configure leverage and margin at EdgeX. The adapter does not change either setting.

## Startup and Shutdown

1. **Lock the account.** Monte locks the trading key's address, the API key fingerprint and the EdgeX account ID, so that no other strategy on the host can use them.
2. **Verify the market.** The contract must be enabled for trading and match both `instrument` and `tick_size`.
3. **Clear resting orders.** The worker pages through `order/getActiveOrderPage`, cancels orders in the configured contract and checks again. Orders on other contracts block startup and remain untouched.
4. **Record the starting point.** The worker notes the fills that already exist and reads the starting position before accepting orders.

On shutdown:

1. The strategy waits up to `shutdown_grace_secs` for its cancels.
2. The worker finishes any request in flight and discards the ones still queued.
3. It cancels everything on the contract and checks that nothing is left, up to three times, within ten seconds in total.
4. If the reply to a new order was lost, an empty list of open orders is not proof: the order could still arrive. The worker also requires EdgeX to report that the order has ended, by its client ID.

Allow for steps 2 to 4 on top of the grace period.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Off-grid price, invalid size or post-only IOC** | Reject | Refused before sending, with the specific error |
| **EdgeX refuses a new order with a code Monte knows**, also in an HTTP 400 | Reject | Reported by [kind of refusal](#refusals-and-rate-limits). Trading continues |
| **Any other HTTP error (including HTTP 429), a lost connection, or a new order with an unknown outcome** | Fatal | Stops trading and attempts a verified sweep. Never resubmits an uncertain order |
| **Incomplete status, a stale or broken fill history, an unknown fill, or a forced close** | Fatal | Stops and sweeps the contract |
| **Position mismatch on three consecutive polls** | Fatal | Stops and sweeps the contract. Reconcile the account before restarting |
| **Order still open more than five seconds after a successful cancel request** | Fatal | Stops and attempts contract cancel-all |
| **Sweep ran out of time, or an order's outcome is still unknown** | Cleanup unverified | Check the account directly for resting orders and fills |

### Refusals and rate limits

- **Refusals Monte recognizes:** a post-only cross, a rate limit, a price outside the allowed band, too little balance or margin, a position or order limit, a closed market.
- **Rate limits depend on how EdgeX reports them.** A known rate limit code on a new order is a rejection. A plain HTTP 429 stops the strategy.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the signed REST request. `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the response. Status and fills are polled, so this includes the wait for the next poll |
| `venue_ts` | `updatedTime` on an order status, `createdTime` on a fill. None for a create's acknowledgment |

## Configuration

Replace the example `account_id` in `runtime.json` with the dedicated account's numeric ID. The recorder uses a string contract ID, while the runtime takes a number.

```json
{
  "strategy_id": "Strategy:edgex_btc",
  "venue": {
    "type": "EdgeX",
    "instrument": "EDGEX.BTCUSDCP",
    "contract_id": 30000001,
    "account_id": 42,
    "tick_size": 0.1,
    "max_order_quantity": 0.001,
    "max_order_quote_notional": 100
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `EDGEX.<ASSET>USDCP` |
| `contract_id` | Yes | — | Positive integer matching the instrument in [V2 metadata](https://edgex-prod-v2.edgex.exchange/api/v2/public/meta/getMetaData) |
| `account_id` | Yes | — | Positive integer identifying the dedicated trading account |
| `tick_size` | Yes | — | Must equal the contract's price tick |
| `shutdown_grace_secs` | No | `10` | Positive strategy grace period in seconds |
| `max_order_quantity` | No | None | Per-order cap in base units |
| `max_order_quote_notional` | No | None | Per-order cap in USDC |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Trading key variable name |
| `api_key_env` | No | `EDGEX_API_KEY` | API key variable name |
| `api_secret_env` | No | `EDGEX_API_SECRET` | HMAC secret variable name |
| `passphrase_env` | No | `EDGEX_PASSPHRASE` | Passphrase variable name |

### Secrets & environment

Set these values in the strategy's `--secrets-env` file. The override fields above change the variable names.

| Secret | Default env name | Purpose |
| --- | --- | --- |
| Trading key | `STRATEGY_PRIVATE_KEY` | Hex private key for EIP-712 order signatures |
| API key | `EDGEX_API_KEY` | Identifies the API credentials on private requests |
| API secret | `EDGEX_API_SECRET` | Signs private REST requests with HMAC-SHA256 |
| Passphrase | `EDGEX_PASSPHRASE` | Authenticates the API key alongside the request signature |

## Implementation Notes

| Component | Path |
| --- | --- |
| Market definitions, signing and transport | `crates/venues/src/edgex/{mod,signing,rest}.rs` |
| Worker and reconciliation | `crates/venues/src/edgex/live.rs` |
| Runtime and order limits | `crates/runtime/src/edgex.rs` and `crates/runtime/src/order_rules.rs` |
| SDK vector and fake venue tests | `crates/venues/src/edgex/tests.rs` |

::: details Signatures and expiry
The [EdgeX Python SDK](https://github.com/edgex-Tech/edgex-python-sdk) derives the nonce from the first four SHA-256 bytes of the client ID. The adapter caches the domain and type hashes, rounds the limit fee up to whole USDC, and uses the SDK's 22-day order expiry plus eight days for settlement. HMAC covers the timestamp, HTTP method, path and sorted parameters. GET values are signed before URL encoding.
:::

::: details Local request preparation (2026-12-21)
The ignored `edgex::tests::bench_submit` and `bench_cancel` tests ran 1,000 iterations each on x86-64 Linux in a **debug build** under concurrent build load.

| Operation | Wall time per request | Callgrind instructions per request |
| --- | ---: | ---: |
| Submit | 136 µs | ~847,000 |
| Cancel | 21 µs | ~145,000 |

The counts include amortized test setup. The largest submit cost was secp256k1 signing. These measurements cover local request preparation only.
:::

::: details Verification status
- **Public feed.** Recorded live BTCUSDC depth and trades, checked deterministic replay and inspected the Quoter fixture.
- **Private API.** Verified signatures against an SDK vector and exercised submits, rejects, fills, cancels, lost replies, stale history and shutdown against a fake server.
- **Still unverified.** Credentialed placement, fill and position reconciliation, rejection codes, rate limits, disconnect recovery, shutdown sweeps and private network latency on a live account.
:::
