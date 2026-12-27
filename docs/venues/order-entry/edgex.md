# EdgeX Order Entry

Live trading on EdgeX V2 USDC perpetuals with signed REST orders and REST polling for fills and order status.

| | |
| --- | --- |
| **Products & IDs** | USDC perpetuals, e.g. `EDGEX.BTCUSDCP` for `contract_id: 30000001` |
| **Transport** | REST on the `edgex-oe` worker, one write at a time with concurrent account polling |
| **Auth & gas** | API key, passphrase and HMAC-SHA256 for private requests, EIP-712 trading key for creates, no gas |
| **Order types** | Limit `Gtc`, post-only `Gtc` and `Ioc` |
| **Client order IDs** | Assigned before send and used for cancels. Both live trading and simulation wait for the create acknowledgment |
| **Native modify** | No. Use `cancel_and_submit` or `cancel_then_submit` |
| **Fills** | REST fill history, polled every 500 ms when requests allow |
| **Fees** | Reported per fill in USDC (`fills_report_fees: true`) |
| **Position & margin** | Signed contract position and USDC collateral from account assets. Configure leverage and margin at the venue |
| **Startup** | Verify contract and tick, cancel own market, refuse resting orders in other markets |
| **Shutdown** | Contract-scoped cancel-all and verification. Default 10 s strategy grace, then a separate 10 s sweep budget after any in-flight write |
| **Dead-man switch** | None configured by the adapter |
| **Reconnect & recovery** | Stop on transport failure, sweep the contract and verify any unresolved create by client ID |
| **Market data** | [EdgeX Market Data](../market-data/edgex.md) |

::: warning Watch out
- **Private endpoints have only been tested against a fake venue.** Signing matches a reference SDK vector. Live rejection codes, rate limits, fill delivery and cleanup still need a credentialed check.
- **Use a dedicated account.** Startup cancels all resting orders in the configured contract, including orders placed outside Monte.
- **A timeout can leave a live order.** The worker never retries an ambiguous create. If cleanup is unverified, check resting orders, late fills and position at the venue before restarting.
:::

[Running Live Strategies](../../operations/live-strategies.md) · [Order Entry comparison](README.md#comparison)

## Orders

### Endpoints & wire mapping

The worker reuses an HTTP client with a five-second timeout per request. Paths below are relative to `/api/v2/private/`.

| Action | Endpoint | Behavior |
| --- | --- | --- |
| Submit | `POST order/createOrder` | Sends a signed `LIMIT` with a unique `clientOrderId` for the session. A successful reply supplies the venue order ID |
| Cancel | `POST order/cancelOrderByClientOrderId` | Names one order in `clientOrderIdList`. Confirmation waits for terminal order status |
| Cancel all | `POST order/cancelAllOrder` | Limits `filterContractIdList` to the configured contract |
| Check status | `GET order/getOrderById` | Reads up to 20 tracked IDs per request |
| Resolve an ambiguous create | `GET order/getOrderByClientOrderId` | Checks the original client ID during shutdown |

### Order mechanics

| Aspect | Behavior |
| --- | --- |
| **Time in force** | `Gtc` maps to `GOOD_TIL_CANCEL`, post-only `Gtc` to `POST_ONLY`, and `Ioc` to `IMMEDIATE_OR_CANCEL`. Post-only IOC is rejected locally |
| **Price and size** | Price must align to `tickSize`. Base quantity must align to `stepSize` and fall between `minOrderSize` and `maxOrderSize` |
| **Cancel timing** | The worker serializes writes. A slow create delays the next write, including a cancel. The capability table therefore sets `client_order_ids: false` for pre-ack cancellation |
| **Modify** | A Quoter must cancel and submit a new order. The replacement has a new client ID |

## Fills and Fees

- **Polling.** The worker reads order status, the latest 100 transactions from `order/getHistoryOrderFillTransactionPage`, then account assets. It continues polling while a write is in flight. A new order's fill can arrive before its create acknowledgment.
- **Reconciliation.** The worker checks ordered overlap with the previous history page and applies new fills oldest first. History can lead an open order's earlier status read. It must cover the reported cumulative fill size and agree with terminal status. Checking each order catches missing buys and sells that offset in the net position.
- **Liquidity and fees.** `MAKER` maps to passive and `TAKER` to aggressive. Live fills use `fillFee` in USDC. The default simulation rates are 4 bps maker and 4.5 bps taker from contract metadata on 2026-12-21.
- **Terminal events.** After a requested cancel the worker reports `CancelAccepted` once cancellation settles. An unsolicited cancellation or expired remainder maps to `Expired`. A fully filled order must reconcile to its entire size.

## Position and Margin

`GET account/getAccountAsset` supplies the signed base position for the configured contract and USDC collateral. A missing position row means flat. The worker starts from the account position, updates it on fills and checks it against subsequent account reads. The wallet monitor uses a separate REST client.

Configure leverage and margin at EdgeX. The adapter does not change either setting.

## Startup and Shutdown

1. **Lock the account.** Monte claims the trading key's address, API key fingerprint and EdgeX account ID.
2. **Verify the market.** The contract must be enabled for trading and match both `instrument` and `tick_size`.
3. **Clear resting orders.** The worker pages through `order/getActiveOrderPage`, cancels orders in the configured contract and checks again. Orders on other contracts block startup and remain untouched.
4. **Establish the baseline.** The worker records existing fill IDs and reads the starting position before accepting commands.

On shutdown, the strategy waits up to `shutdown_grace_secs` for cancels. Allow additional time for an in-flight request and the final sweep. The worker discards queued commands and attempts up to three rounds of contract cancel-all and verification within a shared ten-second deadline. If a create response was lost, an empty active page alone cannot rule out a late order. The worker also requires a terminal status for that client ID.

## Failures and Recovery

| Failure | Handling | Action |
| --- | --- | --- |
| Off-grid price, invalid size or post-only IOC | Local reject | Report the specific validation error before sending |
| Recognized create refusal, also in an HTTP 400 | Venue reject | Classify the code: a post-only cross, a rate limit, a price outside the band, too little balance or margin, a position or order limit, a closed market |
| Any other HTTP error, including HTTP 429, transport loss or ambiguous create | Fatal | Stop trading and attempt a verified sweep. Never resubmit an uncertain create |
| Incomplete status, stale or disjoint fill history, unknown fill or forced close | Fatal | Stop and sweep the contract |
| Position mismatch on three consecutive polls | Fatal | Stop and reconcile the account before restarting |
| Order still open more than five seconds after a successful cancel request | Fatal | Stop and attempt contract cancel-all |
| Sweep deadline exceeded or create outcome unresolved | Cleanup unverified | Check the account directly for resting orders and fills |

## Timestamps

`send_start_ts` follows signing. For a successful HTTP exchange, `send_done_ts` includes the response round trip. A create acknowledgment uses local observation time. Order status uses `updatedTime` and fills use `createdTime` for `venue_ts`. Polling delay contributes to the time between execution and local observation. See [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps).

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
