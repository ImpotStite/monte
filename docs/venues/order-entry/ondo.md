# Ondo Perps Order Entry

Live limit orders on Ondo Perps, an exchange that matches orders off-chain, in USD
perpetuals. Orders go as signed REST requests. Order updates, fills and liquidations
come back on a private WebSocket.

| | |
| --- | --- |
| **Products & IDs** | USD perpetuals (`BTC-USD.P` → `ONDO.BTCUSDP`) |
| **Transport** | REST requests and a private WebSocket for updates, on the `ondo-oe` worker |
| **Auth & gas** | API key and HMAC-SHA256 secret (`ONDO_API_KEY`, `ONDO_API_SECRET`). No gas |
| **Order types** | Limit GTC, post-only GTC and IOC |
| **Client order IDs** | Not used. Cancels name the venue's `orderId`, so they must wait for the ack (no pre-ack cancels) |
| **Native modify** | Unsupported by the adapter. Cancel and submit to change a quote |
| **Fills** | `fillsPerps` on the private stream gives price, quantity and maker status |
| **Fees** | Reported per fill, net of rebate (`fills_report_fees = true`) |
| **Position & margin** | Signed base position, USD wallet balance and available margin |
| **Startup** | Checks market and account, cancels resting orders in the configured market and checks they are gone |
| **Shutdown** | Individual cancels with 15 seconds of grace, then a market-wide sweep and a final check of fills and position |
| **Dead-man switch** | None configured by the adapter |
| **Reconnect & recovery** | Does not reconnect. Losing the private stream stops trading and triggers a REST sweep. Verify the account before restarting |
| **Market data** | [Ondo Perps Market Data](../market-data/ondo.md) |

::: warning Watch out
- **Give each market its own account and API key.** If something else changes a resting order's price or size, the worker does not notice.
- **A lost connection can leave orders on the book.** The worker sweeps over REST, so if REST is also down, orders stay live.
- **This has never run against Ondo's live private API.** Private order entry has only been tested against a fake venue.
- **A slow request delays everything behind it, including cancels.** Only one order or cancel request is in flight at a time.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

- **Submit:** `POST /v1/perps/orders`.
- **Cancel:** by `orderId`. To change a price, cancel and submit a new order.
- **Price and size:** startup checks the tick against `quoteIncrement`. Size must be a whole positive multiple of `baseIncrement`.
- **Two-second deadline:** Ondo must start matching an order within two seconds of the strategy's request. An order still waiting in our queue by then is rejected without being sent. The deadline does not limit resting: a GTC order can stay on the book past it.
- **In-flight limit:** one order request at a time. Private updates and heartbeat checks continue while a request is pending.

## Fills and Fees

`fillsPerps` gives each fill's ID, price, size, fee, any rebate, and whether we were the
maker. Monte records the fee minus the rebate. The default maker and taker rates are 2 and
5 bps.

## Position and Margin

The adapter reads the signed base quantity from the account's positions, and reports wallet
balance and available margin. It leaves leverage unchanged.

## Startup and Shutdown

Startup:

1. Locks the API key fingerprint and account ID, so that no other strategy on the host can use them.
2. Checks that the key belongs to the configured account.
3. Reads every page of open orders. Cancels those in the configured market and checks they are gone.
4. Refuses to trade if the account has orders in another market, running TWAPs (large orders sent in slices over time), or position stops.

While running, the worker reports a cancel or expiry only after all of the order's reported
fills have arrived. If the venue removes an order we did not cancel, its remaining quantity
is reported as expired.

Shutdown, once the runtime closes the command queue:

1. The worker finishes the request in flight and skips those not yet sent, including individual cancels.
2. It sweeps the configured market.
3. It checks that the final position equals the starting position plus the fills it saw.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Invalid tick, invalid size, or post-only IOC** | Reject | Refused before sending |
| **Ondo refuses an order** | Reject | Reported by kind of refusal. Trading continues, except that a refusal because the account is in liquidation stops and sweeps |
| **A gap in private message numbers, a lost session, or a REST reply that leaves the outcome unknown** | Fatal | Stops and sweeps |
| **Unknown fill, liquidation, or a position that still does not match the fills when checked again** | Fatal | Stops and sweeps |

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` when the REST request is dispatched. `send_done_ts` stays empty: the HTTP client does not report when the write finished |
| `answer_observed_ts` | When the worker had the REST body or private frame |
| `venue_ts` | The venue's creation, cancellation or fill time, when available |

## Configuration

Use the following `runtime.json` venue block with the account ID from `GET /v1/account`.

```json
{
  "venue": {
    "type": "Ondo",
    "account_id": "123456789",
    "instrument": "ONDO.BTCUSDP",
    "market": "BTC-USD.P",
    "tick_size": 1
  }
}
```

### Config fields

| Field | Required | Meaning |
| --- | --- | --- |
| `type` | Yes | `Ondo` |
| `account_id` | Yes | Numeric account ID as a string. The API key must belong to this account. |
| `market` | Yes | Native perpetual market ID, such as `BTC-USD.P` |
| `instrument` | Yes | Matching Monte instrument, such as `ONDO.BTCUSDP` |
| `tick_size` | Yes | Positive price tick matching `quoteIncrement` |
| `api_key_env`, `api_secret_env` | No | Environment variable names for the credentials below |
| `max_order_quantity` | No | Per-order quantity cap in base units |
| `max_order_quote_notional` | No | Per-order notional cap in USD |

### Secrets (`secrets.env`)

| Default environment variable | Override field | Value |
| --- | --- | --- |
| `ONDO_API_KEY` | `api_key_env` | Full API key ID including its prefix |
| `ONDO_API_SECRET` | `api_secret_env` | Full signing secret including its prefix |

For multiple Ondo markets, set distinct credential variable names per venue. Configuration validation rejects repeated account IDs and API key variable names. Startup also checks the resolved key fingerprints.

## Implementation Notes

::: details Signing
REST signs the millisecond timestamp, method, request path including query and exact body. WebSocket login signs the timestamp and `ondo_perps_ws_login`. See [API key authentication](https://docs.ondoperps.xyz/api-reference/api_key_authentication) and the [REST specification](https://docs.ondoperps.xyz/api-reference/rest-spec.json).
:::
