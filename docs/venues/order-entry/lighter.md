# Lighter Order Entry

Live trading on Lighter perpetuals using transactions signed with an ECDSA or Schnorr API key over WebSocket with real-time order and trade updates over WebSocket, and no gas.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`LIGHTER.MONUSDCP`, `market_index: 91`) · spot markets refused |
| **Transport** | WebSocket `jsonapi/sendtx` and `jsonapi/sendtxbatch` + account subscriptions (`account_orders`, `account_all_trades`, `account_tx`; `lighter-oe` worker) |
| **Auth & gas** | Dedicated API key private key: ECDSA (32 bytes), or Schnorr over ECgFp5 (40 bytes), which Lighter [deprecates on 15 January 2027](https://docs.lighter.xyz/developers/integration-guides/ecdsa-api-keys) · no gas |
| **Order types** | Limit `Gtc`, post-only, `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (client order index, pre-ack cancels supported, nonce-ordered) |
| **Native modify** | No (`price_change_mode: modify` refused) |
| **Fills** | `account_all_trades` WS stream |
| **Fees** | Reported per trade (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Uses account's existing margin mode and leverage on Lighter; starting position read from account |
| **Startup** | Cancels own market; resting orders on another market stop startup |
| **Shutdown** | One `CancelAllOrders` for the market (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | 6 h proactive renewal; disconnects re-read each nonce, cancel outstanding orders, settle orders/trades, verify position |
| **Market data** | [Lighter Market Data](../market-data/lighter.md) |

::: warning Watch out
- **Use a Premium account and watch Volume Quota:** Premium (0.4 / 2.8 bps, 0 ms cancel delay, 4,000–72,000 sends/min) is assumed by defaults; Standard is capped at [40 sends per 60 s](https://docs.lighter.xyz/developers/reference/rate-limits) per L1 address, shared by its sub-accounts (sends also count toward its 60 REST requests/min), with a 300 ms cancel/taker delay. On Plus/Premium, every `CreateOrder`, `ModifyOrder`, `CancelAllOrders`, and `CreateGroupedOrders` spends 1 [Volume Quota](https://docs.lighter.xyz/developers/reference/volume-quota) (single `CancelOrder` is free; 1 `sendTx`/15 s is free). New accounts start at 1,000 quota (shared across sub-accounts under the same L1 address); fills earn 1/$1 on most markets (1/$2 on BTC/ETH/SOL/majors, up to 15M), or buy via `POST /api/v1/buyVolumeQuota` at 0.0005 USDC/quota (up to 30M).
- **Single API key head-of-line blocking:** transactions on one API key execute in nonce order and a batch waits for its slowest tx. On Premium, taking orders (IOC, market, non-post-only GTC) hit a 140 ms speed bump while cancels/post-only have 0 ms, so a taking order blocks cancels behind it on the same key.
- **Large minimum sizes on small markets:** e.g. MON requires ≥ 250 MON and ≥ 10 USDC per order.
- **Dedicated keys:** use indexes 5–254. The wallet lock claims the account and each key. Restrict keys to markets and IPs (`setApiKeyRestrictions`). Some jurisdictions are refused.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order indexes** | Assigned before send (`run_start_ms * 100 + counter`); cancels name it. Nonce ordering guarantees pre-ack cancels never overtake their placement |
| **Pre-ack cancels** | Cancelling a queued unsent order removes both locally (saving nonces and REST budget); cancelling an in-flight order queues behind it in nonce order |
| **Batching** | Per-key batches of up to 50 transactions, individual cancels first |
| **In-flight limit** | Each key pipelines up to 16 transactions. The first batch can use the full batch size. |
| **Speed bumps** | **Premium:** 0 ms cancels/post-only, 140 ms taking (IOC, market, non-post-only GTC). **Standard / Plus:** 0 ms post-only, 300 ms cancels and taking. |
| **Post-only** | Crossing post-only is cancelled (`canceled-post-only`) and counted toward [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | Unfilled remainder maps to `Expired` |
| **Margin cancellation** | If `canceled-margin-not-allowed` reports a partial fill, the worker waits for the trades and publishes the fills before expiring the remainder, including after a reconnect. |
| **Modify** | Refused (`price_change_mode: modify`): `ModifyOrder` reuses the order index (incompatible with order manager's parent/child) and waits as long as a cancel on Standard/Plus |
| **Price grid** | `tick_size` must be a multiple of `10^-price_decimals` (0.00001 on MON, ~10 bps); off-tick rejected locally, never rounded |
| **Size & notional limits** | Whole steps of `10^-size_decimals` (0.1 MON), ≥ `min_base_amount` (250 MON), and ≥ `min_quote_amount` (10 USDC). Off-grid or under-min fails fast (local check; 3 in a row stop strategy; simulation reads same limits from market definition) |
| **Send times** | `send_start_ts` (after signing) and `send_done_ts` (after the WebSocket send) per batch ([Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)) |
| **Rate limits** | No local pacing; WS code `23000` and HTTP `429` map to `rate_limited` → strategy backoff |

## Fills and Fees

- **Acceptance:** `account_orders` (`open`) update or the order's first trade accepts the order.
- **Fills:** from `account_all_trades`, deduplicated by trade ID, always naming our client order index.
- **Order end:** terminal update reports filled quantity; order ends once trades add up to it. Unrequested cancels (e.g. STP) map to `Expired`.
- **Fees:** computed from each trade's maker/taker rate (in millionths) × notional (`maker_fee_bps` / `taker_fee_bps` refused).
- **Simulation tiers (`account_type`):**

  `account_type` sets the simulated fees. Monte does not add the tier's speed
  bump, so include it in the
  [latency model](../../concepts/execution-and-simulator-semantics.md#latency-parameters).

  | `account_type` | Maker / Taker bps | Speed bump |
  | --- | --- | --- |
  | `"premium"` *(default)* | `0.4` / `2.8` | +140 ms on taking orders |
  | `"plus"` | `1.5` / `1.5` | +300 ms on cancels and taking orders |
  | `"standard"` | `0` / `0` | +300 ms on cancels and taking orders |

## Position and Margin

- **Margin mode & leverage:** inherited from the Lighter account; adapter does not change them.
- **One account, one strategy:** use sub-accounts to isolate strategy positions.
- **Starting position:** read from the account (`GET /api/v1/account`); see [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

Startup, before any order:

1. Reads market from `orderBooks`, verifies `instrument` and `tick_size`.
2. Verifies each public key on Lighter (`apikeys`) and checks maker-only restrictions for a split pair.
3. Reads each key's transaction nonce (`nextNonce`).
4. Lists active orders across all markets (`accountActiveOrders`): any order on another market stops startup; cancels this market's orders by index and re-reads.
5. Reads starting [account position](../../operations/live-strategies.md#position-at-startup).
6. Reads recent trades (`trades`) within the recovery lookback window to seed `seen_trades` so reconnect recovery ignores prior-run fills.
7. Opens a WebSocket per key. The primary socket subscribes to `account_orders` (this market), `account_all_trades`, and `account_tx` using a signed auth token.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Sweeps the market and queues cancels behind outstanding taker GTC orders on their own key |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Re-reads `nextNonce` and sweeps the market, also sweeping on the taker key if a taker GTC is outstanding |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **API-refused batch** | Reject | Consumes no nonce; orders rejected and next batch reuses nonces. A cancel refused with a placement is reported as rolled back and goes again alone |
| **Nonce refusal or sequencer-dropped tx** | Reject | Rejects affected order(s) and re-reads `nextNonce` |
| **Applied tx error** (duplicate cloid, invalid price) | Reject | Consumes nonce and rejects order |
| **Rate limits / Volume Quota** (WS `23000`, HTTP `429`) | Backoff | `rate_limited` → strategy backoff |
| **6-hour connection renewal** | Seamless on success | Only the primary renews. After subscribing on the new socket, the worker pings the old socket and applies updates until it closes. The probe, drain and close share a five-second deadline. The worker reconnects and reconciles orders and fills if the old socket closes before the matching Pong, the transport fails, a WebSocket envelope cannot be decoded, or the deadline expires. Explicit venue errors and invalid account updates remain fatal |
| **Lost/silent WS or unknown send outcome** | Recoverable | Rejects queued unsent placements and new submits during recovery as `Reconnecting` (cooldowns only), reconnects, re-reads `nextNonce`, cancels by client ID on split keys or uses `CancelAllOrders` on a single key, checks transaction outcomes for unacknowledged placements, settles orders from order and trade history, and verifies position against trades |
| **Unknown fill or unexplained update/trade** | Fatal | Re-reads `nextNonce`, sends `CancelAllOrders` for the market, and stops |
| **Account liquidation or deleverage** | Fatal | Sends `CancelAllOrders` and stops (fills against another account's liquidation are normal) |
| **WS error or refused signature** | Fatal | Sends `CancelAllOrders` and stops |
| **Unsettled order or position mismatch** | Fatal | Sends `CancelAllOrders` and stops |

### Recovering a submission without a reply

If the connection drops while Monte is placing an order, an empty order book
alone cannot tell Monte whether the placement failed or could still execute.
Monte checks the signed transaction hashes against the `account_tx` stream
and, on retries, [transaction history](https://docs.lighter.xyz/api/transactions/tx).
A dropped placement or a placement applied with an error proves rejection.
If a report confirms execution but omits the application result, Monte
waits for more evidence. Conflicting success and error reports stop recovery.

Between order reads, Monte looks up at most eight hashes concurrently and
starts at most 50 lookups per recovery episode. Each round prioritizes one
hash per unresolved order. Monte prefers a cancel that used the placement’s
nonce on the same key, checking accepted cancels before those with lost
replies. Retries can exhaust the budget before every order gets a lookup.
A server error (HTTP 5xx) or an unreadable success response leaves the
cancel eligible for lookup because Lighter may already have applied it.
Monte skips explicitly refused requests, including HTTP 429 responses to
submissions, and hashes with known final results.
A rate-limit response to a lookup stops further optional lookups for that
episode. Required order, trade and position checks continue.
The cap applies separately to each strategy. Simultaneous recoveries can
still exhaust the [shared REST allowance](https://docs.lighter.xyz/developers/reference/rate-limits).

A recovery cancel can also prove rejection. For example, suppose the
placement used transaction sequence number (nonce) 40. If Lighter confirms
it applied a cancel with nonce 40 on the **same API key**, the placement
cannot have executed. Even a cancel applied with an “order not found” error
[consumes the nonce](https://docs.lighter.xyz/developers/getting-started/core-concepts#nonce).
A send receipt or a change in the next nonce alone cannot identify which
transaction executed. If the same reconciliation pass reports both a
dropped placement and an applied cancel, Monte uses the placement report
for the rejection reason and timestamp. If a recovery cancel drops, Monte
reads the affected key’s next nonce again before signing another batch.

Before resuming, Monte verifies open orders, trades and the account
position. It checks late transaction reports even after an order leaves
the book. Monte stops if two distinct transactions appear to have consumed
a tracked placement’s nonce on its key, or if any order remains unresolved
at the deadline.

## Configuration

```json
{
  "strategy_id": "Strategy:lighter_mon",
  "venue": {
    "type": "Lighter",
    "instrument": "LIGHTER.MONUSDCP",
    "tick_size": 0.00001,
    "market_index": 91,
    "account_index": 12345,
    "api_key_index": 4,
    "max_order_quantity": 5000,
    "max_order_quote_notional": 100
  }
}
```

### Separate maker and taker keys

On Premium, replace the venue's `api_key_index` and `private_key_env` with
this field. Keep the same account, market and order limits.

```json
{
  "api_keys": [
    {"role": "taker", "api_key_index": 5, "private_key_env": "STRATEGY_PRIVATE_KEY"},
    {"role": "maker", "api_key_index": 6, "private_key_env": "STRATEGY_MAKER_PRIVATE_KEY"}
  ]
}
```

Configure the maker key as maker-only on Lighter first. Monte reads
`getMakerOnlyApiKeys` at startup and refuses reversed or missing restrictions.
It never changes them. The unrestricted key handles every non-post-only order,
including emergency IOCs. Each cancel follows its original order's key even
before acknowledgement. Use cancel and submit for replacements.

The worker maintains a WebSocket, queue, nonce and in-flight limit per key.
Both keys share client order IDs, account subscriptions, position, fill
deduplication and risk checks. A nonce refusal only blocks the affected key.
Each socket writes independently with a 10-second deadline. A failed or
timed-out write pauses both paths for account reconciliation. During
recovery, each key cancels only its own pre-disconnect orders by client ID.
An IOC never rests, so Monte first checks order and trade history for its
outcome. If that read does not settle it, the IOC may have been lost with the
connection, and Monte cancels it too: a cancel that uses its nonce
[proves it never executed](#recovering-a-submission-without-a-reply).
A late cancel cannot remove fresh quotes. Orders never switch keys to work
around a failure.

A single `generic` entry can sign both types on one connection. Startup
rejects a maker-only `generic` key before cancelling resting orders.
Legacy single-key configurations using `api_key_index` skip this restriction
check.

For replay, set `simulator.order_entry_mode` in `simulation.json` to
`"split_maker_taker"` for the pair or `"single_key"` (default) for one key.
Simulation needs no credentials.

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `market_index` | Yes | — | Market index (`91` for MON perp), matching recorded instruments; spot markets refused |
| `account_index` | Yes | — | Account traded (`accountsByL1Address`; first is master) |
| `api_key_index` | Single key | — | Legacy key index (4–254) |
| `api_keys` | Alternative | — | One generic key or one maker and one taker (5–254) |
| `tick_size` | Yes | — | Whole multiple of `10^-price_decimals` |
| `private_key_env` | Single key | `STRATEGY_PRIVATE_KEY` | Env var holding the API key's private key in `--secrets-env` |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys refused |

### Account & funding

- Deposit USDC collateral first and switch tier to Premium (`changeAccountTier` or app; [fees and tiers](https://docs.lighter.xyz/trading/trading-fees)).
- Register dedicated API keys per strategy (`ChangeECDSAPubKey`, or `ChangePubKey` for a Schnorr key, signed once with the account's Ethereum key); it can trade but not withdraw. Restrict keys to markets and IPs (`setApiKeyRestrictions`).

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/lighter/`: `live.rs`, `live/`, `orders.rs`, `orders/`, `signing.rs` (Schnorr over ECgFp5), `signing/ecdsa.rs`, `signing/refill.rs`, `tx.rs`, `units.rs`, `order_entry_tests.rs` · shared market def: `crates/venues/src/lighter.rs` |
| Capabilities (`LIGHTER`) | `client_order_ids: true`, `modify: Unsupported`, `fills_report_fees: true`, `cancel_all: true` (`CancelAllOrders` scoped to market) |
| Tests | Local fake Lighter stand-in in `order_entry_tests.rs` + `#[ignore]` mainnet test `live_venue_reports_each_order_a_cancel_all_removes` |

::: details Nonces
Two nonces must never repeat, and neither does:

- **Transaction nonce:** per-API-key sequence from `nextNonce` at startup and one counter thereafter. Refusals consuming no nonce return them; anything leaving it unknown (nonce refusal, dropped tx, disconnect) re-reads `nextNonce` before the next batch. The read starts as soon as nothing sent on the key is still executing, so the next order rarely waits for it. If this early read fails or takes over 1 s, Monte reads again when an order needs the nonce; only a failure of that read reconnects.
- **Signature nonce `k`:** sharing `k` across messages leaks the API key (as happened in unofficial Lighter signers in Nov 2026). Each key keeps 16 nonces ready, with the curve arithmetic that does not depend on the order already done, and refills them in the background. Each is a hash of the key, a seed drawn at startup, a counter, and 32 OS random bytes. When none is ready, a Schnorr key computes `SHA3-512(domain, key, message, 32 OS random bytes) mod n`, and an ECDSA key derives the nonce from the key and message (RFC 6979). Every nonce is checked against recent ones (the last million for a Schnorr key, the last 4,096 for an ECDSA key) and a repeat is refused, except RFC 6979 nonces, which repeat only for the same message. Auth tokens from an ECDSA key always use RFC 6979. Never resume a live bot from a memory snapshot or run a clone of one: both copies hold the same unused nonces, and neither can see the other use them. A normal restart is safe. Signatures are verified by the venue (refusal stops the venue). Transactions and auth tokens match the official signer byte for byte, apart from signatures made with random nonces.
:::

::: details Checked live (as of 2026-11-28)
Written 2026-11-28; real orders have since traded through the adapter so some "not yet checked" items may have been exercised.

**Checked on mainnet at minimum size (`live_venue_reports_each_order_a_cancel_all_removes`):**
- Startup market/tick, API key vs. account key, and position checks.
- Post-only orders signed by our signer, accepted/acked on `account_orders` with client order index.
- Shutdown `CancelAllOrders` and per-order `canceled` updates.

**Not yet checked live as of 2026-11-28:**
- ECDSA API keys, added since.
- Refusal body/HTTP status, HTTP 429 rate-limited send, and hash equality.
- `account_all_trades` / `account_tx` payloads (`client_order_index`, fee rates, `event_info.ae`).
- Fills and position, `canceled-post-only`, partial IOC fills, reject texts.
- Single-order cancel, startup sweep, disconnect recovery, 6-hour renewal, and recovery pagination (`accountInactiveOrders`, `trades`, `account` position fields).
:::
