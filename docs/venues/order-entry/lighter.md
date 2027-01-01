# Lighter Order Entry

Live trading on Lighter, an exchange that runs its order book on its own blockchain.
Monte trades its perpetuals. Each order or cancel is a transaction signed with a Lighter
API key, sent over a WebSocket, with no gas. Order updates, fills and transaction
results come back over a WebSocket too.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`LIGHTER.MONUSDCP`, `market_index: 91`) · spot markets refused |
| **Transport** | WebSocket sends (`jsonapi/sendtx`, `jsonapi/sendtxbatch`) and account subscriptions (`account_orders`, `account_all_trades`, `account_tx`). REST for startup cancels and final sweeps (`lighter-oe` worker) |
| **Auth & gas** | Private key of a dedicated API key: ECDSA (32 bytes), or Schnorr over ECgFp5 (40 bytes), which Lighter [deprecates on 15 January 2027](https://docs.lighter.xyz/developers/integration-guides/ecdsa-api-keys) · no gas |
| **Order types** | Limit `Gtc`, post-only, `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (client order index, pre-ack cancels supported, nonce-ordered) |
| **Native modify** | No (`price_change_mode: modify` refused) |
| **Fills** | `account_all_trades` WebSocket stream |
| **Fees** | Reported per trade (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Uses the account's existing margin mode and leverage on Lighter; starting position read from account |
| **Startup** | Cancels own market; resting orders on another market stop startup |
| **Shutdown** | One `CancelAllOrders` for the market (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Renews the connection every 6 h. After a disconnect, re-reads each nonce, cancels our outstanding orders, then settles orders and trades and checks the position |
| **Market data** | [Lighter Market Data](../market-data/lighter.md) |

::: warning Watch out
- **Use a Premium account.** A Standard account can send only [40 transactions per 60 s](https://docs.lighter.xyz/developers/reference/rate-limits), and its cancels are delayed by 300 ms, so stale quotes stay exposed. Monte's defaults assume Premium. See [Account tiers](#account-tiers).
- **You can run out of Volume Quota.** On Plus and Premium, each new order spends 1 unit of an allowance that fills earn back. New accounts start with 1,000. See [Volume Quota](#volume-quota).
- **On one API key, an order that takes liquidity holds up the cancels behind it.** Transactions on a key run in nonce order, and a batch waits for its slowest. On Premium, a taking order (IOC, market or non-post-only GTC) waits 140 ms, while cancels and post-only orders wait 0 ms. Use [separate maker and taker keys](#separate-maker-and-taker-keys) to avoid this.
- **Small markets can have large minimum sizes.** For example, each MON order must be at least 250 MON and at least 10 USDC.
- **Give each strategy its own account and API keys.** Use key indexes 5–254, and restrict keys to markets and IPs (`setApiKeyRestrictions`). The wallet lock claims the account and each key.
- **Never resume a live bot from a memory snapshot, or run a clone of one.** Two copies can sign with the same secret number, which leaks the API key. A normal restart is safe. See [Nonces](#implementation-notes).
- **Lighter refuses some jurisdictions.** Check that yours is allowed.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order indexes** | Chosen before sending (`run_start_ms * 100 + counter`). Cancels name them |
| **Pre-ack cancels** | Supported. If the order is still queued, both are removed locally, which saves nonces and rate limit. If it was sent, the cancel queues behind it, and nonce order means it can never overtake it |
| **Batching** | Up to 50 transactions per batch and key, individual cancels first |
| **In-flight limit** | 16 transactions per key can await replies at once. When none are waiting, one batch can use the full batch size |
| **Speed bumps** | Lighter delays some transactions before they run. The delay depends on the [account tier](#account-tiers) |
| **Post-only** | An order that would cross is canceled (`canceled-post-only`). It counts toward the [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | The unfilled remainder is reported as `Expired` |
| **Margin cancellation** | Lighter can cancel the rest of a partly filled order for lack of margin (`canceled-margin-not-allowed`). The worker waits for the trades and reports the fills before expiring the remainder, including after a reconnect |
| **Modify** | Refused (`price_change_mode: modify`). See [Why there is no modify](#why-there-is-no-modify) |
| **Price grid** | `tick_size` must be a multiple of `10^-price_decimals` (0.00001 on MON, about 10 bps). A price off the tick is rejected locally, never rounded |
| **Size & notional limits** | Whole steps of `10^-size_decimals` (0.1 MON), at least `min_base_amount` (250 MON), and worth at least `min_quote_amount` (10 USDC). See [Size checks](#size-checks) |
| **Rate limits** | Monte does not pace requests. A refusal (WebSocket code `23000`, HTTP `429`) becomes `rate_limited`, and the strategy backs off |

### Account tiers

A **speed bump** is a delay Lighter adds before a transaction runs. A *taking* order is
an IOC, a market order or a non-post-only GTC.

| Tier | Post-only | Cancels | Taking orders | Maker / taker fee |
| --- | --- | --- | --- | --- |
| **Premium** | 0 ms | 0 ms | 140 ms | 0.4 / 2.8 bps |
| **Plus** | 0 ms | 300 ms | 300 ms | 1.5 / 1.5 bps |
| **Standard** | 0 ms | 300 ms | 300 ms | 0 / 0 bps |

- **Premium** allows 4,000–72,000 sends per minute.
- **Standard** allows 40 sends per 60 s for each L1 address (the Ethereum address that
  owns the account), shared by its sub-accounts. Sends also count toward its 60 REST
  requests per minute.

### Volume Quota

On Plus and Premium, some transactions spend
[Volume Quota](https://docs.lighter.xyz/developers/reference/volume-quota), an allowance
that trading earns back.

- **What spends 1:** each `CreateOrder`, `ModifyOrder`, `CancelAllOrders` and
  `CreateGroupedOrders`.
- **What is free:** a single `CancelOrder`, and one `sendTx` every 15 s.
- **Starting amount:** 1,000 for a new account, shared across sub-accounts under the
  same L1 address.
- **Earning more:** fills earn 1 per $2 traded, or 1 per $1 on the
  [markets Lighter lists](https://docs.lighter.xyz/developers/reference/volume-quota#markets-earning-at-1-usd-per-quota),
  up to 15M.
- **Buying more:** `POST /api/v1/buyVolumeQuota` at 0.0005 USDC each, up to 30M.
- **In a backtest:** to see this cost, set
  [`order_quota`](../../reference/config-schema.md#order-quota) to
  `{"LIGHTER": {"earned_per_quote": 0.5, "price_quote": 0.0005, "free_every_s": 15}}`.
  Give the markets that earn 1 per $1 a rate of `1` in `earned_per_quote_by_instrument`.

### Size checks

The worker refuses an order off the size grid or under a minimum without sending it.
This is a local check, and three in a row stop the strategy. Simulation reads the same
limits from the market definition.

### Why there is no modify

Lighter's `ModifyOrder` keeps the same order index. The order manager needs the old
order (parent) and the new one (child) to have separate IDs. On Standard and Plus a
modify also waits as long as a cancel.

## Fills and Fees

- **Acceptance:** an order counts as accepted on its first `account_orders` update (`open`) or its first trade.
- **Fills** come from `account_all_trades`, and each trade ID counts once. Each fill names our client order index.
- **Order end:** the last order update gives the quantity filled, and the order ends once its trades add up to that. If Lighter cancels an order we did not ask it to, it is reported as `Expired`. One example is self-trade prevention (STP), which stops us trading with ourselves.
- **Fees** are computed from each trade: its maker or taker rate (in millionths) × notional. `maker_fee_bps` and `taker_fee_bps` are refused.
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

- **Margin mode & leverage:** whatever is set on the Lighter account. Monte does not change them.
- **One account, one strategy:** use sub-accounts to isolate strategy positions.
- **Starting position:** read from the account (`GET /api/v1/account`); see [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

Startup, before any order:

1. Reads the market from `orderBooks`, and checks `instrument` and `tick_size`.
2. Checks that each public key is registered on Lighter (`apikeys`). For a maker and taker pair, also checks the maker-only restrictions.
3. Reads each key's transaction nonce (`nextNonce`).
4. Lists active orders across all markets (`accountActiveOrders`). Cancels this market's orders by index and reads the list again. Any order on another market stops startup.
5. Reads the starting [account position](../../operations/live-strategies.md#position-at-startup).
6. Reads recent trades (`trades`) within the recovery lookback window and remembers them (`seen_trades`), so that reconnect recovery ignores fills from an earlier run.
7. Opens a WebSocket per key. The primary socket subscribes to `account_orders` (this market), `account_all_trades`, and `account_tx` using a signed auth token.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Sweeps the market. Cancels for outstanding taker GTC orders queue behind them on their own key |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Re-reads `nextNonce` and sweeps the market. Also sweeps on the taker key if a taker GTC is outstanding |

## Failures and Recovery

The **sequencer** is the Lighter service that puts transactions in order and runs them.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **API-refused batch** | Reject | Uses up no nonce: the orders are rejected and the next batch reuses the nonces. A cancel refused along with a placement is reported as rolled back and goes again alone |
| **Nonce refusal or sequencer-dropped transaction** | Reject | Rejects the affected orders and re-reads `nextNonce` |
| **Transaction applied with an error** (duplicate client order index, invalid price) | Reject | Uses up the nonce and rejects the order |
| **Rate limits / Volume Quota** (WebSocket `23000`, HTTP `429`) | Backoff | Reported as `rate_limited`, so the strategy backs off |
| **6-hour connection renewal** | Seamless on success | Opens a new connection before closing the old one. See [below](#connection-renewal) |
| **Lost or silent WebSocket, or unknown send outcome** | Recoverable | Reconnects, cancels, and settles orders, trades and position. See [below](#recovering-from-a-disconnect) |
| **Unknown fill or unexplained update/trade** | Fatal | Re-reads `nextNonce`, sends `CancelAllOrders` for the market, and stops |
| **Account liquidation or deleverage** (Lighter closes some of our position itself) | Fatal | Sends `CancelAllOrders` and stops. Fills against another account's liquidation are normal |
| **WebSocket error or refused signature** | Fatal | Sends `CancelAllOrders` and stops |
| **Unsettled order or position mismatch** | Fatal | Sends `CancelAllOrders` and stops |

### Connection renewal

Every 6 hours the worker replaces the primary connection, the only one that renews. It
subscribes on the new socket, pings the old one, and applies the old one's updates until
it closes. The ping, the remaining updates and the close share a five-second deadline.

The worker instead reconnects and reconciles orders and fills if:

- the old socket closes before the matching reply to the ping (Pong);
- the transport fails;
- a WebSocket envelope cannot be decoded; or
- the deadline expires.

Explicit venue errors and invalid account updates remain fatal.

### Recovering from a disconnect

The worker:

1. Rejects queued unsent placements, and new submits during recovery, as
   `Reconnecting`. These apply cooldowns only.
2. Reconnects and re-reads `nextNonce`.
3. Cancels our orders: by client ID with split keys, or with `CancelAllOrders` on a
   single key.
4. Checks the transaction outcomes of placements that were never acknowledged.
5. Settles orders from order and trade history, and checks the position against the
   trades.

### Recovering a submission without a reply

If the connection drops while Monte is placing an order, an empty order book
alone cannot tell Monte whether the placement failed or could still execute.
Two kinds of evidence can.

**The placement's own result.** Monte looks for the signed transaction's hash in the
`account_tx` stream and, on retries, in
[transaction history](https://docs.lighter.xyz/api/transactions/tx).

- A dropped placement, or one applied with an error, proves rejection.
- If a report confirms execution but omits the application result, Monte waits for
  more evidence.
- Conflicting success and error reports stop recovery.

**A cancel that used the same nonce.** Suppose the placement used transaction sequence
number (nonce) 40. If Lighter confirms it applied a cancel with nonce 40 on the
**same API key**, the placement cannot have executed. Even a cancel applied with an
"order not found" error
[consumes the nonce](https://docs.lighter.xyz/developers/getting-started/core-concepts#nonce).

- A send receipt or a change in the next nonce alone cannot identify which transaction
  executed.
- If the same reconciliation pass reports both a dropped placement and an applied
  cancel, Monte uses the placement report for the rejection reason and timestamp.
- If a recovery cancel drops, Monte reads the affected key's next nonce again before
  signing another batch.

**Limits on lookups.** Lookups share the account's REST allowance, so Monte limits them:

- Between order reads, it looks up at most eight hashes concurrently. It starts at most
  50 lookups per recovery episode.
- Each round prioritizes one hash per unresolved order. Monte prefers a cancel that
  used the placement's nonce on the same key, and checks accepted cancels before those
  with lost replies. Retries can exhaust the budget before every order gets a lookup.
- A server error (HTTP 5xx) or an unreadable success response leaves the cancel
  eligible for lookup, because Lighter may already have applied it.
- Monte skips explicitly refused requests, including HTTP 429 responses to submissions,
  and hashes with known final results.
- A rate-limit response to a lookup stops further optional lookups for that episode.
  Required order, trade and position checks continue.
- The cap applies separately to each strategy. Simultaneous recoveries can still exhaust
  the [shared REST allowance](https://docs.lighter.xyz/developers/reference/rate-limits).

**Before resuming,** Monte verifies open orders, trades and the account position. It
checks late transaction reports even after an order leaves the book. Monte stops if two
distinct transactions appear to have consumed a tracked placement's nonce on its key, or
if any order remains unresolved at the deadline.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the signed batch to the WebSocket (`jsonapi/sendtx` or `jsonapi/sendtxbatch`) |
| `answer_observed_ts` | When the worker had the order update, trade, or transaction outcome |
| `venue_ts` | An order update's `transaction_time` or a trade's `timestamp`. None for a refused transaction, unless recovery looks it up and finds its `transaction_time` |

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

How the two keys work together:

- **Separate per key:** WebSocket, queue, nonce and in-flight limit. A nonce refusal
  only blocks the affected key.
- **Shared:** client order IDs, account subscriptions, position, fill deduplication and
  risk checks.
- **Writes:** each socket writes independently with a 10-second deadline. A failed or
  timed-out write pauses both paths for account reconciliation.
- **Recovery:** each key cancels only its own pre-disconnect orders by client ID, so a
  late cancel cannot remove fresh quotes.
- **An IOC lost in a disconnect:** an IOC never rests, so Monte first checks order and
  trade history for its outcome. If that read does not settle it, the IOC may have been
  lost with the connection, and Monte cancels it too: a cancel that uses its nonce
  [proves it never executed](#recovering-a-submission-without-a-reply).
- **Orders never switch keys** to work around a failure.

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
- **Signature nonce `k`:** a secret number used once per signature. Using one `k` for two messages leaks the API key (as happened in unofficial Lighter signers in Nov 2026).
  - *Ready ahead of time:* each key keeps 16 nonces ready, with the curve arithmetic that does not depend on the order already done, and refills them in the background. Each is a hash of the key, a seed drawn at startup, a counter, and 32 OS random bytes.
  - *When none is ready:* a Schnorr key computes `SHA3-512(domain, key, message, 32 OS random bytes) mod n`, and an ECDSA key derives the nonce from the key and message (RFC 6979). Auth tokens from an ECDSA key always use RFC 6979.
  - *Repeat check:* every nonce is checked against recent ones (the last million for a Schnorr key, the last 4,096 for an ECDSA key) and a repeat is refused, except RFC 6979 nonces, which repeat only for the same message.
  - *Snapshots and clones:* never resume a live bot from a memory snapshot or run a clone of one. Both copies hold the same unused nonces, and neither can see the other use them. A normal restart is safe.

Lighter verifies signatures, and refusing one stops the venue. Transactions and auth tokens match the official signer byte for byte, apart from signatures made with random nonces.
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
