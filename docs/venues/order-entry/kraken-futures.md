# Kraken Futures

Live trading on Kraken Futures, Kraken's derivatives market. Each worker trades a single
linear perpetual, priced and settled in USD. Orders go over Kraken’s [Unified
WebSocket](https://docs.kraken.com/exchange/api-reference/unified-websocket). Fills and
position updates come back on two of its private channels, `executions` and `positions`.

## At a Glance

| Property | Value |
| --- | --- |
| Venue | `Kraken` |
| Orders | GTC, post-only GTC and IOC limits |
| Price changes | `cancel_and_submit` |
| Position | Signed base size from `positions` |
| Market data | [Kraken Futures](../market-data/kraken-futures.md) |

::: warning Watch out
- **Live order placement and cancellation remain unverified.** Only read-only authentication and account subscriptions have been verified.
- **A lost connection stops the strategy.** The worker reconnects only to cancel orders. It does not resume trading, so someone must restart it.
- **Use a dedicated account.**
- **Create a Kraken API key with WebSocket access and trading permissions.** Legacy Derivatives API keys cannot obtain the tokens that the Unified WebSocket needs.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

- **Client order IDs:** each [new order](https://docs.kraken.com/exchange/api-reference/unified-ws/add_order) carries an ID we choose (a UUIDv4). A [cancel](https://docs.kraken.com/exchange/api-reference/unified-ws/cancel_order) uses that ID, even before acknowledgment.
- **Local checks:** before sending, the worker checks price ticks, quantity precision, minimum size and the [20 million USD order limit](https://support.kraken.com/articles/4844359082772-linear-multi-collateral-derivatives-contract-specifications).
- **Modify:** native edits are disabled.
- **In-flight limit:** up to 64 requests may await replies at once. Every placement and cancellation reply has a ten-second timeout.
- **A cancel that arrives before its order** is sent again once, at the first evidence that Kraken accepted the order. A partial fill that leaves some of the order resting counts as evidence.
- **A rejected session** (Kraken refuses our token) stops trading and starts cleanup with a fresh token.
- **The worker never resends a placement.**

## Fills and Fees

- **Fills:** [executions](https://docs.kraken.com/exchange/api-reference/unified-ws/executions) report signed USD fees, execution IDs and whether we were maker or taker. A final trade ends the order.
- **Maker Protection:** on some markets Kraken briefly holds an order that would trade immediately, giving resting orders time to move ([Maker Protection](https://docs.kraken.com/exchange/guides/futures/maker-protection)). Its notice of the hold does not settle the order, which stays pending until the actual outcome arrives.
- **Fees in simulation:** the simulator uses the [base tier](https://support.kraken.com/articles/360048917612-fee-schedule) of 2 bps maker and 5 bps taker.
- **A fill without a fee:** if Kraken omits the fee, the worker estimates it at that same base tier and logs the execution ID. The estimate may differ from the account’s actual tier. An explicit zero fee or rebate is preserved.
- **A fill without a client ID** can match only a placement already sent when the fill arrived. The worker keeps the time it saw each fill, and applies them in order when it learns the venue order ID. If no candidate remains, it stops trading.
- **An invalid execution** later in a message does not lose the valid fills before it. The worker delivers those before stopping.

## Position and Margin

- **Starting position:** from the [positions snapshot](https://docs.kraken.com/exchange/api-reference/unified-ws/positions). A spot balance target (`target_base_quantity`) is invalid.
- **Wallet telemetry** also reads the USD value of the account's collateral from the multi-collateral margin feed. When Kraken omits collateral or reports `margin_unavailable`, telemetry omits the collateral row and still reports the position.
- **Position check:** the worker compares running fill totals with reported positions, in whole lots. Either stream can arrive first. A matching total confirms earlier changes, even if newer fills are still awaiting position updates.
- **Deadline:** the oldest unexplained change has three seconds to be explained, even if no messages arrive in that time. After that, the strategy stops.

## Startup and Shutdown

Startup:

1. Locks the API key and the Futures account, before it checks or cancels orders.
2. Resolves the product and checks the instrument and tick.
3. Refuses to start if an order rests on another product.
4. Cancels resting orders on the configured product and verifies a fresh snapshot.

Shutdown:

1. Stops Actor decisions and accounts for delivered fills.
2. Rejects unsent placements locally.
3. If orders remain or the worker has failed:
   - cancels outstanding orders, and on a healthy connection keeps reading executions meanwhile;
   - checks a fresh authenticated connection for remaining orders. A fresh empty order snapshot confirms that nothing remains open.

If the worker cannot determine which orders filled, shutdown reports incomplete accounting. Reconcile positions and fills before restarting.

## Simulation

Historical Simulation reads the tick, size limits and Maker Protection window from the segments (recorded data files) in the replay interval. Split a run at any change in market definition.

Live Simulation runs without exchange API access, so give it these values yourself. In each Kraken Futures entry in the `simulators` array of `--sim-config`, supply the product's current `tick_size` and `maker_protection_millis` under `kraken_futures`. Use zero for an unprotected market. For example, a market with a 0.1 tick and a 20 ms hold uses the following entry when the config supplies default latencies.

```json
{
  "instrument": "KRAKEN.EXAMPLEUSDP",
  "kraken_futures": { "tick_size": 0.1, "maker_protection_millis": 20 }
}
```

## Failures and Recovery

| Failure | Handling |
| --- | --- |
| Local size or price refusal | Reject locally and time the unsent action |
| Post-only cross or rate limit | Report the corresponding reject reason |
| IOC that finds nothing to match (`IOC_WOULD_ENTER_BOOK`) | Expire the order; it is not a reject |
| Unknown fill, liquidation or persistent position mismatch | Stop and attempt a product-specific sweep |
| Ambiguous placement or cancellation reply | Stop and keep unresolved placements eligible for cleanup |
| Lost connection, stalled write, silence or execution sequence gap | Stop, reconnect for cleanup and require restart |

The worker allows up to two seconds for an outgoing order batch, ping or pong. A write timeout starts disconnect cleanup.

### Cleanup after a failure

Cleanup has 15 seconds in total, including retries of failed connections and cancels:

1. Allows up to 500 ms for the old socket.
2. Opens a fresh connection. Sends cancels for visible orders and for placements still awaiting acknowledgment (by client ID), all before waiting for replies. A missing reply therefore cannot block another group.
3. If a placement was awaiting acknowledgment when the connection dropped, checks for late orders over the default five-second [order deadline](https://docs.kraken.com/exchange/api-reference/unified-ws/add_order).
4. Confirms the result with a fresh empty product snapshot, taken after that window.

Startup cancels differently: it waits for one matching reply per ID before sending the next batch of up to 50.

**If cleanup cannot be confirmed, check the account directly before restarting.** The worker does not resume trading across a gap.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the `add_order` or `cancel_order` message to the WebSocket |
| `answer_observed_ts` | When the worker had the answer. A fill received before its order's acknowledgment keeps its own time |
| `venue_ts` | A reply's `time_in` or an execution's `timestamp` |

## Configuration

Use this venue object in `runtime.json` with a matching strategy.

```json
{
  "strategy_id": "Strategy:example",
  "venue": {
    "type": "Kraken",
    "instrument": "KRAKEN.BTCUSDP",
    "native_id": "PF_XBTUSD",
    "tick_size": 1,
    "max_order_quantity": 0.001,
    "max_order_quote_notional": 100
  }
}
```

| Field | Meaning |
| --- | --- |
| instrument, native_id | Monte instrument and Kraken product ID |
| tick_size | Positive multiple of the venue tick |
| max_order_quantity, max_order_quote_notional | Optional order caps in base and USD |
| shutdown_grace_secs | Cancel grace period, default 10 seconds |

| Secret environment variable | Config override |
| --- | --- |
| KRAKEN_API_KEY | api_key_env |
| STRATEGY_PRIVATE_KEY | private_key_env, base64 secret |

## Implementation Notes

::: details Authentication and verification
The `kraken-futures-oe` worker obtains a token from `GetWebSocketsToken` using the shared Kraken REST signer and refreshes it in the background. The private endpoint is `wss://uws.kraken.com/v2/private`. The runtime reads the internal account identifier from [GetApiKeyInfo](https://docs.kraken.com/api/docs/rest-api/get-api-key-info) and locks its fingerprint separately from the key. Two Futures workers sharing the wallet lock directory cannot trade the same account, even with different keys. The runtime refuses to start if it cannot identify the account.

Private lifecycle tests use a fake HTTP and WebSocket server. Authenticated transport comparisons and production hop percentiles remain unmeasured.
:::

::: details Local request encoding on 2026-12-20
An isolated optimized Rust harness exercised the worker’s typed encoders on
PF_XBTUSD with a cached token. Submit included tick and quantity checks,
decimal formatting and UUID generation. Cancel used an existing client ID.
No per-order signing is needed. Wall times cover 100,000 iterations on a
shared build VM. Callgrind counts cover 10,000 iterations including startup.

| Operation | µs/op | Instructions/op |
| --- | ---: | ---: |
| Submit | 3.35 | 12,746 |
| Cancel | 1.09 | 3,166 |

Writing the UUID directly to one string reduced submit instructions from
15,935 per operation. These measurements exclude queueing and network I/O.
:::
