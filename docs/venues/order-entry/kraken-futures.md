# Kraken Futures

The worker sends orders for a single linear USD perpetual through Kraken’s [Unified WebSocket](https://docs.kraken.com/exchange/api-reference/unified-websocket).

## At a Glance

| Property | Value |
| --- | --- |
| Venue | `Kraken` |
| Orders | GTC, post-only GTC and IOC limits |
| Price changes | `cancel_and_submit` |
| Position | Signed base size from `positions` |
| Market data | [Kraken Futures](../market-data/kraken-futures.md) |

::: warning Watch out
Use a dedicated account and a Kraken API key with WebSocket access and trading permissions. Legacy Derivatives API keys cannot obtain Unified tokens. Read-only authentication and account subscriptions have been verified. Live order placement and cancellation remain unverified.
:::

## Orders

[Add order](https://docs.kraken.com/exchange/api-reference/unified-ws/add_order) carries a UUIDv4 client ID. [Cancel order](https://docs.kraken.com/exchange/api-reference/unified-ws/cancel_order) uses that ID even before acknowledgment. The worker checks price ticks, quantity precision, minimum size and the [20 million USD order limit](https://support.kraken.com/articles/4844359082772-linear-multi-collateral-derivatives-contract-specifications) before sending. Native edits are disabled.

If an early cancel misses its placement, the worker retries once upon the first evidence of acceptance, including a partial fill with a live remainder. A rejected session stops trading and starts cleanup with a fresh token. The worker never resends a placement.

## Fills and Fees

[Executions](https://docs.kraken.com/exchange/api-reference/unified-ws/executions) report signed USD fees, execution IDs and maker or taker liquidity. A final trade ends the order. A [Maker Protection](https://docs.kraken.com/exchange/guides/futures/maker-protection) hold advisory leaves the placement pending until the actual outcome arrives. The simulator uses the [base tier](https://support.kraken.com/articles/360048917612-fee-schedule) of 2 bps maker and 5 bps taker.

A fill without a client ID can match only a placement already sent when the fill arrived. The worker retains observation times and applies fills in order when it learns the venue order ID. If no candidate remains, it stops trading. Every placement and cancellation reply has a ten-second timeout.

If Kraken omits the fee, the worker estimates it at that same base tier and logs the execution ID. The estimate may differ from the account’s actual tier. An explicit zero fee or rebate is preserved. If a later execution in a message is invalid, the worker delivers earlier valid fills before stopping.

## Position and Margin

The starting position comes from the [positions snapshot](https://docs.kraken.com/exchange/api-reference/unified-ws/positions). Wallet telemetry also reads USD collateral value from the multi-collateral margin feed. When Kraken omits collateral or reports `margin_unavailable`, telemetry omits the collateral row and still reports the position. A spot balance target is invalid.

The worker compares running fill totals with reported positions in integer lots. Either stream can arrive first. A matching total confirms earlier changes, even if newer fills are still awaiting position updates. The oldest unexplained change has a three-second deadline that also runs while the stream is quiet.

## Startup and Shutdown

Startup locks the API key and the Futures account before it checks or cancels orders. It resolves the product and checks the instrument and tick. It cancels resting orders on the configured product and verifies a fresh snapshot. Orders on another product block startup. Shutdown stops Actor decisions and accounts for delivered fills. When orders remain or the worker has failed, it cancels outstanding orders and checks a fresh authenticated connection for remaining orders. The worker rejects unsent placements locally and continues reading executions while canceling on a healthy connection. A fresh empty order snapshot confirms that nothing remains open. If the worker cannot determine which orders filled, shutdown reports incomplete accounting. Reconcile positions and fills before restarting.

## Simulation

Historical Simulation reads the tick, size limits and Maker Protection window from the segments in the replay interval. Split a run at any change in market definition.

Live Simulation runs without exchange API access. In each Kraken Futures entry in the `simulators` array of `--sim-config`, supply the product's current `tick_size` and `maker_protection_millis` under `kraken_futures`. Use zero for an unprotected market. For example, a market with a 0.1 tick and a 20 ms hold uses the following entry when the config supplies default latencies.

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

The worker allows up to two seconds for an outgoing order batch, ping or pong. A write timeout starts disconnect cleanup. If the connection drops while a placement is awaiting acknowledgment, the worker attempts to cancel it by client ID on a fresh connection. It checks for late orders over the default five-second [order deadline](https://docs.kraken.com/exchange/api-reference/unified-ws/add_order) and requires a fresh empty product snapshot after that window. Cleanup allows up to 500 ms for the old socket and retries failed connections and cancels within a total 15-second budget. Startup waits for one correlated reply per ID before sending the next batch of up to 50. During cleanup the worker sends cancels for visible orders and pending client IDs before waiting for replies, so a missing reply cannot block another group. A fresh snapshot confirms the result.

If cleanup cannot be confirmed, check the account directly before restarting. The worker does not resume trading across a gap.

## Timestamps

The worker records socket write start and completion, answer observation and Kraken’s `time_in` on replies or `timestamp` on executions. Fills received before the acknowledgment retain their original observation time.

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
