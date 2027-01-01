# ATLAS Order Entry

Live trading on ATLAS, an exchange for perpetuals on LayerZero's Zero chain. Orders are
matched off-chain. We sign each order with an instruction key: a key that the account's
owner allows to trade for the account. Orders go over ATLAS's trading websocket, and
each gets a reply there. Fills arrive on a second websocket, the account's order report
stream. Trading costs no gas.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`ATLAS.BTCUSDTP`, `market_id: 4294967297`) · spot markets refused |
| **Transport** | Trading WS `/seq/ws` (signed transactions, JSON-RPC answers) + account WS `/account/ws` (`stream.orders`) on an `atlas-oe` worker; HTTP `/seq/tx` for recovery's cancel resends and shutdown cancels |
| **Auth & gas** | Instruction key (secp256k1) bound to the account by its owner; no gas |
| **Order types** | Limit `Ioc` and `Gtc`, post-only on `Gtc` only (`post_only` not required) |
| **Client order IDs** | Yes (16 bytes, pre-ack cancels supported) |
| **Native modify** | No (`price_change_mode: modify` refused) |
| **Fills** | `stream.orders` WS reports |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Cross margin; starting position read from the account (`atlas.getPositions`) |
| **Startup** | Cancels this strategy's own orders on the market. Another writer's order on this market stops startup; on other markets it is logged and left |
| **Shutdown** | Cancels each order by client order ID over HTTP, then sweeps this writer's orders (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Replays missed reports, settles unanswered requests, then checks fills and position. Lost placements are looked up, never resent; lost cancels are resent over HTTP. See [below](#recovery-steps) |
| **Market data** | [ATLAS Market Data](../market-data/atlas.md) |

::: warning Watch out
- **The key must be bound before the first start.** The account's owner approves the instruction key once, with the Full scope and increasing nonces ([Binding the key](#binding-the-key), `atlas_bind_key`). Startup refuses an unbound key, or one with another scope or nonce mode.
- **Give each writer on one key its own `nonce_channel` (0 to 3).** A writer is one strategy sending orders. ATLAS numbers requests separately on each channel and takes a [nonce](../../glossary.md#orders) only above the highest it has applied there, so two writers on one channel would get each other's requests refused. The wallet lock claims the key's channel and the account's market.
- **An order that would trade too far from the mark price is refused whole.** The mark price is the index-based reference price used for margin and liquidations. A taking order's limit must be within a band around it, the aggressive collar (`aggressiveCollarBps` in `getSymbols`: 125 bps on BTC, 250 on ETH, 500 on most others). Monte does not track the mark price, so it cannot check this before sending.
- **Keep the host's clock accurate.** Each nonce carries the time in Unix milliseconds. ATLAS refuses one more than 60 s behind its clock or 10 s ahead.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

- **What we send:** every order is a limit order (`placeOrder`) on cross margin, where the account's whole collateral backs every position. It is never reduce-only and never carries a builder fee (an extra fee for the app that routed the order).
- **IOC and GTC:** an IOC fills at its limit or better, and the rest expires. A GTC order rests, post-only when the strategy asks. A post-only IOC is refused locally.
- **Local checks:** the price must be a whole number of the market's ticks (`InvalidPrice`). The size must be a whole number of its lots and within its minimum and maximum size (`InvalidSize`). The value (price × quantity) has limits too: too small is `BelowMinimumValue`, too large is `InvalidSize`.
- **Client order IDs:** Monte chooses one before sending, made of the tag `MNTE`, the nonce channel and a counter. Cancels name the order by it, so an order can be canceled before its reply arrives.
- **The reply:** ATLAS matches an order as it arrives and answers `placeOrderAccepted`, with how much filled and how much rests. An IOC's reply always shows nothing resting. The reply has no fees or fill prices.
- **No modify:** ATLAS has one (`replaceOrder`), but it always rests a GTC order and loses queue priority, meaning the order moves to the back of the line at its price. Monte does not use it.

### Rejects

ATLAS refuses a request with a JSON-RPC error. Its code decides the reason Monte
reports:

| Code | Meaning | `RejectReason` |
| --- | --- | --- |
| 40, 55, 176 | Bad price. 55 is outside the collar; 176 is past the bankruptcy limit of a closing order | `InvalidPrice` |
| 42, 43 | Bad size | `InvalidSize` |
| 59 | A post-only order would cross | `PostOnlyWouldCross` |
| 65 | No room for another order | `NoFreeSlot` |
| -20001 | Too many requests | `RateLimited` |
| -10006, -10007, -10008, -10009, -20015, -11018, -11030, -11031, -11049, -11195, 227 | Nothing was submitted | `NotSent` |
| 32, 33, 34, 38, 45, 46, 47, 49, 50, -32602, -10013, -10015, -10022 | Malformed or impossible order; -10022 is a closed market | `InvalidOrder` |
| -10023 | The market is taking only post-only orders for now | `PostOnlyMode` |
| Any other code ATLAS documents as a refusal, including margin and nonce refusals | Refused | `VenueError` |

Any other code leaves the outcome unknown, so it starts
[recovery](#failures-and-recovery) instead of a reject.

## Fills and Fees

- **Where fills come from:** the account's order reports (`stream.orders`), one report per fill. Each gives the price, size, maker or taker side, and fee, in the quote asset and negative for a rebate.
- **How an order ends:** an order is `Accepted` when its reply arrives and `Filled` once per fill. It ends once its fills add up to what ATLAS says filled. What is left of an IOC is then `Expired`.
- **Order of messages:** a fill reported before the order's reply waits for the reply. If an order has ended and its fills have not arrived within 5 s, recovery starts.
- **Fees cannot be configured,** because ATLAS reports them (`fills_report_fees: true`). Simulation uses tier 0 of the [published schedule](https://docs.atlas.layerzero.network/fees/trading-fees), before any ZRO staking or market discount: perps 1.5 bps maker and 4.5 bps taker, spot 4.0 and 7.0.

## Position and Margin

- **Position:** the account's cross-margin position on the market (`atlas.getPositions`). It is read at startup, once this writer's orders are canceled, and again after each recovery, when it must equal what the fills add up to.
- **Fills we did not place stop the strategy,** if they are on this market. So does a liquidation, or an assignment (a forced match used to unwind a liquidated account). Fills on the account's other markets are ignored.
- **Self-trades:** ATLAS always stops the account from trading with itself. The incoming order proceeds, and our resting order that it would have matched is canceled. The owner can extend this to all the wallet's accounts (`setStpLevel wallet`). No setting keeps an order from matching another wallet's orders.

## Startup and Shutdown

Startup, before any order:

1. Checks the instrument and tick against `getSymbols`.
2. Checks that the instruction key is bound to the account with the Full scope and increasing nonces (`atlas.getKeys`).
3. Cancels the orders this writer has resting on the market over HTTP, and confirms none is left. It knows them by their client order IDs, which carry its tag and nonce channel.
4. Looks at other writers' orders. One on this strategy's market stops startup, after our own orders are canceled. Those on other markets are logged and left.
5. Subscribes to `stream.orders`, and opens the trading websocket (`/seq/ws`). Its first message is a handshake the instruction key signs (`RetailWsHandshake`, EIP-712).

Shutdown:

1. Cancels each open order by client order ID over HTTP.
2. Sweeps this writer's orders on the market. ATLAS's `cancelAllOrders` is never sent, because it would cancel other writers' orders on the market too.

`shutdown_grace_secs` defaults to 10, as on the other off-chain venues.

## Failures and Recovery

| Failure | Handling |
| --- | --- |
| Account stream silent for 10 s (it sends a heartbeat every second) or trading socket silent for 30 s | Recovery |
| A request with no answer within 10 s, or an answer whose outcome is unknown: -10010, -10011, -32603, -20003, or any code ATLAS does not document as a refusal | Recovery |
| Fills an ended order expects not arriving within 5 s | Recovery |
| Reports were missed that ATLAS can no longer replay (`gapNotice`, after about an hour away) | Fatal |
| A position the fills do not explain, or a recovery that cannot finish | Fatal |
| A report that ends an order without `filledSize`, or a fill without `tradeId` | Fatal |
| A new fill for an order that already ended, or a report that it filled more than was counted | Fatal |

On a fatal error, the worker cancels open orders by client order ID and sweeps this
writer's orders on the market over HTTP.

### Recovery steps

New requests are refused as not sent (`NotSent`) during recovery.

1. **Reconnect.** The account stream resubscribes after the last report applied (`afterReportNo`), so ATLAS replays every report missed. A new trading socket is opened.
2. **Settle unanswered requests,** as described below.
3. **Wait for every fill an ended order expects.** If the reply and the order reports disagree on how much an order filled, wait for the largest amount.
4. **Check the position** against the fills.

**A lost placement is never resent.** If it never reached ATLAS, a resend would place
it now, at a price chosen for then. The worker looks it up by client order ID
(`getOrderByClOrdId`) instead:

- If found, it was placed.
- If not found by the time its nonce is too old for ATLAS to take, it is rejected as not sent. That is 75 s after it was signed: ATLAS's 60 s window, the 10 s the host clock may run ahead, and 5 s for reads to catch up. Recovery can take up to that long after a lost placement.

**A lost cancel is resent** as the same bytes over HTTP (`/seq/tx`). If the first one
applied, ATLAS refuses the second for its nonce.

- The cancel of a resting order goes before any placement is looked up.
- The exception is when an older lost cancel is still waiting for its own placement to be looked up. The newer cancel then waits too, because its higher nonce would make the older one stale.

**Requests never attempted,** because an earlier one in the same batch failed to
send, are rejected at once as not sent. For a cancel, the cancel is refused.

**Replayed fills count once.** The worker keeps ended orders and their fills' trade
IDs for a while, and skips a fill whose trade ID it has already counted.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the signed transaction to `/seq/ws`. A write resent in recovery keeps its first timing |
| `answer_observed_ts` | When the worker had the answer: a write's reply or a `stream.orders` report |
| `venue_ts` | A fill report's `timestamp`. A write's reply carries no time |

## Configuration

```json
{
  "type": "Atlas",
  "instrument": "ATLAS.BTCUSDTP",
  "tick_size": 1,
  "market_id": 4294967297,
  "account": "0x...",
  "nonce_channel": 0,
  "private_key_env": "ATLAS_KEY",
  "max_order_quantity": 0.05,
  "max_order_quote_notional": 2000
}
```

### Config fields

| Field | Required | Notes |
| --- | --- | --- |
| `instrument` | yes | `ATLAS.` and the market's symbol: base, quote, `P` for a perp |
| `tick_size` | yes | A whole number of the market's tick |
| `market_id` | yes | The perp's `marketId`, `2^32 + id` (4294967297 for BTC) |
| `account` | yes | The account traded, `0x` and 40 hex digits |
| `nonce_channel` | no | 0 to 3, default 0; each writer on one key needs its own |
| `private_key_env` | no | The instruction key's private key, default `STRATEGY_PRIVATE_KEY` |
| `api_url`, `websocket_url` | no | Default `https://api.atlas.layerzero.network`, `wss://ws.atlas.layerzero.network` |
| `shutdown_grace_secs` | no | Default 10 |
| `max_order_quantity`, `max_order_quote_notional` | no | Order size caps |

### Binding the key

The account's owner approves the instruction key by signing a `setInstructionKey`
message in a browser wallet, so the owner's key never reaches Monte:

1. `atlas_bind_key typed-data` prints the message to sign (EIP-712 typed data) and a browser console snippet that asks the wallet to sign it (`eth_signTypedData_v4`).
2. `atlas_bind_key envelope` checks that the owner made the signature, and turns it into a request. **It prints the request and sends nothing.**
3. Send the request to `POST /seq/tx`. For a new wallet it is `atlas.sendWalletReadyRequest`, with the Terms of Use; otherwise it is `atlas.sendRawTransaction`.

The bind gives the key the Full scope, increasing nonces, and no builder fee.

## Implementation Notes

- `crates/venues/src/atlas/signing.rs` encodes commands and signs them in Opaque mode: `keccak256(0x19 0x00 ‖ last 20 bytes of keccak256("atlas/transaction/v1") ‖ 0x00 ‖ 0x01 ‖ keccak256("atlas") ‖ keccak256(transaction))`. The digest is also the transaction's `txId`. `typed.rs` has the EIP-712 forms of the bind and the trading socket's handshake.
- The layouts, selectors and type strings follow the [API docs](https://docs.atlas.layerzero.network/api/authentication). The tests build each command's bytes by hand from the docs' field tables, check the docs' domain separators, handshake digest and nonce examples, and check that signatures recover the key (Hardhat's first account, a public test key).
- The transport is the venue's trading websocket; HTTP `/seq/tx` is used only where a socket is not, in recovery and shutdown. No benchmark of the two was made.

::: details Nonces
Nonces are increasing: `(unix_ms << 18) | (seq << 8) | channel`, each above the last on the channel and no lower than the current millisecond's first, so a clock that steps back never lowers them. A refused transaction spends no nonce.
:::
