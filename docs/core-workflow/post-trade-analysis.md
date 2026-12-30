# Post-Trade Analysis

Post-trade records capture every order decision, venue reply, fill, and latency
timestamp so you can debug strategy behavior, measure fill quality (edge and
markouts), and diagnose tick-to-trade latency in both simulation and live
trading.

Key rules:

- **Three kinds of record:** actions (what the Strategy saw when it acted),
  responses (what the venue or simulator returned), and fills (what the
  owning Actor saw when its order filled). They are separate from operational
  logs.
- **Actions and fills record the context at the time:** the Actor's fair
  value and its `is_valid`, the best bid and ask with their quantities, and
  the instrument position. Edge is measured against what the Strategy knew,
  not hindsight.
- **Responses are an audit trail, stale ones included.** A `cancel_rejected`
  that lands after the order filled still gets a row, but only applied
  responses change order state or wake Actors.
- **A modify is the new order's action,** answered by the old order's cancel
  response and the new order's accept or reject.
- **Fill edge is positive when the fill beat fair value,** with the same sign
  convention as order-generation edge.
- **Fills have their own `fills.csv`,** in simulation and live, with the same
  columns as `responses.csv`, which holds every other response. A live run
  always writes both, plus `actions.csv` and a JSONL log; a simulation writes
  each CSV only when its output names it.
- **Subtract `fill_reversed` rows when adding up fills.** They are in
  `responses.csv`, not `fills.csv`, so a total from `fills.csv` alone counts
  trades the venue later cancelled. See [Reversed fills](#reversed-fills).

Simulation outputs: [Build A Strategy](build-a-strategy.md#outputs). Order
states: [Order Management](../concepts/order-management.md).

## Contents

- [Where Records Go](#where-records-go)
- [Action Data](#action-data)
- [Response Data](#response-data)
- [Fill Data](#fill-data)
- [Latency Timestamps](#latency-timestamps)

## Where Records Go

| Run | Records |
| --- | --- |
| Strategy simulation | Whichever of `actions.csv`, `responses.csv`, and `fills.csv` the simulation output names; fills are in `fills.csv`, with the same columns as `responses.csv`. See [Build A Strategy](build-a-strategy.md#outputs). |
| Live | Per run, `<session_id>-post_trade.jsonl`, `<session_id>-actions.csv`, `<session_id>-responses.csv`, and `<session_id>-fills.csv` in the output dir, `/data/post_trade/<strategy name>` unless `--output-dir` says otherwise. See [Output Files](../operations/live-strategies.md#output-files). |

A live `fills.csv` with only its header means nothing filled. If the file is
missing, the run is from an older build that wrote fills as `fill` rows in
`responses.csv`. To read runs of either age, use `fills.csv` if it exists and
otherwise the `fill` rows in `responses.csv`.

To follow every response in order, concatenate `responses.csv` and `fills.csv`,
then sort:

- **Live:** by `response_apply_ts`, when the Strategy applied each response. Do
  not sort by `timestamp`: it mixes the venue's clock with the local one, so a
  fill can appear to come before its own order's accept.
- **Simulation:** by `timestamp`, since `response_apply_ts` is empty. When a row
  in each file has the same `timestamp`, the files do not say which came first.

`internal_order_id` names the same order in `actions.csv`, `responses.csv`, and
`fills.csv`.

### Which file answers which question?

| Question | Where to look |
| --- | --- |
| Why did the strategy submit, modify, or cancel an order (and what fair value / BBO (best bid and offer) / position did it see)? | `actions.csv` |
| Why was an order rejected? | `responses.csv` |
| Did a cancel race with a fill? | The `cancel_rejected` row in `responses.csv` and the order's rows in `fills.csv`, joined on `internal_order_id` |
| What fills occurred, at what price/fee, and how much edge did they capture? | `fills.csv`, less any `fill_reversed` rows in `responses.csv` ([Reversed fills](#reversed-fills)) |
| Where is live tick-to-trade latency spent (recorder → NATS → decision → send → venue)? | Hop timestamps in `actions.csv`, `responses.csv`, and `fills.csv` ([Latency Timestamps](#latency-timestamps)) |
| Full human-readable history of mode changes, rejects, and errors (live) | `<session_id>-strategy_log.jsonl` ([Strategy Log File](../operations/live-strategies.md#strategy-log-file)) |

## Action Data

What the Strategy saw when it acted. One record per order action:

- Passive limit submit.
- Modify of a resting limit order.
- Cancel of a passive limit order.
- IOC (Immediate-or-Cancel) submit.
- Cancels sent as part of a batch.

Each action record includes:

- Timestamp, Strategy ID, Actor ID, Actor type (`Quoter` or `Aggressor`).
- Strategy state, including paused states.
- Action type: limit submit, IOC submit, modify, or cancel. A modify row names
  the new order; the JSONL record also names the order it replaces
  (`parent_internal_order_id`).
- Order identifier, if known. The JSONL records give the internal order ID
  whole (`strategy|actor|side|nonce`); the CSVs give only its nonce, which a
  run never reuses, so a CSV row joins a JSONL record on that last field.
- Side, price, quantity, order type, and time-in-force (how long an order stays
  active, such as GTC or IOC).
- `post_only` is `true` for a post-only (ALO) request and `false` otherwise.
  A modify records the new order’s flag. A cancel copies the live order’s flag
  when available, otherwise the CSV field is empty and JSONL has `null`.
- Instrument position at action time (`position_instr`).
- Value and `is_valid` of the Actor's fair-value Signal.
- Best bid, best bid quantity, best ask, and best ask quantity, when available.
- Live only: when the data behind it was received and when the order went
  out; see [Latency Timestamps](#latency-timestamps).

## Response Data

What the venue, live adapter, or simulator returned for an earlier action: an
audit trail of the action-response model.

- A response row is written even if the response is stale when processed. If
  the Strategy cancels, the order fills before the cancel lands, and the cancel
  later rejects, `responses.csv` still has the `cancel_rejected` row. The
  [order manager](../concepts/order-management.md#order-states) ignores it, but
  it helps debugging and reconciliation.
- Only applied responses change order state or wake Actors; stale ones trigger
  no new decisions.
- A response whose venue time comes in a later message, as a Hyperliquid
  accept's does, is applied at once, but its row is written once the time
  comes, and always before the next row of its order.

Each response row includes:

- Timestamp: the time the Strategy orders the response by. Live, it is the
  venue's own time where the message that answered gave one, and otherwise
  when the venue worker had the answer, so it mixes clocks; `venue_ts` holds
  the venue's time alone (see
  [Latency Timestamps](#latency-timestamps)). In simulation it is when the
  Strategy receives the response.
- Response type: `accepted`, `rejected`, `cancel_accepted`, `cancel_rejected`,
  `expired`, `fill`, or `fill_reversed`. `fill` rows are in `fills.csv` and the
  rest in `responses.csv`. A modify is answered by the old order's cancel
  response and the new order's accept or reject.
- `response_detail` reason for rejects, when available.
- Strategy, Actor, internal order, venue order, and transaction identifiers.
- Instrument, side, price, quantity, and remaining quantity, when known from
  the originating action or fill.
- Fair value and best bid/offer at response time, when available.
- Live only: when the venue's answer was observed and applied; see
  [Latency Timestamps](#latency-timestamps).

### Reversed fills

A venue can cancel a trade after reporting it as a fill; today only live
HelloTrade does. The `fill` row stays in `fills.csv`, and a `fill_reversed` row
in `responses.csv` names it by `fill_id`.

Anyone totalling fills has to subtract these. For example, if `fills.csv` has
buys of 2 and 3 and `responses.csv` has a `fill_reversed` row for the buy of 3,
the run bought 2, not 5. Drop each fill whose `fill_id` has a `fill_reversed`
row for the same `internal_order_id`, or subtract the reversal's `quantity` and
`fee_quote`.

## Fill Data

What the owning Actor saw when its order filled, to measure execution quality
and post-trade edge. Each fill record includes:

- Timestamp, Strategy ID, Actor ID and type of the Actor that owned the order.
- Order identifier, and the fill's transaction hash on on-chain venues.
- Fill side, price, and quantity; remaining order quantity, if applicable.
- Fee amount.
- Instrument position after the fill (`position_instr_after_fill`).
- That Actor's fair value and its `is_valid` at fill time.
- Best bid, best bid quantity, best ask, and best ask quantity at fill time,
  when available.

Fill edge uses the same sign convention as
[order-generation edge](../concepts/actors/README.md#edge-and-position-skew):

```text
buy_fill_edge_bps  = (fair_value_at_fill / fill_price - 1) * 10,000
sell_fill_edge_bps = (fill_price / fair_value_at_fill - 1) * 10,000
```

### Fill Edge vs. Markouts

**Fill edge** and **markouts** answer two different questions — do not confuse
them:

- **Fill edge** compares your fill price against **your own model's fair value
  at fill time**. It checks whether you got the price your Actor intended; it
  cannot tell you whether your model was right.
- **Markouts** compare your fill price against the **actual market price `N`
  seconds after the fill** (`signed_qty × (mark(t + N) - fill_price)`). They
  test whether your fills made money once the market moved, or whether faster
  traders picked off stale resting orders (**adverse selection**).

Markouts use the same mark as the strategy's PnL. By default that is the
traded instrument's `Microprice` with `exclude_own_orders: true`; a strategy
that sets `pnl_mark_signal` is marked to that Signal instead. This holds live
and in simulation.

The mark changes what a markout tells you, so only compare markouts that use
the same one:

- **The default `Microprice`** weights the best bid and ask by size, so it
  leans toward the thinner side, the one more likely to be traded through.
- **A midpoint of the traded book** reads a fill on the thin side of an
  imbalanced book as an instant loss, before the market moves.
- **A price on another venue** is useful when that venue leads, but adds the
  gap between the two venues. If the traded venue sits 5 bps (0.05%) below the
  reference, every buy looks 5 bps better and every sell 5 bps worse.
- **The Actor's own fair value** lets the model grade itself. Avoid it.

In strategy simulations, pass `include_markouts=True` to `StrategySimulation` or
`StrategySimulationBatch` to compute these horizons directly in `summary.json`,
which names the mark in `instr_stats.<instrument>.pnl_mark_signal`
(see [Fill markouts in simulations](build-a-strategy.md#fill-markouts-in-simulations)).
See [LiveViewer Markouts](live-viewer/README.md#markouts) for live horizons and
[Trading & Market-Making Primer](../trading-primer.md) for worked examples.

## Latency Timestamps

Every point in time the system records on the way from a venue's update to
the strategy's order and back. The CSV columns are nanoseconds since the Unix
epoch, and live and shadow-live runs fill them; simulation leaves them empty.

| # | Point in time | Recorded as | Set by |
| --- | --- | --- | --- |
| 1 | The venue's time for the update, or block time on chain (whole seconds) | `event_ts_ns` on the envelope and in the archive; `source_event_ts` in `actions.csv` | Venue or chain |
| 2 | Recorder receives the data | `received_ts_ns` on the envelope, `receivedTimestampNs` in the archive; `feed_receive_ts` in `actions.csv` | Recorder |
| 3 | Recorder writes the envelope to NATS | `published_ts_ns` on the envelope; `packet_publish_ts` in `actions.csv` | Recorder |
| 4 | Strategy reads the envelope; also the strategy's time for everything the packet sets off | `packet_receive_ts` | Strategy |
| 5 | Strategy decides, and then puts the orders on the venue worker's queue; shared by every action of one cycle | `decision_ts` | Strategy |
| 6 | The venue client's worker takes the order off that queue, before signing or batching it; empty for a request nothing was sent for. Older files have `action_enqueue_ts` here instead, taken right after #5 | `worker_receive_ts` | Venue worker |
| 7 | The send to the venue starts | `send_start_ts` | Venue sender |
| 8 | The send returns | `send_done_ts` | Venue sender |
| 9 | Receipt polling starts | `receipt_poll_start_ts` | Venue receipt poller |
| 10 | The venue's answer is observed | `answer_observed_ts` in `responses.csv` and `fills.csv` | Venue client or worker |
| 11 | The venue's own time for the answer: the time in its message off chain, the block's on chain (whole seconds); empty where it gave none | `venue_ts` in `responses.csv` and `fills.csv` | Venue or chain |
| 12 | Strategy applies the answer | `response_apply_ts` in `responses.csv` and `fills.csv` | Strategy |

Columns 4 to 9 are in `actions.csv`. Where #1 to #3 come from is in
[Timestamps](../concepts/timestamps.md) and
[Live Deployment Design](../architecture/live-deployment-design.md).

**Which rows carry them:**

- #1 to #4 are set only on actions a market data packet set off. An action
  set off by an order event, such as a fill, or by a clock event has only
  `decision_ts` before its send, so nothing records when its trigger arrived.
- Each response row also carries `latest_market_data_source_ts_seen` and
  `latest_market_data_receive_ts_seen`: #1 and #2 of the newest packet the
  strategy had seen, not times of their own.
- The envelope's `normalized_ts_ns` is always a copy of `event_ts_ns`.

**What each venue sets** (#7 to #11; the rest are the same everywhere):

| Venue | Send (#7, #8) | Answer (#9, #10, #11) |
| --- | --- | --- |
| KURU2 through Relay | Relay call start, once the intent is first signed (a resend keeps it), and its answer, which carries the transaction hash; older files start before signing | Every order is polled: all three, #11 the receipt's block time |
| KURU2 direct | `eth_sendRawTransactionSync` start and its receipt | #10 equals #8, and #11 is the block time on the receipt's logs; a send that returns no receipt falls back to polling, which sets all three |
| HelloTrade | The message's write to the websocket, once signed; a cancel waiting for its order's placement reply starts once that comes | #10: when the venue worker had the answer (an API reply or execution report). #11: an execution report's `eventTimestamp`; none for an error reply, or for what recovery settles over REST |
| Crystal, UNIV3, UNIV4 | `eth_sendRawTransactionSync` start and its receipt | #10: when the venue worker had the answer (the send's return, or the log poll that found a fill). #11: the block time of what a receipt shows; none for a refusal before the chain |
| Aftermath Perps | Sui gRPC v2 `ExecuteTransaction` start (after BCS encoding and signing) and its reply; default timing for refused or disabled requests | #10: when the `aftermath-perps-oe` worker received the execution result, reconciliation outcome, or finalized checkpoint event. #11: transaction `timestamp_ms` on executed/reconciled responses (when reported) and checkpoint timestamp on passive fills/external cancels; none for pre-chain refusals or disabled policy |
| Arcus | The signed message's write to the websocket | #10: when the `arcus-oe` worker had the answer (a refusal, an `orders` or `userFills` report, or a REST read in recovery). #11: a report's `updatedAt` or a fill's `createdAt`; none for a refusal before the matching engine or a cancel rejected in recovery |
| ATLAS | The signed transaction's write to `/seq/ws`; a write resent in recovery keeps its first timing | #10: when the venue worker had the answer (a write's reply or a `stream.orders` report). #11: a fill report's `timestamp`; none for a write's reply, which carries no time |
| Based | The signed REST order call (`POST/DELETE/PUT /fapi/v1/order`, `DELETE /fapi/v1/allOpenOrders`), after signing, through the HTTP response; a replace is timed under its new order | #10: when the `based-oe` worker had the answer (REST reply or `ORDER_TRADE_UPDATE`). #11: `updateTime`, `transactTime`, or `T` / `E` from Based; none for a local or error refusal |
| Binance | The signed request's write to the WebSocket API (`order.place`, `order.cancel`, `order.cancelReplace`, `order.modify`, Spot `openOrders.cancelAll`), or the REST `DELETE /fapi/v1/allOpenOrders` call on USD-M cancel-all; a replace is timed under its new order | #10: when the venue worker had the answer (WS API reply, Spot `executionReport`, or USD-M `ORDER_TRADE_UPDATE`). #11: `transactTime`, `updateTime`, or `T` / `E` from Binance; none for a local or error refusal |
| Bitget | The frame's write to the private websocket (`place-order`, `cancel-order`, `batch-cancel`) | #10: when the `bitget-oe` worker had the answer (a `trade` or `error` reply, an `order` or `fill` push, or a watchdog or recovery REST read). #11: the reply's `ts` (`cTime` on a `gtc` acceptance), an `order` push's `updatedTime` / `createdTime`, or a fill's `execTime`; none for local refusals |
| Bybit | The frame's write to the Trade WS (or the REST `cancel-all` request on shutdown) | #10: when the venue worker had the answer (a Trade WS reply or Private WS `order` / `execution` message). #11: an `order` update's `updatedTime` (or `createdTime`), an `execution`'s `execTime`, or a Trade WS reply's `header.Timenow` |
| Coinbase | `POST /api/v3/brokerage/orders` or `batch_cancel` start, after JWT signing, and the HTTP response | #10: when the venue worker had the answer (REST reply or `user` WebSocket order update). #11: the `user` WebSocket message `timestamp`, or `last_fill_time` when recovery settles a filled order over REST; none for a REST submit/cancel reply or an unfilled recovery settlement |
| EdgeX | Signed HTTP request through response | Worker observation time, with venue `updatedTime` on order status and `createdTime` on fills |
| Extended | `POST /api/v1/user/order`, `DELETE /api/v1/user/order`, or `massCancel` start, once signed, and the HTTP response; a replace (`cancelId`) is timed under its new order | #10: when the `extended-oe` worker had the answer (REST reply or account WebSocket `ORDER` / `TRADE`). #11: an `ORDER` update's `updatedTime` or a `TRADE`'s `createdTime`; none for a REST refusal or local check |
| Hyperliquid | The post's write to the websocket, once signed; a replace is timed under its new order | #10: when the venue worker had the answer (a post reply, order update, or fill). #11: a fill's `time` or an order update's `statusTimestamp`; none for a post reply. See [Hyperliquid timestamps](../venues/order-entry/hyperliquid.md#timestamps) |
| Kraken | The `add_order` or `cancel_order` frame's write to the websocket | #10: when the venue worker had the answer (a reply, `executions` update, or REST recovery result). #11: `time_in` on WS replies, `timestamp` on `executions` updates, and `time` / `closetm` on REST recovery (`TradesHistory` / `QueryOrders`); none for local refusals |
| Kraken Futures | Unified socket write of `add_order` or `cancel_order` | #10 when the worker receives the answer. #11 reply `time_in` or execution `timestamp` |
| Lighter | The batch's `sendTx` or `sendTxBatch` start, once signed, and the API server's reply; a request waiting behind the batch in flight starts with the next | #10: when the venue worker had the answer (an order update, trade, or transaction outcome). #11: an order update's `transaction_time` or a trade's `timestamp`; none for a refused transaction |
| OKX | The batch's write to the private websocket (`batch-orders`, `batch-amend-orders`, `batch-cancel-orders`); a replace is timed under its new order | #10: when the `okx-oe` worker had the answer (a reply or `orders` channel push). #11: the reply's `ts` / `outTime`, a fill's `fillTime`, or an `orders` push's `cTime` / `uTime`; none for local refusals |
| Polymarket | `POST /order`, `DELETE /order`, or `DELETE /cancel-market-orders` start, once EIP-712 signed, and the HTTP response | #10: when the `polymarket-oe` worker had the answer (REST reply or User WebSocket `order` / `trade`). #11: `trade.match_time_micro` (falling back to `matchtime` / `timestamp`) or `order.timestamp`; none for REST replies or local checks |
| Ondo Perps | Signed REST dispatch only. Socket write completion unavailable | Worker receipt of REST body or private frame. Venue creation, cancellation or fill time in ns when available. |
| QFEX | Trade WS `add_order`, `modify_order`, or `cancel_order` write start and completion | #10: when the `qfex-oe` worker received the `order_response`, `fill_response`, or `err` frame. #11: `order_response.update_time` or `fill_response.timestamp` (Unix s → ns); none for local refusals or `err` frames |
| Phoenix | The transaction's `sendTransaction` start, after the blockhash fetch and signing, and the node's reply (none after a transport error); a cancel waiting for its order's row starts when it goes out | #10: when the `phoenix-oe` worker had the answer (a `traderState` row or trade, a confirmed signature status, or the node's refusal). #11: a fill's `tradeHistory` `timestamp` (Unix s → ns, so whole seconds); none for acks, cancels, expiries, a fill read only from an order row's size, or local refusals |
| Kalshi | REST `POST .../orders`, `POST .../amend`, or `DELETE .../orders/{id}` write start (after signing) and HTTP reply | #10: when the `kalshi-oe` worker received the REST response or User WS `fill` / `user_orders` frame. #11: `ts_ms` / `ts` on fills and `last_updated_ts_ms` / `created_ts_ms` on `user_order` updates when reported; none for local refusals |
| Travix | `POST /api/v1/order` or `DELETE /api/v1/order/{id}` start and HTTP response | #10: when the `travix-oe` worker had the answer (REST reply, `v1_orders` update, or `GET /api/v1/order/trades` reconciliation). #11: trade `created_at` or `v1_orders` `updated_at`; none for local refusals or REST error replies |

On a websocket venue #8 is when the write returned, not the venue's answer:
the answer is #10. A request nothing was sent for, such as one refused
locally, has no #7 or #8.

**#10 to #12** is the wait for the strategy to take the answer. Venue threads
wake the live loop as they queue an answer (see
[Live Data Path](../architecture/prod-strategy-architecture.md#live-data-path)), so it is the time
to hand it over plus any strategy work already running, not a wait for the
next market data message.

**Differences across hosts:** each time is the wall clock of the host that
took it. A difference between a recorder's time (#2, #3) and the strategy's
(#4 onward) holds only when both run on one host or their clocks are closely
synchronized.

**Aggregates:** the live status line also reports, per window, the time each
envelope takes, the stretches between NATS reads, and delivery from publish
to read; see
[Envelope Timing](../architecture/prod-strategy-architecture.md#envelope-timing).
