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
- Instrument, side, price, quantity, remaining quantity, `time_in_force`, and
  `post_only`, when known from the originating action or fill.
- `liquidity` and `while_canceling`, which only [fills](#fill-data) have.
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
- `venue_order_id`: the venue's ID for the order, if it had given one by then.
- Fill side, price, and quantity; remaining order quantity, if applicable.
- `liquidity`: `passive` if our order was resting (maker), `aggressive` if it
  took on arrival (taker), or `unknown` if the venue did not say.
- `while_canceling`: `true` if the fill reached the Strategy after it had sent
  a cancel, or a modify, for the order.
- `time_in_force` (`gtc` or `ioc`) and `post_only` of the order.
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

### Why did this fill happen?

A Quoter means to rest and be filled there, so its fills can go wrong in two
ways: the cancel arrives too late, or the order itself does. For example, a GTC
bid at 100 sent when the best ask was 101 takes if the ask has dropped to 99 by
the time it arrives. These columns of `fills.csv` tell the cases apart:

| Fill | `liquidity` | `time_in_force` | `while_canceling` | Category |
| --- | --- | --- | --- | --- |
| Rested, and still wanted | `passive` | `gtc` | `false` | `passive_not_canceling` |
| Rested, but the cancel was too late | `passive` | `gtc` | `true` | `passive_canceling` |
| Crossed on arrival, because it was late or priced through the book | `aggressive` | `gtc` | either | `aggressive_gtc` |
| Took on purpose, as an Aggressor does | any | `ioc` | either | `aggressive_ioc` |

The last column is the fill's [category](build-a-strategy.md#fill-categories) in
a simulation's summary. A GTC fill whose `liquidity` is `unknown` is in the
`unknown` category, since it may have taken.

An order with `post_only` set is never meant to take, so it should have no
`aggressive` fills. Files from older builds do not have these columns.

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
| 7 | The send to the venue starts, after signing. Set whenever something was sent | `send_start_ts` | Venue sender |
| 8 | We finish writing the request. Empty where nothing measures that, as on every REST and RPC send. [Older files differ](#older-files) | `send_done_ts` | Venue sender |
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

**The send and answer columns** (#7 to #11) depend on how the venue takes orders.
The rest mean the same everywhere:

| Column | Websocket, such as Binance | REST API, such as Coinbase | On-chain transactions, such as Crystal |
| --- | --- | --- | --- |
| `send_start_ts` | Just before writing the message | Just before the request | Just before sending the transaction |
| `send_done_ts` | The write returned. This is not the venue's answer | Empty: the HTTP client returns only with the response | Empty: the call returns only with the transaction's result |
| `answer_observed_ts` | The worker has the reply or order update | The worker has the response, or a later order update | The receipt arrived, or the worker found another user's trade against our order on the chain |
| `venue_ts` | The time in that message | The time in that update. The response itself often has none | The block's time |

For example, suppose a venue takes 5 ms to reply:

| Column | Over a websocket | Over REST |
| --- | --- | --- |
| `send_start_ts` | 0 ms | 0 ms |
| `send_done_ts` | About 0 ms, when the write returns | Empty |
| `answer_observed_ts` | About 5 ms | About 5 ms |

So `send_done_ts - send_start_ts` is our own cost of sending, and
`answer_observed_ts - send_done_ts` is the network plus the venue. Over REST and
RPC the two can't be separated. To measure those, or to compare venues, use
`answer_observed_ts - send_start_ts`.

- `send_start_ts` comes after signing, so signing time falls between
  `worker_receive_ts` and `send_start_ts`.
- A modify is timed under its new order.
- A request nothing was sent for, such as one refused locally, has no
  `send_start_ts` or `send_done_ts`. To tell whether a request was sent, check
  `send_start_ts`: an empty `send_done_ts` alone does not mean it wasn't.
- `venue_ts` is empty for a local refusal, and wherever the venue gave no time.

These venues differ. On KURU2 and Phoenix, the worker polls the chain until a
transaction has landed, and `receipt_poll_start_ts` is when that starts. It is empty
on every other venue:

| Venue | Difference |
| --- | --- |
| [KURU2](../venues/order-entry/kuru2.md#timestamps) | By default, orders go through [Kuru Relay](../glossary.md#venues-and-instruments), a service that sends the transaction for us. They are written to a websocket, so `send_done_ts` is set, and every receipt is polled for. Direct sends are polled only when they return no receipt |
| [Phoenix](../venues/order-entry/phoenix.md#timestamps) | The node replies before the transaction lands. The transaction's status is then polled for |

Each [order entry page](../venues/order-entry/README.md) names the exact messages
and fields under **Timestamps**.

**When the response is not the answer:** on some REST and RPC venues,
`answer_observed_ts` comes later than the response to the request, from a
websocket or from polling. The response time is then not recorded:

- **Every request:** KURU2 through Relay, and Phoenix unless the node refuses
  the transaction.
- **On an RPC without `eth_sendRawTransactionSync`, or when that call returns
  no receipt:** KURU2 direct, Crystal, UNIV3, and UNIV4.
- **Accepted requests:** every request on Extended, and cancels on Coinbase,
  EdgeX, and Travix. A refusal in the response is the answer.
- **Successful cancel-alls:** Based, Binance USD-M, and Bybit.

On any venue, a websocket message that beats the response is the answer, and
the response is not recorded.

**From `answer_observed_ts` to `response_apply_ts`** is the wait for the strategy
to take the answer. Venue threads wake the live loop as they queue an answer (see
[Live Data Path](../architecture/prod-strategy-architecture.md#live-data-path)), so it is the time
to hand it over plus any strategy work already running, not a wait for the
next market data message. On Crystal, UNIV3, and UNIV4 it also includes reading
the transaction's block and logs from the chain, which the worker does before it
passes on the result.

**Differences across hosts:** each time is the wall clock of the host that
took it. A difference between a recorder's time (#2, #3) and the strategy's
(#4 onward) holds only when both run on one host or their clocks are closely
synchronized.

**Aggregates:** the live status line also reports, per window, the time each
envelope takes, the stretches between NATS reads, and delivery from publish
to read; see
[Envelope Timing](../architecture/prod-strategy-architecture.md#envelope-timing).

### Older Files

On REST and RPC venues, `send_done_ts` used to be when the response or receipt
arrived, so `send_done_ts - send_start_ts` was the whole round trip. A file from
one of these venues with any `send_done_ts` filled in is an older one: newer files
always leave it empty. A single empty value does not show that a file is new,
since a failed send could leave one before too.

KURU2 through Relay fills it in both. In older files it is when Relay's response
arrived, and in newer ones when the write finished. The columns don't say which,
so don't compare it across old and new files.

On Crystal, UNIV3, and UNIV4, `answer_observed_ts` for our own transactions
changed too. In older files it is when the worker had read the transaction's
block and logs, after the receipt arrived. There, `send_done_ts` is normally
the receipt's arrival, since the send usually returns with it.

Everywhere else, `answer_observed_ts - send_start_ts` means the same in old and
new files. `send_done_ts` never changed for orders sent over a websocket on other venues.

Reading or syncing an old file does not convert it.
