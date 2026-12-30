# Arcus Market Data

Live recording of the order book and public trades for Arcus perpetual futures: crypto, US equities, commodities and indices.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals only, e.g. `ARCUS.BTCUSDGP` for `BTC-USD`, `ARCUS.NVDAUSDGP` for `NVDA-USD` |
| **Subscribed sources** | `l2OrderbookUpdates` (100 levels) and `trades` on one public WebSocket, plus `l2Orderbook` while a book seeds or refills |
| **Book** | Every change to the best 100 levels a side, as absolute sizes, and a local image each minute |
| **Trades vs. book** | **Either can come first**, the book for 72% of trades. The Engine leaves the book alone on a trade. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-28 |
| **Per-event updates** | **Yes** for trades, one row per fill. **No** for the book: one update can change several levels |
| **Same-event correlation** | **Yes**. A trade and the book update it caused share `globalSequence` and the engine's timestamp |
| **Venue time ⇒ distinct event** | **No**. Several updates and trades can share a microsecond |
| **Clock** | Replay on `receivedTimestampNs`. Venue-time simulation is supported |
| **Seeding & backfill** | Seeds from an `l2Orderbook` image. Live-only, no backfill |
| **Simulation & trading** | `Levels` queue model, incremental changes, 50 ms book lead · [Arcus Order Entry](../order-entry/arcus.md) |
| **Units** | Base quantities, no `instrument-metadata.json` multiplier |
| **Config hot-reload** | Yes for additions, checked every 60 s by default. Restart to remove markets. Removed markets count toward the 33-market limit until then, and additions that would pass it are refused |

::: warning Watch out
- **The book is at most 100 levels a side.** The recorder keeps only levels it can vouch for, usually 25 to 100 a side. A level that leaves this window is sent as size 0, although its orders may still be resting on Arcus. Don't read a zero far from the best price as a cancel.
- **Missed trades stay missed.** The recorder doesn't fetch trades it missed during an outage, and there is no backfill.
- **Stock splits.** Arcus halts an equity market, multiplies sizes and divides prices, then reopens it. Nothing in the archive marks the change, so don't replay or trade across one. Arcus announces splits in `upcomingCorporateActions` on `GET /v1/markets`.
- **Quiet equities.** Equity markets slow down outside US trading hours, so a long silence there can be normal. The recorder logs a market whose book hasn't changed for 60 s.
:::

## How the Feed Works

### Instruments

Contracts are quoted in USD and settle in USDG, the dollar stablecoin that accounts hold as collateral. `BTC-USD` therefore becomes `ARCUS.BTCUSDGP`: base `BTC`, quote `USDG`, and `P` for perpetual. A few low-priced coins trade in thousands, and keep Arcus's name for the unit: `KBONK-USD` is `ARCUS.KBONKUSDGP`.

The recorder looks up each market in `GET /v1/markets` and saves its tick sizes, quantity step and minimums in every segment. A halted market (`OFFLINE`) doesn't stop the others from recording: its book stays empty until it reopens, first as `POST_ONLY` (accepting only resting orders) after a split. Order entry refuses to start on an `OFFLINE` market. Arcus's numeric `marketId` differs between mainnet and testnet, so config uses the name.

The minimum price step grows with the price. BTC moves in steps of 0.1 up to $500,000 and 0.2 above that. `tick_size` in the segment header is the smallest step, and `tick_tiers` lists the rest.

### Book

`l2OrderbookUpdates` sends each change to the best 100 levels on a side. It has two properties that a plain reader gets wrong:

- **A level can enter the window unannounced.** Suppose the best bid is canceled. The 101st bid is now the 100th, but Arcus sends nothing about it. The recorder remembers how deep it knows each side, drops anything deeper, and fetches a fresh image when fewer than 25 levels are left.
- **The first snapshot can be older than the first change.** The recorder ignores it. It holds changes until an `l2Orderbook` image covers the oldest of them, then applies them on top.

`l2Orderbook` sends full images several times a second. The recorder subscribes only while it needs one, and checks each refill image against the levels it already holds. Images stay on for at least 30 s, and until one has filled the book, so that a market whose levels keep trading away doesn't subscribe and unsubscribe every few seconds.

Every change raises the market's `lastSequenceId` by exactly 1. Any other step means a message was lost, and [the book is cleared](#gaps-and-validity).

### Trades and book alignment

Each fill is one row with the taker's side, both order IDs and both account addresses. Fills of one taker order share `takerOrderId`.

The trade and book channels race each other. Over 40 minutes of BTC, ETH, SOL and HYPE on 2026-12-28 (786 trade messages), every trade shared its `globalSequence` and timestamp with a book update that touched its price. The book update came first for 563 (72%), by up to 20.5 ms, and the trade for 223 (28%), by up to 2.5 ms. Removing a trade's size from the book on arrival would usually remove it twice, so [local trade handling](../../analysis/leading-trades.md#arcus) is off.

### Clock and latency

`timestampNs` is the matching engine's time, in microseconds. In a 20-minute recording on 2026-12-28 from one test host, BTC messages arrived 80 ms later at the median and 100 ms at p99. That includes any clock difference, and mostly reflects the distance to the venue.

## Gaps and Validity

- **Seeding.** The Feed waits for a full image before using changes. See [Feed Validity](../../architecture/feed-validity.md).
- **Sequence gap.** The recorder writes an empty book, fetches a new image and carries on. Three gaps in a row on a market stop it.
- **`degraded` notice.** Arcus sends this when its own feed falls behind, and it often precedes one gap and a new image. Two markets did so in the first seconds of the test recording, and none in the 20 minutes after.
- **Message rate limit.** Arcus allows 1,000 subscribe, unsubscribe and ping messages a minute per IP address. Each connection starts with three per market. The recorder keeps itself to 800: beyond that, image requests and reconnects wait. If Arcus still reports the limit, the recorder empties every book and reconnects after 60 s. Other clients on the same IP address share the limit.
- **Connection loss.** Arcus closes connections after 24 hours. On any loss, the recorder empties every book and [reconnects in process](../../operations/recorder-setup/README.md#reconnects). It pings every 15 s.
- **Live strategy health.** Only a book update can clear a stale hold, and only a full image can clear a gap. A trade does neither.

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). It uses the [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model with a 50 ms book lead, which leaves room above the [longest measured lead](../../concepts/simulator-fill-model/level-venue-measurements.md#arcus). Because a trade and its book update share an engine time, the simulator pairs them by that time and never counts one twice.

Default fees are those of a new account: 1.5 bps maker and 4.5 bps taker. Equity, commodity and index markets charge 0 and 2.25 bps, so set `fees_bps` for those.

- **Cancels against incoming takers.** Arcus is changing how it orders a cancel against a taker order that arrives just after it (release v1.23.0, 2026-12-28). A taker can now fill an order whose cancel has already been received. The simulator doesn't model this.
- **Order limits.** Simulated orders follow the recorded quantity step, minimum quantity and $5 minimum value, as live orders do. They don't follow the coarser price steps at higher prices.

## Recording and Development

See [Live Recording Setup](../../operations/recorder-setup/README.md) for shared settings, supervision and spool handling.

### Configuration

Add this entry to `recorders` in `production-services.json`. It runs as `monte-recorder-arcus.service`.

```json
{
  "name": "arcus",
  "binary": "arcus_recorder",
  "instruments": [{ "market": "BTC-USD" }, { "market": "NVDA-USD" }]
}
```

One recorder takes up to 33 markets. Arcus allows 100 subscriptions per connection, and a market needs two, plus a third while it seeds or refills. A host runs one Arcus recorder.

| Variable | Default | Purpose |
| --- | --- | --- |
| `ARCUS_WS_URL` | `wss://api.arcus.xyz/v1/ws` | Book and trade subscriptions |
| `ARCUS_REST_URL` | `https://api.arcus.xyz` | Market definitions |

::: details Try the recorder locally
Run from the repository root. This records one minute to a temporary directory without registering segments.

```bash
workdir=$(mktemp -d)
printf '%s\n' '{"instruments":[{"market":"BTC-USD"}]}' > "$workdir/instruments.json"
MARKET_DATA_ROOT="$workdir/data" \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS="$workdir/instruments.json" \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin recorder -- arcus
```
:::

### Output

```text
MARKET_DATA_ROOT/arcus/perp/events/<market>/YYYY/MM/DD/START_STOP.avro
```

One [Avro event stream](../../../crates/market_data/schemas/arcus_market_event.avsc) per market, in 15-minute UTC windows.

::: details Wire fields and archive rows
| Field | Mapping |
| --- | --- |
| `sourceSequence` | The market's `lastSequenceId` on book rows. `sequenceNumber` on trades, which counts the whole exchange's events |
| `globalSequence` | `globalSequenceId` on book rows and `sequenceNumber` on trades, so the two can be matched. About 7% of book changes repeat the previous one's |
| `timestampNs` | Engine time, microseconds converted to nanoseconds. Write time on minute images and empty books |
| `eventTimestampNs` | Always null. Arcus sends one timestamp per message |
| `Trade` | `tradeId`, `takerOrderId`, `makerOrderId`, `takerAddress`, `makerAddress` |
:::

::: details Checked against a second connection (2026-12-28)
We rebuilt the books from a 20-minute recording and compared them with `l2Orderbook` images received on another connection at the same `lastSequenceId`, over a shared 15 minutes of BTC, ETH and SOL. All 18,336 book sides matched in every price and size, across at least 51 levels each. All 328 trades that the other connection saw were recorded, and all 56 minute images equaled the rebuilt book.
:::

### Venue documentation

- [Arcus API documentation](https://docs.arcus.xyz)
- [Market list](https://api.arcus.xyz/v1/markets)
