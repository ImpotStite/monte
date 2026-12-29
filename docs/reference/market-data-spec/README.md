# Market Data Storage and Replay Specification

Monte records each venue's market data to files, then replays those files to
research Signals and simulate Strategies. A replay is only useful if a Strategy
sees what it would have seen live, in the same order. This page is the contract
that makes that true. Read it before you change a recorder, the code that parses
a venue's messages, or replay itself.

To only use recorded data, read [Timestamps](../../concepts/timestamps.md)
instead. For what a recorder is and does, read
[Recording](../../architecture/recording.md) first.

The three rules that matter most:

1. **Replay runs in the order data was received**, not in the order venues say
   things happened.
2. **Files keep the venue's own quantities.** They are converted when read.
3. **Live and replay build the same packets** from the same data.

| Page | Covers |
| --- | --- |
| This page | Replay order, timestamps, and how files are found |
| [Public Websocket Feeds](public-feeds.md) | File layout for CDC, Hyperliquid, Coinbase, Kraken, Polymarket, and Upbit |
| [On-chain Recording Engine](onchain-engine.md) | How data is recorded from a blockchain, and restarts |
| [Each venue's page](../../venues/market-data/README.md) | That venue's messages, files, and settings |
| [Recorder Setup](../../operations/recorder-setup/README.md) | Running recorders |

## Contents

- [Terms](#terms)
- [Quantity Conversion](#quantity-conversion)
- [Replay Contract](#replay-contract)
- [Timestamp Basis](#timestamp-basis)
  - [Clock field per venue](#clock-field-per-venue)
  - [What the clock decides](#what-the-clock-decides)
  - [File names and discovery](#file-names-and-discovery)

## Terms

- **Segment:** one recorded file, holding one instrument's data for up to 15
  minutes, in [Avro](https://avro.apache.org/docs/) format.
- **Update:** one change: a new quantity at a price, an order added or removed,
  or a trade.
- **Packet:** the updates that share one timestamp. The Engine applies them all
  before any Actor reacts, so a Strategy never sees half a message.
- **Envelope:** a packet as a recorder publishes it to live Strategies.
- **Book snapshot:** the whole order book at one moment. Replay starts from one,
  then applies the updates after it.

The [Glossary](../../glossary.md#market-data-recording) has the full definitions.

## Quantity Conversion

Some venues count quantities in contracts rather than in the asset itself.
Segments and envelopes keep the venue's number. Replay and live Strategies each
multiply it by the instrument's `quantity_multiplier` as they read it, and leave
prices and raw fields alone. See [Instrument Metadata](../instrument-metadata.md).

## Replay Contract

Two types in `monte-market-data` do the work:

1. **`HistoricalMarketDataReader`** reads one instrument's segments and groups
   rows with the same timestamp into packets. A recorder publishes the same rows
   as one envelope, so a live Strategy gets the same packet.
2. **`HistoricalReplayRun`** merges the packets of every instrument in the run
   and hands them to the `MarketDataEngine`.

The order is always the same for the same input:

- **Within one instrument**, rows stay in the order they were recorded. CSV
  signal sampling loads a minute at a time, which can change the order across a
  minute boundary; see
  [Signal sampling input memory](../../core-workflow/profiling.md#signal-sampling-input-memory).
- **Across instruments**, the earliest packet goes first. If two have the same
  timestamp, the instrument listed first in the run's config goes first.

## Timestamp Basis

One trade can have three times: when the venue matched it, when the venue sent
the message, and when our recorder received it. Suppose Binance and Coinbase
prices move together, and Coinbase's message takes 50 ms longer to reach us.
Ordered by the venues' times, a replay would show the Coinbase move 50 ms before
a live Strategy could have known about it, and a Signal built on that would look
better than it is.

So **replay runs on receive time**, the time the data was received. Venue clocks
also lag, round to the millisecond and sometimes jump.

**Data from a blockchain** follows the same rule with one more step. A block's
own time is a whole second, and the recorder receives the block about 2 seconds
later, because it waits until the block can't be undone. On these venues
(Aftermath Perps, Crystal, Kuru, KURU2, PENDLE, SLIPSTREAM, UNIV3, UNIV4):

- A recorder following the chain stamps each block when it receives it, and
  saves that on every row as `receivedTimestampNs`. The live stream carries the
  same time. Within a run, each block's time is later than the one before.
- Rows that were never received live have a null `receivedTimestampNs`: those
  from a backfill, or from catching up after a restart. They replay on block
  time. Archives from before the field existed do too.
- A book snapshot carries the receive time of the last block in it, or of a
  later repair, and replay doesn't show it sooner. See [Snapshots](onchain-engine.md#snapshots).
- An instrument never goes back in time. Once it has replayed a receive time, a
  later row without one is moved up to it.

The code is in `replay/receive_time.rs`.

### Clock field per venue

Use this table to find which field holds which time, for example when you read
segments directly or add a venue. Every archived time is in nanoseconds since the
Unix epoch, whatever unit the venue sent.

| Column | What it is | Usual field in the segment |
| --- | --- | --- |
| **Receive time** | When the recorder received the data. Replay runs on this. In code, `MarketUpdateHeader::timestamp_ns`. | `receivedTimestampNs` |
| **Venue time** | When the venue says it happened. Used only by a simulator matching on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). In code, `MarketUpdateHeader::venue_timestamp_ns`. If it equals the receive time, the venue sent none. | `timestampNs` |
| **Publish time** | When the venue sent the message, if it says so separately. Replay ignores it; it is useful for measuring delays. | `eventTimestampNs` |

For receive time, the table gives the segment's field. For the other two, it
gives the venue's own field that the value is read from, such as `T` or `E` in
Binance's messages. A **minute image** is a book snapshot the recorder writes
itself each minute, so it has no venue time.

| Venue (stream) | Receive time | Venue time | Publish time |
| --- | --- | --- | --- |
| **HelloTrade** | `timestampNs` (recorder receive time) | `sourceTimestampNs` (0 when absent) | Not archived |
| **Arcus** perp | `receivedTimestampNs` | `timestamp` (engine time, μs → ns; minute images and empty books use write time) | Absent |
| **Aster** perp — book (`depth@100ms`) | `receivedTimestampNs` | `T` (transaction time, ms → ns; minute images and empty invalidation snapshots use receive time) | `E` (publish time, ms → ns; `null` on synthetic images) |
| **Aster** perp — trades (`trade`) | `receivedTimestampNs` | `T` (transaction time, ms → ns) | `E` (publish time, ms → ns) |
| **Bullet** perp — book (`@depth100`) | `receivedTimestampNs` | `T` (chain-state time, μs → ns; minute images and disconnect markers use receive time) | `E` (publish time, μs → ns; `null` on synthetic images and disconnect markers) |
| **Bullet** perp — trades (`@aggTrade`) | `receivedTimestampNs` | `T` (trade time, μs → ns) | `E` (publish time, μs → ns) |
| **ATLAS** — book (`order_book` + `bbo`) | `receivedTimestampNs` | `order_book` `timestamp` (ms) / `bbo` `T` (ms); empty unseed snapshots use `receivedTimestampNs` | Not archived |
| **ATLAS** — trades (`trades`) | `receivedTimestampNs` | Trade `timestamp` (ms) | Not archived |
| **Based** perp — book (`depth@0ms`) | `receivedTimestampNs` | `T` (Atlas matching-engine time; falls back to `E`; minute images use write time) | `E` (Based API publish time; `null` on minute images) |
| **Based** perp — trades (`trade`) | `receivedTimestampNs` | `T` (Atlas trade execution time) | `E` (Based API publish time) |
| **Binance** spot — book (`depth`) | `receivedTimestampNs` | `receivedTimestampNs` (spot partial depth has no venue time; diff depth uses `E`, minute images use write time) | `E` (diff depth only; `null` on partial depth / minute images) |
| **Binance** spot — trades (`trade`) | `receivedTimestampNs` | `T` (trade execution time) | `E` (event/send time) |
| **Binance** perp — book (`depth`) | `receivedTimestampNs` | `T` (transaction time; falls back to `E`; minute images use write time) | `E` (event/send time; `null` on minute images) |
| **Binance** perp — trades (`trade`) | `receivedTimestampNs` | `T` (trade execution time) | `E` (event/send time) |
| **Bitget** — book (`books50` / `books`) | `receivedTimestampNs` | `data[].ts` (ms; minute images use write time) | Envelope `ts` (ms; `null` on minute images) |
| **Bitget** — trades (`publicTrade`) | `receivedTimestampNs` | `data[].T` (trade fill time, ms) | Envelope `ts` (ms) |
| **BULK** — book (`l2Delta`) | `receivedTimestampNs` | `data.book.timestamp` (ns; minute images use write time) | Not archived |
| **BULK** — trades (`trades`) | `receivedTimestampNs` | `data.trades[].time` (ms → ns) | Not archived |
| **Bybit** — book (`orderbook`) | `receivedTimestampNs` | `cts` (matching-engine time; falls back to `ts`; minute images use write time) | Not archived |
| **Bybit** — trades (`publicTrade`) | `receivedTimestampNs` | `T` (trade fill time) | Not archived |
| **Coinbase** — book (`level2`) | `receivedTimestampNs` | Envelope `timestamp` on snapshots; max level `event_time` on updates | Not archived |
| **Coinbase** — trades (`matches`; legacy `market_trades`) | `receivedTimestampNs` | Trade `time` | Not archived |
| **CDC** — book (`book`, `book.update`) | `receivedTimestampNs` | `tt` (matching-engine time, ms; falls back to `t`; minute images use write time) | `t` (publish time, ms; `null` on minute images) |
| **CDC** — trades (`trade`) | `receivedTimestampNs` | `t` (trade execution time, ms) | Not archived |
| **EdgeX** | `receivedTimestampNs` | Trade `time` (ms), receive time on depth rows | Absent |
| **Extended** — book (`full`, `bbo`) | `receivedTimestampNs` | Envelope `ts` (ms; minute images use write time) | Not archived |
| **Extended** — trades (`trades`) | `receivedTimestampNs` | Trade `T` (ms) | Envelope `ts` (ms) |
| **Gate** — book (`obu`) | `receivedTimestampNs` | `result.t_us` (μs, falls back to `result.t` ms / envelope `time_us`; minute images use write time) | Envelope `time_us` (μs, falls back to `time_ms` / `time`; `null` on minute images) |
| **Gate** — trades (`trades`) | `receivedTimestampNs` | `result.create_time_us` (μs, falls back to `create_time_ms` / `create_time` / envelope `time_us`) | Envelope `time_us` (μs, falls back to `time_ms` / `time`) |
| **Gum Perps** — book (`orderbook`) | `receivedTimestampNs` | `data.timestamp` (chain time, whole seconds → ns) | Envelope `ts` (server send time, ms → ns). Optional `lastUpdatedMs` gives the book cache age at send time |
| **Gum Perps** — trades (`trades`) | `receivedTimestampNs` | `data.time` (chain time, whole seconds → ns) | Envelope `ts` (server send time, ms → ns) |
| **Perpetuals** — [funding](../../operations/data-backfill/README.md#perpetual-funding) | Strategy simulation uses the settlement clock | Exchange settlement time in ns. Gate, HelloTrade and Lighter report seconds, Kalshi and QFEX use RFC 3339 (`funding_time` and hourly `windowStart`), others report ms | — |
| **Hyperliquid** — book (`l2` -> `L2Book`, `bbo`; legacy `l2Book`) & trades | `receivedTimestampNs` | Server `time` | Not archived |
| **Kraken** — book & trades | `receivedTimestampNs` | Message `timestamp` (minute images use write time) | Not archived |
| **Kraken Futures** — book & trades | `receivedTimestampNs` | RFC 3339 `timestamp` (minute images use write time) | — |
| **KuCoin** — book (`obu`, `increment@10ms`) | `receivedTimestampNs` | `d.M` (ns matching-engine time; minute images use write time) | `P` (ns publish time; `null` on minute images) |
| **KuCoin** — trades (`trade`) | `receivedTimestampNs` | `d.M` (ns matching-engine time) | `P` (ns publish time) |
| **Lighter** — book (`order_book`) | `receivedTimestampNs` | `last_updated_at` (μs) | Not archived |
| **Lighter** — trades (`trade`) | `receivedTimestampNs` | `transaction_time` (μs) | Not archived |
| **OKX** — book & trades | `receivedTimestampNs` | `ts` (ms) | Not archived |
| **PENDLELOB** — book (`order-book`) & trades (`OrderFilledV2`) | `receivedTimestampNs` | `timestampNs` stores block time for fills and receive time for snapshots | None |
| **PHOENIX** — book (`l2_book` / `l2Book`) & trades (`trades`) | `receivedTimestampNs` (local receive time live; synthetic slot clock in historical backfills) | `timestamp_s` (Solana slot timestamp, s → ns); live `l2Book` frames carry the API server's broadcast time in whole seconds instead | Not archived |
| **Polymarket** — book (`book`, `price_change`) | `receivedTimestampNs` | `timestamp` (ms; minute images use write time) | Not archived |
| **Polymarket** — trades (`last_trade_price`) | `receivedTimestampNs` | `timestamp` (ms) | Not archived |
| **Ondo Perps** — book and trades | `receivedTimestampNs` | Row `time` (RFC3339 ns) | Frame `timestamp` (RFC3339 ns) |
| **QFEX** — book (`level2`) & trades (`trade`) | `receivedTimestampNs` | `time` (RFC3339 ns) | Not archived |
| **Kalshi** — book (`orderbook_snapshot`, `orderbook_delta`) & trades (`trade`) | `receivedTimestampNs` | `ts_ms` / `ts` / `sending_ts_ms` (ms/s → ns; minute images use receive time) | `sending_ts_ms` (`eventTimestampNs`) |
| **Travix** — book (`v1_orderbook`) | `receivedTimestampNs` | — (no venue timestamp on book frames; `timestampNs` stores receive/image time) | Not archived |
| **Travix** — trades (`v1_trades`) | `receivedTimestampNs` | `timestamp` (ms; falls back to receive time if absent) | Not archived |
| **Upbit** — book (`orderbook`) | `receivedTimestampNs` | `timestamp` (`tms`, ms) | `timestamp` (`tms`, ms) |
| **Upbit** — trades (`trade`) | `receivedTimestampNs` | `trade_timestamp` (`ttms`, matching-engine execution time, ms) | `timestamp` (`tms`, message publish time, ms) |
| **Databento** — events | `tsRecvNs` (Databento gateway `ts_recv`) | `tsEventNs` (`ts_event`) | `tsInDelta` (optional ns delta; not a separate epoch timestamp) |
| **Databento** — MBO `snapshots` | `snapshotTimestampNs` (Databento gateway `ts_recv`) | `snapshotTimestampNs` | — |
| **Pyth Pro** | `tsUpdateNs` (Pyth's channel tick time) | `tsFeedNs` (when the price was generated) | — (`tsLocalRecvNs`, the recorder's receive time, is archived for latency analysis) |
| **On-chain** (Aftermath Perps, Crystal, Kuru, KURU2, PENDLE, SLIPSTREAM, UNIV3, UNIV4) | `receivedTimestampNs` where not null, else `timestampNs` (block or Sui checkpoint time) | `timestampNs` (block or checkpoint time; `venue_timestamp_ns` is `None` on chain) | — |
| **On-chain snapshot streams** | `snapshotTimestampNs` (block time) | `snapshotTimestampNs` (block time) | — |

Three venues are exceptions to what their field names suggest:

- **Databento's receive time** is when Databento's own gateway received the data,
  not our recorder.
- **Pyth Pro** replays on `tsUpdateNs`, the time Pyth published the price, so that
  a backfill from its history replays like a live recording. See
  [Pyth Pro](../../venues/market-data/pyth.md#clock-and-latency).
- **HelloTrade** stores receive time in `timestampNs`, which holds venue time
  or block time elsewhere. Its files have a `timestamp_basis` metadata key that
  says so.

### What the clock decides

For most venues, receive time decides three things, and they must agree:

- which rows are in a replay's time range, and their order;
- which rows form one packet, so that a packet is one message from the venue
  rather than rows whose rounded venue times happen to match;
- which segment a row goes in, so that a file's name covers the times replay
  searches for.

**On-chain venues use block time to store and find rows, and receive time to
replay them.** After a restart, a recorder records its unfinished segment again
from the chain. It gets the same blocks, but at different receive times, so only
block time gives the same files.

Replay therefore reads by block time, then moves each packet to its receive time:

- Several blocks can share one whole-second block time. Replay splits them into
  one packet per block, as live sent them.
- A block near the end of a replay window may have been received after it. It is
  carried into the later window, not dropped.

### File names and discovery

A segment is named for the time it covers:
`<segment_start_ns>_<segment_end_ns>.avro`. A run's first file starts when the
run did, and its last ends when the recorder stopped. So a file never claims time
it didn't record, and files recorded without a break leave no gap between names.

**Replay looks for files up to one second outside the range you ask for**, then
keeps only the rows inside it. Older archives need this: they were named from
their last row, sometimes on a different clock, so a row can fall slightly outside
its file's name. The largest difference seen is about 200 ms.
