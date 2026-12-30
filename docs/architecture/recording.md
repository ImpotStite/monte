# Recording

- **Every recorder writes one segment per instrument, stream, and UTC-aligned
  window** (`SEGMENT_SECONDS`, 900 in production). Batching, catch-up, and
  restarts never move a boundary; only a run's first window is partial, and a
  gap in the data shows as a gap in the segment names.
- **Whether a venue can re-fetch the past decides how restarts work.** A
  websocket venue cannot: a restart ends the earlier segment and starts a new
  one. An on-chain venue can: a restart re-seeds from its newest book snapshot
  and re-records the open window into its single segment.
- **Every segment carries its market definition** in its header, and every
  finalized segment is announced to the segment spool
  (`MARKET_DATA_SEGMENT_SPOOL`, required; `none` opts out). The spool is how a
  segment gets registered in the segment index and uploaded.
- **Order-by-order venues write a full book snapshot every minute,** so
  replay can seed a book close to any start time.
- **A live-only recorder exits if any required connection fails.** Multiple
  connections can share a process when they restart together. The service
  manager restarts the recorder and the gap shows in the segment names.
- **The live stream must match replay exactly,** and a recorder publishes
  every envelope it numbers, even one that normalizes to no updates: a hole in
  `publisher_sequence` holds the consumer's feed invalid.

Book models and feed semantics: [Market Data](../concepts/market-data.md).
Settings and supervision: [Live Recording Setup](../operations/recorder-setup/README.md).
On-chain engine and storage: [Market Data Storage And Replay Spec](../reference/market-data-spec/README.md).
Past ranges: [Data Backfill](../operations/data-backfill/README.md). Output
invariants: [Market Data Correctness](market-data-correctness.md).

## Contents

- [Kinds Of Recorder](#kinds-of-recorder)
- [What Every Recorder Writes](#what-every-recorder-writes)
- [Windows And Segments](#windows-and-segments)
- [Book Images](#book-images)
- [Restarts And Crashes](#restarts-and-crashes)
- [Connections](#connections)
- [The Live Stream](#the-live-stream)
- [On-chain Backfill Notes](#on-chain-backfill-notes)
- [Known Gaps](#known-gaps)

## Kinds Of Recorder

Every recorder is the same program, `recorder` in `crates/market_data_recorder`,
run with the venue as its argument: `recorder hyperliquid`. The deployment config
and these docs call that one `hyperliquid_recorder`. Each venue runs as its own
process, in one service unit (one per category for Binance, Bitget, Bybit,
Gate, KuCoin, and OKX, and one per Databento `(dataset, schema)` subscription).

| Kind | Venues | Writer | Can re-fetch the past |
| --- | --- | --- | --- |
| Websocket, level-based | Binance, Bitget, Bybit, CDC, Coinbase, Gate, Gum, Hyperliquid, Kraken, KuCoin, Lighter, OKX, PENDLELOB, Polymarket, QFEX, Travix, Upbit | `RotatingAvroWriter` | No: a stopped recorder leaves a gap |
| Websocket, level-based | HelloTrade | Its own archive writer | No |
| Market-data API | Databento | `RotatingAvroWriter`; `databento_backfill` for history | Yes, through the historical API |
| Market-data API, quotes only | [Pyth Pro](../venues/market-data/pyth.md) | `RotatingAvroWriter`; `pyth_backfill` for history | Yes, through the REST history API |
| On-chain, order-by-order | Crystal, KURU2 | The shared on-chain engine (`OnchainVenue`) | Yes, from chain logs |
| On-chain, levels drawn from a pool | PENDLE, SLIPSTREAM, UNIV3, UNIV4 | The shared on-chain engine (`OnchainVenue`) | Yes, from chain logs |

In this table and below, **level-based** feeds report aggregated quantity per
price level (`price → qty`), **order-by-order** feeds report individual resting
orders with order IDs, **pool** feeds discretize an on-chain AMM liquidity
curve into price levels, and Databento's **MBO** vs. **MBP-N** schemas stand
for Market-By-Order (individual orders) vs. top-N Market-By-Price (aggregated
levels).

Whether a venue can re-fetch the past is the main difference between the
kinds: it decides how restarts work, whether a gap is permanent, and whether
the venue can be backfilled. Kuru is retired and no longer recorded; its
recorder remains because the checked-in Kuru fixtures are reproduced with it.

A new on-chain (EVM log) venue implements `OnchainVenue` in
`crates/market_data/src/onchain/` rather than a new recording loop. The engine
provides finality, windows, snapshots, resume, the spool, and the live stream.

## What Every Recorder Writes

- **Segments** under `MARKET_DATA_ROOT` (the host's colo tree,
  `/data/market_data/{colo}`; see
  [Colos](segment-index.md#colos)), one per instrument, stream, and
  window, as Avro:
  `<venue>/[<category>/]<stream>/<market directory>/YYYY/MM/DD/<start>_<end>.avro`.
  Stream directory names differ by venue (`events`; `incremental` and
  `snapshot`; `order_events` and `orderbook_snapshots`) and are not renamed.
- **A market definition** in every segment's header (`market_definition`):
  what reading the recording needs. The recorder resolves it from the venue
  at startup, for only the instruments its recorded instruments file
  (`MARKET_DATA_RECORDED_INSTRUMENTS`) lists. See
  [Market Definitions](market-definitions.md).
- **A spool event** for every finalized segment, in
  `MARKET_DATA_SEGMENT_SPOOL`: a small JSON file naming the segment and its
  window. Spool ingest registers it in the segment index and upload copies it
  to object storage; see [Segment Index](segment-index.md). The variable is
  required so a misconfigured recorder fails at startup rather than recording
  into a tree nothing registers; `none` opts out, for tests and smoke runs.
  A segment under its finalized name has been announced, because restarts
  find the segments left to announce by name. If the spool refuses an
  event, the segment keeps a name the recorder's next start picks up:
  - a rotating recorder keeps the open name `<start>.avro`, and startup
    recovery finalizes and announces it;
  - an on-chain recorder, whose files are written under their final name,
    renames the file to `<start>_<end>.avro.unspooled`, which nothing reads
    as a segment, and stops; its next start renames the file back and
    announces it before resuming.
  With segment compaction on, the recorder's spool is the compaction spool:
  the compactor recompresses each segment to the archive zstd level, then
  forwards its event unchanged to the segment spool, so what is registered
  and uploaded is the final file. See
  [Segment compaction](../operations/host-tuning.md#segment-compaction).
- **The live stream**, when a NATS URL is set: normalized envelopes on Core
  NATS. See [The Live Stream](#the-live-stream).

Each recorder takes an exclusive lock (`.writer.lock`) on its venue's
directory, so a second recorder or backfill on the same tree fails at start.
A one-category recorder locks the venue shared and its category exclusively.

## Windows And Segments

A window is a UTC-aligned `SEGMENT_SECONDS` range (900, every service in
production): `:00`, `:15`, `:30`, `:45`. Every segment covers at most one
window.

- Batching, polling, catch-up, and restarts never move a segment boundary.
  A recorder buffers or appends until the window closes.
- Only the first window of a run is partial. A websocket recorder's first
  segment starts when it started recording; an on-chain recorder's starts at
  its first block.
- A segment's end in its name is the window end, or for the last segment of
  a run, when the recorder stopped. A segment never claims coverage it does
  not have, so a gap in the data shows as a gap in the names.

Websocket recorders write the open window to `<start>.avro` on a background
thread and rename it `<start>_<end>.avro` when the window closes or the
recorder stops. On-chain recorders buffer the window in memory and publish
its files complete, through a hidden `.partial` file, when the first block at
or past the window end is processed. They never overwrite an existing
segment.

## Book Images

Replay seeds a book from the newest image at or before its start, then
applies the events after it. How often a recorder writes an image therefore
decides how close to an arbitrary start replay can begin with a complete
book.

- **Order-by-order venues** (on-chain and Databento MBO) must write a full book
  snapshot every minute, in their own snapshot stream (so also one segment per
  window), plus one when a run starts or a market joins. Without one, an
  order-keyed book cannot be rebuilt from events alone.
- **PENDLE, SLIPSTREAM, UNIV3, and UNIV4** write each pool's state every minute in their own
  snapshot stream, from which the level book is drawn.
- **Binance (diff stream), Bitget, Bybit, CDC, Gate, Kraken, KuCoin, and
  Polymarket** recorders keep the book and write an image of it every minute
  into the event stream.
- **Gum, Hyperliquid, non-MBO Databento (`MBP-1`, `CMBP-1`, `MBP-10`), HelloTrade,
  PENDLELOB, QFEX, and Upbit** receive a full book snapshot on every book
  message, so every message is an image.
- **Pyth Pro** sends one quote (best bid and ask) per feed per channel tick;
  every fresh quote is a top-of-book image, and a carried-forward tick changes
  nothing.
- **Coinbase, OKX, and Lighter** send one snapshot, on subscribe. Replay
  builds their books from level updates and holds them invalid until enough
  have arrived.

The per-venue seeding rules and how long each takes are in
[Market Data Feeds](market-data-feeds.md).

## Restarts And Crashes

Recorders finalize their open segments on SIGINT and SIGTERM. Generated units
stop recorders with SIGINT and allow 60 seconds before killing them.

- **A venue that cannot re-fetch** (websocket): a restart mid-window does not
  resume the earlier file. The earlier segment ends where that run stopped,
  and the new one starts where the restart began, so the missing span shows
  in the names. On start, the recorder finalizes any `<start>.avro` a crashed
  run left open, named for its last readable row; a torn last block is
  dropped and a file with no rows is removed.
- **A venue that can re-fetch** (on-chain): nothing is open on disk, so there
  is nothing to finalize. A restart reads where each market's archive ends
  from the segment names, re-seeds each book from its newest book snapshot
  (from the archive, or by walking the chain at that snapshot's block), and
  re-records the open window into its single segment. There is no checkpoint
  file. Details are under "Resume" in
  the [on-chain engine spec](../reference/market-data-spec/onchain-engine.md).

## Connections

For live-only feeds, a dropped connection can lose trades, so a recorder should
be receiving again as soon as possible. New live-only recorders
[reconnect in process](../operations/recorder-setup/README.md#reconnects). They
keep the segment open, and publish and archive empty book snapshots at the
disconnect. Look for these markers when checking a segment for gaps. A new
image restores the book. Trades lost during the gap stay missing unless the
venue sends them again.

Some older recorders exit with an error instead if any required WebSocket ends,
sends a Close frame, or exceeds its silence deadline. They finalize the open
segments so the gap is visible in their names, and the service manager restarts
the recorder.

On-chain recorders follow finalized blocks over a websocket and reconnect
with backoff when it drops, then catch up the finalized head over RPC. Chain
data can be re-fetched, so a reconnect loses nothing.

### Several connections

Some recorders read more than one WebSocket. What losing one should affect
depends on whether the connections feed the same book.

- **Same book: replace them together.** For example, Bybit and OKX read fast,
  shallow updates on one connection and deep updates on another, then merge
  them. If only the deep connection were replaced, its new snapshot could mix
  with older changes from the other. So losing either one replaces both and
  clears every book they feed. This also loses trades on the connection that
  was still working, which is the price of a correct book.
- **No shared book: keep them apart.** Losing one should not interrupt the
  other's markets. Prefer separate units, as Binance, Bitget, Bybit, Gate,
  KuCoin and OKX do with one per category (`<VENUE>_CATEGORY`). The shared
  reconnect loop replaces every connection it manages, so do not put unrelated
  ones in the same loop.

Track each connection independently. Traffic on a healthy socket must never
mask a stalled one. Extended reads three streams per market, and runs a separate
reconnect loop for each market in one process, so losing a stream interrupts only
that market. PENDLELOB still manages multiple sockets in one process that exits
when any of them fails, which interrupts all of its markets.

## The Live Stream

A recorder with `MARKET_DATA_NATS_URL` (or `NATS_URL`) set publishes its
normalized messages as envelopes on Core NATS, subject
`md.<venue>.<instrument>.default` (lowercased): one envelope per market per
socket read. The envelope's format and
consumers are in [Live Deployment Design](live-deployment-design.md).

- Every update must come off the live stream exactly as replay builds it
  from the segment, so research and production see the same data.
- Replay merges the rows of one receive time into one packet, and a
  websocket recorder stamps every frame of one socket read with that read's
  time. So a recorder takes every frame that is ready (`ReadyFrames`), adds
  each event to its market's envelope (`LiveBatcher`), and publishes once
  nothing more is ready: a live strategy then runs one cycle for the read,
  as replay does, instead of one per frame on a partly applied state.
  A consumer folds a run of book deltas into one level batch, and replay
  builds one per row, so the batcher puts a `RowBoundary` update between
  two rows' deltas; it gives no update but ends the run.
  Looking for the rest of the read makes no syscall, and the events' archive
  rows are held (`BackgroundAvroWriter::hold_with`) and queued only after
  the envelope is published, so waking the writer thread never delays it.
  In the recorder latency benchmarks this added about 3 us to receive to
  publish at the median and lowered the p99.
- Bitget, Crypto.com and Extended keep trades in exchange order. Avro marks
  the first retained trade of each message with `batchStart`. NATS puts a
  `RowBoundary` before each batch, including the first, and carries the
  execution time in `trade_ts_ns`. For example, two Bitget messages with
  trade IDs `12, 11` and `15, 14` reach the Engine as `11, 12, 14, 15` in
  one packet when they share a socket read. Both parsers leave unmarked
  trades in their existing order because older recorders ordered them.
  Upgrade live and replay consumers before deploying these recorders.
  Older consumers would apply the raw trades in exchange order.
- To identify the exchange message behind a book change, inspect the
  optional `source.book_rows` list in a NATS envelope. Each entry gives a
  zero-based `update_index` and an `update_count` in the wire `updates`
  array, counting boundary markers when locating the start. It carries the
  row's `source_sequence` even when a later event sets the envelope's sequence.
  OKX and Bitget also report `source_channel` and, when supplied,
  `previous_final_update_id`. Gate and KuCoin provide `first_update_id` when
  supplied. The corresponding Avro fields are `sourceChannel`,
  `previousFinalUpdateId` and `firstUpdateId`. [Bitget](../venues/market-data/bitget.md)
  keeps each depth message, including repeats. Its `book_mode` (Avro
  `bookMode`) distinguishes these rows from older merged changes. A channel
  name alone on an older recording only identifies the message that
  triggered the merged change. Older recordings can lack these fields.
- Each archive row records the `publisher_sequence` of the envelope that
  carried it, so the rows of one envelope share it.
- Each envelope carries a `publisher_sequence` per instrument. A consumer
  reads a hole in the sequence as lost messages and holds its feed invalid;
  see [Feed Validity](feed-validity.md). A recorder therefore publishes every
  envelope it numbers, even one whose message normalizes to no updates.
- On-chain recorders publish only in follow mode, once caught up, starting
  with a book snapshot of every market. Bounded runs never publish.

The invariants a recorder's output must satisfy are in
[Market Data Correctness](market-data-correctness.md).

## On-chain Backfill Notes

These apply to every on-chain recorder run with `END_BLOCK`:

- To split a long backfill into parallel runs whose segments join without
  gaps, start each run at the first block of a window and end it at the last
  block of a window. A run whose `END_BLOCK` falls partway through a window
  leaves that window unwritten.
- A bounded run that dies restarts from `START_BLOCK` rather than resuming,
  so prefer follow mode to catch up a long range.
- The RPC client retries what a provider recovers from on its own (HTTP 429,
  any 5xx, transport faults), backing off from 250 ms to 32 s over nine
  attempts. A 4xx or JSON-RPC error, such as `block range too large`, is not
  retried. `BATCH_BLOCKS` (default 100) sets the `eth_getLogs` span.
  A recorder built with `--features mip16-backfill` reads a bounded backfill's
  logs and headers through MIP-16 (`eth_queryLogs`, `eth_queryBlocks`) instead,
  where the server sizes the pages and `BATCH_BLOCKS` does not apply.
- A failed publish can leave a hidden `.partial` file. Inspect it before
  removing it and retrying.

## Known Gaps

Where recorders do not yet meet the contract above:

- HelloTrade's own archive writer does not finalize a crashed run's open
  segment on start (the finalizer binary in
  [Live recording setup](../operations/recorder-setup/repair.md)
  does), and starts its first segment at its first event rather than when
  recording started.
- Live publishing is best-effort: when its socket backlog (8 MiB,
  `MARKET_DATA_NATS_BACKLOG_BYTES`) is full or NATS is disconnected, it drops
  an envelope after numbering it, which consumers see as a sequence hole.
