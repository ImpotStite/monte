# Live deployment design

- **Built-in venue recorders both record and publish.** Each venue recorder
  writes segments to disk and, when `MARKET_DATA_NATS_URL` is set, publishes the
  live stream on NATS. For external or custom feeds that publish canonical live
  envelopes directly to NATS without a dedicated recorder, the optional
  standalone `envelope_archiver` binary archives configured NATS subjects to
  Avro segments under `MARKET_DATA_ROOT/external/`.
- **The live stream is best-effort, never an archive.** A slow or unavailable
  NATS server can lose the live copy while recording continues, and a
  successful publish does not confirm a durable disk write.
- **Delivery is not lossless and there is no gap repair.** A live strategy
  detects a skipped `publisher_sequence` and holds that feed invalid; a new
  consumer waits for the next book snapshot.
- **Every strategy must receive every message for its subjects.** Do not use
  queue groups, and keep the plain-TCP bus on a protected network.
- **Segments reach Postgres and object storage on independent timers,** so an
  upload backlog does not hold new local coverage out of the segment index.
- **The checked-in deployment files are templates;** they do not prove which
  services run on a host.

Commands: [Deployment](../operations/deployment.md). Recorder settings:
[Live recording setup](../operations/recorder-setup/README.md). External
producers and `envelope_archiver`:
[External Feeds & Archiving](../operations/external-feeds.md).

## Contents

- [Implemented services](#implemented-services)
- [Live transport](#live-transport)
- [Envelope](#envelope)
- [Strategy lifecycle](#strategy-lifecycle)
- [Archive and metadata lifecycle](#archive-and-metadata-lifecycle)
- [Historical jobs](#historical-jobs)
- [Host layout](#host-layout)
- [Proposed extensions](#proposed-extensions)

## Implemented services

| Service | Current behavior |
| --- | --- |
| Recorder | Reads a venue and writes segments. Can also publish the live stream on NATS. |
| Envelope archiver | Optional standalone binary (`envelope_archiver`) subscribing to configured NATS subjects and writing canonical `CanonicalMarketEvent` Avro segments under `MARKET_DATA_ROOT/external/`. See [External Feeds & Archiving](../operations/external-feeds.md). |
| Live strategy | Reads the live stream and runs signals and actors. Live mode sends real orders; shadow mode does not. |
| LiveViewer | Reads the live stream and strategy status. Sends operator controls. |
| Spool ingestion | Registers finalized local segments in the segment index (Postgres). |
| Upload | Copies pending segments to object storage. Records progress per file. |
| Manifest export | Exports uploaded or verified segment rows for historical fetch. |
| Hourly statistics | Replays segments and loads aggregate statistics into Postgres. |
| Historical research | Fetches archive partitions and runs signal sampling or simulation jobs. |

- Built-in venue recorders own both recording and live stream publication.
- External publishers that emit canonical live envelopes on NATS can be
  archived by `envelope_archiver` using best-effort Core NATS; a durable stream
  between recording and archiving is not implemented.

```mermaid
flowchart LR
    Venue[Venue] --> Recorder[Recorder]
    Recorder --> Avro[Local segments]
    Recorder --> NATS[Best-effort Core NATS]
    NATS --> Strategy[Live strategy]
    NATS --> Viewer[LiveViewer]
    Avro --> Spool[Segment spool]
    Spool --> DB[Segment index]
    Avro --> Upload[Upload job]
    DB --> Upload
    Upload --> Store[Object storage]
    Store --> Research[Historical research]
    DB --> Dashboard[Data Dashboard]
```

## Live transport

- Publication is enabled by `MARKET_DATA_NATS_URL` in the recorder
  environment, with `NATS_URL` and `NATS_ADDR` as fallbacks:

  ```sh
  export MARKET_DATA_NATS_URL=nats://127.0.0.1:4222
  ```

- Subjects are lowercase `md.<venue>.<symbol>.<channel>`:

  ```text
  md.kuru2.monusdc.default
  md.coinbase.monusd.default
  md.hyperliquid.monusdcp.default
  ```

- The channel is a stream namespace, not a books-vs-trades split; both update
  types normally use `default`.
- Every publisher also sends, every 2 seconds, its instrument list on
  `md.<venue>.instruments`: one small message per venue naming each market
  (subject, exchange, and instrument) it has published since it started.
  A consumer that wants to know what is live, such as LiveViewer's
  instrument picker, reads these instead of the stream. The subject has
  three tokens, so `md.*.*.*` does not match it, and the message is a
  `Heartbeat` envelope with an `instruments` field, so a consumer on `md.>`
  passes over it. A recorder's NATS permission (`md.<venue>.>`) already
  covers it. See `crates/market_data/src/instrument_list.rs`.
- Each strategy must receive every message for its subjects. Do not use queue
  groups to distribute one feed across strategies.
- The publisher writes each envelope to the NATS socket from the recorder's
  own thread, without blocking. What the socket does not take at once waits
  in a best-effort backlog, 8 MiB by default, overridden by
  `MARKET_DATA_NATS_BACKLOG_BYTES`; an envelope that would overflow it, or
  that comes while NATS is disconnected, is dropped. A slow or unavailable
  NATS server can lose the live copy; recording continues.
- A recorder can also serve its envelopes to processes on the same host
  through shared memory, without NATS in between. A strategy chooses this per
  feed. See
  [Reading a Recorder Directly](../operations/live-strategies.md#reading-a-recorder-directly).
- Recorders can queue Avro appends on background threads before publication,
  so a successful live publish does not confirm a durable disk write.
  Rotation and clean shutdown wait for pending archive work.
- The built-in NATS transport is plain TCP, with no TLS. Clients can
  authenticate with credentials in the NATS URL, and the server can limit
  each identity's subjects (see [NATS Server](../operations/nats-server.md));
  keep the bus and its monitoring endpoints on a protected network.

## Envelope

Each live stream message is a JSON envelope. Serialization is in
[live_publish.rs](../../crates/market_data/src/live_publish.rs); decoding is in
[live_consume.rs](../../crates/market_data/src/live_consume.rs).

```json
{
  "schema_version": 1,
  "feed_id": "KURU2.MONUSDC.default",
  "exchange": "KURU2",
  "instrument": "MONUSDC",
  "channel": "default",
  "publisher_sequence": 42,
  "publisher_session_id": "session-id",
  "packet_type": "Data",
  "event_ts_ns": 1780000000000000000,
  "received_ts_ns": 1780000000000000100,
  "updates": [
    {
      "type": "BookSnapshot",
      "bids": [{ "price": 1.01, "quantity": 10.0 }],
      "asks": [{ "price": 1.02, "quantity": 11.0 }]
    }
  ]
}
```

Fields:

- `schema_version`: currently `1`.
- `feed_id`: canonical instrument plus channel.
- `exchange`, `instrument`, `market_type`, and `channel`.
- `publisher_sequence` and `publisher_session_id`.
- `packet_type`: the publisher writes `Data`.
- `event_ts_ns`, `received_ts_ns`, `normalized_ts_ns`, and `published_ts_ns`.
  A websocket recorder takes `received_ts_ns` from when the socket read that
  completed the message returned its bytes, beneath TLS and websocket
  framing. `published_ts_ns` is taken as the
  envelope is written to the NATS socket, after it is serialized, so
  `published_ts_ns - received_ts_ns` covers all of a websocket recorder's
  work on the message, including the frames read with it that share its
  envelope. It is the envelope's last field, appended to the
  serialized rest at write time. An on-chain recorder stamps a block only
  once it has fetched and applied it, so its fetch is not counted (see
  [Timestamps](../concepts/timestamps.md#recording-on-chain-receive-time)).
- `source`: optional source sequence metadata.
- `updates`: ordered update objects, each with a `type`.

Update types:

- `MarketDataUpdate`: a whole normalized update in its serde form. Every
  on-chain venue, HelloTrade, Hyperliquid, Pyth Pro, Upbit, and Databento MBO send
  these, so the consumer rebuilds exactly the update replay builds, with no
  per-venue code on either side. Most level-venue recorders also send a trade
  this way when it has a venue time, which
  [`AggressorTradeImpulse`](../signals/aggressor-trade-impulse.md) groups by.
  Crypto.com and Extended send a flat `Trade` with the venue time in
  `trade_ts_ns`, because the consumer also orders their trades by it and by
  trade ID.
- `BookSnapshot`, `BookDelta`, `Trade`, `Scalar`, and `Status`: normalized
  typed updates accepted by `live_consume`.
  - Legacy level-venue recorders still emit `BookSnapshot`, `BookDelta`,
    `Trade`, and `Status`; new built-in recorders should use
    `live_updates_from_market_data_updates`.
  - `Scalar` carries `{ "type": "Scalar", "key": "<key>", "value": <number> }`
    (omit `value` or set it to `null` to explicitly invalidate `key`), feeding
    [`ExternalScalar`](../signals/external-scalar.md) signals.
- `Status` is telemetry and does not become an Engine update.
- The parser accepts snake-case spellings such as `book_delta` and `scalar`.
- External publishers may use the reserved external venue prefixes `EXT`,
  `EXTERNAL`, or `EXT_<NAME>` (for example, `EXT_MODEL.MONUSDC`). Those venues
  default to base-unit quantities in
  [instrument metadata](../reference/instrument-metadata.md) so external feeds
  do not need entries in the checked-in venue catalog, while unknown built-in
  venue names remain rejected.

Consumer behavior:

- Envelopes retain decoded venue quantities. Consumers apply
  [instrument metadata](../reference/instrument-metadata.md) before Engine
  processing.
- Sequence fields do not make delivery lossless. A live strategy detects a
  skipped `publisher_sequence` and holds that feed invalid; see
  [Gapped](feed-validity.md#gapped).
- There is no snapshot request protocol or automatic gap repair. A newly
  started consumer depends on subsequent book snapshots and updates.

## Strategy lifecycle

- A strategy process starts independently of recorders.
- The strategy process derives subjects from `strategy.feeds` unless the operator supplies
  subjects.
- Live modes start stopped by default. A stopped process still receives data
  and publishes status.
- The strategy owns its positions, orders, PnL, and control state. The viewer
  only displays that state and forwards controls, so a viewer failure does not
  stop the strategy loop.

See [Production strategy architecture](prod-strategy-architecture.md) for
execution and controls, and
[Running live strategies](../operations/live-strategies.md) for commands.

## Archive and metadata lifecycle

1. The recorder finalizes a segment.
2. The recorder writes a segment event to the local segment spool.
3. The ingestion service registers the segment in the segment index.
4. The upload service copies the file to object storage.
5. The upload service updates the row after that file completes.
6. The manifest exporter writes the uploaded segment metadata.

- The ingestion and upload timers are independent, so an upload backlog does
  not keep new local coverage out of Postgres.
- The dashboard reads Postgres without waiting for manifest export.
- The normal exporter includes `uploaded` and `verified` rows. The default
  daily export covers yesterday in UTC; a repaired older date needs an
  explicit export.

See [Segment Index](segment-index.md) for why, and
[CLI commands](../reference/cli-commands.md#market-data-maintenance) for upload
and fetch examples.

## Historical jobs

- Object storage supplies archive partitions to historical hosts; local
  catalogs and caches support repeated replay.
- `envelope_archiver` writes canonical Avro segments (schema
  [canonical_market_event.avsc](../../crates/market_data/schemas/canonical_market_event.avsc),
  carrying envelope metadata including `publisherSequence` and
  `publisherSessionId`) under
  `MARKET_DATA_ROOT/external/<exchange_lower>/<instrument_lower>/<channel>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro`
  using UTC-aligned windows (`SEGMENT_SECONDS`, default `900`), rotates expired
  idle partitions even during steady traffic on other subjects, announces
  finalized segments to `MARKET_DATA_SEGMENT_SPOOL`, and exits fail-fast with
  an error if its NATS connection drops or an archive write or rotation fails.
  Configuration uses `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`,
  `MARKET_DATA_NATS_URL` (or `NATS_URL`), `ARCHIVE_NATS_SUBJECTS` (subject
  patterns must be disjoint so NATS does not deliver duplicate copies of a
  message), `SEGMENT_SECONDS`, and `AVRO_CODEC`.
- `GenericHistoricalSource` replays archived canonical envelopes (book
  snapshots, book deltas, trades, and scalar updates) directly through
  `HistoricalMarketDataReader` for `signal_sampling`, `strategy_simulation`,
  and `feed_replay`, preserving exact live envelope packet boundaries without
  merging distinct envelopes that share a timestamp. Per-instrument
  `feed_settings` accepts `archive_source` (`"native"` or `"external"`) and
  `archive_channel` (lowercase `[a-z0-9_-]`, implying `"external"` and
  disallowed with `"native"`) to select an external archive or specific channel
  even when a native venue archive exists. `monte.market_data.catalog` indexes
  `external/` partitions while preserving their channel. For step-by-step setup
  and examples, see [External Feeds & Archiving](../operations/external-feeds.md).
- `scripts/signal_sampling/historical_research.py` fetches partitions and runs
  signal sampling.
- `scripts/signal_sampling/historical_dispatch.py` builds SSH plans for
  day-based jobs and launches them only with `--execute`. Start from
  [deploy/historical-dispatch.json.example](../../deploy/historical-dispatch.json.example).
- Separate day shards do not share signal state. Use an explicit warmup
  interval for stateful signals. A lookahead that reaches past midnight
  stays empty, and `EndSampler` works only in a job within one day.
- Backfills use isolated staging and checkpoint paths; finalize and inspect
  their files before promotion. See
  [Data backfill](../operations/data-backfill/README.md).

## Host layout

- One host can run recording, strategies, and research, but they then compete
  for CPU, memory, disk, and network. Move research to separate historical
  hosts when it disrupts recording or execution. See
  [Host Roles](../operations/host-roles.md).
- The host installer targets Debian/Ubuntu. The service generator writes
  systemd units and helper scripts.
- The checked-in deployment files are templates; they do not prove which
  services run on a host.

## Proposed extensions

Design goals only. Do not rely on them until their implementation and tests
exist:

- A durable stream between recording and a separate archiver.
- A publisher snapshot request API with a sequence boundary.
- Consumer buffering during snapshot bootstrap.
- Automatic resynchronization after a sequence gap.
- Broader reconciliation and alerting for local files, object storage, and
  Postgres.
