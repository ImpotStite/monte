# External Feeds & Archiving

Publish canonical market-data and model-feature envelopes from any external
process onto Monte's Core NATS bus, consume them live with standard Signals or
[`ExternalScalar`](../signals/external-scalar.md), archive them to Avro with
`envelope_archiver`, and replay them identically in `signal_sampling`,
`strategy_simulation`, and `feed_replay`.

- **No custom venue crate or catalog edits for custom feeds:** use the reserved
  external venue prefixes (`EXT`, `EXTERNAL`, or `EXT_<NAME>`) to stream books,
  trades, or scalar features immediately in base units.
- **No NATS collisions on built-in venues:** publish forwarded built-in venue
  streams on a dedicated channel (for example, `md.binance.btcusdt.bbo`) rather
  than `.default`, then select that archive explicitly in `feed_settings`.
- **Exact live-to-replay parity:** `envelope_archiver` preserves one row per
  live envelope, and `GenericHistoricalSource` replays each row as its own
  `MarketDataPacket` without merging envelopes that share a timestamp.
- **Plain TCP Core NATS:** any language (Python, Rust, Go, C++) can publish in
  ~25 lines with zero NATS client dependencies.

Related docs:
- [`ExternalScalar`](../signals/external-scalar.md) — Signal behavior,
  validity rules, and Python usage.
- [Live Deployment Design](../architecture/live-deployment-design.md) — wire
  envelope contract, transport settings, and archive lifecycle.
- [NATS Server](nats-server.md) — production NATS configuration,
  authentication, and client monitoring.
- [Live Recording Setup](recorder-setup/README.md) — shared recorder
  environment variables, compression settings, and supervision.
- [Run Feed Replay](../core-workflow/feed-replay.md) — inspecting archived
  segments update by update.

## Contents

- [Architecture](#architecture)
- [Step 1: Choose Instrument IDs And NATS Subjects](#step-1-choose-instrument-ids-and-nats-subjects)
  - [Option A: Custom Or Synthetic External Venues](#option-a-custom-or-synthetic-external-venues)
  - [Option B: Built-In Venue Instruments On An Alternate Channel](#option-b-built-in-venue-instruments-on-an-alternate-channel)
- [Step 2: Publish Canonical Envelopes From Any Process](#step-2-publish-canonical-envelopes-from-any-process)
  - [BookSnapshot (BBO Or Multi-Level)](#booksnapshot-bbo-or-multi-level)
  - [BookDelta And Trade](#bookdelta-and-trade)
  - [Scalar (Finite Value And Explicit Invalidation)](#scalar-finite-value-and-explicit-invalidation)
  - [Heartbeat And Instrument-List Announcement](#heartbeat-and-instrument-list-announcement)
  - [Producer Hygiene Rules](#producer-hygiene-rules)
  - [Minimal Zero-Dependency Python Publisher](#minimal-zero-dependency-python-publisher)
- [Step 3: Archive Live Envelopes With `envelope_archiver`](#step-3-archive-live-envelopes-with-envelope_archiver)
  - [Environment Variables](#environment-variables)
  - [Build And Run](#build-and-run)
  - [Disjoint Subject Rule](#disjoint-subject-rule)
  - [Archive Layout, Schema, Rotation, And Supervision](#archive-layout-schema-rotation-and-supervision)
- [Step 4: Inspect And Replay Archived External Feeds](#step-4-inspect-and-replay-archived-external-feeds)
  - [Inspect Segments With `feed_replay`](#inspect-segments-with-feed_replay)
  - [Discover Partitions With `monte.market_data.catalog`](#discover-partitions-with-montemarket_datacatalog)
  - [Live-To-Replay Parity](#live-to-replay-parity)
  - [Replay In `signal_sampling` And `strategy_simulation`](#replay-in-signal_sampling-and-strategy_simulation)
- [Troubleshooting](#troubleshooting)

## Architecture

```mermaid
flowchart LR
    Prod["External Producer (gateway / CEX forwarder / model)"] -->|"Canonical JSON envelopes"| NATS["Core NATS (127.0.0.1:4222)"]
    NATS --> Live["Live Consumers (monte_bot, LiveViewer)"]
    NATS --> Archiver["envelope_archiver"]
    Archiver -->|"CanonicalMarketEvent Avro"| Archive["MARKET_DATA_ROOT/external/"]
    Archiver -->|"Finalized segment events"| Spool["MARKET_DATA_SEGMENT_SPOOL"]
    Archive --> Replay["signal_sampling / strategy_simulation / feed_replay"]
```

- External producers publish JSON envelopes to Core NATS on lowercase
  `md.<venue>.<symbol>.<channel>` subjects.
- Live consumers (`monte_bot`, `LiveViewer`) subscribe directly to Core NATS
  and decode envelopes with [`live_consume.rs`](../../crates/market_data/src/live_consume.rs).
- `envelope_archiver` subscribes to configured NATS subjects and writes
  UTC-aligned Avro segments under `MARKET_DATA_ROOT/external/`, announcing
  finalized files to `MARKET_DATA_SEGMENT_SPOOL` for the standard
  [segment pipeline](segment-pipeline.md).
- `GenericHistoricalSource` replays `MARKET_DATA_ROOT/external/` through the
  shared `HistoricalMarketDataReader` used by `signal_sampling`,
  `strategy_simulation`, and `feed_replay`.

## Step 1: Choose Instrument IDs And NATS Subjects

Every market-data envelope carries an uppercase canonical instrument ID
`<VENUE>.<SYMBOL>` and publishes to the lowercase four-token NATS subject:

```text
md.<venue>.<symbol>.<channel>
```

Each token is lowercased ASCII alphanumeric (any non-alphanumeric character
maps to `_`, with leading and trailing `_` trimmed).

### Option A: Custom Or Synthetic External Venues

Use one of the reserved external venue prefixes for custom model outputs,
oracles, synthetic indices, or external gateways:

- `EXT` (for example, `EXT.BTCUSDT` → `md.ext.btcusdt.default`)
- `EXTERNAL` (for example, `EXTERNAL.ETHUSD` → `md.external.ethusd.default`)
- `EXT_<NAME>` with any non-empty `<NAME>` (for example,
  `EXT_MODEL.BTCUSDT` → `md.ext_model.btcusdt.default`,
  `EXT_ORACLE.ETHUSD` → `md.ext_oracle.ethusd.default`)

Why use a reserved external prefix:

- **Zero `instrument-metadata.json` edits:** `EXT`, `EXTERNAL`, and `EXT_<NAME>`
  default to base units (`quantity_multiplier = 1.0`) in
  [instrument metadata](../reference/instrument-metadata.md), while arbitrary
  unknown venue names remain rejected at startup so typos fail loudly.
- **Zero replay routing config:** `HistoricalMarketDataReader` automatically
  resolves `EXT*` instruments from `MARKET_DATA_ROOT/external/` when
  `archive_source` is omitted.
- **Automatic live discovery:** a live strategy referencing `EXT_MODEL.BTCUSDT`
  in its signal graph automatically derives `md.ext_model.btcusdt.default` from
  `strategy.feeds`.

### Option B: Built-In Venue Instruments On An Alternate Channel

When forwarding an existing built-in venue instrument (such as an external
low-latency BBO feed for `BINANCE.BTCUSDT`), publish on a dedicated lowercase
channel matching `[a-z0-9_-]` (prefer `[a-z0-9_]` so raw NATS subjects match
`live_publish::market_data_subject`, which maps `-` to `_`) rather than
`default`:

```text
Instrument ID: BINANCE.BTCUSDT
Channel:       bbo
NATS subject:  md.binance.btcusdt.bbo
```

Why avoid `.default` on built-in venues:

- Built-in venue recorders publish on `.default` (and on-chain recorders also
  publish `.proposed`). Publishing a second stream for `BINANCE.BTCUSDT` on
  `md.binance.btcusdt.default` interleaves two distinct
  `publisher_session_id`s on the same subject, causing live consumers to
  repeatedly re-seed, detect sequence gaps, and hold the feed invalid.
- A distinct channel (`bbo`, `custom`, `ext`) keeps NATS subjects and
  `MARKET_DATA_ROOT/external/binance/btcusdt/bbo/` isolated from built-in
  native recordings under `MARKET_DATA_ROOT/binance/`.
- Quantity scaling from
  [instrument metadata](../reference/instrument-metadata.md) still applies once
  during live consumption and replay, so publish decoded venue quantities
  (base units for Binance spot/USD-M; contract counts for contract-sized venues
  such as OKX swaps).
- **Current `monte_bot` live scope:** `monte_bot` currently subscribes only to
  `.default` (and `.proposed` for on-chain venues). Option A (`EXT*` on
  `.default`) works live in `monte_bot` today, while Option B custom channels
  are supported for `envelope_archiver` and historical replay
  (`signal_sampling`, `strategy_simulation`, and `feed_replay`).
- In historical replay (`signal_sampling` and `strategy_simulation`), select
  the external archive explicitly via `feed_settings` (see
  [Step 4](#replay-in-signal_sampling-and-strategy_simulation)).

## Step 2: Publish Canonical Envelopes From Any Process

Each NATS message payload is a UTF-8 JSON envelope (serialization reference:
[`live_publish.rs`](../../crates/market_data/src/live_publish.rs); decoder:
[`live_consume.rs`](../../crates/market_data/src/live_consume.rs)).

Required and commonly used header fields:

| Field | Type | Notes |
| --- | --- | --- |
| `schema_version` | integer | Always `1`. |
| `feed_id` | string | `<EXCHANGE>.<SYMBOL>.<channel>` (for example, `EXT_MODEL.BTCUSDT.default`). |
| `exchange` | string | Uppercase venue or external prefix (for example, `EXT_MODEL`, `BINANCE`). |
| `instrument` | string | Uppercase symbol (`BTCUSDT`) or full instrument ID (`EXT_MODEL.BTCUSDT`). |
| `channel` | string | Lowercase channel token matching `[a-z0-9_-]` (for example, `default`, `bbo`). |
| `market_type` | string *(optional)* | Optional tag such as `"spot"` or `"perp"`. |
| `publisher_sequence` | integer | `u64` counter starting at `0`, incrementing by `1` per `(instrument, channel, session)`. |
| `publisher_session_id` | string | Unique ID per publisher process start / connection. |
| `packet_type` | string | `"Data"` for market-data packets; `"Heartbeat"` for liveness or instrument lists. |
| `event_ts_ns` | integer | UTC epoch nanoseconds reported by the upstream source. |
| `received_ts_ns` | integer | UTC epoch nanoseconds when the producer received or generated the event. Primary replay and segmentation clock. |
| `normalized_ts_ns` | integer *(optional)* | UTC epoch nanoseconds after normalization. |
| `published_ts_ns` | integer *(optional)* | UTC epoch nanoseconds when written to the NATS socket. |
| `updates` | array | Ordered list of typed update objects forming one `MarketDataPacket`. |

### `BookSnapshot` (BBO Or Multi-Level)

Publishes a full book image (1-level BBO or multi-level depth) and immediately
seeds a feed. `BookSnapshot` replaces the consumer's entire book for that
instrument.

```json
{
  "schema_version": 1,
  "feed_id": "BINANCE.BTCUSDT.bbo",
  "exchange": "BINANCE",
  "instrument": "BTCUSDT",
  "channel": "bbo",
  "market_type": "spot",
  "publisher_sequence": 0,
  "publisher_session_id": "cex-bbo-20261123-a1b2c3",
  "packet_type": "Data",
  "event_ts_ns": 1795467540000000000,
  "received_ts_ns": 1795467540000250000,
  "published_ts_ns": 1795467540000300000,
  "updates": [
    {
      "type": "BookSnapshot",
      "bids": [
        { "price": 95000.0, "quantity": 1.25 },
        { "price": 94999.5, "quantity": 3.40 }
      ],
      "asks": [
        { "price": 95000.5, "quantity": 0.80 },
        { "price": 95001.0, "quantity": 2.10 }
      ]
    }
  ]
}
```

- For a 1-level BBO forwarder, emit one entry in `bids` and one in `asks`.
- Each level optionally accepts an integer `"order_count"` (`u32`).

### `BookDelta` And `Trade`

Publishes incremental level updates and public trades. Consecutive `BookDelta`
entries in the same `updates` array are grouped into one multi-level book
update; set `"qty_after": 0.0` to remove a price level.

```json
{
  "schema_version": 1,
  "feed_id": "BINANCE.BTCUSDT.bbo",
  "exchange": "BINANCE",
  "instrument": "BTCUSDT",
  "channel": "bbo",
  "publisher_sequence": 1,
  "publisher_session_id": "cex-bbo-20261123-a1b2c3",
  "packet_type": "Data",
  "event_ts_ns": 1795467540100000000,
  "received_ts_ns": 1795467540100180000,
  "published_ts_ns": 1795467540100210000,
  "updates": [
    {
      "type": "BookDelta",
      "side": "buy",
      "price": 95000.0,
      "qty_before": 1.25,
      "qty_after": 1.00
    },
    {
      "type": "BookDelta",
      "side": "sell",
      "price": 95000.5,
      "qty_after": 0.0
    },
    {
      "type": "Trade",
      "side": "sell",
      "price": 95000.0,
      "quantity": 0.25,
      "trade_id": "t-1001"
    }
  ]
}
```

- `side` accepts `"buy"` or `"sell"`.
- `qty_before` and `level` on `BookDelta` and `trade_id` on `Trade` are
  optional.

### `Scalar` (Finite Value And Explicit Invalidation)

Publishes keyed numeric features consumed by
[`ExternalScalar`](../signals/external-scalar.md). A feed may carry only
`Scalar` updates (no order book) or mix `Scalar` updates with book and trade
updates in the same envelope.

Finite update:

```json
{
  "schema_version": 1,
  "feed_id": "EXT_MODEL.BTCUSDT.default",
  "exchange": "EXT_MODEL",
  "instrument": "BTCUSDT",
  "channel": "default",
  "publisher_sequence": 0,
  "publisher_session_id": "alpha-model-20261123-9f8e7d",
  "packet_type": "Data",
  "event_ts_ns": 1795467540500000000,
  "received_ts_ns": 1795467540500120000,
  "published_ts_ns": 1795467540500150000,
  "updates": [
    { "type": "Scalar", "key": "alpha_bps", "value": 1.75 },
    { "type": "Scalar", "key": "confidence", "value": 0.92 }
  ]
}
```

Explicit invalidation (set `"value": null` or omit `"value"` to mark
`ExternalScalar("EXT_MODEL.BTCUSDT", key="alpha_bps")` invalid without
affecting other keys such as `"confidence"`):

```json
{
  "schema_version": 1,
  "feed_id": "EXT_MODEL.BTCUSDT.default",
  "exchange": "EXT_MODEL",
  "instrument": "BTCUSDT",
  "channel": "default",
  "publisher_sequence": 1,
  "publisher_session_id": "alpha-model-20261123-9f8e7d",
  "packet_type": "Data",
  "event_ts_ns": 1795467541500000000,
  "received_ts_ns": 1795467541500100000,
  "published_ts_ns": 1795467541500130000,
  "updates": [
    { "type": "Scalar", "key": "alpha_bps", "value": null }
  ]
}
```

### `Heartbeat` And Instrument-List Announcement

`live_consume` and `envelope_archiver` ignore any envelope whose `packet_type`
is `"Heartbeat"`:

- **Bare liveness heartbeat:** `{ "schema_version": 1, "packet_type": "Heartbeat" }`
- **Instrument-list announcement (optional, recommended for LiveViewer):**
  publish every ~2 seconds on the 3-token venue subject
  `md.<venue>.instruments` (for example, `md.ext_model.instruments`) so
  LiveViewer's instrument picker discovers live feeds without reading the full
  data stream:

```json
{
  "schema_version": 1,
  "packet_type": "Heartbeat",
  "instruments": [
    {
      "subject": "md.ext_model.btcusdt.default",
      "exchange": "EXT_MODEL",
      "instrument": "BTCUSDT"
    }
  ]
}
```

`md.<venue>.instruments` has three tokens, so `md.*.*.*` ignores it, and
consumers subscribed to `md.ext_model.>` pass over it because `packet_type` is
`"Heartbeat"`.

### Producer Hygiene Rules

Follow these rules so live feed health, staleness, and replay stay deterministic:

1. **Rotate `publisher_session_id` on every process start and reconnect.** Use
   a unique string (for example, `<service>-<uuid>`). When a consumer sees a
   new session ID, it resets sequence tracking cleanly instead of flagging a
   reset to `0` as a gap.
2. **Keep `publisher_sequence` strictly sequential from `0` per
   `(instrument, channel, session)`.** Increment by `1` on each `Data`
   envelope. A skipped sequence marks live consumers
   [gapped](../architecture/feed-validity.md#gapped) (invalid for 10 s).
3. **Keep `received_ts_ns` monotonic in UTC nanoseconds within a session.**
   `received_ts_ns` drives Avro segment windowing, replay ordering, and live
   staleness checks (envelopes older than 30 s mark a live feed
   [stale](../architecture/feed-validity.md#stale); see
   [Timestamps](../concepts/timestamps.md)). Never send milliseconds or
   microseconds in `*_ts_ns` fields.
4. **Emit finite positive prices and valid sizes.** Prices and snapshot or
   trade quantities must be finite and `> 0`; `BookDelta` `qty_after` must be
   finite and `>= 0` (`0.0` removes the level); keep `best_bid < best_ask` to
   avoid marking the feed [crossed](../architecture/feed-validity.md#crossed).
   `Scalar` values may be any finite number (including negative or zero); send
   `"value": null` or omit `"value"` instead of `NaN` or `Infinity`.
5. **Publish best-effort without blocking your upstream feed or model loop.**
   Core NATS is plain TCP and best-effort: bound your outbound buffer and drop
   envelopes (rotating `publisher_session_id` when reconnecting) rather than
   stalling your producer. On long-lived raw TCP connections, read the socket
   periodically and answer server `PING\r\n` lines with `PONG\r\n` so
   `nats-server` does not close the connection as stale.

### Minimal Zero-Dependency Python Publisher

Core NATS is plain-text line framing (`INFO`, `CONNECT`, `PUB`, `PING`/`PONG`),
so any language can publish without a third-party NATS SDK. This runnable
Python 3 script publishes a canonical `BookSnapshot` + `Scalar` envelope over
raw TCP:

```python
import json, socket, time, uuid

SESSION_ID = f"ext-model-{uuid.uuid4().hex[:8]}"


def publish(sock: socket.socket, subject: str, envelope: dict) -> None:
    payload = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    sock.sendall(f"PUB {subject} {len(payload)}\r\n".encode("ascii") + payload + b"\r\n")


with socket.create_connection(("127.0.0.1", 4222), timeout=5) as sock:
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    reader = sock.makefile("rb")
    assert reader.readline().startswith(b"INFO ")
    sock.sendall(b'CONNECT {"verbose":false,"pedantic":false,"name":"ext-model"}\r\n')

    now_ns = time.time_ns()
    publish(sock, "md.ext_model.btcusdt.default", {
        "schema_version": 1,
        "feed_id": "EXT_MODEL.BTCUSDT.default",
        "exchange": "EXT_MODEL",
        "instrument": "BTCUSDT",
        "channel": "default",
        "publisher_sequence": 0,
        "publisher_session_id": SESSION_ID,
        "packet_type": "Data",
        "event_ts_ns": now_ns,
        "received_ts_ns": now_ns,
        "published_ts_ns": now_ns,
        "updates": [
            {"type": "BookSnapshot",
             "bids": [{"price": 95000.0, "quantity": 1.25}],
             "asks": [{"price": 95000.5, "quantity": 0.80}]},
            {"type": "Scalar", "key": "alpha_bps", "value": 1.75},
        ],
    })
    sock.sendall(b"PING\r\n")
    assert reader.readline().strip() == b"PONG"
```

- Always pass the UTF-8 **byte** length `len(payload)` in `PUB <subject> <bytes>`.
- If your `nats-server` requires credentials (see
  [NATS Authentication](nats-server.md#authentication)), add
  `"user":"...","pass":"..."` or `"auth_token":"..."` to the `CONNECT` JSON.
- Sending compact JSON (`separators=(",", ":")`) minimizes payload size and
  keeps wire parsing fast.

## Step 3: Archive Live Envelopes With `envelope_archiver`

`envelope_archiver` is a standalone binary in `monte-market-data-recorder` that
subscribes to configured NATS subjects and writes canonical Avro segments under
`MARKET_DATA_ROOT/external/`.

### Environment Variables

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `MARKET_DATA_ROOT` | No | `data` | Root directory for segments (`<root>/external/...`). Legacy fallback: `DATA_DIR`. Always set explicitly in production. |
| `MARKET_DATA_SEGMENT_SPOOL` | Yes | — | Spool directory announced when each segment finalizes. Startup fails if unset; set to `none` for unregistered local or smoke runs. |
| `MARKET_DATA_NATS_URL` | Yes | — | Plain-TCP NATS URL (`nats://127.0.0.1:4222`, or `nats://user:pass@host:port` / `nats://token@host:port`). Fallbacks: `NATS_URL`, `NATS_ADDR`. |
| `ARCHIVE_NATS_SUBJECTS` | Yes | — | Comma-separated list of **disjoint** NATS subject patterns to archive (for example, `md.ext_model.>,md.binance.*.bbo`). |
| `SEGMENT_SECONDS` | No | `900` | UTC-aligned segment window in seconds (`900` = 15 minutes). Legacy alias: `SEGMENT_INTERVAL_SECONDS`. Must be `> 0`. |
| `AVRO_CODEC` | No | `zstandard` | Compression codec: `zstandard` (or `zstd`), `deflate`, or `null`. Optional `AVRO_ZSTD_LEVEL` (`1`–`22`, default `3`, zstd only). |
| `RUN_SECONDS` | No | *(forever)* | Optional duration in seconds for bounded smoke tests (legacy alias: `CAPTURE_SECONDS`); cleanly closes and finalizes open segments on exit. |

### Build And Run

Build the release binary:

```sh
cargo build -p monte-market-data-recorder --release --bin envelope_archiver
```

Run a local or production archiver (add `RUN_SECONDS=60` for a bounded smoke
test):

```sh
MARKET_DATA_ROOT=/tmp/monte-external-data \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_NATS_URL=nats://127.0.0.1:4222 \
ARCHIVE_NATS_SUBJECTS="md.ext_model.>,md.binance.*.bbo" \
SEGMENT_SECONDS=900 \
AVRO_CODEC=zstandard \
target/release/envelope_archiver
```

### Disjoint Subject Rule

Core NATS delivers a separate copy of a message for every matching `SUB`
subscription. If `envelope_archiver` subscribed to overlapping wildcards, a
single live envelope would be written to disk twice and corrupt replay packet
counts and impulse signals.

To prevent silent duplicate archival, `envelope_archiver` checks all pairs in
`ARCHIVE_NATS_SUBJECTS` at startup and refuses to start if any two patterns can
match a common concrete subject (exact duplicates are deduplicated first; empty
tokens, whitespace, and non-final `>` wildcards are also rejected).

| `ARCHIVE_NATS_SUBJECTS` | Status | Reason |
| --- | --- | --- |
| `md.ext_model.>,md.binance.*.bbo` | Valid | Disjoint venue tokens (`ext_model` vs `binance`). |
| `md.binance.*.l1,md.binance.*.bbo` | Valid | Same venue, disjoint channel tokens (`l1` vs `bbo`). |
| `md.ext_model.>,md.ext_oracle.>` | Valid | Disjoint external venue prefixes. |
| `md.>,md.binance.*.bbo` | Rejected | `md.>` already matches `md.binance.btcusdt.bbo`. |
| `md.ext_model.>,md.*.*.bbo` | Rejected | Both patterns match `md.ext_model.btcusdt.bbo`. |
| `md.a.*,md.*.b` | Rejected | Both patterns match `md.a.b`. |
| `md.>.bbo` | Rejected | `>` wildcard must be the final token. |

### Archive Layout, Schema, Rotation, And Supervision

- **Directory layout:** each `(exchange, instrument, channel)` stream writes
  UTC-aligned segments to:

  ```text
  MARKET_DATA_ROOT/external/<exchange_lower>/<instrument_lower>/<channel>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
  ```

  Active segments are named `<segment_start_ns>.avro` while open and renamed to
  `<segment_start_ns>_<segment_end_ns>.avro` on rotation or clean shutdown. An
  archive lock on `MARKET_DATA_ROOT/external/` prevents two archivers from
  writing to the same directory concurrently.
- **Avro schema:** [`canonical_market_event.avsc`](../../crates/market_data/schemas/canonical_market_event.avsc)
  (`CanonicalMarketEvent`). Every row records `packetTimestampNs` (the segmentation and replay clock),
  `receivedTimestampNs`,
  `eventTimestampNs`, `normalizedTimestampNs`, `exchange`, `instrument`,
  `channel`, `marketType`, `publisherSequence`, `publisherSessionId`,
  `sourceSequence` and `updatesJson`. The optional `sourceSequence` holds the
  envelope's unsigned 64-bit sequence as decimal text. Older segments omit it.
  `updatesJson` stores the canonical `schema_version: 1`
  `LiveMarketDataUpdate` JSON array (`BookSnapshot`, `BookDelta`, `Trade`,
  `Scalar`, `RowBoundary`, `Status`, or a lossless `MarketDataUpdate` fallback)
  in unscaled venue units, so internal domain refactors do not break historical
  replay and each file header carries `market_definition` JSON so replay and
  catalog discovery need no external market config.
- **Sequence-gap warnings:** `envelope_archiver` tracks `publisher_sequence`
  per `(instrument, channel, publisher_session_id)`. When `publisher_session_id`
  changes, tracking resets cleanly; if a sequence skips within a session,
  `envelope_archiver` logs a warning to `stderr` naming the stream, session,
  expected/actual sequence, and count of missed envelopes.
- **Idle-partition rotation during steady traffic:** every 200 ms — both when
  NATS is idle and while other subjects are actively streaming —
  `envelope_archiver` checks all open stream writers and rotates any partition
  whose UTC window has elapsed. Quiet feeds still finalize and announce their
  segments on time.
- **Fail-fast supervision:** `envelope_archiver` exits with an error whenever
  the NATS connection drops, the server reports a fatal error, or an Avro write
  or rotation fails (attempting to close open writers before exiting). Run it
  under `systemd` with `Restart=always` and `KillSignal=SIGINT` (matching
  built-in recorders in [Live Recording Setup](recorder-setup/README.md));
  `SIGINT` and `SIGTERM` finalize every open segment cleanly before exit.

## Step 4: Inspect And Replay Archived External Feeds

### Inspect Segments With `feed_replay`

Inspect any archived external feed update by update (including `ScalarUpdate`
keys/values and resulting book depth) using `feed_replay`. For example, against
the repository's bundled external test data:

```sh
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument EXT_SYNTH.MONUSDC \
  --date 2026-11-23 \
  --start-time 20:59:00 \
  --stop-time 20:59:05 \
  --type all \
  --market-data-root tests/fixtures/market_data
```

- `feed_replay` automatically resolves `EXT*` instruments from
  `MARKET_DATA_ROOT/external/` and prints `BookSnapshot`, `LevelUpdate`,
  `MultiLevelUpdate`, `PublicTradeUpdate`, and `ScalarUpdate` (`scalar_key` and
  `scalar_value`). For built-in venue external archives or multi-channel
  partitions, pass `--archive-source external --archive-channel <channel>`. See
  [Run Feed Replay](../core-workflow/feed-replay.md) for filter flags.

### Discover Partitions With `monte.market_data.catalog`

Scan `MARKET_DATA_ROOT` (including `external/`) and build partition manifests
that preserve each stream's `channel`. For built-in venues the catalog prefixes
`default` and any channel starting with `external_` with `external_` to keep
those manifests distinct from native data. Replay uses the original channel.

```sh
PYTHONPATH=src python3 -m monte.market_data.catalog build \
  --market-data-root /tmp/monte-external-data \
  --catalog-root /tmp/monte-external-catalog \
  --closed-only
```

Each external partition resolves its instrument ID from the Avro segment
header's `market_definition` and writes a manifest at:

```text
<catalog_root>/<EXCHANGE>/<SYMBOL>/<channel>/<YYYY-MM-DD>/manifest.json
```

For example, `external/binance/btcusdt/bbo/2026/11/23/...avro` indexes under
`<catalog_root>/BINANCE/BTCUSDT/bbo/2026-11-23/manifest.json`. Omit
`--closed-only` to include active `<segment_start_ns>.avro` files.

### Live-To-Replay Parity

`GenericHistoricalSource` reads each `CanonicalMarketEvent` row and yields one
`MarketDataPacket` containing that row's updates in exact order:

- Distinct live envelopes that share the same nanosecond timestamp stay
  separate packets on replay, preserving end-of-packet (EOP) boundaries,
  impulse Signals (`TradeAttrImpulse`, `PassiveOFIImpulse`), `BookSampler`,
  and `ExternalScalar` transitions.
- Quantity scaling from
  [instrument metadata](../reference/instrument-metadata.md) is applied once
  on replay, matching live `parse_market_data_envelope`.

### Replay In `signal_sampling` And `strategy_simulation`

Use `ExternalScalar` alongside standard book and trade Signals in Python, and
pass `feed_settings` whenever replaying a built-in venue from `external/` or
selecting a non-`default` external channel:

```python
from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec
from monte.signals import Cond, Expression, ExternalScalar, Invalid, Midpoint

alpha_bps = ExternalScalar("EXT_MODEL.BTCUSDT", key="alpha_bps")
confidence = ExternalScalar("EXT_MODEL.BTCUSDT", key="confidence")
bbo_mid = Midpoint("BINANCE.BTCUSDT")

fair_value = Expression("s0 * (1.0 + s1 / 10000.0)", [bbo_mid, alpha_bps])
gated_fair = Cond(Expression("s0 >= 0.5", [confidence]), fair_value, Invalid())

spec = SignalSamplingSpec(
    signals=[bbo_mid, alpha_bps, confidence, fair_value, gated_fair],
    output_signals=[bbo_mid, alpha_bps, gated_fair],
    samplers=[BookSampler(instrument="BINANCE.BTCUSDT", intra_packet=False)],
    start_ts="2026-11-23T20:59:00Z",
    end_ts="2026-11-23T21:00:30Z",
    feed_settings={
        "BINANCE.BTCUSDT": {
            "archive_source": "external",
            "archive_channel": "bbo",
        },
    },
    output_path="/tmp/external_samples.csv",
    output_format="csv",
)

SignalSampling.run(spec, env={"MARKET_DATA_ROOT": "/tmp/monte-external-data"})
```

`feed_settings` archive selection rules (identical in `SignalSamplingSpec` and
[Strategy Config](../concepts/strategies/config.md#feed-settings) for
`strategy_simulation`):

| `archive_source` | `archive_channel` | Behavior |
| --- | --- | --- |
| *(omitted)* | *(omitted)* | Built-in venues replay from their native archive (`MARKET_DATA_ROOT/<venue>/...`). `EXT`, `EXTERNAL`, and `EXT_<NAME>` instruments automatically replay from `MARKET_DATA_ROOT/external/` (preferring `default`, or the sole channel directory). |
| `"external"` | *(omitted)* | Forces replay from `MARKET_DATA_ROOT/external/` (prefers `default`, or the sole channel directory; errors if multiple non-`default` channels exist). |
| `"external"` or *(omitted)* | `"<channel>"` | Forces replay from `MARKET_DATA_ROOT/external/<exchange>/<instrument>/<channel>/`. `<channel>` must match `[a-z0-9_-]`. Setting `archive_channel` implies `archive_source: "external"`. |
| `"native"` | *(omitted)* | Forces built-in venue archive replay and disables any fallback to `external/`. |
| `"native"` | `"<channel>"` | Rejected during config validation (`archive_channel` cannot be combined with `archive_source: "native"`). |

In multi-case `strategy_simulation` runs, every strategy case that references
the same instrument must configure the same `archive_source` and
`archive_channel` for that instrument.

## Troubleshooting

| Symptom / Error | Cause | Fix |
| --- | --- | --- |
| `overlapping ARCHIVE_NATS_SUBJECTS patterns ... would duplicate NATS deliveries` | Two configured NATS patterns match a common subject (for example, `md.>,md.binance.*.bbo`), which would write duplicate envelopes. | Replace with disjoint venue or channel patterns (for example, `md.ext_model.>,md.binance.*.bbo` or `md.binance.*.l1,md.binance.*.bbo`). |
| Built-in venue (for example, `BINANCE.BTCUSDT`) replays native data or errors with missing native segments instead of reading `external/` | Built-in venues default to their native archive reader unless overridden. | Set `feed_settings={"BINANCE.BTCUSDT": {"archive_source": "external", "archive_channel": "bbo"}}` in `SignalSamplingSpec` or `strategy.json`. |
| `multiple external channels (...) without a default channel` | More than one non-`default` channel exists under `external/<exchange>/<instrument>/` and `archive_channel` was omitted. | Specify `"archive_channel": "<channel>"` in `feed_settings` for that instrument. |
| `venue <NAME> of <NAME>.<SYMBOL> is in neither BASE_UNIT_VENUES nor CONTRACT_SIZED_VENUES in instrument_metadata.rs` | Non-built-in venue prefix does not use `EXT`, `EXTERNAL`, or `EXT_<NAME>`. Arbitrary unknown prefixes are rejected to catch typos. | Rename the custom feed's venue to `EXT`, `EXTERNAL`, or `EXT_<NAME>` (for example, `EXT_MODEL.BTCUSDT`), which defaults to base units with no catalog edits. |
| `MARKET_DATA_SEGMENT_SPOOL is required` on `envelope_archiver` startup | `MARKET_DATA_SEGMENT_SPOOL` is unset or blank; archivers refuse to silently write unannounced segments. | Point `MARKET_DATA_SEGMENT_SPOOL` at the host's spool directory in production, or set `MARKET_DATA_SEGMENT_SPOOL=none` for local/smoke runs. |
| `ExternalScalar` stays invalid (blank in sample CSV or downstream Signals invalid) | No finite `Scalar` update arrived for `(instrument, key)`, the publisher sent `"value": null` / omitted `"value"` / non-finite float, or `key` mismatches. (In live mode, stale or gapped feeds mark the feed invalid uniformly at `MarketDataEngine::feed_is_valid`, holding Actors and cancelling open orders rather than mutating `ExternalScalar`'s own validity.) | Inspect the archived window with `feed_replay --type all`, verify `key` spelling and finite numeric `value`, confirm `received_ts_ns` is current UTC nanoseconds, and check `publisher_sequence` continuity and `publisher_session_id` rotation. |
