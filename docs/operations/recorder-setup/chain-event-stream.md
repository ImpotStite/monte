# Chain Event Stream Integration Guide

Connect any EVM or Monad block-and-log listener — an execution-events daemon,
Reth ExEx, Geth hook, custom node plugin, or local test harness — to Monte's
follow-mode on-chain recorders (`kuru2_recorder`, `crystal_recorder`,
`pendle_recorder`, `slipstream_recorder`, `univ3_recorder`, `univ4_recorder`)
through `ONCHAIN_EVENT_STREAM_URL`.

- **One listener, many recorders:** your listener serves newline-delimited JSON
  (`schema_version: 1`) over a Unix domain socket or TCP port; every venue
  recorder connects as a client and filters logs locally against its own
  `OnchainVenue::log_filters()`.
- **Zero steady-state log polling:** pushing `FinalizedBlock` (and optionally
  `ProposedBlock`) frames with `logs_complete: true` removes per-block
  `eth_getLogs` and `eth_getBlockReceipts` calls while keeping HTTP JSON-RPC for
  startup seeding, silent catch-up, gap fills, `logs_complete: false` blocks,
  and window-boundary verification.
- **Strict, fail-fast integrity:** finalized `parent_hash` ancestry, unique
  `(transactionIndex, logIndex)` positions, fallback RPC block-hash
  verification, and silent-stream timeouts protect both the Avro archive and the
  live stream on NATS; any error or disconnect terminates the recorder for clean
  supervisor restart.

Related docs: [On-chain Venue Recording](onchain.md),
[Live Recording Setup](README.md), and
[On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md#chain-event-stream).

## Contents

- [Architecture](#architecture)
- [Supported Integration Patterns](#supported-integration-patterns)
- [Quickstart: Connect Your Listener in 3 Steps](#quickstart-connect-your-listener-in-3-steps)
  - [Step 1: Serve the Event Stream](#step-1-serve-the-event-stream)
  - [Step 2: Launch a Follow-Mode Recorder](#step-2-launch-a-follow-mode-recorder)
  - [Step 3: Verify Live Operation](#step-3-verify-live-operation)
- [Wire Protocol Reference (`schema_version: 1`)](#wire-protocol-reference-schema_version-1)
  - [Frame Examples](#frame-examples)
  - [Field Rules](#field-rules)
  - [RpcLog Object](#rpclog-object)
- [Producer Contract And Safety Guarantees](#producer-contract-and-safety-guarantees)
- [Troubleshooting](#troubleshooting)

## Architecture

```mermaid
flowchart LR
    Node["EVM / Monad Node"] --> Listener["Your Listener Server (Unix socket or TCP)"]

    Listener -->|"NDJSON schema_version 1"| Kuru2["kuru2_recorder (local log filter)"]
    Listener -->|"NDJSON schema_version 1"| Crystal["crystal_recorder (local log filter)"]
    Listener -->|"NDJSON schema_version 1"| Others["pendle / slipstream / univ3 / univ4 recorders"]

    RPC["Fallback JSON-RPC (venue or chain RPC)"] -.->|"seeding, catch-up, gaps, logs_complete=false, verify"| Kuru2
    RPC -.->|"seeding, catch-up, gaps, logs_complete=false, verify"| Crystal
    RPC -.->|"seeding, catch-up, gaps, logs_complete=false, verify"| Others

    Kuru2 --> Outputs["Avro Segments + NATS (.default and .proposed)"]
    Crystal --> Outputs
    Others --> Outputs
```

1. **Startup & catch-up (HTTP JSON-RPC):** each recorder resolves its configured
   markets, seeds its book, and catches up silently to the current finalized
   head over HTTP JSON-RPC (`RPC_URL`, the chain's `*_RPC_URL`, or the venue's
   HTTP RPC override).
2. **Steady-state follow (push stream):** once caught up, the recorder opens an
   outbound connection to `ONCHAIN_EVENT_STREAM_URL`, starts live NATS
   publishing on `.default` and `.proposed`, and consumes pushed frames directly
   with no per-block `eth_getLogs` or `eth_getBlockReceipts` polling.
3. **Hybrid fallback (HTTP JSON-RPC):** the fallback RPC stays configured to
   fill any block gap between `next_block` and the first pushed
   `FinalizedBlock`, fetch logs for any block marked `"logs_complete": false`,
   and run periodic window-boundary `OnchainVenue::verify` checks.

## Supported Integration Patterns

Choose the level of integration that matches what your node or listener exposes:

| Pattern | Frames emitted | `logs_complete` | Steady-state RPC | `.proposed` channel behavior | Typical producer |
| --- | --- | --- | --- | --- | --- |
| **1. Full push** | `ProposedBlock`, `FinalizedBlock`, `AbandonedBlock`, `Heartbeat` | `true` | None *(window `verify` only)* | Publishes immediately from pushed `ProposedBlock` logs; resyncs immediately on `AbandonedBlock` | Monad execution-events daemon, custom low-latency node hook with speculative execution |
| **2. Finalized-only push** | `FinalizedBlock`, `Heartbeat` | `true` | None *(window `verify` only)* | Publishes finalized updates on `.proposed` alongside `.default` *(no speculative lead)* | Standard EVM chains, Reth ExEx, Geth hook, or finality-only stream |
| **3. Header-trigger / partial-log fallback** | `FinalizedBlock` *(with `"logs": []`)*, `Heartbeat` | `false` | `eth_getBlockByNumber` *(hash check)* + `eth_getLogs` for incomplete blocks | Publishes finalized updates after fallback RPC fetch; `ProposedBlock` with `logs_complete: false` is skipped | Ring-buffer / evicted-log daemon, lightweight finality notifier, or staged rollout |

You can also mix patterns per block: for example, emit full blocks in normal
operation and emit `"logs": [], "logs_complete": false` for an isolated block if
your producer evicted or truncated logs for that height. The recorder falls back
to HTTP RPC for that block alone (after verifying its canonical block hash) and
returns to zero-RPC push on the next block.

## Quickstart: Connect Your Listener in 3 Steps

### Step 1: Serve the Event Stream

Your listener acts as the **server** on a Unix domain socket
(`unix:///path/to.sock`) or TCP port (`tcp://127.0.0.1:7172`), accepting 1..N
concurrent connections from Monte recorders and writing one compact UTF-8 JSON
frame terminated by `\n` per event.

Below is a minimal runnable Python `asyncio` server showing multi-client
fanout, periodic `Heartbeat` frames, and exact `FinalizedBlock` + `RpcLog`
framing:

```python
#!/usr/bin/env python3
"""Minimal schema_version=1 chain event stream server (Unix socket or TCP)."""
import asyncio, json, os, time

SOCK = "/tmp/chain-events.sock"  # Or: asyncio.start_server(handle, "127.0.0.1", 7172)
CLIENTS: set[asyncio.StreamWriter] = set()

async def broadcast(frame: dict) -> None:
    line = (json.dumps(frame, separators=(",", ":")) + "\n").encode()
    for writer in list(CLIENTS):
        try:
            writer.write(line)
            await writer.drain()
        except OSError:
            CLIENTS.discard(writer)
            writer.close()

def finalized_block(height: int, block_hash: str, parent_hash: str, ts_sec: int) -> dict:
    return {
        "schema_version": 1, "type": "FinalizedBlock", "block_number": height,
        "block_hash": block_hash, "parent_hash": parent_hash,
        "timestamp_ns": ts_sec * 1_000_000_000, "logs_complete": True,
        "logs": [{
            "address": "0x39fa7520b4f8c73f0a11b5b8c254b8c32a109f01",
            "topics": ["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"],
            "data": "0x", "blockNumber": hex(height), "transactionIndex": "0x0",
            "logIndex": "0x0", "transactionHash": "0x" + "11" * 32,
            "blockHash": block_hash, "removed": False,
        }],
    }

async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    CLIENTS.add(writer)
    try:
        while await reader.read(4096):
            pass  # Recorders only read; keep open until client disconnects
    finally:
        CLIENTS.discard(writer)
        writer.close()

async def main() -> None:
    if os.path.exists(SOCK):
        os.unlink(SOCK)
    server = await asyncio.start_unix_server(handle, path=SOCK)
    async with server:
        while True:  # Feed real blocks via: await broadcast(finalized_block(...))
            await broadcast({"schema_version": 1, "type": "Heartbeat", "timestamp_ns": time.time_ns()})
            await asyncio.sleep(15)

if __name__ == "__main__":
    asyncio.run(main())
```

This example sends only heartbeats. Connect a real block source to `broadcast`
to advance recording, and substitute a market address for your chain below.

### Step 2: Launch a Follow-Mode Recorder

Set `ONCHAIN_EVENT_STREAM_URL` (and optionally
`ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS`) alongside the standard follow-mode
and fallback HTTP RPC environment variables, omitting `END_BLOCK`:

```sh
echo '{"instruments": [{"market_address": "0x39fa7520b4f8c73f0a11b5b8c254b8c32a109f01"}]}' > /tmp/crystal-instruments.json

MARKET_DATA_ROOT=/tmp/monte-market-data \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/crystal-instruments.json \
RPC_URL=http://127.0.0.1:8545 \
ONCHAIN_EVENT_STREAM_URL=unix:///tmp/chain-events.sock \
ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS=60 \
cargo run -q -p monte-market-data-recorder --bin recorder -- crystal
```

The same `ONCHAIN_EVENT_STREAM_URL` and `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS`
variables work identically across all six on-chain recorders:

| Recorder binary | Fallback HTTP RPC env var | Recorded instruments reference |
| --- | --- | --- |
| `kuru2_recorder` | `KURU2_RPC_HTTP_URL` *(falls back to `RPC_URL`)* | [KURU2](../../venues/market-data/kuru2.md#recording-and-development) |
| `crystal_recorder` | `CRYSTAL_RPC_HTTP_URL` *(falls back to `RPC_URL`)* | [Crystal](../../venues/market-data/crystal.md#recording-and-development) |
| `pendle_recorder` | Per-chain (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `BSC_RPC_URL`, `XLAYER_RPC_URL`, `HYPEREVM_RPC_URL`, `ROBINHOOD_RPC_URL`, `BASE_RPC_URL`, `PLASMA_RPC_URL`, `ARBITRUM_RPC_URL`) | [PENDLE](../../venues/market-data/pendle.md#recording-and-development) |
| `slipstream_recorder` | `BASE_RPC_URL` or `ELYSIUM_RPC_URL` | [SLIPSTREAM](../../venues/market-data/slipstream.md#recording-and-development) |
| `univ3_recorder` | Per-chain (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, `HYPEREVM_RPC_URL`, `ELYSIUM_RPC_URL`) | [UNIV3](../../venues/market-data/univ3.md#recording-and-development) |
| `univ4_recorder` | Per-chain (`RPC_URL` on Monad; `ETHEREUM_RPC_URL`, `BASE_RPC_URL`, `ARBITRUM_RPC_URL`, `HYPEREVM_RPC_URL`, `ELYSIUM_RPC_URL`) | [UNIV4](../../venues/market-data/univ4.md#recording-and-development) |

- **Opting out:** omit `ONCHAIN_EVENT_STREAM_URL` or set it to an empty string
  (`ONCHAIN_EVENT_STREAM_URL=`) to fall back to `monadNewHeads` + JSON-RPC.
- **Bounded backfills:** setting `END_BLOCK` ignores `ONCHAIN_EVENT_STREAM_URL`
  and logs `ONCHAIN_EVENT_STREAM_URL is ignored during bounded backfill`.
- **WebSocket RPC:** WebSocket RPC variables (`RPC_WEBSOCKET_URL`, per-chain
  `*_RPC_WEBSOCKET_URL`, and venue `*_RPC_WS_URL`) are not used while
  `ONCHAIN_EVENT_STREAM_URL` is active, because `monadNewHeads` is bypassed.

### Step 3: Verify Live Operation

1. **Check startup catch-up logs:** a healthy follow-mode startup prints:

   ```text
   CRYSTAL: following chain event stream unix:///tmp/chain-events.sock, from the checkpoint, else the finalized head
   CRYSTAL: no START_BLOCK; starting at finalized block 123456
   CRYSTAL recording starting at block 123456
   ```

   The recorder seeds its book and silently replays through the RPC's current
   finalized head first, then connects to `ONCHAIN_EVENT_STREAM_URL` and begins
   live publishing on `.default` and `.proposed`.
2. **Confirm zero steady-state `eth_getLogs`:** watch your HTTP RPC access logs
   once the recorder connects to your listener. With `logs_complete: true` and
   no missed block heights, you should see zero per-block `eth_getLogs`,
   `eth_getBlockReceipts`, or `eth_getBlockByNumber` requests — only periodic
   window-boundary `OnchainVenue::verify` reads every `SEGMENT_SECONDS` window
   (default 15 minutes).
3. **Fan out to multiple venues:** start `kuru2_recorder`, `crystal_recorder`,
   `pendle_recorder`, `slipstream_recorder`, `univ3_recorder`, and `univ4_recorder`
   (for the same chain) all pointing at the same `ONCHAIN_EVENT_STREAM_URL`. One
   listener process serves every venue on that chain; each recorder filters
   incoming block logs locally for its own contracts and topics.

## Wire Protocol Reference (`schema_version: 1`)

Each wire frame is a single UTF-8 JSON object terminated by `\n` (`\r\n` is
also accepted), tagged by `"type"` and carrying `"schema_version": 1`.

::: info Wire framing
The examples below are pretty-printed for readability. On the wire, serialize
each JSON object onto **one line** with no embedded newlines, followed
immediately by `\n`.
:::

### Frame Examples

**`ProposedBlock`** *(optional; drives `.proposed` before finality)*:

```json
{
  "schema_version": 1,
  "type": "ProposedBlock",
  "block_number": 123457,
  "block_hash": "0x2222222222222222222222222222222222222222222222222222222222222222",
  "parent_hash": "0x1111111111111111111111111111111111111111111111111111111111111111",
  "timestamp_ns": 1789999201000000000,
  "logs_complete": true,
  "logs": [
    {
      "address": "0x39fa7520b4f8c73f0a11b5b8c254b8c32a109f01",
      "topics": [
        "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
      ],
      "data": "0x",
      "blockNumber": "0x1e241",
      "transactionIndex": "0x0",
      "logIndex": "0x0",
      "transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "blockHash": "0x2222222222222222222222222222222222222222222222222222222222222222",
      "removed": false
    }
  ]
}
```

**`FinalizedBlock`** *(drives archive segments, `.default`, and `.proposed` confirmation)*:

```json
{
  "schema_version": 1,
  "type": "FinalizedBlock",
  "block_number": 123457,
  "block_hash": "0x2222222222222222222222222222222222222222222222222222222222222222",
  "parent_hash": "0x1111111111111111111111111111111111111111111111111111111111111111",
  "timestamp_ns": 1789999201000000000,
  "logs_complete": true,
  "logs": [
    {
      "address": "0x39fa7520b4f8c73f0a11b5b8c254b8c32a109f01",
      "topics": [
        "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
      ],
      "data": "0x",
      "blockNumber": "0x1e241",
      "transactionIndex": "0x0",
      "logIndex": "0x0",
      "transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "blockHash": "0x2222222222222222222222222222222222222222222222222222222222222222",
      "removed": false
    }
  ]
}
```

**`AbandonedBlock`** *(optional; immediately drops or resyncs an orphaned proposal)*:

```json
{
  "schema_version": 1,
  "type": "AbandonedBlock",
  "block_number": 123457,
  "block_hash": "0x2222222222222222222222222222222222222222222222222222222222222222"
}
```

**`Heartbeat`** *(resets the silent-stream read timer)*:

```json
{
  "schema_version": 1,
  "type": "Heartbeat",
  "timestamp_ns": 1789999205000000000
}
```

### Field Rules

| Frame `type` | Required fields | Optional fields |
| --- | --- | --- |
| `ProposedBlock` | `schema_version`, `type`, `block_number`, `block_hash`, `parent_hash`, `timestamp_ns` *(or `timestamp_sec`)*, `logs` | `timestamp_sec`, `logs_bloom`, `logs_complete` |
| `FinalizedBlock` | `schema_version`, `type`, `block_number`, `block_hash`, `parent_hash`, `timestamp_ns` *(or `timestamp_sec`)*, `logs` | `timestamp_sec`, `logs_complete` |
| `AbandonedBlock` | `schema_version`, `type`, `block_number`, `block_hash` | — |
| `Heartbeat` | `schema_version`, `type`, `timestamp_ns` *(or `timestamp_sec`)* | `timestamp_sec` |

- **Schema version:** every frame must set `"schema_version": 1`. Any other
  version fails fast.
- **Top-level numbers (`u64` or `0x` hex):** `block_number`, `timestamp_ns`,
  and `timestamp_sec` accept either an unsigned JSON integer (`123457`) or an
  Ethereum `0x`-prefixed hex quantity string (`"0x1e241"`). Unprefixed decimal
  strings (`"123457"`) are rejected.
- **`timestamp_ns` vs. `timestamp_sec`:**
  - `timestamp_ns` is epoch nanoseconds (canonical, must fit in `i64`) and must
    be strictly positive (`> 0`) on `ProposedBlock` and `FinalizedBlock`.
  - `timestamp_sec` (whole epoch seconds) is accepted whenever `timestamp_ns` is
    omitted and is converted to nanoseconds (`timestamp_sec * 1_000_000_000`).
  - If both are supplied, `timestamp_ns / 1_000_000_000` (integer floor
    division) must equal `timestamp_sec`.
  - Use the **block's canonical timestamp** on `ProposedBlock` and
    `FinalizedBlock` (not wall-clock receive time), because the recording engine
    assigns minute snapshots and `SEGMENT_SECONDS` archive windows from block
    time.
- **`logs_complete`:** optional boolean on `ProposedBlock` and `FinalizedBlock`,
  defaulting to `true`.
  - On `FinalizedBlock` with `"logs_complete": false`: the recorder caches only
    the block header and fetches logs for that height from the fallback RPC
    after verifying the RPC's canonical block hash against `block_hash`.
  - On `ProposedBlock` with `"logs_complete": false`: speculative application is
    skipped for that block; the `.proposed` channel receives it on finalization.
- **`logs_bloom`:** optional string on `ProposedBlock`, accepted for
  compatibility with header payloads and unused on the push path.
- **Frame size & blank lines:** maximum single-frame size is **64 MiB**
  (`67,108,864` bytes). Empty lines (`\n` alone) are protocol errors.

### RpcLog Object

Each entry in `"logs"` uses the standard Ethereum JSON-RPC log shape (camelCase
field names). Unlike top-level frame numbers, numeric fields inside an `RpcLog`
**must** be `0x`-prefixed Ethereum hex quantity strings:

| Field | Required | Type / format | Validation & handling |
| --- | --- | --- | --- |
| `address` | Required unless removed | 20-byte `0x` hex string (42 chars) | Validated as 20-byte `0x`-prefixed hex and matched case-insensitively against `OnchainVenue::log_filters()`. |
| `topics` | Yes | Array of 32-byte `0x` hex strings (66 chars) | Each topic is validated as 32-byte `0x`-prefixed hex and matched positionally and case-insensitively against `log_filters()`. |
| `data` | Yes | `0x` hex string (`"0x"` if empty) | Passed to the venue event decoder. |
| `blockNumber` | Yes | `0x` hex quantity string | Must equal the enclosing frame's `block_number`. |
| `transactionIndex` | Yes | `0x` hex quantity string | `(transactionIndex, logIndex)` must be unique among non-removed logs in the frame. |
| `logIndex` | Yes | `0x` hex quantity string | Used with `blockNumber` and `transactionIndex` to sort into canonical chain order. |
| `transactionHash` | Yes | `0x` hex string | Passed to the venue event decoder. |
| `blockHash` | Optional | 32-byte `0x` hex string | If present, must match the frame's `block_hash` (case-insensitive); if omitted, populated from `block_hash`. |
| `blockTimestamp` | Optional | `0x` hex quantity string | If present, validated as a `0x`-prefixed hex `u64`. |
| `removed` | Optional | Boolean | Logs with `"removed": true` are skipped during duplicate-position checks and dropped during local filtering. |

## Producer Contract And Safety Guarantees

- **Client/server connection direction:** your listener binds and listens on
  the Unix socket or TCP port; each recorder connects outbound (`TCP_NODELAY`
  enabled on TCP, with a 10 s connect timeout) after finishing startup seeding
  and initial silent RPC catch-up. Use bounded per-client queues or
  non-blocking writes in your listener so one stalled recorder cannot block
  writes to other recorders — closing a lagging client's socket causes it to
  restart cleanly and catch up from RPC.
- **Heartbeats vs. `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS`:** every
  `next_event()` read is bounded by `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS`
  (default `60` s) so a silent or half-open stream fails fast instead of
  stalling the live stream. Send `Heartbeat` frames well below the timeout (for
  example, every 10–15 s) and flush each `\n`-terminated line immediately.
- **Local filtering against `OnchainVenue::log_filters()`:** each recorder
  filters pushed logs locally using the exact Ethereum address and positional
  topic filter semantics of its venue (`removed: true` logs dropped, remaining
  logs sorted by `(blockNumber, transactionIndex, logIndex)`).

::: warning Do not silently pre-filter away venue logs while setting `logs_complete: true`
When a `FinalizedBlock` carries `"logs_complete": true` (or omits
`logs_complete`), the recorder treats the pushed `logs` array as complete for
that block and does **not** call `eth_getLogs`. If your listener drops logs for
a contract a connected recorder needs, that block looks empty to the recorder
and its order book will silently drift. Either push all logs in each block
(recommended when fanning out to multiple venues), filter only to a verified
superset of every connected recorder's contracts, or set `"logs_complete": false`
for any block whose logs are partial.
:::

- **Finalized ancestry & duplicate log enforcement:**
  - `block_hash` and `parent_hash` on block frames must be 32-byte `0x`-prefixed
    hex strings.
  - Before applying a pushed `FinalizedBlock` at `next_block`, the recorder
    verifies `parent_hash == last_block.hash` (case-insensitive).
  - Already-recorded heights (`block_number < next_block`) are skipped only if
    `block_hash` matches any cached header at that height; a hash conflict fails
    fast.
  - For missing heights (`block_number > next_block`), the recorder first
    pre-verifies `parent_hash` against fallback RPC's canonical header for
    `block_number - 1` before backfilling the gap (failing fast without
    mutating engine state or publishing live updates on a wrong-chain frame),
    then backfills through `block_number - 1` and re-checks `parent_hash`
    against `last_block.hash`.
  - Duplicate `(transactionIndex, logIndex)` positions (among non-removed logs)
    or mismatched `blockNumber` / `blockHash` fields inside any `ProposedBlock`
    or `FinalizedBlock` frame fail fast.
- **Fallback RPC block-hash & log verification:** whenever fallback RPC serves
  a missing range or a `logs_complete: false` finalized block whose header is
  cached, the recorder first queries `eth_getBlockByNumber` on the fallback RPC
  to verify both block number and `block_hash`, checks that every non-removed
  returned log lies in `[gap_from, gap_to]` with matching `blockHash`, and
  deduplicates identical logs from overlapping filters while failing fast on
  conflicting logs at the same `(blockNumber, transactionIndex, logIndex)`.
- **Bounded memory & fail-fast supervision:** unconsumed pushed payloads are
  capped in memory (256 finalized blocks, 256 proposed blocks, 4,096 block
  headers) and pruned after each finalized block. Any transport failure, read
  timeout, EOF, truncated or oversized frame, invalid UTF-8/JSON, schema
  mismatch, ancestry mismatch, duplicate log position, or fallback RPC hash
  conflict exits the recorder with a non-zero error so systemd restarts it and
  resumes cleanly from the newest archived book snapshot with exact-once segment
  publication.

## Troubleshooting

| Error message | Root cause | Fix |
| --- | --- | --- |
| `finalized block <N> parent_hash mismatch on chain event stream` | Pushed `FinalizedBlock.parent_hash` does not match the canonical hash of block `N - 1` (fork mismatch, wrong network, or bad `parent_hash`). | Confirm your listener and fallback HTTP RPC (`RPC_URL`, per-chain `*_RPC_URL`, or venue override) follow the same chain and finalized fork, and emit `FinalizedBlock` only after finality with the exact parent hash. |
| `finalized block <N> hash mismatch on chain event stream` | Producer sent an already-recorded height `N` with a different `block_hash` than the cached canonical block. | Check for a producer reorg or mismatched network between the listener and fallback RPC. |
| `log[<i>] has duplicate (transactionIndex, logIndex) (<tx>, <idx>) in block <N>` | Two logs in one frame share the same `(transactionIndex, logIndex)` (for example, merging overlapping filter streams without deduplicating). | Deduplicate logs by `(transactionIndex, logIndex)` per block in your listener before emitting the frame. |
| `chain event stream silent for <Ns> (<endpoint>)` | No complete `\n`-terminated frame arrived within `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS` (default `60` s), or output was buffered / connection half-open. | Emit periodic `Heartbeat` frames faster than the timeout (e.g. every 10–15 s), flush after every `\n`, or increase `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS` on slow chains. |
| `fallback RPC block <N> hash mismatch` *(or `fallback RPC log[<i>] ... blockHash ... does not match`)* | During gap fill or `logs_complete: false` fallback, the fallback HTTP RPC returned a different canonical block or log hash than the pushed finalized header. | Ensure your listener and fallback HTTP RPC (`RPC_URL`, per-chain `*_RPC_URL`, or venue override) point to the same network and finality view; use a co-located RPC if a remote RPC lags behind your listener. |
| `fallback RPC returned conflicting logs at block <N>` | The fallback RPC returned two different log payloads at the same `(blockNumber, transactionIndex, logIndex)` across overlapping filters. | Check the RPC load balancer or provider behind your fallback HTTP RPC (`RPC_URL`, per-chain `*_RPC_URL`, or venue override) for inconsistent backend nodes. |
| `chain event stream frame exceeds maximum size of 67108864 bytes` | A single frame exceeded the 64 MiB limit, or missing `\n` delimiters concatenated multiple frames into one line. | Confirm every frame ends with `\n` and uses compact JSON; for genuinely > 64 MiB blocks, emit `"logs": [], "logs_complete": false` so the recorder fetches filtered logs via fallback RPC. |
| `unsupported ONCHAIN_EVENT_STREAM_URL scheme` *(or `invalid TCP address` / `unix:// URL requires a socket path`)* | `ONCHAIN_EVENT_STREAM_URL` used an unsupported scheme (such as `http://` or `ws://`) or malformed host/port. | Use `unix:///path/to.sock`, `tcp://host:port`, or bare `host:port` (bracket IPv6 like `tcp://[::1]:7172`), or unset / leave empty to opt out. |
| `failed to connect to chain event stream at <endpoint>` | Listener is not listening yet, Unix socket path/permissions are wrong, or TCP host/port is unreachable when the recorder finishes catch-up. | Start your listener before the recorder (or rely on supervisor restarts), check Unix socket permissions, and verify host/port. |
| `log[<i>] has invalid blockNumber` *(or `transactionIndex` / `logIndex`)* | A numeric field inside `logs[]` was serialized as a JSON integer or unprefixed decimal string instead of a `0x`-prefixed hex quantity. | Format `RpcLog` numeric fields (`blockNumber`, `transactionIndex`, `logIndex`, `blockTimestamp`) as `0x`-prefixed hex strings (e.g. `"0x1e241"`, `"0x0"`). |
| `chain event stream disconnected (EOF)` *(or `mid-frame (EOF before newline)`)* | Listener closed the socket, restarted, or crashed while writing a frame. | Normal during listener restarts under supervisor; otherwise check listener logs for crashes, write errors, or slow-client eviction. |
| `unsupported chain event stream schema_version <V>` | Producer sent a `schema_version` other than `1`. | Set `"schema_version": 1` on every emitted frame. |
