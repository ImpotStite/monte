# On-chain Recording Engine

Some venues run entirely on a blockchain: every order, cancel and trade is a
transaction. Their recorders read those events from the chain rather than from a
websocket feed. They all share one recording loop, the **on-chain recording
engine**, in
[`src/onchain/engine.rs`](../../../crates/market_data/src/onchain/engine.rs).

Read this page before you change the engine, add an on-chain venue, or work out
why a recorder stopped or refused to start. To set up a recorder, see
[On-chain Venue Recording](../../operations/recorder-setup/onchain.md). The
[spec overview](README.md) covers timestamps and file names.

A chain differs from a websocket feed in two ways, and most of the design follows
from them:

- **The past can be read again.** A recorder that stops can fetch the blocks it
  missed, so a restart leaves no gap.
- **The newest blocks can still change.** A block is first proposed, and only
  later **finalized**, after which it can't be undone. Only finalized blocks are
  saved to files.

| Venue | Uses |
| --- | --- |
| Crystal, Kuru (retired), KURU2, PENDLE, SLIPSTREAM, UNIV3, UNIV4 | This engine. Each implements `OnchainVenue`: which events to fetch, how a block's events change its book, and how to rebuild the book on a restart. |
| Aftermath Perps, on the Sui blockchain | A parallel engine in `src/sui_onchain/`, with the same kinds of run and files. Sui has checkpoints rather than blocks, so its settings are `START_CHECKPOINT` and `END_CHECKPOINT`. |

## Contents

- [Terms](#terms)
- [Modes And Blocks](#modes-and-blocks)
- [Markets](#markets)
- [Windows](#windows)
- [Snapshots](#snapshots)
- [Resume](#resume)
- [Finalized Block Tracking](#finalized-block-tracking)
- [Reorg Handling](#reorg-handling)
- [Proposed Channel](#proposed-channel)
- [Chain Event Stream](#chain-event-stream)
- [OCF Metadata](#ocf-metadata)
- [Spool And Live Stream](#spool-and-live-stream)

## Terms

- **Log:** an event a smart contract emits, such as "order created". A recorder
  fetches the logs of its venue's contracts. This is not a log file.
- **RPC:** the HTTP or websocket API of a blockchain node.
- **Receipt:** the record of what one transaction did, including its logs.
- **Finalized head:** the newest finalized block.
- **Reorganization (reorg):** the chain replacing recent blocks with others.
- **Window:** a 15-minute span of time. Each finished window becomes one file, a
  [segment](../../glossary.md#market-data-recording).
- **Stream:** one kind of file. The **incremental** stream has each change, and
  the **snapshot** stream has the whole book once a minute.

## Modes And Blocks

A recorder runs in one of two modes, and `END_BLOCK` alone decides which:

| | Follow | Bounded backfill |
| --- | --- | --- |
| Chosen by | Leaving `END_BLOCK` unset | Setting `END_BLOCK` |
| Records | New blocks as they finalize, until stopped | `START_BLOCK` to `END_BLOCK`, inclusive |
| `START_BLOCK` | Used only on a first run with nothing recorded. Unset, the run starts at the finalized head. | Required |
| Publishes live data | Yes | No |

`END_BLOCK` must already be finalized. `FOLLOW` is optional: if set, it must
agree with `END_BLOCK` or the recorder refuses to start. Each run logs its mode.

Either way, the engine fetches logs up to `BATCH_BLOCKS` blocks at a time
(default 100) and applies them in the chain's order: block number, then
transaction index, then log index.

## Markets

Most recorders read their list of markets once, at startup. The engine also lets
a venue change the list while running, through `poll_markets`. Only the retired
Kuru recorder does.

- The list changes only between blocks.
- **A market that joins** partway through a window gets a shorter first file,
  named from when it joined. It is announced on the live stream with a book
  snapshot.
- **A market that leaves** is recorded to the end of its current window.
- Unwritten rows are tracked by the market's directory, not its place in the list,
  so reordering the list can't mix up two markets.

## Windows

The engine writes one file per market, per stream, per window. Windows are
`SEGMENT_SECONDS` long (default 900), aligned to UTC, so they start at `:00`,
`:15`, `:30` and `:45`. The length must be a whole number of minutes that divides
a day.

- **Rows are held in memory until the window ends.** The file is written whole
  when the first block at or after the end is processed, and never changes.
- **A row's window depends on block time:** `timestampNs` for incremental rows,
  `snapshotTimestampNs` for snapshots.
- **File names leave no gaps:** `<segment_start_ns>_<segment_end_ns>`. A run's
  first file starts at its first block, or at the window's start if that block
  opens the window.
- **A window with no events** still gets an empty incremental file, which shows
  that it was recorded.
- **A backfill writes only the windows it completes.** If `END_BLOCK` falls inside
  a window, that window isn't written. The next run records all of it.

In follow mode, files are written on a low-priority background thread, so
compressing 15 minutes of rows doesn't delay live data. If a write fails, the
recorder stops at its next block. If the process is killed first, the file is
missing, and the next run records that window again. A backfill writes files
directly.

## Snapshots

Replay needs a whole book to start from, so the engine saves one per market every
minute. It holds the book after the last block before the minute, is stamped on
the minute, and is written even if nothing happened. Each run also starts with
one.

**The minute is block time, but the last block arrives later**, usually by about
2 seconds. So each snapshot also has a `receivedTimestampNs`: when the recorder
had everything in it, or the minute itself if that is later. That is when the
last block arrived, or when the recorder finished repairing the book, if a check
against the chain found it wrong. It is null when the blocks were not received
live, as in a backfill or a catch-up after a restart.

**A segment is enough to start from by itself. Its book becomes valid when its
first snapshot was received, not at the segment's start time.** Suppose a run
starts at 15:00:00, and the 15:00 snapshot was received at 15:00:01.5. Replay
starts from that snapshot but shows it at 15:00:01.5, so the run never sees a
book nobody had yet. The book is invalid until then. The result is the same
whether or not the segment before is there too.

To have a book from the first moment, start the run earlier, with
[warmup](../../core-workflow/signal-sampling.md#signal-sampling-specs). That
needs the segment before.

One exception: the `PENDLE` rates and `pyIndex` that a simulation uses for maker
rewards and `YT` interest need an opening value. If none was received by the
start, they open on the snapshot stamped at or before it.

A null receive time leaves the snapshot on its minute. In a backfill the events
are on block time too, so the two agree. After a recorder restart, or in files
from before snapshots had the field, a run that starts on a snapshot's minute can
still see its last blocks early. Warmup avoids that.

A venue can decline snapshots outside a time range. Only Kuru does, using
`WRITE_START_NS` and `WRITE_END_NS`.

## Resume

There is no separate file recording progress. A restarted recorder works it out
from the files it has already written:

1. **Rebuild the book.** `OnchainVenue::seed` loads each market's newest snapshot,
   or reads the book from the chain, depending on the venue.
2. **Fetch the blocks since then.** With a snapshot each minute, that is usually
   about a minute of blocks.
3. **Skip files that already exist.** The file names show how far each market and
   stream got. If a window was saved for only some markets, only the missing files
   are written.

How each venue rebuilds its book:

| Venue | Reads from | As of |
| --- | --- | --- |
| Kuru, KURU2 | Its own files only | The newest snapshot. KURU2's first run must therefore start at the block where the market was deployed. |
| Crystal | The chain | Each market's newest snapshot block in follow mode. For a backfill, the block before `START_BLOCK` — or the last block before the window start when `START_BLOCK` falls inside the open window immediately after the archive's published frontier, so an unfinished window is recorded whole. |
| PENDLE | The chain: `market.readState(router)` and `yt.pyIndexCurrent()`, once per pool even though each pool has a `PT` and a `YT` instrument | Each pool's newest snapshot block in follow mode. For a backfill, `START_BLOCK - 1` (or the last block before the window start when continuing mid-window after the archive's published frontier). With nothing recorded, the finalized head. |
| UNIV3 | The chain: each pool's storage | As PENDLE |
| UNIV4 | The chain: the pool manager's storage | As PENDLE |
| SLIPSTREAM | The chain: each pool's storage, whose layout differs by chain (slots 6, 16, 17, 18 on Base; 6, 13, 14, 15 on Elysium), plus its current `fee()` and `unstakedFee()` | As UNIV3 |

**Markets can be at different blocks.** Recording resumes from the oldest one. A
market that is already ahead is **held**: its events are skipped until recording
reaches its block. That is safe only because its files for those blocks already
exist in both streams. If they don't, which only happens when files were edited by
hand, the recorder refuses to start. The one exception is a bounded backfill
stepping back to an unfinished window boundary: any newly added (unarchived)
market on a chain-seeded venue still seeds at `START_BLOCK - 1` (so a pool
deployed mid-window is read only after deployment), is held until `START_BLOCK`,
and opens a partial first segment there.

**A market with no snapshot** is treated as new, and starts empty at the block
where recording resumes.

**If the recorder refuses to start because the archive ends partway through a
window**, older backfills are the usual cause: they could leave a partial file.
Remove those files, and their rows in the segment index if they haven't been
uploaded. The window is then recorded again as one file.

### Checking the book against the chain

At the end of each window, `OnchainVenue::verify` compares the book with the
chain, and can repair it. This never stops recording:

- It has 10 seconds. A timeout or an error is logged.
- It is skipped while any market is held.
- Venues skip blocks more than 10 minutes old, because many nodes no longer have
  that state.

If you write a `verify`, check markets concurrently, and don't leave the book half
updated at an `.await`, since the timeout can cancel it there.

## Finalized Block Tracking

Monad announces each block four times: `Proposed`, `Voted`, `Finalized` (about
0.65 s after it was proposed) and `Verified`. A shared tracker
([`src/monad_blocks.rs`](../../../crates/market_data/src/monad_blocks.rs))
follows these announcements for every recorder on the engine.

- **Normally** it subscribes to `monadNewHeads` over a websocket. Each `Finalized`
  message lets the recorder fetch logs up to that block with `eth_getLogs`.
- **If the websocket drops**, it reconnects, waiting longer after each failure, and
  asks the node for the finalized head. Missed messages delay recording but lose
  nothing.
- **Without a websocket**, or on a node without `monadNewHeads`, it polls
  `eth_getBlockByNumber("finalized")`.

A proposal replaced by another block at the same height is logged as abandoned.

## Reorg Handling

A finalized block can't be reorganized away, so neither the files nor the
`default` live channel need to handle it. The older `CONFIRMATIONS` setting is
ignored.

If a chain ever did reorganize finalized blocks, the engine wouldn't notice. You
would need to find the affected files and record them again, into a separate data
directory, from a block you have checked.

The [proposed channel](#proposed-channel) does see replaced blocks, and handles
them itself.

## Proposed Channel

Waiting for a block to be finalized costs time. In follow mode, a recorder also
publishes each block as soon as it is proposed, on a second live channel,
`md.<exchange>.<symbol>.proposed`. A Strategy chooses it with
`"onchain_blocks": "proposed"` in `runtime.json`. The files and the `default`
channel are unaffected.

| | `default` | `proposed` |
| --- | --- | --- |
| Source | Finalized blocks | Proposed blocks |
| Speed | Baseline | About 0.55 s sooner |
| Can be wrong | No | Rarely: about once every 2.4 days on mainnet, a proposal is abandoned |
| Matches replay | Yes | Yes, except around a resync |

The code is in
[`src/onchain/speculative.rs`](../../../crates/market_data/src/onchain/speculative.rs).

### How it works

The channel keeps its own copy of the book: the last finalized book plus each
proposal since.

1. **Fetch the proposal's logs.** They come from `eth_getBlockReceipts`, asked for
   by block hash and filtered with the venue's `log_filters()`. The request is
   retried every 25 ms, for up to 300 ms, until the receipts are there and match
   the `logsBloom` in the block's header, a compact summary of its logs.
2. **Apply and publish them** at once.
3. **Check them when the block finalizes.** The updates must equal those from the
   finalized block. If they do, nothing more is published. If not, the channel
   [resyncs](#resyncs). This catches what the `logsBloom` check can't: a missing
   receipt whose logs repeat another's addresses and topics.

A block whose proposal was missed, or whose receipts came too late, is published
when it finalizes. The channel then takes the engine's book.

Don't use `eth_getLogs` for proposals. If the node hasn't run the block yet, it
returns an empty list with no error, exactly as if the block had no events. That
happened for 6-17% of proposed blocks when measured.

The timings behind the 0.55 s, at the median: a block's finalization arrives 566 ms
after its proposal, and the proposal's receipts 21 ms after it.

### Resyncs

A **resync** replaces the channel's book with the finalized one. It happens when:

- a different block finalizes than the one applied;
- a proposal's updates differ from its finalized block's;
- a proposal can't be applied; or
- the list of markets changes.

The channel starts a new publisher session and sends a book snapshot of every
market. Strategies rebuild their books from it; see
[Feed Validity](../../architecture/feed-validity.md#gapped). Each resync is logged
with its reason and a running count.

**After a resync the book is right, but trades around it may not be:**

- Trades from an abandoned block were already sent, and can't be taken back.
- Trades in the finalized blocks that the snapshot replaces are never sent on this
  channel. Their effect on the book is in the snapshot.
- After a resync for a changed market list or a failed proposal, a block that was
  already published can be sent again when it finalizes, so its trades appear
  twice.

### Other details

- The channel sends a snapshot of every market each minute of block time, so a
  Strategy can join at any point.
- Without `monadNewHeads` there are no proposals, so it carries finalized updates.
- If Crystal's `verify` repairs the engine's book, this channel gets the repair
  when it next takes the engine's book. The repair itself doesn't cause a new
  snapshot on either channel. If a later block's updates then differ between the
  two books, the channel resyncs.

## Chain Event Stream

By default a recorder asks a node for each block's logs. If you run your own node
or listener, it can push blocks and logs to the recorders instead, which avoids
those requests. This is optional, and applies only in follow mode. A backfill
ignores it and logs a notice.

This section specifies the protocol and what the engine does with it. To connect a
listener step by step, see the
[Chain Event Stream Integration Guide](../../operations/recorder-setup/chain-event-stream.md).
The code is in
[`src/onchain/event_stream.rs`](../../../crates/market_data/src/onchain/event_stream.rs).

| Setting | Meaning |
| --- | --- |
| `ONCHAIN_EVENT_STREAM_URL` | Where the listener is: `tcp://host:port`, `host:port`, or `unix:///path/to.sock`. Unset or blank turns this off. |
| `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS` | How many seconds the stream may go without a complete message before the recorder stops. Default `60`. Heartbeats count. |

**What the stream replaces.** Pushed proposed blocks go straight to the
[proposed channel](#proposed-channel), and finalized blocks to the recording loop.
Each recorder picks out its own venue's logs. In steady state there are no
`eth_getLogs` or `eth_getBlockReceipts` requests.

**What still uses RPC:**

- rebuilding the book at startup, and catching up to the finalized head;
- blocks missing from the stream;
- finalized blocks sent with `"logs_complete": false`;
- `verify` at the end of each window.

For an incomplete finalized block, the recorder first checks that the RPC node has
the same block hash. Every log returned must be in the requested range with a
matching `blockHash`. Identical logs are merged, and two different logs at the same
position are an error.

**Abandoned proposals.** An `AbandonedBlock` message drops that proposal. If it was
already published, the proposed channel resyncs at once. If a different block
finalizes with no such message, the channel resyncs then.

**Any error stops the recorder**, so that its supervisor restarts it from a known
state. Restarting loses and repeats nothing in the files. The errors are:

- the connection fails, closes, or is silent for too long;
- a message is cut short, over 64 MiB, not valid JSON, or has an unsupported
  `schema_version`;
- a finalized block's `parent_hash` doesn't match the block before it;
- a log doesn't match its block's header, or two logs in a block share a position;
- the RPC node disagrees about a block or log hash.

### Wire Protocol (`schema_version: 1`)

Each frame is a single UTF-8 JSON object terminated by `\n` (`\r\n` is also
accepted), tagged by `type` and carrying `schema_version: 1`:

```json
{"schema_version":1,"type":"ProposedBlock","block_number":123456,"block_hash":"0x...","parent_hash":"0x...","timestamp_ns":1789999200000000000,"logs":[...]}
{"schema_version":1,"type":"FinalizedBlock","block_number":123456,"block_hash":"0x...","parent_hash":"0x...","timestamp_ns":1789999200000000000,"logs":[...]}
{"schema_version":1,"type":"AbandonedBlock","block_number":123456,"block_hash":"0x..."}
{"schema_version":1,"type":"Heartbeat","timestamp_ns":1789999200000000000}
```

| Variant | Required fields | Optional fields |
| --- | --- | --- |
| `ProposedBlock` | `schema_version`, `type`, `block_number`, `block_hash`, `parent_hash`, `timestamp_ns` (or `timestamp_sec`), `logs` | `timestamp_sec`, `logs_bloom`, `logs_complete` |
| `FinalizedBlock` | `schema_version`, `type`, `block_number`, `block_hash`, `parent_hash`, `timestamp_ns` (or `timestamp_sec`), `logs` | `timestamp_sec`, `logs_complete` |
| `AbandonedBlock` | `schema_version`, `type`, `block_number`, `block_hash` | — |
| `Heartbeat` | `schema_version`, `type`, `timestamp_ns` (or `timestamp_sec`) | `timestamp_sec` |

- **Numeric fields:** canonically unsigned JSON integers (`u64`); `0x`-prefixed
  Ethereum hex quantity strings are also accepted for `block_number`,
  `timestamp_ns`, and `timestamp_sec`.
- **Timestamps:** `timestamp_ns` is epoch nanoseconds (canonical) and must be
  positive on `ProposedBlock` and `FinalizedBlock`. `timestamp_sec` (whole epoch
  seconds) is accepted as a fallback when `timestamp_ns` is omitted; if both are
  supplied, `timestamp_ns / 1_000_000_000` must equal `timestamp_sec`.
- **Hashes, addresses, and topics:** `block_hash`, `parent_hash`, and every
  `logs[].topics[]` entry must be 32-byte `0x`-prefixed hex strings;
  `logs[].address` (when present) must be a 20-byte `0x`-prefixed hex string.
- **Logs (`logs`):** array of standard Ethereum JSON-RPC log objects
  (`address`, `topics`, `data`, `blockNumber`, `transactionIndex`, `logIndex`,
  `transactionHash`, and optional `blockHash`, `blockTimestamp`, `removed`).
  Every log's `blockNumber` must match the frame's `block_number`,
  `(transactionIndex, logIndex)` pairs must be unique among non-removed logs in
  the frame, and if `blockHash` is present it must match `block_hash`
  (otherwise the recorder populates it from `block_hash`). Logs with
  `"removed": true` are dropped.
- **Log completeness (`logs_complete`):** optional boolean on `ProposedBlock`
  and `FinalizedBlock`, defaulting to `true` when omitted. When `false` on a
  `FinalizedBlock`, the recorder caches only the block header and fetches
  authoritative logs for that height from the fallback `RpcLogSource` instead of
  treating `logs` as empty or complete. When `false` on a `ProposedBlock`,
  speculative application is skipped for that block.

## OCF Metadata

Each segment is an Avro Object Container File (OCF), whose header can hold
key-value metadata. Every venue on the engine writes these keys:

| Key | Value |
| --- | --- |
| `exchange` | The venue, such as `KURU2` |
| `instrument` | The [instrument ID](../instruments.md), such as `KURU2.MONUSDC` |
| `market` | The market's directory name: a lowercase hex address, or a pool ID |
| `schema_version` | `v1` |
| `window_start_ns` | When the file starts, inclusive, in nanoseconds since the Unix epoch |
| `window_end_ns` | When it ends, exclusive |

The header also has `market_definition`, as on every venue. See
[Market Definitions](../../architecture/market-definitions.md).

## Spool And Live Stream

- **Every finished file is announced** in `MARKET_DATA_SEGMENT_SPOOL`, a directory
  other services watch so that they can index and upload it.
- **Follow mode publishes live data** once it has caught up, on
  `md.<exchange>.<symbol>.default`: first a book snapshot of every market, then each
  block's updates, with a snapshot every minute. It also publishes the
  [proposed channel](#proposed-channel).
- **Blocks fetched again after a restart aren't published again.** Nor does a
  backfill publish anything.
- **Subject names are lowercase**, as for every recorder. The names inside each
  message stay uppercase.
