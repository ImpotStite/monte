# On-chain Recording Engine

- **One shared loop for all on-chain venues** (Crystal, Kuru, KURU2,
  PENDLE, SLIPSTREAM, UNIV3, UNIV4) in
  [`src/onchain/engine.rs`](../../../crates/market_data/src/onchain/engine.rs).
- **`END_BLOCK` selects bounded backfill vs. live follow mode:** bounded runs
  stop at `END_BLOCK`; live runs follow finalized blocks indefinitely.
- **No checkpoint file:** restarts resume from the newest archived book
  snapshot and replay forward from its block.
- **Only finalized blocks reach the archive;** optional proposed-block updates
  are published only to the `.proposed` NATS channel and resynced on reorgs.

Read the [spec overview](README.md) first for clocks and file naming; each
venue's own behavior is on its page. Each venue implements `OnchainVenue`: log
filters, applying a block's logs to its book, snapshots, an optional chain seed
and verification, and an optional market-list poll.

## Contents

- [Modes And Blocks](#modes-and-blocks)
- [Markets](#markets)
- [Windows](#windows)
- [Snapshots](#snapshots)
- [Resume](#resume)
- [Finalized Block Tracking](#finalized-block-tracking)
- [Reorg Handling](#reorg-handling)
- [Proposed Channel](#proposed-channel)
- [OCF Metadata](#ocf-metadata)
- [Spool And Live Stream](#spool-and-live-stream)

## Modes And Blocks

- **`END_BLOCK` alone decides the mode**, the same for every venue. Set, the
  run is a bounded backfill of `[START_BLOCK, END_BLOCK]`, and `END_BLOCK`
  must already be finalized. Omitted, the run follows the chain.
- **`FOLLOW`** is accepted but must agree with `END_BLOCK`; a contradicting
  value is rejected rather than silently winning. Each run logs its mode.
- **`START_BLOCK`** is required with `END_BLOCK`. In follow mode it is only
  the fallback for a first run with nothing archived; unset, recording starts
  at the finalized head.
- **Follow mode** records through each finalized block (see
  [Finalized Block Tracking](#finalized-block-tracking)).
- **Logs** are fetched in `BATCH_BLOCKS` requests (default 100) and applied in
  chain order: block number, transaction index, log index.

## Markets

A venue may change its market list at runtime through `poll_markets`, for
example from a watcher on its recorded instruments file. Kuru does, so markets can be added or removed without a restart.

- **The engine asks between blocks**, never inside one.
- **Buffers are keyed by the market's archive directory**, not by position, so
  a list that grows or is reordered neither loses nor misfiles rows.
- **A market that joins mid-window** gets a partial first file, named from
  when it joined, like a run's first window. It is announced on the live
  stream with a book snapshot.
- **A market that leaves** keeps its buffered rows until that window is
  published, then drops out.

## Windows

- **One file per market per stream per UTC-aligned `SEGMENT_SECONDS` window**
  (default 900, so `:00`, `:15`, `:30`, `:45`), in both modes.
  `SEGMENT_SECONDS` must be a whole number of minutes that divides a day.
- **Row assignment:** incremental rows go to the window holding their
  `timestampNs`; snapshot rows to the one holding `snapshotTimestampNs`.
- **Files are published complete and immutable** when the first block at or
  after the window end is processed. Rows are buffered in memory until then.
- **Names** are `<segment_start_ns>_<segment_end_ns>`, so consecutive files
  leave no gap. A run's first file starts at its first block, or at the
  window start when that block opens the window.
- **A bounded run writes only the windows it closes.** When `END_BLOCK` falls
  mid-window, that window is left unwritten, and the next run, live or
  bounded, records it whole from the snapshot before it.
- **A window without events** still gets an empty incremental file.
- **The window is also the backfill unit.**
- **Follow mode writes closed windows on a background thread**, one per
  recorder at nice 10, so compressing 15 minutes of rows does not hold up the
  live stream at each boundary. Windows are written in the order they closed.
  A failed write stops the recorder at its next block. A window still
  queued when the process is killed is missing on disk, and the next run
  records it again, as it does one a kill interrupted mid-write. Bounded runs
  write inline.

## Snapshots

- **One per market per minute**, holding the book after the last block before
  the minute boundary and stamped on the minute, written even when the minute
  had no events.
- **A seed snapshot** opens each run.
- **`WRITE_START_NS` and `WRITE_END_NS`** let a venue bound which timestamps
  it persists; it may decline a snapshot outside them.

## Resume

There is no checkpoint file. A restart recovers the book through
`OnchainVenue::seed`, usually from the archive the recorder already wrote:
the newest snapshot at or before the target, re-recording at most the minute
of blocks after it.

- **The publish frontier** comes from the window file names on disk, per
  market and dataset. A replayed window that was already published is rebuilt
  in memory, not rewritten; a window published only for some markets has the
  missing files written.
- **Markets recover independently**, each from its own newest snapshot.
  `seed` reports the block each is valid as of, and recording resumes after
  the oldest.
- **Markets ahead are held.** The engine passes every market still ahead of
  the current block to `apply_block` as held, so its events leave its book
  alone until recording passes its own block. `verify` is skipped while any
  market is held.
- **Window-boundary verification is bounded.** At each window boundary, the
  engine wraps `venue.verify` in a 10 s deadline and logs timeouts or returned
  errors without stopping recording. Venues skip blocks older than 10 minutes
  (so backfills do not hit pruned RPC state), run per-market checks
  concurrently, and keep checks cancel-safe by avoiding partial state mutations
  across `.await` points.
- **A held block must lie in a window that market already published** in both
  datasets, since its rows there are never built. An archive where that fails,
  which only hand-editing produces, is refused at startup.
- **A market with no snapshot** joined later and starts empty at the resume
  block.
- **An archive ending mid-window**, as bounded runs used to leave it, is
  refused at startup, since that window would be replayed and the rest never
  written. Remove those files (and their segment index rows, if not uploaded
  yet) and the window is re-recorded as one file.

How each venue seeds:

| Venue | Seed |
| --- | --- |
| Kuru, KURU2 | The archive only. KURU2's first run must therefore start at market deployment. |
| Crystal | Always walks the chain: each market at its own newest snapshot block, or every market at the block before `START_BLOCK` for a backfill. |
| PENDLE | Always reads each unique pool's `market.readState(router)` and `yt.pyIndexCurrent()` (deduplicated across paired `PT`/`YT` instruments): at its own newest snapshot block, at `START_BLOCK - 1` for a backfill, or at the finalized head with nothing archived. |
| SLIPSTREAM | Always reads each pool's state from its chain-specific storage layout (`(6, 16, 17, 18)` on Base, `(6, 13, 14, 15)` on Elysium) plus instantaneous `fee()` and `unstakedFee()`. |
| UNIV3 | Always reads each pool's state from its storage: at its own newest snapshot block, at the block before `START_BLOCK` for a backfill, or at the finalized head with nothing archived. |
| UNIV4 | Always reads each pool's state from the pool manager's storage: at its own newest snapshot block, at the block before `START_BLOCK` for a backfill, or at the finalized head with nothing archived. |

## Finalized Block Tracking

Monad announces each block as `Proposed`, `Voted`, `Finalized` (about 0.65 s
after proposal), and `Verified`. The shared tracker
([src/monad_blocks.rs](../../../crates/market_data/src/monad_blocks.rs)) is
used by every recorder on the engine.

- **It subscribes to `monadNewHeads`.** Each `Finalized` notification lets a
  recorder record through that block with its usual `eth_getLogs` requests.
- **After a websocket drop** it reconnects with backoff and reads the
  finalized head over RPC, so missed notifications only delay recording.
- **Without a websocket URL**, or on an endpoint without `monadNewHeads`, it
  polls `eth_getBlockByNumber("finalized")`.
- **Replaced proposals** (a competing block at the same height) are logged as
  abandoned.

## Reorg Handling

- **Only finalized blocks are recorded**, so archived events, and those
  published on the `default` channel, cannot be reorganized away.
  `CONFIRMATIONS` is ignored. The [proposed channel](#proposed-channel) is
  the exception, and handles its own.
- **There is no automatic reorg detection or rewind.** After a reorganization,
  inspect the affected files and rebuild that history from a verified boundary
  in an isolated data root.

## Proposed Channel

Follow mode also publishes a second live stream channel from proposed blocks,
`md.<exchange>.<symbol>.proposed`
([src/onchain/speculative.rs](../../../crates/market_data/src/onchain/speculative.rs)).
A strategy chooses it with `"onchain_blocks": "proposed"` in `runtime.json`;
the archive and the `default` channel are unchanged by it.

- **It is about 0.55 s sooner.** A finalized head arrives 566 ms (p50) after
  its proposal; a proposal's receipts are in hand 21 ms (p50) after it.
- **Logs come from `eth_getBlockReceipts` by block hash, filtered locally**
  against the venue's `log_filters()`, retried every 25 ms on `null` or until
  the receipts' blooms reproduce the header's `logsBloom`, for up to 300 ms.
  Never `eth_getLogs`: for a proposal a load-balanced node has not executed
  yet, it returns `[]` with no error, indistinguishable from a block with none
  of the venue's logs (6-17% of proposed blocks when probed).
- **It keeps its own book**: the engine's as of the last finalized block,
  with the proposals since applied on top, each built on the one before.
  Applying a proposal publishes its updates at once; its finalization then
  publishes nothing more, but what the channel published for it must equal
  what the engine published for the finalized block. The bloom check cannot
  see a missing receipt whose logs repeat another's addresses and topics;
  this comparison does, and a difference resyncs.
- **A block it never applied** (its proposal missed, or its receipts late)
  goes out on the channel when it finalizes, with the updates the engine
  published for it. The channel then takes the engine's book.
- **A resync** replaces the channel's book when a block other than the one it
  applied finalizes (an abandoned proposal, about once every 2.4 days on
  mainnet), when a proposal's updates differ from its finalized block's, when
  applying a proposal fails, or when the market list changes.
  It takes the engine's book, starts a new publisher session, and publishes a
  book snapshot of every market; a consumer re-seeds a feed from the first
  book snapshot of a new session (see
  [Feed Validity](../../architecture/feed-validity.md#gapped)). Each resync
  is logged with its reason and count.
- **A resync gets trades wrong around it; the book it gets right.**
  - Consumers have already seen the abandoned block's trades, and no update
    retracts one. Until the snapshot lands they also saw its book.
  - The finalized blocks a resync replaces are not published: the snapshot
    carries their book changes, but their trades never reach the channel.
  - A resync for a market-list change or a failed apply, with a proposal
    already applied past the finalized block, publishes that block again
    when it finalizes, so its trades appear twice.
  - Between resyncs the channel carries exactly the updates replay builds,
    about 0.55 s sooner, and the per-block comparison holds it to that.
- **It snapshots every market each minute** of block time, from its own book,
  so a consumer that subscribes partway through can seed.
- **Without `monadNewHeads`** (a polling tracker) there are no proposals, and
  the channel carries the finalized updates.
- **A Crystal `verify` repair** of the engine's book reaches the channel's
  book when it next takes the engine's. No consumer is re-seeded for the
  repair itself, as on the `default` channel, unless a later block's updates
  then differ between the two books, which resyncs.

## OCF Metadata

Every on-chain venue writes the same OCF metadata keys:

| Key | Value |
| --- | --- |
| `exchange` | The venue, such as `KURU2` |
| `instrument` | Canonical instrument ID, such as `KURU2.MONUSDC` |
| `market` | The market's directory name: a lowercase hex address (or pool ID) |
| `schema_version` | `v1` |
| `window_start_ns` | Inclusive file start, epoch nanoseconds |
| `window_end_ns` | Exclusive file end, epoch nanoseconds |

## Spool And Live Stream

- **Spool:** every published file is announced to `MARKET_DATA_SEGMENT_SPOOL`.
- **Live stream:** follow mode publishes on `md.<exchange>.<symbol>.default`
  once caught up: first a full book snapshot of every market, then per-block
  updates and a book snapshot every minute. It publishes on `.proposed` too;
  see [Proposed Channel](#proposed-channel). Subject tokens are lowercased, as
  for every recorder; the envelope payload keeps them uppercased.
- **Bounded runs never publish**, and a restart's re-fetch of the open window
  is not republished.
