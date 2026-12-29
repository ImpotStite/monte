# KURU2 Market Data

On-chain order-by-order spot feed for Kuru's second-generation protocol on Monad mainnet (chain 143), rebuilt from event logs with separate contracts and archives from [legacy Kuru](kuru.md).

| | |
| --- | --- |
| **Products & IDs** | Monad spot pairs (`KURU2.MONUSDC`, `KURU2.XAUT0USDC`) |
| **Chain & finality** | Monad mainnet (chain 143) · `default` records **finalized** blocks (~2 s lag); `proposed` publishes ~0.55 s sooner |
| **Book** | Full **order-by-order** book plus synthetic passive-band depth; two streams (`incremental` events + 1-minute `snapshot`s); not depth-capped |
| **Trades vs. book** | **Atomic** — active trades and their depth reduction arrive in the same `TradeOrderUpdate::Kuru2` update. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. Every fill comes from the on-chain book |
| **Per-event updates** | Yes — each record inside `BookUpdatesPacked`, `TradesPacked`, and `PassiveBandUpdated` emits an update (except silent `minSizeAfterBlock` stale-size caps, which emit no log). |
| **Same-event correlation** | Yes — `(blockNumber, transactionIndex)` / `transactionHash` (and `logIndex`, `recordIndex`, `operationIndex` in Avro) group records from one transaction/operation; normalized active book/trade updates carry `BlockchainAttrs` (passive fills do not). |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from 1-minute `snapshot`s (fresh archive must start at/before deployment); **backfillable** from RPC or ClickHouse |
| **Simulation & trading** | Order-by-order queue model (no book lead) · [KURU2 Order Entry](../order-entry/kuru2.md) (maker fills come from this live stream) |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-kuru2` after editing `instruments` |

::: warning Watch out
- **Book cannot be read from chain state:** the contract has no per-order book view. The recorder rebuilds the book from events alone, checks the top 10 levels against `getL2Book` once per window, and logs any discrepancy — it **cannot repair** drift, and a drifted live book stays valid unless it crosses.
- **`minSizeAfterBlock` stale-size caps are not modeled:** this optional order field automatically caps a resting order's fillable size after a target block height if unrefreshed, without emitting an on-chain event, so an order using one can overstate resting depth (the first such order per market is logged).
- **The exchange simulator misplaces passive bands:** it queues a band by when it was posted, or behind the orders already resting when it loads a snapshot, but on the venue the band always trades first. Where a band is present, simulated orders at its price can fill too early.
- **Fresh archives must start at or before deployment:** starting an unseeded archive after deployment (blocks 113639072–113639202) is refused unless `ALLOW_EMPTY_BOOK_START=true`. Adding a market deployed later (like `ANTx` at block 123023539) requires backfilling it from its own deployment first.
:::

Shared on-chain recording behavior (modes, windows, snapshots, resume, finalized blocks, proposed channel): [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## How the Feed Works

### Instruments

- **Native ID:** the market's OrderBook proxy address (`{"market_address": "0xc9dE...", "comment": "KURU2.MONUSDC"}`).
- **Instrument ID:** `<BASE><QUOTE>` resolved on-chain at startup from `getMarketParams`, `baseSizeMultiplier`, `passiveSpreadTicks`, `baseToken`, `quoteToken`, and each token's `symbol()` / `decimals()`, with the zero base token named `MON` (`KURU2.MONUSDC`, `KURU2.XAUT0USDC`). Defined in `crates/venues/src/kuru2/definition.rs`.
- **Scale validation:** scales come from chain views (never from a static config) and are checked against `quoteTokenDecimals`. A market whose `baseSizeMultiplier` and `size_precision` do not equal one base unit is refused at startup rather than archiving mis-scaled prices and sizes (`size_precision` is stored as a decimal string because it is a `uint96`).
- **Market definitions:** every segment header embeds `market_definition` (including tick size and passive spread needed to reconstruct passive bands). Older segments for the initial 10 USDC markets (`MON`, `WETH`, `cbBTC`, `XAUt0`, `NVDAx`, `SPYx`, `QQQx`, `TSLAx`, `EWYx`, `ANTx`) resolve via their market directory's `legacy-market.json` sidecar; see [Market Definitions](../../architecture/market-definitions.md#older-segments-sidecars).

### Book

The recorder fetches logs for each market address and decodes three events in chain order (`block_number`, `transaction_index`, `log_index`, `record_index`):

- **`BookUpdatesPacked`:** one record per resting order (`BookLive` → order add) or non-trade removal (`BookDelete` for cancel, replace, or self-match cleanup → order remove), plus `OperationSentinel` outcome records.
- **`TradesPacked`:** one record per maker fill with the maker order's remaining size. Active fills are the sole source of a fill's depth reduction; passive fills hit a passive band.
- **`PassiveBandUpdated`:** a passive band is an on-chain mini-AMM embedded directly inside KURU2's order book that posts synthetic two-sided depth at a fixed spread (`passiveSpreadTicks * tickSize`), shifting its quotes as fills change its inventory. At an equal price a band trades **before** resting orders, whenever it was posted ([Kuru's matching rules](https://docs.kuru.io/matching-engine/overview)). On each `PassiveBandUpdated` event, the band's displayed bid at `lowPrice` and ask `passiveSpreadTicks * tickSize` above it are recomputed exactly as the contract does.

What replay and live consumers receive (`SourceExchange::Kuru2`):

- **Active orders:** generic `OrderBookUpdate` adds/removals (same model as [Crystal](crystal.md)).
- **Passive depth:** represented as synthetic orders `passive-bid-<lowPrice>` and `passive-ask-<lowPrice>`, listed after active orders at their price level in snapshots. That is only the listing order: the band trades first.
- **Live stream subjects:** publishes on `md.kuru2.<symbol>.default` (e.g. `md.kuru2.monusdc.default`) and `.proposed`.

### Trades and book alignment

- **Active trades are atomic with book updates:** each active `TradesPacked` record becomes a combined `TradeOrderUpdate::Kuru2` (live wire type `Kuru2TradeOrder`, with raw `uint96` sizes serialized as decimal strings to avoid JSON precision loss) carrying the trade ID, maker/taker account IDs, and maker fee. A zero remainder removes the entire order, including any uncovered dust.
- **Passive trades** emit a public trade only, because `PassiveBandUpdated` already updated the band's depth.
- **Order entry fills:** KURU2 live order entry reads maker fills directly from this live stream; see [KURU2 Order Entry — Fills and Fees](../order-entry/kuru2.md#fills-and-fees).

### Clock and latency

- **Following vs. backfill timestamps:** a following recorder stamps each block on receipt as `receivedTimestampNs`; backfilled rows have no receive time and replay on whole-second block time (`timestampNs`). Snapshots are stamped on the minute of block time, and also carry a [receive time](../../reference/market-data-spec/onchain-engine.md#snapshots). See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Finality lag:** on the `default` channel, finalized blocks arrive ~2 s after their whole-second block time. The `proposed` channel publishes ~0.55 s sooner from proposed blocks (and resyncs if a proposal is abandoned).

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-fetches from its newest archived snapshot and resumes into the same 15-minute window without splitting segments; see [Resume](../../reference/market-data-spec/onchain-engine.md#resume).
- **Backfillable:** any historical range can be backfilled by running `kuru2_recorder` with `END_BLOCK` (using `CLICKHOUSE_URL` when set to avoid `eth_getLogs` range limits).
- **Quiet-market staleness:** the recorder only publishes blocks that touch a market plus 1-minute snapshots, so a live feed goes stale after **90 s** without an envelope; see [Feed Validity](../../architecture/feed-validity.md).
- **No reorg rewind on `default`:** only finalized blocks are recorded; `proposed` handles abandoned proposals by resyncing.

### Seeding

- **Fresh archive:** must start at or before market deployment (blocks `113639072–113639202` on 2026-10-15; production uses `START_BLOCK=113639000`). With no snapshots present, the recorder refuses a `START_BLOCK` after deployment (or unset/head) unless `ALLOW_EMPTY_BOOK_START=true`.
- **Non-mainnet chains:** the deployment block check is mainnet-only (checked via `eth_chainId`), so unseeded archives on testnet or other chains require `ALLOW_EMPTY_BOOK_START=true`.
- **Later-deployed markets:** `ANTx` deployed at block `123023539` (2026-11-17). Backfill newly deployed markets from their deployment block before enabling live recording if the archive predates them; a market missing a snapshot in an otherwise seeded archive starts empty with a warning.
- **Replay:** seeds from the latest snapshot at or before the requested start time and replays events after that snapshot's block, deduplicating `(block_number, transaction_index, log_index)` across files.

### Verification against the chain

- Full event replay from deployment has matched `getL2Book`'s top 5 levels exactly on `MON`, `XAUt0`, and `EWYx`.
- Once per window (for blocks < 10 minutes old), the recorder compares its top 10 levels per side against `getL2Book`. Mismatches are logged without stopping recording and cannot be repaired from the aggregate view.

## Simulation

The simulator matches on receive time only. Block time serves as a replay clock for
backfills. Matching on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time) is
unavailable.

The [`OrderByOrder` queue model](../../concepts/simulator-fill-model/README.md#queue-model) needs no book
lead. A resting order joins behind the last named order at its price. Book updates
maintain that FIFO queue. A maker fill walks the queue up to the named order,
filling simulated orders it reaches along the way.

Active fills include the maker’s remaining size. A silent `minSizeAfterBlock` cap
can leave too much size ahead until a later update corrects the book.

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md) and [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

### Configuration

- **Binary & code:** `kuru2_recorder` (`monte-market-data-recorder`), run as `monte-recorder-kuru2.service`. Recorder, book, passive bands, archive, and replay parser live in `crates/market_data/src/kuru2/`; packed event codec is shared with order entry in `crates/venues/src/kuru2/packed.rs`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "kuru2",
    "binary": "kuru2_recorder",
    "extra_env": {
      "START_BLOCK": "113639000",
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "market_address": "0xc9dE...",
        "comment": "KURU2.MONUSDC"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-kuru2` after changing `instruments`.

- **Environment variables:**
  - Shared engine settings apply: `START_BLOCK`, `END_BLOCK`, `FOLLOW`, `SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`, `MARKET_DATA_SEGMENT_SPOOL` (required; `none` for unregistered runs), `MARKET_DATA_RECORDED_INSTRUMENTS` (required), and `NATS_URL`.
  - Keep `BATCH_BLOCKS` ≤ `4096` (the engine's block-header cache size): `100` for production following, `2000` for backfills.
  - Backfills resolve markets as of `START_BLOCK`, or `END_BLOCK` if a market deployed after `START_BLOCK`.

  | Variable | Effect |
  | --- | --- |
  | `KURU2_RPC_HTTP_URL` / `RPC_URL` | HTTP JSON-RPC endpoint (default `https://rpc.monad.xyz`) |
  | `KURU2_RPC_WS_URL` / `RPC_WEBSOCKET_URL` | WebSocket endpoint for `monadNewHeads` (default `wss://rpc.monad.xyz`) |
  | `CLICKHOUSE_URL` | Optional log source for bounded backfills (empty opts out; avoids `eth_getLogs` range limits) |
  | `ALLOW_EMPTY_BOOK_START` | Set `true` to intentionally start an unseeded archive after deployment or on non-mainnet chains |

### Output

```text
MARKET_DATA_ROOT/
  kuru2/
    incremental/<market_address>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
    snapshot/<market_address>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- `<market_address>` is the lowercase hex OrderBook proxy address.
- **Incremental rows:** one decoded record per row (sentinels included) with `recordIndex` and raw contract units for exact round-tripping.
- **Snapshots:** all resting orders (by side, price, and queue position) plus all passive bands.
- **Schemas:** [kuru2_market_event.avsc](../../../crates/market_data/schemas/kuru2_market_event.avsc) and [kuru2_orderbook_snapshot.avsc](../../../crates/market_data/schemas/kuru2_orderbook_snapshot.avsc).
