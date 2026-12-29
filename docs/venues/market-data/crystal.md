# Crystal Market Data

On-chain order-by-order central limit order book (CLOB) spot feed for Crystal on Monad mainnet (chain 143), rebuilt from router event logs and verified against on-chain FIFO order queues.

| | |
| --- | --- |
| **Products & IDs** | Monad spot pairs (`CRYSTAL.MONUSDC`) |
| **Chain & finality** | Monad mainnet (chain 143) · `default` records **finalized** blocks (~2 s lag); `proposed` publishes ~0.55 s sooner |
| **Book** | **Order-by-order** CLOB book (no AMM depth); two streams (`incremental` events + 1-minute `snapshot`s); seed walk bounded to 100 ticks / 100 levels per side |
| **Trades vs. book** | **Atomic** — each `Fill` arrives as a combined `TradeOrderUpdate::Crystal` with its depth reduction. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. Every fill comes from the on-chain book |
| **Per-event updates** | Yes for CLOB events — each entry in `OrdersUpdated` and each `Fill` log becomes an archived row and normalized update (Crystal AMM activity is not tracked). |
| **Same-event correlation** | Yes — `(blockNumber, transactionIndex)` / `transactionHash` group a transaction and `(blockNumber, logIndex)` groups entries unpacked from one `OrdersUpdated` log in both Avro and normalized `BlockchainAttrs` (unheld-order fills emit bare `TradeUpdate`s). |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds by walking on-chain FIFO queues (auto-repairs at window boundaries); **backfillable** with an archive RPC endpoint |
| **Simulation & trading** | Order-by-order queue model (no book lead) · [Crystal Order Entry](../order-entry/crystal.md) (polls its own logs for fills) |
| **Units** | Raw archive stores bids in **quote** units and asks in **base** units; replay converts both to base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-crystal` after editing `instruments` |

::: warning Watch out
- **CLOB only — no AMM depth:** only resting central limit order book (CLOB) orders are tracked; Crystal's automated market maker (AMM) pool liquidity is omitted, so takers routing through Crystal can see tighter effective prices or deeper liquidity than this book shows.
- **Asymmetric raw units in archive:** archived bid sizes are quote-denominated while ask sizes are base-denominated (e.g. on `CRYSTAL.MONUSDC`, raw bids are in USDC and raw asks are in MON); replay converts both to base units (MON) using the market decimals, so direct Avro readers must convert bids themselves.
- **Seed and repair walks are bounded:** by default the on-chain queue walk reads 100 ticks from the best price and 100 levels per side (`CRYSTAL_DISTANCE`, `CRYSTAL_MAX_LEVELS`), capped at 1,000 orders during window-boundary verification (100,000-order cycle guard on initial seed).
:::

Shared on-chain recording behavior (modes, windows, snapshots, resume, finalized blocks, proposed channel): [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md). Order entry: [Crystal Order Entry](../order-entry/crystal.md).

## How the Feed Works

### Instruments

- **Native ID:** the Crystal market contract address (`{"market_address": "0x39fA...", "comment": "CRYSTAL.MONUSDC"}`).
- **Instrument ID:** `<BASE><QUOTE>` resolved on the router at startup (`getMarket` and each token's `symbol()` / `decimals()`), with the router's wrapped native token (`weth()`) named `MON`. Defined in `crates/venues/src/crystal/definition.rs`.
- **Units:** quantities are in base units after replay's conversion from raw venue units, so Crystal needs no `instrument-metadata.json` entry.
- **Market definitions:** every segment header carries `market_definition`. Older segments resolve their market through the market directory's `legacy-market.json` sidecar, which replay and the segment catalog read after the header; see [Market Definitions](../../architecture/market-definitions.md#older-segments-sidecars).

### Book

The recorder fetches logs for the router address, filtered to each market, and decodes two order-by-order events in chain order (`block_number`, `log_index`), each carrying the maker order ID:

- **`OrdersUpdated`:** batched per transaction; each entry is an order place, cancel, or size decrease.
- **`Fill`:** one per maker order a taker consumes, carrying the remaining order size and the fill quantity.

Other rules and what replay and live consumers receive (`SourceExchange::Crystal`):

- **Aggregate `Trade` log is dropped:** per-`Fill` trades carry the same volume order by order.
- **Order IDs:** the on-chain order pointer. Orders placed with a `cloid` (a user-supplied client order ID) encode `(cloid << 41) | userId`, matching the `id` field in the events.
- **Order updates:** `OrdersUpdated` entries become generic `OrderBookUpdate` adds, cancels, and decreases. Only CLOB orders are tracked; AMM depth is not represented.
- **Live stream subjects:** publishes on `md.crystal.<symbol>.default` (e.g. `md.crystal.monusdc.default`) and `.proposed`.

### Trades and book alignment

- **Trades are atomic with book updates:** each `Fill` becomes a combined `TradeOrderUpdate::Crystal`, so a trade and the resting depth it removed arrive together.
- **Order entry fills:** Crystal order entry does not use these trades for fills; it polls its own logs. See [Crystal Order Entry — Fills and Fees](../order-entry/crystal.md#fills-and-fees).

### Clock and latency

- **Following vs. backfill timestamps:** a following recorder stamps each block on receipt and archives that as `receivedTimestampNs`; backfilled rows have no receive time and replay on whole-second block time (`timestampNs`). Snapshots are stamped on the minute of block time. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Finality lag:** on the `default` channel, finalized blocks arrive ~2 s after their whole-second block time. The `proposed` channel publishes ~0.55 s sooner from proposed blocks.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-seeds from the chain and resumes into the same segment; see [Resume](../../reference/market-data-spec/onchain-engine.md#resume).
- **Backfillable:** any past range can be backfilled given an archive RPC endpoint; see [Crystal backfill](../../operations/data-backfill/crystal.md).
- **Quiet-market staleness:** the recorder publishes only blocks that touch the market plus 1-minute book snapshots, so a live feed goes stale only after **90 s** without an envelope (a quiet Crystal MON market has gone over 5 minutes without an update); see [Feed Validity](../../architecture/feed-validity.md).
- **No reorg rewind on `default`:** only finalized blocks are recorded; `proposed` publishes from proposed blocks.

### Seeding

- **On-chain FIFO walk:** seeding walks each price level's on-chain FIFO queue (`getPriceLevels` for occupied prices, then `getPriceLevel.fillNext` and each order's `fillAfter` via `getOrder` / `getOrderByCloid`) and asserts that per-order sizes sum to the contract's aggregate at every level.
- **Where it seeds:** for a bounded backfill, at the block before `START_BLOCK` (or the last block before the window start when `START_BLOCK` falls inside the open window immediately following the archive's published frontier). On a live resume, each market at the block of its own newest archived snapshot, with the engine holding back any market that is ahead. With nothing archived, a live run starts empty.
- **Block-hash pinning and retries:** every RPC call is pinned to the block hash and retried with backoff (1 s to 16 s) when a node answers `Block requested not found`.
- **Walk bounds:** 100 ticks from the best price and 100 levels per side by default (`CRYSTAL_DISTANCE`, `CRYSTAL_MAX_LEVELS`), plus a 100,000-order cycle guard during initial seeding.
- **Replay:** seeds from the latest snapshot at or before the requested start (for signal sampling, `init_ts`), then applies events after that snapshot's block, reading each `(block_number, log_index)` log from only the first file that contains it.

### Verification against the chain

- At each window boundary (for recent blocks), the walked range of the book is compared with a fresh walk under a 10 s engine deadline and a 1,000-order cap.
- On a discrepancy, the difference is logged and the fresh walk **replaces the book** before the window is published, so the next window's first snapshot carries the repair.
- Old blocks are skipped, and RPC errors or timeouts are logged without stopping recording.

## Simulation

The simulator matches on receive time only. Block time serves as a replay clock for
backfills. Matching on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time) is
unavailable.

The [`OrderByOrder` queue model](../../concepts/simulator-fill-model/README.md#queue-model) needs no book
lead. A resting order joins behind the last named order at its price. Book updates
maintain that FIFO queue. A maker fill walks the queue up to the named order,
filling simulated orders it reaches along the way.

A `Fill` updates the maker and its remaining depth together. At the same price, a
trade without a tracked maker can fill only orders at the front. The feed omits AMM
activity.

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md) and [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

### Configuration

- **Binary & code:** `crystal_recorder` (`monte-market-data-recorder`), run as `monte-recorder-crystal.service`. Decoding, event book, seed walk, normalization, and replay live in `crates/market_data/src/crystal/`.
- **Backfill:** run `crystal_recorder` with `END_BLOCK`; commands, RPC needs, validation, and test coverage are in [Crystal backfill](../../operations/data-backfill/crystal.md). Log requests are chunked to `BATCH_BLOCKS` blocks because the RPC caps the `eth_getLogs` range.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "crystal",
    "binary": "crystal_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "market_address": "0x39fA...",
        "comment": "CRYSTAL.MONUSDC"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-crystal` after changing `instruments`.

- **Environment variables:**
  - Data is stored under `MARKET_DATA_ROOT/crystal`.
  - Shared engine settings apply: `START_BLOCK`, `END_BLOCK`, `FOLLOW`, `SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`, `MARKET_DATA_SEGMENT_SPOOL` (required; `none` to run unregistered on purpose), `MARKET_DATA_RECORDED_INSTRUMENTS` (required; path of a JSON file listing market addresses), and `NATS_URL`.

  | Variable | Effect |
  | --- | --- |
  | `CRYSTAL_ROUTER_ADDRESS` | Overrides Crystal's mainnet router address |
  | `CRYSTAL_DISTANCE`, `CRYSTAL_MAX_LEVELS` | How far the book walk reads, in ticks from the best price and in levels per side (both default to `100`) |
  | `CRYSTAL_RPC_HTTP_URL` / `RPC_URL` | HTTP JSON-RPC endpoint (default `https://rpc.monad.xyz`); backfills need an archive endpoint serving historical state for the seed walk |
  | `CRYSTAL_RPC_WS_URL` / `RPC_WEBSOCKET_URL` | WebSocket endpoint for `monadNewHeads` (default `wss://rpc.monad.xyz`) |
  | `CLICKHOUSE_URL` | Optional log source for bounded backfills (empty opts out) |

### Output

```text
MARKET_DATA_ROOT/
  crystal/
    incremental/<market_address>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
    snapshot/<market_address>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- `<market_address>` is the lowercase hex market contract address.
- **Raw venue units:** archived sizes are quote-denominated for bids and base-denominated for asks; replay converts both to base units using the market decimals.
- **Snapshots:** resting orders listed by side, price, and queue position.
- **Schemas:** [crystal_market_event.avsc](../../../crates/market_data/schemas/crystal_market_event.avsc) and [crystal_orderbook_snapshot.avsc](../../../crates/market_data/schemas/crystal_orderbook_snapshot.avsc).
