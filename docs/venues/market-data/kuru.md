# Kuru Market Data

Retired on-chain order-by-order spot feed for Kuru's first protocol on Monad (`KURU1`, archived as `KURU`), replaced by [KURU2](kuru2.md); archived segments remain replayable.

| | |
| --- | --- |
| **Products & IDs** | Retired Monad spot pairs (archived as `KURU.MONUSDC`, `KURU.XAUT0USDC`; read as `KURU1.*`) |
| **Chain & finality** | Monad mainnet (chain 143) · **retired** (no live recording; historical backfills still possible) |
| **Book** | Full **order-by-order** book; two streams (`incremental` events + 1-minute `snapshot`s) built from the same in-memory book |
| **Trades vs. book** | **Atomic** — `Trade` carries `remainingSizeRaw` for the maker order; payload `side` is the **taker's** side. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. Every fill comes from the on-chain book |
| **Per-event updates** | Yes — every `OrderCreated` / `FlipOrderCreated` / `FlippedOrderCreated`, `OrderCanceled`, and `Trade` log maps 1:1 to an archived row and normalized update. |
| **Same-event correlation** | Yes — `(blockNumber, transactionIndex)` / `transactionHash` and `logIndex` identify the same transaction/log in both Avro and normalized `BlockchainAttrs`. |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Replays on `receivedTimestampNs` when set, else block time (`timestampNs`, or `snapshotTimestampNs` for snapshots); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from archive snapshots only; missed historical ranges can still be backfilled with `kuru_recorder` |
| **Simulation & trading** | Order-by-order queue model (no book lead) · **Refused for live trading** (runtime configs reject `Kuru1` and `Kuru`); archived data replays for research/backtesting |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — `kuru_recorder` re-reads market views whenever `MARKET_DATA_RECORDED_INSTRUMENTS` changes |

::: warning Watch out
- **Retired — archived data only:** nothing trades Kuru v1, its recorder no longer follows the chain, and [KURU2](kuru2.md) replaced it on the same markets. Runtime configs refuse `Kuru1` and `Kuru`; write all new code against KURU2.
- **Trade `side` is the taker's, not the maker's:** never use `Trade.side` to reduce the book — look up the resting maker order by `orderId`, keep its side and price, and update its remaining size from `remainingSizeRaw`.
- **Archived venue name is `KURU`, read as `KURU1`:** persisted segments keep `KURU` in metadata (see `RENAMED_VENUES` in `crates/core/src/lib.rs`), while readers normalize it to `KURU1`.
:::

Shared on-chain recording behavior (windows, snapshots, OCF metadata): [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## How the Feed Works

### Instruments

- **Native ID:** the market's OrderBook contract address (`{"market_address": "0x...", "comment": "KURU.MONUSDC"}`).
- **Instrument ID:** `<BASE><QUOTE>` using KURU2's naming rule in `crates/venues/src/kuru/definition.rs` — base token symbol, quote token symbol, with the zero base token named `MON` (`KURU.MONUSDC`, `KURU.XAUT0USDC`). Readers accept `KURU` and expose those names as `KURU1.MONUSDC` and `KURU1.XAUT0USDC`.
- **Market definitions:** replay reads the name from each segment's `market_definition` header, or — for the five markets recorded before the header existed — from the market directory's `legacy-market.json` sidecar; see [Market Definitions](../../architecture/market-definitions.md#older-segments-sidecars).
- **Units:** quantities are in base units, so Kuru needs no `instrument-metadata.json` entry.
- **Trading disabled:** runtime configs refuse venue types `Kuru1` and `Kuru`.

### Book

Incremental files contain three row types in chain order (`block_number`, `transaction_index`, `log_index`), which governs both the book and the feed:

- **`OrderCreated`:** insert or replace the order keyed by `(market_address, order_id)`, then update its level. Flip orders (`FlipOrderCreated`, `FlippedOrderCreated`) — resting limit orders that automatically post a paired order on the opposite side at `flippedPrice` once filled — are normalized into `OrderCreated` rows: the resting order is stored in `orderId`, `owner`, `size`, `price`, and `isBuy`, while the paired flip is kept in `flippedId`, `flippedPriceRaw`, and `flippedPrice`, and `sourceEventType` preserves the original contract event name.
- **`OrderCanceled`:** remove the order and update or remove its level. Batch cancels (`OrdersCanceled`) are not archived because they duplicate the per-order `OrderCanceled` events.
- **`Trade`:** update the maker order's remaining size or remove it when zero.

Book-maintenance and consumer rules:

- **Stale-order cleanup:** before applying a trade or order creation, remove resting orders that conflict with its price (`bids >= ask`, `asks <= bid`) using strict comparisons; see [Removal of stale orders and levels](../../architecture/market-update-types.md#removal-of-stale-orders-and-levels).
- **Unknown orders:** a trade or cancel naming an order not on the book was still archived, with the recorder logging it as an anomaly.
- **Consumer contract:** rebuild the book by applying `incremental` rows in chain order (`OrderCreated` → insert/replace, `Trade` → maker size update/removal, `OrderCanceled` → removal), or start faster from the latest snapshot at or before the target time and apply incremental rows after that snapshot's last event position. Both streams come from the same in-memory book, so they agree at every snapshot boundary.

### Trades and book alignment

- **Maker size comes from `Trade`:** each `Trade` row names the resting maker `orderId` and its `remainingSizeRaw`. Find the maker order, keep its resting side and price, and set its remaining size from `remainingSizeRaw` (removing it at zero).
- **Taker side only:** `Trade.side` reflects the taker's side (`isBuy`), not the resting maker's; do not use it to look up or reduce the book.

### Clock and latency

- **Replay timestamps:** rows replay on `receivedTimestampNs` where set, otherwise on block time: `timestampNs` (whole seconds), or `snapshotTimestampNs` for snapshots. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).

## Gaps and Validity

- **No new live data:** the archive ends where the recorder stopped when Kuru v1 was retired.
- **Historical backfill:** a missed historical range can still be backfilled from the chain with `kuru_recorder`; see the Kuru row of the [backfill venue summary](../../operations/data-backfill/README.md#venue-summary) and the [fixture example](../../operations/data-backfill/fixtures.md#kuru-fixture-example-retired-venue).

### Seeding

- **Archive only:** `kuru_recorder` seeds from archived snapshots only; see [Resume](../../reference/market-data-spec/onchain-engine.md#resume).

## Simulation

The simulator matches on receive time only. Block time serves as a replay clock for
backfills. Matching on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time) is
unavailable.

The [`OrderByOrder` queue model](../../concepts/simulator-fill-model/README.md#queue-model) needs no book
lead. A resting order joins behind the last named order at its price. Book updates
maintain that FIFO queue. A maker fill walks the queue up to the named order,
filling simulated orders it reaches along the way.

Historical `Trade` logs supply the maker’s remaining size. Archived data can still
drive simulated fills even though live trading is retired.

## Recording and Development

Shared on-chain recorder settings: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md).

### Configuration

- **Binary & code:** `kuru_recorder` (`monte-market-data-recorder`) still runs historical backfills (`backfill.py --exchange kuru`). The parsers, venue adapter, and fixtures remain so archived segments replay; write new code against [KURU2](kuru2.md). Persisted names keep `KURU` (see `RENAMED_VENUES` in `crates/core/src/lib.rs`).
- **`production-services.json` / `MARKET_DATA_RECORDED_INSTRUMENTS` format (for backfills):**

  ```json
  {
    "name": "kuru",
    "binary": "kuru_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "market_address": "0x...",
        "comment": "KURU.MONUSDC"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder. Like the other on-chain recorders, `kuru_recorder` reads no checked-in config; pass the `{"instruments": [...]}` file via `MARKET_DATA_RECORDED_INSTRUMENTS`. It re-reads the markets' on-chain views whenever that file changes, so markets can be added or removed without a restart.

### Output

```text
MARKET_DATA_ROOT/
  kuru/
    incremental/<market_address>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
    snapshot/<market_address>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- `<market_address>` is lowercase hex with a `0x` prefix; `YYYY/MM/DD` is the segment start in UTC.
- **Per-file constants are not on rows:** `schema`, `marketSymbol`, `marketAddress`, and `source` come from the path and the [OCF metadata](../../reference/market-data-spec/onchain-engine.md#ocf-metadata) (`exchange` is `KURU`).
- **Schemas:** [kuru_market_event.avsc](../../../crates/market_data/schemas/kuru_market_event.avsc) and [kuru_orderbook_snapshot.avsc](../../../crates/market_data/schemas/kuru_orderbook_snapshot.avsc).

::: details Incremental Event Schema (`kuru_market_event.avsc`)
Each row has one `eventType`, common block and log fields, and one payload.

**Common Fields**

| Field | Type | Notes |
| --- | --- | --- |
| `eventType` | Avro enum | `OrderCreated=1`, `OrderCanceled=2`, `Trade=3`. |
| `sourceEventType` | Avro enum | The original contract event: `OrderCreated`, `FlipOrderCreated`, `FlippedOrderCreated`, `OrderCanceled`, or `Trade`. |
| `blockNumber` | `long` | Block number. |
| `transactionIndex` | `long` | Transaction index within the block. |
| `logIndex` | `long` | Log index within the block, across all transactions, not within the transaction. |
| `timestampNs` | `long` | Unix epoch nanoseconds, UTC. |
| `transactionHash` | `fixed(32)` | 32-byte transaction hash. |
| `payload` | Avro union | `OrderCreatedPayload`, `OrderCanceledPayload`, or `TradePayload`. |

**Enum Encoding**

Enums reserve zero so binary indexes match the numeric codes (`Reserved0` never appears in a valid row):

- `EventType`: `Reserved0 = 0`, `OrderCreated = 1`, `OrderCanceled = 2`, `Trade = 3`.
- `Side`: `Reserved0 = 0`, `Buy = 1`, `Sell = 2`.

**`OrderCreated` Payload**

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Order id. |
| `owner` | `fixed(20)` | 20-byte owner address. |
| `side` | Avro enum | `Buy=1`, `Sell=2`. |
| `priceRaw` | `long` | Raw uint32 price. |
| `price` | decimal(scale=6) | Display price, formatted with `pricePrecision`. |
| `sizeRaw` | fixed decimal | Raw uint96 size. |
| `size` | decimal(scale=6) | Display size, formatted with `sizePrecision`. |
| `flippedId` | `long` | Paired flip order id; zero for a regular `OrderCreated`. |
| `flippedPriceRaw` | `long` | Raw paired flip price; zero for a regular `OrderCreated`. |
| `flippedPrice` | decimal(scale=6) | Display paired flip price; zero for a regular `OrderCreated`. |

**`OrderCanceled` Payload**

`orderId`, `owner`, `side`, `priceRaw`, `price`, `sizeRaw`, and `size`, without the flip-pair fields.

**`Trade` Payload**

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Maker order id. |
| `side` | Avro enum | Taker side, from the source `isBuy`. Not the resting maker side: do not use it to reduce the book. |
| `maker` | `fixed(20)` | 20-byte maker address. |
| `taker` | `fixed(20)` | 20-byte taker address. |
| `priceRaw` | fixed decimal | Raw uint256 trade price. |
| `price` | decimal(scale=6) | Display price, from 18-decimal formatting. |
| `filledSizeRaw` | fixed decimal | Raw uint96 filled size. |
| `filledSize` | decimal(scale=6) | Display filled size. |
| `remainingSizeRaw` | fixed decimal | Raw uint96 remaining maker size. |
| `remainingSize` | decimal(scale=6) | Display remaining size. |
| `notional` | decimal(scale=6) | Display notional. |

The source event's `origin` is not archived.

**Numeric Representation**

No numeric value is a JSON string.

| Value | Avro type |
| --- | --- |
| `orderId` | `long` |
| Raw uint32 | `long` |
| Raw uint96 | decimal, `scale=0`, `fixed(13)` |
| Raw uint256 | decimal, `scale=0`, `fixed(33)` |
| Display values | decimal, `scale=6` |
:::

::: details Snapshot Schema (`kuru_orderbook_snapshot.avsc`)
The full order-by-order book once per minute.

| Field | Type | Notes |
| --- | --- | --- |
| `snapshotTimestampNs` | `long` | The minute boundary, Unix epoch nanoseconds. |
| `receivedTimestampNs` | `["null","long"]` | When the recorder received the last block in the book. See [Snapshots](../../reference/market-data-spec/onchain-engine.md#snapshots). |
| `snapshotBlockNumber` | `["null","long"]` | Block the snapshot is valid as of. Null in files written before the field existed. |
| `lastBlockNumber` | `["null","long"]` | Last included block. |
| `lastTransactionHash` | `["null", fixed(32)]` | Last included transaction hash. |
| `lastLogIndex` | `["null","long"]` | Last included log index. |
| `bids` | `array<BookOrder>` | Bid orders by descending `priceRaw`, then ascending `orderId`. |
| `asks` | `array<BookOrder>` | Ask orders by ascending `priceRaw`, then ascending `orderId`. |

Each `BookOrder` has `orderId` (`long`), `owner` (`fixed(20)`), `priceRaw` (raw uint32 `long`), `price` (decimal, scale 6), `sizeRaw` (raw uint96 resting size), and `size` (decimal, scale 6).
:::
