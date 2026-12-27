# Aftermath Perps Market Data

On-chain order-by-order perpetuals feed for Aftermath Perpetuals on Sui mainnet, rebuilt from Move events in finalized checkpoints read over gRPC v2.

| | |
| --- | --- |
| **Products & IDs** | Sui perpetuals (`AFPERPS.BTCUSDCP`, `AFPERPS.ETHUSDCP`, `AFPERPS.SUIUSDCP`, etc. — `AFPERPS.<BASE><COLLATERAL>P`) |
| **Chain & finality** | Sui mainnet · `default` records **finalized** checkpoints (~225 ms Mysticeti cadence) over gRPC v2; pre-checkpoint `executed` streaming (`AftermathExecutedFeed`) is **coming soon** |
| **Book** | Full **order-by-order** book keyed by priority-encoded `u128` order IDs; three streams (`order_events`, 1-minute `orderbook_snapshots`, and `funding`); not depth-capped |
| **Trades vs. book** | **Atomic** — each `FilledMakerOrders` entry arrives as a combined `TradeOrderUpdate::AftermathPerps` with its maker order's remaining size. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. Every fill names its resting order |
| **Per-event updates** | Yes — each `PostedOrder`, `CanceledOrder`, and `FilledMakerOrders` entry becomes an archived row and normalized update (expired orders emit no log until touched by a match, where they appear as a zero-size removal). |
| **Same-event correlation** | Yes — `(checkpoint, transactionIndex)` / `transactionDigest` group one transaction and `(checkpoint, eventIndex)` groups all maker fills of one taker match (`eventSubIndex` / `fill_index` orders fills), preserved in both Avro and normalized `BlockchainAttrs`. |
| **Venue time ⇒ distinct event** | Yes on archived checkpoint `timestampNs` (different checkpoint timestamps ⇒ different checkpoints and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on checkpoint millisecond time (`timestampNs`); UTC; `supports_venue_time`: **no** |
| **Seeding & backfill** | Walks the on-chain B+ tree over Sui GraphQL by default (`AFPERPS_SEED_FROM_CHAIN=true`), falling back to archived snapshots; **backfillable** via `START_CHECKPOINT` / `END_CHECKPOINT` |
| **Simulation & trading** | Order-by-order queue model (no book lead) · [Aftermath Perps Order Entry](../order-entry/aftermath-perps.md) |
| **Units** | Base units (no `instrument-metadata.json` entry needed); raw prices and sizes are `1e9`-scaled integers |
| **Config hot-reload** | No — restart `monte-recorder-aftermath-perps` after editing `instruments` |

::: warning Watch out
- **Expired orders stay on-chain until touched:** Aftermath does not emit a cancel when an order's `expiration_timestamp_ms` passes. An expired order remains in the on-chain book (and in this feed) until a match removes it — arriving as a `FilledMakerOrders` entry with `filled_size == 0` (also used for expire-maker self-trade prevention, which cancels an account's own resting maker order instead of letting it match its incoming taker order) rather than a `CanceledOrder`, printing no trade. A top-of-book quote can therefore be an unfillable expired order.
- **Pre-checkpoint streaming is not live yet:** `SUI_FEED_MODE=executed` (`AftermathExecutedFeed` in `monte_venues::sui::chain`) currently returns `FeedError::NotYetAvailable` rather than falling back silently. Live market data and passive fill ingestion currently run on finalized Sui gRPC v2 checkpoints (~225 ms cadence); recorders never connect directly to Sui validators.
- **Funding rows omit index/mark prices today:** `UpdatedFunding` and `SettledFunding` archive cumulative funding rates and per-account settlements (periodic payments between longs and shorts that anchor a perpetual to its spot index price, while mark price serves as the liquidation reference) to the `funding` stream, while `index_price_e9` and `mark_price_e9` are currently `null`.
:::

Shared on-chain recording behavior (modes, windows, snapshots, resume): [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md). Order entry: [Aftermath Perps Order Entry](../order-entry/aftermath-perps.md).

## How the Feed Works

### Instruments

- **Native ID:** the market's Sui clearing house object ID (`ch_id`), e.g. `{"clearing_house_id": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1", "comment": "AFPERPS.BTCUSDCP"}`.
- **Instrument ID:** `AFPERPS.<BASE><COLLATERAL>P`, resolved at startup by `aftermath_perps_recorder` from Sui GraphQL (`ClearingHouse` object + `CreatedClearingHouse` event) and the Aftermath Perpetuals HTTP API (`POST /api/perpetuals/markets`).
- **Units:** quantities are in base units after decoding from raw `1e9`-scaled integers, so Aftermath Perps needs no `instrument-metadata.json` entry. Fees, PnL, and mark prices in events are signed 18-decimal values carried as a two's-complement `u256` (a negative maker fee is a rebate).
- **Market definitions:** every Avro segment header embeds the resolved `market_definition` JSON, which `HistoricalMarketDataReader` and the segment catalog use to resolve `AFPERPS.<SYMBOL>`. See [Market Definitions](../../architecture/market-definitions.md).

### Book

Events come from the `events` module of the original package `0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7`. Move event types keep the package that first defined them, so the recorder filters on this package ID regardless of which upgraded package a transaction called, and routes each event by its clearing house object ID (`ch_id`).

| Event | Effect on the book |
| --- | --- |
| `PostedOrder` | An order's remaining size rests on the book. |
| `CanceledOrder` | A resting order leaves without trading. |
| `FilledMakerOrders` | Each fill updates or removes one resting maker order at its stated remaining size and prints a trade (entries with `filled_size == 0` remove expired or self-trade-prevented orders without printing a trade). |
| `FilledTakerOrder` | None — summarizes the taker's totals across the maker fills immediately before it. |
| `UpdatedFunding`, `SettledFunding` | Archived to the separate `funding` stream (`cum_funding_rate_long_ifixed`, `cum_funding_rate_short_ifixed`, plus per-account settlement fields on `SettledFunding`; `index_price_e9` and `mark_price_e9` are currently `null`); does not mutate the book. |

Other events in the module (collateral, TWAP and stop tickets, liquidations) do not change the book and are skipped.

Book-building rules (`SourceExchange::AftermathPerps`):

- **Order IDs:** a `u128` encoding side, price, and priority:
  - ask: `price << 64 | counter`
  - bid: `(price ^ u64::MAX) << 64 | counter`
  Bit-flipping bid prices with `u64::MAX` makes higher bids produce smaller keys so the best bid sorts first in the ascending B+ tree, matching how lower asks sort first. The top bit distinguishes sides, a smaller ID has higher priority on either side, and `counter` orders two orders at the same price.
- **Scale:** prices in order IDs and sizes in events are raw integers with 9 decimals (`1e9` scale).
- **Live stream subjects:** publishes on `md.afperps.<symbol>.default` (e.g. `md.afperps.btcusdcp.default`).

### Trades and book alignment

- **Maker fills are atomic with book updates:** each non-zero `FilledMakerOrders` entry becomes a combined `TradeOrderUpdate::AftermathPerps`, so the trade and the resting maker depth it consumed arrive together in the same packet.
- **Zero-size removals print no trade:** expired-order and expire-maker self-trade-prevention removals arrive as `FilledMakerOrders` entries with `filled_size == 0` and remove the resting order without emitting a trade.
- **Order entry fills:** maker fills in live trading come from the finalized Sui `CheckpointFeed`, while taker fills come from transaction events (`FilledMakerOrders` + `FilledTakerOrder`). See [Aftermath Perps Order Entry](../order-entry/aftermath-perps.md).

### Clock and latency

- **Following vs. backfill timestamps:** Sui Move events carry no per-event clock of their own, so every event in a checkpoint takes the checkpoint's millisecond timestamp (`timestampNs`). A following recorder stamps each checkpoint on receipt as `receivedTimestampNs`; backfilled rows have no receive time and replay on `timestampNs`. All timestamps are UTC. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **No simulator venue-time mode:** because every event in a checkpoint shares the checkpoint timestamp, `supports_venue_time` is `false`.
- **Finality lag:** finalized checkpoints arrive on Sui's ~225 ms Mysticeti cadence over gRPC v2.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder resumes from its newest archived snapshot or re-seeds from chain state and continues into UTC-aligned 15-minute segments without splitting them; see [Resume](../../reference/market-data-spec/onchain-engine.md#resume).
- **Backfillable:** bounded historical ranges can be backfilled by setting both `START_CHECKPOINT` and `END_CHECKPOINT`. Keep `SUI_CHECKPOINTS_IN_FLIGHT` low (e.g. `2`) against public Sui full nodes to avoid HTTP 429 throttling.
- **Quiet-market staleness:** the recorder publishes only checkpoints that touch a market plus 1-minute book snapshots, so a live feed goes stale after **90 s** without an envelope; see [Feed Validity](../../architecture/feed-validity.md).
- **Mid-stream unseeded behavior:** a book started mid-stream without seeding misses orders posted earlier; cancels or fills of unknown orders do not mutate the book (fills still print their trade) and are reported rather than applied.

### Seeding

- **On-chain B+ tree walk by default:** with `AFPERPS_SEED_FROM_CHAIN=true` (the default), the recorder walks each market's on-chain B+ tree over Sui GraphQL (`object(address:, atCheckpoint:)`) at checkpoint `start - 1` before applying events, and writes a full `orderbook_snapshots` row every minute. Every read targets the same checkpoint so the tree cannot be torn across transactions (Sui gRPC cannot read historical dynamic fields by checkpoint). An inconsistent seed is retried up to three times before failing.
- **Snapshot fallback & empty-start guard:** if chain seeding is disabled (`AFPERPS_SEED_FROM_CHAIN=false`), the recorder recovers from the newest archived snapshot; starting with an empty book requires `ALLOW_EMPTY_BOOK_START=true`.
- **Replay:** `HistoricalMarketDataReader` resolves `AFPERPS.<SYMBOL>` from segment headers, seeds from the newest `orderbook_snapshots` row at or before the start time, and replays `order_events` from checkpoints strictly after the snapshot through the same `PerpsBook` and `normalize` functions as the live recorder.

::: details On-chain B+ Tree Layout, Consistency Checks & Zero-Size Removals
Each side of a `clearing_house::ClearingHouse` orderbook is an `ordered_map::Map<orderbook::Order>` B+ tree (package `0xf453864f39b7c6122551f665d4fe961b8625853cf89bcae55be4b3b99e848126`) keyed by `u128` order ID:

| Object | How it is reached | What it holds |
| --- | --- | --- |
| `clearing_house::ClearingHouse` | The market's object ID | `orderbook: Orderbook { id, counter, best_ask_price, best_bid_price }` as its last field |
| `ordered_map::Map<orderbook::Order>` | Dynamic object field of `orderbook.id` (`keys::AsksMapKey` / `keys::BidsMapKey`) | Side header: `size`, `root`, `first`, and tree fan-out limits |
| `ordered_map::Branch` | Dynamic field of the map, keyed by `u64` node ID | `keys: vector<u128>`, `kids: vector<u64>` |
| `ordered_map::Leaf<orderbook::Order>` | Dynamic field of the map, keyed by `u64` node ID | `keys_vals: vector<Pair { key: u128, val: Order }>`, `next: u64` |

The seed reader (`crates/market_data/src/aftermath_perps/seed.rs` on `crates/venues/src/sui/chain/objects.rs`) walks from `root` via `multiGetDynamicFields` and refuses a seed if any check fails:
- No map or node version exceeds the clearing house's version.
- Each map yields exactly `size` orders in strictly ascending order ID, within branch bounds and on the expected side.
- Leaves chain from `first` to `next == 0` in walk order.
- Best bid/ask match `best_bid_price` / `best_ask_price`, and no order ID counter exceeds `Orderbook.counter`.

Zero-size `FilledMakerOrders` removals (`filled_size == 0`, `remaining_size == 0`, no `CanceledOrder` emitted) carry `cancelation_reason` from `clearing_house::process_fill_maker` (which tests expiry before account, so count self-matches by comparing maker and taker accounts rather than reason code):

| Reason | Meaning |
| --- | --- |
| `4` | Reduce-only resting order clipped to maker's position (an order restricted to shrinking an existing position is trimmed or canceled once it would exceed that position) |
| `5` | Resting order's `expiration_timestamp_ms` has passed |
| `6` | Resting order belongs to taker's own account (not expired) |
| `7` | Maker fill restored due to bad debt |
:::

## Simulation

The simulator matches on receive time only. Checkpoint time serves as a replay clock
for backfills. Matching on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time) is
unavailable.

The [`OrderByOrder` queue model](../../concepts/simulator-fill-model/README.md#queue-model) needs no book
lead. A resting order joins behind the last named order at its price. Book updates
maintain that FIFO queue. A maker fill walks the queue up to the named order,
filling simulated orders it reaches along the way.

Each maker fill includes the remaining size. Expired orders can appear to stay ahead
until a match emits a zero-size removal. Backfills give every event in a checkpoint
the same time.

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md) and [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

### Configuration

- **Binary & code:** `aftermath_perps_recorder` (`monte-market-data-recorder`), run as `monte-recorder-aftermath-perps.service`. BCS decoding (`events.rs`), L3 book (`book.rs`), normalization (`normalize.rs`), GraphQL chain seeding (`seed.rs`), Avro encoding (`avro.rs`), funding archival (`funding.rs`), `sui_onchain::SuiVenue` (`venue.rs`), snapshot recovery (`recover.rs`), and replay (`replay.rs`) live in `crates/market_data/src/aftermath_perps/`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "aftermath-perps",
    "binary": "aftermath_perps_recorder",
    "extra_env": {
      "SUI_GRPC_URL": "https://fullnode.mainnet.sui.io:443",
      "SUI_CHECKPOINTS_IN_FLIGHT": "2"
    },
    "instruments": [
      {
        "clearing_house_id": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1",
        "comment": "AFPERPS.BTCUSDCP"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-aftermath-perps` after changing `instruments`.

- **Environment variables:**
  - Data is stored under `MARKET_DATA_ROOT/afperps`; `MARKET_DATA_ROOT` is required.

  | Variable | Effect |
  | --- | --- |
  | `SUI_GRPC_URL` | Required; Sui full node gRPC v2 endpoint (e.g. `https://fullnode.mainnet.sui.io:443`) |
  | `SUI_GRAPHQL_URL` | Sui GraphQL endpoint for market resolution and chain seeding (default `https://graphql.mainnet.sui.io/graphql`) |
  | `AFPERPS_API_URL` | Aftermath API base URL for market symbol lookup (default `https://aftermath.finance`) |
  | `AFPERPS_SEED_FROM_CHAIN` | Walk on-chain order books over GraphQL before falling back to archived snapshots (default `true`) |
  | `ALLOW_EMPTY_BOOK_START` | Set `true` to start a bounded backfill or fresh live run with an empty book when seeding is unavailable |
  | `SUI_CHECKPOINTS_IN_FLIGHT` | Concurrent `GetCheckpoint` requests during backfill (keep low, e.g. `2`, on public full nodes to avoid HTTP 429) |
  | `SUI_FEED_MODE` | `finalized` (default) for finalized gRPC v2 checkpoints, or `executed` once Aftermath releases its pre-checkpoint streaming API (paired with `AFPERPS_STREAM_URL` and optional `AFPERPS_STREAM_API_KEY`) |
  | `START_CHECKPOINT` | First checkpoint for a bounded backfill (required with `END_CHECKPOINT`); live fallback when nothing is archived |
  | `END_CHECKPOINT` | Final checkpoint for a bounded backfill; omitted runs live |
  | `SEGMENT_SECONDS` | File rotation interval in seconds (default `900`) |
  | `MARKET_DATA_ROOT` | Required; archive root (writes under `<root>/afperps/`) |
  | `MARKET_DATA_SEGMENT_SPOOL` | Required; segment spool directory, or `none` to run unregistered on purpose |
  | `MARKET_DATA_RECORDED_INSTRUMENTS` | Required; path of a JSON file (`{"instruments": [...]}`) listing clearing house object IDs |

### Output

```text
MARKET_DATA_ROOT/
  afperps/
    order_events/<clearing_house_id>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
    orderbook_snapshots/<clearing_house_id>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
    funding/<clearing_house_id>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
```

- `<clearing_house_id>` is the market's Sui clearing house object ID; `YYYY/MM/DD` is the UTC segment start date.
- **OCF metadata:** segments are immutable UTC-aligned 15-minute Avro files (`SEGMENT_SECONDS=900`) carrying `market_definition`, `last_checkpoint`, and `last_checkpoint_digest` in their file headers.
- **Schemas:** [aftermath_perps_order_event.avsc](../../../crates/market_data/schemas/aftermath_perps_order_event.avsc), [aftermath_perps_snapshot.avsc](../../../crates/market_data/schemas/aftermath_perps_snapshot.avsc), and [aftermath_perps_funding.avsc](../../../crates/market_data/schemas/aftermath_perps_funding.avsc).

::: details Avro Event, Snapshot & Funding Schema Summary
- **Order event schema (`aftermath_perps_order_event.avsc`):** stores decoded BCS Move events (`PostedOrder`, `CanceledOrder`, `FilledMakerOrders`, `FilledTakerOrder`) with checkpoint sequence, checkpoint digest, transaction digest, event index, clearing house ID, `timestampNs`, and optional `receivedTimestampNs`.
- **Snapshot schema (`aftermath_perps_snapshot.avsc`):** full order-by-order book once per minute (`bids` and `asks` keyed by `u128` order ID with account ID and remaining size) plus the last included checkpoint and digest.
- **Funding schema (`aftermath_perps_funding.avsc`):** `UpdatedFunding` and `SettledFunding` rows carrying `cum_funding_rate_long_ifixed`, `cum_funding_rate_short_ifixed`, per-account settlement fields, and nullable `index_price_e9` / `mark_price_e9`.
:::

### Inspection tools

Rebuild every market's book from recent mainnet checkpoints and check that each event reconciles:

```sh
cargo run -p monte-market-data --example aftermath_perps_book -- \
    https://fullnode.mainnet.sui.io:443 --last 2000
```

Verify chain seeding end-to-end (seed at checkpoint N, replay `--count` checkpoints, re-seed, and require identical books):

```sh
cargo run -p monte-market-data --example aftermath_perps_seed -- \
    https://fullnode.mainnet.sui.io:443 --count 300 \
    --market 0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1
```

List the event types in one checkpoint:

```sh
cargo run -p monte-venues --example sui_checkpoint_events -- "$SUI_GRPC_URL" "$CHECKPOINT"
```
