# Phoenix Eternal (`PHOENIX`)

Phoenix Eternal is an on-chain perpetual futures exchange on Solana.
`phoenix_recorder` records live from the public API's WebSocket, and
`phoenix_backfill` backfills history from the flat `history/v1/` Parquet
contract (`markets.json`, `corrections.json`, `manifests/daily/{YYYY-MM-DD}.json`,
`manifests/book/{YYYY-MM-DD}.json`, `trades`, and `l2_book`). Both write the
same segments, schema, and `market_definition` header.

## Instruments

Every Phoenix Eternal market is a USD(C)-settled perpetual future named
`PHOENIX.<BASE><QUOTE>P` (ASCII letters and digits only, uppercased), e.g.
`SOL` → `PHOENIX.SOLUSDCP`, `BRK.B` → `PHOENIX.BRKBUSDCP`.

Quantities are always in base units (`BASE_UNIT_VENUES`), including markets
with multi-unit lots (`quantity_step >= 1`). The backfill resolves market
definitions from `history/v1/markets.json` by lifecycle overlap with the
requested window (or by explicit `asset_id` for relisted symbols); the
recorder resolves them from `GET /v1/view/exchange` (`tickSize`,
`baseLotsDecimals`, USDC with 6 quote-lot decimals), deriving the same
`price_tick` and `quantity_step` the catalog publishes. Either way the
definition is written into every segment's Avro `market_definition` header.

## Book and Trades

- **Book (`l2_book`):** Top-50 unified (FIFO + Spline) end-of-slot L2 book
  images (`l2_book/{asset_id}/{YYYY-MM-DD}/l2_book-{asset_id}-{YYYY-MM-DD}-{HH}.parquet`).
  When a window opens after midnight before the first image of the day,
  `phoenix_backfill` seeds `last_book` from the previous day's latest image for
  the same `asset_id` (and warns via `missing_opening_books` if none exists).
  During covered quiet stretches, it carries forward the last book image
  (including empty books) on UTC minute boundaries through the earlier of
  `WRITE_END_NS` and the listing's verified close time so segment coverage and
  `LevelArchive` seeding remain contiguous without extending past a delisted
  market's lifetime.
- **Trades (`trades`):** Per-fill taker sweeps
  (`trades/{YYYY-MM-DD}/trades-{YYYY-MM-DD}.parquet`) with aggressor `side`,
  `price`, `size`, `liquidity_source` (`fifo` or `spline`),
  `trade_sequence_number`, and `is_liquidation`. Multi-level spline sweeps
  report an average execution `price` that can fall between ticks.
- **Engine book:** the Engine keeps every level it receives
  (`caps_book_depth` is off) and does not subtract trades from the book. Trades
  arrive first, but subtracting them made the best price worse on 12 of 15
  markets; see
  [Per-Venue Decisions](../../analysis/leading-trades.md#per-venue-decisions).
- **[RPI trades](../../checklists/new-market-data-source.md#rpi-trades):** none in the
  venue's API docs on 2026-12-27.
- **Causal Ordering & Clock:** Trades are ordered by
  `(slot, slot_index, instruction_index, event_index)` and end-of-slot book
  images sit at `(slot, u32::MAX, u32::MAX, u32::MAX)`, strictly after slot
  `N`'s fills and before slot `N+1`'s fills. The backfill preserves the
  whole-second block time in `timestampNs` and interpolates `receivedTimestampNs`.

## Simulation Notes

- **Replay clock.** `phoenix_backfill` builds a common Solana `SlotTimeline`
  from the day's all-market `trades` file and places each slot in second `T`
  proportionally between the last slot traded before `T` and the first traded
  after `T`. Trades and the end-of-slot book image in the same slot share one
  `receivedTimestampNs` across all markets and separate backfill runs, and
  later slots always receive later timestamps. Treat sub-second timing as an
  estimate.
- **Fees.** `strategy_simulation` models venue fees through `fees_bps` (0.45 bps
  maker and 3.15 bps taker in the Phoenix fixture). It omits
  [Solana L1 fees](https://solana.com/docs/core/fees). Budget
  `5,000 + priority_fee_lamports` lamports per coalesced place batch, cancel
  batch, or IOC submission. Frequent requoting can make this a material cost.
- **Passive fills.** In `history/v1/`, an end-of-slot L2 snapshot can cross
  a resting Quoter order and trigger a simulated fill without a trade print.
  Cross-check passive results against print-only fills or live tests.

Replay seeds the opening book only from the same `asset_id`. Simulation
reads the lot grid from segments in the requested interval and rejects
intervals with conflicting market definitions. Split such runs at the
relisting. Before publishing staged Phoenix backfills, the CLI checks
each destination partition for overlapping segment windows.

## Live Recorder

::: warning Watch out
- Live `l2Book` and history `l2_book` differ: live is the unified book the
  API serves every 500 ms (only when it changed), not a top-50 end-of-slot
  image, and its `timestamp` is the API server's broadcast time in whole
  seconds, not the slot time. The default `l2Book` subscription the recorder
  uses also drops levels outside the market's execution price band, so deep
  levels in history are absent live.
- Live `trades` are one taker summary per matched order (size `baseAmount`,
  average price `quoteAmount / baseAmount`), not per-fill rows, so
  `liquiditySource`, `isLiquidation`, `instructionIndex`, and `eventIndex`
  are null and `tradeId` is the `tradeSequenceNumber`.
:::

- **Subscriptions:** per market, `{"type": "subscribe", "subscription":
  {"channel": "l2Book", "coin": "SOL"}}` and `{"channel": "trades",
  "marketSymbol": "SOL"}`. Each `l2Book` frame is archived as a `Snapshot`
  (with `slot` and `slotIndex`); each trade as a `Trade` with aggressor side
  `bid` → `Buy`, `ask` → `Sell`, `sourceSequence = tradeSequenceNumber`, and
  `timestampNs` the Solana block time (s → ns).
- **Quiet markets:** because the server skips unchanged books, the recorder
  re-archives a market's last book (empty books included) as a `Snapshot`
  once 60 s pass without one, with `timestampNs = receivedTimestampNs`, so
  replay reports no venue time for it.
- **Gaps:** the feed has no sequence numbers. The recorder exits with an
  error when the socket closes, errors, or is silent for 60 s (it pings every
  20 s), when connecting or a subscribe send takes over 10 s, when a pending
  `(symbol, channel)` subscription receives no acknowledgement or data within
  30 s (acknowledged quiet markets are never timed out), when a
  `subscriptionStatus` frame for a recorded market is anything but
  `subscribed`, or when a hot reload changes a running market's `asset_id`,
  `market_pubkey`, `price_tick`, or `quantity_step` (a relisting). It
  finalizes open segments, as it does on SIGINT and SIGTERM, so the
  supervisor's restart shows as a gap in segment names.
- **Subscription cap:** the server allows 128 subscriptions per socket, and
  each market takes two, so one recorder records at most 64 markets.
- **Environment:** `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL` (required),
  `MARKET_DATA_RECORDED_INSTRUMENTS` (required), `PHOENIX_REST_URL` (or
  its alias `PHOENIX_API_URL`, read when `PHOENIX_REST_URL` is unset; default
  `https://perp-api.phoenix.trade`), `PHOENIX_WS_URL` (default
  `wss://perp-api.phoenix.trade/v1/ws`), `SEGMENT_SECONDS` (900),
  `AVRO_CODEC` (`zstandard`), `INITIAL_LOOKBACK_SECONDS` (5, drops older
  trades), `RUN_SECONDS`, and `MARKET_DATA_NATS_URL` for the live stream
  (`md.phoenix.solusdcp.>` for `PHOENIX.SOLUSDCP`).

```sh
MARKET_DATA_ROOT=/data/market_data/fal \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/path/to/phoenix_instruments.json \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin recorder -- phoenix
```

## Recording and Development

### Configuration

`production-services.json` recorder entry. An entry may pin `asset_id`, a `u32`.
Added symbols hot-reload within 60 s by default; restart the recorder to remove
one.

```json
{ "name": "phoenix", "binary": "phoenix_recorder", "instruments": [{ "symbol": "SOL" }] }
```

The recorder's environment variables are under [Live Recorder](#live-recorder).

### Recorded Instruments File

```json
{
  "instruments": [
    { "symbol": "SOL" },
    { "symbol": "SNDK", "asset_id": 65548 }
  ]
}
```

### Backfill from S3 / CDN or Local Export

```sh
MARKET_DATA_ROOT=/data/market_data/fal \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/path/to/phoenix_instruments.json \
PHOENIX_HISTORY_BASE_URL=https://<history-origin>/history/v1 \
WRITE_START_NS=1797465600000000000 \
WRITE_END_NS=1797552000000000000 \
cargo run -p monte-market-data-backfill --bin phoenix_backfill
```

Or run via `scripts/market_data/backfill.py --exchange phoenix`. Set
`PHOENIX_HISTORY_LOCAL_DIR` instead of `PHOENIX_HISTORY_BASE_URL` for local
`--output-dir` dry runs, and `PHOENIX_HISTORY_CACHE_DIR` to cache immutable
SHA-256-verified Parquet objects on disk.

By default, `phoenix_backfill` warns on stderr and continues if a daily book
manifest has `closing_snapshot_verified=false` or any `drift_warnings`.
Set `PHOENIX_REQUIRE_VERIFIED_BOOK=true` to fail on either condition (including
on the previous day when its closing image is needed to seed an opening
window). The old `PHOENIX_ALLOW_UNVERIFIED_BOOK` setting is ignored. Schema,
SHA-256, byte count, and row count checks remain mandatory.

The Python backfill command checks the resolved listings and verification
policy before resuming a staged window. Choose a fresh `--staging-root` if
either changes or if the staged files predate this check.

Backfill retries are idempotent: each backfill segment records its run window
in the Avro header. Re-running a completed window is a no-op, and retrying an
interrupted window preserves finished segments while rebuilding only the
unfinished segment atomically via rename. Overlapping segments from a different
run window are refused rather than overwritten.

### Segment Layout

- Path: `phoenix/events/<SYMBOL>/YYYY/MM/DD/<start_ns>_<end_ns>.avro`
- Window: 15 minutes (`SEGMENT_SECONDS=900`), `AVRO_CODEC` defaulting to `zstandard`.
- Schema: `crates/market_data/schemas/phoenix_market_event.avsc` (`LevelArchive` / `DirectPriceSize`).
