# Based (Atlas) Market Data

Live-only diff-depth and trade feed for **Based** on **Atlas** (LayerZero's Zero chain), served through Based's Binance USD-M Futures compatible API (`https://api.based.trade`, `wss://api.based.trade`).

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`BASED.BTCUSDTP`, live) and spot (`BASED.BTCUSDT`, wired for when enabled), addressed by `{"category": "perp" \| "spot", "symbol": "BTCUSDT"}` |
| **Book** | Diff-depth stream `<symbol>@depth@0ms` seeded from REST `GET /fapi/v1/depth?limit=500` (optional `BASED_BOOK_STREAM=partial`); capped at `max_book_depth_bps` |
| **Trades vs. book** | Trades usually first (91% of 738 matched trades); the Engine does not subtract them (`trades_lead_the_book: false`). [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): unknown. The venue's docs do not mention them, and the few live trades seen on 2026-12-27 were `X: MARKET`. The recorder archives other types, but they do not reach consumers |
| **Per-event updates** | **Event-driven (not fixed-interval conflated)** — default `<symbol>@depth@0ms` streams Atlas book diffs as they arrive with chained `pu` → `u` IDs (`U = 2p + 1`, `u = 2q`, `pu = 2p`), and `<symbol>@trade` emits one row per print (whether each `0ms` frame is strictly 1:1 with a matching-engine event vs. batched per block is unmeasured). |
| **Same-event correlation** | **No** — book diffs archive `sourceSequence` (`u`), `firstUpdateId` (`U`), and `prevUpdateId` (`pu`), while trade rows carry `tradeId` (`t`) and leave book sequence fields `null`; no shared sequence or order ID links trades to each other or to book updates. |
| **Venue time ⇒ distinct event** | **Unmeasured (assume No)** — both `@depth@0ms` and `@trade` carry millisecond matching-engine time `T` (`timestampNs`) and publish time `E` (`eventTimestampNs`), but clock alignment between the two streams has not been measured. |
| **Clock** | Replay on receive time (`receivedTimestampNs`); `T` preserved in `timestampNs` and `E` in `eventTimestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | 1-minute full book images archived & published (`feed_waits_for_a_snapshot: true`); empty-snapshot unseed marker on sequence gaps; **live-only** (no backfill) |
| **Simulation & trading** | [Level queue](../../concepts/simulator-fill-model/level-venue-measurements.md#based) (provisional, no book lead) · [Based (Atlas) Order Entry](../order-entry/based.md) *(perps live; spot wired)* |
| **Units** | Base units (`BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s. Restart to remove markets |

::: warning Watch out
- **Spot endpoints not yet live:** spot config, naming, and `/api/v3/*` paths are wired ahead of Based enabling spot markets.
- **Live-only:** a stopped recorder leaves a permanent gap.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "perp" | "spot", "symbol": "BTCUSDT"}` matching `GET /fapi/v1/exchangeInfo` (uppercase ASCII letters and digits).
- **Instrument ID:** perpetuals append `P` (`BASED.BTCUSDTP`, `BASED.ETHUSDTP`, `BASED.ZROUSDTP`); spot omits `P` (`BASED.BTCUSDT`). Naming is pinned in `crates/venues/src/based/mod.rs`.
- **Market definitions:** each segment header embeds `market_definition` with `category`, `symbol`, `instrument`, `base`, `quote`, `tick_size`, `step_size`, `min_qty`, `min_notional`, and Atlas metadata (`atlas_symbol`, `atlas_market_id`). Size rules support both fractional steps and `step_size > 1` (e.g. `100`). See [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Diff-depth (default):** subscribes to `<symbol>@depth@0ms` and seeds via `GET /fapi/v1/depth?symbol=<symbol>&limit=500` (Atlas snapshots hold up to 500 levels per side). Based follows Binance's diff-book sequencing (`U` = first update ID in the diff, `u` = final update ID, `pu` = previous diff's `u`; see [Binance diff-stream sequencing](binance.md#output)), doubling Atlas's update IDs (`lastUpdateId = 2p + 1`, `U = 2p + 1`, `u = 2q`, `pu = 2p`) and bridging with `Binance::book_sync::BookSync` (`DepthSequencing::Usdm` for perps, `Spot` for spot).
- **Partial-depth (optional):** `BASED_BOOK_STREAM=partial` subscribes to `<symbol>@depth<levels>@<interval>` (default `20` levels, `0ms`).
- **Minute images & seeding:** every minute while in sync, the recorder archives and publishes a full `Snapshot` from its `LocalBook`, so consumers wait for a snapshot (`feed_waits_for_a_snapshot: true`).

### Trades and book alignment

- **Trades:** subscribes to `<symbol>@trade`. `m` (`buyerIsMaker`) maps to aggressor side (`m == true` → `Sell` because the buyer was the passive resting bid hit by an aggressive seller; `m == false` → `Buy`), and `X` (`MARKET`) is preserved in `tradeType` (non-`MARKET` rows are filtered consistently on live and replay).
- **Trades leading the book:** trades came first on 91% of 738 matched trades in the Tokyo recordings of 2026-12-23 and 2026-12-26, and nearly all the rest followed the book by under 5 ms. `trades_lead_the_book` stays `false` while the sample is this small; see the [December 2026 recheck](../../analysis/leading-trades.md#december-2026-recheck).

### Clock and latency

- **Replay clock:** recorder receive time (`receivedTimestampNs`). `timestampNs` stores Atlas's matching-engine time `T` (falling back to `E` or receive time); `eventTimestampNs` stores Based API's publish time `E`.
- Simulation supports venue time (`ConstantVenue`). Clock alignment between trades and book updates remains unverified.

## Gaps and Validity

- **Sequence gaps:** on any diff-depth gap (`pu != previous u`), the recorder clears its `LocalBook`, emits an empty `Snapshot` unseed marker so live and replay consumers hold the feed invalid, and fetches a fresh REST snapshot with exponential backoff.
- **Disconnects & upstream errors:** Based sends an error frame (`code: -1001`) and closes (`1013`) if its upstream Atlas stream drops; any WS error frame (including top-level `code` error replies), Close frame, or 60 s silence exits the recorder with an error so `systemd` restarts it.
- **Feed validity:** see [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

Partial depth supplies images. The first incremental update switches the model to
changes. The lead is provisional because the fixtures contain no trades to check
ordering.

## Recording and Development

```json
{
  "name": "based-perp",
  "binary": "based_recorder",
  "extra_env": { "BASED_CATEGORY": "perp" },
  "instruments": [
    { "category": "perp", "symbol": "BTCUSDT" },
    { "category": "perp", "symbol": "ETHUSDT" }
  ]
}
```

- **Binary:** `based_recorder` (`crates/market_data/src/based/mod.rs`), hot-reloads `MARKET_DATA_RECORDED_INSTRUMENTS` and supports busy-polling / CPU pinning.
- **Env vars:** `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS` (required); optional `BASED_NETWORK` (`mainnet` default / `testnet`), `BASED_CATEGORY` (`perp` / `spot`), `BASED_BOOK_STREAM` (`diff` default / `partial`), `BASED_DEPTH_INTERVAL` (`0ms` default), `BASED_DEPTH_SNAPSHOT_LIMIT` (`500` default), `BASED_REST_URL` / `BASED_PERP_REST_URL` / `BASED_SPOT_REST_URL`, `BASED_WS_URL` / `BASED_PERP_WS_URL` / `BASED_SPOT_WS_URL`.
- **Output layout:** `<market_data_root>/based/<perp|spot>/events/<SYMBOL>/<YYYY>/<MM>/<DD>/<start_ns>_<end_ns>.avro`, schema `crates/market_data/schemas/based_market_event.avsc`.
- **Replay:** shared level archive (`crates/market_data/src/replay/based.rs`).
- **Live fixture:** `tests/fixtures/market_data/based/perp/events/BTCUSDT/2026/12/10/1796889156078372000_1796889336406787000.avro` (3-minute live `BASED.BTCUSDTP` recording, 284 book rows, 0 crossed/locked books), pinned by `tests/test_based_signal_sampling.py`.
