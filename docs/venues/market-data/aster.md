# Aster Market Data

Level-book and per-fill trade feed for Aster USD-M perpetual futures.

| | |
| --- | --- |
| **Products & IDs** | USD-M perpetuals (`ASTER.BTCUSDTP`) |
| **Book** | Incremental level diffs (`<symbol>@depth@100ms`, absolute quantities) seeded from a 1,000-level REST snapshot (`/fapi/v3/depth`) + 1-minute full book images. The Engine retains all published depth by default |
| **Trades vs. book** | **No local cleaning** — trades came first on 96–100% of matched trades by market, but subtracting them made the book worse on 7 of 10 markets, so the Engine applies only depth updates. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27, and every live trade was `X: MARKET`. The recorder [drops other types](#trades-and-book-alignment), so check again if Aster adds RPI |
| **Per-event updates** | **No** for book (`@depth@100ms` conflates changes over 100 ms intervals into `[U, u]` batches); **Yes** for trades (`@trade` emits one row per fill with consecutive trade ID `t` and execution type `X`) |
| **Same-event correlation** | **Book only** — wire diffs chain via `pu == previous u`. Archived depth rows can skip IDs when a diff produces no visible change. Trade IDs (`t`) are independent. |
| **Venue time ⇒ distinct event** | **No** — both `@depth@100ms` and `@trade` carry millisecond transaction time `T` that repeats across matching-engine batches and can regress across streams; synthetic minute images use `receivedTimestampNs` |
| **Clock** | Replay on `receivedTimestampNs`; venue `T` (`timestampNs`) and `E` (`eventTimestampNs`) preserved (`supports_venue_time`: **no**, simulator disabled) |
| **Seeding & backfill** | Seeds from 1-minute book images (live ≤ 60 s, replay ≤ 15 min lookback); historical backfill available via [CryptoHFTData](cryptohftdata.md) into a separate archive (e.g. colo `chft`, no automatic fallback) |
| **Simulation & trading** | Signals only — no simulator queue model (`QueueModel` is `None`) and no order entry |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — changing `MARKET_DATA_RECORDED_INSTRUMENTS` requires a recorder restart |
| **Tardis support** | No |

::: warning Watch out
- **Per-fill `@trade` is undocumented in the futures V3 markdown spec:** Aster's futures V3 documentation lists `<symbol>@aggTrade` and `GET /fapi/v3/trades` (while `<symbol>@trade` is documented under spot). Live observation across 1 hour and 8 perpetuals confirmed `<symbol>@trade` emits unbroken per-fill prints (`9,721` fills, `0` ID gaps, `100%` reconciliation with all `6,543` `@aggTrade` `[f..l]` ranges, `X: "MARKET"`) with `142 ms` lower publish latency (`E - T` p50 `38 ms` vs `180 ms` for `@aggTrade`).
- **Trades arrive before the book shows them:** a trade usually reaches us up to 150 ms before the `@depth@100ms` update that includes it. The Engine does not subtract trades in between, because that made its book worse on most markets (see [Trades and book alignment](#trades-and-book-alignment)).
- **1,000-level snapshot depth ceiling:** REST `/fapi/v3/depth?limit=1000` bounds initial completeness to 1,000 levels per side. For each side that reached the limit, the recorder checks sequencing but excludes changes beyond the snapshot edge from live depth, archives and minute images. If either side runs out of known levels, the recorder emits an empty `Snapshot` and reseeds.
- **Separate historical archive:** a stopped live recorder leaves a gap in its live archive. Historical Aster USD-M perpetual data (from Sept 29, 2025) can be imported into a separate archive via [CryptoHFTData](cryptohftdata.md), but it uses `@depth@0ms` recorded in Europe and is never mixed with live recordings.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"symbol": "BTCUSDT"}` (uppercase native Aster USD-M perpetual symbol).
- **Instrument ID:** `ASTER.<symbol>P` (for example, `BTCUSDT` → `ASTER.BTCUSDTP`, `ETHUSDT` → `ASTER.ETHUSDTP`, `QQQUSDT` → `ASTER.QQQUSDTP`), defined in `crates/venues/src/aster.rs`. The trailing `P` matches Monte's perpetual convention.
- **Validation:** at startup, the recorder queries `GET /fapi/v3/exchangeInfo` and refuses any symbol that is missing, duplicated, not `status == "TRADING"`, not `contractType == "PERPETUAL"`, not linear (`marginAsset == quoteAsset`), whose `baseAsset`/`quoteAsset` is empty or does not concatenate to `symbol`, or whose `PRICE_FILTER.tickSize` or `LOT_SIZE.stepSize` is not strictly positive.
- **Market definitions:** every segment header embeds `market_definition` containing `instrument`, `symbol`, `base`, `quote`, `tick_size`, and `qty_step`. Quantities are already in base units (`BASE_UNIT_VENUES`), with no contract multiplier.

### Book

- **Stream & snapshot:** one combined WebSocket connection (`wss://fstream.asterdex.com/stream?streams=<sym>@depth@100ms/<sym>@trade/...`, up to 100 markets / 200 streams per process) paired with `GET https://fapi.asterdex.com/fapi/v3/depth?symbol=<SYM>&limit=1000` (REST weight 20; 2,400 weight/min budget).
- **Synchronization:** incoming diffs are buffered until a REST snapshot bridges the buffer under USD-M rules (`U <= lastUpdateId <= u`, dropping `u < lastUpdateId`). Once linked, every subsequent diff must satisfy `pu == previous u`.
- **Emission & filtering:** quantities are absolute (`0` removes the level). Changes within a diff are applied sequentially to the local book so duplicate prices in one diff cannot leave stale levels; unchanged levels and deletions of absent levels are filtered out. The initial full book is emitted as a `Snapshot` on the first depth receipt after the chain is linked, and subsequent non-empty diffs emit `L2Update` rows.
- The recorder retains changes within the known range of each truncated snapshot side. The Engine keeps that depth by default because a resting level can move closer to the midpoint without receiving a new update. Trimming it could leave a valid live feed missing a level that replay restores from a minute image.
- **Minute images:** while in sync, the recorder writes a full `Snapshot` image every minute so replay can seed close to any start time (`SequencedSource::single("aster", "ASTER")`). The archive records image creation time. On the live stream, only these periodic images carry the `RecorderBookSnapshot` source event type. They use the last applied depth receipt so an image cannot refresh stale prices. A consumer with a valid book skips these images during normal operation. Initial seeds, recovery snapshots and empty invalidation markers use `BookSnapshot`.

### Trades and book alignment

- **Per-fill trades (`<symbol>@trade`):** each message carries consecutive per-symbol trade ID `t`, price `p`, quantity `q`, execution type `X` (archived as `tradeType`), transaction time `T`, publish time `E`, and `m` (buyer is maker → `Sell` aggressor when `true`, `Buy` when `false`). We subscribe to `@trade` rather than `@aggTrade` to preserve per-fill granularity (21.3% of `@aggTrade` messages compress multiple fills), unbroken trade IDs, execution type `X`, and ~142 ms lower publish latency.
- **Filtering & deduplication:** non-book execution types (`X` other than `"MARKET"`, checked via `level_events::is_book_trade_type`) and duplicate/stale trade IDs (`t <= last`) are dropped. Forward ID jumps (`t > last + 1`) are logged and preserved. Dropped execution types still count toward `last`, so they do not cause a false jump. The recorder archives and publishes valid trades during startup and book recovery. Trade IDs remain deduplicated across book resets. Only a nonempty snapshot can seed the book.
- **Trade vs. book timing:** in the Tokyo recordings of 2026-12-23 and 2026-12-26, trades came first on 96–100% of exact-size matches, by market. A second check, without exact-size matching, agrees: of 2,824 `BTCUSDT` trades in 30 minutes, only 21 (0.7%) had their level drop in the book update before the trade but not in the one after. An earlier sample of 150 trades had suggested a mix (91 trades first, 59 book first), which the larger samples do not support. Subtracting trades still left the best bid or ask wrong for longer on 7 of 10 markets, and we do not know why yet, so `SourceExchange::trades_lead_the_book` is `false`; see the [December 2026 recheck](../../analysis/leading-trades.md#december-2026-recheck).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time via `ReadStamped`).
- **Venue timestamps:** `T` (transaction time, Unix ms → ns) is stored in `timestampNs` and exposed per update as `venue_timestamp_ns` in live and replay, even for several fills in one socket read; `E` (publish time, Unix ms → ns) is stored in `eventTimestampNs` (`null` on synthetic minute images and empty invalidation snapshots).
- **Measured clock & delivery delays (2026-12-23, live window across 8 perpetuals):**
  - REST `/fapi/v3/time` offset (`serverTime - local midpoint`): median `+15.8 ms`.
  - Depth `@depth@100ms` `E - T`: p50 `30 ms`, p95 `78 ms`; `recv - T`: p50 `146 ms`, p95 `195 ms`.
  - Per-fill trades `@trade` (1 hour, 9,721 fills) `E - T`: p50 `38 ms`, p95 `68 ms`; `recv - T`: p50 `155 ms`, p95 `201 ms`.

## Gaps and Validity

- **Sequence gaps:** when `pu != previous u`, the recorder clears the local book, emits an empty `Snapshot` (if previously seeded) to invalidate downstream consumers, buffers subsequent diffs, and requests a fresh REST snapshot with exponential backoff (up to 5 consecutive failures before exiting). A REST response ahead of the buffered diffs still counts as an attempt until the book seeds. The recorder ignores consecutive repeats of the same final depth ID even while buffering the initial or recovery bridge.
- The recorder budgets 2,201 of the 2,400 request weight per rolling minute across `exchangeInfo` (1), snapshots (20 each) and retries. HTTP 429 and 418 pause both endpoints for `Retry-After` (60 seconds if unavailable). The recorder saves reservations and cooldowns in `$MARKET_DATA_ROOT/aster/.rest-budget.json` so a supervisor restart preserves them. Other processes sharing an IP must account for their combined traffic.
- **Book invariants:** an empty side, crossed/locked book (`best_bid >= best_ask`), or 1,000-level snapshot depth exhaustion invalidates the market with an empty `Snapshot` and triggers a clean reseed.
- **Connection loss & liveness:** the recorder sends WebSocket Pings every 20 s and requires each market's final depth update ID (`u`) to advance within 120 s of connection and at least once every 120 s thereafter. Trades, Pongs, repeated IDs and activity on other markets cannot extend that deadline. A diff with a new ID counts even if it changes no levels. Any WebSocket close frame, transport error, malformed frame, or per-market depth timeout invalidates all seeded books with empty `Snapshot` rows, flushes and finalizes open segments, and exits with an error for the service manager to restart.
- **Session boundaries:** on orderly shutdown the recorder also writes and publishes an empty snapshot for each seeded book. If a session starts with a trade, the recorder puts an empty snapshot immediately before that trade in the same packet. This clears any book left by a crashed publisher in live and replay.
- **Feed validity:** `SourceExchange::feed_waits_for_a_snapshot` is `true`, so live consumers hold the feed invalid until a nonempty snapshot arrives. After a publisher sequence gap, the hold must expire and a nonempty full image must replace the book. Unrelated deltas cannot repair a lost deletion. Trades continue to flow but do not advance the live book freshness clock or clear a stale hold.

## Simulation

Execution simulation is **not supported** for Aster on either receive time or [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time) (`QueueModel` returns `None`, `supports_venue_time` is `false`, and `default_fee_bps` returns `None`).

Aster has no calibrated queue model yet. It is enabled for market-data recording, replay, and Signal research only.

## Recording and Development

### Configuration

Deployment validation and the recorder both enforce a maximum of 100 markets per Aster service. Add one entry under `recorders[]` in `production-services.json`.

```json
{
  "name": "aster",
  "binary": "aster_recorder",
  "instruments": [
    { "symbol": "BTCUSDT" },
    { "symbol": "ETHUSDT" },
    { "symbol": "HYPEUSDT" },
    { "symbol": "MONUSDT" },
    { "symbol": "XAUUSDT" },
    { "symbol": "QQQUSDT" },
    { "symbol": "SPYUSDT" },
    { "symbol": "EWYUSDT" }
  ]
}
```

Environment variables (see [Live Recording Setup](../../operations/recorder-setup/README.md) for shared recorder settings including `RUN_SECONDS` and `AVRO_ZSTD_LEVEL`):

- `MARKET_DATA_ROOT` — root directory for market-data segments (writes under `<root>/aster/events/<SYMBOL>/YYYY/MM/DD/`).
- `MARKET_DATA_RECORDED_INSTRUMENTS` — required path to `{"instruments": [{"symbol": "..."}]}`.
- `MARKET_DATA_SEGMENT_SPOOL` — required segment spool path (`none` for local/test runs).
- `SEGMENT_SECONDS` — UTC-aligned segment window in seconds (default `900`).
- `AVRO_CODEC` — `zstandard` (default), `deflate`, or `null`.
- `ASTER_REST_URL` — optional override (default `https://fapi.asterdex.com`).
- `ASTER_WS_URL` — optional override (default `wss://fstream.asterdex.com`).
- `MARKET_DATA_NATS_URL` / `NATS_URL` — optional Core NATS URL for live publishing (`md.aster.<instrument>.default`).

### Output

- **Layout:** `<MARKET_DATA_ROOT>/aster/events/<SYMBOL>/YYYY/MM/DD/<start_ns>_<end_ns>.avro`
- **Schema:** [`crates/market_data/schemas/aster_market_event.avsc`](../../../crates/market_data/schemas/aster_market_event.avsc) (`com.aster.marketdata.v1.MarketEvent`).

### Venue documentation

- [Aster Finance Futures API V3 (Recommended)](https://github.com/asterdex/api-docs/blob/master/V3%28Recommended%29/EN/aster-finance-futures-api-v3.md)

::: details Stream comparison and wire mappings
We benchmarked Aster's public depth and trade streams over 30–60 minutes across 8 perpetuals on 2026-12-23:

| Stream | Documented in Futures V3 | Cadence / Volume (8 mkts) | Gaps | `E - T` p50 | `recv - T` p50 |
| --- | --- | --- | ---: | ---: | ---: |
| `@depth@100ms` (chosen) | Yes | 118,112 msgs / 35 min | 0 | 30 ms | 146 ms |
| `@depth@0ms` | No | 163,350 msgs / 30 min | 0 | 30 ms | 146 ms |
| `@depth@50ms` | No | 0 msgs (not emitted) | — | — | — |
| `@trade` (chosen) | Spot V3 only (live on futures) | 9,721 fills / 60 min | 0 | 38 ms | 155 ms |
| `@aggTrade` | Yes | 6,543 msgs / 60 min (21.3% multi-fill) | 0 | 180 ms | 304 ms |

`@trade` reconciled 6,543/6,543 `@aggTrade` `[f..l]` ranges with zero missing fills, zero ID gaps, and 142 ms lower publish latency. `@depth@100ms` is chosen over undocumented `@depth@0ms` because both showed identical `E - T` and `recv - T` median latencies (30 ms / 146 ms) while `@depth@100ms` is officially documented in Futures V3.

**Wire-to-Avro field mapping (`aster_market_event.avsc`):**

| Wire field | Stream | Avro field | Notes |
| --- | --- | --- | --- |
| `s` | `depthUpdate`, `trade` | `venueSymbol` | Native uppercase symbol (e.g. `BTCUSDT`) |
| `T` (ms) | `depthUpdate`, `trade` | `timestampNs` | Converted to ns; synthetic images use `receivedTimestampNs` |
| `E` (ms) | `depthUpdate`, `trade` | `eventTimestampNs` | Converted to ns; `null` on synthetic images |
| `u` / `t` | `depthUpdate` / `trade` | `sourceSequence` | `null` on empty invalidation `Snapshot` |
| `U`, `pu` | `depthUpdate` | `firstUpdateId`, `previousFinalUpdateId` | `null` on trades and synthetic images |
| `b`, `a` | `depthUpdate` | `payload.changes` | Absolute quantities; `0` removes level |
| `p`, `q`, `m`, `t`, `X` | `trade` | `payload.{price,size,side,tradeId,tradeType}` | `m=true` → `Sell`, `m=false` → `Buy`; non-`MARKET` dropped |
:::
