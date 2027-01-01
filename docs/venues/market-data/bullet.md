# Bullet Market Data

Order book updates and trades for Bullet's USDC-settled perpetual futures, recorded live or imported from Bullet's public archive.

[Bullet](https://www.bullet.xyz) is a perpetual futures exchange running on a Solana ZK rollup. It lists crypto, equity, commodity, and index perpetuals that quote in USD and settle PnL and funding in USDC. The public WebSocket API (`wss://tradingapi.bullet.xyz/ws`) streams top-100 order book updates (`@depth100`) and real-time aggregate trades (`@aggTrade`).

Use these recordings for replay, signal sampling, strategy simulation, and live Signals. Monte does not yet support order entry on Bullet. See [Simulation](#simulation).

| | |
| --- | --- |
| **Products & IDs** | USDC-settled perpetuals across crypto, equities, commodities, and indices (`BTC-USD` → `BULLET.BTCUSDCP`, `SOL-USD` → `BULLET.SOLUSDCP`, `GOLD-USD` → `BULLET.GOLDUSDCP`, `NVDA-USD` → `BULLET.NVDAUSDCP`, `US100-USD` → `BULLET.US100USDCP`) |
| **Book** | Top-100 aggregate level book (`@depth100`), 100 ms conflated net deltas (`mt: "u"`) chained by `pu == previous u`, plus full snapshots (`mt: "s"`) on subscribe, recovery, and the first change ≥ 8 s after the last snapshot. Recorder also emits 1-minute images during quiet spells. `caps_book_depth` is `false` |
| **Trades vs. book** | **Trades lead**. Real-time `@aggTrade` prints arrive before the 100 ms conflated `@depth100` update, so the Engine applies leading-trade cleaning (`trades_lead_the_book = true`). The Feed can be [briefly wrong after a trade](#trades-and-book-alignment). [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **No** for the book: `@depth100` batches net changes on a 100 ms tick, so changes that reverse within 100 ms never appear. **Yes** for trades: `@aggTrade` streams real-time fills |
| **Same-event correlation** | **None across streams.** Depth uses per-market `u`/`pu`; trades use a global trade ID `a` and transaction hash `th`. Nothing links a trade ID to a depth `u` |
| **Venue time ⇒ distinct event** | **No.** Chain time `T` is in microseconds, and multiple transactions can share one `T` |
| **Clock** | Replay on `receivedTimestampNs` or venue chain time `T` (`ConstantVenue`). Venue chain time (`T`, μs → ns) and publish time (`E`, μs → ns) are preserved. `supports_venue_time`: **yes** |
| **Seeding & backfill** | Live seeds from the initial `mt: "s"` snapshot; replay seeds from venue `mt: "s"` snapshots or 1-minute recorder images. Historical backfill from `https://data.bullet.xyz` (`v1/l2` + `v1/trades`, from 2026-12-14) via `bullet_backfill`, conflated onto the 100 ms `@depth100` schedule (at most 100 levels/side) with a documented fixed synthetic receive delay |
| **Simulation & trading** | Strategy simulation (`Levels`, receive time and venue time); no order entry |
| **Units** | Base units (`0.5` means 0.5 BTC, 1 share, 1 troy ounce, or 1 barrel) across crypto and RWA markets. No `instrument-metadata.json` entry needed (`BASE_UNIT_VENUES`) |
| **Config hot-reload** | Yes for additions, polled every 60 s by default. Restart to remove markets. Removed markets count toward the 500-market limit until then, and additions that would pass it are refused |
| **Tardis support** | No |

::: warning Watch out
- **Missed trades cannot be detected.** Bullet numbers `aggTrade` IDs (`a`) globally across all markets, so IDs skip numbers within any single market. Do not treat a skipped `a` as a lost print.
- **Top-100 evictions look like cancellations.** When a better price enters the top 100, the 100th level leaves with `size == "0"`. That zero does not mean the resting orders were cancelled; it only left the 100-level window. `SourceExchange::caps_book_depth` is `false` so the Engine does not trim the bounded 100-level book further.
- **100 ms conflation drops round-trips.** The public `@depth100` feed batches net changes every 100 ms. An order placed and cancelled or filled within one 100 ms interval never appears in depth. (The per-transaction `@0ms` feed requires a private algo grant on `tradingapi-algo.bullet.xyz` and is not used.)
- **Liquidations cannot be identified from `@aggTrade`.** The `lq` field on `aggTrade` is a deprecated placeholder and is always `false`.
- **Routine 24-hour disconnects.** Bullet closes each WebSocket connection after 21.6–26.4 hours (`max_duration`). The recorder clears every book with an empty snapshot marker and reconnects automatically.
- **Silence is not a fault.** An unchanged book sends nothing. Only a `pu` mismatch or venue disconnect invalidates the book in the recorder; a live strategy's silence timer still applies independently.
:::

## How the Feed Works

### Instruments

A market's native ID is its Bullet symbol from `GET /fapi/v1/exchangeInfo`, such as `BTC-USD`, `SOL-USD`, `GOLD-USD`, `NVDA-USD`, or `US100-USD`. At startup (and on config hot-reload), the recorder fetches `/fapi/v1/exchangeInfo` and names each market `BULLET.<BASE>USDCP`:

- Every perpetual contract quotes in USD (`quoteAsset = "USD"`, `marginAsset = "USD"`) and settles PnL and funding in **USDC** (the sole USD stablecoin collateral asset in `exchangeInfo` and documented under [Contract Specifications](https://docs.bullet.xyz/exchange/trading/contract-specifications.md)).
- Quantities are in **base units** for both crypto and RWA markets (e.g., 1 BTC, 1 troy ounce of GOLD, 1 barrel of WTIOIL, 1 share of NVDA), so Bullet is in `BASE_UNIT_VENUES` and requires no `instrument-metadata.json` multiplier.
- The recorder refuses unknown symbols, duplicates, non-perp `contractType` values, non-USD quote/margin markets, invalid `PRICE_FILTER` / `LOT_SIZE` grids, and any market whose `status` is not `"TRADING"`.

Each segment's Avro header carries `market_definition` with `instrument`, `symbol`, `market_id`, `contract_type`, `base`, `quote` (`"USDC"`), `tick_size`, `quantity_step`, and `min_quantity`.

### Book

The recorder subscribes to `<SYMBOL>@depth100` on `wss://tradingapi.bullet.xyz/ws`:

1. **Snapshots (`mt: "s"`):** Replace the entire local top-100 book and record `u`. The recorder accepts every snapshot unconditionally without checking `pu`, because sequence numbers can reset across snapshots. Bullet sends an initial snapshot on subscribe, a recovery snapshot after resubscription or internal resync, and a full snapshot on the first book change ≥ 8 seconds after the previous snapshot.
2. **Incremental deltas (`mt: "u"`):** Carry absolute level sizes (`"0"` removes the level). Each delta must satisfy `pu == previous u` and `u > previous u` (checked via `SequencedObuVenue::CHECK_PREV_SEQUENCE`). `pu` alone proves continuity, so a delta may span several updates (`U < u`). Stale/duplicate deltas (`u <= previous u`) are ignored.
3. **Empty deltas:** A delta with empty `b` and `a` still advances `u` in the recorder's `MergedBook` so the next delta's `pu` matches without a false gap, while emitting no redundant empty Avro row.
4. **Top-100 boundary:** A level pushed outside the top 100 arrives with size `"0"`; a level entering the top 100 arrives with its full size. `SourceExchange::caps_book_depth` is `false`.
5. **1-minute recorder images:** During quiet periods (> 1 minute without a venue snapshot), the shared `SequencedObuVenue` loop writes a synthetic `Snapshot` row (`timestampNs == receivedTimestampNs`, `eventTimestampNs == null`) so mid-stream replay and late live joiners can seed. Live, the image carries the time of the last depth receipt, so its age counts against the [silence limit](../../architecture/feed-validity.md#silent-feeds).

### Trades and book alignment

The recorder subscribes to `<SYMBOL>@aggTrade`. Each message is one real-time print with:

- `m: true` → buyer was maker → aggressor is `Sell`; `m: false` → aggressor is `Buy`.
- `a` stored as `tradeId` (string) and `th` stored as `txHash` (string). `sourceSequence` is `null` on trades because `a` is numbered in a separate, cross-market sequence space from depth `u`.
- `lq` is always `false` (deprecated placeholder), so liquidations are not distinguished from ordinary trades.

Because `@depth100` is conflated on a 100 ms tick while `@aggTrade` is real-time, trades consistently arrive before the matching book reduction. Local leading-trade cleaning is enabled (`SourceExchange::trades_lead_the_book = true`). See [Leading Trades](../../analysis/leading-trades.md#bullet) for the measured timings and chain-time `T` check.

Cleaning can leave the Feed's book wrong for a moment. Suppose the best ask is 1.0 at $100. A buy for 1.0 prints, so the Feed removes that level. If a maker refills it before the next 100 ms tick, the level's net change is zero and the next delta omits it. The Feed then shows no size at $100 until a later delta, venue snapshot or minute image restates the level. In a 75-second capture of 31 markets on 2026-12-26, a simplified model of the Feed's cleaning was still wrong after the first newer delta for 10 of 149 trades that hit a visible level. The error lasted 0.2 s at the median and 2.7 s at most, and it moved the best price in 9 of the 10. Cleaning still reduces the average midpoint error.

### Clock and latency

| Archive field | Source | Resolution |
| --- | --- | --- |
| `receivedTimestampNs` | Recorder host socket-read clock | 1 ns |
| `timestampNs` | Venue chain/execution time `T` (μs → ns); write time on synthetic minute images and disconnect markers | 1 μs |
| `eventTimestampNs` | Venue publish time `E` (μs → ns); `null` on synthetic minute images and disconnect markers | 1 μs |

::: details Measurements from a 31-minute live recording (2026-12-26 07:06–07:37 UTC)
We recorded `BTC-USD`, `SOL-USD`, and `ZEC-USD` for 31 minutes with `bullet_recorder` (0 `pu` gaps, 0 disconnects, 0 crossed or locked books):

| Market | Rows | Snapshots | L2 updates | Trades | Max depth (B / A) | `E - T` p50 / p95 (ms) | `recv - E` p50 / p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `BTC-USD` | 17,351 | 262 | 16,553 | 536 | 54 / 52 | 16.1 / 76.6 | 86.6 / 90.2 |
| `SOL-USD` | 13,485 | 261 | 12,689 | 535 | 63 / 73 | 22.5 / 91.7 | 86.7 / 90.3 |
| `ZEC-USD` | 15,914 | 262 | 15,513 | 139 | 57 / 77 | 16.6 / 77.7 | 86.7 / 90.2 |

- **Global trade IDs:** Across the 1,210 trades in the three markets, 224 adjacent `(a, a + 1)` pairs belonged to different markets, confirming that Bullet numbers `aggTrade` IDs globally across markets.
- **Within-transaction ordering:** One `BTC-USD` transaction (`txHash = 0x74dc6cec...`, same `T`, same socket read) emitted two fills with trade IDs `35896047` followed by `35896046` (32 μs apart in `E`). Do not assume `a` is strictly increasing within a single transaction.
- **Independent archive verification (`data.bullet.xyz` `l2`):** Rebuilding the full-depth tick-by-tick `l2` Parquet archive (`hour=07` parts for `2026-12-26`) and comparing the top 100 levels per side at every recorded venue timestamp `T` matched **45,447 of 45,447** recorded books exactly on every price and size (**0 mismatches**): `BTC-USD` 16,784/16,784 (16,601 at exact `ts_event == T`, 183 as-of `T` on 5 s chain ticks with no net `l2` change), `SOL-USD` 12,919/12,919 (12,724 + 195), and `ZEC-USD` 15,744/15,744 (15,573 + 171).
:::

## Gaps and Validity

- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true`. Trades arriving before the first snapshot are archived and published but never seed the book.
- **`pu` mismatch:** On any delta with `pu != previous u` (and `u > previous u`), the recorder clears the market's book, writes and publishes an empty `Snapshot` marker, and sends `UNSUBSCRIBE` + `SUBSCRIBE` for `<SYMBOL>@depth100`. Three consecutive gaps without a valid delta stop the recorder.
- **Venue-side data loss:** When Bullet itself loses upstream events, it pauses `depth` for affected markets (REST depth returns `503`) and resumes with a fresh `mt: "s"` snapshot. The recorder logs `no book update` once when a market has had no depth for 60 s, but it keeps the last book and keeps writing minute images, because a quiet market looks the same. To tell them apart, request REST depth for that market. A live strategy's silence timer still marks the Feed stale; replay does not.
- **Recorder restart:** If a market's first row after a restart is a trade, the recorder writes an empty `Snapshot` marker just before it, so neither live nor replay applies the trade to the previous process's book.
- **Connection loss and 24-hour rotation:** Bullet sends `{"e": "status", "status": "disconnecting", "reason": "max_duration"}` before closing connections after 21.6–26.4 hours. On close, error, or 60 s socket silence (heartbeat `PING` runs every 20 s), the recorder invalidates every book with an empty `Snapshot` marker and reconnects in process.
- **Live strategy health:** Bullet is in `independent_depth` (`crates/engine/src/live_feed_health/mod.rs`), so only a fresh book update clears a stale hold and only a nonempty full snapshot clears a publisher-sequence gap hold.

## Simulation

[Strategy simulation](../../concepts/simulator-fill-model/README.md) is supported for Bullet on receive time (`ConstantReceive`) and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time) (`ConstantVenue`). The simulator uses the level-based fill model with incremental level changes and zero book lead (`levels(false, 0)`), because real-time `@aggTrade` prints arrive before the 100 ms conflated `@depth100` updates (see [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#bullet)). Periodic ~8-second full snapshots preserve resting queue positions when a level is unchanged.

- **Maker priority:** Bullet prioritizes maker cancels and post-only orders ahead of orders that take liquidity ([Orderbook](https://docs.bullet.xyz/exchange/trading/orderbook.md)), without publishing the mechanism or a millisecond offset. The simulator does not model maker priority separately, so a race between a cancel and an incoming taker can look worse in simulation than live; model any latency advantage in `latency_model`.
- **Same-price priority:** Bullet does not publish its matching rule for orders resting at the same price. The simulator assumes first come, first served (FIFO).

Default fees are recorded in `crates/venues/src/fees.rs` as **0 bps maker / 0 bps taker** (from `GET /fapi/v1/exchangeInfo` and [Bullet Fees](https://docs.bullet.xyz/exchange/trading/fees.md), 2026-12-26). Bullet separately charges a 5% funding spread on each side of hourly funding payments. Perpetual funding is not archived in this integration.

## Recording and Development

See [Live Recording Setup](../../operations/recorder-setup/README.md) for supervision, shared settings, and segment registration.

### Configuration

Add this entry to `recorders` in `production-services.json`:

```json
{
  "name": "bullet",
  "binary": "bullet_recorder",
  "instruments": [
    { "symbol": "BTC-USD" },
    { "symbol": "ETH-USD" },
    { "symbol": "SOL-USD" }
  ]
}
```

One recorder unit per host can hold up to **500 markets** (Bullet caps active subscriptions at 1,000 per connection, and each market uses two topics: `@depth100` and `@aggTrade`).

| Variable | Default | Purpose |
| --- | --- | --- |
| `BULLET_REST_URL` | `https://tradingapi.bullet.xyz` | Market definitions from `/fapi/v1/exchangeInfo` |
| `BULLET_WS_URL` | `wss://tradingapi.bullet.xyz/ws` | `@depth100` and `@aggTrade` subscriptions |

::: details Try the recorder locally
Run from the repository root. This records one minute to a temporary directory without registering segments.

```bash
workdir=$(mktemp -d)
printf '%s\n' '{"instruments":[{"symbol":"BTC-USD"},{"symbol":"SOL-USD"}]}' > "$workdir/instruments.json"
MARKET_DATA_ROOT="$workdir/data" \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS="$workdir/instruments.json" \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin recorder -- bullet
```
:::

### Backfill (`bullet_backfill`)

`python -m monte.market_data.backfill run --exchange bullet ...` (or `cargo run -p monte-market-data-backfill --bin bullet_backfill`) imports Bullet's free public Parquet archive (`https://data.bullet.xyz`, `v1/l2` and `v1/trades`, closed UTC days from `2026-12-14`) into the same `MARKET_DATA_ROOT/bullet/perp/events/<symbol>/YYYY/MM/DD/<start_ns>_<end_ns>.avro` layout used by `bullet_recorder`:

- **100 ms conflation & depth cap:** Full-depth `v1/l2` updates are conflated onto the 100 ms UTC schedule of the public `@depth100` feed and capped at **100 levels per side** (evicting rank 101+ with `size == 0.0`), with full snapshots at least 8 s apart and UTC-minute quiet-period images. An image waits for the 100 ms update that includes the latest trade, as in the live recorder. In 31-minute live overlaps, **94.2%** (`14,786 / 15,693`) of live `BTC-USD` book timestamps (`2026-12-26 19:20–19:51` UTC) and **85.3%** (`2,101 / 2,464`) of live `GOLD-USD` book timestamps (`2026-12-27 13:30–14:00` UTC) had an exact timestamp match in the 100 ms import, and every matching timestamp agreed identically on all prices and sizes (`0` mismatches; the remaining timestamps reflect slight 100 ms flush-phase differences).
- **Synthetic receive timestamps (not measured):** The public archive contains only exchange chain timestamps (`ts_event`) and no WebSocket receive timestamps. `bullet_backfill` assigns a fixed synthetic receive delay (`BULLET_BACKFILL_DELAY_MS`, default `106` ms, matching the median `recv - T` of our 2026-12-26 live recordings) and records it in the Avro header (`synthetic_receive_delay_ms`). Do not treat archived `receivedTimestampNs` as a measured network receive time; prefer `ConstantVenue` when simulating on backfilled data.
- **Archive holes:** Bullet's public `v1/l2` archive contains periodic holes where book updates stop and later resume with a mid-hour snapshot (> 1 s after a UTC hour) or an epoch change. For example, `BTC-USD` on `2026-12-26` has **35** mid-hour recovery snapshots totaling **~3,462 s** of holes (including `22:59:59` to `23:42:34` UTC). `bullet_backfill` writes an empty `Snapshot` invalidation marker right after the last row before each hole, stays invalid until the recovery snapshot, keeps all trades during the hole, and reports the hole count and total duration.
- **Missing trades & manifest checks:** `v1/manifest.json` is consulted to distinguish unpublished dates from missing files. If `v1/l2` exists for a day while `v1/trades` is missing, `bullet_backfill` stops with an error. A range with no data writes no files.

| Variable | Default | Purpose |
| --- | --- | --- |
| `BULLET_ARCHIVE_URL` | `https://data.bullet.xyz` | Public archive base URL (or `file:///path` for local testing) |
| `BULLET_ARCHIVE_CACHE_DIR` | `$MARKET_DATA_ROOT/.backfill_cache/bullet_archive` | Local cache for downloaded daily Parquet files |
| `BULLET_BACKFILL_DELAY_MS` | `106` | Fixed synthetic receive delay (ms) added to exchange time `T` |
| `BULLET_BACKFILL_OVERWRITE` | `false` | Set `true` to replace existing Avro segments |

### Output

```text
MARKET_DATA_ROOT/bullet/perp/events/<symbol>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
```

Book events and trades share one stream per market in receive order, using `SEGMENT_SECONDS=900` in production. See the [Avro schema](../../../crates/market_data/schemas/bullet_market_event.avsc).

::: details Wire mapping
| Wire field | Avro field | Notes |
| --- | --- | --- |
| `E` | `eventTimestampNs` | μs → ns (`null` on synthetic minute images and disconnect markers) |
| `T` | `timestampNs` | μs → ns (write time on synthetic minute images and disconnect markers) |
| `s` | `pair` | Native symbol, e.g. `BTC-USD` |
| `u` (`depthUpdate`) | `sourceSequence` | `null` on trades and invalidation markers |
| `mt` (`"s"` / `"u"`) | `eventType` | `"s"` → `Snapshot`, `"u"` → `L2Update` |
| `b`, `a` (`depthUpdate`) | `payload.bids`/`asks` or `payload.changes` | Absolute sizes; `"0"` removes level |
| `m` (`aggTrade`) | `payload.side` | `true` → `Sell`, `false` → `Buy` |
| `p`, `q` (`aggTrade`) | `payload.price`, `payload.size` | |
| `a` (`aggTrade`) | `payload.tradeId` | Global aggregate trade ID as decimal string |
| `th` (`aggTrade`) | `payload.txHash` | Rollup transaction hash |
:::

### Venue documentation

- [Bullet Trading API Docs](https://tradingapi.bullet.xyz/docs/llms.txt)
- [WebSocket API Specification](https://tradingapi.bullet.xyz/docs/ws/index.md)
- [Consistency Guarantees](https://tradingapi.bullet.xyz/docs/consistency-guarantee.md)
- [Connectivity & Rate Limits](https://tradingapi.bullet.xyz/docs/connectivity.md)
- [Historical Market Data Archive](https://tradingapi.bullet.xyz/docs/historical-data.md)
- [Contract Specifications](https://docs.bullet.xyz/exchange/trading/contract-specifications.md)
- [Fees](https://docs.bullet.xyz/exchange/trading/fees.md)
